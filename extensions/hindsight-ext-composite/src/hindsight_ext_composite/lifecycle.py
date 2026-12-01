"""Post-pg0 extension migration runner and lifecycle bridge for Hindsight API."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any
from weakref import WeakSet

from fastapi import APIRouter
from hindsight_api.extensions.http import HttpExtension

from hindsight_ext_composite.manifest import (
    ExtensionPackageManifest,
    discover_manifests,
    parse_enabled_extensions,
    resolve_object_ref,
    toposort_manifests,
)
from hindsight_ext_composite.migrations import run_extension_migrations

if TYPE_CHECKING:
    from hindsight_api import MemoryEngine

logger = logging.getLogger(__name__)

BRIDGE_HTTP_CLASS = "hindsight_ext_composite:OmhLifecycleBridgeHttpExtension"


def _resolve_path_or_locations(ref: str | None) -> Any:
    if not ref:
        return None
    obj = resolve_object_ref(ref)
    return obj() if callable(obj) else obj


class OmhLifecycleBridgeHttpExtension(HttpExtension):
    """Internal HttpExtension bridge run by `omh-bootstrap` after `MemoryEngine.initialize()`.

    Bridges two upstream gaps without modifying `upstream/hindsight`:
      1. Runs manifest-declared extension PostgreSQL migrations after `pg0` is running.
      2. Forwards `on_startup()` / `on_shutdown()` to `OperationValidatorExtension` and
         `MemoryDefenseExtension`, which upstream does not invoke in `http.py` or `MemoryEngine`.
    """

    def __init__(
        self,
        config: dict[str, str] | None = None,
        *,
        manifests: Mapping[str, ExtensionPackageManifest] | None = None,
    ) -> None:
        super().__init__(dict(config or {}))
        self._memory: Any = None
        self._manifests_override = manifests
        self._started_extensions: list[Any] = []
        self._started_seen: WeakSet[Any] = WeakSet()

    def get_router(self, memory: "MemoryEngine") -> APIRouter:
        self._memory = memory
        if self._context is None and memory is not None:
            ext_ctx = getattr(memory, "_ext_ctx", None)
            if ext_ctx is not None:
                self.set_context(ext_ctx)
        return APIRouter()

    def _resolve_engine(self) -> Any:
        if self._memory is not None:
            return self._memory
        if self._context is not None:
            return getattr(self._context, "_memory_engine", None)
        return None

    def _resolve_active_manifests(self) -> list[ExtensionPackageManifest]:
        raw_enabled = self.config.get("enabled_extensions") or os.environ.get("OMH_ENABLED_EXTENSIONS")
        enabled_ids = parse_enabled_extensions(raw_enabled)
        if not enabled_ids:
            return []
        discovered = (
            dict(self._manifests_override) if self._manifests_override is not None else discover_manifests()
        )
        known_ids = [pkg_id for pkg_id in enabled_ids if pkg_id in discovered]
        return toposort_manifests(known_ids, discovered)

    async def _run_manifest_migrations(self, active_manifests: list[ExtensionPackageManifest]) -> None:
        engine = self._resolve_engine()
        if engine is not None and getattr(engine, "_run_migrations", True) is False:
            return
        if os.environ.get("OMH_SKIP_MIGRATIONS", "").strip().lower() == "true":
            return

        for manifest in active_manifests:
            if not manifest.has_migrations:
                continue
            if manifest.migration_hook:
                hook = resolve_object_ref(manifest.migration_hook)
                if not callable(hook):
                    raise TypeError(
                        f"Package {manifest.id!r} migration_hook {manifest.migration_hook!r} is not callable"
                    )
                if inspect.iscoroutinefunction(hook):
                    await hook(self._context, manifest)
                else:
                    res = await asyncio.to_thread(hook, self._context, manifest)
                    if inspect.isawaitable(res):
                        await res
                continue

            version_locations = _resolve_path_or_locations(manifest.migration_versions)
            script_location = _resolve_path_or_locations(manifest.migration_script_location)
            await run_extension_migrations(
                manifest.id,
                version_locations=version_locations,
                script_location=script_location,
                schema=manifest.migration_schema,
                context=self._context,
            )

    async def on_startup(self) -> None:
        active_manifests = self._resolve_active_manifests()
        await self._run_manifest_migrations(active_manifests)

        engine = self._resolve_engine()
        if engine is None:
            return

        for attr in ("_operation_validator", "_memory_defense"):
            ext = getattr(engine, attr, None)
            if ext is None:
                continue
            try:
                if ext in self._started_seen:
                    continue
            except TypeError:
                pass
            if getattr(ext, "_context", None) is None and self._context is not None:
                set_ctx = getattr(ext, "set_context", None)
                if callable(set_ctx):
                    set_ctx(self._context)
            startup_fn = getattr(ext, "on_startup", None)
            if callable(startup_fn):
                await startup_fn()
            self._started_extensions.append(ext)
            try:
                self._started_seen.add(ext)
            except TypeError:
                pass

    async def on_shutdown(self) -> None:
        first_error: BaseException | None = None
        while self._started_extensions:
            ext = self._started_extensions.pop()
            try:
                self._started_seen.discard(ext)
            except TypeError:
                pass
            shutdown_fn = getattr(ext, "on_shutdown", None)
            if not callable(shutdown_fn):
                continue
            try:
                await shutdown_fn()
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
                logger.exception("Error shutting down bridged extension %s", type(ext).__name__)
        if first_error is not None:
            raise first_error
