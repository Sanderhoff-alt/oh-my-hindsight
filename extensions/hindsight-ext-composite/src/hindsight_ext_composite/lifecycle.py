"""Post-pg0 extension migration runner and lifecycle bridge for Hindsight API."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
from collections.abc import Mapping, Sequence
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


def resolve_active_manifests(
    raw_enabled: str | None = None,
    *,
    manifests_override: Mapping[str, ExtensionPackageManifest] | None = None,
) -> list[ExtensionPackageManifest]:
    """Resolve and topologically sort currently enabled extension manifests."""
    enabled_ids = parse_enabled_extensions(raw_enabled or os.environ.get("OMH_ENABLED_EXTENSIONS"))
    if not enabled_ids:
        return []
    discovered = dict(manifests_override) if manifests_override is not None else discover_manifests()
    known_ids = [pkg_id for pkg_id in enabled_ids if pkg_id in discovered]
    return toposort_manifests(known_ids, discovered)


def instantiate_file_parser(ref: str, memory: Any) -> Any:
    """Instantiate a manifest-declared ``file_parsers`` entry (factory or class or instance)."""
    obj = resolve_object_ref(ref)
    parser: Any
    if not callable(obj):
        parser = obj
    else:
        try:
            sig = inspect.signature(obj)
        except (TypeError, ValueError):
            parser = obj(memory)
        else:
            memory_param_names = ("memory", "memory_engine", "engine")
            positional = [
                param
                for param in sig.parameters.values()
                if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            ]
            kw_only_memory = next(
                (
                    param.name
                    for param in sig.parameters.values()
                    if param.kind == inspect.Parameter.KEYWORD_ONLY and param.name in memory_param_names
                ),
                None,
            )
            has_varargs = any(param.kind == inspect.Parameter.VAR_POSITIONAL for param in sig.parameters.values())
            if positional and (
                positional[0].default is inspect.Parameter.empty or positional[0].name in memory_param_names
            ):
                parser = obj(memory)
            elif kw_only_memory is not None:
                parser = obj(**{kw_only_memory: memory})
            elif not positional and has_varargs and not isinstance(obj, type):
                parser = obj(memory)
            else:
                parser = obj()

    if not (callable(getattr(parser, "convert", None)) and callable(getattr(parser, "name", None))):
        raise TypeError(
            f"Extension file_parser {ref!r} resolved to {type(parser).__name__}, "
            "expected a FileParser with convert() and name()"
        )
    return parser


def register_manifest_file_parsers(
    active_manifests: Sequence[ExtensionPackageManifest],
    memory: Any,
    registered_parsers: list[Any],
    seen_refs: set[str],
) -> list[Any]:
    """Instantiate and register manifest-declared file parsers onto ``memory._parser_registry``."""
    if memory is None:
        return []
    registry = getattr(memory, "_parser_registry", None)
    if registry is None:
        return []

    newly_registered: list[Any] = []
    for manifest in active_manifests:
        for ref in manifest.file_parsers:
            if ref in seen_refs:
                continue
            parser = instantiate_file_parser(ref, memory)
            registry.register(parser)
            seen_refs.add(ref)
            registered_parsers.append(parser)
            newly_registered.append(parser)
            logger.info("Registered extension file parser %s from %s", parser.name(), manifest.id)
    return newly_registered


async def close_registered_parsers(registered_parsers: list[Any]) -> None:
    """Close registered extension parsers in reverse order, surfacing the first error."""
    first_error: BaseException | None = None
    while registered_parsers:
        parser = registered_parsers.pop()
        close_fn = getattr(parser, "close", None)
        if not callable(close_fn):
            close_fn = getattr(parser, "aclose", None)
        if not callable(close_fn):
            continue
        try:
            result = close_fn()
            if inspect.isawaitable(result):
                await result
        except BaseException as exc:
            if first_error is None:
                first_error = exc
            logger.exception("Error closing extension file parser %s", type(parser).__name__)
    if first_error is not None:
        raise first_error


async def run_manifest_migrations(
    active_manifests: Sequence[ExtensionPackageManifest],
    *,
    context: Any,
    engine: Any = None,
    respect_engine_flag: bool = True,
    only_with_file_parsers: bool = False,
) -> None:
    """Run manifest-declared PostgreSQL migrations for active extensions."""
    if respect_engine_flag and engine is not None and getattr(engine, "_run_migrations", True) is False:
        return
    if os.environ.get("OMH_SKIP_MIGRATIONS", "").strip().lower() == "true":
        return

    for manifest in active_manifests:
        if not manifest.has_migrations:
            continue
        if only_with_file_parsers and not manifest.file_parsers:
            continue
        if manifest.migration_hook:
            hook = resolve_object_ref(manifest.migration_hook)
            if not callable(hook):
                raise TypeError(
                    f"Package {manifest.id!r} migration_hook {manifest.migration_hook!r} is not callable"
                )
            if inspect.iscoroutinefunction(hook):
                await hook(context, manifest)
            else:
                res = await asyncio.to_thread(hook, context, manifest)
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
            context=context,
        )


class OmhLifecycleBridgeHttpExtension(HttpExtension):
    """Internal HttpExtension bridge run by `omh-bootstrap` around `MemoryEngine` lifecycle.

    Bridges upstream gaps without modifying `upstream/hindsight`:
      1. Runs manifest-declared extension PostgreSQL migrations after `pg0`/pool initialization.
      2. Registers manifest-declared `file_parsers` onto `memory._parser_registry` before
         background pollers start (and closes parser resources on shutdown).
      3. Forwards `on_startup()` / `on_shutdown()` to `OperationValidatorExtension` and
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
        self._registered_parsers: list[Any] = []
        self._seen_parser_refs: set[str] = set()
        self._migrations_done: bool = False

    def _wrap_engine_initialize(self, memory: Any) -> None:
        if memory is None or getattr(memory, "_omh_lifecycle_wrapped", False):
            return
        orig_init = getattr(memory, "initialize", None)
        if not callable(orig_init):
            return
        bridge = self

        async def _wrapped_initialize(*args: Any, **kwargs: Any) -> Any:
            res = await orig_init(*args, **kwargs)
            await bridge._prepare_runtime(memory)
            return res

        memory.initialize = _wrapped_initialize
        memory._omh_lifecycle_wrapped = True

    def get_router(self, memory: "MemoryEngine") -> APIRouter:
        self._memory = memory
        if self._context is None and memory is not None:
            ext_ctx = getattr(memory, "_ext_ctx", None)
            if ext_ctx is not None:
                self.set_context(ext_ctx)
        self._wrap_engine_initialize(memory)
        return APIRouter()

    def _resolve_engine(self) -> Any:
        if self._memory is not None:
            return self._memory
        if self._context is not None:
            return getattr(self._context, "_memory_engine", None)
        return None

    def _resolve_active_manifests(self) -> list[ExtensionPackageManifest]:
        return resolve_active_manifests(
            self.config.get("enabled_extensions"),
            manifests_override=self._manifests_override,
        )

    async def _run_manifest_migrations(self, active_manifests: list[ExtensionPackageManifest]) -> None:
        await run_manifest_migrations(
            active_manifests,
            context=self._context,
            engine=self._resolve_engine(),
            respect_engine_flag=True,
        )

    async def _prepare_runtime(self, engine: Any = None) -> list[ExtensionPackageManifest]:
        resolved_engine = engine if engine is not None else self._resolve_engine()
        if self._context is None and resolved_engine is not None:
            ext_ctx = getattr(resolved_engine, "_ext_ctx", None)
            if ext_ctx is not None:
                self.set_context(ext_ctx)

        active_manifests = self._resolve_active_manifests()
        if not self._migrations_done:
            await self._run_manifest_migrations(active_manifests)
            self._migrations_done = True

        register_manifest_file_parsers(
            active_manifests,
            resolved_engine,
            self._registered_parsers,
            self._seen_parser_refs,
        )
        return active_manifests

    async def on_startup(self) -> None:
        engine = self._resolve_engine()
        await self._prepare_runtime(engine)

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

        try:
            await close_registered_parsers(self._registered_parsers)
        except BaseException as exc:
            if first_error is None:
                first_error = exc
        finally:
            self._seen_parser_refs.clear()

        if first_error is not None:
            raise first_error
