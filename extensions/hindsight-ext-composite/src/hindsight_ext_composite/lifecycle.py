"""Post-pg0 extension migration runner and lifecycle bridge for Hindsight API."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from fastapi import APIRouter
from hindsight_api.extensions.http import HttpExtension

from hindsight_ext_composite.manifest import (
    ExtensionPackageManifest, discover_manifests, parse_enabled_extensions, resolve_object_ref, toposort_manifests,
)
from hindsight_ext_composite.migrations import run_extension_migrations

if TYPE_CHECKING:
    from hindsight_api import MemoryEngine

logger = logging.getLogger(__name__)
BRIDGE_HTTP_CLASS = "hindsight_ext_composite:OmhLifecycleBridgeHttpExtension"
_MEMORY_PARAM_NAMES = ("memory", "memory_engine", "engine")


def _resolve_path_or_locations(ref: str | None) -> Any:
    return (obj() if callable(obj := resolve_object_ref(ref)) else obj) if ref else None


def resolve_active_manifests(
    raw_enabled: str | None = None, *, manifests_override: Mapping[str, ExtensionPackageManifest] | None = None
) -> list[ExtensionPackageManifest]:
    """Resolve and topologically sort currently enabled extension manifests."""
    if not (enabled_ids := parse_enabled_extensions(raw_enabled or os.environ.get("OMH_ENABLED_EXTENSIONS"))):
        return []
    discovered = dict(manifests_override) if manifests_override is not None else discover_manifests()
    return toposort_manifests([pkg_id for pkg_id in enabled_ids if pkg_id in discovered], discovered)


def instantiate_file_parser(ref: str, memory: Any) -> Any:
    """Instantiate a manifest-declared ``file_parsers`` entry (factory or class or instance)."""
    obj = resolve_object_ref(ref)
    if not callable(obj):
        parser = obj
    else:
        try:
            params = list(inspect.signature(obj).parameters.values())
        except (TypeError, ValueError):
            parser = obj(memory)
        else:
            pos = [p for p in params if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)]
            kw_mem = next((p.name for p in params if p.kind == inspect.Parameter.KEYWORD_ONLY and p.name in _MEMORY_PARAM_NAMES), None)
            has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
            if pos and (pos[0].default is inspect.Parameter.empty or pos[0].name in _MEMORY_PARAM_NAMES):
                parser = obj(memory)
            elif kw_mem is not None:
                parser = obj(**{kw_mem: memory})
            elif not pos and has_varargs and not isinstance(obj, type):
                parser = obj(memory)
            else:
                parser = obj()

    if not (callable(getattr(parser, "convert", None)) and callable(getattr(parser, "name", None))):
        raise TypeError(
            f"Extension file_parser {ref!r} resolved to {type(parser).__name__}, expected a FileParser with convert() and name()"
        )
    return parser


def register_manifest_file_parsers(
    active_manifests: Sequence[ExtensionPackageManifest],
    memory: Any,
    registered_parsers: list[Any],
    seen_refs: set[str],
) -> list[Any]:
    """Instantiate and register manifest-declared file parsers onto ``memory._parser_registry``."""
    if (registry := getattr(memory, "_parser_registry", None) if memory is not None else None) is None:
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


async def close_registered_parsers(
    registered_parsers: list[Any], seen_refs: set[str] | None = None
) -> None:
    """Close registered extension parsers in reverse order, surfacing the first error."""
    first_error: BaseException | None = None
    try:
        while registered_parsers:
            parser = registered_parsers.pop()
            close_fn = getattr(parser, "close", None)
            if not callable(close_fn):
                close_fn = getattr(parser, "aclose", None)
            if not callable(close_fn):
                continue
            try:
                if inspect.isawaitable(res := close_fn()):
                    await res
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
                logger.exception("Error closing extension file parser %s", type(parser).__name__)
    finally:
        if seen_refs is not None:
            seen_refs.clear()
    if first_error is not None:
        raise first_error


async def run_manifest_migrations(
    active_manifests: Sequence[ExtensionPackageManifest], *, context: Any, engine: Any = None,
    respect_engine_flag: bool = True, only_with_file_parsers: bool = False,
) -> None:
    """Run manifest-declared PostgreSQL migrations for active extensions."""
    if respect_engine_flag and engine is not None and getattr(engine, "_run_migrations", True) is False:
        return
    if os.environ.get("OMH_SKIP_MIGRATIONS", "").strip().lower() == "true":
        return

    for manifest in active_manifests:
        if not manifest.has_migrations or (only_with_file_parsers and not manifest.file_parsers):
            continue
        if manifest.migration_hook:
            if not callable(hook := resolve_object_ref(manifest.migration_hook)):
                raise TypeError(f"Package {manifest.id!r} migration_hook {manifest.migration_hook!r} is not callable")
            if inspect.iscoroutinefunction(hook):
                await hook(context, manifest)
            elif inspect.isawaitable(res := await asyncio.to_thread(hook, context, manifest)):
                await res
        else:
            await run_extension_migrations(
                manifest.id,
                version_locations=_resolve_path_or_locations(manifest.migration_versions),
                script_location=_resolve_path_or_locations(manifest.migration_script_location),
                schema=manifest.migration_schema,
                context=context,
            )


async def prepare_engine_extensions(
    engine: Any, *, raw_enabled: str | None = None, manifests_override: Mapping[str, ExtensionPackageManifest] | None = None,
    context: Any = None, registered_parsers: list[Any], seen_refs: set[str],
    run_migrations: bool = True, respect_engine_flag: bool = True, only_with_file_parsers: bool = False,
) -> list[ExtensionPackageManifest]:
    """Shared engine initialization hook for API lifecycle bridge and standalone worker."""
    active = resolve_active_manifests(raw_enabled, manifests_override=manifests_override)
    if run_migrations:
        await run_manifest_migrations(
            active, context=context if context is not None else getattr(engine, "_ext_ctx", None),
            engine=engine, respect_engine_flag=respect_engine_flag, only_with_file_parsers=only_with_file_parsers,
        )
    register_manifest_file_parsers(active, engine, registered_parsers, seen_refs)
    return active


class OmhLifecycleBridgeHttpExtension(HttpExtension):
    """Internal HttpExtension bridge run by `omh-bootstrap` around `MemoryEngine` lifecycle."""

    def __init__(self, config: dict[str, str] | None = None, *, manifests: Mapping[str, ExtensionPackageManifest] | None = None) -> None:
        super().__init__(dict(config or {}))
        self._memory: Any = None
        self._manifests_override = manifests
        self._started_extensions: list[Any] = []
        self._registered_parsers: list[Any] = []
        self._seen_parser_refs: set[str] = set()
        self._migrations_done: bool = False

    def _sync_context(self, engine: Any) -> None:
        if self._context is None and (ext_ctx := getattr(engine, "_ext_ctx", None)) is not None:
            self.set_context(ext_ctx)

    def get_router(self, memory: "MemoryEngine") -> APIRouter:
        self._memory = memory
        self._sync_context(memory)
        if memory is not None and not getattr(memory, "_omh_lifecycle_wrapped", False) and callable(orig_init := getattr(memory, "initialize", None)):
            async def _wrapped_initialize(*args: Any, **kwargs: Any) -> Any:
                res = await orig_init(*args, **kwargs)
                await self._prepare_runtime(memory)
                return res

            memory.initialize = _wrapped_initialize  # type: ignore[method-assign]
            memory._omh_lifecycle_wrapped = True  # type: ignore[attr-defined]
        return APIRouter()

    def _resolve_engine(self) -> Any:
        return self._memory if self._memory is not None else getattr(self._context, "_memory_engine", None)

    async def _prepare_runtime(self, engine: Any = None) -> list[ExtensionPackageManifest]:
        resolved_engine = engine if engine is not None else self._resolve_engine()
        self._sync_context(resolved_engine)
        active = await prepare_engine_extensions(
            resolved_engine,
            raw_enabled=self.config.get("enabled_extensions"),
            manifests_override=self._manifests_override,
            context=self._context,
            registered_parsers=self._registered_parsers,
            seen_refs=self._seen_parser_refs,
            run_migrations=not self._migrations_done,
        )
        self._migrations_done = True
        return active

    async def on_startup(self) -> None:
        engine = self._resolve_engine()
        await self._prepare_runtime(engine)
        if engine is None:
            return
        for attr in ("_operation_validator", "_memory_defense"):
            ext = getattr(engine, attr, None)
            if ext is None or any(x is ext for x in self._started_extensions):
                continue
            if getattr(ext, "_context", None) is None and self._context is not None and callable(set_ctx := getattr(ext, "set_context", None)):
                set_ctx(self._context)
            if callable(startup_fn := getattr(ext, "on_startup", None)):
                await startup_fn()
            self._started_extensions.append(ext)

    async def on_shutdown(self) -> None:
        first_error: BaseException | None = None
        while self._started_extensions:
            ext = self._started_extensions.pop()
            if callable(shutdown_fn := getattr(ext, "on_shutdown", None)):
                try:
                    await shutdown_fn()
                except BaseException as exc:
                    if first_error is None:
                        first_error = exc
                    logger.exception("Error shutting down bridged extension %s", type(ext).__name__)

        try:
            await close_registered_parsers(self._registered_parsers, self._seen_parser_refs)
        except BaseException as exc:
            if first_error is None:
                first_error = exc
        if first_error is not None:
            raise first_error
