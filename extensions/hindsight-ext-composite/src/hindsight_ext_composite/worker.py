"""Worker runner that wires manifest migrations and file parsers around MemoryEngine."""

from __future__ import annotations

import sys
from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack
from typing import Any

from hindsight_ext_composite.lifecycle import (
    close_registered_parsers,
    register_manifest_file_parsers,
    resolve_active_manifests,
    run_manifest_migrations,
)
from hindsight_ext_composite.manifest import ExtensionPackageManifest


def run_with_worker_hooks(
    worker_entry: Callable[[], None],
    *,
    engine_cls: type[Any] | None = None,
    manifests: Mapping[str, ExtensionPackageManifest] | None = None,
) -> None:
    """Wrap ``MemoryEngine.initialize`` and ``close`` around ``worker_entry``."""
    if engine_cls is None:
        from hindsight_api.engine.memory_engine import MemoryEngine

        engine_cls = MemoryEngine

    orig_init = engine_cls.initialize
    orig_close = engine_cls.close

    async def _wrapped_initialize(engine_self: Any, *args: Any, **kwargs: Any) -> Any:
        result = await orig_init(engine_self, *args, **kwargs)
        active_manifests = resolve_active_manifests(manifests_override=manifests)
        await run_manifest_migrations(
            active_manifests,
            context=getattr(engine_self, "_ext_ctx", None),
            engine=engine_self,
            respect_engine_flag=False,
            only_with_file_parsers=True,
        )
        registered = getattr(engine_self, "_omh_registered_parsers", None)
        if not isinstance(registered, list):
            registered = []
            engine_self._omh_registered_parsers = registered
        seen = getattr(engine_self, "_omh_registered_parser_refs", None)
        if not isinstance(seen, set):
            seen = set()
            engine_self._omh_registered_parser_refs = seen
        register_manifest_file_parsers(active_manifests, engine_self, registered, seen)
        return result

    async def _wrapped_close(engine_self: Any, *args: Any, **kwargs: Any) -> Any:
        first_error: BaseException | None = None
        parsers = getattr(engine_self, "_omh_registered_parsers", None)
        if isinstance(parsers, list) and parsers:
            try:
                await close_registered_parsers(parsers)
            except BaseException as exc:
                first_error = exc
        try:
            close_result = await orig_close(engine_self, *args, **kwargs)
        finally:
            seen = getattr(engine_self, "_omh_registered_parser_refs", None)
            if isinstance(seen, set):
                seen.clear()
        if first_error is not None:
            raise first_error
        return close_result

    engine_cls.initialize = _wrapped_initialize  # type: ignore[method-assign]
    engine_cls.close = _wrapped_close  # type: ignore[method-assign]
    try:
        worker_entry()
    finally:
        engine_cls.initialize = orig_init  # type: ignore[method-assign]
        engine_cls.close = orig_close  # type: ignore[method-assign]


def main(argv: Sequence[str] | None = None) -> None:
    """Entry point for `omh-worker` console script."""
    from hindsight_api.worker.main import main as upstream_worker_main

    with ExitStack() as stack:
        if argv is not None:
            old_argv = sys.argv
            sys.argv = [old_argv[0], *argv]

            def _restore_argv() -> None:
                sys.argv = old_argv

            stack.callback(_restore_argv)

        run_with_worker_hooks(upstream_worker_main)
