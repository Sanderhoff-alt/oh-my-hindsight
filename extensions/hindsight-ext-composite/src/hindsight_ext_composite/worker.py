"""Worker runner that wires manifest migrations and file parsers around MemoryEngine."""

from __future__ import annotations

import sys
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from hindsight_ext_composite.lifecycle import close_registered_parsers, prepare_engine_extensions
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

    orig_init, orig_close = engine_cls.initialize, engine_cls.close

    async def _wrapped_initialize(engine_self: Any, *args: Any, **kwargs: Any) -> Any:
        result = await orig_init(engine_self, *args, **kwargs)
        if not isinstance(registered := getattr(engine_self, "_omh_registered_parsers", None), list):
            registered = engine_self._omh_registered_parsers = []
        if not isinstance(seen := getattr(engine_self, "_omh_registered_parser_refs", None), set):
            seen = engine_self._omh_registered_parser_refs = set()
        await prepare_engine_extensions(
            engine_self,
            manifests_override=manifests,
            registered_parsers=registered,
            seen_refs=seen,
            respect_engine_flag=False,
            only_with_file_parsers=True,
        )
        return result

    async def _wrapped_close(engine_self: Any, *args: Any, **kwargs: Any) -> Any:
        first_error: BaseException | None = None
        seen = s if isinstance(s := getattr(engine_self, "_omh_registered_parser_refs", None), set) else None
        parsers = p if isinstance(p := getattr(engine_self, "_omh_registered_parsers", None), list) else []
        try:
            await close_registered_parsers(parsers, seen)
        except BaseException as exc:
            first_error = exc
        close_result = await orig_close(engine_self, *args, **kwargs)
        if first_error is not None:
            raise first_error
        return close_result

    engine_cls.initialize, engine_cls.close = _wrapped_initialize, _wrapped_close  # type: ignore[method-assign]
    try:
        worker_entry()
    finally:
        engine_cls.initialize, engine_cls.close = orig_init, orig_close  # type: ignore[method-assign]


def main(argv: Sequence[str] | None = None) -> None:
    """Entry point for `omh-worker` console script."""
    from hindsight_api.worker.main import main as upstream_worker_main

    old_argv = sys.argv
    if argv is not None:
        sys.argv = [old_argv[0], *argv]
    try:
        run_with_worker_hooks(upstream_worker_main)
    finally:
        sys.argv = old_argv
