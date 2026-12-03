"""PostgreSQL integration and lifecycle tests for OmhLifecycleBridgeHttpExtension."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from _omh_composite_conftest import query_scalar, query_scalars, register_temp_module, write_revision
from hindsight_api.extensions import (
    DefenseAction, DefenseDecision, DefensePolicy, MemoryDefenseExtension,
    OperationValidatorExtension, ValidationResult,
)
from hindsight_api.extensions.context import DefaultExtensionContext

from hindsight_ext_composite import CompositeHttpExtension, ExtensionPackageManifest, OmhLifecycleBridgeHttpExtension
from hindsight_ext_composite.composites import _iter_router_routes
from hindsight_ext_composite.lifecycle import instantiate_file_parser
from hindsight_ext_composite.worker import run_with_worker_hooks


class _BaseValidator(OperationValidatorExtension):
    async def validate_retain(self, ctx) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_recall(self, ctx) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_reflect(self, ctx) -> ValidationResult:
        return ValidationResult.accept()


class _FakeRegistry:
    def __init__(self) -> None:
        self.parsers: dict[str, Any] = {}

    def register(self, parser: Any) -> None:
        self.parsers[parser.name()] = parser


class _StubParser:
    _parser_name = "stub"

    def name(self) -> str:
        return self._parser_name

    async def convert(self, file_data: bytes, filename: str) -> str:
        return filename


class _FakeEngine:
    def __init__(
        self, *, db_url: str | None = None, ctx_db_url: str = "pg0", run_migrations: bool = True,
        validator: Any = None, defense: Any = None, events: list[str] | None = None, init_db_url: str | None = None,
    ) -> None:
        self.db_url, self._run_migrations = db_url, run_migrations
        self._operation_validator, self._memory_defense = validator, defense
        self._parser_registry: _FakeRegistry | None = None
        self._events, self._init_db_url = events, init_db_url
        self._ext_ctx = DefaultExtensionContext(database_url=ctx_db_url, memory_engine=self)

    async def initialize(self) -> None:
        if self._init_db_url is not None:
            self.db_url = self._init_db_url
        self._parser_registry = _FakeRegistry()
        if self._events is not None:
            self._events.append("engine:init")

    async def close(self) -> None:
        if self._events is not None:
            self._events.append("engine:close")


async def test_bridge_runs_manifest_migrations_after_pg0_url_resolves_and_bridges_lifecycle(
    pg_db_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    versions_a, versions_b = tmp_path / "pkg_a_versions", tmp_path / "pkg_b_versions"
    write_revision(versions_a, filename="0001_a.py", revision="a_0001", upgrade_sql="CREATE TABLE ext_bridge_a (id TEXT PRIMARY KEY)")
    write_revision(versions_b, filename="0001_b.py", revision="b_0001", upgrade_sql="CREATE TABLE ext_bridge_b (id TEXT PRIMARY KEY)")
    hook_calls: list[tuple[str, str]] = []

    async def _custom_hook(context, manifest) -> None:
        hook_calls.append((manifest.id, context._memory_engine.db_url))

    mod_name = register_temp_module(monkeypatch, VERSIONS_A=versions_a, VERSIONS_B=lambda: versions_b, custom_hook=_custom_hook)
    manifests = {
        "alpha": ExtensionPackageManifest(id="alpha", extensions={"operation_validator": "fake:Validator"}, migration_versions=f"{mod_name}:VERSIONS_A"),
        "beta": ExtensionPackageManifest(id="beta", requires=("alpha",), extensions={"memory_defense": "fake:Defense"}, migration_versions=f"{mod_name}:VERSIONS_B", migration_schema="ext_beta_schema"),
        "gamma": ExtensionPackageManifest(id="gamma", requires=("beta",), extensions={"model_call": "fake:ModelCall"}, migration_hook=f"{mod_name}:custom_hook"),
    }

    class _FakeValidator(_BaseValidator):
        async def on_startup(self) -> None:
            events.append("validator:start")
            assert self.context is not None

        async def on_shutdown(self) -> None:
            events.append("validator:stop")

    class _FakeDefense(MemoryDefenseExtension):
        async def screen(self, *, policy: DefensePolicy, bank_id: str, document_id: str | None, content: str, tags: list[str]) -> DefenseDecision:
            return DefenseDecision(action=DefenseAction.ALLOW)

        async def on_startup(self) -> None:
            events.append("defense:start")
            assert self.context is not None

        async def on_shutdown(self) -> None:
            events.append("defense:stop")

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", "pg0")
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "gamma,beta,alpha")
    engine = _FakeEngine(validator=_FakeValidator({}), defense=_FakeDefense({}))
    composite = CompositeHttpExtension(children=[OmhLifecycleBridgeHttpExtension(manifests=manifests)])
    assert _iter_router_routes(composite.get_router(engine)) == []  # type: ignore[arg-type]

    engine.db_url = pg_db_url
    await composite.on_startup()
    assert events == ["validator:start", "defense:start"] and hook_calls == [("gamma", pg_db_url)]
    assert query_scalar(pg_db_url, "SELECT to_regclass('public.ext_bridge_a')") == "ext_bridge_a"
    assert query_scalar(pg_db_url, "SELECT to_regclass('ext_beta_schema.ext_bridge_b')") == "ext_beta_schema.ext_bridge_b"
    assert query_scalars(pg_db_url, "SELECT version_num FROM alembic_version_ext_alpha") == ["a_0001"]
    assert query_scalars(pg_db_url, "SELECT version_num FROM ext_beta_schema.alembic_version_ext_beta") == ["b_0001"]

    await composite.on_shutdown()
    assert events == ["validator:start", "defense:start", "defense:stop", "validator:stop"]


async def test_bridge_respects_run_migrations_false_and_propagates_shutdown_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    versions_dir = tmp_path / "never_run_versions"
    write_revision(versions_dir, filename="0001_never.py", revision="never_0001", upgrade_sql="CREATE TABLE should_not_exist (id INT PRIMARY KEY)")
    mod_name = register_temp_module(monkeypatch, VERSIONS=versions_dir)

    class _FailingShutdownValidator(_BaseValidator):
        async def on_startup(self) -> None:
            events.append("start")

        async def on_shutdown(self) -> None:
            events.append("stop")
            raise RuntimeError("boom on shutdown")

    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "alpha")
    bridge = OmhLifecycleBridgeHttpExtension(
        manifests={"alpha": ExtensionPackageManifest(id="alpha", extensions={"operation_validator": "fake:V"}, migration_versions=f"{mod_name}:VERSIONS")}
    )
    bridge.get_router(_FakeEngine(db_url="sqlite:///not-pg.db", ctx_db_url="sqlite:///not-pg.db", run_migrations=False, validator=_FailingShutdownValidator({})))  # type: ignore[arg-type]

    await bridge.on_startup()
    assert events == ["start"]
    with pytest.raises(RuntimeError, match="boom on shutdown"):
        await bridge.on_shutdown()
    assert events == ["start", "stop"]


async def test_bridge_wraps_initialize_registers_parsers_and_closes(
    pg_db_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    versions_dir = tmp_path / "voice_versions"
    write_revision(versions_dir, filename="0001_voice.py", revision="voice_0001", upgrade_sql="CREATE TABLE IF NOT EXISTS voice_probe (id INT PRIMARY KEY)")

    class _FactoryParser(_StubParser):
        _parser_name = "factory_parser"

        def __init__(self, memory: object) -> None:
            self.memory = memory

        async def close(self) -> None:
            events.append("factory:close")

    class _ClassParser(_StubParser):
        _parser_name = "class_parser"

        def __init__(self, label: str = "default") -> None:
            self.label = label

        def close(self) -> None:
            events.append("class:close")

    mod_name = register_temp_module(
        monkeypatch, VERSIONS=versions_dir,
        create_parser=lambda memory: events.append("factory:create") or _FactoryParser(memory), ClassParser=_ClassParser,
    )
    manifests = {"voice": ExtensionPackageManifest(id="voice", file_parsers=(f"{mod_name}:create_parser", f"{mod_name}:ClassParser"), migration_versions=f"{mod_name}:VERSIONS", migration_schema="ext_voice_test")}

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "voice")
    engine = _FakeEngine(ctx_db_url=pg_db_url, events=events, init_db_url=pg_db_url)
    bridge = OmhLifecycleBridgeHttpExtension(manifests=manifests)
    bridge.get_router(engine)  # type: ignore[arg-type]

    await engine.initialize()
    assert engine._parser_registry is not None and list(engine._parser_registry.parsers) == ["factory_parser", "class_parser"]
    assert engine._parser_registry.parsers["factory_parser"].memory is engine
    assert engine._parser_registry.parsers["class_parser"].label == "default"
    assert query_scalar(pg_db_url, "SELECT to_regclass('ext_voice_test.voice_probe')") == "ext_voice_test.voice_probe"

    await bridge.on_startup()
    assert events.count("factory:create") == 1
    await bridge.on_shutdown()
    assert events == ["engine:init", "factory:create", "class:close", "factory:close"]


def test_worker_hooks_and_kwonly_file_parser(
    pg_db_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    voice_versions, other_versions = tmp_path / "worker_voice_versions", tmp_path / "worker_other_versions"
    write_revision(voice_versions, filename="0001_wv.py", revision="wv_0001", upgrade_sql="CREATE TABLE IF NOT EXISTS worker_voice_probe (id INT PRIMARY KEY)")
    write_revision(other_versions, filename="0001_wo.py", revision="wo_0001", upgrade_sql="CREATE TABLE IF NOT EXISTS worker_other_should_skip (id INT PRIMARY KEY)")

    class _WorkerParser(_StubParser):
        _parser_name = "worker_asr"

        async def close(self) -> None:
            events.append("parser:close")

    class _KwOnlyParser(_StubParser):
        _parser_name = "kw_only_parser"

        def __init__(self, *, memory: object = None, extra: str = "ok") -> None:
            self.memory, self.extra = memory, extra

    mod_name = register_temp_module(
        monkeypatch, VOICE_VERSIONS=voice_versions, OTHER_VERSIONS=other_versions,
        create_worker_parser=lambda _m: _WorkerParser(), KwOnlyParser=_KwOnlyParser,
    )
    manifests = {
        "voice": ExtensionPackageManifest(id="voice", file_parsers=(f"{mod_name}:create_worker_parser",), migration_versions=f"{mod_name}:VOICE_VERSIONS", migration_schema="ext_worker_voice"),
        "other": ExtensionPackageManifest(id="other", migration_versions=f"{mod_name}:OTHER_VERSIONS", migration_schema="ext_worker_other"),
    }

    class _WorkerEng(_FakeEngine):
        def __init__(self) -> None:
            super().__init__(ctx_db_url=pg_db_url, run_migrations=False, events=events)

    orig_init, orig_close = _WorkerEng.initialize, _WorkerEng.close
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "voice,other")

    def fake_worker_main() -> None:
        async def _run() -> None:
            eng = _WorkerEng()
            await eng.initialize()
            assert eng._parser_registry is not None and "worker_asr" in eng._parser_registry.parsers
            await eng.close()

        asyncio.run(_run())

    run_with_worker_hooks(fake_worker_main, engine_cls=_WorkerEng, manifests=manifests)
    assert _WorkerEng.initialize is orig_init and _WorkerEng.close is orig_close
    assert events == ["engine:init", "parser:close", "engine:close"]
    assert query_scalar(pg_db_url, "SELECT to_regclass('ext_worker_voice.worker_voice_probe')") == "ext_worker_voice.worker_voice_probe"
    assert query_scalar(pg_db_url, "SELECT to_regclass('ext_worker_other.worker_other_should_skip')") is None

    sentinel_memory = object()
    parser = instantiate_file_parser(f"{mod_name}:KwOnlyParser", sentinel_memory)
    assert isinstance(parser, _KwOnlyParser) and parser.memory is sentinel_memory and parser.extra == "ok"
