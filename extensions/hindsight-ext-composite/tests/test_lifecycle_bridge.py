"""PostgreSQL integration and lifecycle tests for OmhLifecycleBridgeHttpExtension."""

from __future__ import annotations

import asyncio
import os
import sys
import types
import uuid
from pathlib import Path
from typing import Iterator

import pytest
from hindsight_api.extensions import (
    DefenseAction,
    DefenseDecision,
    DefensePolicy,
    MemoryDefenseExtension,
    OperationValidatorExtension,
    ValidationResult,
)
from hindsight_api.extensions.context import DefaultExtensionContext
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from hindsight_ext_composite import (
    CompositeHttpExtension,
    ExtensionPackageManifest,
    OmhLifecycleBridgeHttpExtension,
)


def _create_temp_database(admin_url: str, db_name: str) -> str:
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with engine.connect() as conn:
            conn.execute(text(f'CREATE DATABASE "{db_name}"'))
    finally:
        engine.dispose()
    return make_url(admin_url).set(database=db_name).render_as_string(hide_password=False)


def _drop_temp_database(admin_url: str, db_name: str) -> None:
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with engine.connect() as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
    finally:
        engine.dispose()


@pytest.fixture(scope="module")
def pg_server_url() -> Iterator[str]:
    env_url = os.getenv("OMH_TEST_POSTGRES_URL", "").strip()
    if env_url:
        yield env_url
        return

    from hindsight_api.pg0 import EmbeddedPostgres

    pg0 = EmbeddedPostgres(name=f"omh-bridge-test-{os.getpid()}")
    url = asyncio.run(pg0.start())
    try:
        yield url
    finally:
        try:
            asyncio.run(pg0.stop())
        finally:
            try:
                pg0._get_pg0().drop()
            except Exception:
                pass


@pytest.fixture
def pg_db_url(pg_server_url: str) -> Iterator[str]:
    db_name = f"omh_bridge_test_{uuid.uuid4().hex[:12]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


def _write_revision(
    versions_dir: Path,
    *,
    filename: str,
    revision: str,
    upgrade_sql: str,
) -> None:
    versions_dir.mkdir(parents=True, exist_ok=True)
    (versions_dir / filename).write_text(
        f'''"""revision {revision}"""
from alembic import op

revision = {revision!r}
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute({upgrade_sql!r})


def downgrade() -> None:
    pass
''',
        encoding="utf-8",
    )


async def test_bridge_runs_manifest_migrations_after_pg0_url_resolves_and_bridges_lifecycle(
    pg_db_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    mod_name = f"_omh_bridge_fixture_{uuid.uuid4().hex[:8]}"
    versions_a = tmp_path / "pkg_a_versions"
    versions_b = tmp_path / "pkg_b_versions"
    _write_revision(
        versions_a,
        filename="0001_a.py",
        revision="a_0001",
        upgrade_sql="CREATE TABLE ext_bridge_a (id TEXT PRIMARY KEY)",
    )
    _write_revision(
        versions_b,
        filename="0001_b.py",
        revision="b_0001",
        upgrade_sql="CREATE TABLE ext_bridge_b (id TEXT PRIMARY KEY)",
    )

    hook_calls: list[tuple[str, str]] = []

    async def _custom_hook(context, manifest) -> None:
        hook_calls.append((manifest.id, context._memory_engine.db_url))

    mod = types.ModuleType(mod_name)
    mod.VERSIONS_A = versions_a  # type: ignore[attr-defined]
    mod.VERSIONS_B = lambda: versions_b  # type: ignore[attr-defined]
    mod.custom_hook = _custom_hook  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, mod_name, mod)

    manifests = {
        "alpha": ExtensionPackageManifest(
            id="alpha",
            extensions={"operation_validator": "fake:Validator"},
            migration_versions=f"{mod_name}:VERSIONS_A",
        ),
        "beta": ExtensionPackageManifest(
            id="beta",
            requires=("alpha",),
            extensions={"memory_defense": "fake:Defense"},
            migration_versions=f"{mod_name}:VERSIONS_B",
            migration_schema="ext_beta_schema",
        ),
        "gamma": ExtensionPackageManifest(
            id="gamma",
            requires=("beta",),
            extensions={"model_call": "fake:ModelCall"},
            migration_hook=f"{mod_name}:custom_hook",
        ),
    }

    class _FakeValidator(OperationValidatorExtension):
        async def validate_retain(self, ctx) -> ValidationResult:
            return ValidationResult.accept()

        async def validate_recall(self, ctx) -> ValidationResult:
            return ValidationResult.accept()

        async def validate_reflect(self, ctx) -> ValidationResult:
            return ValidationResult.accept()

        async def on_startup(self) -> None:
            events.append("validator:start")
            assert self.context is not None

        async def on_shutdown(self) -> None:
            events.append("validator:stop")

    class _FakeDefense(MemoryDefenseExtension):
        async def screen(
            self,
            *,
            policy: DefensePolicy,
            bank_id: str,
            document_id: str | None,
            content: str,
            tags: list[str],
        ) -> DefenseDecision:
            return DefenseDecision(action=DefenseAction.ALLOW)

        async def on_startup(self) -> None:
            events.append("defense:start")
            assert self.context is not None

        async def on_shutdown(self) -> None:
            events.append("defense:stop")

    class _FakeMemoryEngine:
        def __init__(self) -> None:
            # Simulates pre-initialize pg0 state: db_url starts as None until initialize() runs.
            self.db_url: str | None = None
            self._run_migrations = True
            self._operation_validator = _FakeValidator({})
            self._memory_defense = _FakeDefense({})
            self._ext_ctx = DefaultExtensionContext(database_url="pg0", memory_engine=self)

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", "pg0")
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "gamma,beta,alpha")

    from hindsight_ext_composite.composites import _iter_router_routes

    engine = _FakeMemoryEngine()
    bridge = OmhLifecycleBridgeHttpExtension(manifests=manifests)
    composite = CompositeHttpExtension(children=[bridge])
    router = composite.get_router(engine)  # type: ignore[arg-type]
    assert _iter_router_routes(router) == []

    # Simulate MemoryEngine.initialize() completing pg0 startup BEFORE http_extension.on_startup()
    engine.db_url = pg_db_url
    await composite.on_startup()

    assert events == ["validator:start", "defense:start"]
    assert hook_calls == [("gamma", pg_db_url)]

    verify_eng = create_engine(pg_db_url, poolclass=NullPool)
    try:
        with verify_eng.connect() as conn:
            assert conn.execute(text("SELECT to_regclass('public.ext_bridge_a')")).scalar() == "ext_bridge_a"
            assert (
                conn.execute(text("SELECT to_regclass('ext_beta_schema.ext_bridge_b')")).scalar()
                == "ext_beta_schema.ext_bridge_b"
            )
            assert conn.execute(text("SELECT version_num FROM alembic_version_ext_alpha")).scalars().all() == ["a_0001"]
            assert (
                conn.execute(
                    text("SELECT version_num FROM ext_beta_schema.alembic_version_ext_beta")
                ).scalars().all()
                == ["b_0001"]
            )
    finally:
        verify_eng.dispose()

    await composite.on_shutdown()
    assert events == ["validator:start", "defense:start", "defense:stop", "validator:stop"]


async def test_bridge_respects_run_migrations_false_and_propagates_shutdown_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []
    mod_name = f"_omh_bridge_skip_{uuid.uuid4().hex[:8]}"
    versions_dir = tmp_path / "never_run_versions"
    _write_revision(
        versions_dir,
        filename="0001_never.py",
        revision="never_0001",
        upgrade_sql="CREATE TABLE should_not_exist (id INT PRIMARY KEY)",
    )
    mod = types.ModuleType(mod_name)
    mod.VERSIONS = versions_dir  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, mod_name, mod)

    manifests = {
        "alpha": ExtensionPackageManifest(
            id="alpha",
            extensions={"operation_validator": "fake:V"},
            migration_versions=f"{mod_name}:VERSIONS",
        )
    }

    class _FailingShutdownValidator(OperationValidatorExtension):
        async def validate_retain(self, ctx) -> ValidationResult:
            return ValidationResult.accept()

        async def validate_recall(self, ctx) -> ValidationResult:
            return ValidationResult.accept()

        async def validate_reflect(self, ctx) -> ValidationResult:
            return ValidationResult.accept()

        async def on_startup(self) -> None:
            events.append("start")

        async def on_shutdown(self) -> None:
            events.append("stop")
            raise RuntimeError("boom on shutdown")

    class _FakeMemoryEngine:
        def __init__(self) -> None:
            self.db_url = "sqlite:///not-pg.db"
            self._run_migrations = False
            self._operation_validator = _FailingShutdownValidator({})
            self._memory_defense = None
            self._ext_ctx = DefaultExtensionContext(database_url=self.db_url, memory_engine=self)

    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "alpha")
    engine = _FakeMemoryEngine()
    bridge = OmhLifecycleBridgeHttpExtension(manifests=manifests)
    bridge.get_router(engine)  # type: ignore[arg-type]

    # _run_migrations=False skips SQL migration (otherwise sqlite URL would fail PG check),
    # while still bridging runtime on_startup / on_shutdown.
    await bridge.on_startup()
    assert events == ["start"]

    with pytest.raises(RuntimeError, match="boom on shutdown"):
        await bridge.on_shutdown()
    assert events == ["start", "stop"]
