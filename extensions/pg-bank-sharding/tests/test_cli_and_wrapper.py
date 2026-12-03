"""Real PostgreSQL tests for pg-bank-sharding CLI and /app/omh-bin/hindsight-admin wrapper."""

from __future__ import annotations

import asyncio
import hashlib
import os
import subprocess
import uuid
from collections.abc import Iterator
from pathlib import Path

import asyncpg
import pytest
from hindsight_api.admin.cli import RenameBankError
from hindsight_api.config import clear_config_cache
from hindsight_api.engine.cross_encoder import CrossEncoderModel
from hindsight_api.engine.embeddings import Embeddings
from hindsight_api.engine.memories import get_memories, set_memories
from hindsight_api.engine.memory_engine import MemoryEngine
from hindsight_api.engine.query_analyzer import DateparserQueryAnalyzer
from hindsight_api.engine.search.retrieval import set_default_graph_retriever
from hindsight_api.engine.task_backend import SyncTaskBackend
from hindsight_api.models import RequestContext
from hindsight_api.pg0 import EmbeddedPostgres

from pg_bank_sharding.cli import run_sharded_reembed, run_sharded_rename_bank
from pg_bank_sharding.memories import ShardedPostgresMemories

REPO_ROOT = Path(__file__).resolve().parents[3]
WRAPPER_PATH = REPO_ROOT / "docker" / "omh-bin" / "hindsight-admin"
VENV_BIN = Path(__file__).resolve().parents[1] / ".venv" / "bin"


@pytest.fixture(scope="module")
def pg_server_url() -> Iterator[str]:
    env_url = os.getenv("OMH_TEST_POSTGRES_URL", "").strip()
    if env_url:
        yield env_url
        return
    pg0 = EmbeddedPostgres(name=f"omh-sharding-cli-{os.getpid()}")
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
    db_name = f"omh_sharding_cli_{uuid.uuid4().hex[:10]}"

    async def _create_db() -> str:
        conn = await asyncpg.connect(pg_server_url)
        try:
            await conn.execute(f'CREATE DATABASE "{db_name}"')
        finally:
            await conn.close()
        prefix, _, _ = pg_server_url.rpartition("/")
        return f"{prefix}/{db_name}"

    async def _drop_db() -> None:
        conn = await asyncpg.connect(pg_server_url)
        try:
            await conn.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = $1 AND pid <> pg_backend_pid()",
                db_name,
            )
            await conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        finally:
            await conn.close()

    test_url = asyncio.run(_create_db())
    try:
        yield test_url
    finally:
        clear_config_cache()
        asyncio.run(_drop_db())


class _HashEmbeddings(Embeddings):
    def __init__(self, dim: int) -> None:
        self._dim = dim

    @property
    def provider_name(self) -> str:
        return "hash"

    @property
    def dimension(self) -> int:
        return self._dim

    async def initialize(self) -> None:
        return None

    async def encode(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for text in texts:
            vec = [0.0] * self._dim
            for tok in (text or "empty").lower().split():
                b = int.from_bytes(hashlib.blake2b(tok.encode("utf-8"), digest_size=4).digest(), "little") % self._dim
                vec[b] += 1.0
            norm = sum(v * v for v in vec) ** 0.5 or 1.0
            out.append([v / norm for v in vec])
        return out


class _NoopCrossEncoder(CrossEncoderModel):
    @property
    def provider_name(self) -> str:
        return "noop"

    async def initialize(self) -> None:
        return None

    async def predict(self, pairs: list[tuple[str, str]]) -> list[float]:
        return [0.5 for _ in pairs]


def _base_env(db_url: str, *, enabled: str = "pg_bank_sharding", mode: str = "all_new") -> dict[str, str]:
    env = os.environ.copy()
    env["HINDSIGHT_API_DATABASE_URL"] = db_url
    env["OMH_VENV_BIN"] = str(VENV_BIN)
    env["OMH_ENABLED_EXTENSIONS"] = enabled
    env["EXT_PG_BANK_SHARDING_MODE"] = mode
    env["EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS"] = "0"
    env.pop("_OMH_BOOTSTRAPPED", None)
    return env


def test_wrapper_routing_migrate_rename_reembed_and_backup_guard(
    pg_db_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise wrapper routing, pg-bank-sharding-admin migrate/rename-bank/reembed, and backup blocking."""
    env = _base_env(pg_db_url, enabled="pg_bank_sharding", mode="all_new")

    # 1. --help passes through both with extension enabled and disabled
    help_proc = subprocess.run([str(WRAPPER_PATH), "--help"], env=env, capture_output=True, text=True, check=False)
    assert help_proc.returncode == 0
    assert "run-db-migration" in help_proc.stdout
    disabled_help = subprocess.run(
        [str(WRAPPER_PATH), "--help"],
        env=_base_env(pg_db_url, enabled="", mode="none"),
        capture_output=True,
        text=True,
        check=False,
    )
    assert disabled_help.returncode == 0
    assert "run-db-migration" in disabled_help.stdout

    # 2. run-db-migration via wrapper invokes pg-bank-sharding-admin migrate and provisions routes table
    mig_proc = subprocess.run(
        [str(WRAPPER_PATH), "run-db-migration", "--schema", "public"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert mig_proc.returncode == 0, mig_proc.stderr
    assert "Migrated and synced pg_bank_sharding" in mig_proc.stdout

    # 3. Backup check passes BEFORE any sharded bank exists on schema
    safe_zip = tmp_path / "empty_schema.zip"
    safe_backup = subprocess.run(
        [str(WRAPPER_PATH), "backup", str(safe_zip), "--schema", "public"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert safe_backup.returncode == 0, safe_backup.stderr
    assert safe_zip.exists()

    # 4. Create both a legacy shared bank and a sharded bank via MemoryEngine
    async def _seed_banks() -> tuple[str, str]:
        monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS", "0")
        rc = RequestContext(internal=True)

        # Shared bank first (mode=none)
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "none")
        clear_config_cache()
        set_memories(ShardedPostgresMemories())
        set_default_graph_retriever(None)
        mem_shared = MemoryEngine(
            db_url=pg_db_url,
            memory_llm_provider="mock",
            memory_llm_api_key="",
            memory_llm_model="mock",
            embeddings=_HashEmbeddings(384),
            cross_encoder=_NoopCrossEncoder(),
            query_analyzer=DateparserQueryAnalyzer(),
            run_migrations=False,
            task_backend=SyncTaskBackend(),
        )
        await mem_shared.initialize()
        try:
            await mem_shared.retain_batch_async(
                "legacy-shared-bank",
                [{"content": "Legacy shared satellite telemetry in Bern."}],
                document_id="legacy-doc",
                request_context=rc,
            )
        finally:
            await get_memories().shutdown()
            await mem_shared.close()
            set_memories(None)

        # Sharded bank next (mode=all_new)
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "all_new")
        clear_config_cache()
        set_memories(ShardedPostgresMemories())
        set_default_graph_retriever(None)
        mem_sharded = MemoryEngine(
            db_url=pg_db_url,
            memory_llm_provider="mock",
            memory_llm_api_key="",
            memory_llm_model="mock",
            embeddings=_HashEmbeddings(384),
            cross_encoder=_NoopCrossEncoder(),
            query_analyzer=DateparserQueryAnalyzer(),
            run_migrations=False,
            task_backend=SyncTaskBackend(),
        )
        await mem_sharded.initialize()
        try:
            await mem_sharded.retain_batch_async(
                "shard-old-id",
                [{"content": "Sharded rocket nozzle telemetry in Munich."}],
                document_id="shard-doc",
                request_context=rc,
            )
            await mem_sharded.ensure_bank_profile("empty-shard-reembed", request_context=rc)
            async with (await mem_sharded._get_backend()).acquire() as conn:
                prefix = await conn.fetchval(
                    "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = 'shard-old-id'"
                )
                empty_prefix = await conn.fetchval(
                    "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = 'empty-shard-reembed'"
                )
            return str(prefix), str(empty_prefix)
        finally:
            await get_memories().shutdown()
            await mem_sharded.close()
            set_memories(None)

    shard_prefix, empty_shard_prefix = asyncio.run(_seed_banks())

    # 5. Now that a sharded bank exists, backup AND restore via wrapper are blocked cleanly
    blocked_backup = subprocess.run(
        [str(WRAPPER_PATH), "backup", str(tmp_path / "blocked.zip"), "-s", "public"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert blocked_backup.returncode != 0
    assert "pg_dump" in blocked_backup.stderr and "export-bank" in blocked_backup.stderr

    blocked_restore = subprocess.run(
        [str(WRAPPER_PATH), "restore", str(safe_zip), "--schema=public", "--yes"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert blocked_restore.returncode != 0
    assert "pg_dump" in blocked_restore.stderr

    # 6. rename-bank via wrapper: dry-run preserves route, live rename updates shard + routes table
    dry_proc = subprocess.run(
        [str(WRAPPER_PATH), "rename-bank", "--from", "shard-old-id", "--to", "shard-new-id", "--dry-run"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert dry_proc.returncode == 0, dry_proc.stderr
    assert "rolled back cleanly" in dry_proc.stdout

    live_proc = subprocess.run(
        [str(WRAPPER_PATH), "rename-bank", "--from", "shard-old-id", "--to", "shard-new-id"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert live_proc.returncode == 0, live_proc.stderr

    async def _verify_rename_and_collision() -> None:
        conn = await asyncpg.connect(pg_db_url)
        try:
            old_route = await conn.fetchval(
                "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                "WHERE tenant_schema = 'public' AND bank_id = 'shard-old-id'"
            )
            new_route = await conn.fetchval(
                "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                "WHERE tenant_schema = 'public' AND bank_id = 'shard-new-id'"
            )
            assert old_route is None and new_route == shard_prefix
            moved_rows = await conn.fetchval(
                f'SELECT COUNT(*) FROM "public"."{shard_prefix}_memory_units" WHERE bank_id = $1',
                "shard-new-id",
            )
            assert int(moved_rows or 0) >= 1
        finally:
            await conn.close()

        # Target collision must be rejected cleanly
        with pytest.raises(RenameBankError):
            await run_sharded_rename_bank(
                pg_db_url, "public", "legacy-shared-bank", "shard-new-id", dry_run=False
            )

    asyncio.run(_verify_rename_and_collision())

    # Shared legacy bank rename also succeeds cleanly through wrapper
    shared_rename = subprocess.run(
        [str(WRAPPER_PATH), "rename-bank", "--from", "legacy-shared-bank", "--to", "legacy-renamed"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert shared_rename.returncode == 0, shared_rename.stderr

    # repair-bank --all via wrapper succeeds on mixed schema without adding partial indexes for sharded banks
    repair_proc = subprocess.run(
        [str(WRAPPER_PATH), "repair-bank", "--all", "--schema", "public"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert repair_proc.returncode == 0, repair_proc.stderr

    # 7. Online reembed from 384 -> 768 dims re-embeds BOTH core and sharded tables + --finish via wrapper
    monkeypatch.setattr("pg_bank_sharding.cli.create_embeddings_from_env", lambda: _HashEmbeddings(768))
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    clear_config_cache()

    res_swap = asyncio.run(run_sharded_reembed(pg_db_url, ["public"], finish=False))
    assert len(res_swap) == 1
    assert res_swap[0].status == "swapped"
    assert res_swap[0].rows_embedded >= 2  # at least 1 shared + 1 sharded row re-embedded

    # Active reembed guard on empty swapped shard: stale 384-dim store under TTL=0 must NOT revert
    # embedding dimension, and re-running reembed repairs any manually mismatched empty shard.
    async def _verify_active_reembed_empty_shard_guard() -> None:
        from pg_bank_sharding.ddl import get_column_vector_dimension

        monkeypatch.setenv("EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS", "0")
        monkeypatch.setenv("HINDSIGHT_API_EMBEDDINGS_PROVIDER", "openai")
        monkeypatch.setenv("HINDSIGHT_API_EMBEDDINGS_OPENAI_DIMENSIONS", "384")
        clear_config_cache()
        stale_store = ShardedPostgresMemories()
        stale_store._core_dsn = pg_db_url
        try:
            await stale_store.ensure_bank_storage("empty-shard-reembed")
        finally:
            await stale_store.shutdown()
            monkeypatch.delenv("HINDSIGHT_API_EMBEDDINGS_PROVIDER", raising=False)
            monkeypatch.delenv("HINDSIGHT_API_EMBEDDINGS_OPENAI_DIMENSIONS", raising=False)
            clear_config_cache()

        conn = await asyncpg.connect(pg_db_url)
        try:
            assert (
                await get_column_vector_dimension(conn, "public", f"{empty_shard_prefix}_memory_units")
                == 768
            )
            await conn.execute(
                f'ALTER TABLE "public"."{empty_shard_prefix}_memory_units" '
                "ALTER COLUMN embedding TYPE vector(384)"
            )
        finally:
            await conn.close()

        await run_sharded_reembed(pg_db_url, ["public"], finish=False)
        conn = await asyncpg.connect(pg_db_url)
        try:
            assert (
                await get_column_vector_dimension(conn, "public", f"{empty_shard_prefix}_memory_units")
                == 768
            )
        finally:
            await conn.close()

    asyncio.run(_verify_active_reembed_empty_shard_guard())

    finish_proc = subprocess.run(
        [str(WRAPPER_PATH), "reembed", "--schema", "public", "--finish"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert finish_proc.returncode == 0, finish_proc.stderr
    assert "public: finished" in finish_proc.stdout

    async def _verify_reembed_768() -> None:
        conn = await asyncpg.connect(pg_db_url)
        try:
            for tbl_name in (
                "memory_units",
                "mental_models",
                f"{shard_prefix}_memory_units",
                f"{empty_shard_prefix}_memory_units",
            ):
                dim_val = await conn.fetchval(
                    """
                    SELECT a.atttypmod FROM pg_attribute a
                    JOIN pg_class c ON c.oid = a.attrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relname = $1 AND a.attname = 'embedding' AND NOT a.attisdropped
                    """,
                    tbl_name,
                )
                assert dim_val == 768, f"{tbl_name} expected 768 dims, got {dim_val}"

            # Ensure NO partial vector indexes were created on public.memory_units for the sharded bank (#4615)
            leaked_partials = await conn.fetchval(
                """
                SELECT COUNT(*) FROM pg_indexes
                WHERE schemaname = 'public' AND tablename = 'memory_units'
                  AND (indexdef LIKE '%shard-new-id%' OR indexdef LIKE '%shard-old-id%')
                """
            )
            assert int(leaked_partials or 0) == 0

            # Shard table must have a valid vector index over the new embedding column
            valid_shard_idx = await conn.fetchval(
                """
                SELECT COUNT(*) FROM pg_index i
                JOIN pg_class c ON c.oid = i.indexrelid
                JOIN pg_class t ON t.oid = i.indrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(i.indkey)
                WHERE n.nspname = 'public' AND t.relname = $1 AND a.attname = 'embedding' AND i.indisvalid
                """,
                f"{shard_prefix}_memory_units",
            )
            assert int(valid_shard_idx or 0) >= 1

            trig_exists = await conn.fetchval(
                """
                SELECT 1 FROM pg_trigger tg
                JOIN pg_class c ON c.oid = tg.tgrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public' AND c.relname = $1 AND tg.tgname = 'hindsight_reembed'
                """,
                f"{shard_prefix}_memory_units",
            )
            assert trig_exists is None
        finally:
            await conn.close()

    asyncio.run(_verify_reembed_768())

    # 8. Non-default tenant schema (`tenant_b`): shared bank sharing public's sharded bank_id + sharded reembed
    async def _seed_and_verify_tenant_b() -> None:
        from hindsight_api.config import HindsightConfig
        from hindsight_api.schema_context import _current_schema

        from pg_bank_sharding.cli import _run_cli_migrate

        conn = await asyncpg.connect(pg_db_url)
        try:
            await conn.execute('CREATE SCHEMA IF NOT EXISTS "tenant_b"')
        finally:
            await conn.close()

        monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
        clear_config_cache()
        await _run_cli_migrate(
            HindsightConfig.from_env(),
            schema="tenant_b",
            embedding_dimension=384,
            skip_extension_reconcile=False,
        )

        rc = RequestContext(internal=True)
        # Create a SHARED bank in tenant_b named 'shard-new-id' (same id as a SHARDED bank in public!)
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "none")
        clear_config_cache()
        set_memories(ShardedPostgresMemories())
        set_default_graph_retriever(None)
        mem_tb_shared = MemoryEngine(
            db_url=pg_db_url,
            memory_llm_provider="mock",
            memory_llm_api_key="",
            memory_llm_model="mock",
            embeddings=_HashEmbeddings(384),
            cross_encoder=_NoopCrossEncoder(),
            query_analyzer=DateparserQueryAnalyzer(),
            run_migrations=False,
            task_backend=SyncTaskBackend(),
        )
        await mem_tb_shared.initialize()
        tok = _current_schema.set("tenant_b")
        try:
            await mem_tb_shared.retain_batch_async(
                "shard-new-id",
                [{"content": "Tenant B shared bank reusing public sharded id."}],
                document_id="tb-shared-doc",
                request_context=rc,
            )
        finally:
            _current_schema.reset(tok)
            await get_memories().shutdown()
            await mem_tb_shared.close()
            set_memories(None)

        # Create a SHARDED bank in tenant_b
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "all_new")
        clear_config_cache()
        set_memories(ShardedPostgresMemories())
        set_default_graph_retriever(None)
        mem_tb_sharded = MemoryEngine(
            db_url=pg_db_url,
            memory_llm_provider="mock",
            memory_llm_api_key="",
            memory_llm_model="mock",
            embeddings=_HashEmbeddings(384),
            cross_encoder=_NoopCrossEncoder(),
            query_analyzer=DateparserQueryAnalyzer(),
            run_migrations=False,
            task_backend=SyncTaskBackend(),
        )
        await mem_tb_sharded.initialize()
        tok = _current_schema.set("tenant_b")
        try:
            await mem_tb_sharded.retain_batch_async(
                "tb-sharded-old",
                [{"content": "Tenant B sharded bank fact for rename and reembed."}],
                document_id="tb-shard-doc",
                request_context=rc,
            )
            async with (await mem_tb_sharded._get_backend()).acquire() as c:
                tb_prefix = await c.fetchval(
                    "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'tenant_b' AND bank_id = 'tb-sharded-old'"
                )
        finally:
            _current_schema.reset(tok)
            await get_memories().shutdown()
            await mem_tb_sharded.close()
            set_memories(None)

        # Renaming the shared bank in tenant_b succeeds despite 'shard-new-id' being sharded in public!
        await run_sharded_rename_bank(
            pg_db_url, "tenant_b", "shard-new-id", "tb-shared-renamed", dry_run=False
        )
        await run_sharded_rename_bank(
            pg_db_url, "tenant_b", "tb-sharded-old", "tb-sharded-new", dry_run=False
        )

        # Reembed tenant_b only and confirm zero partial indexes on tenant_b.memory_units for tb-sharded-new
        res_tb = await run_sharded_reembed(pg_db_url, ["tenant_b"], finish=False)
        assert res_tb[0].status == "swapped"
        await run_sharded_reembed(pg_db_url, ["tenant_b"], finish=True)

        conn = await asyncpg.connect(pg_db_url)
        try:
            leaked_tb = await conn.fetchval(
                """
                SELECT COUNT(*) FROM pg_indexes
                WHERE schemaname = 'tenant_b' AND tablename = 'memory_units'
                  AND indexdef LIKE '%tb-sharded-new%'
                """
            )
            assert int(leaked_tb or 0) == 0
            tb_dim = await conn.fetchval(
                """
                SELECT a.atttypmod FROM pg_attribute a
                JOIN pg_class c ON c.oid = a.attrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'tenant_b' AND c.relname = $1 AND a.attname = 'embedding' AND NOT a.attisdropped
                """,
                f"{tb_prefix}_memory_units",
            )
            assert tb_dim == 768
        finally:
            await conn.close()

    asyncio.run(_seed_and_verify_tenant_b())


def test_cli_migrate_supports_pg0_marker(pg_server_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify `_run_cli_migrate` and `_with_sharded_store` resolve `pg0://` markers cleanly."""
    from hindsight_api.config import HindsightConfig

    from pg_bank_sharding.cli import _run_cli_migrate, _with_sharded_store

    if not pg_server_url.startswith("postgresql://"):
        pytest.skip("Requires local pg0 server")

    pg0_url = f"pg0://omh-sharding-cli-{os.getpid()}/postgres"
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg0_url)
    monkeypatch.delenv("HINDSIGHT_API_MIGRATION_DATABASE_URL", raising=False)
    monkeypatch.delenv("EXT_PG_BANK_SHARDING_DATABASE_URL", raising=False)
    clear_config_cache()

    async def _verify_pg0() -> list[str]:
        schemas = await _run_cli_migrate(
            HindsightConfig.from_env(),
            schema="public",
            embedding_dimension=None,
            skip_extension_reconcile=True,
        )
        # Ensure `_with_sharded_store` propagates the resolved libpq DSN (not `pg0://`) to `get_memories()`
        async with _with_sharded_store(pg_server_url) as active_store:
            assert active_store._resolve_core_db_url() == pg_server_url
        return schemas

    try:
        schemas = asyncio.run(_verify_pg0())
        assert schemas == ["public"]
    finally:
        clear_config_cache()


def test_check_backup_defaults_to_public_even_when_env_schema_differs(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`check-backup` must inspect `public` by default to match upstream `backup`/`restore`."""
    from hindsight_api.migrations import run_migrations_for_schemas
    from hindsight_ext_composite.migrations import run_extension_migrations
    from typer.testing import CliRunner

    from pg_bank_sharding.cli import app
    from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
    from pg_bank_sharding.router import BankRoute, RouteStore, ShardingConfig

    async def _seed() -> None:
        await asyncio.to_thread(
            run_migrations_for_schemas, pg_db_url, ["public", "tenant_clean"], embedding_dimension=384, store_owned_memories=False
        )
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            database_url=pg_db_url,
        )
        conn = await asyncpg.connect(pg_db_url)
        store = RouteStore(ShardingConfig(mode="all_new", route_cache_ttl_seconds=0.0))
        try:
            route = await store.ensure_route(conn, "public", "sharded-backup-bank")
            assert isinstance(route, BankRoute) and route.is_sharded
        finally:
            store.close()
            await conn.close()

    asyncio.run(_seed())
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_SCHEMA", "tenant_clean")
    clear_config_cache()
    runner = CliRunner()
    try:
        # No --schema flag -> upstream `backup` targets `public`, so `check-backup` MUST block!
        res_default = runner.invoke(app, ["check-backup", "backup", "out.zip"])
        assert res_default.exit_code == 1
        assert "public" in res_default.output

        # Explicit `-stenant_clean` targets clean schema -> allowed!
        res_clean = runner.invoke(app, ["check-backup", "backup", "out.zip", "-stenant_clean"])
        assert res_clean.exit_code == 0
    finally:
        clear_config_cache()


def test_reembed_finish_drops_stray_column_and_rename_warns_on_index_error(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """reembed --finish cleans stray embedding_next without trigger; rename warns if index rebuild fails."""
    from hindsight_api.migrations import run_migrations_for_schemas
    from hindsight_ext_composite.migrations import run_extension_migrations

    from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "all_new")
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    clear_config_cache()

    async def _setup() -> str:
        await asyncio.to_thread(run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384)
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            database_url=pg_db_url,
        )
        set_memories(ShardedPostgresMemories())
        set_default_graph_retriever(None)
        mem = MemoryEngine(
            db_url=pg_db_url,
            memory_llm_provider="mock",
            memory_llm_api_key="",
            memory_llm_model="mock",
            embeddings=_HashEmbeddings(384),
            cross_encoder=_NoopCrossEncoder(),
            query_analyzer=DateparserQueryAnalyzer(),
            run_migrations=False,
            task_backend=SyncTaskBackend(),
        )
        await mem.initialize()
        rc = RequestContext(internal=True)
        try:
            await mem.retain_batch_async(
                "stray-shard-bank",
                [{"content": "Shard row for stray column and rename index warning tests."}],
                document_id="doc-1",
                request_context=rc,
            )
            store = get_memories()
            route = await store._resolve_route("stray-shard-bank", schema="public", use_cache=False)
            assert route is not None and route.table_prefix is not None
            prefix = route.table_prefix
        finally:
            await get_memories().shutdown()
            await mem.close()
            set_memories(None)
            set_default_graph_retriever(None)

        conn = await asyncpg.connect(pg_db_url)
        try:
            await conn.execute(
                f'ALTER TABLE "public"."{prefix}_memory_units" ADD COLUMN IF NOT EXISTS embedding_next vector(384)'
            )
            await conn.execute('INSERT INTO "public"."banks" (bank_id) VALUES ($1) ON CONFLICT DO NOTHING', "shared-warn-bank")
            from pg_bank_sharding.router import RouteStore, ShardingConfig

            shared_router = RouteStore(ShardingConfig(mode="none"))
            try:
                await shared_router.ensure_route(conn, "public", "shared-warn-bank")
            finally:
                shared_router.close()
        finally:
            await conn.close()
        return prefix

    prefix = asyncio.run(_setup())
    try:
        monkeypatch.setattr("pg_bank_sharding.cli.create_embeddings_from_env", lambda: _HashEmbeddings(384))
        clear_config_cache()
        finish_results = asyncio.run(run_sharded_reembed(pg_db_url, ["public"], finish=True))
        assert finish_results[0].status == "finished"

        async def _check_stray_dropped() -> None:
            conn = await asyncpg.connect(pg_db_url)
            try:
                has_next = await conn.fetchval(
                    """
                    SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'embedding_next'
                    """,
                    f"{prefix}_memory_units",
                )
                assert has_next is None
            finally:
                await conn.close()

        asyncio.run(_check_stray_dropped())

        async def _boom_reconcile(*_args, **_kwargs) -> None:
            raise RuntimeError("simulated post-commit index failure")

        monkeypatch.setattr(
            "hindsight_api.engine.vector_index_health.reconcile_bank_vector_indexes",
            _boom_reconcile,
        )
        capsys.readouterr()
        result = asyncio.run(
            run_sharded_rename_bank(pg_db_url, "public", "shared-warn-bank", "shared-renamed-warn", dry_run=False)
        )
        assert sum(result.values()) >= 1
        err_out = capsys.readouterr().err
        assert "The rename itself succeeded" in err_out

        # Renaming a legacy un-routed shared bank onto a bank ID with a stale 'deleted' tombstone
        # must clear the tombstone so future writes stay in shared storage instead of creating a new empty shard.
        async def _verify_unrouted_rename_clears_tombstone() -> None:
            conn = await asyncpg.connect(pg_db_url)
            try:
                await conn.execute(
                    'INSERT INTO "public"."banks" (bank_id) VALUES ($1) ON CONFLICT DO NOTHING',
                    "legacy-unrouted-bank",
                )
                await conn.execute(
                    "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes "
                    "(tenant_schema, bank_id, backend, table_prefix) "
                    "VALUES ('public', 'former-deleted-shard', 'deleted', NULL) "
                    "ON CONFLICT (tenant_schema, bank_id) DO UPDATE "
                    "SET backend = 'deleted', table_prefix = NULL"
                )
            finally:
                await conn.close()

            monkeypatch.setattr(
                "hindsight_api.engine.vector_index_health.reconcile_bank_vector_indexes",
                lambda *_args, **_kwargs: asyncio.sleep(0),
            )
            await run_sharded_rename_bank(
                pg_db_url, "public", "legacy-unrouted-bank", "former-deleted-shard", dry_run=False
            )

            conn = await asyncpg.connect(pg_db_url)
            try:
                tombstone_row = await conn.fetchval(
                    "SELECT backend FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = 'former-deleted-shard'"
                )
                assert tombstone_row is None
            finally:
                await conn.close()

        asyncio.run(_verify_unrouted_rename_clears_tombstone())

        # TTL > 0 negative-cache hit on target bank_id must NOT lose sharded stored files on rename,
        # and repeated asyncio.run(run_sharded_rename_bank(...)) with EXT_PG_BANK_SHARDING_DATABASE_URL
        # must cleanly close scoped _route_pool without "Event loop is closed".
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS", "30")
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_DATABASE_URL", pg_db_url)
        clear_config_cache()
        live_store = ShardedPostgresMemories()
        live_store._core_dsn = pg_db_url
        set_memories(live_store)
        try:
            from hindsight_api.engine.storage import bank_storage_prefix, create_file_storage

            async def _seed_file_and_prime_negative_cache() -> None:
                pool = await asyncpg.create_pool(pg_db_url, min_size=1, max_size=2)
                try:
                    storage = create_file_storage(storage_type="native", pool_getter=lambda: pool, schema="public")
                    old_key = f"{bank_storage_prefix('stray-shard-bank', 'public')}spec.pdf"
                    await storage.store(file_data=b"sharded-pdf-bytes", key=old_key)
                finally:
                    await pool.close()
                conn = await asyncpg.connect(pg_db_url)
                try:
                    await conn.execute(
                        f'UPDATE "public"."{prefix}_documents" SET file_storage_key = $1 WHERE id = $2 AND bank_id = $3',
                        f"{bank_storage_prefix('stray-shard-bank', 'public')}spec.pdf",
                        "doc-1",
                        "stray-shard-bank",
                    )
                finally:
                    await conn.close()
                # Populate live_store's negative cache for 'renamed-with-files' on this loop, then close its pool cleanly
                assert await live_store._resolve_route("renamed-with-files", schema="public", use_cache=True) is None
                if live_store._route_pool is not None:
                    await live_store._route_pool.close()
                    live_store._route_pool = None

            asyncio.run(_seed_file_and_prime_negative_cache())

            asyncio.run(
                run_sharded_rename_bank(pg_db_url, "public", "stray-shard-bank", "renamed-with-files", dry_run=False)
            )
            asyncio.run(
                run_sharded_rename_bank(pg_db_url, "public", "renamed-with-files", "renamed-loop-2", dry_run=False)
            )

            async def _verify_surviving_file() -> None:
                pool = await asyncpg.create_pool(pg_db_url, min_size=1, max_size=2)
                try:
                    storage = create_file_storage(storage_type="native", pool_getter=lambda: pool, schema="public")
                    expected_key = f"{bank_storage_prefix('renamed-loop-2', 'public')}spec.pdf"
                    assert await storage.retrieve(expected_key) == b"sharded-pdf-bytes"
                finally:
                    await pool.close()
                hit, cached = live_store._route_store.cache.get_entry("public", "renamed-with-files")
                assert not hit or cached is None
                resolved = await live_store._resolve_route("renamed-loop-2", schema="public", use_cache=True)
                assert resolved is not None and resolved.is_sharded
                await live_store.shutdown()

            asyncio.run(_verify_surviving_file())
        finally:
            try:
                asyncio.run(live_store.shutdown())
            finally:
                set_memories(None)
                monkeypatch.delenv("EXT_PG_BANK_SHARDING_DATABASE_URL", raising=False)
    finally:
        clear_config_cache()
