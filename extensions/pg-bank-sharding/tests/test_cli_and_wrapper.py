"""Real PostgreSQL tests for pg-bank-sharding CLI and /app/omh-bin/hindsight-admin wrapper."""

from __future__ import annotations

import asyncio
import os
import subprocess
from contextlib import nullcontext
from pathlib import Path

import asyncpg
import pytest
from _omh_sharding_conftest import FakeEmbeddings, managed_engine, migrate_core_and_ext, pg_conn, route_prefix, temp_db
from hindsight_api.admin.cli import RenameBankError
from hindsight_api.config import HindsightConfig, clear_config_cache
from hindsight_api.engine.memories import get_memories, set_memories
from hindsight_api.engine.storage import bank_storage_prefix, create_file_storage
from hindsight_api.models import RequestContext
from hindsight_api.pg0 import EmbeddedPostgres
from typer.testing import CliRunner

from pg_bank_sharding.cli import _run_cli_migrate, _with_sharded_store, app, run_sharded_reembed, run_sharded_rename_bank
from pg_bank_sharding.ddl import get_column_vector_dimension
from pg_bank_sharding.memories import ShardedPostgresMemories
from pg_bank_sharding.router import BankRoute, RouteStore, ShardingConfig

REPO_ROOT = Path(__file__).resolve().parents[3]
WRAPPER_PATH = REPO_ROOT / "docker" / "omh-bin" / "hindsight-admin"
VENV_BIN = Path(__file__).resolve().parents[1] / ".venv" / "bin"


def _base_env(db_url: str, *, enabled: str = "pg_bank_sharding", mode: str = "all_new") -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "HINDSIGHT_API_DATABASE_URL": db_url,
            "OMH_VENV_BIN": str(VENV_BIN),
            "OMH_ENABLED_EXTENSIONS": enabled,
            "EXT_PG_BANK_SHARDING_MODE": mode,
            "EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS": "0",
        }
    )
    env.pop("_OMH_BOOTSTRAPPED", None)
    return env


def _run_wrapper(env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([str(WRAPPER_PATH), *args], env=env, capture_output=True, text=True, check=False)


def test_wrapper_routing_migrate_rename_reembed_and_backup_guard(
    pg_db_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _base_env(pg_db_url, enabled="pg_bank_sharding", mode="all_new")

    for h_env in (env, _base_env(pg_db_url, enabled="", mode="none")):
        proc = _run_wrapper(h_env, "--help")
        assert proc.returncode == 0 and "run-db-migration" in proc.stdout

    mig_proc = _run_wrapper(env, "run-db-migration", "--schema", "public")
    assert mig_proc.returncode == 0 and "Migrated and synced pg_bank_sharding" in mig_proc.stdout, mig_proc.stderr

    safe_zip = tmp_path / "empty_schema.zip"
    safe_backup = _run_wrapper(env, "backup", str(safe_zip), "--schema", "public")
    assert safe_backup.returncode == 0 and safe_zip.exists(), safe_backup.stderr

    async def _seed_banks() -> tuple[str, str]:
        rc = RequestContext(internal=True)
        async with managed_engine(pg_db_url, mode="none") as mem_shared:
            await mem_shared.retain_batch_async(
                "legacy-shared-bank", [{"content": "Legacy shared satellite telemetry in Bern."}], document_id="legacy-doc", request_context=rc
            )
        async with managed_engine(pg_db_url, mode="all_new") as mem_sharded:
            await mem_sharded.retain_batch_async(
                "shard-old-id", [{"content": "Sharded rocket nozzle telemetry in Munich."}], document_id="shard-doc", request_context=rc
            )
            await mem_sharded.ensure_bank_profile("empty-shard-reembed", request_context=rc)
            async with (await mem_sharded._get_backend()).acquire() as conn:
                return str(await route_prefix(conn, "shard-old-id")), str(await route_prefix(conn, "empty-shard-reembed"))

    shard_prefix, empty_shard_prefix = asyncio.run(_seed_banks())

    blocked_backup = _run_wrapper(env, "backup", str(tmp_path / "blocked.zip"), "-s", "public")
    assert blocked_backup.returncode != 0 and "pg_dump" in blocked_backup.stderr and "export-bank" in blocked_backup.stderr
    blocked_restore = _run_wrapper(env, "restore", str(safe_zip), "--schema=public", "--yes")
    assert blocked_restore.returncode != 0 and "pg_dump" in blocked_restore.stderr

    dry_proc = _run_wrapper(env, "rename-bank", "--from", "shard-old-id", "--to", "shard-new-id", "--dry-run")
    assert dry_proc.returncode == 0 and "rolled back cleanly" in dry_proc.stdout, dry_proc.stderr
    live_proc = _run_wrapper(env, "rename-bank", "--from", "shard-old-id", "--to", "shard-new-id")
    assert live_proc.returncode == 0, live_proc.stderr

    async def _verify_rename_and_collision() -> None:
        async with pg_conn(pg_db_url) as conn:
            assert await route_prefix(conn, "shard-old-id") is None
            assert await route_prefix(conn, "shard-new-id") == shard_prefix
            moved = await conn.fetchval(f'SELECT COUNT(*) FROM "public"."{shard_prefix}_memory_units" WHERE bank_id = $1', "shard-new-id")
            assert int(moved or 0) >= 1
        with pytest.raises(RenameBankError):
            await run_sharded_rename_bank(pg_db_url, "public", "legacy-shared-bank", "shard-new-id", dry_run=False)

    asyncio.run(_verify_rename_and_collision())
    assert _run_wrapper(env, "rename-bank", "--from", "legacy-shared-bank", "--to", "legacy-renamed").returncode == 0
    assert _run_wrapper(env, "repair-bank", "--all", "--schema", "public").returncode == 0

    monkeypatch.setattr("pg_bank_sharding.cli.create_embeddings_from_env", lambda: FakeEmbeddings(768))
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    clear_config_cache()

    res_swap = asyncio.run(run_sharded_reembed(pg_db_url, ["public"], finish=False))
    assert len(res_swap) == 1 and res_swap[0].status == "swapped" and res_swap[0].rows_embedded >= 2

    async def _verify_active_reembed_empty_shard_guard() -> None:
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

        async with pg_conn(pg_db_url) as conn:
            assert await get_column_vector_dimension(conn, "public", f"{empty_shard_prefix}_memory_units") == 768
            await conn.execute(f'ALTER TABLE "public"."{empty_shard_prefix}_memory_units" ALTER COLUMN embedding TYPE vector(384)')
        await run_sharded_reembed(pg_db_url, ["public"], finish=False)
        async with pg_conn(pg_db_url) as conn:
            assert await get_column_vector_dimension(conn, "public", f"{empty_shard_prefix}_memory_units") == 768

    asyncio.run(_verify_active_reembed_empty_shard_guard())

    finish_proc = _run_wrapper(env, "reembed", "--schema", "public", "--finish")
    assert finish_proc.returncode == 0 and "public: finished" in finish_proc.stdout, finish_proc.stderr

    async def _verify_reembed_768_and_tenant_b() -> None:
        async with pg_conn(pg_db_url) as conn:
            for tbl in ("memory_units", "mental_models", f"{shard_prefix}_memory_units", f"{empty_shard_prefix}_memory_units"):
                assert await get_column_vector_dimension(conn, "public", tbl) == 768
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'memory_units' "
                "AND (indexdef LIKE '%shard-new-id%' OR indexdef LIKE '%shard-old-id%')"
            ) or 0) == 0
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM pg_index i JOIN pg_class t ON t.oid = i.indrelid "
                "JOIN pg_namespace n ON n.oid = t.relnamespace JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(i.indkey) "
                "WHERE n.nspname = 'public' AND t.relname = $1 AND a.attname = 'embedding' AND i.indisvalid",
                f"{shard_prefix}_memory_units",
            ) or 0) >= 1
            assert await conn.fetchval(
                "SELECT 1 FROM pg_trigger tg JOIN pg_class c ON c.oid = tg.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'public' AND c.relname = $1 AND tg.tgname = 'hindsight_reembed'",
                f"{shard_prefix}_memory_units",
            ) is None
            await conn.execute('CREATE SCHEMA IF NOT EXISTS "tenant_b"')

        monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
        clear_config_cache()
        await _run_cli_migrate(HindsightConfig.from_env(), schema="tenant_b", embedding_dimension=384, skip_extension_reconcile=False)
        rc = RequestContext(internal=True)
        async with managed_engine(pg_db_url, mode="none", schema="tenant_b") as mem_tb_shared:
            await mem_tb_shared.retain_batch_async(
                "shard-new-id", [{"content": "Tenant B shared bank reusing public sharded id."}], document_id="tb-shared-doc", request_context=rc
            )
        async with managed_engine(pg_db_url, mode="all_new", schema="tenant_b") as mem_tb_sharded:
            await mem_tb_sharded.retain_batch_async(
                "tb-sharded-old", [{"content": "Tenant B sharded bank fact for rename and reembed."}], document_id="tb-shard-doc", request_context=rc
            )
            async with (await mem_tb_sharded._get_backend()).acquire() as c:
                tb_prefix = await route_prefix(c, "tb-sharded-old", "tenant_b")

        await run_sharded_rename_bank(pg_db_url, "tenant_b", "shard-new-id", "tb-shared-renamed", dry_run=False)
        await run_sharded_rename_bank(pg_db_url, "tenant_b", "tb-sharded-old", "tb-sharded-new", dry_run=False)
        assert (await run_sharded_reembed(pg_db_url, ["tenant_b"], finish=False))[0].status == "swapped"
        await run_sharded_reembed(pg_db_url, ["tenant_b"], finish=True)

        async with pg_conn(pg_db_url) as conn:
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'tenant_b' AND tablename = 'memory_units' AND indexdef LIKE '%tb-sharded-new%'"
            ) or 0) == 0
            assert await get_column_vector_dimension(conn, "tenant_b", f"{tb_prefix}_memory_units") == 768

    asyncio.run(_verify_reembed_768_and_tenant_b())


def test_cli_migrate_supports_pg0_marker(
    pg_server_url: str, pg0_instance_name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    external_pg = bool(os.getenv("OMH_TEST_POSTGRES_URL", "").strip())
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", f"pg0://{pg0_instance_name}")
    monkeypatch.delenv("HINDSIGHT_API_MIGRATION_DATABASE_URL", raising=False)
    monkeypatch.delenv("EXT_PG_BANK_SHARDING_DATABASE_URL", raising=False)
    clear_config_cache()

    db_ctx = temp_db(pg_server_url) if external_pg else nullcontext(pg_server_url)
    try:
        with db_ctx as target_url:
            if external_pg:
                async def _ensure_external(self: EmbeddedPostgres) -> str:
                    assert self.name == pg0_instance_name
                    return target_url

                monkeypatch.setattr(EmbeddedPostgres, "ensure_running", _ensure_external)

            async def _verify_pg0() -> list[str]:
                schemas = await _run_cli_migrate(
                    HindsightConfig.from_env(), schema="public", embedding_dimension=None, skip_extension_reconcile=True
                )
                async with _with_sharded_store(target_url) as active_store:
                    assert active_store._resolve_core_db_url() == target_url
                return schemas

            assert asyncio.run(_verify_pg0()) == ["public"]
    finally:
        clear_config_cache()


def test_check_backup_defaults_to_public_even_when_env_schema_differs(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _seed() -> None:
        await migrate_core_and_ext(pg_db_url, ["public", "tenant_clean"], dim=384, store_owned=False)
        store = RouteStore(ShardingConfig(mode="all_new", route_cache_ttl_seconds=0.0))
        try:
            async with pg_conn(pg_db_url) as conn:
                route = await store.ensure_route(conn, "public", "sharded-backup-bank")
                assert isinstance(route, BankRoute) and route.is_sharded
        finally:
            store.close()

    asyncio.run(_seed())
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_SCHEMA", "tenant_clean")
    clear_config_cache()
    runner = CliRunner()
    try:
        res_default = runner.invoke(app, ["check-backup", "backup", "out.zip"])
        assert res_default.exit_code == 1 and "public" in res_default.output
        assert runner.invoke(app, ["check-backup", "backup", "out.zip", "-stenant_clean"]).exit_code == 0
    finally:
        clear_config_cache()


def test_reembed_finish_drops_stray_column_and_rename_warns_on_index_error(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "all_new")
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    clear_config_cache()

    async def _setup() -> str:
        await migrate_core_and_ext(pg_db_url, ["public"], dim=384)
        async with managed_engine(pg_db_url, mode="all_new") as mem:
            await mem.retain_batch_async(
                "stray-shard-bank", [{"content": "Shard row for stray column and rename index warning tests."}],
                document_id="doc-1", request_context=RequestContext(internal=True),
            )
            route = await get_memories()._resolve_route("stray-shard-bank", schema="public", use_cache=False)
            assert route is not None and route.table_prefix is not None
            prefix = route.table_prefix

        async with pg_conn(pg_db_url) as conn:
            await conn.execute(f'ALTER TABLE "public"."{prefix}_memory_units" ADD COLUMN IF NOT EXISTS embedding_next vector(384)')
            await conn.execute('INSERT INTO "public"."banks" (bank_id) VALUES ($1) ON CONFLICT DO NOTHING', "shared-warn-bank")
            shared_router = RouteStore(ShardingConfig(mode="none"))
            try:
                await shared_router.ensure_route(conn, "public", "shared-warn-bank")
            finally:
                shared_router.close()
        return prefix

    prefix = asyncio.run(_setup())
    try:
        monkeypatch.setattr("pg_bank_sharding.cli.create_embeddings_from_env", lambda: FakeEmbeddings(384))
        clear_config_cache()
        assert asyncio.run(run_sharded_reembed(pg_db_url, ["public"], finish=True))[0].status == "finished"

        async def _check_stray_dropped() -> None:
            async with pg_conn(pg_db_url) as conn:
                assert await conn.fetchval(
                    "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'embedding_next'",
                    f"{prefix}_memory_units",
                ) is None

        asyncio.run(_check_stray_dropped())

        async def _boom_reconcile(*_a, **_kw) -> None:
            raise RuntimeError("simulated post-commit index failure")

        monkeypatch.setattr("hindsight_api.engine.vector_index_health.reconcile_bank_vector_indexes", _boom_reconcile)
        capsys.readouterr()
        result = asyncio.run(run_sharded_rename_bank(pg_db_url, "public", "shared-warn-bank", "shared-renamed-warn", dry_run=False))
        assert sum(result.values()) >= 1 and "The rename itself succeeded" in capsys.readouterr().err

        async def _verify_unrouted_rename_clears_tombstone() -> None:
            async with pg_conn(pg_db_url) as conn:
                await conn.execute('INSERT INTO "public"."banks" (bank_id) VALUES ($1) ON CONFLICT DO NOTHING', "legacy-unrouted-bank")
                await conn.execute(
                    "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, bank_id, backend, table_prefix) "
                    "VALUES ('public', 'former-deleted-shard', 'deleted', NULL) "
                    "ON CONFLICT (tenant_schema, bank_id) DO UPDATE SET backend = 'deleted', table_prefix = NULL"
                )
            monkeypatch.setattr("hindsight_api.engine.vector_index_health.reconcile_bank_vector_indexes", lambda *_a, **_kw: asyncio.sleep(0))
            await run_sharded_rename_bank(pg_db_url, "public", "legacy-unrouted-bank", "former-deleted-shard", dry_run=False)
            async with pg_conn(pg_db_url) as conn:
                assert await conn.fetchval(
                    "SELECT backend FROM _omh_pg_bank_sharding.bank_storage_routes WHERE tenant_schema = 'public' AND bank_id = 'former-deleted-shard'"
                ) is None

        asyncio.run(_verify_unrouted_rename_clears_tombstone())

        monkeypatch.setenv("EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS", "30")
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_DATABASE_URL", pg_db_url)
        clear_config_cache()
        live_store = ShardedPostgresMemories()
        live_store._core_dsn = pg_db_url
        set_memories(live_store)
        try:
            async def _seed_file_and_prime_negative_cache() -> None:
                pool = await asyncpg.create_pool(pg_db_url, min_size=1, max_size=2)
                try:
                    storage = create_file_storage(storage_type="native", pool_getter=lambda: pool, schema="public")
                    await storage.store(file_data=b"sharded-pdf-bytes", key=f"{bank_storage_prefix('stray-shard-bank', 'public')}spec.pdf")
                finally:
                    await pool.close()
                async with pg_conn(pg_db_url) as conn:
                    await conn.execute(
                        f'UPDATE "public"."{prefix}_documents" SET file_storage_key = $1 WHERE id = $2 AND bank_id = $3',
                        f"{bank_storage_prefix('stray-shard-bank', 'public')}spec.pdf", "doc-1", "stray-shard-bank",
                    )
                assert await live_store._resolve_route("renamed-with-files", schema="public", use_cache=True) is None
                if live_store._route_pool is not None:
                    await live_store._route_pool.close()
                    live_store._route_pool = None

            asyncio.run(_seed_file_and_prime_negative_cache())
            asyncio.run(run_sharded_rename_bank(pg_db_url, "public", "stray-shard-bank", "renamed-with-files", dry_run=False))
            asyncio.run(run_sharded_rename_bank(pg_db_url, "public", "renamed-with-files", "renamed-loop-2", dry_run=False))

            async def _verify_surviving_file() -> None:
                pool = await asyncpg.create_pool(pg_db_url, min_size=1, max_size=2)
                try:
                    storage = create_file_storage(storage_type="native", pool_getter=lambda: pool, schema="public")
                    assert await storage.retrieve(f"{bank_storage_prefix('renamed-loop-2', 'public')}spec.pdf") == b"sharded-pdf-bytes"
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
