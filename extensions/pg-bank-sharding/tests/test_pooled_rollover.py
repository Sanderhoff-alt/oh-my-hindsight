"""Comprehensive real-PostgreSQL test suite for Issue #67 forward-only pooled rollover."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from conftest import (
    FakeEmbeddings,
    SqlSpyConn,
    col_names,
    managed_engine,
    migrate_core_and_ext,
    pg_conn,
    setup_sharding_db,
)
from hindsight_api._vector_index import index_using_clause
from hindsight_api.config import HindsightConfig, clear_config_cache
from hindsight_api.engine.memories import get_memories
from hindsight_api.engine.vector_index_health import (
    CoverageTrigger,
    apply_bank_index_plan,
    drop_orphaned_bank_indexes,
    plan_bank_vector_indexes,
    reconcile_bank_vector_indexes,
)
from hindsight_api.models import RequestContext
import hindsight_ext_composite
from hindsight_ext_composite.migrations import run_extension_migrations, version_table_name
from typer.testing import CliRunner

from pg_bank_sharding.cli import (
    _has_sharded_routes_for_schema,
    _run_seal_pool,
    _set_policy,
    _status,
    app as cli_app,
    run_sharded_reembed,
    run_sharded_rename_bank,
)
from pg_bank_sharding.ddl import all_shard_tables_exist, list_shard_tables_for_prefix
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.promotion import Promotion, PromotionWorker
from pg_bank_sharding.router import (
    BUCKETS_TABLE,
    ROUTES_SCHEMA,
    ROUTES_TABLE,
    fq_ident,
)
from pg_bank_sharding.shard_steps import ShardStep
from pg_bank_sharding.upgrade import reconcile_schema_templates_and_shards


async def _bank_partial_index_defs(
    conn: asyncpg.Connection, table_name: str, bank_id: str, schema: str = "public"
) -> list[asyncpg.Record]:
    iid = await conn.fetchval(f"SELECT internal_id FROM {fq_ident(schema, 'banks')} WHERE bank_id = $1", bank_id)
    suffix = str(iid).replace("-", "")[:16]
    return await conn.fetch(
        "SELECT pg_get_indexdef(ix.indexrelid) AS def, ix.indisvalid FROM pg_index ix "
        "JOIN pg_class ci ON ci.oid = ix.indexrelid JOIN pg_class t ON t.oid = ix.indrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = $1 AND t.relname = $2 AND ci.relname LIKE $3",
        schema,
        table_name,
        f"idx_mu_emb_%_{suffix}",
    )


def _run_ext_alembic(db_url: str, action: str, target: str) -> None:
    env_dir = Path(hindsight_ext_composite.__file__).resolve().parent / "_alembic_env"
    table_name = version_table_name(MANIFEST.id)
    schema = MANIFEST.migration_schema or ROUTES_SCHEMA
    cfg = AlembicConfig()
    for k, v in (
        ("script_location", str(env_dir).replace("%", "%%")),
        ("version_locations", str(MIGRATIONS_VERSIONS_DIR).replace("%", "%%")),
        ("sqlalchemy.url", db_url.replace("%", "%%")),
        ("path_separator", "os"),
        ("omh.version_table", table_name),
        ("version_table", table_name),
        ("omh.target_schema", schema),
        ("target_schema", schema),
    ):
        cfg.set_main_option(k, v)
    if action == "upgrade":
        alembic_command.upgrade(cfg, target)
    elif action == "downgrade":
        alembic_command.downgrade(cfg, target)
    else:
        raise ValueError(action)


async def _partial_index_names_on_table(conn: asyncpg.Connection, schema: str, table: str) -> list[str]:
    rows = await conn.fetch(
        "SELECT ci.relname AS name FROM pg_index ix "
        "JOIN pg_class t ON t.oid = ix.indrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "JOIN pg_class ci ON ci.oid = ix.indexrelid "
        "WHERE n.nspname = $1 AND t.relname = $2 AND ix.indpred IS NOT NULL AND ci.relname LIKE 'idx\\_mu\\_emb\\_%' "
        "ORDER BY ci.relname",
        schema,
        table,
    )
    return [r["name"] for r in rows]


async def _full_vector_index_names_on_table(conn: asyncpg.Connection, schema: str, table: str) -> list[str]:
    rows = await conn.fetch(
        "SELECT ci.relname AS name FROM pg_index ix "
        "JOIN pg_class t ON t.oid = ix.indrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "JOIN pg_class ci ON ci.oid = ix.indexrelid "
        "JOIN pg_am am ON am.oid = ci.relam "
        "WHERE n.nspname = $1 AND t.relname = $2 AND ix.indpred IS NULL "
        "  AND am.amname IN ('hnsw', 'diskann', 'vchordrq', 'scann', 'ivfflat') "
        "ORDER BY ci.relname",
        schema,
        table,
    )
    return [r["name"] for r in rows]


# ---------------------------------------------------------------------------
# Category 1: Config, 0004 upgrade/downgrade round-trip, pool_max_banks=0
# ---------------------------------------------------------------------------


async def test_cat1_migration_0004_roundtrip_and_zero_regression(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 0004 upgrade -> verify constraints/indexes -> downgrade to 0003 -> re-upgrade to head
    await run_extension_migrations(
        MANIFEST.id, version_locations=MIGRATIONS_VERSIONS_DIR, schema=MANIFEST.migration_schema, database_url=pg_db_url
    )
    async with pg_conn(pg_db_url) as conn:
        assert await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", BUCKETS_TABLE)
        # Multiple 'pooled' rows may share the same table_prefix
        await conn.execute(
            f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix) "
            "VALUES ('public', 'p1', 'pooled', 'pool_0001'), ('public', 'p2', 'pooled', 'pool_0001')"
        )
        # Dedicated 'sharded' prefix remains unique
        await conn.execute(
            f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix) "
            "VALUES ('public', 's1', 'sharded', 'bank_aaaa1111')"
        )
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix) "
                "VALUES ('public', 's2', 'sharded', 'bank_aaaa1111')"
            )
        # At most one active bucket per tenant
        await conn.execute(f"INSERT INTO {BUCKETS_TABLE} (tenant_schema, table_prefix, state) VALUES ('public', '', 'active')")
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                f"INSERT INTO {BUCKETS_TABLE} (tenant_schema, table_prefix, state) VALUES ('public', 'pool_0001', 'active')"
            )
        # Clean pooled rows before downgrading to 0003
        await conn.execute(f"DELETE FROM {ROUTES_TABLE}")

    await asyncio.to_thread(_run_ext_alembic, pg_db_url, "downgrade", "0003_online_promotion")
    async with pg_conn(pg_db_url) as conn:
        assert not await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", BUCKETS_TABLE)
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix) "
                "VALUES ('public', 'p1', 'pooled', 'pool_0001')"
            )
    await asyncio.to_thread(_run_ext_alembic, pg_db_url, "upgrade", "head")
    async with pg_conn(pg_db_url) as conn:
        assert await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", BUCKETS_TABLE)

    # pool_max_banks=0 disables rollover cleanly (zero regression)
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "0")
    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        for i in range(4):
            await mem.retain_batch_async(f"zero-{i}", [{"content": f"fact {i}"}], request_context=rc)
    async with pg_conn(pg_db_url) as conn:
        backends = await conn.fetch(f"SELECT backend, table_prefix FROM {ROUTES_TABLE}")
        assert backends and all(r["backend"] == "shared" and r["table_prefix"] is None for r in backends)
        assert await conn.fetchval(f"SELECT COUNT(*) FROM {BUCKETS_TABLE}") == 0


# ---------------------------------------------------------------------------
# Category 2: Admission, legacy counting, knowledge bank exclusion, concurrency, capacity cap
# ---------------------------------------------------------------------------


async def test_cat2_admission_legacy_kb_exclusion_concurrent_rollover_and_capacity_cap(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)

    # Seed 2 legacy unrouted memory banks and 2 knowledge banks directly in core `banks`
    async with pg_conn(pg_db_url) as conn:
        await conn.execute("INSERT INTO public.banks (bank_id, kind) VALUES ('legacy-1', 'memory'), ('legacy-2', 'memory')")
        await conn.execute("INSERT INTO public.banks (bank_id, kind) VALUES ('kb-1', 'knowledge'), ('kb-2', 'knowledge')")

    # pool_max_banks = 2 -> legacy-1 & legacy-2 already fill pool 0, while kb-1 & kb-2 are excluded!
    # So the very first new memory bank rolls over to pool_0001.
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "2")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MAX_SHARDED_BANKS", "2")  # allow pool_0001 and pool_0002 (2 pools total)
    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        # Concurrent admission of 6 brand-new banks triggers monotonic rollovers up to capacity cap
        await asyncio.gather(
            *(
                mem.retain_batch_async(f"new-{i}", [{"content": f"concurrent fact {i}"}], request_context=rc)
                for i in range(6)
            )
        )

    async with pg_conn(pg_db_url) as conn:
        buckets = await conn.fetch(
            f"SELECT table_prefix, state FROM {BUCKETS_TABLE} WHERE tenant_schema='public' ORDER BY table_prefix"
        )
        # pool 0 sealed, pool_0001 sealed, pool_0002 active (cap=2 hit when pool_0002 filled -> soft fallback!)
        assert [(b["table_prefix"], b["state"]) for b in buckets] == [
            ("", "sealed"),
            ("pool_0001", "sealed"),
            ("pool_0002", "active"),
        ]
        # Verify pool_0001 has exactly 2 banks, pool_0002 has 4 banks (2 normal + 2 soft-cap fallback)
        p1_cnt = await conn.fetchval(
            f"SELECT COUNT(*) FROM {ROUTES_TABLE} WHERE backend='pooled' AND table_prefix='pool_0001'"
        )
        p2_cnt = await conn.fetchval(
            f"SELECT COUNT(*) FROM {ROUTES_TABLE} WHERE backend='pooled' AND table_prefix='pool_0002'"
        )
        assert p1_cnt == 2
        assert p2_cnt == 4
        # No full-table vector index on either pool
        assert await _full_vector_index_names_on_table(conn, "public", "pool_0001_memory_units") == []
        assert await _full_vector_index_names_on_table(conn, "public", "pool_0002_memory_units") == []
    assert any("Pooled rollover capacity cap reached" in rec.message for rec in caplog.records)


# ---------------------------------------------------------------------------
# Category 3: E2E lifecycle + partial vector indexes (eager & threshold) + orphan cleanup
# ---------------------------------------------------------------------------


async def test_cat3_e2e_pooled_lifecycle_partial_indexes_and_orphan_sweep(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "1")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)

    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        store = get_memories()
        await mem.retain_batch_async("pool0-b", [{"content": "Native pool zero rocket launch."}], request_context=rc)
        await mem.retain_batch_async("pool1-b", [{"content": "Pooled bank alpine skiing in Zurich."}], request_context=rc)

        assert store.backend_name_for("pool0-b") == "postgres"
        assert store.backend_name_for("pool1-b") == "pg_bank_sharding:pooled"

        recalled = await mem.recall_async("pool1-b", "alpine skiing Zurich", request_context=rc)
        assert recalled.results

        async with pg_conn(pg_db_url) as conn:
            # Eager partial indexes exist on pool_0001_memory_units (not on native memory_units)
            p1_idxs = await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")
            p0_idxs = await _partial_index_names_on_table(conn, "public", "memory_units")
            assert len(p1_idxs) == 3
            assert len(p0_idxs) == 3  # only pool0-b
            assert set(p1_idxs).isdisjoint(p0_idxs)

            # Plan should see all 3 healthy on pool_0001_memory_units
            plan = await plan_bank_vector_indexes(conn, "public", "pool1-b", trigger=CoverageTrigger.FULL)
            assert plan.is_empty and plan.already_present == 3

            # Drop one index and reconcile -> rebuilt on pool_0001_memory_units
            victim = p1_idxs[0]
            await conn.execute(f'DROP INDEX "public"."{victim}"')
            plan2 = await plan_bank_vector_indexes(conn, "public", "pool1-b", trigger=CoverageTrigger.FULL)
            assert len(plan2.to_build) == 1
            res = await apply_bank_index_plan(conn, "public", index_using_clause("pgvector"), plan2)
            assert res.created == 1 and res.failed == 0
            assert victim in await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")

            # Threshold mode: VECTOR_INDEX_MIN_ROWS=50 -> keep_bound >= 25 > actual rows, drops all 3 partial indexes
            monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "50")
            clear_config_cache()
            res_drop = await reconcile_bank_vector_indexes(conn, "public", "pool1-b", index_using_clause("pgvector"))
            assert res_drop.dropped == 3
            assert await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units") == []

            # Add more rows and set threshold=2 -> SyncTaskBackend automatically runs vector_index_maintenance
            # and builds the partial index on pool_0001_memory_units during retain!
            monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "2")
            clear_config_cache()
            await mem.retain_batch_async(
                "pool1-b",
                [{"content": "Swiss trains run punctually across Bern and Geneva."}],
                request_context=rc,
            )
            # Reconcile confirms the partial index exists and is healthy on pool_0001_memory_units
            res_build = await reconcile_bank_vector_indexes(conn, "public", "pool1-b", index_using_clause("pgvector"))
            assert (res_build.created + res_build.already_present) >= 1
            assert len(await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")) >= 1

            # Create an orphaned partial index on pool_0001_memory_units and verify drop_orphaned_bank_indexes sweeps it
            orphan_name = "idx_mu_emb_w_deadbeef00001111"
            await conn.execute(
                f'CREATE INDEX "{orphan_name}" ON public.pool_0001_memory_units '
                "USING hnsw (embedding vector_cosine_ops) WHERE fact_type = 'world' AND bank_id = 'ghost'"
            )
            dry_orphans = await drop_orphaned_bank_indexes(conn, "public", dry_run=True)
            assert orphan_name in dry_orphans
            dropped = await drop_orphaned_bank_indexes(conn, "public", dry_run=False)
            assert orphan_name in dropped
            assert orphan_name not in await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")


# ---------------------------------------------------------------------------
# Category 4: Pooled bank deletion, active/native guards, sealed pool GC, crash recovery, promo guard
# ---------------------------------------------------------------------------


async def test_cat4_deletion_gc_invariants_and_crash_recovery(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "2")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)

    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        store = get_memories()
        # Fill pool 0 (b0a, b0b), pool_0001 (b1a, b1b), and open pool_0002 (b2a) so pool_0001 is sealed
        for bid in ("b0a", "b0b", "b1a", "b1b", "b2a"):
            await mem.retain_batch_async(bid, [{"content": f"Content for {bid}"}], request_context=rc)

        # 1. Deleting b1a keeps pool_0001 alive because sibling b1b still lives there
        await mem.delete_bank("b1a", delete_bank_profile=True, request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            assert await all_shard_tables_exist(conn, "public", "pool_0001")
            assert await conn.fetchval(f"SELECT state FROM {BUCKETS_TABLE} WHERE table_prefix='pool_0001'") == "sealed"
            assert await conn.fetchval(f"SELECT backend FROM {ROUTES_TABLE} WHERE bank_id='b1a'") == "deleted"
            assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id='b1a'") == 0
            assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id='b1b'") > 0

        # 2. Simulate active promotion_source_prefix blocking GC of pool_0001 even when empty
        async with pg_conn(pg_db_url) as conn:
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix, promotion_source_prefix) "
                "VALUES ('public', 'blocker-bank', 'sharded', 'bank_beef0001', 'pool_0001')"
            )
        await mem.delete_bank("b1b", delete_bank_profile=True, request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            # Blocked by promotion_source_prefix!
            assert await all_shard_tables_exist(conn, "public", "pool_0001")
            assert await conn.fetchval(f"SELECT state FROM {BUCKETS_TABLE} WHERE table_prefix='pool_0001'") == "sealed"
            # Clear blocker and run GC via worker recovery
            await conn.execute(f"DELETE FROM {ROUTES_TABLE} WHERE bank_id='blocker-bank'")
        await PromotionWorker(store)._recover_pending(await store._ensure_coord_pool())
        async with pg_conn(pg_db_url) as conn:
            assert await list_shard_tables_for_prefix(conn, "public", "pool_0001") == []
            assert await conn.fetchval(f"SELECT state FROM {BUCKETS_TABLE} WHERE table_prefix='pool_0001'") == "dropped"

        # 3. Deleting all banks in ACTIVE pool_0002 must NOT drop pool_0002
        await mem.delete_bank("b2a", delete_bank_profile=True, request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            assert await all_shard_tables_exist(conn, "public", "pool_0002")
            assert await conn.fetchval(f"SELECT state FROM {BUCKETS_TABLE} WHERE table_prefix='pool_0002'") == "active"

        # 4. Deleting all banks in sealed native pool 0 must NEVER drop native core tables
        await mem.delete_bank("b0a", delete_bank_profile=True, request_context=rc)
        await mem.delete_bank("b0b", delete_bank_profile=True, request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval("SELECT to_regclass('public.memory_units') IS NOT NULL")
            assert await conn.fetchval(f"SELECT state FROM {BUCKETS_TABLE} WHERE table_prefix=''") == "sealed"

        # 5. Monotonic prefix: rolling over past pool_0002 creates pool_0003 (never reuses dropped pool_0001)
        for bid in ("b2-new-1", "b2-new-2", "b3-new-1"):
            await mem.retain_batch_async(bid, [{"content": f"New bank {bid}"}], request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval(f"SELECT table_prefix FROM {ROUTES_TABLE} WHERE bank_id='b3-new-1'") == "pool_0003"

        # 6. Crash recovery from state='dropping'
        await mem.delete_bank("b2-new-1", delete_bank_profile=True, request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            # Force pool_0002 to 'dropping' with half-dropped tables to simulate crash mid-drop
            await conn.execute(f"DELETE FROM {ROUTES_TABLE} WHERE bank_id='b2-new-2'")
            await conn.execute(f"UPDATE {BUCKETS_TABLE} SET state='dropping' WHERE table_prefix='pool_0002'")
            await conn.execute("DROP TABLE IF EXISTS public.pool_0002_memory_links CASCADE")
        await PromotionWorker(store)._recover_pending(await store._ensure_coord_pool())
        async with pg_conn(pg_db_url) as conn:
            assert await list_shard_tables_for_prefix(conn, "public", "pool_0002") == []
            assert await conn.fetchval(f"SELECT state FROM {BUCKETS_TABLE} WHERE table_prefix='pool_0002'") == "dropped"


# ---------------------------------------------------------------------------
# Category 5: Online Promotion from pool_0001 -> bank_<hex> (CDC, cleanup GC, abort, crash recovery, worker, dry-run)
# ---------------------------------------------------------------------------


async def test_cat5_online_promotion_from_pool_cdc_abort_recovery_and_worker(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "2")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS", "2")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)

    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        store = get_memories()
        # Fill pool 0 (p0a, p0b), pool_0001 (promo-bank, sibling-bank), pool_0002 (p2a) -> pool_0001 sealed!
        for bid in ("p0a", "p0b"):
            await mem.retain_batch_async(bid, [{"content": f"Pool 0 fact for {bid}"}], request_context=rc)
        await mem.retain_batch_async(
            "promo-bank",
            [{"content": "Alice builds electric aircraft in Munich. Bob tests turbines in Hamburg."}],
            document_id="doc-1",
            request_context=rc,
        )
        await mem.retain_batch_async(
            "sibling-bank",
            [{"content": "Sibling stays safely in pool_0001."}],
            document_id="sib-1",
            request_context=rc,
        )
        await mem.retain_batch_async("p2a", [{"content": "Pool 2 anchor bank."}], request_context=rc)

        # 1. Dry-run report on pooled bank reports rows from pool_0001_*
        dry = await Promotion(store).run("promo-bank", "public", dry_run=True)
        assert dry["source_prefix"] == "pool_0001"
        assert dry["rows"]["memory_units"] >= 1
        assert dry["rows"]["documents"] == 1

        # 2. Pre-cutover abort keeps backend='pooled' and preserves table_prefix='pool_0001'
        async with pg_conn(pg_db_url) as conn:
            abort_job = Promotion(store)
            abort_job.bank, abort_job.schema = "sibling-bank", "public"
            abort_job.prefix, abort_job.attempt = "bank_ab010001", "att-abort"
            await abort_job._admit_promotion(conn, automatic=False)
            assert abort_job.source_prefix == "pool_0001"
            await abort_job.abort(conn, "simulated pre-cutover failure")
            row = await conn.fetchrow(
                f"SELECT backend, table_prefix, promotion_prefix, promotion_source_prefix, migration_state "
                f"FROM {ROUTES_TABLE} WHERE bank_id='sibling-bank'"
            )
            assert row["backend"] == "pooled"
            assert row["table_prefix"] == "pool_0001"
            assert row["promotion_prefix"] is None
            assert row["promotion_source_prefix"] is None
            assert row["migration_state"] == "failed"
            assert await list_shard_tables_for_prefix(conn, "public", "bank_ab010001") == []
            # Reset sibling-bank to idle for later tests
            await conn.execute(
                f"UPDATE {ROUTES_TABLE} SET migration_state='idle', retry_after=NULL WHERE bank_id='sibling-bank'"
            )

        # 3. Full online promotion of promo-bank from pool_0001 -> bank_<hex> with concurrent writes to promo & sibling
        promo_task = asyncio.create_task(Promotion(store).run("promo-bank", "public"))
        await asyncio.sleep(0.05)
        await mem.retain_batch_async(
            "promo-bank", [{"content": "Carol launches orbital satellites from Toulouse."}], document_id="doc-2", request_context=rc
        )
        await mem.retain_batch_async(
            "sibling-bank", [{"content": "Sibling second write during promotion."}], document_id="sib-2", request_context=rc
        )
        promo_res = await promo_task
        assert promo_res["backend"] == "sharded"
        ded_prefix = promo_res["table_prefix"]
        assert ded_prefix.startswith("bank_")

        # Verify promo-bank moved cleanly, partial HNSW dropped from pool_0001_memory_units, sibling intact
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id='promo-bank'") == 0
            assert await conn.fetchval(f"SELECT COUNT(*) FROM public.{ded_prefix}_memory_units WHERE bank_id='promo-bank'") >= 2
            assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id='sibling-bank'") >= 2
            # Only sibling-bank's 3 partial indexes remain on pool_0001_memory_units
            assert len(await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")) == 3
            assert await conn.fetchval("SELECT COUNT(*) FROM pg_trigger WHERE tgname='omh_promotion_capture'") == 0
            assert await conn.fetchval(f"SELECT promotion_source_prefix FROM {ROUTES_TABLE} WHERE bank_id='promo-bank'") is None
        assert (await mem.recall_async("promo-bank", "orbital satellites Toulouse", request_context=rc)).results
        assert (await mem.recall_async("sibling-bank", "Sibling second write", request_context=rc)).results

        # 4. PromotionWorker threshold evaluation counts rows from pool_0001_memory_units for sibling-bank
        worker = PromotionWorker(store)
        async with pg_conn(pg_db_url) as conn:
            assert await worker._evaluate_candidate(conn, "public", "sibling-bank", store._sharding_config) is False
            await conn.execute(f"UPDATE {ROUTES_TABLE} SET sampled_at = NULL WHERE bank_id='sibling-bank'")
            assert await worker._evaluate_candidate(conn, "public", "sibling-bank", store._sharding_config) is True

        # 5. Post-cutover crash recovery resumes cleanup on pool_0001_* and auto-GCs now-empty sealed pool_0001!
        async with pg_conn(pg_db_url) as conn:
            crash_job = Promotion(store)
            crash_job.bank, crash_job.schema = "sibling-bank", "public"
            crash_job.prefix, crash_job.attempt = "bank_cr010001", "att-crash"
            await crash_job._admit_promotion(conn, automatic=False)
            from pg_bank_sharding.promotion import catalog as promo_catalog

            crash_job.tables = await promo_catalog(conn, "public", crash_job.prefix, source_prefix="pool_0001")
            await crash_job.prepare(conn)
            await crash_job.copy_and_verify(conn)
            await crash_job.cutover(conn)
            # Simulate crash right after cutover (migration_state='cleaning_up', promotion_source_prefix='pool_0001')
            st = await conn.fetchrow(
                f"SELECT backend, migration_state, promotion_source_prefix FROM {ROUTES_TABLE} WHERE bank_id='sibling-bank'"
            )
            assert (st["backend"], st["migration_state"], st["promotion_source_prefix"]) == (
                "sharded",
                "cleaning_up",
                "pool_0001",
            )
        # Fresh Promotion recovery run finishes cleanup on pool_0001_* AND GCs empty sealed pool_0001
        await Promotion(store).run("sibling-bank", "public")
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval(f"SELECT migration_state FROM {ROUTES_TABLE} WHERE bank_id='sibling-bank'") == "idle"
            assert await conn.fetchval(f"SELECT promotion_source_prefix FROM {ROUTES_TABLE} WHERE bank_id='sibling-bank'") is None
            assert await list_shard_tables_for_prefix(conn, "public", "pool_0001") == []
            assert await conn.fetchval(f"SELECT state FROM {BUCKETS_TABLE} WHERE table_prefix='pool_0001'") == "dropped"


# ---------------------------------------------------------------------------
# Category 6: Bucket-grouped cross-bank queries across mixed tiers + zero cross-pool UNION ALL spy
# ---------------------------------------------------------------------------


async def test_cat6_bucket_grouped_cross_bank_queries_and_no_cross_pool_union(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "2")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)

    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        store = get_memories()
        # pool 0: b0a, b0b; pool_0001: b1a, b1b; pool_0002: b2a, b2b
        unit_ids: dict[str, str] = {}
        for bid in ("b0a", "b0b", "b1a", "b1b", "b2a", "b2b"):
            ids = (
                await mem.retain_batch_async(
                    bid,
                    [{"content": f"Distinct memory payload for {bid} in multi-tier test."}],
                    document_id=f"doc-{bid}",
                    request_context=rc,
                )
            )[0]
            unit_ids[bid] = str(ids[0])

        # Promote b2b into a dedicated shard so all 4 tiers coexist: pool 0, pool_0001, pool_0002, bank_<hex>
        await Promotion(store).run("b2b", "public")

        # Mark b1a fact as consolidation_failed so both backlog and failed metrics are non-zero across tiers
        async with pg_conn(pg_db_url) as conn:
            await conn.execute(
                "UPDATE public.pool_0001_memory_units SET consolidation_failed_at = now() WHERE bank_id = 'b1a'"
            )

        # Spy on executed SQL to verify zero cross-pool UNION ALL statements
        all_banks = ["b0a", "b0b", "b1a", "b1b", "b2a", "b2b"]
        async with mem._backend.acquire() as raw_conn:
            spy = SqlSpyConn(raw_conn)
            listed = await store.list_bank_rows(conn=spy, fq_table=None, where_clause="", params=[])
            listed_by_id = {str(r["bank_id"]): r for r in listed}
            for bid in all_banks:
                assert listed_by_id[bid]["last_document_at"] is not None
                assert listed_by_id[bid]["last_fact_at"] is not None

            paged = await store.bank_page_rows(conn=spy, fq_table=None, bank_ids=all_banks, sql_owned=all_banks)
            assert {str(r["bank_id"]) for r in paged} == set(all_banks)

            counts = await store.bank_fact_counts(conn=spy, fq_table=None, bank_ids=all_banks)
            for bid in all_banks:
                assert counts[bid] >= 1

            backlog = await store.count_consolidation_backlog(conn=spy, schema="public", per_bank=True, bank_ids=None)
            failed = await store.count_consolidation_failed(conn=spy, schema="public", per_bank=True, bank_ids=None)
            assert "b1a" in failed and failed["b1a"] >= 1
            for bid in ("b0a", "b0b", "b1b", "b2a", "b2b"):
                assert backlog.get(bid, 0) >= 1

            # Locate memory and chunk with bank_id=None across all tiers
            for bid in ("b0a", "b1a", "b2a", "b2b"):
                loc = await store.locate_memory(conn=spy, fq_table=None, bank_id=None, unit_id=unit_ids[bid])
                assert loc is not None and loc.bank_id == bid
                chunk_id = await spy.fetchval(
                    f"SELECT chunk_id FROM {fq_ident('public', 'chunks' if bid == 'b0a' else ('pool_0001_chunks' if bid == 'b1a' else ('pool_0002_chunks' if bid == 'b2a' else (await store._resolve_route('b2b')).table_prefix + '_chunks')))} "
                    "WHERE bank_id = $1 LIMIT 1",
                    bid,
                )
                if chunk_id:
                    chunk_row = await store.get_chunk_row(conn=spy, fq_table=None, bank_id=None, chunk_id=chunk_id)
                    assert chunk_row is not None and chunk_row["bank_id"] == bid

        # Assert zero SQL statements combine multiple pool_* tables with UNION ALL
        for sql in spy.sqls:
            if "UNION ALL" in sql.upper():
                assert "pool_" not in sql, f"Cross-pool UNION ALL detected: {sql}"

        # Reconcile consolidation discovers unconsolidated facts across pooled and dedicated tiers
        submitted_banks: list[str] = []

        async def _fake_submit(bank_id: str, request_context: Any) -> None:
            submitted_banks.append(bank_id)

        class _ResolvedCfg:
            enable_observations = True
            enable_auto_consolidation = True

        async def _fake_resolve_cfg(_bank_id: str, _req_ctx: Any) -> _ResolvedCfg:
            return _ResolvedCfg()

        monkeypatch.setattr(mem, "submit_async_consolidation", _fake_submit)
        monkeypatch.setattr(mem._config_resolver, "resolve_full_config", _fake_resolve_cfg)
        submitted = await store.reconcile_sharded_consolidation(mem)
        assert submitted >= 3
        assert {"b1b", "b2a", "b2b"}.issubset(set(submitted_banks))


# ---------------------------------------------------------------------------
# Category 7: Bucket-deduplicated upgrade.py, reembed + --finish, rename-bank, check-backup,
#             set-bank-policy, seal-pool, sharding-status
# ---------------------------------------------------------------------------


async def test_cat7_upgrade_reembed_rename_and_cli_commands(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "2")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    clear_config_cache()
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)

    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        store = get_memories()
        for bid in ("u0a", "u0b", "u1a", "u1b", "u2a"):
            await mem.retain_batch_async(bid, [{"content": f"Upgrade & CLI test memory for {bid}."}], request_context=rc)
        await Promotion(store).run("u2a", "public")

    # 1. Bucket-deduplicated upgrade.py: ShardStep runs ONCE per pool bucket + template-diff column sync + zero full HNSW
    step_calls: list[str] = []

    async def _apply_step(conn: asyncpg.Connection, route: Any) -> None:
        assert route.table_prefix is not None
        step_calls.append(route.table_prefix)
        await conn.execute(
            f"ALTER TABLE {fq_ident(route.tenant_schema, f'{route.table_prefix}_documents')} "
            "ADD COLUMN IF NOT EXISTS step_marker TEXT DEFAULT 'v1'"
        )

    async with pg_conn(pg_db_url) as conn:
        core_rev = await conn.fetchval("SELECT version_num FROM public.alembic_version LIMIT 1")
        await conn.execute("ALTER TABLE public.documents ADD COLUMN IF NOT EXISTS template_extra TEXT DEFAULT 'ok'")
        step = ShardStep(version=1, name="add_step_marker", upstream_revision=str(core_rev), apply=_apply_step)
        synced = await reconcile_schema_templates_and_shards(conn, schemas=["public"], steps=(step,))
        assert synced >= 3  # u2a dedicated shard + pool_0001 + pool_0002
        # Each pool bucket executed the step exactly once (not once per pooled bank!)
        assert step_calls.count("pool_0001") == 1
        assert step_calls.count("pool_0002") == 1
        for tbl in ("pool_0001_documents", "pool_0002_documents"):
            assert {"step_marker", "template_extra"}.issubset(await col_names(conn, tbl))
        # Zero full-table vector index created on pool tables
        assert await _full_vector_index_names_on_table(conn, "public", "pool_0001_memory_units") == []
        assert await _full_vector_index_names_on_table(conn, "public", "pool_0002_memory_units") == []
        assert (
            await conn.fetchval(f"SELECT shard_schema_version FROM {BUCKETS_TABLE} WHERE table_prefix='pool_0001'") == 1
        )

    # 2. reembed + --finish across mixed tiers (native pool 0, pool_0001, pool_0002, dedicated shard)
    monkeypatch.setattr("pg_bank_sharding.cli.create_embeddings_from_env", lambda: FakeEmbeddings(256))
    clear_config_cache()
    reembed_res = await run_sharded_reembed(pg_db_url, ["public"], finish=False)
    assert reembed_res[0].status == "swapped"
    assert reembed_res[0].rows_embedded >= 5

    async with pg_conn(pg_db_url) as conn:
        for mu in ("memory_units", "pool_0001_memory_units", "pool_0002_memory_units"):
            dim = await conn.fetchval(
                "SELECT a.atttypmod FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid "
                "JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname='public' AND c.relname=$1 AND a.attname='embedding' AND NOT a.attisdropped",
                mu,
            )
            assert dim == 256
        # pool_0001 still has per-bank partial vector indexes (2 banks * 3 = 6) and NO full-table HNSW
        assert len(await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")) == 6
        assert await _full_vector_index_names_on_table(conn, "public", "pool_0001_memory_units") == []

    finish_res = await run_sharded_reembed(pg_db_url, ["public"], finish=True)
    assert finish_res[0].status == "finished"

    # 3. rename-bank on a pooled bank updates route AND rebuilds partial vector indexes with new bank_id predicate
    await run_sharded_rename_bank(pg_db_url, "public", "u1a", "u1a-renamed", dry_run=False)
    async with pg_conn(pg_db_url) as conn:
        row = await conn.fetchrow(f"SELECT backend, table_prefix FROM {ROUTES_TABLE} WHERE bank_id='u1a-renamed'")
        assert (row["backend"], row["table_prefix"]) == ("pooled", "pool_0001")
        defs = await _bank_partial_index_defs(conn, "pool_0001_memory_units", "u1a-renamed")
        assert len(defs) == 3
        assert all("u1a-renamed" in d["def"] for d in defs)

    # 4. check-backup blocks on schemas with pooled routes or active/sealed pools
    assert await _has_sharded_routes_for_schema(pg_db_url, "public") is True

    # 5. set-bank-policy allows pinned_shared/inherit on pooled banks, rejects pinned_shared on dedicated shard
    cfg = HindsightConfig.from_env()
    await _set_policy(cfg, "u1b", "public", "pinned_shared")
    await _set_policy(cfg, "u1b", "public", "inherit")
    with pytest.raises(ValueError, match="Online demotion is unsupported"):
        await _set_policy(cfg, "u2a", "public", "pinned_shared")

    # 6. seal-pool proactively seals active pool_0002 and opens pool_0003
    sealed = await _run_seal_pool(cfg, "public")
    assert sealed["sealed_prefix"] == "pool_0002"
    assert sealed["active_prefix"] == "pool_0003"
    assert sealed["state"] == "active"

    # 7. sharding-status returns routes + buckets + capacity_breakdown + pool_max_banks
    status = await _status(cfg, "public")
    assert status["pool_max_banks"] == 2
    assert status["capacity_breakdown"]["dedicated_shards"] == 1
    assert status["capacity_breakdown"]["active_and_sealed_pools"] == 3  # pool_0001, pool_0002, pool_0003
    assert status["capacity_used"] == 4
    prefixes = {b["table_prefix"]: b for b in status["buckets"]}
    assert prefixes["pool_0001"]["state"] == "sealed"
    assert prefixes["pool_0001"]["live_banks"] == 2
    assert prefixes["pool_0001"]["partial_vector_indexes"] == 6
    assert prefixes["pool_0003"]["state"] == "active"
    assert all("table_prefix" in r for r in status["routes"])

    # CLI entrypoint smoke for seal-pool & sharding-status (run off-loop because Typer commands call asyncio.run)
    runner = CliRunner()
    res_status = await asyncio.to_thread(runner.invoke, cli_app, ["sharding-status", "--schema", "public"])
    assert res_status.exit_code == 0, res_status.output
    parsed = json.loads(res_status.output)
    assert "buckets" in parsed and "capacity_breakdown" in parsed

    res_seal = await asyncio.to_thread(runner.invoke, cli_app, ["seal-pool", "--schema", "public"])
    assert res_seal.exit_code == 0, res_seal.output
    parsed_seal = json.loads(res_seal.output)
    assert parsed_seal["sealed_prefix"] == "pool_0003"
    assert parsed_seal["active_prefix"] == "pool_0004"


# ---------------------------------------------------------------------------
# Category 8: Round-1 review regressions
# ---------------------------------------------------------------------------


async def test_r1_special_char_bank_id_partial_indexes_and_promotion_cleanup(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify bank_id containing backslash & single quote across pooled partial indexes and Promotion.cleanup()."""
    await setup_sharding_db(pg_db_url, monkeypatch, pool_max_banks="1")

    special_bank = "corp\\o'brien"
    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        store = get_memories()
        await mem.retain_batch_async("p0-fill", [{"content": "Fill native pool 0."}], request_context=rc)
        await mem.retain_batch_async(
            special_bank,
            [{"content": "Escaped bank_id with backslash and apostrophe."}],
            document_id="doc-special",
            request_context=rc,
        )

        async with pg_conn(pg_db_url) as conn:
            row = await conn.fetchrow(f"SELECT backend, table_prefix FROM {ROUTES_TABLE} WHERE bank_id = $1", special_bank)
            assert (row["backend"], row["table_prefix"]) == ("pooled", "pool_0001")
            p1_idxs = await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")
            assert len(p1_idxs) == 3

            plan = await plan_bank_vector_indexes(conn, "public", special_bank, trigger=CoverageTrigger.FULL)
            assert plan.is_empty and plan.already_present == 3

        promo_res = await Promotion(store).run(special_bank, "public")
        assert promo_res["backend"] == "sharded"
        async with pg_conn(pg_db_url) as conn:
            # All 3 partial indexes on pool_0001_memory_units must have been dropped cleanly (0 leaked).
            assert await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units") == []
            assert (
                await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id = $1", special_bank)
                == 0
            )


async def test_r1_delete_bank_during_cleaning_up_purges_pool_leftovers_and_gcs_bucket(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify delete_bank() mid-cleaning_up purges pool_0001 rows + partial indexes and GCs empty sealed pool."""
    from pg_bank_sharding.promotion import catalog as promo_catalog

    await setup_sharding_db(pg_db_url, monkeypatch, pool_max_banks="1")

    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        store = get_memories()
        # pool 0: p0-bank; pool_0001 (sealed): del-promo; pool_0002 (active): p2-anchor
        await mem.retain_batch_async("p0-bank", [{"content": "Pool 0 anchor."}], request_context=rc)
        await mem.retain_batch_async(
            "del-promo",
            [{"content": "Bank deleted while promotion is in cleaning_up."}],
            document_id="doc-del",
            request_context=rc,
        )
        await mem.retain_batch_async("p2-anchor", [{"content": "Pool 2 anchor sealing pool_0001."}], request_context=rc)

        # Drive promotion through cutover() so migration_state='cleaning_up' with rows & partial indexes still in pool_0001
        async with pg_conn(pg_db_url) as conn:
            job = Promotion(store)
            job.bank, job.schema = "del-promo", "public"
            job.prefix, job.attempt = "bank_dc010001", "att-del-clean"
            await job._admit_promotion(conn, automatic=False)
            job.tables = await promo_catalog(conn, "public", job.prefix, source_prefix="pool_0001")
            await job.prepare(conn)
            await job.copy_and_verify(conn)
            await job.cutover(conn)
            assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id='del-promo'") >= 1
            assert len(await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")) == 3

        # Delete the bank while it is in cleaning_up
        await mem.delete_bank("del-promo", delete_bank_profile=True, request_context=rc)

        async with pg_conn(pg_db_url) as conn:
            # Dedicated shard dropped
            assert await list_shard_tables_for_prefix(conn, "public", "bank_dc010001") == []
            # Sealed pool_0001 had all leftovers & partial indexes purged AND was GC'd!
            assert await list_shard_tables_for_prefix(conn, "public", "pool_0001") == []
            assert await conn.fetchval(f"SELECT state FROM {BUCKETS_TABLE} WHERE table_prefix='pool_0001'") == "dropped"
            # Route marked deleted with cleared promotion metadata
            route_row = await conn.fetchrow(
                f"SELECT backend, table_prefix, promotion_prefix, promotion_source_prefix, migration_state "
                f"FROM {ROUTES_TABLE} WHERE bank_id='del-promo'"
            )
            assert (
                route_row["backend"],
                route_row["table_prefix"],
                route_row["promotion_prefix"],
                route_row["promotion_source_prefix"],
                route_row["migration_state"],
            ) == ("deleted", None, None, None, "idle")


async def test_r1_standalone_upgrade_empty_pool_resize_restores_partial_indexes_without_sharded_store(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify upgrade.py empty-pool dimension resize works standalone with default PostgresMemories installed."""
    from hindsight_api.engine.memories import set_memories
    from hindsight_api.engine.memories.postgres import PostgresMemories

    await setup_sharding_db(pg_db_url, monkeypatch, pool_max_banks="1")

    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async("rs-p0", [{"content": "Native pool 0 bank."}], request_context=rc)
        await mem.retain_batch_async("rs-p1", [{"content": "Pooled bank in pool_0001."}], request_context=rc)

    # Empty pool_0001_memory_units so ensure_empty_vector_dimension can resize it from 384 -> 512
    async with pg_conn(pg_db_url) as conn:
        await conn.execute("DELETE FROM public.pool_0001_memory_units")
        await conn.execute("DELETE FROM public.memory_units")
        p0_before = await _partial_index_names_on_table(conn, "public", "memory_units")
        assert len(p0_before) == 3

        # Install plain default PostgresMemories (simulating standalone CLI `pg-bank-sharding-admin migrate`)
        prev = get_memories()
        set_memories(PostgresMemories({}))
        try:
            await reconcile_schema_templates_and_shards(conn, schemas=["public"], embedding_dimension=512)
        finally:
            set_memories(prev)

        dim = await conn.fetchval(
            "SELECT a.atttypmod FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid "
            "JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='public' AND c.relname='pool_0001_memory_units' "
            "AND a.attname='embedding' AND NOT a.attisdropped"
        )
        assert dim == 512
        # Partial indexes for rs-p1 must be restored on pool_0001_memory_units, NOT on native memory_units!
        p1_after = await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")
        p0_after = await _partial_index_names_on_table(conn, "public", "memory_units")
        assert len(p1_after) == 3
        assert len(p0_after) == 3
        assert set(p1_after).isdisjoint(set(p0_after))


async def test_r1_reembed_pool_embedding_next_index_and_post_swap_reconcile(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify pooled reembed builds indexes on embedding_next even if an old-column index existed and reconciles post-swap."""
    import pg_bank_sharding.cli as cli_mod

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "2")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    clear_config_cache()
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)

    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        for bid in ("re-p0a", "re-p0b", "re-p1a"):
            await mem.retain_batch_async(bid, [{"content": f"Reembed payload for {bid}."}], request_context=rc)

    # Simulate a new bank admitted into pool_0001 DURING the fill pass (getting its partial index on old `embedding`,
    # which disappears when `DROP COLUMN embedding` runs at swap time!).
    orig_fill = cli_mod._fill_shard_pass
    injected = False

    async def _fill_and_admit_late_bank(
        conn: asyncpg.Connection,
        schema: str,
        prefix: str,
        embeddings: Any,
        *,
        batch_size: int,
        concurrency: int,
        sleep_s: float,
    ) -> int:
        nonlocal injected
        res = await orig_fill(
            conn, schema, prefix, embeddings, batch_size=batch_size, concurrency=concurrency, sleep_s=sleep_s
        )
        if prefix == "pool_0001" and not injected:
            injected = True
            # Admit a brand-new bank into pool_0001 mid-fill with an index on the OLD `embedding` column
            await conn.execute("INSERT INTO public.banks (bank_id, kind) VALUES ('re-p1-late', 'memory')")
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix) "
                "VALUES ('public', 're-p1-late', 'pooled', 'pool_0001')"
            )
            iid = await conn.fetchval("SELECT internal_id FROM public.banks WHERE bank_id = 're-p1-late'")
            uid = str(iid).replace("-", "")[:16]
            await conn.execute(
                f'CREATE INDEX "idx_mu_emb_worl_{uid}" ON public.pool_0001_memory_units '
                "USING hnsw (embedding vector_cosine_ops) WHERE fact_type = 'world' AND bank_id = 're-p1-late'"
            )
            # Also add an index on old `embedding` for re-p1a to verify column-targeted health rebuilds on embedding_next
            iid_a = await conn.fetchval("SELECT internal_id FROM public.banks WHERE bank_id = 're-p1a'")
            uid_a = str(iid_a).replace("-", "")[:16]
            await conn.execute(
                f'CREATE INDEX IF NOT EXISTS "idx_mu_emb_worl_{uid_a}" ON public.pool_0001_memory_units '
                "USING hnsw (embedding vector_cosine_ops) WHERE fact_type = 'world' AND bank_id = 're-p1a'"
            )
        return res

    monkeypatch.setattr(cli_mod, "_fill_shard_pass", _fill_and_admit_late_bank)
    monkeypatch.setattr(cli_mod, "create_embeddings_from_env", lambda: FakeEmbeddings(256))
    clear_config_cache()

    reembed_res = await run_sharded_reembed(pg_db_url, ["public"], finish=False)
    assert reembed_res[0].status == "swapped"
    assert injected is True

    async with pg_conn(pg_db_url) as conn:
        # Both re-p1a AND late-admitted re-p1-late must have all 3 healthy partial indexes on the swapped `embedding` column
        idxs = await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")
        assert len(idxs) == 6
        for bid in ("re-p1a", "re-p1-late"):
            defs = await _bank_partial_index_defs(conn, "pool_0001_memory_units", bid)
            assert len(defs) == 3
            assert all(d["indisvalid"] and "(embedding " in d["def"] for d in defs)

        # Simulate crash between RENAME COLUMN and post-swap partial index creation: drop one index and resume reembed
        victim = idxs[0]
        await conn.execute(f'DROP INDEX "public"."{victim}"')
        assert len(await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")) == 5

    resumed_res = await run_sharded_reembed(pg_db_url, ["public"], finish=False)
    assert resumed_res[0].status == "already swapped"
    async with pg_conn(pg_db_url) as conn:
        healed = await _partial_index_names_on_table(conn, "public", "pool_0001_memory_units")
        assert len(healed) == 6
        assert victim in healed


async def test_r1_rename_bank_scopes_locks_and_updates_away_from_unrelated_pools(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify rename-bank on a pool_0001 bank does NOT lock or update pool_0002_* tables."""
    await setup_sharding_db(pg_db_url, monkeypatch, pool_max_banks="1")

    async with managed_engine(pg_db_url, mode="auto") as mem:
        rc = RequestContext(internal=True)
        for bid in ("rn-p0", "rn-p1", "rn-p2"):
            await mem.retain_batch_async(bid, [{"content": f"Scoped rename payload for {bid}."}], request_context=rc)

    # Hold ACCESS EXCLUSIVE lock on unrelated pool_0002_documents and pool_0002_memory_units:
    # if rename-bank tried to ALTER CONSTRAINT or UPDATE pool_0002_*, it would block/timeout!
    async with pg_conn(pg_db_url) as blocker:
        async with blocker.transaction():
            await blocker.execute(
                "LOCK TABLE public.pool_0002_documents, public.pool_0002_memory_units IN ACCESS EXCLUSIVE MODE"
            )
            moved = await run_sharded_rename_bank(pg_db_url, "public", "rn-p1", "rn-p1-new", dry_run=False)

    assert "pool_0001_memory_units" in moved
    assert all(not tbl.startswith("pool_0002_") for tbl in moved)
    async with pg_conn(pg_db_url) as conn:
        assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id='rn-p1-new'") >= 1
        assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id='rn-p1'") == 0
        defs = await _bank_partial_index_defs(conn, "pool_0001_memory_units", "rn-p1-new")
        assert len(defs) == 3 and all("rn-p1-new" in d["def"] for d in defs)


async def test_r1_seal_pool_rejects_nonexistent_schema_and_set_policy_rejects_knowledge_bank(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify seal-pool rejects uninitialized schemas without leaking rows, and set-bank-policy rejects knowledge banks."""
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    clear_config_cache()
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)

    cfg = HindsightConfig.from_env()

    # 1. seal-pool on nonexistent schema raises ValueError and inserts nothing into storage_buckets
    with pytest.raises(ValueError, match="is not initialized"):
        await _run_seal_pool(cfg, "nonexistent_schema")
    async with pg_conn(pg_db_url) as conn:
        assert (
            await conn.fetchval(
                f"SELECT COUNT(*) FROM {BUCKETS_TABLE} WHERE tenant_schema = 'nonexistent_schema'"
            )
            == 0
        )

    # 2. set-bank-policy rejects nonexistent schema cleanly (ValueError, not UndefinedTableError)
    with pytest.raises(ValueError, match="Bank does not exist"):
        await _set_policy(cfg, "ghost-bank", "nonexistent_schema", "pinned_shared")

    # 3. set-bank-policy revives a stale 'deleted' tombstone when the bank exists in `banks`
    async with pg_conn(pg_db_url) as conn:
        await conn.execute("INSERT INTO public.banks (bank_id, kind) VALUES ('tombstone-bank', 'memory')")
        await conn.execute(
            f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix) "
            "VALUES ('public', 'tombstone-bank', 'deleted', NULL)"
        )
    await _set_policy(cfg, "tombstone-bank", "public", "pinned_shared")
    async with pg_conn(pg_db_url) as conn:
        revived = await conn.fetchrow(
            f"SELECT backend, policy FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'tombstone-bank'"
        )
        assert (revived["backend"], revived["policy"]) == ("shared", "pinned_shared")

    # 4. set-bank-policy rejects kind='knowledge' banks
    async with pg_conn(pg_db_url) as conn:
        await conn.execute("INSERT INTO public.banks (bank_id, kind) VALUES ('kb-policy-test', 'knowledge')")
    with pytest.raises(ValueError, match="knowledge bank"):
        await _set_policy(cfg, "kb-policy-test", "public", "pinned_shared")
    with pytest.raises(ValueError, match="knowledge bank"):
        await _set_policy(cfg, "kb-policy-test", "public", "inherit")
    with pytest.raises(ValueError, match="Policy must be inherit, pinned_shared or pinned_sharded"):
        await _set_policy(cfg, "kb-policy-test", "public", "auto")
    async with pg_conn(pg_db_url) as conn:
        assert (
            await conn.fetchval(f"SELECT COUNT(*) FROM {ROUTES_TABLE} WHERE bank_id = 'kb-policy-test'")
            == 0
        )


async def test_none_and_rollover_disabled_admit_into_existing_active_pool(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify mode=none and auto(pool_max_banks=0) honor an existing non-native active pool without auto-rollover."""
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "none")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "1")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS", "0")
    clear_config_cache()
    await migrate_core_and_ext(pg_db_url, ["public", "tenant_b"], dim=384)
    rc = RequestContext(internal=True)

    # 1. Cold none mode (no storage_buckets rows): new bank lands in native shared pool 0 without seeding buckets.
    async with managed_engine(pg_db_url, mode="none") as mem:
        await mem.retain_batch_async("cold-shared-bank", [{"content": "cold shared fact"}], request_context=rc)
    async with pg_conn(pg_db_url) as conn:
        assert (
            await conn.fetchval(
                f"SELECT backend FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'cold-shared-bank'"
            )
            == "shared"
        )
        assert await conn.fetchval(f"SELECT COUNT(*) FROM {BUCKETS_TABLE} WHERE tenant_schema = 'public'") == 0

        # Pre-seed an unrouted legacy core bank before sealing pool 0.
        await conn.execute("INSERT INTO public.banks (bank_id, kind) VALUES ('legacy-core-bank', 'memory')")

    # 2. Operator runs seal-pool in none mode -> pool 0 sealed, pool_0001 active.
    cfg = HindsightConfig.from_env()
    sealed1 = await _run_seal_pool(cfg, "public")
    assert sealed1["sealed_prefix"] == ""
    assert sealed1["active_prefix"] == "pool_0001"

    # 3. In mode=none, new banks land in pool_0001 (never back in sealed pool 0) and do NOT auto-rollover past pool_max_banks=1.
    async with managed_engine(pg_db_url, mode="none") as mem:
        await mem.retain_batch_async("none-p1-a", [{"content": "fact in pool 1 a"}], request_context=rc)
        await mem.retain_batch_async("none-p1-b", [{"content": "fact in pool 1 b"}], request_context=rc)
        # Pre-existing unrouted legacy core bank still maps to native shared pool 0.
        await mem.retain_batch_async("legacy-core-bank", [{"content": "legacy core fact"}], request_context=rc)
        # Another untouched tenant schema stays on native shared pool 0 without seeding storage_buckets.
        from hindsight_api.schema_context import _current_schema

        tok = _current_schema.set("tenant_b")
        try:
            await mem.retain_batch_async("tenant-b-bank", [{"content": "tenant b fact"}], request_context=rc)
        finally:
            _current_schema.reset(tok)

    async with pg_conn(pg_db_url) as conn:
        routes = {
            r["bank_id"]: (r["backend"], r["table_prefix"])
            for r in await conn.fetch(
                f"SELECT bank_id, backend, table_prefix FROM {ROUTES_TABLE} WHERE tenant_schema = 'public'"
            )
        }
        assert routes["none-p1-a"] == ("pooled", "pool_0001")
        assert routes["none-p1-b"] == ("pooled", "pool_0001")
        assert routes["legacy-core-bank"] == ("shared", None)
        assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id = 'none-p1-a'") > 0
        assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id = 'none-p1-b'") > 0
        assert await conn.fetchval("SELECT COUNT(*) FROM public.memory_units WHERE bank_id = 'none-p1-a'") == 0
        assert await conn.fetchval("SELECT COUNT(*) FROM public.memory_units WHERE bank_id = 'none-p1-b'") == 0
        assert await conn.fetchval("SELECT COUNT(*) FROM public.memory_units WHERE bank_id = 'legacy-core-bank'") > 0
        assert (
            await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id = 'legacy-core-bank'")
            == 0
        )
        assert (
            await conn.fetchval(
                f"SELECT COUNT(*) FROM {BUCKETS_TABLE} WHERE tenant_schema = 'public' AND table_prefix = 'pool_0002'"
            )
            == 0
        )
        tb_row = await conn.fetchrow(
            f"SELECT backend, table_prefix FROM {ROUTES_TABLE} WHERE tenant_schema = 'tenant_b' AND bank_id = 'tenant-b-bank'"
        )
        assert (tb_row["backend"], tb_row["table_prefix"]) == ("shared", None)
        assert await conn.fetchval(f"SELECT COUNT(*) FROM {BUCKETS_TABLE} WHERE tenant_schema = 'tenant_b'") == 0

    # 4. In mode=auto with pool_max_banks=0, new banks also land in existing active pool_0001 without auto-rollover.
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "0")
    async with managed_engine(pg_db_url, mode="auto") as mem:
        await mem.retain_batch_async("auto-noroll-p1", [{"content": "auto no-rollover fact"}], request_context=rc)

    async with pg_conn(pg_db_url) as conn:
        row = await conn.fetchrow(
            f"SELECT backend, table_prefix FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'auto-noroll-p1'"
        )
        assert (row["backend"], row["table_prefix"]) == ("pooled", "pool_0001")
        assert (
            await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id = 'auto-noroll-p1'")
            > 0
        )
        assert (
            await conn.fetchval(
                f"SELECT COUNT(*) FROM {BUCKETS_TABLE} WHERE tenant_schema = 'public' AND table_prefix = 'pool_0002'"
            )
            == 0
        )

    # 5. Delete a pooled bank, manually seal pool_0001 -> pool_0002, and recreate under mode=none -> lands in pool_0002.
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "1")
    async with managed_engine(pg_db_url, mode="none") as mem:
        await mem.delete_bank("none-p1-a", request_context=rc)
    sealed2 = await _run_seal_pool(cfg, "public")
    assert sealed2["sealed_prefix"] == "pool_0001"
    assert sealed2["active_prefix"] == "pool_0002"

    async with managed_engine(pg_db_url, mode="none") as mem:
        await mem.retain_batch_async("none-p1-a", [{"content": "recreated in pool 2"}], request_context=rc)

    async with pg_conn(pg_db_url) as conn:
        row = await conn.fetchrow(
            f"SELECT backend, table_prefix FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'none-p1-a'"
        )
        assert (row["backend"], row["table_prefix"]) == ("pooled", "pool_0002")
        assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0002_memory_units WHERE bank_id = 'none-p1-a'") > 0
        assert await conn.fetchval("SELECT COUNT(*) FROM public.pool_0001_memory_units WHERE bank_id = 'none-p1-a'") == 0


async def test_migration_0006_policy_auto_to_inherit_roundtrip(pg_db_url: str) -> None:
    """Verify 0006 migrates existing 'auto' policies and default to 'inherit', enforces CHECK, and downgrades cleanly."""
    # Upgrade to 0005 first and seed rows with 'auto', 'pinned_shared', and 'pinned_sharded'.
    await asyncio.to_thread(_run_ext_alembic, pg_db_url, "upgrade", "0005_active_routes_partial_idx")
    async with pg_conn(pg_db_url) as conn:
        await conn.execute(
            f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend) VALUES ('public', 'legacy-default', 'shared')"
        )
        await conn.execute(
            f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, policy) "
            "VALUES ('public', 'legacy-pinned-shared', 'shared', 'pinned_shared'), "
            "       ('public', 'legacy-pinned-sharded', 'shared', 'pinned_sharded')"
        )
        assert (
            await conn.fetchval(
                f"SELECT policy FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'legacy-default'"
            )
            == "auto"
        )

    # Upgrade to head (0006): 'auto' rows become 'inherit', default is 'inherit', 'auto' rejected by CHECK.
    await asyncio.to_thread(_run_ext_alembic, pg_db_url, "upgrade", "head")
    from pg_bank_sharding.router import RouteStore, ShardingConfig

    store = RouteStore(ShardingConfig(mode="none"))
    async with pg_conn(pg_db_url) as conn:
        await conn.execute(
            f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend) VALUES ('public', 'new-default', 'shared')"
        )
        policies = {
            r["bank_id"]: r["policy"]
            for r in await conn.fetch(f"SELECT bank_id, policy FROM {ROUTES_TABLE} WHERE tenant_schema = 'public'")
        }
        assert policies == {
            "legacy-default": "inherit",
            "legacy-pinned-shared": "pinned_shared",
            "legacy-pinned-sharded": "pinned_sharded",
            "new-default": "inherit",
        }
        # RouteStore.delete_route resets pinned_shared -> 'inherit' via column DEFAULT at 0006.
        await store.delete_route(conn, "public", "legacy-pinned-shared")
        assert (
            await conn.fetchval(
                f"SELECT policy FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'legacy-pinned-shared'"
            )
            == "inherit"
        )
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, policy) "
                "VALUES ('public', 'bad-auto', 'shared', 'auto')"
            )

    # Downgrade back to 0005: 'inherit' rows convert back to 'auto', default is 'auto', 'inherit' rejected.
    await asyncio.to_thread(_run_ext_alembic, pg_db_url, "downgrade", "0005_active_routes_partial_idx")
    async with pg_conn(pg_db_url) as conn:
        await conn.execute(
            f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend) VALUES ('public', 'downgraded-default', 'shared')"
        )
        # RouteStore.delete_route remains compatible with 0005 and resets pinned_sharded -> 'auto' via DEFAULT.
        await store.delete_route(conn, "public", "legacy-pinned-sharded")
        policies = {
            r["bank_id"]: r["policy"]
            for r in await conn.fetch(f"SELECT bank_id, policy FROM {ROUTES_TABLE} WHERE tenant_schema = 'public'")
        }
        assert policies == {
            "legacy-default": "auto",
            "legacy-pinned-shared": "auto",
            "legacy-pinned-sharded": "auto",
            "new-default": "auto",
            "downgraded-default": "auto",
        }
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, policy) "
                "VALUES ('public', 'bad-inherit', 'shared', 'inherit')"
            )

    # Re-upgrade cleanly to head.
    await asyncio.to_thread(_run_ext_alembic, pg_db_url, "upgrade", "head")
    async with pg_conn(pg_db_url) as conn:
        assert (
            await conn.fetchval(
                f"SELECT policy FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'new-default'"
            )
            == "inherit"
        )


