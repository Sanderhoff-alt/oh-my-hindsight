"""Behavioral tests for SharedFenceMux, serialized PromotionWorker scans, cold-schema prefiltering, and multi-tenant scan pruning."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest
from hindsight_api.config import clear_config_cache
from hindsight_api.engine.memories import get_memories
from hindsight_api.models import RequestContext

from conftest import managed_engine, migrate_core_and_ext, pg_conn
from pg_bank_sharding.coordination import FENCE, SCANNER, session_lock
from pg_bank_sharding.ddl import _advisory_key
from pg_bank_sharding.promotion import Promotion, PromotionWorker
from pg_bank_sharding.router import ROUTES_TABLE
from pg_bank_sharding.upgrade import reconcile_schema_templates_and_shards


async def _stop_worker(store: Any) -> None:
    store._promotion_stopping = True
    if store._promotion_task is not None:
        store._promotion_task.cancel()
        await asyncio.gather(store._promotion_task, return_exceptions=True)
        store._promotion_task = None
    store._promotion_stopping = False


async def test_shared_fence_mux_supports_64_concurrent_operations_on_single_connection(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """64 concurrent in-flight operations (exceeding old 32-conn pool cap) share 1 mux connection and still block exclusive FENCE."""
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, dim=384)

    async with managed_engine(pg_db_url, mode="none"):
        store = get_memories()
        await _stop_worker(store)
        ready = asyncio.Event()
        release = asyncio.Event()
        entered = 0

        async def _hold_operation(idx: int) -> int:
            nonlocal entered
            bank = f"mux-bank-{idx % 16}"
            async with store.operation() as frame:
                async with store._scoped_bank_route(bank):
                    entered += 1
                    if entered == 64:
                        ready.set()
                    await release.wait()
                    lease = frame.leases[("public", bank)]
                    return id(lease.conn)

        tasks = [asyncio.create_task(_hold_operation(i)) for i in range(64)]
        try:
            await asyncio.wait_for(ready.wait(), 10)
            # Exclusive FENCE on a separate connection is blocked while shared leases are active.
            async with pg_conn(pg_db_url) as exclusive_conn:
                with pytest.raises(TimeoutError):
                    async with session_lock(
                        exclusive_conn, FENCE, _advisory_key("public", "mux-bank-0"), budget=0.08
                    ):
                        pass
            # _coord_pool was never even needed for shared FENCE operations.
            assert store._coord_pool is None
            assert store._fence_mux._conn is not None
            assert len(store._fence_mux._refs) == 16
        finally:
            release.set()
            conn_ids = await asyncio.wait_for(asyncio.gather(*tasks), 10)

        assert len(set(conn_ids)) == 1
        assert not store._fence_mux._refs
        # After all operations exit, exclusive FENCE succeeds immediately.
        async with pg_conn(pg_db_url) as exclusive_conn:
            async with session_lock(exclusive_conn, FENCE, _advisory_key("public", "mux-bank-0"), budget=0.2):
                pass


async def test_shared_fence_mux_releases_lock_on_task_cancellation_and_reconnects_after_drop(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancelling an in-flight operation releases its shared mux lock, and a dropped mux connection recovers cleanly."""
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, dim=384)

    async with managed_engine(pg_db_url, mode="none"):
        store = get_memories()
        await _stop_worker(store)
        entered = asyncio.Event()

        async def _holder() -> None:
            async with store.operation():
                async with store._scoped_bank_route("cancel-bank"):
                    entered.set()
                    await asyncio.sleep(60)

        task = asyncio.create_task(_holder())
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not store._fence_mux._refs

        async with pg_conn(pg_db_url) as exclusive_conn:
            async with session_lock(exclusive_conn, FENCE, _advisory_key("public", "cancel-bank"), budget=0.2):
                pass

        # Simulate connection drop on the mux socket; next operation must reconnect cleanly.
        assert store._fence_mux._conn is not None
        old_conn = store._fence_mux._conn
        old_conn.terminate()
        async with store.operation() as frame:
            async with store._scoped_bank_route("reconnect-bank"):
                assert frame.leases[("public", "reconnect-bank")].conn is not old_conn
        assert not store._fence_mux._refs


async def test_shared_fence_mux_caller_timeout_does_not_drop_other_tasks_leases(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A timeout/cancellation on one bank must never terminate the shared mux connection or drop another task's live FENCE."""
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, dim=384)

    async with managed_engine(pg_db_url, mode="none"):
        store = get_memories()
        await _stop_worker(store)
        async with store.operation() as frame:
            async with store._scoped_bank_route("healthy-bank"):
                healthy_conn = frame.leases[("public", "healthy-bank")].conn
                # Block a different bank exclusively so a contending caller times out on shared_fence.
                async with pg_conn(pg_db_url) as blocker:
                    async with session_lock(blocker, FENCE, _advisory_key("public", "blocked-bank")):
                        with pytest.raises(TimeoutError):
                            async with store._fence_mux.shared_fence("public", "blocked-bank", budget=0.08):
                                pass
                # The shared mux connection must remain intact and healthy-bank must still be fenced!
                assert store._fence_mux._conn is healthy_conn
                assert not healthy_conn.is_closed()
                async with pg_conn(pg_db_url) as verifier:
                    with pytest.raises(TimeoutError):
                        async with session_lock(verifier, FENCE, _advisory_key("public", "healthy-bank"), budget=0.08):
                            pass
        assert not store._fence_mux._refs


async def test_promotion_worker_releases_scanner_lock_before_long_promotion_run(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SCANNER(0) is released before Promotion.run() starts so another replica can still scan/recover concurrently."""
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, dim=384)

    async with managed_engine(pg_db_url, mode="none"):
        store = get_memories()
        await _stop_worker(store)
        async with pg_conn(pg_db_url) as conn:
            await conn.execute("INSERT INTO banks(bank_id) VALUES ('slow-promo')")
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE}(tenant_schema, bank_id, backend, policy) "
                "VALUES ('public', 'slow-promo', 'shared', 'pinned_sharded')"
            )

        entered = asyncio.Event()
        release = asyncio.Event()
        scanner_free_during_run = False

        async def _fake_run(self: Promotion, bank: str, schema: str = "public", **_kw: Any) -> dict[str, Any]:
            nonlocal scanner_free_during_run
            async with pg_conn(pg_db_url) as probe:
                scanner_free_during_run = bool(
                    await probe.fetchval("SELECT pg_try_advisory_lock($1,$2)", SCANNER, 0)
                )
                if scanner_free_during_run:
                    await probe.fetchval("SELECT pg_advisory_unlock($1,$2)", SCANNER, 0)
            entered.set()
            await release.wait()
            return {"bank_id": bank, "backend": "sharded"}

        monkeypatch.setattr(Promotion, "run", _fake_run)
        worker = PromotionWorker(store)
        tick_task = asyncio.create_task(worker.tick())
        await asyncio.wait_for(entered.wait(), 5)
        release.set()
        await asyncio.wait_for(tick_task, 5)
        assert scanner_free_during_run is True


async def test_promotion_worker_skips_actively_owned_recoveries_without_stalling_on_owner_lock(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Another replica's tick skips in-flight promotions whose OWNER lock is actively held in pg_locks."""
    from pg_bank_sharding.coordination import OWNER

    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, dim=384)

    async with managed_engine(pg_db_url, mode="none"):
        store = get_memories()
        await _stop_worker(store)
        async with pg_conn(pg_db_url) as conn:
            await conn.execute("INSERT INTO banks(bank_id) VALUES ('in-flight-bank')")
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE}(tenant_schema, bank_id, backend, migration_state, promotion_prefix, attempt_id) "
                "VALUES ('public', 'in-flight-bank', 'shared', 'backfilling', 'bank_12345678', 'attempt_live')"
            )

        attempted: list[tuple[str, str]] = []

        async def _spy_run(self: Promotion, bank: str, schema: str = "public", **_kw: Any) -> dict[str, Any]:
            attempted.append((schema, bank))
            return {"bank_id": bank, "backend": "shared"}

        monkeypatch.setattr(Promotion, "run", _spy_run)
        worker = PromotionWorker(store)

        # While another replica holds OWNER('public', 'in-flight-bank'), tick() must NOT attempt recovery.
        async with pg_conn(pg_db_url) as owner_conn:
            async with session_lock(owner_conn, OWNER, _advisory_key("public", "in-flight-bank")):
                await worker.tick()
                assert attempted == []

        # Once OWNER is released (simulating a crashed replica), tick() picks it up immediately.
        await worker.tick()
        assert attempted == [("public", "in-flight-bank")]


async def test_promotion_worker_cluster_scanner_lock_serializes_replicas(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only one replica runs PromotionWorker.tick() at a time via non-blocking SCANNER advisory lock."""
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, dim=384)

    async with managed_engine(pg_db_url, mode="auto"):
        store = get_memories()
        await _stop_worker(store)
        store._sharding_config = replace(store._sharding_config, mode="auto", promote_min_rows=500000)

        # While another connection holds SCANNER(0), tick() returns immediately without scanning schemas.
        discovered_calls = 0
        worker = PromotionWorker(store)
        orig_discover = worker._discover_schemas

        async def _spy_discover() -> list[str]:
            nonlocal discovered_calls
            discovered_calls += 1
            return await orig_discover()

        monkeypatch.setattr(worker, "_discover_schemas", _spy_discover)

        async with pg_conn(pg_db_url) as lock_holder:
            assert await lock_holder.fetchval("SELECT pg_try_advisory_lock($1,$2)", SCANNER, 0)
            try:
                await worker.tick()
                assert discovered_calls == 0
                # PromotionWorker never touches _coord_pool during tick().
                assert store._coord_pool is None
            finally:
                await lock_holder.fetchval("SELECT pg_advisory_unlock($1,$2)", SCANNER, 0)

        # Once SCANNER(0) is released (e.g. holder disconnects), tick() acquires it and runs.
        await worker.tick()
        assert discovered_calls == 1
        assert store._coord_pool is None

        # Verify partial index from 0005 exists.
        async with pg_conn(pg_db_url) as conn:
            has_idx = await conn.fetchval(
                "SELECT EXISTS ("
                "SELECT 1 FROM pg_indexes WHERE schemaname = '_omh_pg_bank_sharding' "
                "AND tablename = 'bank_storage_routes' AND indexname = 'bank_storage_routes_active_work_idx'"
                ")"
            )
            assert has_idx is True


async def test_promotion_worker_prefilters_cold_schemas_supports_pooled_and_avoids_small_bank_write_amp(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cold tenant schemas are skipped without probing banks/memory_units, while pooled whales, pinned_sharded, and recovery always run."""
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "1")
    clear_config_cache()
    await migrate_core_and_ext(
        pg_db_url,
        schemas=("public", "tenant_cold", "tenant_pinned", "tenant_pooled_hot", "tenant_un_analyzed"),
        dim=384,
    )

    async with managed_engine(pg_db_url, mode="auto"):
        store = get_memories()
        await _stop_worker(store)
        store._sharding_config = replace(store._sharding_config, mode="auto", promote_min_rows=200, pool_max_banks=1)
        store._route_store.config = store._sharding_config

        # Seed schemas:
        # - tenant_cold: 5 tiny rows (< 200 / 2, tiny relation size) -> must be skipped
        # - tenant_pinned: 1 row but pinned_sharded -> must NOT be skipped
        # - tenant_pooled_hot: pool_0001_memory_units has 220 rows (while native memory_units has 0!) -> must NOT be skipped
        # - tenant_un_analyzed: 210 rows inserted with no ANALYZE -> byte/insert safeguard includes it; also has a tiny bank (< 200 rows) that must NOT write a route row
        async with pg_conn(pg_db_url) as conn:
            await conn.execute("INSERT INTO tenant_cold.banks(bank_id) VALUES ('cold-small')")
            await conn.execute(
                "INSERT INTO tenant_cold.memory_units(bank_id, text, fact_type) "
                "SELECT 'cold-small', 'small fact', 'world' FROM generate_series(1, 5)"
            )
            await conn.execute("ANALYZE tenant_cold.memory_units")

            await conn.execute("INSERT INTO tenant_pinned.banks(bank_id) VALUES ('pinned-bank')")
            await conn.execute(
                "INSERT INTO tenant_pinned.memory_units(bank_id, text, fact_type) VALUES ('pinned-bank', 'pinned fact', 'world')"
            )
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE}(tenant_schema, bank_id, backend, policy) "
                "VALUES ('tenant_pinned', 'pinned-bank', 'shared', 'pinned_sharded')"
            )
            await conn.execute("ANALYZE tenant_pinned.memory_units")

            await conn.execute("INSERT INTO tenant_un_analyzed.banks(bank_id) VALUES ('hot-un-analyzed'), ('tiny-neighbor')")
            await conn.execute(
                "INSERT INTO tenant_un_analyzed.memory_units(bank_id, text, fact_type) "
                "SELECT 'hot-un-analyzed', 'fresh fact ' || g, 'world' FROM generate_series(1, 210) g"
            )
            await conn.execute(
                "INSERT INTO tenant_un_analyzed.memory_units(bank_id, text, fact_type) "
                "VALUES ('tiny-neighbor', 'tiny fact', 'world')"
            )

        # Create a rollover pool in tenant_pooled_hot (pool_max_banks=1 puts 2nd bank in pool_0001)
        from hindsight_api.schema_context import _current_schema

        tok = _current_schema.set("tenant_pooled_hot")
        try:
            await store.ensure_bank_storage("p0-bank")
            await store.ensure_bank_storage("p1-whale")
        finally:
            _current_schema.reset(tok)

        async with pg_conn(pg_db_url) as conn:
            await conn.execute("INSERT INTO tenant_pooled_hot.banks(bank_id) VALUES ('p0-bank'), ('p1-whale')")
            await conn.execute(
                "INSERT INTO tenant_pooled_hot.pool_0001_memory_units(bank_id, text, fact_type) "
                "SELECT 'p1-whale', 'whale fact ' || g, 'world' FROM generate_series(1, 220) g"
            )
            await conn.execute("ANALYZE tenant_pooled_hot.memory_units")
            await conn.execute("ANALYZE tenant_pooled_hot.pool_0001_memory_units")

        worker = PromotionWorker(store)
        all_schemas = ["public", "tenant_cold", "tenant_pinned", "tenant_pooled_hot", "tenant_un_analyzed"]
        monkeypatch.setattr(worker, "_discover_schemas", lambda: asyncio.sleep(0, result=all_schemas))

        collected_schemas: list[str] = []
        orig_collect = worker._collect_due_banks

        async def _spy_collect(conn_or_pool: Any, schema: str, cfg: Any) -> list[str]:
            collected_schemas.append(schema)
            return await orig_collect(conn_or_pool, schema, cfg)

        monkeypatch.setattr(worker, "_collect_due_banks", _spy_collect)

        await worker.tick()

        # tenant_cold (and empty public) were skipped completely without probing banks/memory_units.
        assert "tenant_cold" not in collected_schemas
        assert "public" not in collected_schemas
        # tenant_pinned, tenant_pooled_hot (pool_0001!), and tenant_un_analyzed were all scanned.
        assert "tenant_pinned" in collected_schemas
        assert "tenant_pooled_hot" in collected_schemas
        assert "tenant_un_analyzed" in collected_schemas

        async with pg_conn(pg_db_url) as conn:
            # pinned_sharded was promoted immediately even though it had only 1 row.
            assert (
                await conn.fetchval(
                    f"SELECT backend FROM {ROUTES_TABLE} WHERE tenant_schema='tenant_pinned' AND bank_id='pinned-bank'"
                )
                == "sharded"
            )
            # p1-whale in pool_0001 was sampled once.
            assert (
                await conn.fetchval(
                    f"SELECT threshold_samples FROM {ROUTES_TABLE} "
                    "WHERE tenant_schema='tenant_pooled_hot' AND bank_id='p1-whale'"
                )
                == 1
            )
            # hot-un-analyzed was sampled once despite never being ANALYZEd.
            assert (
                await conn.fetchval(
                    f"SELECT threshold_samples FROM {ROUTES_TABLE} "
                    "WHERE tenant_schema='tenant_un_analyzed' AND bank_id='hot-un-analyzed'"
                )
                == 1
            )
            # tiny-neighbor in the same hot schema stayed below threshold and did NOT create a route row!
            assert (
                await conn.fetchval(
                    f"SELECT EXISTS(SELECT 1 FROM {ROUTES_TABLE} "
                    "WHERE tenant_schema='tenant_un_analyzed' AND bank_id='tiny-neighbor')"
                )
                is False
            )
            # p0-bank had sampled_at remain NULL (no write amplification on tiny pooled/shared bank).
            assert (
                await conn.fetchval(
                    f"SELECT sampled_at FROM {ROUTES_TABLE} "
                    "WHERE tenant_schema='tenant_pooled_hot' AND bank_id='p0-bank'"
                )
                is None
            )

        # Crash-recovery safety: a non-idle migration_state in a tiny/cold schema is ALWAYS recovered
        # even when table stats are 0 / below threshold.
        async with pg_conn(pg_db_url) as conn:
            await conn.execute(
                f"INSERT INTO {ROUTES_TABLE}(tenant_schema, bank_id, backend, migration_state, promotion_prefix, attempt_id) "
                "VALUES ('tenant_cold', 'cold-small', 'shared', 'preparing', 'bank_deadbeef', 'attempt_dead')"
            )
        await worker.tick()
        async with pg_conn(pg_db_url) as conn:
            row = await conn.fetchrow(
                f"SELECT backend, migration_state, promotion_prefix FROM {ROUTES_TABLE} "
                "WHERE tenant_schema='tenant_cold' AND bank_id='cold-small'"
            )
            assert dict(row) == {
                "backend": "shared",
                "migration_state": "failed",
                "promotion_prefix": None,
            }


async def test_multitenant_background_pruning_consolidation_metrics_and_list_single_pass(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pure-shared cold schemas short-circuit metrics/reconcile/upgrade, and idle list_bank_rows runs in one SQL pass."""
    from hindsight_api.engine.memories.postgres import PostgresMemories

    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    await migrate_core_and_ext(pg_db_url, schemas=("public", "tenant_shared_only"), dim=384)

    async with managed_engine(pg_db_url, mode="none") as mem:
        store = get_memories()
        await _stop_worker(store)
        rc = RequestContext(internal=True)
        await mem.retain_batch_async("shared-b", [{"content": "Shared bank memory."}], request_context=rc)

        # 1. Idle list_bank_rows executes PostgresMemories.list_bank_rows exactly once (no double scan).
        orig_list = PostgresMemories.list_bank_rows
        list_calls = 0

        async def _count_list(self: Any, *args: Any, **kwargs: Any) -> list[Any]:
            nonlocal list_calls
            list_calls += 1
            return await orig_list(self, *args, **kwargs)

        monkeypatch.setattr(PostgresMemories, "list_bank_rows", _count_list)
        async with mem._backend.acquire() as conn:
            rows = await store.list_bank_rows(
                conn=conn, fq_table=None, where_clause="WHERE b.kind = 'memory'", params=[]
            )
            assert [r["bank_id"] for r in rows] == ["shared-b"]
            assert list_calls == 1

            # 2. Pure-shared schema takes super() fast-path in count_consolidation_backlog without querying banks.
            queries: list[str] = []

            class _Spy:
                def __init__(self, inner: Any) -> None:
                    self._conn = inner

                def __getattr__(self, name: str) -> Any:
                    return getattr(self._conn, name)

                async def fetch(self, q: str, *a: Any, **kw: Any) -> Any:
                    queries.append(q)
                    return await self._conn.fetch(q, *a, **kw)

                async def fetchval(self, q: str, *a: Any, **kw: Any) -> Any:
                    queries.append(q)
                    return await self._conn.fetchval(q, *a, **kw)

                async def execute(self, q: str, *a: Any, **kw: Any) -> Any:
                    queries.append(q)
                    return await self._conn.execute(q, *a, **kw)

            spy = _Spy(conn)
            backlog = await store.count_consolidation_backlog(conn=spy, schema="public", per_bank=False)
            assert backlog.get(None, 0) >= 1
            assert not any('FROM "public"."banks"' in q for q in queries)

        # 3. reconcile_sharded_consolidation returns 0 immediately without calling list_tenants() when no shards/pools exist.
        tenant_ext_called = False

        class _FakeTenantExt:
            async def list_tenants(self) -> list[Any]:
                nonlocal tenant_ext_called
                tenant_ext_called = True
                return [SimpleNamespace(schema="tenant_shared_only", tenant_id="t1")]

        monkeypatch.setattr(mem, "_tenant_extension", _FakeTenantExt(), raising=False)
        assert await store.reconcile_sharded_consolidation(mem) == 0
        assert tenant_ext_called is False

        # 4. Startup reconcile_schema_templates_and_shards skips per-schema alembic_version lookups on pure-shared schemas.
        async with pg_conn(pg_db_url) as raw:
            synced = await reconcile_schema_templates_and_shards(raw, schemas=["public", "tenant_shared_only"])
            assert synced == 0
