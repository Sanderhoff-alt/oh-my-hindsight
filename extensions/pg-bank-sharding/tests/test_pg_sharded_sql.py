"""Contract and real-PostgreSQL isolation tests for ``_seams.py`` and ``ShardedPostgresMemories``."""

from __future__ import annotations

import asyncio
import importlib
import inspect
import os
import pkgutil
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import asyncpg
import pytest
from hindsight_api.engine import schema as schema_mod
from hindsight_api.engine.db.postgresql import PostgreSQLBackend
from hindsight_api.engine.memories import get_memories, pg as pg_pkg, postgres as postgres_mod, set_memories, sql_memories
from hindsight_api.engine.memories.postgres import PostgresMemories
from hindsight_api.engine.retain.types import CausalRelation, EntityRef, ProcessedFact, embedding_to_pgvector, pack_embedding
from hindsight_api.engine.search import bm25_term_selection as bts_mod
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_api.operation_runs import time_store_calls
from hindsight_ext_composite.migrations import run_extension_migrations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from pg_bank_sharding import _seams
from pg_bank_sharding._seams import (
    get_active_shard_prefix,
    install_sharding_seams,
    shard_prefix_scope,
    verify_seam_contracts,
)
from pg_bank_sharding.ddl import provision_bank_tables
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.memories import ShardedEntityResolver, ShardedPostgresMemories
from pg_bank_sharding.router import RouteStore, ShardingConfig, make_table_resolver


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

    pg0 = EmbeddedPostgres(name=f"omh-sharding-seams-test-{os.getpid()}")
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


@contextmanager
def _temp_db(pg_server_url: str) -> Iterator[str]:
    db_name = f"test_sharding_seams_{uuid.uuid4().hex[:8]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


def _unit_vec(index: int, dim: int = 384) -> list[float]:
    vec = [0.0] * dim
    vec[index % dim] = 1.0
    vec[(index + 1) % dim] = 0.25
    return vec


def test_seams_contracts_pkgutil_binding_and_sql_memories_identity() -> None:
    """Verify idempotent seam installation, pkgutil pg.* coverage, fail-fast checks, and time_store_calls."""
    install_sharding_seams()
    install_sharding_seams()  # idempotent
    verify_seam_contracts()

    # Every pg.* module importing fq_store_table at module scope must be rebound to _sharded_fq_store_table
    for mod_info in pkgutil.iter_modules(pg_pkg.__path__):
        mod = importlib.import_module(f"{pg_pkg.__name__}.{mod_info.name}")
        for attr_name, val in vars(mod).items():
            assert val is not _seams._orig_fq_store_table, (
                f"{mod.__name__}.{attr_name} still points to un-wrapped fq_store_table"
            )
            assert val is not _seams._orig_fq_store_table_explicit, (
                f"{mod.__name__}.{attr_name} still points to un-wrapped fq_store_table_explicit"
            )

    assert postgres_mod.fq_store_table is _seams._sharded_fq_store_table
    assert postgres_mod.fq_store_table_explicit is _seams._sharded_fq_store_table_explicit

    # Tampering with a bound seam attribute must fail fast on verify_seam_contracts()
    saved_fq = schema_mod.fq_store_table
    try:
        schema_mod.fq_store_table = _seams._orig_fq_store_table
        with pytest.raises(RuntimeError, match="schema.fq_store_table"):
            verify_seam_contracts()
    finally:
        schema_mod.fq_store_table = saved_fq
    verify_seam_contracts()

    # ShardedPostgresMemories is a PostgresMemories subclass, preserved by time_store_calls & sql_memories()
    prev = get_memories()
    store = ShardedPostgresMemories()
    try:
        timed_store = time_store_calls(store)
        assert timed_store is store
        assert isinstance(timed_store, PostgresMemories)
        assert timed_store.store_owned is False
        assert timed_store.store_owned_for("any-bank") is False
        assert inspect.isasyncgenfunction(timed_store.iter_archived_memories)
        assert inspect.iscoroutinefunction(timed_store.insert_facts)
        set_memories(timed_store)
        assert sql_memories() is timed_store
    finally:
        asyncio.run(store.shutdown())
        set_memories(prev)


def test_seams_concurrent_gather_asyncgen_bm25_and_entity_resolver_isolation(pg_server_url: str) -> None:
    """Exercise concurrent gather ContextVar isolation, interleaved asyncgen, BM25 pg_stats, and ShardedEntityResolver."""

    async def _run() -> None:
        with _temp_db(pg_server_url) as db_url:
            await asyncio.to_thread(
                run_migrations_for_schemas,
                db_url,
                ["public"],
                embedding_dimension=384,
                vector_extension="pgvector",
                store_owned_memories=False,
            )

            # 0. Verify open-transaction safety BEFORE extension migrations create bank_storage_routes
            raw_pre = await asyncpg.connect(db_url)
            pre_store = RouteStore(ShardingConfig(mode="all_new"))
            try:
                async with raw_pre.transaction():
                    assert await pre_store.get_route(raw_pre, "public", "missing-bank") is None
                    assert await raw_pre.fetchval("SELECT 99") == 99
            finally:
                pre_store.close()
                await raw_pre.close()

            await run_extension_migrations(
                MANIFEST.id,
                version_locations=MIGRATIONS_VERSIONS_DIR,
                schema=MANIFEST.migration_schema,
                database_url=db_url,
            )

            # Provision 1 shared bank ("bank-shared") and 2 sharded banks ("bank-alpha", "bank-beta")
            raw_conn = await asyncpg.connect(db_url)
            try:
                await raw_conn.execute(
                    'INSERT INTO "public"."banks" (bank_id) VALUES ($1), ($2), ($3)',
                    "bank-shared",
                    "bank-alpha",
                    "bank-beta",
                )
                rstore_none = RouteStore(ShardingConfig(mode="none"))
                rstore_all = RouteStore(ShardingConfig(mode="all_new"))
                try:
                    route_shared = await rstore_none.ensure_route(
                        raw_conn, "public", "bank-shared", in_core_banks=True
                    )
                    route_a = await rstore_all.ensure_route(
                        raw_conn, "public", "bank-alpha", in_core_banks=False
                    )
                    route_b = await rstore_all.ensure_route(
                        raw_conn, "public", "bank-beta", in_core_banks=False
                    )
                    assert not route_shared.is_sharded
                    assert route_a.is_sharded and route_b.is_sharded
                    await provision_bank_tables(raw_conn, route_a, embedding_dimension=384)
                    await provision_bank_tables(raw_conn, route_b, embedding_dimension=384)
                finally:
                    rstore_none.close()
                    rstore_all.close()
            finally:
                await raw_conn.close()

            fq_a = make_table_resolver("public", route_a.table_prefix)
            fq_b = make_table_resolver("public", route_b.table_prefix)

            backend = PostgreSQLBackend()
            await backend.initialize(db_url, min_size=1, max_size=6)
            prev_memories = get_memories()
            store = ShardedPostgresMemories()
            store._core_backend = backend
            set_memories(store)
            try:
                now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
                emb0 = _unit_vec(0)
                emb1 = _unit_vec(0)
                emb_b = _unit_vec(50)
                emb_s = _unit_vec(100)

                resolver = store.create_entity_resolver(
                    backend=backend,
                    entity_lookup="full",
                    entity_resolution_batch_size=100,
                    intrabatch_merge_similarity=0.5,
                    entity_resolution_max_candidates=200,
                    merge_min_similarity=0.3,
                )
                assert isinstance(resolver, ShardedEntityResolver)

                # 1. Multi-bank entity resolution + pending stats + co-occurrences in the SAME task
                async with backend.acquire() as conn:
                    async with conn.transaction():
                        facts_a = [
                            ProcessedFact(
                                fact_text="Alice joined orbital propulsion in Berlin.",
                                fact_type="experience",
                                embedding=pack_embedding(emb0),
                                occurred_start=now - timedelta(hours=2),
                                occurred_end=now - timedelta(hours=2),
                                mentioned_at=now - timedelta(hours=2),
                                context="alpha-1",
                                metadata={"src": "a1"},
                                entities=[EntityRef(name="Alice"), EntityRef(name="Berlin")],
                            ),
                            ProcessedFact(
                                fact_text="Alice launched orbital telemetry after assembly.",
                                fact_type="experience",
                                embedding=pack_embedding(emb1),
                                occurred_start=now - timedelta(hours=1),
                                occurred_end=now - timedelta(hours=1),
                                mentioned_at=now - timedelta(hours=1),
                                context="alpha-2",
                                metadata={"src": "a2"},
                                entities=[EntityRef(name="Alice")],
                                causal_relations=[CausalRelation(relation_type="caused_by", target_fact_index=0)],
                            ),
                        ]
                        facts_b = [
                            ProcessedFact(
                                fact_text="Bob calibrated sonar arrays in Munich.",
                                fact_type="experience",
                                embedding=pack_embedding(emb_b),
                                occurred_start=now - timedelta(hours=1),
                                occurred_end=now - timedelta(hours=1),
                                mentioned_at=now - timedelta(hours=1),
                                context="beta-1",
                                metadata={"src": "b1"},
                                entities=[EntityRef(name="Bob"), EntityRef(name="Munich")],
                            )
                        ]
                        facts_s = [
                            ProcessedFact(
                                fact_text="Carol archived legacy records in Geneva.",
                                fact_type="experience",
                                embedding=pack_embedding(emb_s),
                                occurred_start=now - timedelta(hours=1),
                                occurred_end=now - timedelta(hours=1),
                                mentioned_at=now - timedelta(hours=1),
                                context="shared-1",
                                metadata={"src": "s1"},
                                entities=[EntityRef(name="Carol")],
                            )
                        ]

                        res_a = await store.resolve_entities(
                            entity_resolver=resolver,
                            conn=conn,
                            bank_id="bank-alpha",
                            unit_ids=["a0", "a1"],
                            sentences=[f.fact_text for f in facts_a],
                            context="alpha",
                            fact_dates=[f.occurred_start for f in facts_a],
                            llm_entities=[[{"text": e.name} for e in f.entities] for f in facts_a],
                        )
                        uids_a = await store.insert_facts(conn=conn, ops=backend.ops, bank_id="bank-alpha", facts=facts_a)
                        map_a = {"a0": uids_a[0], "a1": uids_a[1]}
                        await resolver.reassert_entities_batch("bank-alpha", res_a.resolved_entities, conn=conn)
                        await resolver.link_units_to_entities_batch(
                            [
                                (map_a[u], res_a.resolved_entities[i].entity_id, dt)
                                for i, (u, _, dt) in enumerate(res_a.entity_to_unit)
                            ],
                            conn=conn,
                            bank_id="bank-alpha",
                        )
                        await store.create_temporal_links(conn=conn, ops=backend.ops, bank_id="bank-alpha", unit_ids=uids_a)
                        await store.create_semantic_links(
                            conn=conn,
                            ops=backend.ops,
                            bank_id="bank-alpha",
                            unit_ids=uids_a,
                            embeddings=[f.embedding for f in facts_a],
                            threshold=0.5,
                        )
                        await store.create_causal_links(
                            conn=conn,
                            ops=backend.ops,
                            bank_id="bank-alpha",
                            unit_ids=uids_a,
                            causal_relations_per_fact=[f.causal_relations for f in facts_a],
                        )

                        # Interleave bank-beta and bank-shared on the SAME resolver & conn before flushing!
                        res_b = await store.resolve_entities(
                            entity_resolver=resolver,
                            conn=conn,
                            bank_id="bank-beta",
                            unit_ids=["b0"],
                            sentences=[facts_b[0].fact_text],
                            context="beta",
                            fact_dates=[facts_b[0].occurred_start],
                            llm_entities=[[{"text": e.name} for e in facts_b[0].entities]],
                        )
                        uids_b = await store.insert_facts(conn=conn, ops=backend.ops, bank_id="bank-beta", facts=facts_b)
                        await resolver.link_units_to_entities_batch(
                            [
                                (uids_b[0], res_b.resolved_entities[i].entity_id, dt)
                                for i, (_u, _, dt) in enumerate(res_b.entity_to_unit)
                            ],
                            conn=conn,
                            bank_id="bank-beta",
                        )

                        res_s = await store.resolve_entities(
                            entity_resolver=resolver,
                            conn=conn,
                            bank_id="bank-shared",
                            unit_ids=["s0"],
                            sentences=[facts_s[0].fact_text],
                            context="shared",
                            fact_dates=[facts_s[0].occurred_start],
                            llm_entities=[[{"text": "Carol"}]],
                        )
                        uids_s = await store.insert_facts(conn=conn, ops=backend.ops, bank_id="bank-shared", facts=facts_s)
                        await resolver.link_units_to_entities_batch(
                            [(uids_s[0], res_s.resolved_entities[0].entity_id, facts_s[0].occurred_start)],
                            conn=conn,
                            bank_id="bank-shared",
                        )

                        # Exercise forget_pending_mentions on one Alice mention -> mention_count becomes 1 instead of 2
                        alice_id = next(e.entity_id for e in res_a.resolved_entities if e.canonical_name == "Alice")
                        resolver.forget_pending_mentions([str(alice_id)])

                        await resolver.flush_pending_stats(conn=conn)

                        # Exercise discard_pending_stats and flush_pending_stats error cleanup across multiple buckets
                        res_disc = await store.resolve_entities(
                            entity_resolver=resolver,
                            conn=conn,
                            bank_id="bank-alpha",
                            unit_ids=["a-disc"],
                            sentences=["Alice inspected Berlin."],
                            context="disc",
                            fact_dates=[now],
                            llm_entities=[[{"text": "Alice"}, {"text": "Berlin"}]],
                        )
                        await resolver.link_units_to_entities_batch(
                            [(uids_a[0], e.entity_id, now) for e in res_disc.resolved_entities],
                            conn=conn,
                            bank_id="bank-alpha",
                        )
                        assert resolver._pending_stats and resolver._pending_cooccurrences
                        resolver.discard_pending_stats()
                        assert not resolver._pending_stats and not resolver._pending_cooccurrences

                        await store.resolve_entities(
                            entity_resolver=resolver,
                            conn=conn,
                            bank_id="bank-alpha",
                            unit_ids=["a-err"],
                            sentences=["Alice inspected Berlin."],
                            context="err-a",
                            fact_dates=[now],
                            llm_entities=[[{"text": "Alice"}, {"text": "Berlin"}]],
                        )
                        await store.resolve_entities(
                            entity_resolver=resolver,
                            conn=conn,
                            bank_id="bank-beta",
                            unit_ids=["b-err"],
                            sentences=["Bob inspected Munich."],
                            context="err-b",
                            fact_dates=[now],
                            llm_entities=[[{"text": "Bob"}, {"text": "Munich"}]],
                        )
                        with (
                            patch.object(
                                ShardedEntityResolver.__bases__[0],
                                "flush_pending_stats",
                                side_effect=RuntimeError("simulated flush error"),
                            ),
                            pytest.raises(RuntimeError, match="simulated flush error"),
                        ):
                            await resolver.flush_pending_stats(conn=conn)
                        assert not resolver._pending_stats and not resolver._pending_cooccurrences

                    # Verify strict row & stat isolation across shared, alpha, and beta!
                    assert await conn.fetchval('SELECT COUNT(*) FROM "public"."memory_units"') == 1
                    assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_a('memory_units')}") == 2
                    assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_b('memory_units')}") == 1
                    assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_a('entity_cooccurrences')}") == 1
                    assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_b('entity_cooccurrences')}") == 1
                    assert await conn.fetchval('SELECT COUNT(*) FROM "public"."entity_cooccurrences"') == 0
                    assert (
                        await conn.fetchval(
                            f"SELECT mention_count FROM {fq_a('entities')} WHERE canonical_name = 'Alice'"
                        )
                        == 1
                    )
                    assert (
                        await conn.fetchval(
                            f"SELECT mention_count FROM {fq_b('entities')} WHERE canonical_name = 'Bob'"
                        )
                        == 1
                    )
                    assert (
                        await conn.fetchval(
                            'SELECT mention_count FROM "public"."entities" WHERE canonical_name = \'Carol\''
                        )
                        == 1
                    )

                # 2. Concurrent asyncio.gather recall_unified across shared, alpha, and beta (ContextVar isolation)
                rec_s, rec_a, rec_b = await asyncio.gather(
                    store.recall_unified(
                        conn=backend,
                        bank_id="bank-shared",
                        fact_types=["experience"],
                        query_embedding=embedding_to_pgvector(emb_s),
                        query_text="Carol Geneva",
                        limit=10,
                        temporal_window=(now - timedelta(days=1), now + timedelta(days=1)),
                    ),
                    store.recall_unified(
                        conn=backend,
                        bank_id="bank-alpha",
                        fact_types=["experience"],
                        query_embedding=embedding_to_pgvector(emb0),
                        query_text="Alice orbital Berlin",
                        limit=10,
                        temporal_window=(now - timedelta(days=1), now + timedelta(days=1)),
                    ),
                    store.recall_unified(
                        conn=backend,
                        bank_id="bank-beta",
                        fact_types=["experience"],
                        query_embedding=embedding_to_pgvector(emb_b),
                        query_text="Bob sonar Munich",
                        limit=10,
                        temporal_window=(now - timedelta(days=1), now + timedelta(days=1)),
                    ),
                )
                assert get_active_shard_prefix() is None
                assert {r.id for r in rec_s["experience"].semantic} == set(uids_s)
                assert {r.id for r in rec_a["experience"].semantic} == set(uids_a)
                assert len(rec_a["experience"].graph) >= 1
                assert {r.id for r in rec_b["experience"].semantic} == set(uids_b)

                # 3. BM25 selective term selection routes pg_stats lookup to <prefix>_memory_units for shards
                observed_tables: list[str] = []
                orig_sel = bts_mod._orig_select_selective_bm25_tokens if hasattr(bts_mod, "_orig_select_selective_bm25_tokens") else _seams._orig_select_selective_bm25_tokens

                async def _spy_sel(c, tokens, *, schema, table, language, max_terms):
                    observed_tables.append(table)
                    return await orig_sel(c, tokens, schema=schema, table=table, language=language, max_terms=max_terms)

                long_q = " ".join(f"tok{i:02d}" for i in range(25)) + " Alice Berlin"
                with patch.object(bts_mod, "select_selective_bm25_tokens", side_effect=_spy_sel):
                    async with backend.acquire() as conn:
                        await store.search(
                            conn=conn,
                            bank_id="bank-alpha",
                            fact_types=["experience"],
                            query_embedding=embedding_to_pgvector(emb0),
                            query_text=long_q,
                            limit=5,
                        )
                        await store.search(
                            conn=conn,
                            bank_id="bank-shared",
                            fact_types=["experience"],
                            query_embedding=embedding_to_pgvector(emb_s),
                            query_text=long_q,
                            limit=5,
                        )
                assert observed_tables == [f"{route_a.table_prefix}_memory_units", "memory_units"]

                # 4. Interleaved async generator iteration (iter_archived_memories) across shared + 2 shards
                async with backend.acquire() as conn:
                    async with conn.transaction():
                        assert await store.invalidate_memory(
                            conn=conn, fq_table=None, bank_id="bank-shared", unit_id=uids_s[0], reason="s-arch"
                        )
                        assert await store.invalidate_memory(
                            conn=conn, fq_table=None, bank_id="bank-alpha", unit_id=uids_a[1], reason="a-arch"
                        )
                        assert await store.invalidate_memory(
                            conn=conn, fq_table=None, bank_id="bank-beta", unit_id=uids_b[0], reason="b-arch"
                        )

                gen_s = store.iter_archived_memories(backend=backend, fq_table=None, bank_id="bank-shared", page_size=1)
                gen_a = store.iter_archived_memories(backend=backend, fq_table=None, bank_id="bank-alpha", page_size=1)
                gen_b = store.iter_archived_memories(backend=backend, fq_table=None, bank_id="bank-beta", page_size=1)
                try:
                    page_a = await anext(gen_a)
                    assert get_active_shard_prefix() is None  # no leak across yield!
                    page_s = await anext(gen_s)
                    assert get_active_shard_prefix() is None
                    page_b = await anext(gen_b)
                    assert get_active_shard_prefix() is None
                    assert [r["invalidation_reason"] for r in page_a] == ["a-arch"]
                    assert [r["invalidation_reason"] for r in page_s] == ["s-arch"]
                    assert [r["invalidation_reason"] for r in page_b] == ["b-arch"]
                finally:
                    await gen_s.aclose()
                    await gen_a.aclose()
                    await gen_b.aclose()

                # 5. Graph maintenance relink_pass & entity_prune_pass drain cleanly via native pg.graph + seams
                async with backend.acquire() as conn:
                    async with conn.transaction():
                        await store.restore_memory(
                            conn=conn, fq_table=None, bank_id="bank-alpha", unit_id=uids_a[1]
                        )
                        await store.enqueue_entity_prune_candidates(
                            conn=conn, fq_table=None, bank_id="bank-alpha", affected_unit_ids=[uids_a[0]]
                        )
                        await store.clear_unit_entities(
                            conn=conn, fq_table=None, bank_id="bank-alpha", unit_id=uids_a[0]
                        )
                relink_res = await store.relink_pass(
                    backend=backend, fq_table=None, bank_id="bank-alpha", config=None
                )
                assert relink_res.queue_exhausted is True
                prune_res = await store.entity_prune_pass(
                    backend=backend, fq_table=None, bank_id="bank-alpha"
                )
                assert prune_res.queue_exhausted is True
                assert prune_res.orphan_entities_pruned >= 1

                # Verify shard_prefix_scope cleanly restores outer state on nested entry/exit
                with shard_prefix_scope("bank_outer111"):
                    assert get_active_shard_prefix() == "bank_outer111"
                    with shard_prefix_scope(None):
                        assert get_active_shard_prefix() is None
                    assert get_active_shard_prefix() == "bank_outer111"
                assert get_active_shard_prefix() is None

                # 6. _conn_route_memo skips uncommitted tx routes and invalidates stale None when ensure_bank_storage adopts existing route
                async with backend.acquire() as conn:
                    assert await store._resolve_route("memo-adopt-bank", conn_or_pool=conn) is None
                    with pytest.raises(RuntimeError, match="abort-tx"):
                        async with conn.transaction():
                            await conn.execute(
                                "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes "
                                "(tenant_schema, bank_id, backend, table_prefix) "
                                "VALUES ('public', 'memo-tx-bank', 'sharded', 'bank_tx999999')"
                            )
                            tx_r = await store._resolve_route("memo-tx-bank", conn_or_pool=conn)
                            assert tx_r is not None and tx_r.is_sharded
                            raise RuntimeError("abort-tx")
                    assert await store._resolve_route("memo-tx-bank", conn_or_pool=conn) is None

                    peer = await asyncpg.connect(db_url)
                    try:
                        await peer.execute(
                            "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes "
                            "(tenant_schema, bank_id, backend, table_prefix) "
                            "VALUES ('public', 'memo-adopt-bank', 'sharded', 'bank_ad001122')"
                        )
                    finally:
                        await peer.close()
                    await store.ensure_bank_storage("memo-adopt-bank")
                    adopted = await store._resolve_route("memo-adopt-bank", conn_or_pool=conn)
                    assert adopted is not None and adopted.table_prefix == "bank_ad001122"
            finally:
                await store.shutdown()
                set_memories(prev_memories)
                await backend.shutdown()

    asyncio.run(_run())
