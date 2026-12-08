"""Contract and real-PostgreSQL isolation tests for ``_seams.py`` and ``ShardedPostgresMemories``."""

from __future__ import annotations

import asyncio
import importlib
import inspect
import pkgutil
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import pytest
from _omh_sharding_conftest import pg_conn
from hindsight_api.engine import schema as schema_mod
from hindsight_api.engine.db.postgresql import PostgreSQLBackend
from hindsight_api.engine.memories import get_memories, pg as pg_pkg, postgres as postgres_mod, set_memories, sql_memories
from hindsight_api.engine.memories.postgres import PostgresMemories
from hindsight_api.engine.retain.types import CausalRelation, EntityRef, ProcessedFact, embedding_to_pgvector, pack_embedding
from hindsight_api.engine.search import bm25_term_selection as bts_mod
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_api.operation_runs import time_store_calls
from hindsight_ext_composite.migrations import run_extension_migrations

from pg_bank_sharding import _seams
from pg_bank_sharding._seams import get_active_shard_prefix, install_sharding_seams, shard_prefix_scope, verify_seam_contracts
from pg_bank_sharding.ddl import provision_bank_tables
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.memories import ShardedEntityResolver, ShardedPostgresMemories
from pg_bank_sharding.router import RouteStore, ShardingConfig, make_table_resolver


def _unit_vec(index: int, dim: int = 384) -> list[float]:
    vec = [0.0] * dim
    vec[index % dim] = 1.0
    vec[(index + 1) % dim] = 0.25
    return vec


def _fact(
    text: str, emb: list[float], when: datetime, ctx: str, entities: list[str], *, causal: list[CausalRelation] | None = None
) -> ProcessedFact:
    return ProcessedFact(
        fact_text=text, fact_type="experience", embedding=pack_embedding(emb),
        occurred_start=when, occurred_end=when, mentioned_at=when, context=ctx, metadata={"src": ctx},
        entities=[EntityRef(name=e) for e in entities], causal_relations=causal or [],
    )


def test_seams_contracts_pkgutil_binding_and_sql_memories_identity() -> None:
    install_sharding_seams()
    install_sharding_seams()
    verify_seam_contracts()

    for mod_info in pkgutil.iter_modules(pg_pkg.__path__):
        mod = importlib.import_module(f"{pg_pkg.__name__}.{mod_info.name}")
        for attr_name, val in vars(mod).items():
            assert val is not _seams._orig_fq_store_table, f"{mod.__name__}.{attr_name} unwrapped"
            assert val is not _seams._orig_fq_store_table_explicit, f"{mod.__name__}.{attr_name} unwrapped"

    assert postgres_mod.fq_store_table is _seams._sharded_fq_store_table
    assert postgres_mod.fq_store_table_explicit is _seams._sharded_fq_store_table_explicit

    saved_fq = schema_mod.fq_store_table
    try:
        schema_mod.fq_store_table = _seams._orig_fq_store_table
        with pytest.raises(RuntimeError, match="schema.fq_store_table"):
            verify_seam_contracts()
    finally:
        schema_mod.fq_store_table = saved_fq
    verify_seam_contracts()

    prev = get_memories()
    store = ShardedPostgresMemories()
    try:
        timed_store = time_store_calls(store)
        assert timed_store is store and isinstance(timed_store, PostgresMemories)
        assert not timed_store.store_owned and not timed_store.store_owned_for("any-bank")
        assert inspect.isasyncgenfunction(timed_store.iter_archived_memories)
        assert inspect.iscoroutinefunction(timed_store.insert_facts)
        set_memories(timed_store)
        assert sql_memories() is timed_store
    finally:
        asyncio.run(store.shutdown())
        set_memories(prev)


async def test_seams_concurrent_gather_asyncgen_bm25_and_entity_resolver_isolation(pg_db_url: str) -> None:
    await asyncio.to_thread(
        run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384, vector_extension="pgvector", store_owned_memories=False
    )

    pre_store = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as raw_pre, raw_pre.transaction():
            assert await pre_store.get_route(raw_pre, "public", "missing-bank") is None
            assert await raw_pre.fetchval("SELECT 99") == 99
    finally:
        pre_store.close()

    await run_extension_migrations(
        MANIFEST.id, version_locations=MIGRATIONS_VERSIONS_DIR, schema=MANIFEST.migration_schema, database_url=pg_db_url
    )

    rstore_none, rstore_all = RouteStore(ShardingConfig(mode="none")), RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as raw_conn:
            await raw_conn.execute(
                'INSERT INTO "public"."banks" (bank_id) VALUES ($1), ($2), ($3)', "bank-shared", "bank-alpha", "bank-beta"
            )
            route_shared = await rstore_none.ensure_route(raw_conn, "public", "bank-shared", in_core_banks=True)
            route_a = await rstore_all.ensure_route(raw_conn, "public", "bank-alpha", in_core_banks=False)
            route_b = await rstore_all.ensure_route(raw_conn, "public", "bank-beta", in_core_banks=False)
            assert not route_shared.is_sharded and route_a.is_sharded and route_b.is_sharded
            await provision_bank_tables(raw_conn, route_a, embedding_dimension=384)
            await provision_bank_tables(raw_conn, route_b, embedding_dimension=384)
    finally:
        rstore_none.close()
        rstore_all.close()

    fq_a, fq_b = make_table_resolver("public", route_a.table_prefix), make_table_resolver("public", route_b.table_prefix)
    backend = PostgreSQLBackend()
    await backend.initialize(pg_db_url, min_size=1, max_size=6)
    prev_memories = get_memories()
    store = ShardedPostgresMemories()
    store._core_backend = backend
    set_memories(store)
    try:
        now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
        emb0, emb_b, emb_s = _unit_vec(0), _unit_vec(50), _unit_vec(100)
        resolver = store.create_entity_resolver(
            backend=backend, entity_lookup="full", entity_resolution_batch_size=100,
            intrabatch_merge_similarity=0.5, entity_resolution_max_candidates=200, merge_min_similarity=0.3,
        )
        assert isinstance(resolver, ShardedEntityResolver)

        async with backend.acquire() as conn:
            async with conn.transaction():
                facts_a = [
                    _fact("Alice joined orbital propulsion in Berlin.", emb0, now - timedelta(hours=2), "a1", ["Alice", "Berlin"]),
                    _fact(
                        "Alice launched orbital telemetry after assembly.", emb0, now - timedelta(hours=1), "a2", ["Alice"],
                        causal=[CausalRelation(relation_type="caused_by", target_fact_index=0)],
                    ),
                ]
                facts_b = [_fact("Bob calibrated sonar arrays in Munich.", emb_b, now - timedelta(hours=1), "b1", ["Bob", "Munich"])]
                facts_s = [_fact("Carol archived legacy records in Geneva.", emb_s, now - timedelta(hours=1), "s1", ["Carol"])]

                res_a = await store.resolve_entities(
                    entity_resolver=resolver, conn=conn, bank_id="bank-alpha", unit_ids=["a0", "a1"],
                    sentences=[f.fact_text for f in facts_a], context="alpha",
                    fact_dates=[f.occurred_start for f in facts_a], llm_entities=[[{"text": e.name} for e in f.entities] for f in facts_a],
                )
                uids_a = await store.insert_facts(conn=conn, ops=backend.ops, bank_id="bank-alpha", facts=facts_a)
                map_a = {"a0": uids_a[0], "a1": uids_a[1]}
                await resolver.reassert_entities_batch("bank-alpha", res_a.resolved_entities, conn=conn)
                await resolver.link_units_to_entities_batch(
                    [(map_a[u], res_a.resolved_entities[i].entity_id, dt) for i, (u, _, dt) in enumerate(res_a.entity_to_unit)],
                    conn=conn, bank_id="bank-alpha",
                )
                await store.create_temporal_links(conn=conn, ops=backend.ops, bank_id="bank-alpha", unit_ids=uids_a)
                await store.create_semantic_links(
                    conn=conn, ops=backend.ops, bank_id="bank-alpha", unit_ids=uids_a, embeddings=[f.embedding for f in facts_a], threshold=0.5
                )
                await store.create_causal_links(
                    conn=conn, ops=backend.ops, bank_id="bank-alpha", unit_ids=uids_a, causal_relations_per_fact=[f.causal_relations for f in facts_a]
                )

                res_b = await store.resolve_entities(
                    entity_resolver=resolver, conn=conn, bank_id="bank-beta", unit_ids=["b0"],
                    sentences=[facts_b[0].fact_text], context="beta", fact_dates=[facts_b[0].occurred_start],
                    llm_entities=[[{"text": e.name} for e in facts_b[0].entities]],
                )
                uids_b = await store.insert_facts(conn=conn, ops=backend.ops, bank_id="bank-beta", facts=facts_b)
                await resolver.link_units_to_entities_batch(
                    [(uids_b[0], res_b.resolved_entities[i].entity_id, dt) for i, (_u, _, dt) in enumerate(res_b.entity_to_unit)],
                    conn=conn, bank_id="bank-beta",
                )

                res_s = await store.resolve_entities(
                    entity_resolver=resolver, conn=conn, bank_id="bank-shared", unit_ids=["s0"],
                    sentences=[facts_s[0].fact_text], context="shared", fact_dates=[facts_s[0].occurred_start], llm_entities=[[{"text": "Carol"}]],
                )
                uids_s = await store.insert_facts(conn=conn, ops=backend.ops, bank_id="bank-shared", facts=facts_s)
                await resolver.link_units_to_entities_batch(
                    [(uids_s[0], res_s.resolved_entities[0].entity_id, facts_s[0].occurred_start)], conn=conn, bank_id="bank-shared"
                )

                alice_id = next(e.entity_id for e in res_a.resolved_entities if e.canonical_name == "Alice")
                resolver.forget_pending_mentions([str(alice_id)])
                await resolver.flush_pending_stats(conn=conn)

                res_disc = await store.resolve_entities(
                    entity_resolver=resolver, conn=conn, bank_id="bank-alpha", unit_ids=["a-disc"],
                    sentences=["Alice inspected Berlin."], context="disc", fact_dates=[now], llm_entities=[[{"text": "Alice"}, {"text": "Berlin"}]],
                )
                await resolver.link_units_to_entities_batch(
                    [(uids_a[0], e.entity_id, now) for e in res_disc.resolved_entities], conn=conn, bank_id="bank-alpha"
                )
                assert resolver._pending_stats and resolver._pending_cooccurrences
                resolver.discard_pending_stats()
                assert not resolver._pending_stats and not resolver._pending_cooccurrences

                for b_id, u_id, sent, ents in (
                    ("bank-alpha", "a-err", "Alice inspected Berlin.", ["Alice", "Berlin"]),
                    ("bank-beta", "b-err", "Bob inspected Munich.", ["Bob", "Munich"]),
                ):
                    await store.resolve_entities(
                        entity_resolver=resolver, conn=conn, bank_id=b_id, unit_ids=[u_id],
                        sentences=[sent], context=u_id, fact_dates=[now], llm_entities=[[{"text": e} for e in ents]],
                    )
                with (
                    patch.object(ShardedEntityResolver.__bases__[0], "flush_pending_stats", side_effect=RuntimeError("simulated flush error")),
                    pytest.raises(RuntimeError, match="simulated flush error"),
                ):
                    await resolver.flush_pending_stats(conn=conn)
                assert not resolver._pending_stats and not resolver._pending_cooccurrences

            assert await conn.fetchval('SELECT COUNT(*) FROM "public"."memory_units"') == 1
            assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_a('memory_units')}") == 2
            assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_b('memory_units')}") == 1
            assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_a('entity_cooccurrences')}") == 1
            assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_b('entity_cooccurrences')}") == 1
            assert await conn.fetchval('SELECT COUNT(*) FROM "public"."entity_cooccurrences"') == 0
            assert await conn.fetchval(f"SELECT mention_count FROM {fq_a('entities')} WHERE canonical_name = 'Alice'") == 1
            assert await conn.fetchval(f"SELECT mention_count FROM {fq_b('entities')} WHERE canonical_name = 'Bob'") == 1
            assert await conn.fetchval('SELECT mention_count FROM "public"."entities" WHERE canonical_name = \'Carol\'') == 1

        win = (now - timedelta(days=1), now + timedelta(days=1))
        rec_s, rec_a, rec_b = await asyncio.gather(
            store.recall_unified(conn=backend, bank_id="bank-shared", fact_types=["experience"], query_embedding=embedding_to_pgvector(emb_s), query_text="Carol Geneva", limit=10, temporal_window=win),
            store.recall_unified(conn=backend, bank_id="bank-alpha", fact_types=["experience"], query_embedding=embedding_to_pgvector(emb0), query_text="Alice orbital Berlin", limit=10, temporal_window=win),
            store.recall_unified(conn=backend, bank_id="bank-beta", fact_types=["experience"], query_embedding=embedding_to_pgvector(emb_b), query_text="Bob sonar Munich", limit=10, temporal_window=win),
        )
        assert get_active_shard_prefix() is None
        assert {r.id for r in rec_s["experience"].semantic} == set(uids_s)
        assert {r.id for r in rec_a["experience"].semantic} == set(uids_a) and len(rec_a["experience"].graph) >= 1
        assert {r.id for r in rec_b["experience"].semantic} == set(uids_b)

        observed_tables: list[str] = []
        orig_sel = getattr(bts_mod, "_orig_select_selective_bm25_tokens", _seams._orig_select_selective_bm25_tokens)

        async def _spy_sel(c, tokens, *, schema, table, language, max_terms, **kwargs):
            observed_tables.append(table)
            return await orig_sel(c, tokens, schema=schema, table=table, language=language, max_terms=max_terms, **kwargs)

        long_q = " ".join(f"tok{i:02d}" for i in range(25)) + " Alice Berlin"
        with patch.object(bts_mod, "select_selective_bm25_tokens", side_effect=_spy_sel):
            async with backend.acquire() as conn:
                await store.search(conn=conn, bank_id="bank-alpha", fact_types=["experience"], query_embedding=embedding_to_pgvector(emb0), query_text=long_q, limit=5)
                await store.search(conn=conn, bank_id="bank-shared", fact_types=["experience"], query_embedding=embedding_to_pgvector(emb_s), query_text=long_q, limit=5)
        assert observed_tables == [f"{route_a.table_prefix}_memory_units", "memory_units"]

        async with backend.acquire() as conn, conn.transaction():
            assert await store.invalidate_memory(conn=conn, fq_table=None, bank_id="bank-shared", unit_id=uids_s[0], reason="s-arch")
            assert await store.invalidate_memory(conn=conn, fq_table=None, bank_id="bank-alpha", unit_id=uids_a[1], reason="a-arch")
            assert await store.invalidate_memory(conn=conn, fq_table=None, bank_id="bank-beta", unit_id=uids_b[0], reason="b-arch")

        gens = [
            store.iter_archived_memories(backend=backend, fq_table=None, bank_id=b, page_size=1)
            for b in ("bank-alpha", "bank-shared", "bank-beta")
        ]
        try:
            pages = []
            for g in gens:
                pages.append(await anext(g))
                assert get_active_shard_prefix() is None
            assert [[r["invalidation_reason"] for r in p] for p in pages] == [["a-arch"], ["s-arch"], ["b-arch"]]
        finally:
            for g in gens:
                await g.aclose()

        async with backend.acquire() as conn, conn.transaction():
            await store.restore_memory(conn=conn, fq_table=None, bank_id="bank-alpha", unit_id=uids_a[1])
            await store.enqueue_entity_prune_candidates(conn=conn, fq_table=None, bank_id="bank-alpha", affected_unit_ids=[uids_a[0]])
            await store.clear_unit_entities(conn=conn, fq_table=None, bank_id="bank-alpha", unit_id=uids_a[0])
        assert (await store.relink_pass(backend=backend, fq_table=None, bank_id="bank-alpha", config=None)).queue_exhausted is True
        prune_res = await store.entity_prune_pass(backend=backend, fq_table=None, bank_id="bank-alpha")
        assert prune_res.queue_exhausted is True and prune_res.orphan_entities_pruned >= 1

        with shard_prefix_scope("bank_outer111"):
            assert get_active_shard_prefix() == "bank_outer111"
            with shard_prefix_scope(None):
                assert get_active_shard_prefix() is None
            assert get_active_shard_prefix() == "bank_outer111"
        assert get_active_shard_prefix() is None

        async with backend.acquire() as conn:
            assert await store._resolve_route("memo-adopt-bank", conn_or_pool=conn) is None
            with pytest.raises(RuntimeError, match="abort-tx"):
                async with conn.transaction():
                    await conn.execute(
                        "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, bank_id, backend, table_prefix) VALUES ('public', 'memo-tx-bank', 'sharded', 'bank_tx999999')"
                    )
                    tx_r = await store._resolve_route("memo-tx-bank", conn_or_pool=conn)
                    assert tx_r is not None and tx_r.is_sharded
                    raise RuntimeError("abort-tx")
            assert await store._resolve_route("memo-tx-bank", conn_or_pool=conn) is None

            async with pg_conn(pg_db_url) as peer:
                await peer.execute(
                    "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, bank_id, backend, table_prefix) VALUES ('public', 'memo-adopt-bank', 'sharded', 'bank_ad001122')"
                )
            await store.ensure_bank_storage("memo-adopt-bank")
            adopted = await store._resolve_route("memo-adopt-bank", conn_or_pool=conn)
            assert adopted is not None and adopted.table_prefix == "bank_ad001122"
    finally:
        await store.shutdown()
        set_memories(prev_memories)
        await backend.shutdown()
