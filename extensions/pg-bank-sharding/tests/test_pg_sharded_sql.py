"""Real PostgreSQL tests verifying ``_pg_sharded`` SQL adapter isolation across shards."""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import asyncpg
import pytest
from hindsight_api.engine.db.postgresql import PostgreSQLBackend
from hindsight_api.engine.retain.types import CausalRelation, EntityRef, ProcessedFact, embedding_to_pgvector, pack_embedding
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_ext_composite.migrations import run_extension_migrations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from pg_bank_sharding import _pg_sharded
from pg_bank_sharding._pg_sharded.entity_resolver import EntityResolver
from pg_bank_sharding._pg_sharded.link_expansion import LinkExpansionRetriever
from pg_bank_sharding.ddl import provision_bank_tables
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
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

    pg0 = EmbeddedPostgres(name=f"omh-sharding-sql-test-{os.getpid()}")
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


async def _setup_migrated_db(pg_server_url: str, db_url: str) -> None:
    del pg_server_url
    await asyncio.to_thread(
        run_migrations_for_schemas,
        db_url,
        ["public"],
        embedding_dimension=384,
        vector_extension="pgvector",
        store_owned_memories=True,
    )
    await run_extension_migrations(
        MANIFEST.id,
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=MANIFEST.migration_schema,
        database_url=db_url,
    )


@contextmanager
def _temp_db(pg_server_url: str) -> Iterator[str]:
    db_name = f"test_sharded_sql_{uuid.uuid4().hex[:8]}"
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


class _StubMemories:
    async def record_unit_entities(
        self,
        *,
        conn,
        ops,
        fq_table,
        bank_id: str | None = None,
        unit_ids,
        entity_ids,
    ) -> None:
        del bank_id
        await ops.bulk_insert_unit_entities(conn, fq_table("unit_entities"), unit_ids, entity_ids)


async def _provision_two_shards(
    conn: asyncpg.Connection, store: RouteStore
) -> tuple[str, Callable[[str], str], str, Callable[[str], str]]:
    async with conn.transaction():
        route_a = await store.ensure_route(conn, "public", "bank-alpha")
        route_b = await store.ensure_route(conn, "public", "bank-beta")
        await provision_bank_tables(conn, route_a, embedding_dimension=384, vector_extension="pgvector")
        await provision_bank_tables(conn, route_b, embedding_dimension=384, vector_extension="pgvector")

    fq_a = make_table_resolver("public", route_a.table_prefix)
    fq_b = make_table_resolver("public", route_b.table_prefix)

    assert route_a.table_prefix is not None
    assert route_b.table_prefix is not None
    return route_a.table_prefix, fq_a, route_b.table_prefix, fq_b


def test_sharded_sql_adapter_full_isolation(pg_server_url: str) -> None:
    """Exercise writes, entity resolution, links, recall, link expansion, and graph maintenance."""

    async def _run() -> None:
        with _temp_db(pg_server_url) as db_url:
            await _setup_migrated_db(pg_server_url, db_url)
            store = RouteStore(ShardingConfig(mode="all_new"))
            raw_conn = await asyncpg.connect(db_url)
            try:
                _prefix_a, fq_a, _prefix_b, fq_b = await _provision_two_shards(raw_conn, store)
            finally:
                await raw_conn.close()

            backend = PostgreSQLBackend()
            await backend.initialize(db_url, min_size=1, max_size=4)
            try:
                now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
                emb0 = _unit_vec(0)
                emb1 = _unit_vec(0)  # Near-identical for semantic links
                emb_other = _unit_vec(50)

                facts_a = [
                    ProcessedFact(
                        fact_text="Alice joined the orbital propulsion team in Berlin.",
                        fact_type="experience",
                        embedding=pack_embedding(emb0),
                        occurred_start=now - timedelta(hours=2),
                        occurred_end=now - timedelta(hours=2),
                        mentioned_at=now - timedelta(hours=2),
                        context="team history",
                        metadata={"source": "alpha-1"},
                        entities=[EntityRef(name="Alice"), EntityRef(name="Berlin")],
                    ),
                    ProcessedFact(
                        fact_text="Alice launched telemetry verification after orbital assembly.",
                        fact_type="experience",
                        embedding=pack_embedding(emb1),
                        occurred_start=now - timedelta(hours=1),
                        occurred_end=now - timedelta(hours=1),
                        mentioned_at=now - timedelta(hours=1),
                        context="launch log",
                        metadata={"source": "alpha-2"},
                        entities=[EntityRef(name="Alice")],
                        causal_relations=[CausalRelation(relation_type="caused_by", target_fact_index=0)],
                    ),
                ]
                facts_b = [
                    ProcessedFact(
                        fact_text="Bob calibrated telemetry sensors in Munich.",
                        fact_type="experience",
                        embedding=pack_embedding(emb_other),
                        occurred_start=now - timedelta(hours=1),
                        occurred_end=now - timedelta(hours=1),
                        mentioned_at=now - timedelta(hours=1),
                        context="beta log",
                        metadata={"source": "beta-1"},
                        entities=[EntityRef(name="Bob")],
                    ),
                ]

                ops_a = _pg_sharded.ShardedPostgreSQLOps(fq_a)
                ops_b = _pg_sharded.ShardedPostgreSQLOps(fq_b)
                proxy_a = _pg_sharded.ShardedBackendProxy(backend, fq_a)

                def _fq_for_bank(bank_id: str) -> Callable[[str], str]:
                    if bank_id == "bank-alpha":
                        return fq_a
                    if bank_id == "bank-beta":
                        return fq_b
                    raise AssertionError(f"Unexpected bank_id {bank_id}")

                resolver_shared = EntityResolver(backend, fq_table_for_bank=_fq_for_bank)

                stub_memories = _StubMemories()
                with patch("hindsight_api.engine.memories.get_memories", return_value=stub_memories):
                    # --- Multi-bank pending flush + links with plain PostgreSQLOps (backend.ops) ---
                    async with backend.acquire() as conn:
                        async with conn.transaction():
                            res_a = await _pg_sharded.links.resolve_entities_only(
                                resolver_shared,
                                conn,
                                "bank-alpha",
                                ["p0", "p1"],
                                [f.fact_text for f in facts_a],
                                "team history",
                                [f.occurred_start for f in facts_a],
                                [[{"text": e.name} for e in f.entities] for f in facts_a],
                                fq_table=fq_a,
                            )
                            unit_ids_a = await _pg_sharded.writes.insert_facts(
                                conn=conn,
                                ops=ops_a,
                                bank_id="bank-alpha",
                                facts=facts_a,
                            )
                            assert len(unit_ids_a) == 2

                            unit_id_map_a = {"p0": unit_ids_a[0], "p1": unit_ids_a[1]}
                            pairs_a = [
                                (unit_id_map_a[uid], res_a.resolved_entities[flat_idx].entity_id, dt)
                                for flat_idx, (uid, _lidx, dt) in enumerate(res_a.entity_to_unit)
                            ]
                            await resolver_shared.link_units_to_entities_batch(
                                pairs_a, conn=conn, bank_id="bank-alpha", fq_table=fq_a
                            )

                            # Intentionally pass plain backend.ops to prove _pg_sharded/links normalizes it
                            t_links = await _pg_sharded.links.create_temporal_links_batch_per_fact(
                                conn, "bank-alpha", unit_ids_a, ops=backend.ops, fq_table=fq_a
                            )
                            assert t_links >= 1

                            s_links = await _pg_sharded.links.create_semantic_links_batch(
                                conn,
                                "bank-alpha",
                                unit_ids_a,
                                [f.embedding for f in facts_a],
                                threshold=0.5,
                                ops=backend.ops,
                                fq_table=fq_a,
                            )
                            assert s_links >= 1

                            c_links = await _pg_sharded.links.create_causal_links_batch(
                                conn,
                                "bank-alpha",
                                unit_ids_a,
                                [f.causal_relations for f in facts_a],
                                ops=backend.ops,
                                fq_table=fq_a,
                            )
                            assert c_links == 1

                            # Resolve + queue pending stats for bank-beta in the SAME task before flushing
                            res_b = await _pg_sharded.links.resolve_entities_only(
                                resolver_shared,
                                conn,
                                "bank-beta",
                                ["b0"],
                                [facts_b[0].fact_text],
                                "beta log",
                                [facts_b[0].occurred_start],
                                [[{"text": "Bob"}]],
                                fq_table=fq_b,
                            )
                            unit_ids_b = await _pg_sharded.writes.insert_facts(
                                conn=conn,
                                ops=ops_b,
                                bank_id="bank-beta",
                                facts=facts_b,
                            )
                            await resolver_shared.link_units_to_entities_batch(
                                [(unit_ids_b[0], res_b.resolved_entities[0].entity_id, facts_b[0].occurred_start)],
                                conn=conn,
                                bank_id="bank-beta",
                                fq_table=fq_b,
                            )
                            await resolver_shared.flush_pending_stats(conn=conn)

                        # --- Direct shard row counts vs empty shared tables ---
                        assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_a('memory_units')}") == 2
                        assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_b('memory_units')}") == 1
                        assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_a('memory_links')}") >= 3
                        assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_b('memory_links')}") == 0
                        assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_a('entities')}") == 2
                        assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_b('entities')}") == 1
                        assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_a('unit_entities')}") == 3
                        assert await conn.fetchval(f"SELECT COUNT(*) FROM {fq_b('unit_entities')}") == 1
                        alice_mentions = await conn.fetchval(
                            f"SELECT mention_count FROM {fq_a('entities')} WHERE canonical_name = 'Alice'"
                        )
                        bob_mentions = await conn.fetchval(
                            f"SELECT mention_count FROM {fq_b('entities')} WHERE canonical_name = 'Bob'"
                        )
                        # Both shards' pending stats flushed independently without fq_table overwrite.
                        assert alice_mentions == 2
                        assert bob_mentions == 1

                        for shared_table in (
                            "memory_units",
                            "memory_links",
                            "entities",
                            "unit_entities",
                            "entity_cooccurrences",
                        ):
                            shared_cnt = await conn.fetchval(f'SELECT COUNT(*) FROM "public"."{shared_table}"')
                            assert shared_cnt == 0, f"shared public.{shared_table} leaked {shared_cnt} rows"

                        # --- Verify ShardedPostgreSQLOps._index_ddl_locks works cleanly ---
                        async with conn.transaction():
                            await ops_a.create_bank_vector_indexes(
                                conn,
                                fq_a("memory_units"),
                                "bank-alpha",
                                "test_alpha_idx",
                                "USING hnsw (embedding vector_cosine_ops)",
                                {"experience": "exp"},
                            )

                        # --- Verify BM25 selective terms queries the shard table, not public.memory_units ---
                        from hindsight_api.engine.search import bm25_term_selection as _bts

                        observed_bm25_tables: list[str] = []
                        orig_select = _bts.select_selective_bm25_tokens

                        async def _spy_select(c, tokens, *, schema, table, language, max_terms):
                            observed_bm25_tables.append(table)
                            return await orig_select(
                                c, tokens, schema=schema, table=table, language=language, max_terms=max_terms
                            )

                        long_query = " ".join(f"term{i:02d}" for i in range(25)) + " orbital propulsion berlin"
                        with patch.object(_bts, "select_selective_bm25_tokens", side_effect=_spy_select):
                            sem_bm25 = await _pg_sharded.recall.retrieve_semantic_bm25_combined_sql(
                                conn,
                                embedding_to_pgvector(emb0),
                                long_query,
                                "bank-alpha",
                                ["experience"],
                                limit=10,
                                fq_table=fq_a,
                            )
                        assert len(observed_bm25_tables) == 1
                        assert observed_bm25_tables[0] != "memory_units"
                        assert observed_bm25_tables[0].endswith("_memory_units")
                        alpha_sem_ids = {r.id for r in sem_bm25["experience"].semantic}
                        assert set(unit_ids_a).issubset(alpha_sem_ids)
                        assert unit_ids_b[0] not in alpha_sem_ids

                        # --- Seed two observation units referencing unit_ids_a[0] & unit_ids_a[1] (shared Alice) ---
                        obs_emb = embedding_to_pgvector(emb0)
                        obs_other_emb = embedding_to_pgvector(emb_other)
                        obs_id = await conn.fetchval(
                            f"""
                            INSERT INTO {fq_a('memory_units')}
                                (bank_id, text, fact_type, embedding, source_memory_ids)
                            VALUES ($1, $2, 'observation', $3::vector, ARRAY[$4::uuid])
                            RETURNING id::text
                            """,
                            "bank-alpha",
                            "Alice works in orbital propulsion in Berlin.",
                            obs_emb,
                            unit_ids_a[0],
                        )
                        obs_id_2 = await conn.fetchval(
                            f"""
                            INSERT INTO {fq_a('memory_units')}
                                (bank_id, text, fact_type, embedding, source_memory_ids)
                            VALUES ($1, $2, 'observation', $3::vector, ARRAY[$4::uuid])
                            RETURNING id::text
                            """,
                            "bank-alpha",
                            "Alice verified telemetry for orbital launches.",
                            obs_other_emb,
                            unit_ids_a[1],
                        )

                        q_str = embedding_to_pgvector(emb0)
                        temporal = await _pg_sharded.recall.retrieve_temporal_combined_sql(
                            conn,
                            q_str,
                            "bank-alpha",
                            ["experience"],
                            now - timedelta(days=1),
                            now + timedelta(days=1),
                            budget=10,
                            semantic_threshold=0.0,
                            fq_table=fq_a,
                        )
                        assert {r.id for r in temporal["experience"]}.intersection(unit_ids_a)

                    # --- LinkExpansionRetriever for experience + observation via fq_table_for_bank ---
                    retriever = LinkExpansionRetriever(fq_table_for_bank=_fq_for_bank)
                    expanded = await retriever.retrieve(
                        backend,
                        embedding_to_pgvector(emb0),
                        "bank-alpha",
                        "experience",
                        budget=10,
                    )
                    assert {r.id for r in expanded.results}.issubset(set(unit_ids_a))
                    assert len(expanded.results) >= 1

                    expanded_obs = await retriever.retrieve(
                        backend,
                        obs_emb,
                        "bank-alpha",
                        "observation",
                        budget=10,
                    )
                    assert obs_id_2 in {r.id for r in expanded_obs.results}
                    assert obs_id  # referenced cleanly for stale observation delete below

                    # --- Graph inspection + invalidation + restore + causal rematerialize + relink + obs prune ---
                    async with backend.acquire() as conn:
                        async with conn.transaction():
                            g_units = await _pg_sharded.graph.graph_units(
                                conn=conn, fq_table=fq_a, bank_id="bank-alpha", limit=10
                            )
                            assert len(g_units) >= 2
                            g_ent_rows = await _pg_sharded.graph.graph_entity_rows(
                                conn=conn, fq_table=fq_a, bank_id="bank-alpha", unit_ids=unit_ids_a
                            )
                            assert g_ent_rows
                            ent_counts = await _pg_sharded.graph.entity_memory_counts(
                                conn=conn, fq_table=fq_a, bank_id="bank-alpha"
                            )
                            assert ent_counts
                            ent_for_u = await _pg_sharded.graph.entities_for_units(
                                conn=conn, fq_table=fq_a, bank_id="bank-alpha", unit_ids=unit_ids_a
                            )
                            assert ent_for_u
                            stale_deleted = await _pg_sharded.writes.delete_stale_observations(
                                conn=conn,
                                ops=ops_a,
                                fq_table=fq_a,
                                bank_id="bank-alpha",
                                fact_ids=[unit_ids_a[0]],
                            )
                            assert stale_deleted == 1
                            victims_enq = await _pg_sharded.graph.enqueue_relink_victims(
                                conn=conn,
                                fq_table=fq_a,
                                bank_id="bank-alpha",
                                affected_unit_ids=[unit_ids_a[0]],
                                include_affected_units=True,
                            )
                            assert victims_enq >= 1
                            direct_links = await _pg_sharded.graph.graph_direct_links(
                                conn=conn,
                                fq_table=fq_a,
                                bank_id="bank-alpha",
                                unit_ids=unit_ids_a,
                            )
                            assert any(lnk["link_type"] == "caused_by" for lnk in direct_links)

                            # Invalidate unit_ids_a[1] (which owns caused_by -> unit_ids_a[0])
                            ok = await _pg_sharded.writes.invalidate_memory(
                                conn=conn,
                                fq_table=fq_a,
                                bank_id="bank-alpha",
                                unit_id=unit_ids_a[1],
                                reason="superseded in test",
                            )
                            assert ok is True
                            archived = await _pg_sharded.writes.get_archived_memory(
                                conn=conn, fq_table=fq_a, bank_id="bank-alpha", unit_id=unit_ids_a[1]
                            )
                            assert archived is not None

                            restored = await _pg_sharded.writes.restore_memory(
                                conn=conn, fq_table=fq_a, bank_id="bank-alpha", unit_id=unit_ids_a[1]
                            )
                            assert restored is not None
                            await _pg_sharded.writes.set_memory_embedding(
                                conn=conn,
                                fq_table=fq_a,
                                bank_id="bank-alpha",
                                unit_id=unit_ids_a[1],
                                embedding=embedding_to_pgvector(emb1),
                            )

                            # Causal edge is immediately rematerialized into alpha's memory_links
                            remat_causal = await conn.fetchval(
                                f"SELECT COUNT(*) FROM {fq_a('memory_links')} "
                                "WHERE from_unit_id = $1 AND link_type = 'caused_by'",
                                uuid.UUID(unit_ids_a[1]),
                            )
                            assert remat_causal == 1

                    # Commit triggers enqueue_graph_maintenance_at_commit; drain relink_pass!
                    relink_res = await _pg_sharded.graph.relink_pass(
                        backend=proxy_a, fq_table=fq_a, bank_id="bank-alpha", config=None
                    )
                    assert relink_res.queue_exhausted is True
                    assert relink_res.units_processed >= 1
                    assert relink_res.links_added >= 1

                    # --- Edit + Entity prune drain inside shard ---
                    async with backend.acquire() as conn:
                        async with conn.transaction():
                            await _pg_sharded.graph.enqueue_entity_prune_candidates(
                                conn=conn,
                                fq_table=fq_a,
                                bank_id="bank-alpha",
                                affected_unit_ids=[unit_ids_a[0]],
                            )
                            await _pg_sharded.writes.apply_edit(
                                conn=conn,
                                fq_table=fq_a,
                                bank_id="bank-alpha",
                                unit_id=unit_ids_a[0],
                                text="Alice moved to Hamburg orbital division.",
                                context="updated team history",
                                fact_type="experience",
                                occurred_start=now - timedelta(hours=2),
                                occurred_end=now - timedelta(hours=2),
                                event_date=now - timedelta(hours=2),
                                mentioned_at=now - timedelta(hours=2),
                                entity_ids=None,
                            )
                            await _pg_sharded.writes.clear_unit_entities(
                                conn=conn, fq_table=fq_a, bank_id="bank-alpha", unit_id=unit_ids_a[0]
                            )
                            alice_entities = [r for r in res_a.resolved_entities if r.canonical_name == "Alice"][:1]
                            await resolver_shared.reassert_entities_batch(
                                bank_id="bank-alpha",
                                resolved_entities=alice_entities,
                                conn=conn,
                                fq_table=fq_a,
                            )
                            await resolver_shared.link_units_to_entities_batch(
                                [(unit_ids_a[0], alice_entities[0].entity_id, now - timedelta(hours=2))],
                                conn=conn,
                                bank_id="bank-alpha",
                                fq_table=fq_a,
                            )
                            await resolver_shared.flush_pending_stats(conn=conn)

                    prune_res = await _pg_sharded.graph.entity_prune_pass(
                        backend=proxy_a, fq_table=fq_a, bank_id="bank-alpha"
                    )
                    assert prune_res.queue_exhausted is True
                    assert prune_res.orphan_entities_pruned >= 1

                    async with backend.acquire() as conn:
                        for shared_table in (
                            "memory_units",
                            "memory_links",
                            "invalidated_memory_units",
                            "entities",
                            "unit_entities",
                            "entity_cooccurrences",
                        ):
                            shared_cnt = await conn.fetchval(f'SELECT COUNT(*) FROM "public"."{shared_table}"')
                            assert shared_cnt == 0, f"post-relink leak into public.{shared_table}"
                        for queue_table in ("graph_maintenance_queue", "entity_maintenance_queue"):
                            q_cnt = await conn.fetchval(
                                f'SELECT COUNT(*) FROM "public"."{queue_table}" WHERE bank_id = $1',
                                "bank-alpha",
                            )
                            assert q_cnt == 0, f"{queue_table} was not drained for bank-alpha"
            finally:
                await backend.shutdown()

    asyncio.run(_run())
