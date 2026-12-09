"""Real PostgreSQL tests for per-bank DDL provisioning, teardown, and template-diff upgrades."""

from __future__ import annotations

import asyncio
import uuid
from types import SimpleNamespace

import asyncpg
import pytest
from _omh_sharding_conftest import col_names, migrate_core_and_ext, pg_conn, temp_db
from hindsight_api.config import HindsightConfig, clear_config_cache
from hindsight_api.engine.retain.types import embedding_to_pgvector
from hindsight_api.migrations import run_migrations_for_schemas

from pg_bank_sharding.cli import _run_cli_repair_vector_indexes
from pg_bank_sharding.ddl import (
    SHARD_TABLE_ORDER,
    _infer_text_search_extension,
    drop_bank_tables,
    ensure_mental_models_vector_index,
    ensure_shard_text_search_reconciled,
    ensure_shard_vector_index,
    get_column_vector_dimension,
    list_shard_tables_for_prefix,
    provision_bank_tables,
    safe_prefixed_ident,
    shard_tables_and_vector_index_ready,
)
from pg_bank_sharding.manifest import MANIFEST
from pg_bank_sharding.router import ROUTES_TABLE, BankRoute, RouteStore, ShardingConfig, fq_ident
from pg_bank_sharding.upgrade import (
    reconcile_schema_templates_and_shards,
    reconcile_shard_vector_indexes,
    run_migrations_and_sync,
    sync_route_tables_and_revision,
)


async def _async_dim(db_url: str, schema: str, table: str) -> int | None:
    async with pg_conn(db_url) as conn:
        return await get_column_vector_dimension(conn, schema, table)


def test_safe_prefixed_ident_respects_63_byte_limit() -> None:
    normal = safe_prefixed_ident("bank_3f8a9c12", "fk_entity_cooccurrences_entity_id_1_entities")
    assert normal == "bank_3f8a9c12_fk_entity_cooccurrences_entity_id_1_entities"
    assert len(normal.encode("utf-8")) == 58 <= 63
    long_name = "idx_" + ("x" * 70)
    bounded = safe_prefixed_ident("bank_3f8a9c12", long_name)
    assert len(bounded.encode("utf-8")) <= 63 and bounded != safe_prefixed_ident("bank_3f8a9c12", long_name + "_other")


async def test_provision_concurrency_fks_cascade_and_drop(pg_db_url: str) -> None:
    await migrate_core_and_ext(pg_db_url, dim=384, store_owned=True)
    store = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn1, pg_conn(pg_db_url) as conn2:
            route = await store.ensure_route(conn1, "public", "bank_ddl_1")
            assert route.is_sharded and route.table_prefix is not None
            prefix = route.table_prefix

            await conn1.execute(
                "CREATE INDEX IF NOT EXISTS idx_mu_emb_world_legacy ON public.memory_units "
                "USING hnsw (embedding vector_cosine_ops) WHERE bank_id = 'legacy_other' AND fact_type = 'world'"
            )
            await asyncio.gather(
                provision_bank_tables(conn1, route, embedding_dimension=384, vector_extension="pgvector"),
                provision_bank_tables(conn2, route, embedding_dimension=384, vector_extension="pgvector"),
            )

            created_tables = await list_shard_tables_for_prefix(conn1, "public", prefix)
            assert len(created_tables) == 8 and set(created_tables) == {f"{prefix}_{t}" for t in SHARD_TABLE_ORDER}

            assert await conn1.fetchval(
                "SELECT COUNT(*) FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid "
                "JOIN pg_namespace n ON n.oid = t.relnamespace JOIN pg_class rc ON rc.oid = c.confrelid "
                "WHERE n.nspname = 'public' AND t.relname = ANY($1::text[]) AND c.contype = 'f' AND NOT (rc.relname LIKE $2)",
                created_tables,
                f"{prefix}_%",
            ) == 0

            vec_indexes = await conn1.fetch(
                "SELECT ci.relname AS index_name, pg_get_indexdef(ix.indexrelid) AS indexdef "
                "FROM pg_index ix JOIN pg_class t ON t.oid = ix.indrelid "
                "JOIN pg_namespace n ON n.oid = t.relnamespace JOIN pg_class ci ON ci.oid = ix.indexrelid "
                "JOIN pg_am am ON am.oid = ci.relam WHERE n.nspname = 'public' AND t.relname = $1 "
                "AND am.amname IN ('hnsw', 'diskann', 'vchordrq', 'scann', 'ivfflat')",
                f"{prefix}_memory_units",
            )
            assert len(vec_indexes) == 1
            assert "WHERE" not in vec_indexes[0]["indexdef"] and "idx_mu_emb_" not in vec_indexes[0]["index_name"]

            doc_id, bank_id, unit_id, ent_id = "doc_1", "bank_ddl_1", uuid.uuid4(), uuid.uuid4()
            emb = "[" + ",".join(["0.0"] * 384) + "]"
            await conn1.execute(
                f"INSERT INTO {fq_ident('public', f'{prefix}_documents')} (id, bank_id, original_text) VALUES ($1, $2, 'hello world')",
                doc_id, bank_id,
            )
            await conn1.execute(
                f"INSERT INTO {fq_ident('public', f'{prefix}_chunks')} (chunk_id, document_id, bank_id, chunk_index, chunk_text) VALUES ($1, $2, $3, 0, 'hello world')",
                f"{bank_id}_{doc_id}_0", doc_id, bank_id,
            )
            await conn1.execute(
                f"INSERT INTO {fq_ident('public', f'{prefix}_entities')} (id, canonical_name, bank_id) VALUES ($1, 'Alice', $2)",
                ent_id, bank_id,
            )
            await conn1.execute(
                f"INSERT INTO {fq_ident('public', f'{prefix}_memory_units')} (id, bank_id, document_id, text, embedding, event_date, fact_type) "
                "VALUES ($1, $2, $3, 'Alice works here', $4::vector, now(), 'world')",
                unit_id, bank_id, doc_id, emb,
            )
            await conn1.execute(
                f"INSERT INTO {fq_ident('public', f'{prefix}_unit_entities')} (unit_id, entity_id) VALUES ($1, $2)",
                unit_id, ent_id,
            )
            await conn1.execute(
                f"INSERT INTO {fq_ident('public', f'{prefix}_memory_links')} (from_unit_id, to_unit_id, link_type, entity_id, weight, bank_id) VALUES ($1, $1, 'entity', $2, 1.0, $3)",
                unit_id, ent_id, bank_id,
            )

            await conn1.execute(f"DELETE FROM {fq_ident('public', f'{prefix}_documents')} WHERE id = $1 AND bank_id = $2", doc_id, bank_id)
            for child in ("chunks", "memory_units", "unit_entities", "memory_links"):
                assert await conn1.fetchval(f"SELECT COUNT(*) FROM {fq_ident('public', f'{prefix}_{child}')}") == 0

            await drop_bank_tables(conn1, "public", prefix)
            await store.delete_route(conn1, "public", bank_id)
            assert await list_shard_tables_for_prefix(conn1, "public", prefix) == []
    finally:
        store.close()


async def test_non_default_embedding_dimension_and_template_diff_upgrade(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await asyncio.to_thread(
        run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=768, vector_extension="pgvector", store_owned_memories=True
    )
    assert await _async_dim(pg_db_url, "public", "memory_units") == 384

    ctx = SimpleNamespace(_memory_engine=SimpleNamespace(db_url=pg_db_url, embeddings=SimpleNamespace(dimension=768)))
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_DATABASE_URL", pg_db_url)
    await run_migrations_and_sync(ctx, MANIFEST)
    assert await _async_dim(pg_db_url, "public", "memory_units") == 768

    store = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn:
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'mental_models' AND indexname LIKE 'idx_mental_models_embedding_%'"
            ) == 1

            route = await store.ensure_route(conn, "public", "bank_768")
            await provision_bank_tables(conn, route, embedding_dimension=768, vector_extension="pgvector")
            assert await get_column_vector_dimension(conn, "public", f"{route.table_prefix}_memory_units") == 768
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], embedding_dimension=768, vector_extension="pgvector") == 1
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], embedding_dimension=768, vector_extension="pgvector") == 0

            await conn.execute("ALTER TABLE public.documents ADD COLUMN IF NOT EXISTS ext_tag TEXT DEFAULT 'v2'")
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_documents_ext_tag ON public.documents (ext_tag)")
            await conn.execute("UPDATE public.alembic_version SET version_num = 'test_rev_next'")
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], embedding_dimension=768, vector_extension="pgvector") == 1

            shard_doc = f"{route.table_prefix}_documents"
            assert "ext_tag" in await col_names(conn, shard_doc)
            idx_name = safe_prefixed_ident(route.table_prefix, "idx_documents_ext_tag")
            assert await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND tablename = $1 AND indexname = $2)",
                shard_doc, idx_name,
            )

            unprovisioned = await store.ensure_route(conn, "public", "unprovisioned_bank")
            assert await sync_route_tables_and_revision(conn, unprovisioned, "test_rev_next", concurrently=True) is False
            assert await conn.fetchval(
                f"SELECT synced_core_revision FROM {ROUTES_TABLE} WHERE tenant_schema = 'public' AND bank_id = 'unprovisioned_bank'"
            ) is None

            quoted_idx = fq_ident("public", idx_name).split(".", 1)[1]
            await conn.execute(f'DROP INDEX IF EXISTS "public".{quoted_idx}')
            await conn.execute(f'CREATE INDEX {quoted_idx} ON "public"."{shard_doc}" (ext_tag)')
            await conn.execute(
                "UPDATE pg_index SET indisvalid = false WHERE indexrelid = "
                "(SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname = $1)",
                idx_name,
            )
            await conn.execute("UPDATE public.alembic_version SET version_num = 'test_rev_rebuild'")
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], embedding_dimension=768, vector_extension="pgvector") == 1
            assert await conn.fetchval(
                "SELECT ix.indisvalid FROM pg_index ix JOIN pg_class c ON c.oid = ix.indexrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname = $1",
                idx_name,
            ) is True

            await conn.execute("DROP INDEX IF EXISTS public.idx_mental_models_embedding_hnsw")
            await conn.execute("CREATE INDEX idx_custom_mm_vec ON public.mental_models USING hnsw (embedding vector_cosine_ops)")
            await ensure_mental_models_vector_index(conn, "public", vector_extension="pgvector", concurrently=True)
            assert await conn.fetchval(
                "SELECT COUNT(*) FROM pg_index ix JOIN pg_class t ON t.oid = ix.indrelid "
                "JOIN pg_namespace n ON n.oid = t.relnamespace JOIN pg_class ci ON ci.oid = ix.indexrelid "
                "JOIN pg_am am ON am.oid = ci.relam WHERE n.nspname = 'public' AND t.relname = 'mental_models' AND am.amname = 'hnsw'"
            ) == 1
    finally:
        store.close()


async def test_run_migrations_and_sync_with_separate_routing_db_and_tenant_ext(
    pg_server_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    with temp_db(pg_server_url, "omh_core") as core_db_url, temp_db(pg_server_url, "omh_route") as route_db_url:
        await asyncio.to_thread(
            run_migrations_for_schemas, core_db_url, ["tenant_mt"], embedding_dimension=768, vector_extension="pgvector", store_owned_memories=True
        )

        async def _list_tenants():
            return [SimpleNamespace(schema="tenant_mt")]

        ctx = SimpleNamespace(
            _memory_engine=SimpleNamespace(
                db_url=core_db_url, embeddings=SimpleNamespace(dimension=768), tenant_extension=SimpleNamespace(list_tenants=_list_tenants)
            )
        )
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_DATABASE_URL", route_db_url)
        await run_migrations_and_sync(ctx, MANIFEST)

        assert await _async_dim(core_db_url, "tenant_mt", "memory_units") == 768
        async with pg_conn(route_db_url) as route_conn:
            assert await route_conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = '_omh_pg_bank_sharding' AND table_name = 'bank_storage_routes')"
            )


async def test_provision_drops_reembed_artifacts_and_reconcile_restores_shared_vector_index(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await migrate_core_and_ext(pg_db_url, dim=384)
    async with pg_conn(pg_db_url) as conn:
        await conn.execute('ALTER TABLE "public"."memory_units" ADD COLUMN IF NOT EXISTS embedding_next vector(768)')
        await conn.execute(
            'CREATE INDEX IF NOT EXISTS "idx_memory_units_embedding_next" ON "public"."memory_units" USING hnsw (embedding_next vector_cosine_ops)'
        )
        await conn.execute('CREATE INDEX IF NOT EXISTS "hindsight_reembed_todo_test" ON "public"."memory_units" (id)')

        reembed_route = BankRoute("public", "reembed-test-bank", "sharded", "bank_reembed1")
        await provision_bank_tables(conn, reembed_route, embedding_dimension=384)
        assert "embedding_next" not in await col_names(conn, "bank_reembed1_memory_units")

        shard_idxs = await conn.fetch(
            "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'bank_reembed1_memory_units'"
        )
        assert not any("hindsight_reembed_todo_" in r["indexname"] or "embedding_next" in r["indexdef"] for r in shard_idxs)

        await conn.execute('ALTER TABLE "public"."bank_reembed1_memory_units" ADD COLUMN embedding_next vector(768)')
        await provision_bank_tables(conn, reembed_route, embedding_dimension=384)
        assert "embedding_next" in await col_names(conn, "bank_reembed1_memory_units")
        await conn.execute('ALTER TABLE "public"."bank_reembed1_memory_units" DROP COLUMN embedding_next')

        populated_router = RouteStore(ShardingConfig(mode="all_new"))
        try:
            pop_route = await populated_router.ensure_route(conn, "public", "populated-384-bank")
            empty_route = await populated_router.ensure_route(conn, "public", "empty-384-bank")
        finally:
            populated_router.close()
        await provision_bank_tables(conn, pop_route, embedding_dimension=384)
        await provision_bank_tables(conn, empty_route, embedding_dimension=384)
        await conn.execute(
            f'INSERT INTO "public"."{pop_route.table_prefix}_memory_units" (id, bank_id, text, fact_type, embedding) '
            "VALUES ($1, 'populated-384-bank', 'kept row', 'world', $2)",
            uuid.uuid4(), embedding_to_pgvector([0.01] * 384),
        )

        await reconcile_schema_templates_and_shards(conn, schemas=["public"], embedding_dimension=384)
        assert "embedding_next" not in await col_names(conn, f"{empty_route.table_prefix}_memory_units")

        await conn.execute('DROP INDEX IF EXISTS "public"."idx_memory_units_embedding_next"')
        await conn.execute('DROP INDEX IF EXISTS "public"."hindsight_reembed_todo_test"')
        await conn.execute('ALTER TABLE "public"."memory_units" DROP COLUMN IF EXISTS embedding_next')
        await conn.execute('INSERT INTO "public"."banks" (bank_id) VALUES ($1) ON CONFLICT DO NOTHING', "shared-eager-bank")
        shared_router = RouteStore(ShardingConfig(mode="none"))
        try:
            await shared_router.ensure_route(conn, "public", "shared-eager-bank")
        finally:
            shared_router.close()

        await reconcile_schema_templates_and_shards(conn, schemas=["public"], embedding_dimension=768)
        assert await get_column_vector_dimension(conn, "public", "memory_units") == 768
        assert await get_column_vector_dimension(conn, "public", f"{pop_route.table_prefix}_memory_units") == 384
        assert await get_column_vector_dimension(conn, "public", f"{empty_route.table_prefix}_memory_units") == 768
        assert await conn.fetchval(
            "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'memory_units' AND indexdef LIKE '%(embedding%'"
        ) >= 1

        empty_vec_idxs = await conn.fetch(
            "SELECT indexname FROM pg_indexes WHERE schemaname = 'public' AND tablename = $1 AND indexdef LIKE '%(embedding%'",
            f"{empty_route.table_prefix}_memory_units",
        )
        for idx in empty_vec_idxs:
            await conn.execute(f'DROP INDEX IF EXISTS "public"."{idx["indexname"]}"')

        async def _fake_scann(*_a, **_kw) -> str:
            return "scann"

        monkeypatch.setattr("pg_bank_sharding.ddl.detect_vector_extension_async", _fake_scann)
        assert await shard_tables_and_vector_index_ready(conn, "public", empty_route.table_prefix, expected_dimension=768) is True

        monkeypatch.undo()
        await conn.execute(
            f'ALTER TABLE "public"."{empty_route.table_prefix}_memory_units" ADD COLUMN IF NOT EXISTS embedding_next vector(768)'
        )
        await conn.execute(
            "CREATE OR REPLACE FUNCTION public._test_noop_reembed_trig() RETURNS trigger AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql"
        )
        await conn.execute(
            f'CREATE TRIGGER hindsight_reembed BEFORE INSERT OR UPDATE ON "public"."{empty_route.table_prefix}_memory_units" '
            "FOR EACH ROW EXECUTE FUNCTION public._test_noop_reembed_trig()"
        )
        assert await shard_tables_and_vector_index_ready(conn, "public", empty_route.table_prefix, expected_dimension=768) is True
        await provision_bank_tables(conn, empty_route, embedding_dimension=768)
        assert await conn.fetchval(
            "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename = $1 AND indexdef LIKE '%(embedding%'",
            f"{empty_route.table_prefix}_memory_units",
        ) == 0


async def test_shard_text_search_extension_reconcile_parity(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for col, am, is_pg_search, expected in (
        ("tsvector", "gin", False, "native"),
        ("bm25vector", "bm25", False, "vchord"),
        ("text", "pgroonga", False, "pgroonga"),
        ("text", "bm25", False, "pg_textsearch"),
        ("text", "bm25", True, "pg_search"),
    ):
        assert _infer_text_search_extension(col, am, is_pg_search=is_pg_search) == expected

    await migrate_core_and_ext(pg_db_url, dim=384)
    store = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn:
            empty_route = await store.ensure_route(conn, "public", "fts-empty-bank")
            pop_route = await store.ensure_route(conn, "public", "fts-pop-bank")
            assert empty_route.table_prefix and pop_route.table_prefix
            await provision_bank_tables(conn, empty_route, embedding_dimension=384)
            await provision_bank_tables(conn, pop_route, embedding_dimension=384)
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"]) == 2
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"]) == 0

            empty_idx = safe_prefixed_ident(empty_route.table_prefix, "idx_memory_units_text_search")
            await conn.execute(f'DROP INDEX IF EXISTS "public"."{empty_idx}"')
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], text_search_extension="native") == 1
            assert await conn.fetchval(
                "SELECT am.amname FROM pg_index ix JOIN pg_class t ON t.oid = ix.indrelid "
                "JOIN pg_namespace n ON n.oid = t.relnamespace JOIN pg_class ci ON ci.oid = ix.indexrelid "
                "JOIN pg_am am ON am.oid = ci.relam WHERE n.nspname = 'public' AND t.relname = $1 AND ci.relname = $2 AND ix.indisvalid",
                f"{empty_route.table_prefix}_memory_units", empty_idx,
            ) == "gin"

            created_cmds: list[str] = []

            async def _fake_create_idx(c, schema, shard_mu, idx_name, ext, tokenizer, *, concurrently):
                created_cmds.append(f"{shard_mu}:{ext}:{tokenizer or ''}:{concurrently}")
                ddl = "USING gin(search_vector)" if ext == "native" else "(id)"
                await c.execute(f'CREATE INDEX IF NOT EXISTS "{idx_name}" ON "{schema}"."{shard_mu}" {ddl}')

            monkeypatch.setattr("pg_bank_sharding.ddl._create_shard_text_search_index", _fake_create_idx)
            assert await ensure_shard_text_search_reconciled(
                conn, "public", empty_route.table_prefix, bank_id="fts-empty-bank",
                text_search_extension="pg_search", pg_search_tokenizer="unicode_words", concurrently=True,
            ) is True
            assert created_cmds[-1] == f"{empty_route.table_prefix}_memory_units:pg_search:unicode_words:True"
            udt_sql = "SELECT udt_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'search_vector'"
            assert await conn.fetchval(udt_sql, f"{empty_route.table_prefix}_memory_units") == "text"

            assert await ensure_shard_text_search_reconciled(
                conn, "public", empty_route.table_prefix, bank_id="fts-empty-bank", text_search_extension="native", concurrently=True
            ) is True
            assert await conn.fetchval(udt_sql, f"{empty_route.table_prefix}_memory_units") == "tsvector"
            monkeypatch.undo()

            await conn.execute(
                f'INSERT INTO "public"."{pop_route.table_prefix}_memory_units" (id, bank_id, text, fact_type) '
                "VALUES ($1, 'fts-pop-bank', 'important memory', 'world')",
                uuid.uuid4(),
            )
            sibling_empty = await store.ensure_route(conn, "public", "fts-a-empty-sibling")
            assert sibling_empty.table_prefix is not None
            await provision_bank_tables(conn, sibling_empty, embedding_dimension=384)
            for bad_ext in ("pg_search", "vchord"):
                with pytest.raises(RuntimeError, match=f"Cannot change text search extension from native to {bad_ext}"):
                    await reconcile_schema_templates_and_shards(conn, schemas=["public"], text_search_extension=bad_ext)
                for r in (sibling_empty, empty_route):
                    assert await conn.fetchval(udt_sql, f"{r.table_prefix}_memory_units") == "tsvector"

            class _PgTextSearchConn:
                def __init__(self, inner: asyncpg.Connection) -> None:
                    self._inner = inner

                async def fetchval(self, query: str, *args, **kwargs):
                    return "text" if "a.attname = 'search_vector'" in query else await self._inner.fetchval(query, *args, **kwargs)

                async def fetchrow(self, query: str, *args, **kwargs):
                    if "pg_get_indexdef(ix.indexrelid)" in query:
                        return {"amname": "bm25", "indisvalid": True, "indexdef": f"CREATE INDEX idx ON public.{pop_route.table_prefix}_memory_units USING bm25 (text)"}
                    return await self._inner.fetchrow(query, *args, **kwargs)

                def __getattr__(self, name: str):
                    return getattr(self._inner, name)

            with pytest.raises(RuntimeError, match="from pg_textsearch to pg_search"):
                await ensure_shard_text_search_reconciled(
                    _PgTextSearchConn(conn), "public", pop_route.table_prefix, bank_id="fts-pop-bank", text_search_extension="pg_search"  # type: ignore[arg-type]
                )
    finally:
        store.close()


async def test_scann_deferred_index_stays_off_write_path_and_reconciles_concurrently(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    await migrate_core_and_ext(pg_db_url, dim=384)
    store = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn:
            route = await store.ensure_route(conn, "public", "scann-bank-1")
            route2 = await store.ensure_route(conn, "public", "scann-bank-2")
            assert route.table_prefix and route2.table_prefix

            async def _fake_detect(*_a, **_kw) -> str:
                return "scann"

            for mod in ("pg_bank_sharding.ddl", "pg_bank_sharding.upgrade"):
                monkeypatch.setattr(f"{mod}.detect_vector_extension_async", _fake_detect)
                monkeypatch.setattr(f"{mod}.minimum_rows_for_index", lambda _ext: 2)
            monkeypatch.setattr("pg_bank_sharding.ddl.should_defer_index_creation", lambda _ext, n: n < 2)
            monkeypatch.setattr("pg_bank_sharding.ddl.index_using_clause", lambda _ext: "USING hnsw (embedding vector_cosine_ops)")
            monkeypatch.setattr("pg_bank_sharding.ddl.index_type_keyword", lambda _ext: "scann")

            await provision_bank_tables(conn, route, embedding_dimension=384, vector_extension="scann")
            await provision_bank_tables(conn, route2, embedding_dimension=384, vector_extension="scann")
            assert await ensure_shard_vector_index(conn, "public", route.table_prefix, vector_extension="scann") is False
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], vector_extension="scann") == 2
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], vector_extension="scann") == 0

            for i in range(2):
                await conn.execute(
                    f'INSERT INTO "public"."{route.table_prefix}_memory_units" (id, bank_id, text, fact_type, embedding) VALUES ($1, \'scann-bank-1\', $2, \'world\', $3)',
                    uuid.uuid4(), f"row {i}", embedding_to_pgvector([0.05] * 384),
                )

            assert await shard_tables_and_vector_index_ready(conn, "public", route.table_prefix, expected_dimension=384) is True
            executed_sql: list[str] = []

            class _SpyConn:
                def __init__(self, inner: asyncpg.Connection) -> None:
                    self._inner = inner

                async def execute(self, query: str, *args, **kwargs):
                    executed_sql.append(query)
                    return await self._inner.execute(query, *args, **kwargs)

                def __getattr__(self, name: str):
                    return getattr(self._inner, name)

            reconciled = await reconcile_schema_templates_and_shards(
                _SpyConn(conn), route_conn=conn, schemas=["public"], vector_extension="scann"  # type: ignore[arg-type]
            )
            assert reconciled == 1 and any("CREATE INDEX CONCURRENTLY" in q for q in executed_sql)

            for i in range(2):
                await conn.execute(
                    f'INSERT INTO "public"."{route2.table_prefix}_memory_units" (id, bank_id, text, fact_type, embedding) VALUES ($1, \'scann-bank-2\', $2, \'world\', $3)',
                    uuid.uuid4(), f"row2 {i}", embedding_to_pgvector([0.07] * 384),
                )
            monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
            clear_config_cache()
            assert await _run_cli_repair_vector_indexes(HindsightConfig.from_env(), schema="public") == 1
            assert await reconcile_shard_vector_indexes(conn, schemas=["public"], vector_extension="scann") == 0
    finally:
        clear_config_cache()
        store.close()
