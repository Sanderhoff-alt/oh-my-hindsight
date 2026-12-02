"""Real PostgreSQL tests for per-bank DDL provisioning, teardown, and template-diff upgrades."""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import Iterator

import asyncpg
import pytest
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_ext_composite.migrations import run_extension_migrations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from pg_bank_sharding.ddl import (
    SHARD_TABLE_ORDER,
    drop_bank_tables,
    ensure_mental_models_vector_index,
    get_column_vector_dimension,
    list_shard_tables_for_prefix,
    provision_bank_tables,
    safe_prefixed_ident,
)
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import ROUTES_TABLE, RouteStore, ShardingConfig, fq_ident
from pg_bank_sharding.upgrade import (
    reconcile_schema_templates_and_shards,
    run_migrations_and_sync,
    sync_route_tables_and_revision,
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

    pg0 = EmbeddedPostgres(name=f"omh-sharding-ddl-test-{os.getpid()}")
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
    db_name = f"omh_sharding_ddl_{uuid.uuid4().hex[:12]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


def test_safe_prefixed_ident_respects_63_byte_limit() -> None:
    normal = safe_prefixed_ident("bank_3f8a9c12", "fk_entity_cooccurrences_entity_id_1_entities")
    assert normal == "bank_3f8a9c12_fk_entity_cooccurrences_entity_id_1_entities"
    assert len(normal.encode("utf-8")) == 58 <= 63

    long_name = "idx_" + ("x" * 70)
    bounded = safe_prefixed_ident("bank_3f8a9c12", long_name)
    assert len(bounded.encode("utf-8")) <= 63
    assert bounded != safe_prefixed_ident("bank_3f8a9c12", long_name + "_other")


async def test_provision_concurrency_fks_cascade_and_drop(pg_db_url: str) -> None:
    # Run real Hindsight core migrations (default 384-dim with store_owned=True, as Phase 1 does)
    await asyncio.to_thread(
        run_migrations_for_schemas,
        pg_db_url,
        ["public"],
        embedding_dimension=384,
        vector_extension="pgvector",
        store_owned_memories=True,
    )
    await run_extension_migrations(
        MANIFEST.id,
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=MANIFEST.migration_schema,
        database_url=pg_db_url,
    )

    store = RouteStore(ShardingConfig(mode="all_new"))
    conn1 = await asyncpg.connect(pg_db_url)
    conn2 = await asyncpg.connect(pg_db_url)
    try:
        route = await store.ensure_route(conn1, "public", "bank_ddl_1")
        assert route.is_sharded and route.table_prefix is not None
        prefix = route.table_prefix

        # Add a per-bank partial vector index on shared memory_units to ensure cloning skips it
        await conn1.execute(
            "CREATE INDEX IF NOT EXISTS idx_mu_emb_world_legacy "
            "ON public.memory_units USING hnsw (embedding vector_cosine_ops) "
            "WHERE bank_id = 'legacy_other' AND fact_type = 'world'"
        )

        # Concurrent provisioning on two connections must serialize cleanly via advisory lock
        await asyncio.gather(
            provision_bank_tables(conn1, route, embedding_dimension=384, vector_extension="pgvector"),
            provision_bank_tables(conn2, route, embedding_dimension=384, vector_extension="pgvector"),
        )

        created_tables = await list_shard_tables_for_prefix(conn1, "public", prefix)
        assert len(created_tables) == 8
        assert set(created_tables) == {f"{prefix}_{t}" for t in SHARD_TABLE_ORDER}

        # Must have zero FK pointing to core banks (or any core table)
        core_fk_count = await conn1.fetchval(
            """
            SELECT COUNT(*)
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN pg_class rc ON rc.oid = c.confrelid
            WHERE n.nspname = 'public'
              AND t.relname = ANY($1::text[])
              AND c.contype = 'f'
              AND NOT (rc.relname LIKE $2)
            """,
            created_tables,
            f"{prefix}_%",
        )
        assert core_fk_count == 0

        # Must have a single full-table vector index on <prefix>_memory_units, and zero idx_mu_emb_* clones
        vec_indexes = await conn1.fetch(
            """
            SELECT ci.relname AS index_name, pg_get_indexdef(ix.indexrelid) AS indexdef
            FROM pg_index ix
            JOIN pg_class t ON t.oid = ix.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN pg_class ci ON ci.oid = ix.indexrelid
            JOIN pg_am am ON am.oid = ci.relam
            WHERE n.nspname = 'public'
              AND t.relname = $1
              AND am.amname IN ('hnsw', 'diskann', 'vchordrq', 'scann', 'ivfflat')
            """,
            f"{prefix}_memory_units",
        )
        assert len(vec_indexes) == 1
        assert "WHERE" not in vec_indexes[0]["indexdef"]
        assert "idx_mu_emb_" not in vec_indexes[0]["index_name"]

        # Intra-group ON DELETE CASCADE works end-to-end (documents -> chunks & memory_units -> unit_entities & links)
        doc_id = "doc_1"
        bank_id = "bank_ddl_1"
        unit_id = uuid.uuid4()
        ent_id = uuid.uuid4()
        chunk_id = f"{bank_id}_{doc_id}_0"
        emb = "[" + ",".join(["0.0"] * 384) + "]"

        await conn1.execute(
            f"INSERT INTO {fq_ident('public', f'{prefix}_documents')} (id, bank_id, original_text) "
            "VALUES ($1, $2, 'hello world')",
            doc_id,
            bank_id,
        )
        await conn1.execute(
            f"INSERT INTO {fq_ident('public', f'{prefix}_chunks')} "
            "(chunk_id, document_id, bank_id, chunk_index, chunk_text) "
            "VALUES ($1, $2, $3, 0, 'hello world')",
            chunk_id,
            doc_id,
            bank_id,
        )
        await conn1.execute(
            f"INSERT INTO {fq_ident('public', f'{prefix}_entities')} (id, canonical_name, bank_id) "
            "VALUES ($1, 'Alice', $2)",
            ent_id,
            bank_id,
        )
        await conn1.execute(
            f"INSERT INTO {fq_ident('public', f'{prefix}_memory_units')} "
            "(id, bank_id, document_id, text, embedding, event_date, fact_type) "
            "VALUES ($1, $2, $3, 'Alice works here', $4::vector, now(), 'world')",
            unit_id,
            bank_id,
            doc_id,
            emb,
        )
        await conn1.execute(
            f"INSERT INTO {fq_ident('public', f'{prefix}_unit_entities')} (unit_id, entity_id) VALUES ($1, $2)",
            unit_id,
            ent_id,
        )
        await conn1.execute(
            f"INSERT INTO {fq_ident('public', f'{prefix}_memory_links')} "
            "(from_unit_id, to_unit_id, link_type, entity_id, weight, bank_id) "
            "VALUES ($1, $1, 'entity', $2, 1.0, $3)",
            unit_id,
            ent_id,
            bank_id,
        )

        # Deleting the document cascades chunks, memory_units, unit_entities, memory_links
        await conn1.execute(
            f"DELETE FROM {fq_ident('public', f'{prefix}_documents')} WHERE id = $1 AND bank_id = $2",
            doc_id,
            bank_id,
        )
        assert await conn1.fetchval(f"SELECT COUNT(*) FROM {fq_ident('public', f'{prefix}_chunks')}") == 0
        assert await conn1.fetchval(f"SELECT COUNT(*) FROM {fq_ident('public', f'{prefix}_memory_units')}") == 0
        assert await conn1.fetchval(f"SELECT COUNT(*) FROM {fq_ident('public', f'{prefix}_unit_entities')}") == 0
        assert await conn1.fetchval(f"SELECT COUNT(*) FROM {fq_ident('public', f'{prefix}_memory_links')}") == 0

        # Teardown removes all 8 shard tables cleanly
        await drop_bank_tables(conn1, "public", prefix)
        await store.delete_route(conn1, "public", bank_id)
        assert await list_shard_tables_for_prefix(conn1, "public", prefix) == []
    finally:
        store.close()
        await conn1.close()
        await conn2.close()


async def test_non_default_embedding_dimension_and_template_diff_upgrade(
    pg_db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Core ran with default 384 and store_owned=True (upstream skipped memory_units resize and dropped mental_models idx)
    await asyncio.to_thread(
        run_migrations_for_schemas,
        pg_db_url,
        ["public"],
        embedding_dimension=768,
        vector_extension="pgvector",
        store_owned_memories=True,
    )
    assert await _async_dim(pg_db_url, "public", "memory_units") == 384

    class _FakeEmbeddings:
        dimension = 768

    class _FakeEngine:
        db_url = pg_db_url
        embeddings = _FakeEmbeddings()

    class _FakeContext:
        _memory_engine = _FakeEngine()

    monkeypatch.setenv("EXT_PG_BANK_SHARDING_DATABASE_URL", pg_db_url)
    await run_migrations_and_sync(_FakeContext(), MANIFEST)

    # Empty core memory_units template is now aligned to 768 and mental_models has its vector index
    assert await _async_dim(pg_db_url, "public", "memory_units") == 768

    store = RouteStore(ShardingConfig(mode="all_new"))
    conn = await asyncpg.connect(pg_db_url)
    try:
        mm_idx = await conn.fetchval(
            "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'mental_models' "
            "AND indexname LIKE 'idx_mental_models_embedding_%'"
        )
        assert mm_idx == 1

        route = await store.ensure_route(conn, "public", "bank_768")
        await provision_bank_tables(conn, route, embedding_dimension=768, vector_extension="pgvector")
        assert await get_column_vector_dimension(conn, "public", f"{route.table_prefix}_memory_units") == 768

        # First reconcile sets synced_core_revision on the sharded route
        synced_first = await reconcile_schema_templates_and_shards(
            conn,
            schemas=["public"],
            embedding_dimension=768,
            vector_extension="pgvector",
        )
        assert synced_first == 1

        # Second reconcile with unchanged core alembic revision short-circuits to 0
        synced_second = await reconcile_schema_templates_and_shards(
            conn,
            schemas=["public"],
            embedding_dimension=768,
            vector_extension="pgvector",
        )
        assert synced_second == 0

        # Alter core template documents (add column + index) and bump core alembic_version -> sync propagates!
        await conn.execute("ALTER TABLE public.documents ADD COLUMN IF NOT EXISTS ext_tag TEXT DEFAULT 'v2'")
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_documents_ext_tag ON public.documents (ext_tag)")
        await conn.execute("UPDATE public.alembic_version SET version_num = 'test_rev_next'")

        synced_third = await reconcile_schema_templates_and_shards(
            conn,
            schemas=["public"],
            embedding_dimension=768,
            vector_extension="pgvector",
        )
        assert synced_third == 1

        shard_doc = f"{route.table_prefix}_documents"
        col_exists = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            "WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'ext_tag')",
            shard_doc,
        )
        assert col_exists is True

        idx_name = safe_prefixed_ident(route.table_prefix, "idx_documents_ext_tag")
        idx_exists = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND tablename = $1 AND indexname = $2)",
            shard_doc,
            idx_name,
        )
        assert idx_exists is True

        # Route committed before tables exist must safely skip sync without crashing or stamping revision
        unprovisioned = await store.ensure_route(conn, "public", "unprovisioned_bank")
        assert (
            await sync_route_tables_and_revision(
                conn, unprovisioned, "test_rev_next", concurrently=True
            )
            is False
        )
        stamped = await conn.fetchval(
            f"SELECT synced_core_revision FROM {ROUTES_TABLE} "
            "WHERE tenant_schema = 'public' AND bank_id = 'unprovisioned_bank'"
        )
        assert stamped is None

        # Invalid secondary index left behind by an interrupted CONCURRENTLY build is dropped and rebuilt
        await conn.execute(f'DROP INDEX IF EXISTS "public".{fq_ident("public", idx_name).split(".", 1)[1]}')
        await conn.execute(
            f'CREATE INDEX {fq_ident("public", idx_name).split(".", 1)[1]} ON "public"."{shard_doc}" (ext_tag)'
        )
        await conn.execute(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = "
            "(SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            " WHERE n.nspname = 'public' AND c.relname = $1)",
            idx_name,
        )
        await conn.execute("UPDATE public.alembic_version SET version_num = 'test_rev_rebuild'")
        assert (
            await reconcile_schema_templates_and_shards(
                conn, schemas=["public"], embedding_dimension=768, vector_extension="pgvector"
            )
            == 1
        )
        rebuilt_valid = await conn.fetchval(
            "SELECT ix.indisvalid FROM pg_index ix JOIN pg_class c ON c.oid = ix.indexrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname = $1",
            idx_name,
        )
        assert rebuilt_valid is True

        # ensure_mental_models_vector_index must NOT create duplicate index if a vector index exists under another name
        await conn.execute("DROP INDEX IF EXISTS public.idx_mental_models_embedding_hnsw")
        await conn.execute(
            "CREATE INDEX idx_custom_mm_vec ON public.mental_models USING hnsw (embedding vector_cosine_ops)"
        )
        await ensure_mental_models_vector_index(conn, "public", vector_extension="pgvector", concurrently=True)
        mm_vec_count = await conn.fetchval(
            "SELECT COUNT(*) FROM pg_index ix JOIN pg_class t ON t.oid = ix.indrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace JOIN pg_class ci ON ci.oid = ix.indexrelid "
            "JOIN pg_am am ON am.oid = ci.relam "
            "WHERE n.nspname = 'public' AND t.relname = 'mental_models' AND am.amname = 'hnsw'"
        )
        assert mm_vec_count == 1
    finally:
        store.close()
        await conn.close()


async def test_run_migrations_and_sync_with_separate_routing_db_and_tenant_ext(
    pg_server_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    core_db_name = f"omh_core_{uuid.uuid4().hex[:10]}"
    route_db_name = f"omh_route_{uuid.uuid4().hex[:10]}"
    core_db_url = _create_temp_database(pg_server_url, core_db_name)
    route_db_url = _create_temp_database(pg_server_url, route_db_name)
    try:
        await asyncio.to_thread(
            run_migrations_for_schemas,
            core_db_url,
            ["tenant_mt"],
            embedding_dimension=768,
            vector_extension="pgvector",
            store_owned_memories=True,
        )

        class _TenantObj:
            def __init__(self, schema: str) -> None:
                self.schema = schema

        class _FakeTenantExt:
            async def list_tenants(self) -> list[_TenantObj]:
                return [_TenantObj("tenant_mt")]

        class _FakeEmbeddings:
            dimension = 768

        class _FakeEngine:
            db_url = core_db_url
            embeddings = _FakeEmbeddings()
            tenant_extension = _FakeTenantExt()

        class _FakeContext:
            _memory_engine = _FakeEngine()

        monkeypatch.setenv("EXT_PG_BANK_SHARDING_DATABASE_URL", route_db_url)
        await run_migrations_and_sync(_FakeContext(), MANIFEST)

        # Route table lives in route_db_url while core tenant_mt.memory_units lives & resizes in core_db_url
        assert await _async_dim(core_db_url, "tenant_mt", "memory_units") == 768
        route_conn = await asyncpg.connect(route_db_url)
        try:
            routes_exists = await route_conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = '_omh_pg_bank_sharding' AND table_name = 'bank_storage_routes')"
            )
            assert routes_exists is True
        finally:
            await route_conn.close()
    finally:
        _drop_temp_database(pg_server_url, route_db_name)
        _drop_temp_database(pg_server_url, core_db_name)


async def _async_dim(db_url: str, schema: str, table: str) -> int | None:
    conn = await asyncpg.connect(db_url)
    try:
        return await get_column_vector_dimension(conn, schema, table)
    finally:
        await conn.close()


def test_provision_drops_reembed_artifacts_and_reconcile_restores_shared_vector_index(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mid-reembed shards drop embedding_next/todo indexes; empty template resize restores shared indexes."""
    from pg_bank_sharding.router import BankRoute

    async def _run() -> None:
        await asyncio.to_thread(run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384)
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            database_url=pg_db_url,
        )

        conn = await asyncpg.connect(pg_db_url)
        try:
            # 1. Simulate active core reembed artifacts on public.memory_units before shard creation
            await conn.execute('ALTER TABLE "public"."memory_units" ADD COLUMN IF NOT EXISTS embedding_next vector(768)')
            await conn.execute(
                'CREATE INDEX IF NOT EXISTS "idx_memory_units_embedding_next" '
                'ON "public"."memory_units" USING hnsw (embedding_next vector_cosine_ops)'
            )
            await conn.execute(
                'CREATE INDEX IF NOT EXISTS "hindsight_reembed_todo_test" '
                'ON "public"."memory_units" (id)'
            )

            await provision_bank_tables(
                conn,
                BankRoute("public", "reembed-test-bank", "sharded", "bank_reembed1"),
                embedding_dimension=384,
            )

            shard_cols = await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'bank_reembed1_memory_units'
                """
            )
            assert "embedding_next" not in {r["column_name"] for r in shard_cols}

            shard_idxs = await conn.fetch(
                """
                SELECT indexname, indexdef FROM pg_indexes
                WHERE schemaname = 'public' AND tablename = 'bank_reembed1_memory_units'
                """
            )
            assert not any("hindsight_reembed_todo_" in r["indexname"] for r in shard_idxs)
            assert not any("embedding_next" in r["indexdef"] for r in shard_idxs)

            # Re-running provision_bank_tables on an ALREADY existing shard must preserve active shard reembed column
            await conn.execute('ALTER TABLE "public"."bank_reembed1_memory_units" ADD COLUMN embedding_next vector(768)')
            await provision_bank_tables(
                conn,
                BankRoute("public", "reembed-test-bank", "sharded", "bank_reembed1"),
                embedding_dimension=384,
            )
            preserved_cols = await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'bank_reembed1_memory_units'
                """
            )
            assert "embedding_next" in {r["column_name"] for r in preserved_cols}
            await conn.execute('ALTER TABLE "public"."bank_reembed1_memory_units" DROP COLUMN embedding_next')

            # Template column sync must skip template's transient embedding_next, AND populated shard resize mismatch must not abort other shards
            populated_router = RouteStore(ShardingConfig(mode="all_new"))
            try:
                pop_route = await populated_router.ensure_route(conn, "public", "populated-384-bank")
                empty_route = await populated_router.ensure_route(conn, "public", "empty-384-bank")
            finally:
                populated_router.close()
            await provision_bank_tables(conn, pop_route, embedding_dimension=384)
            await provision_bank_tables(conn, empty_route, embedding_dimension=384)
            from hindsight_api.engine.retain.types import embedding_to_pgvector

            await conn.execute(
                f'INSERT INTO "public"."{pop_route.table_prefix}_memory_units" (id, bank_id, text, fact_type, embedding) '
                "VALUES ($1, 'populated-384-bank', 'kept row', 'world', $2)",
                uuid.uuid4(),
                embedding_to_pgvector([0.01] * 384),
            )

            await reconcile_schema_templates_and_shards(conn, schemas=["public"], embedding_dimension=384)
            # Clean reembed artifacts on empty template, register an eager shared bank, and resize 384 -> 768;
            # meanwhile re-add embedding_next temporarily to template to confirm template-diff sync skips it
            empty_cols_after_sync = await conn.fetch(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = $1
                """,
                f"{empty_route.table_prefix}_memory_units",
            )
            assert "embedding_next" not in {r["column_name"] for r in empty_cols_after_sync}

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
            # Populated shard stays 384 without aborting; empty shard resizes to 768 cleanly
            assert await get_column_vector_dimension(conn, "public", f"{pop_route.table_prefix}_memory_units") == 384
            assert await get_column_vector_dimension(conn, "public", f"{empty_route.table_prefix}_memory_units") == 768
            shared_vec_idxs = await conn.fetch(
                """
                SELECT indexname FROM pg_indexes
                WHERE schemaname = 'public' AND tablename = 'memory_units'
                  AND indexdef LIKE '%(embedding%'
                """
            )
            assert len(shared_vec_idxs) >= 1

            # 3. Under scann, small shard below minimum row threshold with deferred index counts as ready
            from pg_bank_sharding.ddl import shard_tables_and_vector_index_ready

            empty_vec_idxs = await conn.fetch(
                """
                SELECT indexname FROM pg_indexes
                WHERE schemaname = 'public' AND tablename = $1 AND indexdef LIKE '%(embedding%'
                """,
                f"{empty_route.table_prefix}_memory_units",
            )
            for idx in empty_vec_idxs:
                await conn.execute(f'DROP INDEX IF EXISTS "public"."{idx["indexname"]}"')

            async def _fake_detect_scann(*_args, **_kwargs) -> str:
                return "scann"

            monkeypatch.setattr("pg_bank_sharding.ddl.detect_vector_extension_async", _fake_detect_scann)
            assert (
                await shard_tables_and_vector_index_ready(
                    conn,
                    "public",
                    empty_route.table_prefix,
                    expected_dimension=768,
                )
                is True
            )

            # 4. During active shard reembed (hindsight_reembed trigger present), skip vector index rebuild
            monkeypatch.undo()
            await conn.execute(
                f'ALTER TABLE "public"."{empty_route.table_prefix}_memory_units" '
                "ADD COLUMN IF NOT EXISTS embedding_next vector(768)"
            )
            await conn.execute(
                "CREATE OR REPLACE FUNCTION public._test_noop_reembed_trig() RETURNS trigger AS $$ "
                "BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql"
            )
            await conn.execute(
                f'CREATE TRIGGER hindsight_reembed BEFORE INSERT OR UPDATE ON "public"."{empty_route.table_prefix}_memory_units" '
                "FOR EACH ROW EXECUTE FUNCTION public._test_noop_reembed_trig()"
            )
            assert (
                await shard_tables_and_vector_index_ready(
                    conn,
                    "public",
                    empty_route.table_prefix,
                    expected_dimension=768,
                )
                is True
            )
            await provision_bank_tables(conn, empty_route, embedding_dimension=768)
            recreated_idxs = await conn.fetch(
                """
                SELECT indexname FROM pg_indexes
                WHERE schemaname = 'public' AND tablename = $1 AND indexdef LIKE '%(embedding%'
                """,
                f"{empty_route.table_prefix}_memory_units",
            )
            assert len(recreated_idxs) == 0
        finally:
            await conn.close()

    asyncio.run(_run())


def test_shard_text_search_extension_reconcile_parity(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reconcile shard text_search mismatches cleanly on empty shards and fail fast on populated shards."""
    from pg_bank_sharding.ddl import _infer_text_search_extension, ensure_shard_text_search_reconciled

    assert _infer_text_search_extension("tsvector", "gin", is_pg_search=False) == "native"
    assert _infer_text_search_extension("bm25vector", "bm25", is_pg_search=False) == "vchord"
    assert _infer_text_search_extension("text", "pgroonga", is_pg_search=False) == "pgroonga"
    assert _infer_text_search_extension("text", "bm25", is_pg_search=False) == "pg_textsearch"
    assert _infer_text_search_extension("text", "bm25", is_pg_search=True) == "pg_search"

    async def _run() -> None:
        await asyncio.to_thread(run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384)
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            database_url=pg_db_url,
        )

        store = RouteStore(ShardingConfig(mode="all_new"))
        conn = await asyncpg.connect(pg_db_url)
        try:
            empty_route = await store.ensure_route(conn, "public", "fts-empty-bank")
            pop_route = await store.ensure_route(conn, "public", "fts-pop-bank")
            assert empty_route.table_prefix and pop_route.table_prefix

            await provision_bank_tables(conn, empty_route, embedding_dimension=384)
            await provision_bank_tables(conn, pop_route, embedding_dimension=384)
            # First reconcile stamps synced_core_revision on both shards.
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"]) == 2
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"]) == 0

            # 1. Missing text-search index on matching column is rebuilt even when synced_core_revision matches.
            empty_idx = safe_prefixed_ident(empty_route.table_prefix, "idx_memory_units_text_search")
            await conn.execute(f'DROP INDEX IF EXISTS "public"."{empty_idx}"')
            assert (
                await reconcile_schema_templates_and_shards(
                    conn, schemas=["public"], text_search_extension="native"
                )
                == 1
            )
            rebuilt_am = await conn.fetchval(
                """
                SELECT am.amname
                FROM pg_index ix
                JOIN pg_class t ON t.oid = ix.indrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                JOIN pg_class ci ON ci.oid = ix.indexrelid
                JOIN pg_am am ON am.oid = ci.relam
                WHERE n.nspname = 'public' AND t.relname = $1 AND ci.relname = $2 AND ix.indisvalid
                """,
                f"{empty_route.table_prefix}_memory_units",
                empty_idx,
            )
            assert rebuilt_am == "gin"

            # 2. Empty shard recreates search_vector column & index across extension changes (native -> pg_search -> native).
            created_cmds: list[str] = []

            async def _fake_create_idx(
                c: asyncpg.Connection,
                schema: str,
                shard_mu: str,
                idx_name: str,
                ext: str,
                tokenizer: str | None,
                *,
                concurrently: bool,
            ) -> None:
                created_cmds.append(f"{shard_mu}:{ext}:{tokenizer or ''}:{concurrently}")
                if ext == "native":
                    await c.execute(f'CREATE INDEX IF NOT EXISTS "{idx_name}" ON "{schema}"."{shard_mu}" USING gin(search_vector)')
                else:
                    # Stand-in index on pg0 where pg_search/pgroonga/vchord C extensions are absent.
                    await c.execute(f'CREATE INDEX IF NOT EXISTS "{idx_name}" ON "{schema}"."{shard_mu}" (id)')

            monkeypatch.setattr("pg_bank_sharding.ddl._create_shard_text_search_index", _fake_create_idx)

            changed = await ensure_shard_text_search_reconciled(
                conn,
                "public",
                empty_route.table_prefix,
                bank_id="fts-empty-bank",
                text_search_extension="pg_search",
                pg_search_tokenizer="unicode_words",
                concurrently=True,
            )
            assert changed is True
            assert created_cmds[-1] == f"{empty_route.table_prefix}_memory_units:pg_search:unicode_words:True"
            col_udt = await conn.fetchval(
                "SELECT udt_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'search_vector'",
                f"{empty_route.table_prefix}_memory_units",
            )
            assert col_udt == "text"

            # Convert empty shard cleanly back to native tsvector + gin.
            assert (
                await ensure_shard_text_search_reconciled(
                    conn,
                    "public",
                    empty_route.table_prefix,
                    bank_id="fts-empty-bank",
                    text_search_extension="native",
                    concurrently=True,
                )
                is True
            )
            col_udt_back = await conn.fetchval(
                "SELECT udt_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'search_vector'",
                f"{empty_route.table_prefix}_memory_units",
            )
            assert col_udt_back == "tsvector"
            monkeypatch.undo()

            # 3. Populated shard under mismatch MUST fail fast with RuntimeError (even when shared memory_units is 0 rows)
            # and MUST NOT mutate empty_route before failing (two-pass check).
            await conn.execute(
                f'INSERT INTO "public"."{pop_route.table_prefix}_memory_units" (id, bank_id, text, fact_type) '
                "VALUES ($1, 'fts-pop-bank', 'important memory', 'world')",
                uuid.uuid4(),
            )
            with pytest.raises(RuntimeError, match="Cannot change text search extension from native to pg_search"):
                await reconcile_schema_templates_and_shards(
                    conn,
                    schemas=["public"],
                    text_search_extension="pg_search",
                )
            empty_udt_after_abort = await conn.fetchval(
                "SELECT udt_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = $1 AND column_name = 'search_vector'",
                f"{empty_route.table_prefix}_memory_units",
            )
            assert empty_udt_after_abort == "tsvector"

            # 4. Disambiguate pg_textsearch vs pg_search when column is TEXT and access method is bm25.
            fake_rows_pg_textsearch = {
                "amname": "bm25",
                "indisvalid": True,
                "indexdef": f"CREATE INDEX idx ON public.{pop_route.table_prefix}_memory_units USING bm25 (text)",
            }
            orig_fetchval = conn.fetchval
            orig_fetchrow = conn.fetchrow

            class _PgTextSearchConn:
                def __init__(self, inner: asyncpg.Connection) -> None:
                    self._inner = inner

                async def fetchval(self, query: str, *args, **kwargs):
                    if "a.attname = 'search_vector'" in query:
                        return "text"
                    return await orig_fetchval(query, *args, **kwargs)

                async def fetchrow(self, query: str, *args, **kwargs):
                    if "pg_get_indexdef(ix.indexrelid)" in query:
                        return fake_rows_pg_textsearch
                    return await orig_fetchrow(query, *args, **kwargs)

                def __getattr__(self, name: str):
                    return getattr(self._inner, name)

            with pytest.raises(RuntimeError, match="from pg_textsearch to pg_search"):
                await ensure_shard_text_search_reconciled(
                    _PgTextSearchConn(conn),  # type: ignore[arg-type]
                    "public",
                    pop_route.table_prefix,
                    bank_id="fts-pop-bank",
                    text_search_extension="pg_search",
                )
        finally:
            store.close()
            await conn.close()

    asyncio.run(_run())


def test_scann_deferred_index_stays_off_write_path_and_reconciles_concurrently(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deferred scann builds never block write-path readiness and run CONCURRENTLY out-of-band."""
    from hindsight_api.config import clear_config_cache
    from hindsight_api.engine.retain.types import embedding_to_pgvector
    from pg_bank_sharding.cli import _run_cli_repair_vector_indexes
    from pg_bank_sharding.ddl import ensure_shard_vector_index, shard_tables_and_vector_index_ready
    from pg_bank_sharding.upgrade import reconcile_shard_vector_indexes

    async def _run() -> None:
        await asyncio.to_thread(run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384)
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            database_url=pg_db_url,
        )

        store = RouteStore(ShardingConfig(mode="all_new"))
        conn = await asyncpg.connect(pg_db_url)
        try:
            route = await store.ensure_route(conn, "public", "scann-bank-1")
            route2 = await store.ensure_route(conn, "public", "scann-bank-2")
            assert route.table_prefix and route2.table_prefix

            # Simulate AlloyDB ScaNN (floor = 2 rows for test speed, backed by valid hnsw DDL on pg0).
            async def _fake_detect(*_args, **_kwargs) -> str:
                return "scann"

            monkeypatch.setattr("pg_bank_sharding.ddl.detect_vector_extension_async", _fake_detect)
            monkeypatch.setattr("pg_bank_sharding.upgrade.detect_vector_extension_async", _fake_detect)
            monkeypatch.setattr("pg_bank_sharding.ddl.minimum_rows_for_index", lambda _ext: 2)
            monkeypatch.setattr("pg_bank_sharding.upgrade.minimum_rows_for_index", lambda _ext: 2)
            monkeypatch.setattr("pg_bank_sharding.ddl.should_defer_index_creation", lambda _ext, n: n < 2)
            monkeypatch.setattr("pg_bank_sharding.upgrade.should_defer_index_creation", lambda _ext, n: n < 2)
            monkeypatch.setattr(
                "pg_bank_sharding.ddl.index_using_clause",
                lambda _ext: "USING hnsw (embedding vector_cosine_ops)",
            )
            monkeypatch.setattr(
                "pg_bank_sharding.ddl.index_type_keyword",
                lambda _ext: "scann",
            )

            # Initial provisioning (< 2 rows) skips creating vector index cleanly.
            await provision_bank_tables(conn, route, embedding_dimension=384, vector_extension="scann")
            await provision_bank_tables(conn, route2, embedding_dimension=384, vector_extension="scann")
            assert await ensure_shard_vector_index(conn, "public", route.table_prefix, vector_extension="scann") is False

            # Stamp synced_core_revision to match core (simulating unchanged revision on restart).
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], vector_extension="scann") == 2
            # Below threshold -> subsequent reconcile still returns 0 without creating indexes.
            assert await reconcile_schema_templates_and_shards(conn, schemas=["public"], vector_extension="scann") == 0

            # Populate route1 >= 2 rows (route2 stays at 0 rows).
            for i in range(2):
                await conn.execute(
                    f'INSERT INTO "public"."{route.table_prefix}_memory_units" (id, bank_id, text, fact_type, embedding) '
                    "VALUES ($1, 'scann-bank-1', $2, 'world', $3)",
                    uuid.uuid4(),
                    f"row {i}",
                    embedding_to_pgvector([0.05] * 384),
                )

            # Write-path readiness STILL returns True so ensure_bank_storage never blocks writes!
            assert (
                await shard_tables_and_vector_index_ready(
                    conn,
                    "public",
                    route.table_prefix,
                    expected_dimension=384,
                )
                is True
            )

            # Out-of-band reconcile MUST detect route1 even though synced_core_revision == core_revision,
            # and build the index CONCURRENTLY (autocommit).
            executed_sql: list[str] = []

            class _SpyConn:
                def __init__(self, inner: asyncpg.Connection) -> None:
                    self._inner = inner

                async def execute(self, query: str, *args, **kwargs):
                    executed_sql.append(query)
                    return await self._inner.execute(query, *args, **kwargs)

                def __getattr__(self, name: str):
                    return getattr(self._inner, name)

            spy_conn = _SpyConn(conn)
            reconciled = await reconcile_schema_templates_and_shards(
                spy_conn,  # type: ignore[arg-type]
                route_conn=conn,
                schemas=["public"],
                vector_extension="scann",
            )

            assert reconciled == 1
            assert any("CREATE INDEX CONCURRENTLY" in q for q in executed_sql)

            # Populate route2 >= 2 rows and verify CLI repair-vector-indexes builds it concurrently too.
            for i in range(2):
                await conn.execute(
                    f'INSERT INTO "public"."{route2.table_prefix}_memory_units" (id, bank_id, text, fact_type, embedding) '
                    "VALUES ($1, 'scann-bank-2', $2, 'world', $3)",
                    uuid.uuid4(),
                    f"row2 {i}",
                    embedding_to_pgvector([0.07] * 384),
                )
            monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
            clear_config_cache()
            from hindsight_api.config import HindsightConfig

            built_cli = await _run_cli_repair_vector_indexes(HindsightConfig.from_env(), schema="public")
            assert built_cli == 1
            assert await reconcile_shard_vector_indexes(conn, schemas=["public"], vector_extension="scann") == 0
        finally:
            clear_config_cache()
            store.close()
            await conn.close()

    asyncio.run(_run())
