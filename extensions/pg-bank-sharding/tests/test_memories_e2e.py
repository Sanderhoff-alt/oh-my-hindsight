"""End-to-end real PostgreSQL tests for ShardedPostgresMemories + MemoryEngine."""

from __future__ import annotations

import asyncio
import hashlib
import os
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import asyncpg
import httpx
import pytest
from hindsight_api.api.http import create_app
from hindsight_api.engine.cross_encoder import CrossEncoderModel
from hindsight_api.engine.embeddings import Embeddings
from hindsight_api.engine.maintenance import MaintenanceLoop
from hindsight_api.engine.memories import get_memories, set_memories, sql_memories
from hindsight_api.engine.memories.postgres import PostgresMemories
from hindsight_api.engine.memory_engine import MemoryEngine
from hindsight_api.engine.query_analyzer import DateparserQueryAnalyzer
from hindsight_api.engine.search.retrieval import set_default_graph_retriever
from hindsight_api.engine.task_backend import SyncTaskBackend
from hindsight_api.engine.transfer import stream_export_bank
from hindsight_api.engine import vector_index_health
from hindsight_api.extensions import DefaultExtensionContext, OperationValidationError
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_api.models import RequestContext
from hindsight_ext_composite.lifecycle import OmhLifecycleBridgeHttpExtension
from hindsight_ext_composite.migrations import run_extension_migrations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.memories import ShardedPostgresMemories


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

    pg0 = EmbeddedPostgres(name=f"omh-sharding-e2e-{os.getpid()}")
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
    db_name = f"omh_sharding_e2e_{uuid.uuid4().hex[:10]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


class _DeterministicEmbeddings(Embeddings):
    """Lightweight keyword-bucketed deterministic embeddings for offline slim CI."""

    def __init__(self, dim: int = 384) -> None:
        self._dim = dim

    @property
    def provider_name(self) -> str:
        return "fake"

    @property
    def dimension(self) -> int:
        return self._dim

    async def initialize(self) -> None:
        return None

    async def encode(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for item in texts:
            vec = [0.0] * self._dim
            tokens = [t.strip(".,!?:;\"'()").lower() for t in (item or "").split() if t.strip()]
            if not tokens:
                vec[0] = 1.0
            else:
                for tok in tokens:
                    bucket = (
                        int.from_bytes(hashlib.blake2b(tok.encode("utf-8"), digest_size=4).digest(), "little")
                        % self._dim
                    )
                    vec[bucket] += 1.0
                norm = sum(v * v for v in vec) ** 0.5
                if norm > 0:
                    vec = [v / norm for v in vec]
            out.append(vec)
        return out


class _DeterministicCrossEncoder(CrossEncoderModel):
    @property
    def provider_name(self) -> str:
        return "fake"

    async def initialize(self) -> None:
        return None

    async def predict(self, pairs: list[tuple[str, str]]) -> list[float]:
        scores: list[float] = []
        for query, doc in pairs:
            q_words = set((query or "").lower().split())
            d_words = set((doc or "").lower().split())
            overlap = len(q_words & d_words)
            scores.append(min(1.0, 0.2 + 0.15 * overlap))
        return scores


async def _make_engine(
    db_url: str,
    *,
    dim: int = 384,
    mode: str = "all_new",
    ttl: float = 0.0,
    run_migrations: bool = False,
    tenant_extension: Any = None,
) -> MemoryEngine:
    from hindsight_api.config import clear_config_cache

    clear_config_cache()
    os.environ["HINDSIGHT_API_DATABASE_URL"] = db_url
    os.environ["EXT_PG_BANK_SHARDING_MODE"] = mode
    os.environ["EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS"] = str(ttl)

    store = ShardedPostgresMemories()
    set_memories(store)
    set_default_graph_retriever(None)

    mem = MemoryEngine(
        db_url=db_url,
        memory_llm_provider="mock",
        memory_llm_api_key="",
        memory_llm_model="mock",
        embeddings=_DeterministicEmbeddings(dim=dim),
        cross_encoder=_DeterministicCrossEncoder(),
        query_analyzer=DateparserQueryAnalyzer(),
        pool_min_size=1,
        pool_max_size=6,
        run_migrations=run_migrations,
        tenant_extension=tenant_extension,
        task_backend=SyncTaskBackend(),
    )
    await mem.initialize()
    return mem


async def _cleanup_engine(mem: MemoryEngine) -> None:
    from hindsight_api.config import clear_config_cache

    try:
        current = get_memories()
        await current.shutdown()
    except Exception:
        pass
    try:
        await mem.close()
    except Exception:
        pass
    set_memories(None)
    set_default_graph_retriever(None)
    clear_config_cache()


def test_e2e_legacy_shared_preservation_and_mixed_list_banks(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Legacy pre-extension banks remain shared while new banks shard; mixed list_banks & backlog accurate."""
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "none")
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")

    async def _run() -> None:
        await asyncio.to_thread(run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384)
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            database_url=pg_db_url,
        )

        # Phase A: Create legacy bank while sharding is disabled (simulating pre-sharding deployment)
        rc = RequestContext(internal=True)
        mem = await _make_engine(pg_db_url, mode="none")
        try:
            await mem.retain_batch_async(
                "legacy-bank",
                [{"content": "Legacy bank uses shared orbital storage in Zurich."}],
                document_id="legacy-doc-1",
                request_context=rc,
            )
        finally:
            await _cleanup_engine(mem)

        # Phase B: Enable sharding (all_new, default TTL=0) on a fresh process/engine; create a new sharded bank
        mem2 = await _make_engine(pg_db_url, mode="all_new")
        try:
            await mem2.retain_batch_async(
                "sharded-bank-1",
                [{"content": "Sharded bank stores Kepler telemetry in Berlin."}],
                document_id="sharded-doc-1",
                request_context=rc,
            )

            store = get_memories()
            assert isinstance(store, PostgresMemories)
            assert isinstance(store, ShardedPostgresMemories)
            assert sql_memories() is store
            assert store.store_owned is False
            assert store.store_owned_for("legacy-bank") is False
            assert store.store_owned_for("sharded-bank-1") is False

            # Check mixed list_banks aggregates counts and timestamps cleanly (via overridden list_bank_rows & bank_fact_counts)
            listed = await mem2.list_banks(request_context=rc)
            by_id = {b["bank_id"]: b for b in listed["banks"]}
            assert "legacy-bank" in by_id and "sharded-bank-1" in by_id
            assert by_id["legacy-bank"]["fact_count"] >= 1
            assert by_id["sharded-bank-1"]["fact_count"] >= 1
            assert by_id["legacy-bank"]["last_write_at"] is not None
            assert by_id["sharded-bank-1"]["last_write_at"] is not None
            assert by_id["sharded-bank-1"]["last_document_at"] is not None
            assert store.backend_name_for("legacy-bank") == "postgres"
            assert store.backend_name_for("sharded-bank-1") == "pg_bank_sharding:sharded"

            # Recall on both banks returns only each bank's facts
            rec_legacy = await mem2.recall_async("legacy-bank", "Zurich", request_context=rc)
            assert any("Zurich" in r.text for r in rec_legacy.results)
            rec_sharded = await mem2.recall_async("sharded-bank-1", "Berlin Kepler", request_context=rc)
            assert any("Berlin" in r.text for r in rec_sharded.results)

            backend = await mem2._get_backend()
            async with backend.acquire() as conn:
                # Backlog gauge counts unconsolidated facts across BOTH shared and sharded tables
                backlog = await store.count_consolidation_backlog(conn=conn, schema="public", per_bank=True)
                assert backlog.get("legacy-bank", 0) >= 1
                assert backlog.get("sharded-bank-1", 0) >= 1

                # Shared public.memory_units MUST contain ONLY legacy-bank, never sharded-bank-1
                leaked = await conn.fetchval(
                    "SELECT COUNT(*) FROM public.memory_units WHERE bank_id = 'sharded-bank-1'"
                )
                assert leaked == 0

                # Vector index health seam skips partial indexes on shared memory_units for sharded banks
                sharded_plan = await vector_index_health.plan_bank_vector_indexes(
                    conn, "public", "sharded-bank-1"
                )
                assert sharded_plan.to_build == [] and sharded_plan.to_drop == []
                repair_res = await vector_index_health.reconcile_bank_vector_indexes(
                    conn, "public", "sharded-bank-1", "USING hnsw (embedding vector_cosine_ops)"
                )
                assert repair_res.created == 0
                leaked_partials = await conn.fetchval(
                    "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'public' "
                    "AND tablename = 'memory_units' AND indexdef LIKE '%sharded-bank-1%'"
                )
                assert int(leaked_partials or 0) == 0

                # list_banks(limit=...) preserves mixed ordering via overridden list_bank_rows & bank_fact_counts
                mixed_page = await mem2.list_banks(limit=10, offset=0, request_context=rc)
                mixed_ids = [b["bank_id"] for b in mixed_page["banks"]]
                assert mixed_ids[0] == "sharded-bank-1" and "legacy-bank" in mixed_ids
                # idx_mental_models_text_search stays intact because store_owned = False
                mm_idx = await conn.fetchval(
                    "SELECT to_regclass('public.idx_mental_models_text_search')::text"
                )
                assert mm_idx is not None
        finally:
            await _cleanup_engine(mem2)

    asyncio.run(_run())


def test_e2e_sharded_full_lifecycle_delta_retain_consolidation_pages_export_import_drop(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise native SQL retain/delta-retain -> 4-arm recall -> consolidation -> mental models -> edit/delete -> export/import -> drop."""
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "all_new")
    monkeypatch.setenv("HINDSIGHT_API_RETAIN_CHUNK_SIZE", "120")

    async def _run() -> None:
        await asyncio.to_thread(
            run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384, store_owned_memories=False
        )
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            database_url=pg_db_url,
        )

        rc = RequestContext(internal=True)
        mem = await _make_engine(pg_db_url, mode="all_new")
        try:
            store = get_memories()
            assert isinstance(store, ShardedPostgresMemories)
            bank_id = "sharded-lifecycle-bank"
            now = datetime.now(UTC)

            # 1. Native SQL Retain + Document/Chunk API
            unit_batches = await mem.retain_batch_async(
                bank_id,
                [
                    {
                        "content": "Alice designed the propulsion manifold in Munich.",
                        "context": "engineering",
                        "entities": [{"text": "Alice"}, {"text": "Munich"}],
                    },
                    {
                        "content": "Alice validated cryogenic valves for Mars transit.",
                        "context": "testing",
                        "entities": [{"text": "Alice"}],
                    },
                ],
                document_id="doc-propulsion",
                document_tags=["team:propulsion"],
                request_context=rc,
            )
            flat_ids = [uid for batch in unit_batches for uid in batch]
            assert len(flat_ids) >= 2

            doc_rec = await mem.get_document(document_id="doc-propulsion", bank_id=bank_id, request_context=rc)
            assert doc_rec is not None
            assert "Munich" in (doc_rec.get("original_text") or "")
            listed_docs = await mem.list_documents(bank_id, limit=10, offset=0, request_context=rc)
            assert listed_docs["total"] == 1

            # 2. 4-arm recall (including temporal window)
            recalled = await mem.recall_async(
                bank_id,
                "Alice propulsion Munich valves",
                question_date=now,
                request_context=rc,
            )
            assert len(recalled.results) >= 1

            # 3. Consolidation (creates observations in shard table and keeps public.memory_units empty)
            cons = await mem.run_consolidation(bank_id, request_context=rc)
            assert cons is not None
            backend = await mem._get_backend()
            async with backend.acquire() as conn:
                leaked_shared = await conn.fetchval(
                    "SELECT COUNT(*) FROM public.memory_units WHERE bank_id = $1",
                    bank_id,
                )
                assert leaked_shared == 0
                counts_after_cons = await store.count_memories(conn=conn, fq_table=None, bank_id=bank_id)
                assert counts_after_cons.get("observation", 0) >= 1

            # 3b. record_document_file, native delta retain (unchanged chunk 0 + updated chunk 1), and chunk shrink!
            updated_doc = await store.record_document_file(
                backend=backend,
                fq_table=None,
                bank_id=bank_id,
                document_id="doc-propulsion",
                storage_key=f"tenants/{bank_id}/doc-propulsion.pdf",
                original_name="propulsion.pdf",
                content_type="application/pdf",
            )
            assert updated_doc is True
            async with backend.acquire() as conn:
                doc_base = await store.read_document_base(
                    conn=conn, fq_table=None, bank_id=bank_id, document_id="doc-propulsion"
                )
                assert doc_base is not None and "Munich" in (doc_base.original_text or "")
                file_keys = await store.admin_bank_file_keys(
                    conn=conn, schema="public", bank_id=bank_id, prefix=f"tenants/{bank_id}/"
                )
                assert [(r["table_name"], r["key"]) for r in file_keys] == [
                    ("documents", f"tenants/{bank_id}/doc-propulsion.pdf")
                ]
                doc_with_counts = await store.get_document_with_counts(
                    conn=conn, ops=backend.ops, fq_table=None, bank_id=bank_id, document_id="doc-propulsion"
                )
                assert doc_with_counts is not None and doc_with_counts["unit_count"] >= 2

            para_0 = "Paragraph zero covers stable orbital telemetry calibration in Munich for stage one rockets."
            para_1 = "Paragraph one covers initial thruster gimbal actuators tested in Stuttgart."
            para_1_v2 = "Paragraph one covers upgraded thruster gimbal actuators flight-qualified in Bremen."
            await mem.retain_batch_async(
                bank_id,
                [{"content": f"{para_0}\n\n{para_1}"}],
                document_id="doc-delta",
                document_tags=["tag-a", "tag-b"],
                request_context=rc,
            )
            chunks_before = await store.list_document_chunks(
                backend=backend, fq_table=None, bank_id=bank_id, document_id="doc-delta", limit=20, offset=0
            )
            assert chunks_before is not None and chunks_before["total"] >= 2

            # Delta re-retain: paragraph 0 unchanged, paragraph 1 edited
            await mem.retain_batch_async(
                bank_id,
                [{"content": f"{para_0}\n\n{para_1_v2}"}],
                document_id="doc-delta",
                document_tags=["tag-a"],
                request_context=rc,
            )
            # Shrink document to single brief line + clear tags=[]
            shrunk_batches = await mem.retain_batch_async(
                bank_id,
                [{"content": "Single brief line after shrink."}],
                document_id="doc-delta",
                document_tags=[],
                request_context=rc,
            )
            shrunk_uid = shrunk_batches[0][0]
            chunks_after = await store.list_document_chunks(
                backend=backend, fq_table=None, bank_id=bank_id, document_id="doc-delta", limit=20, offset=0
            )
            assert chunks_after is not None and chunks_after["total"] == 1
            shrunk_doc = await mem.get_document(document_id="doc-delta", bank_id=bank_id, request_context=rc)
            assert shrunk_doc is not None and shrunk_doc["tags"] == []

            # 4. Native PostgreSQL Mental Models & Reflect on sharded bank (no custom search_pages needed!)
            mm = await mem.create_mental_model(
                bank_id,
                name="Propulsion Model",
                source_query="propulsion overview",
                content="Alice leads propulsion manifold engineering in Munich.",
                tags=["team:propulsion"],
                request_context=rc,
            )
            assert mm["id"]
            listed_mms = await mem.list_mental_models(bank_id, request_context=rc)
            assert any(
                (item["id"] if isinstance(item, dict) else item.id) == mm["id"]
                for item in listed_mms.items
            )
            reflected = await mem.reflect_async(bank_id, "Who leads propulsion in Munich?", request_context=rc)
            assert reflected.text is not None

            # 5. Native SQL Edit, Invalidate + Restore, and bank_id=None lookups
            await store.apply_edit(
                conn=None,
                fq_table=None,
                bank_id=bank_id,
                unit_id=flat_ids[0],
                text="Alice redesigned the Munich propulsion manifold.",
                context="engineering-v2",
                fact_type="experience",
                occurred_start=None,
                occurred_end=None,
                event_date=now,
                mentioned_at=now,
                entity_ids=None,
            )
            scanned = await store.scan_memories(conn=None, fq_table=None, bank_id=bank_id, include_edges=False)
            target_mem = next(m for m in scanned.memories if m.unit_id == flat_ids[0])
            assert target_mem.text == "Alice redesigned the Munich propulsion manifold."

            assert await store.invalidate_memory(
                conn=None, fq_table=None, bank_id=bank_id, unit_id=shrunk_uid, reason="stale"
            )
            assert (
                await store.restore_memory(conn=None, fq_table=None, bank_id=bank_id, unit_id=shrunk_uid)
                is not None
            )
            chunk_id_0 = chunks_after["items"][0]["chunk_id"]
            chunk_hit = await store.get_chunk_row(conn=None, fq_table=None, bank_id=None, chunk_id=chunk_id_0)
            assert chunk_hit is not None
            loc_hit = await store.locate_memory(conn=None, fq_table=None, bank_id=None, unit_id=shrunk_uid)
            assert loc_hit is not None and loc_hit.bank_id == bank_id
            locs_many = await store.locate_memories(
                conn=None, fq_table=None, bank_id=None, unit_ids=[shrunk_uid, flat_ids[0]]
            )
            assert {loc.unit_id for loc in locs_many} == {shrunk_uid, flat_ids[0]}
            deleted_owner = await store.delete_memory(
                conn=None, ops=None, fq_table=None, bank_id=None, unit_id=shrunk_uid
            )
            assert deleted_owner == shrunk_uid

            # 6. Export -> Import into a second sharded bank!
            chunks_out = bytearray()
            async for chunk in stream_export_bank(backend, bank_id, memories=store):
                chunks_out.extend(chunk)
            archive_bytes = bytes(chunks_out)
            imported = await mem.import_bank_async(
                archive_bytes,
                rc,
                target_bank_id="sharded-imported-bank",
            )
            assert imported.bank_id == "sharded-imported-bank"
            imported_rec = await mem.recall_async(
                "sharded-imported-bank", "Munich propulsion", request_context=rc
            )
            assert len(imported_rec.results) >= 1

            # 7. Clear memories (delete_bank_profile=False) keeps bank & shard tables; full delete drops all 8 shard tables!
            async with backend.acquire() as conn:
                prefix_before = await conn.fetchval(
                    "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = $1",
                    bank_id,
                )
                imported_prefix = await conn.fetchval(
                    "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = 'sharded-imported-bank'"
                )
                assert prefix_before is not None and imported_prefix is not None

            await mem.delete_bank("sharded-imported-bank", delete_bank_profile=False, request_context=rc)
            async with backend.acquire() as conn:
                counts_cleared = await store.count_memories(
                    conn=conn, fq_table=None, bank_id="sharded-imported-bank"
                )
                assert sum(counts_cleared.values()) == 0
                still_exists = await conn.fetchval(
                    "SELECT to_regclass($1)", f'"public"."{imported_prefix}_memory_units"'
                )
                assert still_exists is not None

            await mem.delete_bank(bank_id, delete_bank_profile=True, request_context=rc)
            async with backend.acquire() as conn:
                route_after = await conn.fetchrow(
                    "SELECT backend, table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = $1",
                    bank_id,
                )
                assert route_after is not None
                assert route_after["backend"] == "deleted" and route_after["table_prefix"] is None
                mu_exists = await conn.fetchval(
                    "SELECT to_regclass($1)", f'"public"."{prefix_before}_memory_units"'
                )
                assert mu_exists is None
        finally:
            await _cleanup_engine(mem)

    asyncio.run(_run())


def test_e2e_768_dim_multitenant_dual_instance_and_asgi_startup(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify 768-dim schema align, multi-tenant same bank_id isolation, dual-instance TTL=0, and ASGI startup hook."""
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "pg_bank_sharding")
    monkeypatch.setenv("HINDSIGHT_API_MEMORIES_EXTENSION", "pg_bank_sharding:ShardedPostgresMemories")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "all_new")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS", "0")

    async def _run() -> None:
        await asyncio.to_thread(
            run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384, store_owned_memories=False
        )
        raw = await asyncpg.connect(pg_db_url)
        try:
            await raw.execute('CREATE SCHEMA IF NOT EXISTS "tenant_b"')
        finally:
            await raw.close()
        await asyncio.to_thread(
            run_migrations_for_schemas, pg_db_url, ["tenant_b"], embedding_dimension=384, store_owned_memories=False
        )

        from hindsight_api.extensions.tenant import Tenant, TenantContext, TenantExtension
        from hindsight_api.schema_context import _current_schema, get_current_schema

        from pg_bank_sharding.manifest import MANIFEST

        class _TwoTenantExtension(TenantExtension):
            async def authenticate(self, context: RequestContext) -> TenantContext:
                del context
                return TenantContext(schema_name=get_current_schema())

            async def list_tenants(self) -> list[Tenant]:
                return [Tenant(schema="public"), Tenant(schema="tenant_b")]

        monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "pg-bank-sharding")
        mem = await _make_engine(
            pg_db_url,
            dim=768,
            mode="all_new",
            ttl=0.0,
            tenant_extension=_TwoTenantExtension({}),
        )
        mem._run_migrations = True
        try:
            ext = OmhLifecycleBridgeHttpExtension({}, manifests={"pg-bank-sharding": MANIFEST})
            ext.set_context(DefaultExtensionContext(database_url=pg_db_url, memory_engine=mem))
            app = create_app(mem, initialize_memory=False, http_extension=ext)
            async with app.router.lifespan_context(app):
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                    resp = await client.get("/health")
                    assert resp.status_code == 200

                rc = RequestContext(internal=True)
                t1 = _current_schema.set("public")
                try:
                    await mem.retain_batch_async(
                        "acme-bank",
                        [{"content": "Public tenant rocket nozzle milestone."}],
                        document_id="doc-pub",
                        request_context=rc,
                    )
                finally:
                    _current_schema.reset(t1)

                t2 = _current_schema.set("tenant_b")
                try:
                    await mem.retain_batch_async(
                        "acme-bank",
                        [{"content": "Tenant B submarine sonar milestone."}],
                        document_id="doc-tb",
                        request_context=rc,
                    )
                finally:
                    _current_schema.reset(t2)

                # Second completely separate ShardedPostgresMemories instance (simulating separate worker pod, TTL=0)
                peer_store = ShardedPostgresMemories()
                try:
                    t_pub_read = _current_schema.set("public")
                    try:
                        docs_pub = await peer_store.list_documents_page(
                            backend=None,
                            fq_table=None,
                            bank_id="acme-bank",
                            search_query=None,
                            tags=None,
                            tags_match="any_strict",
                            tag_groups=None,
                            time_field=None,
                            start_date=None,
                            end_date=None,
                            limit=10,
                            offset=0,
                        )
                        assert docs_pub["total"] == 1 and docs_pub["items"][0]["id"] == "doc-pub"
                    finally:
                        _current_schema.reset(t_pub_read)

                    t_read = _current_schema.set("tenant_b")
                    try:
                        docs_b = await peer_store.list_documents_page(
                            backend=None,
                            fq_table=None,
                            bank_id="acme-bank",
                            search_query=None,
                            tags=None,
                            tags_match="any_strict",
                            tag_groups=None,
                            time_field=None,
                            start_date=None,
                            end_date=None,
                            limit=10,
                            offset=0,
                        )
                        assert docs_b["total"] == 1 and docs_b["items"][0]["id"] == "doc-tb"
                    finally:
                        _current_schema.reset(t_read)
                finally:
                    await peer_store.shutdown()
        finally:
            await _cleanup_engine(mem)

    asyncio.run(_run())


def test_e2e_dim_precedence_ensure_cache_list_banks_by_write_and_consolidation_reconcile(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover engine dim precedence, opt-in ensure cache, all-sharded list_banks_by_write paging, and MaintenanceRunner reconcile."""
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "all_new")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS", "30")
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")

    async def _run() -> None:
        # Shared public.memory_units starts at 384, while running engine uses 768!
        await asyncio.to_thread(
            run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384, store_owned_memories=False
        )
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            database_url=pg_db_url,
        )

        rc = RequestContext(internal=True)
        mem = await _make_engine(pg_db_url, dim=768, mode="all_new", ttl=30.0)
        try:
            store = get_memories()
            assert isinstance(store, ShardedPostgresMemories)
            store.set_context(mem._ext_ctx)

            bank_id = "reg-bank-written"
            unwritten_bank = "reg-bank-unwritten"
            await mem.ensure_bank_profile(bank_id, request_context=rc)
            await mem.ensure_bank_profile(unwritten_bank, request_context=rc)

            # 1) ensure_bank_storage honored engine.embeddings.dimension (768), NOT shared table 384!
            from hindsight_api.config import clear_config_cache

            monkeypatch.setenv("HINDSIGHT_API_EMBEDDINGS_PROVIDER", "openai")
            monkeypatch.setenv("HINDSIGHT_API_EMBEDDINGS_OPENAI_DIMENSIONS", "1024")
            clear_config_cache()
            no_ctx_store = ShardedPostgresMemories()
            try:
                assert no_ctx_store._configured_embedding_dimension() == 1024
            finally:
                await no_ctx_store.shutdown()
                monkeypatch.delenv("HINDSIGHT_API_EMBEDDINGS_PROVIDER", raising=False)
                monkeypatch.delenv("HINDSIGHT_API_EMBEDDINGS_OPENAI_DIMENSIONS", raising=False)
                clear_config_cache()

            backend = await mem._get_backend()
            async with backend.acquire() as conn:
                route = await store._resolve_route(bank_id, conn_or_pool=conn)
                assert route is not None and route.is_sharded
                shard_dim = await conn.fetchval(
                    """
                    SELECT a.atttypmod FROM pg_attribute a
                    JOIN pg_class c ON c.oid = a.attrelid
                    JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = 'public' AND c.relname = $1 AND a.attname = 'embedding' AND NOT a.attisdropped
                    """,
                    f"{route.table_prefix}_memory_units",
                )
                assert shard_dim == 768

            # 2) Opt-in TTL=30 ensure_bank_storage cache short-circuits repeat calls AND cold shard check skips provision_bank_tables
            provision_calls = 0
            import pg_bank_sharding.memories as mem_mod

            orig_prov = mem_mod.provision_bank_tables

            async def _counting_prov(*args, **kwargs):
                nonlocal provision_calls
                provision_calls += 1
                return await orig_prov(*args, **kwargs)

            monkeypatch.setattr(mem_mod, "provision_bank_tables", _counting_prov)
            await store.ensure_bank_storage(bank_id)
            store._ensured_banks.clear()
            await store.ensure_bank_storage(bank_id)
            assert provision_calls == 0
            monkeypatch.undo()

            # 3) Write a memory to reg-bank-written and verify list_banks(limit=...) + list_banks_among ordering & counts
            await mem.retain_batch_async(
                bank_id,
                [{"content": "Fact written to sharded bank for write ordering and reconcile."}],
                document_id="doc-written",
                request_context=rc,
            )
            paged = await mem.list_banks(limit=10, offset=0, request_context=rc)
            paged_ids = [b["bank_id"] for b in paged["banks"]]
            assert paged_ids[0] == bank_id and unwritten_bank in paged_ids
            paged_by_id = {b["bank_id"]: b for b in paged["banks"]}
            assert paged_by_id[bank_id]["fact_count"] >= 1
            assert paged_by_id[unwritten_bank]["fact_count"] == 0

            from hindsight_api.engine.retain.bank_utils import _bank_rows

            page_rows = await _bank_rows(backend, [bank_id, unwritten_bank])
            assert len(page_rows) == 2 and page_rows[0]["last_write_at"] is not None

            # 4) MaintenanceLoop._run_reconcile schedules sharded banks once auto-consolidation is enabled
            await mem.update_bank_config(
                bank_id, {"enable_auto_consolidation": True}, request_context=rc
            )
            runner = MaintenanceLoop(mem)
            await runner._run_reconcile()
            async with backend.acquire() as conn:
                counts_post_reconcile = await store.count_memories(conn=conn, fq_table=None, bank_id=bank_id)
                assert counts_post_reconcile.get("observation", 0) >= 1

            # 5) Cross-replica deleted sharded bank with warm bank_info_cache + TTL=30 surfaces 404, and idempotent/partial delete_bank succeeds
            from pg_bank_sharding.ddl import drop_bank_tables

            gone_bank = "gone-shard-bank"
            await mem.retain_batch_async(
                gone_bank,
                [{"content": "Ephemeral sharded fact deleted by peer replica."}],
                document_id="doc-gone",
                request_context=rc,
            )
            await mem.get_bank_profile(gone_bank, request_context=rc)  # warm bank_info_cache
            gone_route = await store._resolve_route(gone_bank, schema="public")
            assert gone_route is not None and gone_route.table_prefix is not None

            peer_conn = await asyncpg.connect(pg_db_url)
            try:
                await drop_bank_tables(peer_conn, "public", gone_route.table_prefix)
                await peer_conn.execute('DELETE FROM "public"."banks" WHERE bank_id = $1', gone_bank)
                await peer_conn.execute(
                    "UPDATE _omh_pg_bank_sharding.bank_storage_routes "
                    "SET backend = 'deleted', table_prefix = NULL "
                    "WHERE tenant_schema = 'public' AND bank_id = $1",
                    gone_bank,
                )
                # Also seed a partially provisioned sharded bank (route exists, <prefix>_* tables absent)
                await peer_conn.execute('INSERT INTO "public"."banks" (bank_id) VALUES ($1)', "partial-shard-bank")
                await peer_conn.execute(
                    "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes "
                    "(tenant_schema, bank_id, backend, table_prefix) "
                    "VALUES ('public', 'partial-shard-bank', 'sharded', 'bank_deadbeef')"
                )
                await peer_conn.execute(
                    "INSERT INTO public.attachments "
                    "(bank_id, document_id, attachment_hash, short_id, media_type, byte_size, storage_key, kind, filename) "
                    "VALUES ('partial-shard-bank', 'doc-p', 'h1', 's1', 'text/plain', 4, 'tenants/partial-shard-bank/a.txt', 'file', 'a.txt')"
                )
            finally:
                await peer_conn.close()

            with pytest.raises(OperationValidationError) as gone_doc_exc:
                await mem.list_documents(gone_bank, limit=10, offset=0, request_context=rc)
            assert gone_doc_exc.value.status_code == 404
            store._route_store.cache.put(gone_route)  # re-warm route cache to also test recall path
            await mem.ensure_bank_profile(gone_bank, request_context=rc)  # re-warm then drop bank row again
            peer_conn2 = await asyncpg.connect(pg_db_url)
            try:
                await drop_bank_tables(peer_conn2, "public", gone_route.table_prefix)
                if (new_r := await store._resolve_route(gone_bank, schema="public", use_cache=False)) and new_r.table_prefix:
                    await drop_bank_tables(peer_conn2, "public", new_r.table_prefix)
                    store._route_store.cache.put(new_r)
                await peer_conn2.execute('DELETE FROM "public"."banks" WHERE bank_id = $1', gone_bank)
                await peer_conn2.execute(
                    "UPDATE _omh_pg_bank_sharding.bank_storage_routes SET backend = 'deleted', table_prefix = NULL "
                    "WHERE tenant_schema = 'public' AND bank_id = $1",
                    gone_bank,
                )
            finally:
                await peer_conn2.close()
            with pytest.raises(OperationValidationError) as gone_rec_exc:
                await mem.recall_async(gone_bank, "Ephemeral", request_context=rc)
            assert gone_rec_exc.value.status_code == 404

            # Repeating delete_bank on already-deleted bank (warm route cache) and partially provisioned bank succeeds cleanly
            store._route_store.cache.put(gone_route)
            await mem.delete_bank(gone_bank, delete_bank_profile=True, request_context=rc)

            listed_with_partial = await mem.list_banks(limit=20, offset=0, request_context=rc)
            assert any(b["bank_id"] == "partial-shard-bank" for b in listed_with_partial["banks"])
            assert store.backend_name_for(unwritten_bank) == "pg_bank_sharding:sharded"
            assert store.backend_name_for("partial-shard-bank") == "postgres"
            assert await store.locate_memory(conn=None, fq_table=None, bank_id=None, unit_id=str(uuid.uuid4())) is None
            assert await store.locate_memories(conn=None, fq_table=None, bank_id=None, unit_ids=[str(uuid.uuid4())]) == []
            await mem.delete_bank("partial-shard-bank", fact_type="world", request_context=rc)
            await mem.delete_bank("partial-shard-bank", delete_bank_profile=True, request_context=rc)
            async with backend.acquire() as conn:
                rem_att = await conn.fetchval(
                    "SELECT COUNT(*) FROM public.attachments WHERE bank_id = 'partial-shard-bank'"
                )
                p_backend = await conn.fetchval(
                    "SELECT backend FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = 'partial-shard-bank'"
                )
                assert rem_att == 0 and p_backend == "deleted"
        finally:
            await _cleanup_engine(mem)

    asyncio.run(_run())


def test_e2e_deleted_shared_reuse_tombstone_attachments_and_dim_mismatch_503(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Covers deleted shared-bank reuse (TTL=0 vs TTL>0), tombstone safety, attachments, and dim mismatch 503."""
    from hindsight_api.config import clear_config_cache
    from hindsight_api.engine.embeddings import is_embedding_model_mismatch
    from hindsight_api.engine.memories.base import StoreWriteUnavailable
    from hindsight_api.engine.retain.attachment_store import reclaim_unreferenced_attachments
    from hindsight_api.engine.storage import create_file_storage

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    clear_config_cache()

    async def _run() -> None:
        await asyncio.to_thread(run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384)
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            database_url=pg_db_url,
        )
        rc = RequestContext(internal=True)

        # 0a. Default TTL=0: deleting a 'shared' bank removes its route so recreating under mode=all_new shards it!
        mem_none = await _make_engine(pg_db_url, mode="none", dim=384, ttl=0.0)
        get_memories().set_context(mem_none._ext_ctx)
        try:
            await mem_none.ensure_bank_profile("recreate-ttl0-bank", request_context=rc)
            await mem_none.delete_bank("recreate-ttl0-bank", request_context=rc)
        finally:
            await _cleanup_engine(mem_none)

        # 0b. Opt-in TTL=30: deleting a 'shared' bank keeps its 'shared' route to prevent cross-pod split-brain!
        mem_none_ttl30 = await _make_engine(pg_db_url, mode="none", dim=384, ttl=30.0)
        get_memories().set_context(mem_none_ttl30._ext_ctx)
        try:
            await mem_none_ttl30.ensure_bank_profile("recreate-ttl30-bank", request_context=rc)
            await mem_none_ttl30.delete_bank("recreate-ttl30-bank", request_context=rc)
        finally:
            await _cleanup_engine(mem_none_ttl30)

        mem = await _make_engine(pg_db_url, mode="all_new", dim=384, ttl=0.0)
        get_memories().set_context(mem._ext_ctx)
        try:
            store = get_memories()
            assert isinstance(store, ShardedPostgresMemories)

            await mem.retain_batch_async(
                "recreate-ttl0-bank",
                [{"content": "Deleted shared bank under TTL=0 re-shards cleanly on recreate."}],
                document_id="doc-ttl0",
                request_context=rc,
            )
            await mem.retain_batch_async(
                "recreate-ttl30-bank",
                [{"content": "Deleted shared bank under TTL=30 stays shared on recreate."}],
                document_id="doc-ttl30",
                request_context=rc,
            )
            backend = await mem._get_backend()
            async with backend.acquire() as conn:
                assert await store.is_sharded_on_conn(conn, "public", "recreate-ttl0-bank") is True
                assert await store.is_sharded_on_conn(conn, "public", "recreate-ttl30-bank") is False

            # 1. Deleted sharded bank leaves a 'deleted' tombstone so concurrent bank row creation cannot lock it to 'shared'
            await mem.retain_batch_async(
                "tombstone-bank",
                [{"content": "Initial sharded bank before deletion."}],
                document_id="doc-before-del",
                request_context=rc,
            )
            await mem.delete_bank("tombstone-bank", request_context=rc)

            conn = await asyncpg.connect(pg_db_url)
            try:
                backend_val = await conn.fetchval(
                    "SELECT backend FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = $1",
                    "tombstone-bank",
                )
                assert backend_val == "deleted"
                await conn.execute(
                    'INSERT INTO "public"."banks" (bank_id) VALUES ($1) ON CONFLICT DO NOTHING',
                    "tombstone-bank",
                )
            finally:
                await conn.close()

            await mem.retain_batch_async(
                "tombstone-bank",
                [{"content": "Recreated sharded bank stays sharded despite pre-existing banks row."}],
                document_id="doc-recreated",
                request_context=rc,
            )
            async with backend.acquire() as conn:
                assert await store.is_sharded_on_conn(conn, "public", "tombstone-bank") is True

            # 2. Unreferenced attachment sweep reads <prefix>_documents via read_document_base cleanly
            pool = await asyncpg.create_pool(pg_db_url, min_size=1, max_size=2)
            try:
                file_storage = create_file_storage(storage_type="native", pool_getter=lambda: pool, schema="public")
                await file_storage.store(file_data=b"orphan-bytes", key="public/tombstone-bank/orphan.png")
                async with backend.acquire() as conn:
                    await conn.execute(
                        """
                        INSERT INTO public.attachments
                            (bank_id, document_id, attachment_hash, short_id, media_type, byte_size, storage_key, kind, filename, created_at)
                        VALUES ('tombstone-bank', 'doc-recreated', 'sha256-orph1', 'orph1', 'image/png', 12, 'public/tombstone-bank/orphan.png', 'image', 'orphan.png', '2020-01-01T00:00:00Z'::timestamptz)
                        """
                    )
                    reclaimed = await reclaim_unreferenced_attachments(
                        conn,
                        file_storage,
                        store,
                        "tombstone-bank",
                        created_after=datetime(1970, 1, 1, tzinfo=UTC),
                        created_before=datetime(2025, 1, 1, tzinfo=UTC),
                    )
                    assert reclaimed == 1
            finally:
                await pool.close()
        finally:
            await _cleanup_engine(mem)

        # 3. Populated shard dimension mismatch raises StoreWriteUnavailable (HTTP 503), not raw RuntimeError (500)
        mem_768 = await _make_engine(pg_db_url, mode="all_new", dim=768, ttl=0.0)
        get_memories().set_context(mem_768._ext_ctx)
        try:
            with pytest.raises(StoreWriteUnavailable) as exc_info:
                await mem_768.retain_batch_async(
                    "tombstone-bank",
                    [{"content": "Mismatched dimension write must fail cleanly with 503."}],
                    document_id="doc-503",
                    request_context=rc,
                )
            assert exc_info.value.retry_after == 30
            assert "Cannot resize" in str(exc_info.value)
            assert is_embedding_model_mismatch(exc_info.value)
        finally:
            await _cleanup_engine(mem_768)

    asyncio.run(_run())
