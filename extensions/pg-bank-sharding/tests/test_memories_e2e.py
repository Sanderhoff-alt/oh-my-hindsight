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
from hindsight_api.engine.chunk_ids import build_chunk_id
from hindsight_api.engine.cross_encoder import CrossEncoderModel
from hindsight_api.engine.embeddings import Embeddings
from hindsight_api.engine.memories import PageEntry, get_memories, set_memories
from hindsight_api.engine.memories.base import DeletePredicate, MemoryPatch
from hindsight_api.engine.memory_engine import MemoryEngine
from hindsight_api.engine.query_analyzer import DateparserQueryAnalyzer
from hindsight_api.engine.retain.types import ProcessedFact
from hindsight_api.engine.search.retrieval import set_default_graph_retriever
from hindsight_api.engine.task_backend import SyncTaskBackend
from hindsight_api.engine.transfer import stream_export_bank
from hindsight_api.extensions import DefaultExtensionContext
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
                    bucket = int.from_bytes(hashlib.blake2b(tok.encode("utf-8"), digest_size=4).digest(), "little") % self._dim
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
    ttl: float = 30.0,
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


def test_e2e_legacy_shared_preservation_and_mixed_list_banks(pg_db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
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

        # Phase B: Enable sharding (all_new) on a fresh process/engine; create a new sharded bank
        mem2 = await _make_engine(pg_db_url, mode="all_new")
        try:
            await mem2.retain_batch_async(
                "sharded-bank-1",
                [{"content": "Sharded bank stores Kepler telemetry in Berlin."}],
                document_id="sharded-doc-1",
                request_context=rc,
            )

            store = get_memories()
            assert store.store_owned_for("legacy-bank") is False
            assert store.store_owned_for("sharded-bank-1") is True
            assert store.backend_name_for("legacy-bank") == "postgres"
            assert store.backend_name_for("sharded-bank-1") == "pg_bank_sharding:sharded"

            # Check mixed list_banks aggregates counts and timestamps cleanly
            listed = await mem2.list_banks(request_context=rc)
            by_id = {b["bank_id"]: b for b in listed["banks"]}
            assert "legacy-bank" in by_id and "sharded-bank-1" in by_id
            assert by_id["legacy-bank"]["fact_count"] >= 1
            assert by_id["sharded-bank-1"]["fact_count"] >= 1
            assert by_id["legacy-bank"]["last_write_at"] is not None
            assert by_id["sharded-bank-1"]["last_write_at"] is not None

            # Recall on both banks returns only each bank's facts
            rec_legacy = await mem2.recall_async("legacy-bank", "Zurich", request_context=rc)
            assert any("Zurich" in r.text for r in rec_legacy.results)
            rec_sharded = await mem2.recall_async("sharded-bank-1", "Berlin Kepler", request_context=rc)
            assert any("Berlin" in r.text for r in rec_sharded.results)

            # Backlog gauge counts unconsolidated facts across BOTH shared and sharded tables
            backend = await mem2._get_backend()
            async with backend.acquire() as conn:
                backlog = await store.count_consolidation_backlog(conn=conn, schema="public", per_bank=True)
                assert backlog.get("legacy-bank", 0) >= 1
                assert backlog.get("sharded-bank-1", 0) >= 1

                # Shared public.memory_units MUST contain ONLY legacy-bank, never sharded-bank-1
                leaked = await conn.fetchval(
                    "SELECT COUNT(*) FROM public.memory_units WHERE bank_id = 'sharded-bank-1'"
                )
                assert leaked == 0

                # list_banks_by_write returns empty on mixed tenants so list_banks(limit=...) preserves mixed ordering
                write_page = await store.list_banks_by_write(limit=10)
                assert write_page.banks == []
                mixed_page = await mem2.list_banks(limit=10, offset=0, request_context=rc)
                mixed_ids = [b["bank_id"] for b in mixed_page["banks"]]
                assert mixed_ids[0] == "sharded-bank-1" and "legacy-bank" in mixed_ids
                # idx_mental_models_text_search stays intact because store_owned = False at class level
                mm_idx = await conn.fetchval(
                    "SELECT to_regclass('public.idx_mental_models_text_search')::text"
                )
                assert mm_idx is not None
        finally:
            await _cleanup_engine(mem2)

    asyncio.run(_run())


def test_e2e_sharded_full_lifecycle_recall_consolidation_pages_export_import_drop(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise retain -> 4-arm recall -> consolidation -> pages -> edit/delete -> export/import -> drop."""
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "all_new")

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
            bank_id = "sharded-lifecycle-bank"
            now = datetime.now(UTC)

            # 1. Retain (RetainSession) + Document/Chunk API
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

            doc_rec = await store.get_document_record(bank_id=bank_id, document_id="doc-propulsion", include_text=True)
            assert doc_rec is not None
            assert "Munich" in (doc_rec.get("original_text") or "")
            chunks = await store.list_chunk_texts(bank_id=bank_id, document_id="doc-propulsion")
            assert chunks is not None and len(chunks) >= 1
            listed_docs = await store.list_documents(bank_id=bank_id, limit=10)
            assert listed_docs["total"] == 1

            # 2. 4-arm recall (including temporal window)
            recalled = await mem.recall_async(
                bank_id,
                "Alice propulsion Munich valves",
                question_date=now,
                request_context=rc,
            )
            assert len(recalled.results) >= 1

            # 3. Consolidation (creates observations when consolidated, and keeps public.memory_units empty)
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

            # 3b. set_document_file, tag-clearing re-retain, chunk shrinking, and delta retain (replace_chunk_ids)
            updated_doc = await store.set_document_file(
                bank_id=bank_id,
                document_id="doc-propulsion",
                storage_key=f"tenants/{bank_id}/doc-propulsion.pdf",
                original_name="propulsion.pdf",
                content_type="application/pdf",
            )
            assert updated_doc is True
            file_rec = await store.get_document_record(bank_id=bank_id, document_id="doc-propulsion")
            assert file_rec is not None
            assert file_rec["metadata"].get("file_storage_key") == f"tenants/{bank_id}/doc-propulsion.pdf"

            # Re-retain with RetainSession shrinking 2 chunks -> 1 chunk and clearing tags=[]
            from hindsight_api.config import get_config
            from hindsight_api.engine.memories.base import FactRecord, RetainDocumentPart

            sess1 = await store.begin_retain(bank_id=bank_id, config=get_config())
            emb_chunk = (await mem.embeddings.encode(["Chunk zero rocket fact", "Chunk one thruster fact"]))
            u_c0 = str(uuid.uuid4())
            u_c1 = str(uuid.uuid4())
            await sess1.add(
                RetainDocumentPart(
                    document_id="doc-shrink",
                    document_body="Chunk zero.\n\nChunk one.",
                    content_hash="hash-2chunks",
                    chunk_offset=0,
                    chunk_texts=["Chunk zero.", "Chunk one."],
                    tags=["tag-a", "tag-b"],
                    facts=[
                        FactRecord(
                            unit_id=u_c0,
                            text="Chunk zero rocket fact",
                            fact_type="world",
                            embedding=emb_chunk[0],
                            chunk_id=f"{bank_id}_doc-shrink_0",
                        ),
                        FactRecord(
                            unit_id=u_c1,
                            text="Chunk one thruster fact",
                            fact_type="world",
                            embedding=emb_chunk[1],
                            chunk_id=f"{bank_id}_doc-shrink_1",
                        ),
                    ],
                    replace_chunk_ids=[],
                )
            )
            await sess1.commit()
            assert len(await store.list_chunk_texts(bank_id=bank_id, document_id="doc-shrink") or []) == 2

            # Delta retain targeting only chunk 1 while passing both replace_document_id and replace_chunk_ids
            u_c1_new = str(uuid.uuid4())
            await store.retain(
                bank_id,
                [u_c1_new],
                [
                    FactRecord(
                        unit_id=u_c1_new,
                        text="Chunk one updated thruster fact",
                        fact_type="world",
                        embedding=emb_chunk[1],
                        chunk_id=f"{bank_id}_doc-shrink_1",
                    )
                ],
                document_id="doc-shrink",
                replace_document_id="doc-shrink",
                replace_chunk_ids=[f"{bank_id}_doc-shrink_1"],
            )
            locs_after_delta = await store.locate_memories(
                conn=None, fq_table=None, bank_id=None, unit_ids=[u_c0, u_c1, u_c1_new]
            )
            located_ids = {loc.unit_id for loc in locs_after_delta}
            assert u_c0 in located_ids and u_c1_new in located_ids and u_c1 not in located_ids

            # Full shrink (2 chunks -> 1 chunk) + tags=[] clears tags and drops chunk 1
            sess2 = await store.begin_retain(bank_id=bank_id, config=get_config())
            u_c0_v2 = str(uuid.uuid4())
            await sess2.add(
                RetainDocumentPart(
                    document_id="doc-shrink",
                    document_body="Chunk zero only.",
                    content_hash="hash-1chunk",
                    chunk_offset=0,
                    chunk_texts=["Chunk zero only."],
                    tags=[],
                    facts=[
                        FactRecord(
                            unit_id=u_c0_v2,
                            text="Chunk zero shrunk fact",
                            fact_type="world",
                            embedding=emb_chunk[0],
                            chunk_id=f"{bank_id}_doc-shrink_0",
                        )
                    ],
                    replace_chunk_ids=[],
                )
            )
            await sess2.commit()
            assert len(await store.list_chunk_texts(bank_id=bank_id, document_id="doc-shrink") or []) == 1
            shrink_doc = await store.get_document_record(bank_id=bank_id, document_id="doc-shrink")
            assert shrink_doc is not None and shrink_doc["tags"] == []

            # 4. Pages indexing + search_pages + search_pages_semantic + list_pages
            mm_id = str(uuid.uuid4())
            mm_emb = (await mem.embeddings.encode(["Propulsion overview Munich"]))[0]
            async with backend.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO public.mental_models (id, bank_id, name, source_query, content, tags)
                    VALUES ($1, $2, 'Propulsion Model', 'propulsion overview', 'Alice leads propulsion in Munich.', $3)
                    """,
                    mm_id,
                    bank_id,
                    ["team:propulsion"],
                )
            await store.index_pages(
                bank_id,
                [PageEntry(page_id=mm_id, index_text="Propulsion overview Munich", embedding=mm_emb, tags=["team:propulsion"])],
            )
            hybrid_hits = await store.search_pages(bank_id, embedding=mm_emb, text="Propulsion Munich", limit=5)
            assert any(h.page_id == mm_id for h in hybrid_hits)
            sem_hits = await store.search_pages_semantic(bank_id, embedding=mm_emb, limit=5)
            assert any(h.page_id == mm_id for h in sem_hits)
            assert any(p.page_id == mm_id for p in await store.list_pages(bank_id))

            # 5. Update, Edit (entity_names precedence & exact stats), Invalidate + Restore, bank_id=None lookups
            await store.update_memories(
                bank_id,
                [MemoryPatch(unit_id=flat_ids[0], metadata={"reviewed": "yes"}, proof_count_delta=1)],
            )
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
                entity_ids=["00000000-0000-0000-0000-000000000999"],
                entity_names=["ExactTurbine"],
                exact_entity_names=True,
            )
            scanned = await store.scan_memories(conn=None, fq_table=None, bank_id=bank_id, include_edges=True)
            target_mem = next(m for m in scanned.memories if m.unit_id == flat_ids[0])
            assert target_mem.metadata and target_mem.metadata.get("reviewed") == "yes"
            assert target_mem.text == "Alice redesigned the Munich propulsion manifold."
            assert len(target_mem.entity_ids) == 1  # ExactTurbine superseded bogus entity_ids

            # Invalidate + restore round-trip + bank_id=None locate/chunk/delete checks
            assert await store.invalidate_memory(conn=None, fq_table=None, bank_id=bank_id, unit_id=u_c0_v2, reason="stale")
            assert await store.restore_memory(conn=None, fq_table=None, bank_id=bank_id, unit_id=u_c0_v2) is not None
            chunk_hit = await store.get_chunk_row(
                conn=None, fq_table=None, bank_id=None, chunk_id=f"{bank_id}_doc-shrink_0"
            )
            assert chunk_hit is not None
            loc_hit = await store.locate_memory(conn=None, fq_table=None, bank_id=None, unit_id=u_c0_v2)
            assert loc_hit is not None and loc_hit.bank_id == bank_id
            deleted_owner = await store.delete_memory(conn=None, ops=None, fq_table=None, bank_id=None, unit_id=u_c0_v2)
            assert deleted_owner == u_c0_v2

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
            imported_rec = await mem.recall_async("sharded-imported-bank", "Munich propulsion", request_context=rc)
            assert len(imported_rec.results) >= 1

            # 7. Delete bank -> drops all 8 shard tables & removes route row!
            async with backend.acquire() as conn:
                prefix_before = await conn.fetchval(
                    "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = $1",
                    bank_id,
                )
                assert prefix_before is not None

            await mem.delete_bank(bank_id, delete_bank_profile=True, request_context=rc)

            async with backend.acquire() as conn:
                route_after = await conn.fetchval(
                    "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes "
                    "WHERE tenant_schema = 'public' AND bank_id = $1",
                    bank_id,
                )
                assert route_after is None
                mu_exists = await conn.fetchval("SELECT to_regclass($1)", f'"public"."{prefix_before}_memory_units"')
                assert mu_exists is None
                # Verify targeted delete_where(delete_all=True) deletes ONLY memories and leaves documents intact
                deleted_cnt = await store.delete_where("sharded-imported-bank", DeletePredicate(delete_all=True))
                assert deleted_cnt >= 1
                counts_after = await store.count_memories(conn=conn, fq_table=None, bank_id="sharded-imported-bank")
                assert sum(counts_after.values()) == 0
                docs_after = await store.list_documents(bank_id="sharded-imported-bank", limit=10)
                assert docs_after["total"] >= 1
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
        # Migrate public with default 384-dim + store_owned=False, then test OmhLifecycleBridgeHttpExtension startup
        await asyncio.to_thread(
            run_migrations_for_schemas, pg_db_url, ["public"], embedding_dimension=384, store_owned_memories=False
        )
        # Provision secondary tenant schema too
        raw = await asyncpg.connect(pg_db_url)
        try:
            await raw.execute('CREATE SCHEMA IF NOT EXISTS "tenant_b"')
        finally:
            await raw.close()
        await asyncio.to_thread(
            run_migrations_for_schemas, pg_db_url, ["tenant_b"], embedding_dimension=384, store_owned_memories=False
        )

        # Boot MemoryEngine with 768-dim FakeEmbeddings + ASGI app with OmhLifecycleBridgeHttpExtension
        # so startup hook runs run_migrations_and_sync and reconciles template dimensions.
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
        # Allow OmhLifecycleBridgeHttpExtension startup hook to run extension migration & dimension sync.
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

                # Verify multi-tenant same bank_id ("acme-bank") in public and tenant_b via two independent stores!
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
                        assert peer_store.store_owned_for("acme-bank") is True
                        docs_pub = await peer_store.list_documents(bank_id="acme-bank", limit=10)
                        assert docs_pub["total"] == 1 and docs_pub["items"][0]["id"] == "doc-pub"
                    finally:
                        _current_schema.reset(t_pub_read)

                    t_read = _current_schema.set("tenant_b")
                    try:
                        assert peer_store.store_owned_for("acme-bank") is True
                        docs_b = await peer_store.list_documents(bank_id="acme-bank", limit=10)
                        assert docs_b["total"] == 1 and docs_b["items"][0]["id"] == "doc-tb"
                    finally:
                        _current_schema.reset(t_read)
                finally:
                    await peer_store.shutdown()
        finally:
            await _cleanup_engine(mem)

    asyncio.run(_run())


def test_e2e_regression_put_document_replace_keep_dim_cache_and_list_banks(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Cover chunk-preserve upsert, replace_keep_chunk_ids, engine dim precedence, ensure cache, list_banks_by_write, and ANN log."""
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "all_new")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS", "30")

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
            #    Also verify config fallback when _context is None (e.g. worker without HttpExtension).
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
                fq, route = await store._fq_and_route(bank_id, conn=conn)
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

            # 2) ensure_bank_storage per-bank cache short-circuits repeat calls AND cold shard check skips provision_bank_tables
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

            # 3) put_document must preserve existing memory_units on append/update and clean trailing shrunk chunks
            doc_id = "doc-upsert"
            c0 = build_chunk_id(bank_id, doc_id, 0)
            c1 = build_chunk_id(bank_id, doc_id, 1)
            await store.put_document(
                bank_id=bank_id,
                document_id=doc_id,
                content_hash="h1",
                original_text="chunk0\nchunk1",
                chunk_texts=["chunk0 text", "chunk1 text"],
            )
            e0 = (await mem.embeddings.encode(["Fact in chunk zero"]))[0]
            e1 = (await mem.embeddings.encode(["Fact in chunk one"]))[0]
            res = await store.retain(
                bank_id,
                [str(uuid.uuid4()), str(uuid.uuid4())],
                [
                    ProcessedFact(
                        fact_text="Fact in chunk zero",
                        fact_type="world",
                        embedding=e0,
                        occurred_start=None,
                        occurred_end=None,
                        mentioned_at=None,
                        context="",
                        metadata={},
                        chunk_id=c0,
                    ),
                    ProcessedFact(
                        fact_text="Fact in chunk one",
                        fact_type="world",
                        embedding=e1,
                        occurred_start=None,
                        occurred_end=None,
                        mentioned_at=None,
                        context="",
                        metadata={},
                        chunk_id=c1,
                    ),
                ],
                document_id=doc_id,
            )
            assert len(res["unit_ids"]) == 2

            # Append a 3rd chunk via put_document -> c0/c1 memory_units MUST survive!
            await store.put_document(
                bank_id=bank_id,
                document_id=doc_id,
                content_hash="h2",
                original_text="chunk0\nchunk1\nchunk2",
                chunk_texts=["chunk0 text", "chunk1 text", "chunk2 text"],
            )
            async with backend.acquire() as conn:
                surviving = await conn.fetchval(
                    f"SELECT COUNT(*) FROM {fq('memory_units')} WHERE bank_id = $1 AND document_id = $2",
                    bank_id,
                    doc_id,
                )
                assert int(surviving) == 2

            # 4) replace_keep_chunk_ids keeps c1's newly updated chunk row (`delete_chunks=False`)
            await store.retain(
                bank_id,
                [str(uuid.uuid4())],
                [
                    ProcessedFact(
                        fact_text="Updated fact in chunk one",
                        fact_type="world",
                        embedding=e1,
                        occurred_start=None,
                        occurred_end=None,
                        mentioned_at=None,
                        context="",
                        metadata={},
                        chunk_id=c1,
                    )
                ],
                document_id=doc_id,
                replace_keep_chunk_ids=[c0],
            )
            async with backend.acquire() as conn:
                texts = await conn.fetch(
                    f"SELECT text, chunk_id FROM {fq('memory_units')} WHERE bank_id = $1 AND document_id = $2 ORDER BY text",
                    bank_id,
                    doc_id,
                )
                assert [(r["text"], r["chunk_id"]) for r in texts] == [
                    ("Fact in chunk zero", c0),
                    ("Updated fact in chunk one", c1),
                ]

            # Shrinking chunk_texts via put_document cleanly removes trailing chunks (>= len) and their units
            await store.put_document(
                bank_id=bank_id,
                document_id=doc_id,
                content_hash="h3",
                original_text="chunk0",
                chunk_texts=["chunk0 text"],
            )
            async with backend.acquire() as conn:
                chunk_cnt = await conn.fetchval(
                    f"SELECT COUNT(*) FROM {fq('chunks')} WHERE bank_id = $1 AND document_id = $2",
                    bank_id,
                    doc_id,
                )
                unit_cnt = await conn.fetchval(
                    f"SELECT COUNT(*) FROM {fq('memory_units')} WHERE bank_id = $1 AND document_id = $2",
                    bank_id,
                    doc_id,
                )
                assert int(chunk_cnt) == 1 and int(unit_cnt) == 1

            # 5) list_banks_by_write includes unwritten sharded banks and last_write_at_many returns written banks
            page = await store.list_banks_by_write(limit=10)
            listed_ids = {entry.bank_id for entry in page.banks}
            assert {bank_id, unwritten_bank}.issubset(listed_ids)
            write_times = await store.last_write_at_many(bank_ids=[bank_id, unwritten_bank])
            assert bank_id in write_times and unwritten_bank not in write_times

            # 6) Semantic ANN link computation failure logs warning instead of silently swallowing
            from pg_bank_sharding import _pg_sharded

            async def _boom(*args, **kwargs):
                raise RuntimeError("simulated ann failure")

            monkeypatch.setattr(_pg_sharded.links, "compute_semantic_links_ann", _boom)
            with caplog.at_level("WARNING"):
                await store.retain(
                    bank_id,
                    [str(uuid.uuid4())],
                    [
                        ProcessedFact(
                            fact_text="Log check fact",
                            fact_type="world",
                            embedding=e0,
                            occurred_start=None,
                            occurred_end=None,
                            mentioned_at=None,
                            context="",
                            metadata={},
                            chunk_id=c0,
                        )
                    ],
                    document_id=doc_id,
                )
            assert any("Failed to precompute sharded semantic ANN links" in rec.message for rec in caplog.records)
        finally:
            await _cleanup_engine(mem)

    asyncio.run(_run())


def test_e2e_review_round2_regressions(pg_db_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Covers deleted shared-bank re-creation, dim mismatch 503, commit chunk shrink cleanup, and batched stats/listing."""
    from hindsight_api.config import clear_config_cache
    from hindsight_api.engine.memories.base import StoreWriteUnavailable

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_RETAIN_CHUNK_SIZE", "120")
    monkeypatch.setenv("HINDSIGHT_API_RETAIN_MAX_COMPLETION_TOKENS", "500")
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

        # 0. Phase-1 Choice B: deleted 'shared' route stays 'shared' on same-id recreation (no cross-worker split-brain)
        mem_none = await _make_engine(pg_db_url, mode="none", dim=384)
        get_memories().set_context(mem_none._ext_ctx)
        try:
            await mem_none.ensure_bank_profile("recreate-shared-bank", request_context=rc)
            assert get_memories().store_owned_for("recreate-shared-bank") is False
            await mem_none.delete_bank("recreate-shared-bank", request_context=rc)
        finally:
            await _cleanup_engine(mem_none)

        # 1. Deleted sharded bank leaves a 'deleted' tombstone so concurrent bank row creation cannot lock it to 'shared'
        mem = await _make_engine(pg_db_url, mode="all_new", dim=384)
        get_memories().set_context(mem._ext_ctx)
        try:
            await mem.retain_batch_async(
                "recreate-shared-bank",
                [{"content": "Deleted shared bank recreated in Phase 1 remains safely routed to shared."}],
                document_id="doc-recreate-shared",
                request_context=rc,
            )
            assert get_memories().store_owned_for("recreate-shared-bank") is False

            await mem.retain_batch_async(
                "tombstone-bank",
                [{"content": "Initial sharded bank before deletion."}],
                document_id="doc-before-del",
                request_context=rc,
            )
            store = get_memories()
            assert store.store_owned_for("tombstone-bank") is True
            await mem.delete_bank("tombstone-bank", request_context=rc)

            # Simulate a stale worker inserting into `public.banks` while cache hadn't noticed deletion yet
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

            # Recreating/writing must allocate a fresh shard rather than pinning tombstone-bank to 'shared'
            store._ensured_banks.clear()
            await mem.retain_batch_async(
                "tombstone-bank",
                [{"content": "Recreated sharded bank stays sharded despite pre-existing banks row."}],
                document_id="doc-recreated",
                request_context=rc,
            )
            assert store.store_owned_for("tombstone-bank") is True

            # Verify direct store.retain() succeeds on a 1-connection pool without self-deadlocking
            from hindsight_api.engine.db.postgresql import PostgreSQLBackend
            from hindsight_api.engine.retain.types import ProcessedFact

            pool1 = PostgreSQLBackend()
            await pool1.initialize(pg_db_url, min_size=1, max_size=1, statement_cache_size=0)
            prev_backend = store._core_backend
            prev_owns = store._owns_core_backend
            store._core_backend = pool1
            store._owns_core_backend = False
            try:
                direct_res = await store.retain(
                    "tombstone-bank",
                    [str(uuid.uuid4())],
                    [
                        ProcessedFact(
                            fact_text="Single-pool retain without nested ann_conn deadlock.",
                            fact_type="world",
                            embedding=[0.01] * 384,
                            occurred_start=None,
                            occurred_end=None,
                            mentioned_at=None,
                            context="",
                            metadata={},
                        )
                    ],
                    document_id="doc-recreated",
                )
                assert len(direct_res["unit_ids"]) == 1
            finally:
                store._core_backend = prev_backend
                store._owns_core_backend = prev_owns
                await pool1.shutdown()

            # 2. Shrinking chunk count on commit() deletes stale chunks via _delete_units_for_chunks cleanly
            long_text = " ".join(f"Paragraph sentence number {i} discusses distinct orbital telemetry." for i in range(25))
            await mem.retain_batch_async(
                "shrink-bank",
                [{"content": long_text}],
                document_id="doc-shrink",
                request_context=rc,
            )
            shrink_prefix = store._route_store.get_route_sync("public", "shrink-bank").table_prefix
            assert shrink_prefix is not None
            conn = await asyncpg.connect(pg_db_url)
            try:
                initial_chunks = await conn.fetchval(
                    f'SELECT COUNT(*) FROM "public"."{shrink_prefix}_chunks" WHERE document_id = $1',
                    "doc-shrink",
                )
                assert int(initial_chunks or 0) >= 2
            finally:
                await conn.close()

            await mem.retain_batch_async(
                "shrink-bank",
                [{"content": "Single brief line after replace."}],
                document_id="doc-shrink",
                request_context=rc,
            )
            conn = await asyncpg.connect(pg_db_url)
            try:
                final_chunks = await conn.fetchval(
                    f'SELECT COUNT(*) FROM "public"."{shrink_prefix}_chunks" WHERE document_id = $1',
                    "doc-shrink",
                )
                orphan_units = await conn.fetchval(
                    f'SELECT COUNT(*) FROM "public"."{shrink_prefix}_memory_units" u '
                    f'WHERE u.document_id = $1 AND u.chunk_id IS NOT NULL '
                    f'AND NOT EXISTS (SELECT 1 FROM "public"."{shrink_prefix}_chunks" c WHERE c.chunk_id = u.chunk_id)',
                    "doc-shrink",
                )
                assert int(final_chunks or 0) == 1
                assert int(orphan_units or 0) == 0
            finally:
                await conn.close()

            # 2b. Re-ingesting/appending preserves file metadata AND attachment_filenames via put_document & RetainSession
            from hindsight_api.engine.memories.base import (
                RetainDocumentPart,
                document_attachment_filenames,
                document_record_metadata,
            )

            await store.put_document(
                bank_id="tombstone-bank",
                document_id="doc-file-meta",
                content_hash="hash-file-1",
                original_text="Initial upload body.",
                chunk_texts=["Initial upload body."],
                metadata={
                    **document_record_metadata({"context": "upload-ctx"}, {"att1": "diagram.png"}),
                    "file_storage_key": "files/upload.pdf",
                },
                file_original_name="report.pdf",
                file_content_type="application/pdf",
            )
            await store.put_document(
                bank_id="tombstone-bank",
                document_id="doc-file-meta",
                content_hash="hash-file-2",
                original_text="Appended upload body.",
                chunk_texts=["Appended upload body."],
                metadata=document_record_metadata({"context": "upload-ctx"}, {"att1": "diagram.png"}),
                file_original_name="",
                file_content_type="",
            )
            preserved_doc = await store.get_document_record(bank_id="tombstone-bank", document_id="doc-file-meta")
            assert preserved_doc is not None
            assert preserved_doc["file_storage_key"] == "files/upload.pdf"
            assert preserved_doc["file_original_name"] == "report.pdf"
            assert preserved_doc["file_content_type"] == "application/pdf"
            assert document_attachment_filenames(preserved_doc) == {"att1": "diagram.png"}
            assert "__omh_attachment_filenames" not in str(preserved_doc.get("retain_params") or "")

            from hindsight_api.config import get_config

            sess = await store.begin_retain(bank_id="tombstone-bank", config=get_config())
            await sess.add(
                RetainDocumentPart(
                    document_id="doc-sess-att",
                    document_body="Session attachment doc.",
                    content_hash="hash-sess-1",
                    chunk_offset=0,
                    chunk_texts=["Session attachment doc."],
                    metadata=document_record_metadata(None, {"att2": "chart.webp"}),
                )
            )
            await sess.commit()
            sess_doc = await store.get_document_record(bank_id="tombstone-bank", document_id="doc-sess-att")
            assert sess_doc is not None
            assert sess_doc["retain_params"] is None
            assert document_attachment_filenames(sess_doc) == {"att2": "chart.webp"}
        finally:
            await _cleanup_engine(mem)

        # 3. Populated shard dimension mismatch raises StoreWriteUnavailable (HTTP 503), not raw RuntimeError (500)
        mem_768 = await _make_engine(pg_db_url, mode="all_new", dim=768)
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
        finally:
            await _cleanup_engine(mem_768)

    asyncio.run(_run())
