"""End-to-end real PostgreSQL tests for ShardedPostgresMemories + MemoryEngine."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from _omh_sharding_conftest import (
    ensure_sharded_bank,
    managed_engine,
    migrate_core_and_ext,
    native_file_storage,
    pg_conn,
    route_backend,
    route_prefix,
)
from hindsight_api.api.http import create_app
from hindsight_api.config import clear_config_cache
from hindsight_api.engine import vector_index_health
from hindsight_api.engine.embeddings import is_embedding_model_mismatch
from hindsight_api.engine.maintenance import MaintenanceLoop
from hindsight_api.engine.memories import get_memories, sql_memories
from hindsight_api.engine.memories.base import StoreWriteUnavailable
from hindsight_api.engine.memories.postgres import PostgresMemories
from hindsight_api.engine.retain.attachment_store import reclaim_unreferenced_attachments
from hindsight_api.engine.retain.bank_utils import _bank_rows
from hindsight_api.engine.transfer import stream_export_bank
from hindsight_api.extensions import DefaultExtensionContext, OperationValidationError
from hindsight_api.extensions.tenant import Tenant, TenantContext, TenantExtension
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_api.models import RequestContext
from hindsight_api.schema_context import _current_schema, get_current_schema
from hindsight_ext_composite.lifecycle import OmhLifecycleBridgeHttpExtension

import pg_bank_sharding.memories as mem_mod
from pg_bank_sharding.ddl import drop_bank_tables, get_column_vector_dimension
from pg_bank_sharding.manifest import MANIFEST
from pg_bank_sharding.memories import ShardedPostgresMemories


async def test_e2e_legacy_shared_preservation_and_mixed_list_banks(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)
    rc = RequestContext(internal=True)

    async with managed_engine(pg_db_url, mode="none") as mem:
        await mem.retain_batch_async(
            "legacy-bank", [{"content": "Legacy bank uses shared orbital storage in Zurich."}], document_id="legacy-doc-1", request_context=rc
        )

    async with managed_engine(pg_db_url, mode="none", bind_context=False) as mem2:
        await ensure_sharded_bank(mem2, "sharded-bank-1")
        await mem2.retain_batch_async(
            "sharded-bank-1", [{"content": "Sharded bank stores Kepler telemetry in Berlin."}], document_id="sharded-doc-1", request_context=rc
        )
        store = get_memories()
        assert isinstance(store, PostgresMemories) and isinstance(store, ShardedPostgresMemories) and sql_memories() is store
        assert not store.store_owned and not store.store_owned_for("legacy-bank") and not store.store_owned_for("sharded-bank-1")

        by_id = {b["bank_id"]: b for b in (await mem2.list_banks(request_context=rc))["banks"]}
        assert by_id["legacy-bank"]["fact_count"] >= 1 and by_id["legacy-bank"]["last_write_at"] is not None
        assert by_id["sharded-bank-1"]["fact_count"] >= 1 and by_id["sharded-bank-1"]["last_write_at"] is not None
        assert by_id["sharded-bank-1"]["last_document_at"] is not None
        assert store.backend_name_for("legacy-bank") == "postgres"
        assert store.backend_name_for("sharded-bank-1") == "pg_bank_sharding:sharded"

        assert any("Zurich" in r.text for r in (await mem2.recall_async("legacy-bank", "Zurich", request_context=rc)).results)
        assert any("Berlin" in r.text for r in (await mem2.recall_async("sharded-bank-1", "Berlin Kepler", request_context=rc)).results)

        async with (await mem2._get_backend()).acquire() as conn:
            backlog = await store.count_consolidation_backlog(conn=conn, schema="public", per_bank=True)
            assert backlog.get("legacy-bank", 0) >= 1 and backlog.get("sharded-bank-1", 0) >= 1
            assert await conn.fetchval("SELECT COUNT(*) FROM public.memory_units WHERE bank_id = 'sharded-bank-1'") == 0

            sharded_plan = await vector_index_health.plan_bank_vector_indexes(conn, "public", "sharded-bank-1")
            assert sharded_plan.to_build == [] and sharded_plan.to_drop == []
            assert (await vector_index_health.reconcile_bank_vector_indexes(
                conn, "public", "sharded-bank-1", "USING hnsw (embedding vector_cosine_ops)"
            )).created == 0
            assert int(await conn.fetchval(
                "SELECT COUNT(*) FROM pg_indexes WHERE schemaname = 'public' AND tablename = 'memory_units' AND indexdef LIKE '%sharded-bank-1%'"
            ) or 0) == 0

            mixed_ids = [b["bank_id"] for b in (await mem2.list_banks(limit=10, offset=0, request_context=rc))["banks"]]
            assert mixed_ids[0] == "sharded-bank-1" and "legacy-bank" in mixed_ids
            assert await conn.fetchval("SELECT to_regclass('public.idx_mental_models_text_search')::text") is not None


async def test_e2e_sharded_full_lifecycle_delta_retain_consolidation_pages_export_import_drop(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_RETAIN_CHUNK_SIZE", "120")
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384, store_owned=False)
    rc = RequestContext(internal=True)

    async with managed_engine(pg_db_url, mode="none") as mem:
        store = get_memories()
        assert isinstance(store, ShardedPostgresMemories)
        bank_id, now = "sharded-lifecycle-bank", datetime.now(UTC)
        await ensure_sharded_bank(mem, bank_id)

        unit_batches = await mem.retain_batch_async(
            bank_id,
            [
                {"content": "Alice designed the propulsion manifold in Munich.", "context": "engineering", "entities": [{"text": "Alice"}, {"text": "Munich"}]},
                {"content": "Alice validated cryogenic valves for Mars transit.", "context": "testing", "entities": [{"text": "Alice"}]},
            ],
            document_id="doc-propulsion", document_tags=["team:propulsion"], request_context=rc,
        )
        flat_ids = [uid for batch in unit_batches for uid in batch]
        assert len(flat_ids) >= 2
        doc_rec = await mem.get_document(document_id="doc-propulsion", bank_id=bank_id, request_context=rc)
        assert doc_rec is not None and "Munich" in (doc_rec.get("original_text") or "")
        assert (await mem.list_documents(bank_id, limit=10, offset=0, request_context=rc))["total"] == 1
        assert len((await mem.recall_async(bank_id, "Alice propulsion Munich valves", question_date=now, request_context=rc)).results) >= 1

        assert await mem.run_consolidation(bank_id, request_context=rc) is not None
        backend = await mem._get_backend()
        async with backend.acquire() as conn:
            assert await conn.fetchval("SELECT COUNT(*) FROM public.memory_units WHERE bank_id = $1", bank_id) == 0
            assert (await store.count_memories(conn=conn, fq_table=None, bank_id=bank_id)).get("observation", 0) >= 1
            assert await store.record_consolidation_outage(
                conn=conn, fq_table=None, bank_id=bank_id, unit_id=flat_ids[0], now=now, min_interval=timedelta(minutes=5)
            ) == 1
            assert await store.record_consolidation_outage(
                conn=conn, fq_table=None, bank_id=bank_id, unit_id=flat_ids[0], now=now + timedelta(minutes=1), min_interval=timedelta(minutes=5)
            ) == 1
            assert await store.record_consolidation_outage(
                conn=conn, fq_table=None, bank_id=bank_id, unit_id=flat_ids[0], now=now + timedelta(minutes=6), min_interval=timedelta(minutes=5)
            ) == 2

        summary = await mem.get_stats_summary(
            bank_id, start=now - timedelta(days=1), end=now + timedelta(days=1), request_context=rc
        )
        assert summary.aggregates.documents == 1 and summary.aggregates.first_memory is not None
        assert summary.aggregates.strongest_observation is not None
        assert any(e.name == "Alice" for e in (summary.aggregates.entities or []))

        assert await store.record_document_file(
            backend=backend, fq_table=None, bank_id=bank_id, document_id="doc-propulsion",
            storage_key=f"tenants/{bank_id}/doc-propulsion.pdf", original_name="propulsion.pdf", content_type="application/pdf",
        ) is True
        async with backend.acquire() as conn:
            doc_base = await store.read_document_base(conn=conn, fq_table=None, bank_id=bank_id, document_id="doc-propulsion")
            assert doc_base is not None and "Munich" in (doc_base.original_text or "")
            file_keys = await store.admin_bank_file_keys(conn=conn, schema="public", bank_id=bank_id, prefix=f"tenants/{bank_id}/")
            assert [(r["table_name"], r["key"]) for r in file_keys] == [("documents", f"tenants/{bank_id}/doc-propulsion.pdf")]
            doc_with_counts = await store.get_document_with_counts(conn=conn, ops=backend.ops, fq_table=None, bank_id=bank_id, document_id="doc-propulsion")
            assert doc_with_counts is not None and doc_with_counts["unit_count"] >= 2

        para_0 = "Paragraph zero covers stable orbital telemetry calibration in Munich for stage one rockets."
        para_1 = "Paragraph one covers initial thruster gimbal actuators tested in Stuttgart."
        para_1_v2 = "Paragraph one covers upgraded thruster gimbal actuators flight-qualified in Bremen."
        await mem.retain_batch_async(bank_id, [{"content": f"{para_0}\n\n{para_1}"}], document_id="doc-delta", document_tags=["tag-a", "tag-b"], request_context=rc)
        chunks_before = await store.list_document_chunks(backend=backend, fq_table=None, bank_id=bank_id, document_id="doc-delta", limit=20, offset=0)
        assert chunks_before is not None and chunks_before["total"] >= 2

        await mem.retain_batch_async(bank_id, [{"content": f"{para_0}\n\n{para_1_v2}"}], document_id="doc-delta", document_tags=["tag-a"], request_context=rc)
        shrunk_uid = (await mem.retain_batch_async(bank_id, [{"content": "Single brief line after shrink."}], document_id="doc-delta", document_tags=[], request_context=rc))[0][0]
        chunks_after = await store.list_document_chunks(backend=backend, fq_table=None, bank_id=bank_id, document_id="doc-delta", limit=20, offset=0)
        assert chunks_after is not None and chunks_after["total"] == 1
        shrunk_doc = await mem.get_document(document_id="doc-delta", bank_id=bank_id, request_context=rc)
        assert shrunk_doc is not None and shrunk_doc["tags"] == []

        mm = await mem.create_mental_model(
            bank_id, name="Propulsion Model", source_query="propulsion overview",
            content="Alice leads propulsion manifold engineering in Munich.", tags=["team:propulsion"], request_context=rc,
        )
        assert mm["id"] and any((i["id"] if isinstance(i, dict) else i.id) == mm["id"] for i in (await mem.list_mental_models(bank_id, request_context=rc)).items)
        assert (await mem.reflect_async(bank_id, "Who leads propulsion in Munich?", request_context=rc)).text is not None

        await store.apply_edit(
            conn=None, fq_table=None, bank_id=bank_id, unit_id=flat_ids[0],
            text="Alice redesigned the Munich propulsion manifold.", context="engineering-v2", fact_type="experience",
            occurred_start=None, occurred_end=None, event_date=now, mentioned_at=now, entity_ids=None,
        )
        scanned = await store.scan_memories(conn=None, fq_table=None, bank_id=bank_id, include_edges=False)
        assert next(m for m in scanned.memories if m.unit_id == flat_ids[0]).text == "Alice redesigned the Munich propulsion manifold."

        assert await store.invalidate_memory(conn=None, fq_table=None, bank_id=bank_id, unit_id=shrunk_uid, reason="stale")
        assert await store.restore_memory(conn=None, fq_table=None, bank_id=bank_id, unit_id=shrunk_uid) is not None
        assert await store.get_chunk_row(conn=None, fq_table=None, bank_id=None, chunk_id=chunks_after["items"][0]["chunk_id"]) is not None
        loc_hit = await store.locate_memory(conn=None, fq_table=None, bank_id=None, unit_id=shrunk_uid)
        assert loc_hit is not None and loc_hit.bank_id == bank_id
        assert {loc.unit_id for loc in await store.locate_memories(conn=None, fq_table=None, bank_id=None, unit_ids=[shrunk_uid, flat_ids[0]])} == {shrunk_uid, flat_ids[0]}
        assert await store.delete_memory(conn=None, ops=None, fq_table=None, bank_id=None, unit_id=shrunk_uid) == shrunk_uid

        chunks_out = bytearray()
        async for chunk in stream_export_bank(backend, bank_id, memories=store):
            chunks_out.extend(chunk)
        await ensure_sharded_bank(mem, "sharded-imported-bank")
        imported = await mem.import_bank_async(bytes(chunks_out), rc, target_bank_id="sharded-imported-bank")
        assert imported.bank_id == "sharded-imported-bank"
        assert len((await mem.recall_async("sharded-imported-bank", "Munich propulsion", request_context=rc)).results) >= 1

        async with backend.acquire() as conn:
            prefix_before = await route_prefix(conn, bank_id)
            imported_prefix = await route_prefix(conn, "sharded-imported-bank")
            assert prefix_before is not None and imported_prefix is not None

        await mem.delete_bank("sharded-imported-bank", delete_bank_profile=False, request_context=rc)
        async with backend.acquire() as conn:
            assert sum((await store.count_memories(conn=conn, fq_table=None, bank_id="sharded-imported-bank")).values()) == 0
            assert await conn.fetchval("SELECT to_regclass($1)", f'"public"."{imported_prefix}_memory_units"') is not None

        await mem.delete_bank(bank_id, delete_bank_profile=True, request_context=rc)
        async with backend.acquire() as conn:
            route_after = await conn.fetchrow(
                "SELECT backend, table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes WHERE tenant_schema = 'public' AND bank_id = $1", bank_id
            )
            assert route_after is not None and route_after["backend"] == "deleted" and route_after["table_prefix"] is None
            assert await conn.fetchval("SELECT to_regclass($1)", f'"public"."{prefix_before}_memory_units"') is None


async def test_e2e_768_dim_multitenant_dual_instance_and_asgi_startup(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_MEMORIES_EXTENSION", "pg_bank_sharding:ShardedPostgresMemories")
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "pg-bank-sharding")

    async with pg_conn(pg_db_url) as raw:
        await raw.execute('CREATE SCHEMA IF NOT EXISTS "tenant_b"')
    await asyncio.to_thread(
        run_migrations_for_schemas, pg_db_url, ["public", "tenant_b"], embedding_dimension=384, store_owned_memories=False
    )

    class _TwoTenantExtension(TenantExtension):
        async def authenticate(self, context: RequestContext) -> TenantContext:
            del context
            return TenantContext(schema_name=get_current_schema())

        async def list_tenants(self) -> list[Tenant]:
            return [Tenant(schema="public"), Tenant(schema="tenant_b")]

    async with managed_engine(pg_db_url, dim=768, mode="none", tenant_extension=_TwoTenantExtension({})) as mem:
        mem._run_migrations = True
        ext = OmhLifecycleBridgeHttpExtension({}, manifests={"pg-bank-sharding": MANIFEST})
        ext.set_context(DefaultExtensionContext(database_url=pg_db_url, memory_engine=mem))
        app = create_app(mem, initialize_memory=False, http_extension=ext)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                assert (await client.get("/health")).status_code == 200

            rc = RequestContext(internal=True)
            for schema_name, content, doc_id in (
                ("public", "Public tenant rocket nozzle milestone.", "doc-pub"),
                ("tenant_b", "Tenant B submarine sonar milestone.", "doc-tb"),
            ):
                tok = _current_schema.set(schema_name)
                try:
                    await ensure_sharded_bank(mem, "acme-bank", schema=schema_name)
                    await mem.retain_batch_async("acme-bank", [{"content": content}], document_id=doc_id, request_context=rc)
                finally:
                    _current_schema.reset(tok)

            peer_store = ShardedPostgresMemories()
            try:
                for schema_name, expected_doc in (("public", "doc-pub"), ("tenant_b", "doc-tb")):
                    tok = _current_schema.set(schema_name)
                    try:
                        docs = await peer_store.list_documents_page(
                            backend=None, fq_table=None, bank_id="acme-bank", search_query=None, tags=None,
                            tags_match="any_strict", tag_groups=None, time_field=None, start_date=None, end_date=None, limit=10, offset=0,
                        )
                        assert docs["total"] == 1 and docs["items"][0]["id"] == expected_doc
                    finally:
                        _current_schema.reset(tok)
            finally:
                await peer_store.shutdown()


async def test_e2e_dim_precedence_ensure_cache_list_banks_by_write_and_consolidation_reconcile(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384, store_owned=False)
    rc = RequestContext(internal=True)

    async with managed_engine(pg_db_url, dim=768, mode="none") as mem:
        store = get_memories()
        assert isinstance(store, ShardedPostgresMemories)
        bank_id, unwritten_bank = "reg-bank-written", "reg-bank-unwritten"
        await ensure_sharded_bank(mem, bank_id)
        await ensure_sharded_bank(mem, unwritten_bank)
        await mem.ensure_bank_profile(bank_id, request_context=rc)
        await mem.ensure_bank_profile(unwritten_bank, request_context=rc)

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
            assert await get_column_vector_dimension(conn, "public", f"{route.table_prefix}_memory_units") == 768

        provision_calls = 0
        orig_prov = mem_mod.provision_bank_tables

        async def _counting_prov(*args, **kwargs):
            nonlocal provision_calls
            provision_calls += 1
            return await orig_prov(*args, **kwargs)

        monkeypatch.setattr(mem_mod, "provision_bank_tables", _counting_prov)
        await store.ensure_bank_storage(bank_id)
        await store.ensure_bank_storage(bank_id)
        assert provision_calls == 0
        monkeypatch.undo()

        await mem.retain_batch_async(
            bank_id, [{"content": "Fact written to sharded bank for write ordering and reconcile."}], document_id="doc-written", request_context=rc
        )
        paged = await mem.list_banks(limit=10, offset=0, request_context=rc)
        paged_ids = [b["bank_id"] for b in paged["banks"]]
        assert paged_ids[0] == bank_id and unwritten_bank in paged_ids
        paged_by_id = {b["bank_id"]: b for b in paged["banks"]}
        assert paged_by_id[bank_id]["fact_count"] >= 1 and paged_by_id[unwritten_bank]["fact_count"] == 0
        page_rows = await _bank_rows(backend, [bank_id, unwritten_bank])
        assert len(page_rows) == 2 and page_rows[0]["last_write_at"] is not None

        await mem.update_bank_config(bank_id, {"enable_auto_consolidation": True}, request_context=rc)
        await MaintenanceLoop(mem)._run_reconcile()
        async with backend.acquire() as conn:
            assert (await store.count_memories(conn=conn, fq_table=None, bank_id=bank_id)).get("observation", 0) >= 1

        gone_bank = "gone-shard-bank"
        await ensure_sharded_bank(mem, gone_bank)
        await mem.retain_batch_async(
            gone_bank, [{"content": "Ephemeral sharded fact deleted by peer replica."}], document_id="doc-gone", request_context=rc
        )
        await mem.get_bank_profile(gone_bank, request_context=rc)
        gone_route = await store._resolve_route(gone_bank, schema="public")
        assert gone_route is not None and gone_route.table_prefix is not None

        async def _peer_delete_sharded(bank: str, *prefixes: str | None) -> None:
            async with pg_conn(pg_db_url) as pconn:
                for pfx in prefixes:
                    if pfx:
                        await drop_bank_tables(pconn, "public", pfx)
                await pconn.execute('DELETE FROM "public"."banks" WHERE bank_id = $1', bank)
                await pconn.execute(
                    "UPDATE _omh_pg_bank_sharding.bank_storage_routes SET backend = 'deleted', table_prefix = NULL WHERE tenant_schema = 'public' AND bank_id = $1",
                    bank,
                )

        await _peer_delete_sharded(gone_bank, gone_route.table_prefix)
        async with pg_conn(pg_db_url) as peer_conn:
            await peer_conn.execute('INSERT INTO "public"."banks" (bank_id) VALUES ($1)', "partial-shard-bank")
            await peer_conn.execute(
                "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, bank_id, backend, table_prefix) VALUES ('public', 'partial-shard-bank', 'sharded', 'bank_deadbeef')"
            )
            await peer_conn.execute(
                "INSERT INTO public.attachments (bank_id, document_id, attachment_hash, short_id, media_type, byte_size, storage_key, kind, filename) "
                "VALUES ('partial-shard-bank', 'doc-p', 'h1', 's1', 'text/plain', 4, 'tenants/partial-shard-bank/a.txt', 'file', 'a.txt')"
            )

        with pytest.raises(OperationValidationError) as gone_doc_exc:
            await mem.list_documents(gone_bank, limit=10, offset=0, request_context=rc)
        assert gone_doc_exc.value.status_code == 404

        await mem.ensure_bank_profile(gone_bank, request_context=rc)
        new_r = await store._resolve_route(gone_bank, schema="public", use_cache=False)
        await _peer_delete_sharded(gone_bank, gone_route.table_prefix, new_r.table_prefix if new_r else None)
        with pytest.raises(OperationValidationError) as gone_rec_exc:
            await mem.recall_async(gone_bank, "Ephemeral", request_context=rc)
        assert gone_rec_exc.value.status_code == 404

        await mem.delete_bank(gone_bank, delete_bank_profile=True, request_context=rc)

        assert any(b["bank_id"] == "partial-shard-bank" for b in (await mem.list_banks(limit=20, offset=0, request_context=rc))["banks"])
        assert store.backend_name_for(unwritten_bank) == "pg_bank_sharding:sharded"
        assert store.backend_name_for("partial-shard-bank") == "postgres"
        assert await store.locate_memory(conn=None, fq_table=None, bank_id=None, unit_id=str(uuid.uuid4())) is None
        assert await store.locate_memories(conn=None, fq_table=None, bank_id=None, unit_ids=[str(uuid.uuid4())]) == []
        await mem.delete_bank("partial-shard-bank", fact_type="world", request_context=rc)
        await mem.delete_bank("partial-shard-bank", delete_bank_profile=True, request_context=rc)
        async with backend.acquire() as conn:
            assert await conn.fetchval("SELECT COUNT(*) FROM public.attachments WHERE bank_id = 'partial-shard-bank'") == 0
            assert await route_backend(conn, "partial-shard-bank") == "deleted"


async def test_e2e_deleted_shared_reuse_tombstone_attachments_and_dim_mismatch_503(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    await migrate_core_and_ext(pg_db_url, ["public"], dim=384)
    rc = RequestContext(internal=True)

    async with managed_engine(pg_db_url, mode="none", dim=384) as mem_none:
        await mem_none.ensure_bank_profile("recreate-shared-bank", request_context=rc)
        await mem_none.delete_bank("recreate-shared-bank", request_context=rc)

    monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", "1")
    async with managed_engine(pg_db_url, mode="auto", dim=384) as mem:
        store = get_memories()
        assert isinstance(store, ShardedPostgresMemories)
        # Seed pool 0 to cap=1 so subsequent new/revived banks roll over into pool_0001
        await mem.retain_batch_async("pool0-seed-bank", [{"content": "Occupies native pool 0."}], document_id="doc-seed", request_context=rc)

        # Deleted shared bank is admitted cleanly into rollover pool_0001 on recreate
        await mem.retain_batch_async("recreate-shared-bank", [{"content": "Deleted shared bank re-admits cleanly on recreate."}], document_id="doc-recreate", request_context=rc)
        backend = await mem._get_backend()
        async with backend.acquire() as conn:
            assert await route_backend(conn, "recreate-shared-bank") == "pooled"

        # Dedicated shard deleted -> tombstone 'deleted' -> pre-existing banks row still revives into active pool
        await ensure_sharded_bank(mem, "tombstone-bank")
        await mem.retain_batch_async("tombstone-bank", [{"content": "Initial sharded bank before deletion."}], document_id="doc-before-del", request_context=rc)
        await mem.delete_bank("tombstone-bank", request_context=rc)
        async with pg_conn(pg_db_url) as conn:
            assert await route_backend(conn, "tombstone-bank") == "deleted"
            await conn.execute('INSERT INTO "public"."banks" (bank_id) VALUES ($1) ON CONFLICT DO NOTHING', "tombstone-bank")

        await mem.retain_batch_async("tombstone-bank", [{"content": "Recreated bank revives past tombstone despite pre-existing banks row."}], document_id="doc-recreated", request_context=rc)
        async with backend.acquire() as conn:
            assert await route_backend(conn, "tombstone-bank") == "pooled"

        # Dedicated shard attachment reclaim & 503 dimension mismatch
        await ensure_sharded_bank(mem, "mismatch-shard-bank")
        await mem.retain_batch_async("mismatch-shard-bank", [{"content": "Dedicated shard for attachment reclaim and 503 check."}], document_id="doc-mismatch", request_context=rc)
        async with native_file_storage(pg_db_url) as file_storage:
            await file_storage.store(file_data=b"orphan-bytes", key="public/mismatch-shard-bank/orphan.png")
            async with backend.acquire() as conn:
                await conn.execute(
                    "INSERT INTO public.attachments (bank_id, document_id, attachment_hash, short_id, media_type, byte_size, storage_key, kind, filename, created_at) "
                    "VALUES ('mismatch-shard-bank', 'doc-mismatch', 'sha256-orph1', 'orph1', 'image/png', 12, 'public/mismatch-shard-bank/orphan.png', 'image', 'orphan.png', '2020-01-01T00:00:00Z'::timestamptz)"
                )
                assert await reclaim_unreferenced_attachments(
                    conn, file_storage, store, "mismatch-shard-bank", created_after=datetime(1970, 1, 1, tzinfo=UTC), created_before=datetime(2025, 1, 1, tzinfo=UTC)
                ) == 1

    async with managed_engine(pg_db_url, mode="none", dim=768) as mem_768:
        with pytest.raises(StoreWriteUnavailable) as exc_info:
            await mem_768.retain_batch_async("mismatch-shard-bank", [{"content": "Mismatched dimension write must fail cleanly with 503."}], document_id="doc-503", request_context=rc)
        assert exc_info.value.retry_after == 30 and "Cannot resize" in str(exc_info.value)
        assert is_embedding_model_mismatch(exc_info.value)
