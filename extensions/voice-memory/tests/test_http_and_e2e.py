"""End-to-end API, authorization, worker, and multi-tenant tests for voice-memory."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from _omh_voice_conftest import make_wav_bytes, qianfan_mock_client
from hindsight_api import MemoryEngine
from hindsight_api.api.http import create_app
from hindsight_api.config import clear_config_cache
from hindsight_api.engine.db_utils import acquire_with_retry
from hindsight_api.engine.query_analyzer import DateparserQueryAnalyzer
from hindsight_api.engine.search.tags import TagGroupLeaf
from hindsight_api.engine.task_backend import SyncTaskBackend
from hindsight_api.extensions import (
    OperationValidatorExtension, TagScopeContext, TenantContext, TenantExtension, ValidationResult,
)
from hindsight_api.migrations import run_migrations
from hindsight_api.models import RequestContext
from hindsight_api.schema_context import _current_schema
from hindsight_ext_composite import (
    BRIDGE_HTTP_CLASS, CompositeHttpExtension, OmhLifecycleBridgeHttpExtension,
    discover_manifests, resolve_bootstrap_env,
)
from hindsight_ext_composite.lifecycle import (
    close_registered_parsers, register_manifest_file_parsers, run_manifest_migrations,
)
from hindsight_ext_composite.worker import run_with_worker_hooks

from voice_memory import MANIFEST
from voice_memory.config import VoiceMemoryConfig
from voice_memory.http_extension import VoiceMemoryHttpExtension
from voice_memory.migrations import MIGRATION_SCHEMA
from voice_memory.repository import AsrUsageRepository


class _HashEmbeddings:
    dimension = 384
    provider_name = "hash"

    async def initialize(self) -> None:
        return None

    def encode(self, texts: list[str]) -> list[list[float]]:
        return [[0.01] * 384 for _ in texts]


class _NoopCrossEncoder:
    provider_name = "noop"

    async def initialize(self) -> None:
        return None

    async def predict(self, pairs: list[tuple[str, str]]) -> list[float]:
        return [0.5 for _ in pairs]


class _CapturingTaskBackend(SyncTaskBackend):
    def __init__(self) -> None:
        super().__init__()
        self.submitted: list[dict[str, Any]] = []

    async def submit_task(self, task_dict: dict[str, Any]) -> None:
        self.submitted.append(dict(task_dict))


class _HeaderTenantExtension(TenantExtension):
    async def authenticate(self, context: RequestContext) -> TenantContext:
        return TenantContext(schema_name="tenant_alpha" if context.api_key == "alpha-key" else "public")

    async def list_tenants(self) -> list[Any]:
        return []


class _TagScopedValidator(OperationValidatorExtension):
    async def validate_retain(self, ctx: Any) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_recall(self, ctx: Any) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_reflect(self, ctx: Any) -> ValidationResult:
        return ValidationResult.accept()

    async def resolve_tag_scope(self, ctx: TagScopeContext) -> list[Any] | None:
        return [TagGroupLeaf(tags=["team:a"], match="any")] if ctx.request_context.api_key == "scoped-key" else None


def _make_engine(
    db_url: str,
    *,
    task_backend: Any | None = None,
    tenant_extension: TenantExtension | None = None,
    operation_validator: OperationValidatorExtension | None = None,
    run_migrations_flag: bool = False,
) -> MemoryEngine:
    return MemoryEngine(
        db_url=db_url, memory_llm_provider="mock", memory_llm_api_key="", memory_llm_model="mock",
        embeddings=_HashEmbeddings(), cross_encoder=_NoopCrossEncoder(), query_analyzer=DateparserQueryAnalyzer(),
        run_migrations=run_migrations_flag, task_backend=task_backend or _CapturingTaskBackend(),
        tenant_extension=tenant_extension, operation_validator=operation_validator,
    )


def _voice_app(memory: MemoryEngine) -> Any:
    composite = CompositeHttpExtension(
        children=[
            OmhLifecycleBridgeHttpExtension(manifests={"voice_memory": MANIFEST}),
            VoiceMemoryHttpExtension(settings=VoiceMemoryConfig(usage_retention_days=90)),
        ]
    )
    return create_app(memory, initialize_memory=True, http_extension=composite)


def test_manifest_bootstrap_without_qianfan_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", raising=False)
    discovered = discover_manifests()
    assert discovered.get("voice_memory") == MANIFEST
    resolved, active = resolve_bootstrap_env({"OMH_ENABLED_EXTENSIONS": "voice_memory"}, discovered)
    assert [m.id for m in active] == ["voice_memory"]
    assert resolved["HINDSIGHT_API_HTTP_EXTENSION"] == "hindsight_ext_composite:CompositeHttpExtension"
    assert resolved["HINDSIGHT_API_HTTP_TARGETS"] == f"{BRIDGE_HTTP_CLASS},voice_memory.http_extension:VoiceMemoryHttpExtension"


async def test_http_routes_auth_knowledge_bank_scope_recreation_and_stats(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_WORKER_ENABLED", "false")
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "voice_memory")
    monkeypatch.delenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", raising=False)
    clear_config_cache()

    memory = _make_engine(pg_db_url, operation_validator=_TagScopedValidator({}), run_migrations_flag=True)
    app = _voice_app(memory)

    async with app.router.lifespan_context(app):
        assert "qianfan_asr" in memory._parser_registry.list_parsers()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            assert (await client.get("/ext/voice/v1/banks/no-such-bank/asr-usage")).status_code == 404

            async with acquire_with_retry(memory._pool) as conn:
                await conn.execute("INSERT INTO banks (bank_id, name, kind) VALUES ('kb-bank', 'KB', 'knowledge') ON CONFLICT (bank_id) DO NOTHING")
            for ep in ("", "/stats"):
                assert (await client.get(f"/ext/voice/v1/banks/kb-bank/asr-usage{ep}")).status_code == 400

            assert (await client.put("/v1/default/banks/bank-1", json={"name": "Voice Bank 1"})).status_code == 200
            scoped_hdr = {"Authorization": "Bearer scoped-key"}
            for ep in ("", "/stats"):
                assert (await client.get(f"/ext/voice/v1/banks/bank-1/asr-usage{ep}", headers=scoped_hdr)).status_code == 403

            async with acquire_with_retry(memory._pool) as conn:
                internal_id_1 = await conn.fetchval("SELECT internal_id FROM banks WHERE bank_id = 'bank-1'")
            repo = AsrUsageRepository(memory=memory, config=VoiceMemoryConfig(usage_retention_days=90))
            now = datetime.now(timezone.utc)
            u_ok = await repo.insert_in_progress(
                tenant_schema="public", bank_id="bank-1", bank_internal_id=internal_id_1,
                provider="qianfan", model="qianfan-asr-v1", started_at=now - timedelta(hours=2), deadline_at=now - timedelta(hours=1), input_audio_ms=12000,
            )
            await repo.settle_attempt(
                u_ok, status="succeeded", ended_at=now - timedelta(hours=2) + timedelta(seconds=2),
                duration_ms=2000, provider_audio_ms=11950, provider_request_id="corpus-e2e-1",
            )
            await repo.insert_in_progress(
                tenant_schema="public", bank_id="bank-1", bank_internal_id=internal_id_1,
                provider="qianfan", model="qianfan-asr-v1", started_at=now - timedelta(minutes=30), deadline_at=now - timedelta(minutes=5), input_audio_ms=4000,
            )

            r_list = await client.get("/ext/voice/v1/banks/bank-1/asr-usage?limit=999")
            body_list = r_list.json()
            assert r_list.status_code == 200 and (body_list["total"], body_list["limit"], body_list["retention_days"]) == (2, 500, 90)
            assert [item["status"] for item in body_list["items"]] == ["unknown", "succeeded"]

            r_unknown = await client.get("/ext/voice/v1/banks/bank-1/asr-usage?status=unknown")
            assert r_unknown.status_code == 200 and r_unknown.json()["total"] == 1
            assert (await client.get("/ext/voice/v1/banks/bank-1/asr-usage?start_date=not-a-date")).status_code == 400

            s_data = (await client.get("/ext/voice/v1/banks/bank-1/asr-usage/stats?period=1d&split_by=model")).json()
            assert (s_data["period"], s_data["trunc"], s_data["totals"]["total"]) == ("1d", "hour", 2)
            assert (s_data["totals"]["input_audio_ms"], s_data["totals"]["provider_audio_ms"], s_data["totals"]["provider_duration_count"]) == (16000, 11950, 1)
            assert s_data["totals"]["series"]["qianfan-asr-v1"]["attempts"] == 2

            start_iso = (now - timedelta(days=1)).isoformat().replace("+00:00", "Z")
            end_iso = (now + timedelta(hours=1)).isoformat().replace("+00:00", "Z")
            r_custom = await client.get(f"/ext/voice/v1/banks/bank-1/asr-usage/stats?start_date={start_iso}&end_date={end_iso}&split_by=provider")
            assert r_custom.status_code == 200 and (r_custom.json()["period"], r_custom.json()["trunc"]) == ("custom", "day")
            assert r_custom.json()["totals"]["series"]["qianfan"]["attempts"] == 2

            for bad_qs in (f"start_date={end_iso}&end_date={start_iso}", f"period=1d&start_date={start_iso}", f"period=7d&start_date={start_iso}"):
                assert (await client.get(f"/ext/voice/v1/banks/bank-1/asr-usage/stats?{bad_qs}")).status_code == 422

            assert (await client.post("/v1/default/banks/bank-1/aliases", json={"alias": "bank-1-alias"})).status_code == 201
            r_alias_list = await client.get("/ext/voice/v1/banks/bank-1-alias/asr-usage")
            assert r_alias_list.status_code == 200 and (r_alias_list.json()["bank_id"], r_alias_list.json()["total"]) == ("bank-1", 2)
            r_alias_stats = await client.get("/ext/voice/v1/banks/bank-1-alias/asr-usage/stats")
            assert r_alias_stats.status_code == 200 and (r_alias_stats.json()["bank_id"], r_alias_stats.json()["totals"]["total"]) == ("bank-1", 2)

            assert (await client.delete("/v1/default/banks/bank-1")).status_code == 200
            assert (await client.put("/v1/default/banks/bank-1", json={"name": "Recreated Bank"})).status_code == 200
            assert (await client.get("/ext/voice/v1/banks/bank-1/asr-usage")).json()["total"] == 0

            async with acquire_with_retry(memory._pool) as conn:
                billing_row = await conn.fetchrow(f"SELECT COUNT(*) AS attempts, SUM(input_audio_ms) AS total_ms FROM {MIGRATION_SCHEMA}.asr_usage WHERE bank_id = 'bank-1'")
                assert (billing_row["attempts"], billing_row["total_ms"]) == (2, 16000)


async def test_distributed_api_worker_and_multi_tenant_e2e(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    for schema in ("public", "tenant_alpha"):
        run_migrations(pg_db_url, schema=schema)
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    monkeypatch.setenv("HINDSIGHT_API_WORKER_ENABLED", "false")
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "voice_memory")
    monkeypatch.delenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", raising=False)
    clear_config_cache()

    api_tasks = _CapturingTaskBackend()
    api_memory = _make_engine(pg_db_url, task_backend=api_tasks, tenant_extension=_HeaderTenantExtension({}))
    app = _voice_app(api_memory)
    wav_bytes = make_wav_bytes(sample_rate=48000, channels=2, duration_seconds=1.2)
    seen_asr_calls = 0

    def qianfan_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal seen_asr_calls
        seen_asr_calls += 1
        return httpx.Response(
            200,
            json={"error_code": 0, "audio_duration": 1200, "result": ["Worker distributed transcript"], "detailed_result": [{"corpus_no": "corpus-worker-1", "begin_time": 0, "res": ["Worker distributed transcript"]}]},
        )

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            alpha_hdr = {"Authorization": "Bearer alpha-key"}
            assert (await client.put("/v1/default/banks/shared-bank", json={"name": "Public Bank"})).status_code == 200
            assert (await client.put("/v1/default/banks/shared-bank", json={"name": "Alpha Bank"}, headers=alpha_hdr)).status_code == 200

            r_upload = await client.post(
                "/v1/default/banks/shared-bank/files/retain",
                headers=alpha_hdr,
                files=[("files", ("recording.wav", wav_bytes, "audio/wav"))],
                data={"request": json.dumps({"parser": "qianfan_asr"})},
            )
            assert r_upload.status_code == 200 and len(api_tasks.submitted) == 1
            convert_task = api_tasks.submitted[0]
            storage_key = convert_task["storage_key"]

            monkeypatch.setenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", "bce-v3/worker-key")
            clear_config_cache()

            orig_init, orig_close = MemoryEngine.initialize, MemoryEngine.close
            run_with_worker_hooks(lambda: None, manifests={"voice_memory": MANIFEST})
            assert MemoryEngine.initialize is orig_init and MemoryEngine.close is orig_close

            worker_memory = _make_engine(
                pg_db_url, task_backend=_CapturingTaskBackend(), tenant_extension=_HeaderTenantExtension({}), run_migrations_flag=False
            )
            parsers_registered: list[Any] = []
            await worker_memory.initialize()
            try:
                await run_manifest_migrations(
                    [MANIFEST], context=worker_memory._ext_ctx, engine=worker_memory, respect_engine_flag=False, only_with_file_parsers=True
                )
                register_manifest_file_parsers([MANIFEST], worker_memory, parsers_registered, set())
                assert "qianfan_asr" in worker_memory._parser_registry.list_parsers()

                mock_http = qianfan_mock_client(qianfan_handler)
                try:
                    q_parser = worker_memory._parser_registry.get_parser("qianfan_asr", "recording.wav")
                    q_parser._http_client, q_parser._owns_http_client = mock_http, False
                    convert_task["_schema"] = "tenant_alpha"
                    await worker_memory.execute_task(convert_task)

                    bad_key = await worker_memory._file_storage.store(b"\x00\x00\x00\x18ftypisom", f"bad_{uuid.uuid4().hex}.mp4", "video/mp4")
                    bad_task = {**convert_task, "_schema": "tenant_alpha", "storage_key": bad_key, "original_filename": "bad.mp4", "content_type": "video/mp4"}
                    with pytest.raises(RuntimeError, match="Unsupported media format"):
                        await worker_memory._handle_file_convert_retain(bad_task)
                finally:
                    await mock_http.aclose()
                    await close_registered_parsers(parsers_registered)
            finally:
                await worker_memory.close()

            assert seen_asr_calls == 1
            async with acquire_with_retry(api_memory._pool) as conn:
                retain_row = await conn.fetchrow("SELECT status, task_payload::text AS payload FROM tenant_alpha.async_operations WHERE bank_id = 'shared-bank' AND operation_type = 'retain'")
            assert retain_row is not None and retain_row["status"] == "pending"
            payload_json = json.loads(retain_row["payload"])
            assert payload_json["type"] == "batch_retain" and payload_json["contents"][0]["content"] == "Worker distributed transcript"

            schema_tok = _current_schema.set("tenant_alpha")
            try:
                with pytest.raises(FileNotFoundError):
                    await api_memory._file_storage.retrieve(storage_key)
            finally:
                _current_schema.reset(schema_tok)

            r_alpha = await client.get("/ext/voice/v1/banks/shared-bank/asr-usage", headers=alpha_hdr)
            alpha_data = r_alpha.json()
            assert r_alpha.status_code == 200 and alpha_data["total"] == 1
            assert (alpha_data["items"][0]["tenant_schema"], alpha_data["items"][0]["provider_request_id"]) == ("tenant_alpha", "corpus-worker-1")
            assert (await client.get("/ext/voice/v1/banks/shared-bank/asr-usage")).json()["total"] == 0
