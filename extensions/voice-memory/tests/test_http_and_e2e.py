"""End-to-end API, authorization, worker, and multi-tenant tests for voice-memory."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
from hindsight_api import MemoryEngine
from hindsight_api.api.http import create_app
from hindsight_api.config import clear_config_cache
from hindsight_api.engine.db_utils import acquire_with_retry
from hindsight_api.engine.query_analyzer import DateparserQueryAnalyzer
from hindsight_api.engine.search.tags import TagGroupLeaf
from hindsight_api.engine.task_backend import SyncTaskBackend
from hindsight_api.extensions import (
    OperationValidatorExtension,
    TagScopeContext,
    TenantContext,
    TenantExtension,
    ValidationResult,
)
from hindsight_api.migrations import run_migrations
from hindsight_api.models import RequestContext
from hindsight_ext_composite import (
    BRIDGE_HTTP_CLASS,
    CompositeHttpExtension,
    OmhLifecycleBridgeHttpExtension,
    discover_manifests,
    resolve_bootstrap_env,
)
from hindsight_ext_composite.worker import run_with_worker_hooks
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from voice_memory import MANIFEST
from voice_memory.config import VoiceMemoryConfig
from voice_memory.http_extension import VoiceMemoryHttpExtension
from voice_memory.migrations import MIGRATION_SCHEMA
from voice_memory.repository import AsrUsageRepository

from test_audio_validation import make_wav_bytes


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
    """Task backend recording submitted tasks without executing them immediately inside API."""

    def __init__(self) -> None:
        super().__init__()
        self.submitted: list[dict[str, Any]] = []

    async def submit_task(self, task_dict: dict[str, Any]) -> None:
        self.submitted.append(dict(task_dict))


class _HeaderTenantExtension(TenantExtension):
    """Maps Bearer tokens to distinct tenant schemas (`public`, `tenant_alpha`)."""

    async def authenticate(self, context: RequestContext) -> TenantContext:
        if context.api_key == "alpha-key":
            return TenantContext(schema_name="tenant_alpha")
        return TenantContext(schema_name="public")

    async def list_tenants(self) -> list[Any]:
        return []


class _TagScopedValidator(OperationValidatorExtension):
    """Confines callers carrying token `scoped-key` to a tag scope (rejects bank-wide reads)."""

    async def validate_retain(self, ctx: Any) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_recall(self, ctx: Any) -> ValidationResult:
        return ValidationResult.accept()

    async def validate_reflect(self, ctx: Any) -> ValidationResult:
        return ValidationResult.accept()

    async def resolve_tag_scope(self, ctx: TagScopeContext) -> list[Any] | None:
        if ctx.request_context.api_key == "scoped-key":
            return [TagGroupLeaf(tags=["team:a"], match="any")]
        return None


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

    pg0 = EmbeddedPostgres(name=f"omh-voice-e2e-test-{os.getpid()}")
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
def core_migrated_db_url(pg_server_url: str) -> Iterator[str]:
    db_name = f"omh_voice_e2e_{uuid.uuid4().hex[:12]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        # Run core Hindsight migrations once on public schema
        run_migrations(db_url)
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


def _make_engine(
    db_url: str,
    *,
    task_backend: Any | None = None,
    tenant_extension: TenantExtension | None = None,
    operation_validator: OperationValidatorExtension | None = None,
    run_migrations_flag: bool = False,
) -> MemoryEngine:
    return MemoryEngine(
        db_url=db_url,
        memory_llm_provider="mock",
        memory_llm_api_key="",
        memory_llm_model="mock",
        embeddings=_HashEmbeddings(),
        cross_encoder=_NoopCrossEncoder(),
        query_analyzer=DateparserQueryAnalyzer(),
        run_migrations=run_migrations_flag,
        task_backend=task_backend or _CapturingTaskBackend(),
        tenant_extension=tenant_extension,
        operation_validator=operation_validator,
    )


def test_manifest_bootstrap_without_qianfan_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", raising=False)
    discovered = discover_manifests()
    assert "voice_memory" in discovered
    assert discovered["voice_memory"] == MANIFEST

    resolved, active = resolve_bootstrap_env(
        {"OMH_ENABLED_EXTENSIONS": "voice_memory"},
        discovered,
    )
    assert [m.id for m in active] == ["voice_memory"]
    assert resolved["HINDSIGHT_API_HTTP_EXTENSION"] == "hindsight_ext_composite:CompositeHttpExtension"
    assert resolved["HINDSIGHT_API_HTTP_TARGETS"] == (
        f"{BRIDGE_HTTP_CLASS},voice_memory.http_extension:VoiceMemoryHttpExtension"
    )


async def test_http_routes_auth_knowledge_bank_scope_recreation_and_stats(
    core_migrated_db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", core_migrated_db_url)
    monkeypatch.setenv("HINDSIGHT_API_WORKER_ENABLED", "false")
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "voice_memory")
    monkeypatch.delenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", raising=False)
    clear_config_cache()

    validator = _TagScopedValidator({})
    memory = _make_engine(core_migrated_db_url, operation_validator=validator, run_migrations_flag=True)
    bridge = OmhLifecycleBridgeHttpExtension(manifests={"voice_memory": MANIFEST})
    voice_http = VoiceMemoryHttpExtension(settings=VoiceMemoryConfig(usage_retention_days=90))
    composite = CompositeHttpExtension(children=[bridge, voice_http])

    app = create_app(
        memory,
        initialize_memory=True,
        http_extension=composite,
    )

    async with app.router.lifespan_context(app):
        assert "qianfan_asr" in memory._parser_registry.list_parsers()

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            # 1. Missing bank -> 404
            r404 = await client.get("/ext/voice/v1/banks/no-such-bank/asr-usage")
            assert r404.status_code == 404

            # 2. Knowledge bank -> 400
            async with acquire_with_retry(memory._pool) as conn:
                await conn.execute(
                    "INSERT INTO banks (bank_id, name, kind) VALUES ('kb-bank', 'KB', 'knowledge') "
                    "ON CONFLICT (bank_id) DO NOTHING"
                )
            r_kb = await client.get("/ext/voice/v1/banks/kb-bank/asr-usage")
            assert r_kb.status_code == 400
            r_kb_stats = await client.get("/ext/voice/v1/banks/kb-bank/asr-usage/stats")
            assert r_kb_stats.status_code == 400

            # 3. Create normal memory bank
            r_create = await client.put("/v1/default/banks/bank-1", json={"name": "Voice Bank 1"})
            assert r_create.status_code == 200

            # 4. Tag-scoped caller -> 403
            r_scoped = await client.get(
                "/ext/voice/v1/banks/bank-1/asr-usage",
                headers={"Authorization": "Bearer scoped-key"},
            )
            assert r_scoped.status_code == 403
            r_scoped_stats = await client.get(
                "/ext/voice/v1/banks/bank-1/asr-usage/stats",
                headers={"Authorization": "Bearer scoped-key"},
            )
            assert r_scoped_stats.status_code == 403

            # 5. Seed usage rows (succeeded, failed, stale unknown) under current bank internal_id
            async with acquire_with_retry(memory._pool) as conn:
                internal_id_1 = await conn.fetchval(
                    "SELECT internal_id FROM banks WHERE bank_id = 'bank-1'"
                )
            repo = AsrUsageRepository(memory=memory, config=VoiceMemoryConfig(usage_retention_days=90))
            now = datetime.now(timezone.utc)
            u_ok = await repo.insert_in_progress(
                tenant_schema="public",
                bank_id="bank-1",
                bank_internal_id=internal_id_1,
                provider="qianfan",
                model="qianfan-asr-v1",
                started_at=now - timedelta(hours=2),
                deadline_at=now - timedelta(hours=1),
                input_audio_ms=12000,
            )
            await repo.settle_attempt(
                u_ok,
                status="succeeded",
                ended_at=now - timedelta(hours=2) + timedelta(seconds=2),
                duration_ms=2000,
                provider_audio_ms=11950,
                provider_request_id="corpus-e2e-1",
            )
            # Stale row -> unknown
            await repo.insert_in_progress(
                tenant_schema="public",
                bank_id="bank-1",
                bank_internal_id=internal_id_1,
                provider="qianfan",
                model="qianfan-asr-v1",
                started_at=now - timedelta(minutes=30),
                deadline_at=now - timedelta(minutes=5),
                input_audio_ms=4000,
            )

            # Query list & filter status=unknown & trim limit=999->500 & 400 on invalid ISO datetime
            r_list = await client.get("/ext/voice/v1/banks/bank-1/asr-usage?limit=999")
            assert r_list.status_code == 200
            body_list = r_list.json()
            assert body_list["total"] == 2
            assert body_list["limit"] == 500
            assert body_list["retention_days"] == 90
            assert [item["status"] for item in body_list["items"]] == ["unknown", "succeeded"]

            r_unknown = await client.get("/ext/voice/v1/banks/bank-1/asr-usage?status=unknown")
            assert r_unknown.status_code == 200
            assert r_unknown.json()["total"] == 1

            r_bad_dt = await client.get("/ext/voice/v1/banks/bank-1/asr-usage?start_date=not-a-date")
            assert r_bad_dt.status_code == 400

            # Query stats: 1d with split_by=model, custom start/end, 422 checks
            r_stats = await client.get("/ext/voice/v1/banks/bank-1/asr-usage/stats?period=1d&split_by=model")
            assert r_stats.status_code == 200
            s_data = r_stats.json()
            assert s_data["period"] == "1d"
            assert s_data["trunc"] == "hour"
            assert s_data["totals"]["total"] == 2
            assert s_data["totals"]["input_audio_ms"] == 16000
            assert s_data["totals"]["provider_audio_ms"] == 11950
            assert s_data["totals"]["provider_duration_count"] == 1
            assert s_data["totals"]["series"]["qianfan-asr-v1"]["attempts"] == 2

            start_iso = (now - timedelta(days=1)).isoformat().replace("+00:00", "Z")
            end_iso = (now + timedelta(hours=1)).isoformat().replace("+00:00", "Z")
            r_custom = await client.get(
                f"/ext/voice/v1/banks/bank-1/asr-usage/stats?start_date={start_iso}&end_date={end_iso}&split_by=provider"
            )
            assert r_custom.status_code == 200
            assert r_custom.json()["period"] == "custom"
            assert r_custom.json()["trunc"] == "day"
            assert r_custom.json()["totals"]["series"]["qianfan"]["attempts"] == 2

            r_422_order = await client.get(
                f"/ext/voice/v1/banks/bank-1/asr-usage/stats?start_date={end_iso}&end_date={start_iso}"
            )
            assert r_422_order.status_code == 422

            r_422_mix = await client.get(
                f"/ext/voice/v1/banks/bank-1/asr-usage/stats?period=1d&start_date={start_iso}"
            )
            assert r_422_mix.status_code == 422

            r_422_mix_default = await client.get(
                f"/ext/voice/v1/banks/bank-1/asr-usage/stats?period=7d&start_date={start_iso}"
            )
            assert r_422_mix_default.status_code == 422

            # 5b. Bank alias resolves to canonical bank on both /asr-usage and /asr-usage/stats
            r_alias_add = await client.post("/v1/default/banks/bank-1/aliases", json={"alias": "bank-1-alias"})
            assert r_alias_add.status_code == 201, r_alias_add.text
            r_alias_list = await client.get("/ext/voice/v1/banks/bank-1-alias/asr-usage")
            assert r_alias_list.status_code == 200, r_alias_list.text
            assert r_alias_list.json()["bank_id"] == "bank-1"
            assert r_alias_list.json()["total"] == 2

            r_alias_stats = await client.get("/ext/voice/v1/banks/bank-1-alias/asr-usage/stats")
            assert r_alias_stats.status_code == 200, r_alias_stats.text
            assert r_alias_stats.json()["bank_id"] == "bank-1"
            assert r_alias_stats.json()["totals"]["total"] == 2

            # 6. Delete and recreate bank-1 -> new bank instance sees empty usage while billing rows survive
            r_del = await client.delete("/v1/default/banks/bank-1")
            assert r_del.status_code == 200
            r_recreate = await client.put("/v1/default/banks/bank-1", json={"name": "Recreated Bank"})
            assert r_recreate.status_code == 200

            r_empty = await client.get("/ext/voice/v1/banks/bank-1/asr-usage")
            assert r_empty.status_code == 200
            assert r_empty.json()["total"] == 0

            async with acquire_with_retry(memory._pool) as conn:
                billing_row = await conn.fetchrow(
                    f"""
                    SELECT tenant_schema, bank_id, COUNT(*) AS attempts, SUM(input_audio_ms) AS total_ms
                    FROM {MIGRATION_SCHEMA}.asr_usage
                    WHERE bank_id = 'bank-1'
                    GROUP BY tenant_schema, bank_id
                    """
                )
                assert billing_row["attempts"] == 2
                assert billing_row["total_ms"] == 16000


async def test_distributed_api_worker_and_multi_tenant_e2e(
    core_migrated_db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Provision a second tenant schema ('tenant_alpha') with core Hindsight tables
    run_migrations(core_migrated_db_url, schema="tenant_alpha")

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", core_migrated_db_url)
    monkeypatch.setenv("HINDSIGHT_API_WORKER_ENABLED", "false")
    monkeypatch.setenv("OMH_ENABLED_EXTENSIONS", "voice_memory")
    monkeypatch.delenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", raising=False)
    clear_config_cache()

    api_tasks = _CapturingTaskBackend()
    tenant_ext = _HeaderTenantExtension({})
    api_memory = _make_engine(core_migrated_db_url, task_backend=api_tasks, tenant_extension=tenant_ext)
    bridge = OmhLifecycleBridgeHttpExtension(manifests={"voice_memory": MANIFEST})
    voice_http = VoiceMemoryHttpExtension(settings=VoiceMemoryConfig(usage_retention_days=90))
    composite = CompositeHttpExtension(children=[bridge, voice_http])
    app = create_app(api_memory, initialize_memory=True, http_extension=composite)

    wav_bytes = make_wav_bytes(sample_rate=48000, channels=2, duration_seconds=1.2)
    seen_asr_calls = 0

    def qianfan_handler(request: httpx.Request) -> httpx.Response:
        nonlocal seen_asr_calls
        seen_asr_calls += 1
        return httpx.Response(
            200,
            json={
                "error_code": 0,
                "audio_duration": 1200,
                "result": ["Worker distributed transcript"],
                "detailed_result": [{"corpus_no": "corpus-worker-1", "begin_time": 0, "res": ["Worker distributed transcript"]}],
            },
        )

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            # Create same bank_id='shared-bank' in BOTH tenants
            assert (await client.put("/v1/default/banks/shared-bank", json={"name": "Public Bank"})).status_code == 200
            assert (
                await client.put(
                    "/v1/default/banks/shared-bank",
                    json={"name": "Alpha Bank"},
                    headers={"Authorization": "Bearer alpha-key"},
                )
            ).status_code == 200

            # API WITHOUT EXT_VOICE_MEMORY_QIANFAN_API_KEY still accepts parser='qianfan_asr' on /files/retain
            r_upload = await client.post(
                "/v1/default/banks/shared-bank/files/retain",
                headers={"Authorization": "Bearer alpha-key"},
                files=[("files", ("recording.wav", wav_bytes, "audio/wav"))],
                data={"request": json.dumps({"parser": "qianfan_asr"})},
            )
            assert r_upload.status_code == 200, r_upload.text
            assert len(api_tasks.submitted) == 1
            convert_task = api_tasks.submitted[0]
            storage_key = convert_task["storage_key"]

            # Execute Stage 1 inside dedicated Worker engine wired via run_with_worker_hooks
            monkeypatch.setenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", "bce-v3/worker-key")
            clear_config_cache()

            worker_tasks = _CapturingTaskBackend()
            worker_memory = _make_engine(
                core_migrated_db_url,
                task_backend=worker_tasks,
                tenant_extension=_HeaderTenantExtension({}),
                run_migrations_flag=False,
            )

            # Verify run_with_worker_hooks wraps and restores MemoryEngine.initialize/close
            def _sync_worker_probe() -> None:
                pass

            orig_init = MemoryEngine.initialize
            orig_close = MemoryEngine.close
            run_with_worker_hooks(_sync_worker_probe, manifests={"voice_memory": MANIFEST})
            assert MemoryEngine.initialize is orig_init
            assert MemoryEngine.close is orig_close

            # Execute worker lifecycle + Stage 1 task against pg0
            from hindsight_ext_composite.lifecycle import (
                close_registered_parsers,
                register_manifest_file_parsers,
                run_manifest_migrations,
            )

            parsers_registered: list[Any] = []
            seen_refs: set[str] = set()
            await worker_memory.initialize()
            try:
                await run_manifest_migrations(
                    [MANIFEST],
                    context=worker_memory._ext_ctx,
                    engine=worker_memory,
                    respect_engine_flag=False,
                    only_with_file_parsers=True,
                )
                register_manifest_file_parsers([MANIFEST], worker_memory, parsers_registered, seen_refs)
                assert "qianfan_asr" in worker_memory._parser_registry.list_parsers()

                mock_http = httpx.AsyncClient(transport=httpx.MockTransport(qianfan_handler))
                try:
                    q_parser = worker_memory._parser_registry.get_parser("qianfan_asr", "recording.wav")
                    q_parser._http_client = mock_http
                    q_parser._owns_http_client = False
                    convert_task["_schema"] = "tenant_alpha"
                    await worker_memory.execute_task(convert_task)

                    bad_task = dict(convert_task)
                    bad_task["_schema"] = "tenant_alpha"
                    bad_key = await worker_memory._file_storage.store(
                        b"\x00\x00\x00\x18ftypisom",
                        f"bad_{uuid.uuid4().hex}.mp4",
                        "video/mp4",
                    )
                    bad_task["storage_key"] = bad_key
                    bad_task["original_filename"] = "bad.mp4"
                    bad_task["content_type"] = "video/mp4"
                    with pytest.raises(RuntimeError, match="Unsupported media format"):
                        await worker_memory._handle_file_convert_retain(bad_task)
                finally:
                    await mock_http.aclose()
                    await close_registered_parsers(parsers_registered)
            finally:
                await worker_memory.close()

            assert seen_asr_calls == 1
            # Stage 2 retain row queued atomically in tenant_alpha.async_operations & temporary audio deleted
            async with acquire_with_retry(api_memory._pool) as conn:
                retain_row = await conn.fetchrow(
                    """
                    SELECT operation_type, status, task_payload::text AS payload
                    FROM tenant_alpha.async_operations
                    WHERE bank_id = 'shared-bank' AND operation_type = 'retain'
                    """
                )
            assert retain_row is not None
            assert retain_row["status"] == "pending"
            payload_json = json.loads(retain_row["payload"])
            assert payload_json["type"] == "batch_retain"
            assert payload_json["contents"][0]["content"] == "Worker distributed transcript"
            from hindsight_api.schema_context import _current_schema

            schema_tok = _current_schema.set("tenant_alpha")
            try:
                with pytest.raises(FileNotFoundError):
                    await api_memory._file_storage.retrieve(storage_key)
            finally:
                _current_schema.reset(schema_tok)

            # Tenant isolation on HTTP endpoints: alpha sees 1 row, public sees 0 rows
            r_alpha = await client.get(
                "/ext/voice/v1/banks/shared-bank/asr-usage",
                headers={"Authorization": "Bearer alpha-key"},
            )
            assert r_alpha.status_code == 200
            alpha_data = r_alpha.json()
            assert alpha_data["total"] == 1
            assert alpha_data["items"][0]["tenant_schema"] == "tenant_alpha"
            assert alpha_data["items"][0]["provider_request_id"] == "corpus-worker-1"

            r_public = await client.get("/ext/voice/v1/banks/shared-bank/asr-usage")
            assert r_public.status_code == 200
            assert r_public.json()["total"] == 0
