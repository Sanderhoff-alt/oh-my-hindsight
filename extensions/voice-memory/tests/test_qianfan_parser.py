"""Unit and integration tests for QianfanASRParser, OTel metrics, and usage recording."""

from __future__ import annotations

import asyncio
import base64
import json
import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
from hindsight_api.engine.bank_life import _job_bank, _JobBank
from hindsight_api.engine.parsers import FileParserRegistry
from hindsight_api.engine.parsers.base import FileParser, UnsupportedFileTypeError
from hindsight_ext_composite.migrations import run_extension_migrations
from opentelemetry.exporter.prometheus import PrometheusMetricReader
from opentelemetry.sdk.metrics import MeterProvider
from prometheus_client import generate_latest
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from voice_memory.config import VoiceMemoryConfig
from voice_memory.metrics import VoiceMemoryMetrics
from voice_memory.migrations import MIGRATION_SCHEMA, MIGRATIONS_VERSIONS_DIR
from voice_memory.parser import QianfanASRParser, create_qianfan_parser
from voice_memory.repository import AsrUsageRepository

from test_audio_validation import make_m4a_bytes, make_mp3_bytes, make_wav_bytes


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
    import os

    env_url = os.getenv("OMH_TEST_POSTGRES_URL", "").strip()
    if env_url:
        yield env_url
        return

    from hindsight_api.pg0 import EmbeddedPostgres

    pg0 = EmbeddedPostgres(name=f"omh-voice-parser-test-{os.getpid()}")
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
async def migrated_db_url(pg_server_url: str) -> Iterator[str]:
    db_name = f"omh_voice_parser_{uuid.uuid4().hex[:12]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        await run_extension_migrations(
            "voice_memory",
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MIGRATION_SCHEMA,
            database_url=db_url,
        )
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


async def test_parser_success_coexistence_and_metrics(migrated_db_url: str) -> None:
    seen_requests: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer bce-v3/secret"
        assert request.url.path == "/rest/2.0/speech/publiccloudspeech/v1/asr/topspeed"
        body = json.loads(request.content.decode("utf-8"))
        seen_requests.append(body)
        return httpx.Response(
            200,
            json={
                "error_code": 0,
                "audio_duration": 1480,
                "result": ["你好 Hindsight"],
                "detailed_result": [{"corpus_no": "corpus-abc-0", "res": ["你好 Hindsight"], "begin_time": 0}],
            },
        )

    metrics_helper = VoiceMemoryMetrics()

    repo = AsrUsageRepository(config=VoiceMemoryConfig(database_url=migrated_db_url))
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    parser = QianfanASRParser(
        config=VoiceMemoryConfig(qianfan_api_key="bce-v3/secret", database_url=migrated_db_url),
        repository=repo,
        http_client=client,
        metrics=metrics_helper,
    )

    class _DummyMarkitdown(FileParser):
        def name(self) -> str:
            return "markitdown"

        async def convert(self, file_data: bytes, filename: str) -> str:
            return f"md:{file_data.decode('utf-8')}"

    registry = FileParserRegistry()
    registry.register(parser)
    registry.register(_DummyMarkitdown())

    bank_internal_id = uuid.uuid4()
    token = _job_bank.set(_JobBank(bank_id="voice-bank", internal_id=str(bank_internal_id)))
    wav_bytes = make_wav_bytes(sample_rate=48000, channels=2, duration_seconds=1.5)
    try:
        # 1. Mixed-upload chain: .txt raises UnsupportedFileTypeError in qianfan_asr and falls back to markitdown
        doc_res = await registry.convert_with_fallback(
            ["qianfan_asr", "markitdown"],
            b"hello world",
            "notes.txt",
        )
        assert doc_res.parser_name == "markitdown"
        assert doc_res.content == "md:hello world"
        assert len(seen_requests) == 0

        # 2. Invalid media fails BEFORE calling Qianfan and writes NO asr_usage row
        with pytest.raises(RuntimeError, match="Unsupported media format"):
            await registry.get_parser("qianfan_asr", "video.mp4").convert(b"\x00\x00", "video.mp4")
        assert len(seen_requests) == 0

        # 3. Valid 48kHz stereo WAV succeeds via Qianfan topspeed
        res = await registry.convert_with_fallback(["qianfan_asr", "markitdown"], wav_bytes, "call.wav")
        assert res.parser_name == "qianfan_asr"
        assert res.content == "你好 Hindsight"
        assert len(seen_requests) == 1
        req = seen_requests[0]
        assert req["model"] == "qianfan-asr-v1"
        assert req["rate"] == 16000
        assert req["channel"] == 1
        assert req["format"] == "wav"
        assert req["smooth_text"] == 0
        assert req["enable_detail"] == 1
        assert req["len"] == len(wav_bytes)
        assert base64.b64decode(str(req["speech"])) == wav_bytes

        # 4. Also verify mp3 and m4a payloads invoke Qianfan with exact format names
        await parser.convert(make_mp3_bytes(4), "track.mp3")
        await parser.convert(make_m4a_bytes(duration_ms=1200), "memo.m4a")
        assert seen_requests[1]["format"] == "mp3"
        assert seen_requests[2]["format"] == "m4a"

        listed = await repo.list_usage(
            tenant_schema="public",
            bank_id="voice-bank",
            bank_internal_id=bank_internal_id,
        )
        assert listed.total == 3
        assert all(item.status == "succeeded" for item in listed.items)
        assert listed.items[-1].provider_audio_ms == 1480
        assert listed.items[-1].provider_request_id == "corpus-abc-0"
    finally:
        _job_bank.reset(token)
        await client.aclose()
        await parser.close()
        await repo.close()


async def test_parser_detailed_result_fallback_silence_error_timeout_and_cancel(
    migrated_db_url: str,
) -> None:
    repo = AsrUsageRepository(config=VoiceMemoryConfig(database_url=migrated_db_url))
    bank_internal_id = uuid.uuid4()
    token = _job_bank.set(_JobBank(bank_id="err-bank", internal_id=str(bank_internal_id)))
    wav_bytes = make_wav_bytes(duration_seconds=0.5)

    try:
        # 1. detailed_result fallback sorted stably by begin_time when result[0] is empty
        def detailed_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "error_code": 0,
                    "audio_duration": 2000,
                    "result": [""],
                    "detailed_result": [
                        {"corpus_no": "c-0", "begin_time": 1200, "res": ["second"]},
                        {"corpus_no": "c-1", "begin_time": 100, "res": ["first"]},
                    ],
                },
            )

        c1 = httpx.AsyncClient(transport=httpx.MockTransport(detailed_handler))
        p1 = QianfanASRParser(
            config=VoiceMemoryConfig(qianfan_api_key="k", database_url=migrated_db_url),
            repository=repo,
            http_client=c1,
        )
        assert await p1.convert(wav_bytes, "d.wav") == "first\nsecond"
        await c1.aclose()

        # 2. Silence returns HTTP 200 error_code=0 result=[""] -> no_usable_transcript with provider_audio_ms
        def silence_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"error_code": 0, "audio_duration": 3000, "result": [""]})

        c2 = httpx.AsyncClient(transport=httpx.MockTransport(silence_handler))
        p2 = QianfanASRParser(
            config=VoiceMemoryConfig(qianfan_api_key="k", database_url=migrated_db_url),
            repository=repo,
            http_client=c2,
        )
        with pytest.raises(RuntimeError, match="no usable transcript"):
            await p2.convert(wav_bytes, "silence.wav")
        await c2.aclose()

        # 3. Provider HTTP 200 with error_code != 0 -> transcription_failed
        def err_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"error_code": -5000, "error_msg": "audio empty"})

        c3 = httpx.AsyncClient(transport=httpx.MockTransport(err_handler))
        p3 = QianfanASRParser(
            config=VoiceMemoryConfig(qianfan_api_key="k", database_url=migrated_db_url),
            repository=repo,
            http_client=c3,
        )
        with pytest.raises(RuntimeError, match="-5000"):
            await p3.convert(wav_bytes, "err.wav")
        await c3.aclose()

        # 4. Read timeout -> transcription_timeout
        def timeout_handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("timed out")

        c4 = httpx.AsyncClient(transport=httpx.MockTransport(timeout_handler))
        p4 = QianfanASRParser(
            config=VoiceMemoryConfig(qianfan_api_key="k", database_url=migrated_db_url),
            repository=repo,
            http_client=c4,
        )
        with pytest.raises(RuntimeError, match="timed out"):
            await p4.convert(wav_bytes, "timeout.wav")
        await c4.aclose()

        # 5. asyncio.CancelledError mid-flight settles as failed/cancelled and propagates
        in_flight = asyncio.Event()
        release = asyncio.Event()

        class _SlowTransport(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                in_flight.set()
                await release.wait()
                return httpx.Response(200, json={})

        c5 = httpx.AsyncClient(transport=_SlowTransport())
        p5 = QianfanASRParser(
            config=VoiceMemoryConfig(qianfan_api_key="k", database_url=migrated_db_url),
            repository=repo,
            http_client=c5,
        )
        task = asyncio.create_task(p5.convert(wav_bytes, "cancel.wav"))
        await in_flight.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await c5.aclose()

        listed = await repo.list_usage(
            tenant_schema="public",
            bank_id="err-bank",
            bank_internal_id=bank_internal_id,
        )
        assert listed.total == 5
        # Newest first: cancel, timeout, err(-5000), silence, detailed
        statuses_and_codes = [(item.status, item.error_code, item.provider_audio_ms) for item in listed.items]
        assert statuses_and_codes == [
            ("failed", "cancelled", None),
            ("failed", "transcription_timeout", None),
            ("failed", "transcription_failed", None),
            ("failed", "no_usable_transcript", 3000),
            ("succeeded", None, 2000),
        ]
    finally:
        _job_bank.reset(token)
        await repo.close()


async def test_parser_factory_allows_missing_key_on_api_and_exports_otel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", raising=False)
    parser = create_qianfan_parser(memory=None)
    assert parser.name() == "qianfan_asr"

    # Non-audio documents raise UnsupportedFileTypeError cleanly
    with pytest.raises(UnsupportedFileTypeError):
        await parser.convert(b"hello", "doc.txt")

    # Actual audio without Qianfan key fails only when executing ASR
    with pytest.raises(RuntimeError, match="EXT_VOICE_MEMORY_QIANFAN_API_KEY"):
        await parser.convert(make_wav_bytes(), "audio.wav")

    # Verify lazy VoiceMemoryMetrics binds against active MeterProvider and exports expected metrics
    reader = PrometheusMetricReader()
    mp = MeterProvider(metric_readers=[reader])
    monkeypatch.setattr("voice_memory.metrics.metrics.get_meter_provider", lambda: mp)
    monkeypatch.setattr("voice_memory.metrics.metrics.get_meter", lambda name: mp.get_meter(name))
    m = VoiceMemoryMetrics()
    m.record_asr_attempt(
        provider="qianfan",
        model="qianfan-asr-v1",
        audio_format="wav",
        outcome="succeeded",
        tenant="public",
        duration_seconds=1.25,
        audio_seconds=10.5,
    )
    output = generate_latest().decode("utf-8")
    assert "voice_memory_asr_calls_total" in output
    assert "voice_memory_asr_duration_seconds_bucket" in output
    assert 'le="1.0"' in output
    assert 'le="2.5"' in output
    assert "voice_memory_asr_audio_duration_seconds_total" in output
    mp.shutdown()


async def test_parser_shields_success_settlement_on_cancellation(migrated_db_url: str) -> None:
    repo = AsrUsageRepository(config=VoiceMemoryConfig(database_url=migrated_db_url))
    bank_internal_id = uuid.uuid4()
    token = _job_bank.set(_JobBank(bank_id="shield-bank", internal_id=str(bank_internal_id)))
    settle_started = asyncio.Event()
    allow_settle_finish = asyncio.Event()
    orig_settle = repo.settle_attempt

    async def delayed_settle(*args: Any, **kwargs: Any) -> bool:
        settle_started.set()
        await allow_settle_finish.wait()
        return await orig_settle(*args, **kwargs)

    repo.settle_attempt = delayed_settle  # type: ignore[method-assign]

    def ok_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "error_code": 0,
                "result": ["Shielded transcript"],
                "audio_duration": 1500,
                "detailed_result": [{"corpus_no": "req-shield-1", "res": ["Shielded transcript"]}],
            },
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(ok_handler))
    parser = QianfanASRParser(
        config=VoiceMemoryConfig(qianfan_api_key="k", database_url=migrated_db_url),
        repository=repo,
        http_client=client,
    )
    try:
        task = asyncio.create_task(parser.convert(make_wav_bytes(), "shield.wav"))
        await settle_started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        # Shielded settlement task is still strongly referenced and finishes cleanly when DB responds.
        allow_settle_finish.set()
        await parser.close()

        listed = await repo.list_usage(
            tenant_schema="public",
            bank_id="shield-bank",
            bank_internal_id=bank_internal_id,
        )
        assert listed.total == 1
        assert listed.items[0].status == "succeeded"
        assert listed.items[0].provider_audio_ms == 1500
        assert listed.items[0].provider_request_id == "req-shield-1"
    finally:
        _job_bank.reset(token)
        await client.aclose()
        await repo.close()
    await parser.close()
