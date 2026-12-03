"""Unit and integration tests for QianfanASRParser, OTel metrics, and usage recording."""

from __future__ import annotations

import asyncio
import base64
import json
import uuid
from typing import Any

import httpx
import pytest
from _omh_voice_conftest import make_m4a_bytes, make_mp3_bytes, make_wav_bytes, qianfan_mock_client
from hindsight_api.engine.bank_life import _job_bank, _JobBank
from hindsight_api.engine.parsers import FileParserRegistry
from hindsight_api.engine.parsers.base import FileParser, UnsupportedFileTypeError
from opentelemetry.exporter.prometheus import PrometheusMetricReader
from opentelemetry.sdk.metrics import MeterProvider
from prometheus_client import generate_latest

from voice_memory.config import VoiceMemoryConfig
from voice_memory.metrics import VoiceMemoryMetrics
from voice_memory.parser import QianfanASRParser, create_qianfan_parser
from voice_memory.repository import AsrUsageRepository


async def test_parser_success_coexistence_and_metrics(migrated_db_url: str) -> None:
    seen_requests: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer bce-v3/secret"
        assert request.url.path == "/rest/2.0/speech/publiccloudspeech/v1/asr/topspeed"
        seen_requests.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={
                "error_code": 0,
                "audio_duration": 1480,
                "result": ["你好 Hindsight"],
                "detailed_result": [{"corpus_no": "corpus-abc-0", "res": ["你好 Hindsight"], "begin_time": 0}],
            },
        )

    repo = AsrUsageRepository(config=VoiceMemoryConfig(database_url=migrated_db_url))
    client = qianfan_mock_client(handler)
    parser = QianfanASRParser(
        config=VoiceMemoryConfig(qianfan_api_key="bce-v3/secret", database_url=migrated_db_url),
        repository=repo,
        http_client=client,
        metrics=VoiceMemoryMetrics(),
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
        doc_res = await registry.convert_with_fallback(["qianfan_asr", "markitdown"], b"hello world", "notes.txt")
        assert (doc_res.parser_name, doc_res.content, len(seen_requests)) == ("markitdown", "md:hello world", 0)

        with pytest.raises(RuntimeError, match="Unsupported media format"):
            await registry.get_parser("qianfan_asr", "video.mp4").convert(b"\x00\x00", "video.mp4")
        assert len(seen_requests) == 0

        res = await registry.convert_with_fallback(["qianfan_asr", "markitdown"], wav_bytes, "call.wav")
        assert (res.parser_name, res.content, len(seen_requests)) == ("qianfan_asr", "你好 Hindsight", 1)
        req = seen_requests[0]
        assert (req["model"], req["rate"], req["channel"], req["format"], req["smooth_text"], req["enable_detail"], req["len"]) == (
            "qianfan-asr-v1", 16000, 1, "wav", 0, 1, len(wav_bytes),
        )
        assert base64.b64decode(str(req["speech"])) == wav_bytes

        await parser.convert(make_mp3_bytes(4), "track.mp3")
        await parser.convert(make_m4a_bytes(duration_ms=1200), "memo.m4a")
        assert (seen_requests[1]["format"], seen_requests[2]["format"]) == ("mp3", "m4a")

        listed = await repo.list_usage(tenant_schema="public", bank_id="voice-bank", bank_internal_id=bank_internal_id)
        assert listed.total == 3 and all(item.status == "succeeded" for item in listed.items)
        assert (listed.items[-1].provider_audio_ms, listed.items[-1].provider_request_id) == (1480, "corpus-abc-0")
    finally:
        _job_bank.reset(token)
        await client.aclose()
        await parser.close()
        await repo.close()


async def test_parser_detailed_result_fallback_silence_error_timeout_and_cancel(migrated_db_url: str) -> None:
    repo = AsrUsageRepository(config=VoiceMemoryConfig(database_url=migrated_db_url))
    cfg = VoiceMemoryConfig(qianfan_api_key="k", database_url=migrated_db_url)
    bank_internal_id = uuid.uuid4()
    token = _job_bank.set(_JobBank(bank_id="err-bank", internal_id=str(bank_internal_id)))
    wav_bytes = make_wav_bytes(duration_seconds=0.5)

    async def _run_with_handler(handler, filename: str) -> str:
        c = qianfan_mock_client(handler)
        try:
            return await QianfanASRParser(config=cfg, repository=repo, http_client=c).convert(wav_bytes, filename)
        finally:
            await c.aclose()

    try:
        # 1. detailed_result fallback sorted by begin_time when result[0] is empty
        out = await _run_with_handler(
            lambda _r: httpx.Response(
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
            ),
            "d.wav",
        )
        assert out == "first\nsecond"

        # 2. Silence, 3. Provider error_code != 0, 4. ReadTimeout
        def _timeout(_r: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("timed out")

        for handler, fname, match in (
            (lambda _r: httpx.Response(200, json={"error_code": 0, "audio_duration": 3000, "result": [""]}), "silence.wav", "no usable transcript"),
            (lambda _r: httpx.Response(200, json={"error_code": -5000, "error_msg": "audio empty"}), "err.wav", "-5000"),
            (_timeout, "timeout.wav", "timed out"),
        ):
            with pytest.raises(RuntimeError, match=match):
                await _run_with_handler(handler, fname)

        # 5. asyncio.CancelledError mid-flight settles as failed/cancelled and propagates
        in_flight, release = asyncio.Event(), asyncio.Event()

        class _SlowTransport(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                in_flight.set()
                await release.wait()
                return httpx.Response(200, json={})

        c5 = httpx.AsyncClient(transport=_SlowTransport())
        try:
            task = asyncio.create_task(QianfanASRParser(config=cfg, repository=repo, http_client=c5).convert(wav_bytes, "cancel.wav"))
            await in_flight.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            await c5.aclose()

        listed = await repo.list_usage(tenant_schema="public", bank_id="err-bank", bank_internal_id=bank_internal_id)
        assert [(i.status, i.error_code, i.provider_audio_ms) for i in listed.items] == [
            ("failed", "cancelled", None),
            ("failed", "transcription_timeout", None),
            ("failed", "transcription_failed", None),
            ("failed", "no_usable_transcript", 3000),
            ("succeeded", None, 2000),
        ]
    finally:
        _job_bank.reset(token)
        await repo.close()


async def test_parser_factory_allows_missing_key_on_api_and_exports_otel(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("EXT_VOICE_MEMORY_QIANFAN_API_KEY", raising=False)
    parser = create_qianfan_parser(memory=None)
    assert parser.name() == "qianfan_asr"
    with pytest.raises(UnsupportedFileTypeError):
        await parser.convert(b"hello", "doc.txt")
    with pytest.raises(RuntimeError, match="EXT_VOICE_MEMORY_QIANFAN_API_KEY"):
        await parser.convert(make_wav_bytes(), "audio.wav")

    mp = MeterProvider(metric_readers=[PrometheusMetricReader()])
    monkeypatch.setattr("voice_memory.metrics.metrics.get_meter_provider", lambda: mp)
    monkeypatch.setattr("voice_memory.metrics.metrics.get_meter", lambda name: mp.get_meter(name))
    VoiceMemoryMetrics().record_asr_attempt(
        provider="qianfan", model="qianfan-asr-v1", audio_format="wav", outcome="succeeded",
        tenant="public", duration_seconds=1.25, audio_seconds=10.5,
    )
    output = generate_latest().decode("utf-8")
    for expected in ("voice_memory_asr_calls_total", "voice_memory_asr_duration_seconds_bucket", 'le="1.0"', 'le="2.5"', "voice_memory_asr_audio_duration_seconds_total"):
        assert expected in output
    mp.shutdown()


async def test_parser_shields_success_settlement_on_cancellation(migrated_db_url: str) -> None:
    repo = AsrUsageRepository(config=VoiceMemoryConfig(database_url=migrated_db_url))
    bank_internal_id = uuid.uuid4()
    token = _job_bank.set(_JobBank(bank_id="shield-bank", internal_id=str(bank_internal_id)))
    settle_started, allow_settle_finish = asyncio.Event(), asyncio.Event()
    orig_settle = repo.settle_attempt

    async def delayed_settle(*args: Any, **kwargs: Any) -> bool:
        settle_started.set()
        await allow_settle_finish.wait()
        return await orig_settle(*args, **kwargs)

    repo.settle_attempt = delayed_settle  # type: ignore[method-assign]
    client = qianfan_mock_client(
        lambda _r: httpx.Response(
            200,
            json={"error_code": 0, "result": ["Shielded transcript"], "audio_duration": 1500, "detailed_result": [{"corpus_no": "req-shield-1", "res": ["Shielded transcript"]}]},
        )
    )
    parser = QianfanASRParser(config=VoiceMemoryConfig(qianfan_api_key="k", database_url=migrated_db_url), repository=repo, http_client=client)
    try:
        task = asyncio.create_task(parser.convert(make_wav_bytes(), "shield.wav"))
        await settle_started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        allow_settle_finish.set()
        await parser.close()
        listed = await repo.list_usage(tenant_schema="public", bank_id="shield-bank", bank_internal_id=bank_internal_id)
        assert listed.total == 1
        assert (listed.items[0].status, listed.items[0].provider_audio_ms, listed.items[0].provider_request_id) == (
            "succeeded", 1500, "req-shield-1",
        )
    finally:
        _job_bank.reset(token)
        await client.aclose()
        await repo.close()
    await parser.close()
