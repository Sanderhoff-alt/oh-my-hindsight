"""Qianfan high-speed ASR FileParser implementation for Hindsight."""

from __future__ import annotations

import asyncio
import base64
import inspect
import json
import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import httpx
from hindsight_api.engine.parsers.base import FileParser

from voice_memory.audio import AudioMetadata, inspect_audio, supports_audio_input
from voice_memory.config import (
    DEFAULT_CONNECT_TIMEOUT_SECONDS,
    DEFAULT_POOL_TIMEOUT_SECONDS,
    DEFAULT_WRITE_TIMEOUT_SECONDS,
    QIANFAN_MODEL_NAME,
    QIANFAN_PARSER_NAME,
    QIANFAN_PROVIDER_NAME,
    VoiceMemoryConfig,
    compute_deadline_at,
    load_voice_memory_config,
)
from voice_memory.metrics import VoiceMemoryMetrics
from voice_memory.repository import (
    AsrUsageRepository,
    resolve_current_schema_name,
    resolve_current_tenant_and_bank,
)

logger = logging.getLogger(__name__)

QIANFAN_TOPSPEED_PATH = "/rest/2.0/speech/publiccloudspeech/v1/asr/topspeed"


def build_asr_timeout(asr_timeout_seconds: float) -> httpx.Timeout:
    """Build per-phase ``httpx.Timeout`` suitable for large Base64 audio uploads."""
    return httpx.Timeout(
        connect=DEFAULT_CONNECT_TIMEOUT_SECONDS,
        write=DEFAULT_WRITE_TIMEOUT_SECONDS,
        pool=DEFAULT_POOL_TIMEOUT_SECONDS,
        read=asr_timeout_seconds,
    )


def _extract_provider_audio_ms(data: dict[str, Any]) -> int | None:
    raw = data.get("audio_duration")
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    if raw < 0:
        return None
    return int(round(raw))


def _extract_provider_request_id(data: dict[str, Any]) -> str | None:
    detailed = data.get("detailed_result")
    if not isinstance(detailed, list) or not detailed:
        return None
    first = detailed[0]
    if not isinstance(first, dict):
        return None
    corpus_no = first.get("corpus_no")
    if corpus_no is None:
        return None
    text = str(corpus_no).strip()
    return text or None


def _extract_transcript(data: dict[str, Any]) -> str:
    result = data.get("result")
    if isinstance(result, list) and result and isinstance(result[0], str):
        candidate = result[0].strip()
        if candidate:
            return candidate

    detailed = data.get("detailed_result")
    if isinstance(detailed, list):
        # Preserve original element order when begin_time ties or is absent.
        def _sort_key(pair: tuple[int, Any]) -> tuple[float, int]:
            idx, item = pair
            if isinstance(item, dict):
                raw_begin = item.get("begin_time")
                if not isinstance(raw_begin, bool) and isinstance(raw_begin, (int, float)):
                    return (float(raw_begin), idx)
            return (0.0, idx)

        parts: list[str] = []
        for _, item in sorted(enumerate(detailed), key=_sort_key):
            if not isinstance(item, dict):
                continue
            res = item.get("res")
            if isinstance(res, list) and res and isinstance(res[0], str):
                text = res[0].strip()
                if text:
                    parts.append(text)
        if parts:
            return "\n".join(parts)

    return ""


class _QianfanCallFailure(RuntimeError):
    """Internal typed failure carrying structured status/error fields for asr_usage."""

    def __init__(
        self,
        message: str,
        *,
        error_code: str,
        outcome: str,
        provider_audio_ms: int | None = None,
        provider_request_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.outcome = outcome
        self.provider_audio_ms = provider_audio_ms
        self.provider_request_id = provider_request_id


def _encode_topspeed_payload(file_data: bytes, audio_format: str) -> bytes:
    """Base64-encode audio and serialize Qianfan topspeed JSON body off the event loop."""
    payload = {
        "model": QIANFAN_MODEL_NAME,
        "rate": 16000,
        "channel": 1,
        "format": audio_format,
        "cuid": f"omh-{uuid.uuid4().hex[:24]}",
        "len": len(file_data),
        "speech": base64.b64encode(file_data).decode("ascii"),
        "enable_detail": 1,
        "enable_subtitle": 0,
        "smooth_text": 0,
        "filter_sensitive": 0,
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


class QianfanASRParser(FileParser):
    """Native Hindsight ``FileParser`` backed by Baidu AI Cloud Qianfan ``topspeed`` ASR."""

    def __init__(
        self,
        *,
        memory: Any = None,
        config: VoiceMemoryConfig | None = None,
        repository: AsrUsageRepository | None = None,
        http_client: httpx.AsyncClient | None = None,
        metrics: VoiceMemoryMetrics | None = None,
    ) -> None:
        self._memory = memory
        self._config = config or load_voice_memory_config()
        self._owns_repo = repository is None
        self._repo = repository or AsrUsageRepository(memory=memory, config=self._config)
        self._http_client = http_client
        self._owns_http_client = http_client is None
        self._http_lock = asyncio.Lock()
        self._metrics = metrics or VoiceMemoryMetrics()
        self._bg_settle_tasks: set[asyncio.Task[None]] = set()

    def name(self) -> str:
        return QIANFAN_PARSER_NAME

    def supports(self, filename: str, content_type: str | None = None) -> bool:
        return supports_audio_input(filename, content_type)

    async def _get_http_client(self) -> httpx.AsyncClient:
        if self._http_client is not None:
            return self._http_client
        async with self._http_lock:
            if self._http_client is None:
                self._http_client = httpx.AsyncClient(
                    base_url=self._config.qianfan_base_url,
                    timeout=build_asr_timeout(self._config.asr_timeout_seconds),
                )
            return self._http_client

    async def close(self) -> None:
        """Close owned HTTP client and dedicated extension DB pool (if any)."""
        first_error: BaseException | None = None
        if self._bg_settle_tasks:
            pending = tuple(self._bg_settle_tasks)
            try:
                await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), timeout=5.0)
            except BaseException:
                pass
        if self._owns_http_client and self._http_client is not None:
            client = self._http_client
            self._http_client = None
            try:
                await client.aclose()
            except BaseException as exc:
                first_error = exc
        if self._owns_repo:
            try:
                res = self._repo.close()
                if inspect.isawaitable(res):
                    await res
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    async def _safe_settle(
        self,
        usage_id: UUID | None,
        *,
        status: str,
        ended_at: datetime,
        duration_ms: int,
        provider_audio_ms: int | None = None,
        provider_request_id: str | None = None,
        error_code: str | None = None,
        error: str | None = None,
    ) -> None:
        if usage_id is None:
            return
        try:
            await self._repo.settle_attempt(
                usage_id,
                status=status,
                ended_at=ended_at,
                duration_ms=duration_ms,
                provider_audio_ms=provider_audio_ms,
                provider_request_id=provider_request_id,
                error_code=error_code,
                error=error,
            )
        except Exception:
            logger.warning("Failed to settle asr_usage row %s", usage_id, exc_info=True)

    async def _safe_settle_shielded(
        self,
        usage_id: UUID | None,
        *,
        suppress_cancel: bool = False,
        **kwargs: Any,
    ) -> None:
        if usage_id is None:
            return
        task = asyncio.create_task(self._safe_settle(usage_id, **kwargs))
        self._bg_settle_tasks.add(task)

        def _on_done(done_task: asyncio.Task[None]) -> None:
            self._bg_settle_tasks.discard(done_task)
            if not done_task.cancelled():
                done_task.exception()

        task.add_done_callback(_on_done)
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=5.0)
        except TimeoutError:
            logger.warning(
                "Timed out waiting for shielded asr_usage settlement %s; continuing in background",
                usage_id,
            )
        except asyncio.CancelledError:
            if not suppress_cancel:
                raise
        except BaseException:
            if not suppress_cancel:
                raise

    async def _finish_attempt(
        self,
        usage_id: UUID | None,
        *,
        meta: AudioMetadata,
        tenant_label: str,
        started_mono: float,
        status: str,
        outcome: str,
        provider_audio_ms: int | None = None,
        provider_request_id: str | None = None,
        error_code: str | None = None,
        error: str | None = None,
        shielded: bool = False,
        suppress_cancel: bool = False,
    ) -> None:
        ended_at = datetime.now(timezone.utc)
        elapsed_seconds = max(0.0, time.monotonic() - started_mono)
        duration_ms = round(elapsed_seconds * 1000.0)
        try:
            if shielded:
                await self._safe_settle_shielded(
                    usage_id,
                    suppress_cancel=suppress_cancel,
                    status=status,
                    ended_at=ended_at,
                    duration_ms=duration_ms,
                    provider_audio_ms=provider_audio_ms,
                    provider_request_id=provider_request_id,
                    error_code=error_code,
                    error=error,
                )
            else:
                await self._safe_settle(
                    usage_id,
                    status=status,
                    ended_at=ended_at,
                    duration_ms=duration_ms,
                    provider_audio_ms=provider_audio_ms,
                    provider_request_id=provider_request_id,
                    error_code=error_code,
                    error=error,
                )
        finally:
            self._metrics.record_asr_attempt(
                provider=QIANFAN_PROVIDER_NAME,
                model=QIANFAN_MODEL_NAME,
                audio_format=meta.audio_format,
                outcome=outcome,
                tenant=tenant_label,
                duration_seconds=elapsed_seconds,
                audio_seconds=meta.duration_seconds,
            )

    async def _call_topspeed(
        self,
        file_data: bytes,
        meta: AudioMetadata,
        api_key: str,
    ) -> tuple[str, int | None, str | None]:
        client = await self._get_http_client()
        endpoint = f"{self._config.qianfan_base_url}{QIANFAN_TOPSPEED_PATH}"
        body = await asyncio.to_thread(_encode_topspeed_payload, file_data, meta.audio_format)
        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }
        try:
            response = await client.post(endpoint, content=body, headers=headers)
        except httpx.TimeoutException as exc:
            raise _QianfanCallFailure(
                f"Qianfan ASR request timed out after {self._config.asr_timeout_seconds}s: {type(exc).__name__}",
                error_code="transcription_timeout",
                outcome="transcription_timeout",
            ) from exc
        except httpx.HTTPError as exc:
            raise _QianfanCallFailure(
                f"Qianfan ASR HTTP transport error: {type(exc).__name__}",
                error_code="transcription_failed",
                outcome="transcription_failed",
            ) from exc

        if response.status_code != 200:
            raise _QianfanCallFailure(
                f"Qianfan ASR returned HTTP {response.status_code}",
                error_code="transcription_failed",
                outcome="transcription_failed",
            )

        try:
            data = response.json()
        except ValueError as exc:
            raise _QianfanCallFailure(
                f"Qianfan ASR returned invalid JSON: {exc}",
                error_code="transcription_failed",
                outcome="transcription_failed",
            ) from exc

        if not isinstance(data, dict):
            raise _QianfanCallFailure(
                f"Qianfan ASR returned unexpected JSON type {type(data).__name__}",
                error_code="transcription_failed",
                outcome="transcription_failed",
            )

        provider_audio_ms = _extract_provider_audio_ms(data)
        provider_request_id = _extract_provider_request_id(data)

        raw_error_code = data.get("error_code", 0)
        if raw_error_code not in (0, None, "0"):
            err_msg = data.get("error_message") or data.get("error_msg") or f"error_code={raw_error_code}"
            raise _QianfanCallFailure(
                f"Qianfan ASR error ({raw_error_code}): {err_msg}",
                error_code="transcription_failed",
                outcome="transcription_failed",
                provider_audio_ms=provider_audio_ms,
                provider_request_id=provider_request_id,
            )

        transcript = _extract_transcript(data)
        if not transcript:
            raise _QianfanCallFailure(
                "Qianfan ASR returned no usable transcript",
                error_code="no_usable_transcript",
                outcome="no_usable_transcript",
                provider_audio_ms=provider_audio_ms,
                provider_request_id=provider_request_id,
            )

        return transcript, provider_audio_ms, provider_request_id

    async def convert(self, file_data: bytes, filename: str) -> str:
        """Validate audio bytes, call Qianfan ``topspeed``, record usage/metrics, and return text."""
        meta = await asyncio.to_thread(
            inspect_audio,
            file_data,
            filename,
            max_audio_seconds=self._config.max_audio_seconds,
        )

        api_key = self._config.qianfan_api_key
        if not api_key:
            raise RuntimeError("EXT_VOICE_MEMORY_QIANFAN_API_KEY is required to run qianfan_asr")

        tenant_bank = resolve_current_tenant_and_bank()
        tenant_label = tenant_bank[0] if tenant_bank is not None else resolve_current_schema_name()

        started_at = datetime.now(timezone.utc)
        started_mono = time.monotonic()
        deadline_at = compute_deadline_at(started_at, self._config.asr_timeout_seconds)

        usage_id: UUID | None = None
        if tenant_bank is not None:
            tenant_schema, bank_id, bank_internal_id = tenant_bank
            usage_id = await self._repo.insert_in_progress(
                tenant_schema=tenant_schema,
                bank_id=bank_id,
                bank_internal_id=bank_internal_id,
                provider=QIANFAN_PROVIDER_NAME,
                model=QIANFAN_MODEL_NAME,
                started_at=started_at,
                deadline_at=deadline_at,
                input_audio_ms=meta.duration_ms,
            )

        try:
            transcript, provider_audio_ms, provider_request_id = await self._call_topspeed(
                file_data,
                meta,
                api_key,
            )
        except _QianfanCallFailure as exc:
            await self._finish_attempt(
                usage_id,
                meta=meta,
                tenant_label=tenant_label,
                started_mono=started_mono,
                status="failed",
                outcome=exc.outcome,
                provider_audio_ms=exc.provider_audio_ms,
                provider_request_id=exc.provider_request_id,
                error_code=exc.error_code,
                error=str(exc),
                shielded=True,
            )
            raise RuntimeError(str(exc)) from exc
        except Exception as exc:
            await self._finish_attempt(
                usage_id,
                meta=meta,
                tenant_label=tenant_label,
                started_mono=started_mono,
                status="failed",
                outcome="transcription_failed",
                error_code="transcription_failed",
                error=f"{type(exc).__name__}: {exc}",
                shielded=True,
            )
            raise
        except BaseException as exc:
            await self._finish_attempt(
                usage_id,
                meta=meta,
                tenant_label=tenant_label,
                started_mono=started_mono,
                status="failed",
                outcome="cancelled",
                error_code="cancelled",
                error=f"{type(exc).__name__}",
                shielded=True,
                suppress_cancel=True,
            )
            raise

        await self._finish_attempt(
            usage_id,
            meta=meta,
            tenant_label=tenant_label,
            started_mono=started_mono,
            status="succeeded",
            outcome="succeeded",
            provider_audio_ms=provider_audio_ms,
            provider_request_id=provider_request_id,
            shielded=True,
        )
        return transcript


def create_qianfan_parser(memory: Any = None) -> QianfanASRParser:
    """Factory registered via ``ExtensionPackageManifest.file_parsers``."""
    return QianfanASRParser(memory=memory)
