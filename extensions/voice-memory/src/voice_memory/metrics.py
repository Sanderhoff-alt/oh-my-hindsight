"""Lazy OpenTelemetry metrics for voice-memory."""

from __future__ import annotations

import threading
from typing import Any

from opentelemetry import metrics

METER_NAME = "voice_memory"
ASR_DURATION_BUCKET_BOUNDARIES: tuple[float, ...] = (
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
    20.0,
    40.0,
    60.0,
    120.0,
    300.0,
    600.0,
)


class VoiceMemoryMetrics:
    """Lazy OTel instruments re-bound transparently if the global MeterProvider changes."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._provider: Any = None
        self._asr_calls: Any = None
        self._asr_duration: Any = None
        self._asr_audio_seconds: Any = None

    def _ensure_instruments(self) -> tuple[Any, Any, Any]:
        provider = metrics.get_meter_provider()
        if provider is not self._provider or self._asr_calls is None:
            with self._lock:
                provider = metrics.get_meter_provider()
                if provider is not self._provider or self._asr_calls is None:
                    meter = metrics.get_meter(METER_NAME)
                    self._asr_calls = meter.create_counter(
                        name="voice_memory.asr.calls",
                        description="Total ASR transcription attempts executed by voice-memory",
                        unit="calls",
                    )
                    self._asr_duration = meter.create_histogram(
                        name="voice_memory.asr.duration",
                        description="Duration of Qianfan ASR requests in seconds",
                        unit="s",
                        explicit_bucket_boundaries_advisory=ASR_DURATION_BUCKET_BOUNDARIES,
                    )
                    self._asr_audio_seconds = meter.create_counter(
                        name="voice_memory.asr.audio_duration",
                        description="Cumulative audio duration processed by ASR in seconds",
                        unit="s",
                    )
                    self._provider = provider
        return self._asr_calls, self._asr_duration, self._asr_audio_seconds

    def record_asr_attempt(
        self,
        *,
        provider: str,
        model: str,
        audio_format: str,
        outcome: str,
        tenant: str,
        duration_seconds: float,
        audio_seconds: float,
    ) -> None:
        """Record ASR attempt count, request latency, and processed audio seconds."""
        asr_calls, asr_duration, asr_audio_seconds = self._ensure_instruments()
        attrs = {
            "provider": provider,
            "model": model,
            "format": audio_format,
            "outcome": outcome,
            "tenant": tenant,
        }
        asr_calls.add(1, attrs)
        asr_duration.record(max(0.0, duration_seconds), attrs)
        asr_audio_seconds.add(max(0.0, audio_seconds), attrs)
