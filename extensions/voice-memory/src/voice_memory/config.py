"""Configuration constants and environment loading for voice-memory."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

DEFAULT_QIANFAN_BASE_URL = "https://aip.baidubce.com"
DEFAULT_MAX_AUDIO_SECONDS = 3600
DEFAULT_ASR_TIMEOUT_SECONDS = 600.0
DEFAULT_USAGE_RETENTION_DAYS = 90

QIANFAN_PROVIDER_NAME = "qianfan"
QIANFAN_MODEL_NAME = "qianfan-asr-v1"
QIANFAN_PARSER_NAME = "qianfan_asr"
MAX_ASR_FILE_BYTES = 500 * 1024 * 1024

DEFAULT_CONNECT_TIMEOUT_SECONDS = 10.0
DEFAULT_WRITE_TIMEOUT_SECONDS = 120.0
DEFAULT_POOL_TIMEOUT_SECONDS = 10.0
DEFAULT_DEADLINE_GRACE_SECONDS = 30.0


def _parse_int_env(
    environ: Mapping[str, str],
    name: str,
    default: int,
    *,
    minimum: int,
) -> int:
    raw = environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid integer value for {name}: {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def _parse_float_env(
    environ: Mapping[str, str],
    name: str,
    default: float,
    *,
    minimum_exclusive: float,
) -> float:
    raw = environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"Invalid numeric value for {name}: {raw!r}") from exc
    if value <= minimum_exclusive:
        raise ValueError(f"{name} must be > {minimum_exclusive}, got {value}")
    return value


@dataclass(frozen=True)
class VoiceMemoryConfig:
    """Resolved runtime configuration for ``voice_memory``."""

    qianfan_api_key: str | None = None
    qianfan_base_url: str = DEFAULT_QIANFAN_BASE_URL
    max_audio_seconds: int = DEFAULT_MAX_AUDIO_SECONDS
    asr_timeout_seconds: float = DEFAULT_ASR_TIMEOUT_SECONDS
    usage_retention_days: int = DEFAULT_USAGE_RETENTION_DAYS
    database_url: str | None = None


def load_voice_memory_config(environ: Mapping[str, str] | None = None) -> VoiceMemoryConfig:
    """Load configuration from ``EXT_VOICE_MEMORY_*`` environment variables."""
    env = os.environ if environ is None else environ
    api_key = env.get("EXT_VOICE_MEMORY_QIANFAN_API_KEY", "").strip() or None
    base_url = (env.get("EXT_VOICE_MEMORY_QIANFAN_BASE_URL", "").strip() or DEFAULT_QIANFAN_BASE_URL).rstrip("/")
    max_audio_seconds = _parse_int_env(
        env,
        "EXT_VOICE_MEMORY_MAX_AUDIO_SECONDS",
        DEFAULT_MAX_AUDIO_SECONDS,
        minimum=1,
    )
    asr_timeout_seconds = _parse_float_env(
        env,
        "EXT_VOICE_MEMORY_ASR_TIMEOUT_SECONDS",
        DEFAULT_ASR_TIMEOUT_SECONDS,
        minimum_exclusive=0.0,
    )
    usage_retention_days = _parse_int_env(
        env,
        "EXT_VOICE_MEMORY_USAGE_RETENTION_DAYS",
        DEFAULT_USAGE_RETENTION_DAYS,
        minimum=0,
    )
    database_url = env.get("EXT_VOICE_MEMORY_DATABASE_URL", "").strip() or None
    return VoiceMemoryConfig(
        qianfan_api_key=api_key,
        qianfan_base_url=base_url,
        max_audio_seconds=max_audio_seconds,
        asr_timeout_seconds=asr_timeout_seconds,
        usage_retention_days=usage_retention_days,
        database_url=database_url,
    )


def compute_deadline_at(started_at: datetime, asr_timeout_seconds: float) -> datetime:
    """Return deadline timestamp beyond which an ``in_progress`` attempt surfaces as ``unknown``."""
    ts = started_at if started_at.tzinfo is not None else started_at.replace(tzinfo=timezone.utc)
    budget_seconds = (
        DEFAULT_CONNECT_TIMEOUT_SECONDS
        + DEFAULT_WRITE_TIMEOUT_SECONDS
        + asr_timeout_seconds
        + DEFAULT_DEADLINE_GRACE_SECONDS
    )
    return ts + timedelta(seconds=budget_seconds)
