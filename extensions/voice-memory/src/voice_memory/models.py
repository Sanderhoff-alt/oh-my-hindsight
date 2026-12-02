"""Pydantic response schemas for ASR usage list and stats APIs."""

from __future__ import annotations

from pydantic import BaseModel


class AsrUsageEntry(BaseModel):
    """Single ASR usage record returned by the per-bank list endpoint."""

    id: str
    tenant_schema: str
    bank_id: str
    bank_internal_id: str
    provider: str
    model: str
    status: str
    started_at: str
    ended_at: str | None = None
    deadline_at: str
    duration_ms: int | None = None
    input_audio_ms: int
    provider_audio_ms: int | None = None
    provider_request_id: str | None = None
    error_code: str | None = None
    error: str | None = None


class AsrUsageListResponse(BaseModel):
    """Paginated list of ASR usage records aligned with ``LLMRequestListResponse``."""

    bank_id: str
    total: int
    limit: int
    offset: int
    items: list[AsrUsageEntry]
    retention_days: int | None = None


class AsrUsageSeriesSums(BaseModel):
    """Per-model or per-provider aggregate counters within a bucket or total."""

    attempts: int
    input_audio_ms: int
    provider_audio_ms: int
    provider_duration_count: int


class AsrUsageStatsBucket(BaseModel):
    """Single time bucket in ASR usage stats."""

    time: str
    statuses: dict[str, int]
    total: int
    input_audio_ms: int
    provider_audio_ms: int
    provider_duration_count: int
    series: dict[str, AsrUsageSeriesSums] | None = None


class AsrUsageStatsTotals(BaseModel):
    """Aggregate totals across the queried ASR usage window."""

    statuses: dict[str, int]
    total: int
    input_audio_ms: int
    provider_audio_ms: int
    provider_duration_count: int
    series: dict[str, AsrUsageSeriesSums] | None = None


class AsrUsageStatsResponse(BaseModel):
    """ASR usage counts and audio duration sums grouped by time bucket."""

    bank_id: str
    period: str
    trunc: str
    start: str
    buckets: list[AsrUsageStatsBucket]
    totals: AsrUsageStatsTotals
    retention_days: int | None = None
