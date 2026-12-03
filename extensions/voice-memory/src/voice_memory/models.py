"""Pydantic response schemas for ASR usage list and stats APIs."""

from __future__ import annotations

from pydantic import BaseModel


class AsrUsageEntry(BaseModel):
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
    bank_id: str
    total: int
    limit: int
    offset: int
    items: list[AsrUsageEntry]
    retention_days: int | None = None


class AsrUsageSeriesSums(BaseModel):
    attempts: int
    input_audio_ms: int
    provider_audio_ms: int
    provider_duration_count: int


class AsrUsageStatsBucket(BaseModel):
    time: str
    statuses: dict[str, int]
    total: int
    input_audio_ms: int
    provider_audio_ms: int
    provider_duration_count: int
    series: dict[str, AsrUsageSeriesSums] | None = None


class AsrUsageStatsTotals(BaseModel):
    statuses: dict[str, int]
    total: int
    input_audio_ms: int
    provider_audio_ms: int
    provider_duration_count: int
    series: dict[str, AsrUsageSeriesSums] | None = None


class AsrUsageStatsResponse(BaseModel):
    bank_id: str
    period: str
    trunc: str
    start: str
    buckets: list[AsrUsageStatsBucket]
    totals: AsrUsageStatsTotals
    retention_days: int | None = None
