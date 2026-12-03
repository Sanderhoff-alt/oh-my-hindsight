"""PostgreSQL repository for _omh_voice_memory.asr_usage."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Literal
from uuid import UUID

import asyncpg
from hindsight_api.config import get_config
from hindsight_api.db_url import to_libpq_url
from hindsight_api.engine.bank_life import _job_bank
from hindsight_api.engine.db_utils import acquire_with_retry
from hindsight_api.engine.schema import fq_table
from hindsight_api.schema_context import get_current_schema

from voice_memory.config import VoiceMemoryConfig, load_voice_memory_config
from voice_memory.models import (
    AsrUsageEntry,
    AsrUsageListResponse,
    AsrUsageSeriesSums,
    AsrUsageStatsBucket,
    AsrUsageStatsResponse,
    AsrUsageStatsTotals,
)

logger = logging.getLogger(__name__)

ASR_USAGE_TABLE = "_omh_voice_memory.asr_usage"
_PRUNE_INTERVAL_SECONDS = 300.0
_PRUNE_CATCHUP_INTERVAL_SECONDS = 5.0
_PRUNE_BATCH_SIZE = 1000


def normalize_utc(dt: datetime) -> datetime:
    """Return a timezone-aware UTC datetime."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def resolve_current_tenant_and_bank() -> tuple[str, str, UUID] | None:
    """Read active `(tenant_schema, bank_id, bank_internal_id)` from Hindsight ContextVars."""
    bound = _job_bank.get()
    if bound is None:
        return None
    schema = get_current_schema() or get_config().database_schema or "public"
    return schema, bound.bank_id, UUID(str(bound.internal_id))


def resolve_current_schema_name() -> str:
    """Resolve current PostgreSQL schema name, falling back to configured default."""
    return get_current_schema() or get_config().database_schema or "public"


async def resolve_bank_internal_id(memory: Any, bank_id: str) -> UUID | None:
    """Look up current ``banks.internal_id`` in the already-authenticated tenant schema."""
    pool = getattr(memory, "_pool", None)
    if pool is None:
        raise RuntimeError("MemoryEngine database pool is not initialized")
    table = fq_table("banks")
    async with acquire_with_retry(pool) as conn:
        value = await conn.fetchval(f"SELECT internal_id FROM {table} WHERE bank_id = $1", bank_id)
    if value is None:
        return None
    return UUID(str(value))


class AsrUsageRepository:
    """Persistence and billing query repository for ``_omh_voice_memory.asr_usage``."""

    def __init__(
        self,
        memory: Any = None,
        config: VoiceMemoryConfig | None = None,
    ) -> None:
        self._memory = memory
        self._config = config or load_voice_memory_config()
        self._owned_pool: asyncpg.Pool | None = None
        self._pool_lock = asyncio.Lock()
        self._next_prune_monotonic: float = 0.0
        self._prune_task: asyncio.Task[None] | None = None

    @property
    def retention_days(self) -> int | None:
        """Configured retention window in days, or None when auto-pruning is disabled."""
        return self._config.usage_retention_days if self._config.usage_retention_days > 0 else None

    async def _get_pool(self) -> Any:
        ext_url = self._config.database_url
        if ext_url:
            async with self._pool_lock:
                if self._owned_pool is None:
                    libpq_url = to_libpq_url(ext_url)
                    self._owned_pool = await asyncpg.create_pool(
                        libpq_url,
                        min_size=1,
                        max_size=5,
                        statement_cache_size=0,
                    )
                return self._owned_pool

        pool = getattr(self._memory, "_pool", None)
        if pool is None:
            raise RuntimeError(
                "No database pool available for AsrUsageRepository "
                "(MemoryEngine._pool is uninitialized and EXT_VOICE_MEMORY_DATABASE_URL is unset)"
            )
        return pool

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[Any]:
        """Acquire a PostgreSQL connection from the configured pool."""
        pool = await self._get_pool()
        async with acquire_with_retry(pool) as conn:
            yield conn

    async def close(self) -> None:
        """Close the dedicated extension pool if one was opened (never closes ``memory._pool``)."""
        prune_task = self._prune_task
        self._prune_task = None
        if prune_task is not None and not prune_task.done():
            prune_task.cancel()
            try:
                await prune_task
            except BaseException:
                pass
        async with self._pool_lock:
            pool = self._owned_pool
            self._owned_pool = None
        if pool is not None:
            await pool.close()

    async def prune_expired(
        self,
        *,
        now: datetime | None = None,
        batch_size: int = _PRUNE_BATCH_SIZE,
        max_batches: int | None = None,
    ) -> int:
        """Delete rows older than ``usage_retention_days`` in bounded ``SKIP LOCKED`` batches."""
        days = self._config.usage_retention_days
        if days <= 0:
            return 0
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        ref_now = normalize_utc(now) if now is not None else datetime.now(timezone.utc)
        cutoff = ref_now - timedelta(days=days)
        total_deleted = 0
        batches = 0
        while max_batches is None or batches < max_batches:
            async with self.acquire() as conn:
                status_tag = await conn.execute(
                    f"""
                    DELETE FROM {ASR_USAGE_TABLE}
                    WHERE id IN (
                        SELECT id
                        FROM {ASR_USAGE_TABLE}
                        WHERE started_at < $1
                        ORDER BY started_at ASC
                        LIMIT $2
                        FOR UPDATE SKIP LOCKED
                    )
                    """,
                    cutoff,
                    batch_size,
                )
            # asyncpg command tag format: "DELETE <count>"
            try:
                deleted = int(str(status_tag).rsplit(" ", 1)[-1])
            except (ValueError, IndexError):
                deleted = 0
            total_deleted += deleted
            batches += 1
            if deleted < batch_size:
                break
        return total_deleted

    async def _run_background_prune(self, *, now: datetime | None = None) -> None:
        try:
            deleted = await self.prune_expired(now=now, batch_size=_PRUNE_BATCH_SIZE, max_batches=1)
            cooldown = (
                _PRUNE_CATCHUP_INTERVAL_SECONDS
                if deleted >= _PRUNE_BATCH_SIZE
                else _PRUNE_INTERVAL_SECONDS
            )
            self._next_prune_monotonic = time.monotonic() + cooldown
        except asyncio.CancelledError:
            raise
        except Exception:
            self._next_prune_monotonic = time.monotonic() + _PRUNE_INTERVAL_SECONDS
            logger.warning("Failed to prune expired _omh_voice_memory.asr_usage rows", exc_info=True)

    def _schedule_prune_expired(self, *, now: datetime | None = None) -> None:
        """Opportunistically schedule a single bounded background prune batch if cooldown elapsed."""
        if self._config.usage_retention_days <= 0:
            return
        if self._prune_task is not None and not self._prune_task.done():
            return
        if time.monotonic() < self._next_prune_monotonic:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(self._run_background_prune(now=now))
        self._prune_task = task

        def _on_done(done_task: asyncio.Task[None]) -> None:
            if self._prune_task is done_task:
                self._prune_task = None
            if not done_task.cancelled():
                done_task.exception()

        task.add_done_callback(_on_done)

    async def insert_in_progress(
        self,
        *,
        tenant_schema: str,
        bank_id: str,
        bank_internal_id: UUID,
        provider: str,
        model: str,
        started_at: datetime,
        deadline_at: datetime,
        input_audio_ms: int,
    ) -> UUID:
        """Insert a new ``in_progress`` attempt row and return its UUID."""
        self._schedule_prune_expired(now=started_at)
        async with self.acquire() as conn:
            row_id = await conn.fetchval(
                f"""
                INSERT INTO {ASR_USAGE_TABLE} (
                    tenant_schema,
                    bank_id,
                    bank_internal_id,
                    provider,
                    model,
                    status,
                    started_at,
                    deadline_at,
                    input_audio_ms
                )
                VALUES ($1, $2, $3, $4, $5, 'in_progress', $6, $7, $8)
                RETURNING id
                """,
                tenant_schema,
                bank_id,
                bank_internal_id,
                provider,
                model,
                normalize_utc(started_at),
                normalize_utc(deadline_at),
                input_audio_ms,
            )
        return UUID(str(row_id))

    async def settle_attempt(
        self,
        usage_id: UUID,
        *,
        status: str,
        ended_at: datetime,
        duration_ms: int,
        provider_audio_ms: int | None = None,
        provider_request_id: str | None = None,
        error_code: str | None = None,
        error: str | None = None,
    ) -> bool:
        """Idempotently settle an ``in_progress`` row to its terminal status."""
        async with self.acquire() as conn:
            result = await conn.execute(
                f"""
                UPDATE {ASR_USAGE_TABLE}
                SET status = $2,
                    ended_at = $3,
                    duration_ms = $4,
                    provider_audio_ms = COALESCE($5, provider_audio_ms),
                    provider_request_id = COALESCE($6, provider_request_id),
                    error_code = $7,
                    error = $8
                WHERE id = $1
                  AND status = 'in_progress'
                """,
                usage_id,
                status,
                normalize_utc(ended_at),
                duration_ms,
                provider_audio_ms,
                provider_request_id,
                error_code,
                error,
            )
        return str(result).endswith("1")

    async def list_usage(
        self,
        *,
        tenant_schema: str,
        bank_id: str,
        bank_internal_id: UUID | None,
        provider: str | None = None,
        model: str | None = None,
        status: str | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
        now: datetime | None = None,
    ) -> AsrUsageListResponse:
        """List ASR usage rows for a single bank instance, newest first."""
        ref_now = normalize_utc(now) if now is not None else datetime.now(timezone.utc)
        self._schedule_prune_expired(now=ref_now)
        if bank_internal_id is None:
            return AsrUsageListResponse(
                bank_id=bank_id,
                total=0,
                limit=limit,
                offset=offset,
                items=[],
                retention_days=self.retention_days,
            )

        where_clauses = ["tenant_schema = $1", "bank_internal_id = $2"]
        where_params: list[Any] = [tenant_schema, bank_internal_id]
        idx = 3

        if provider:
            where_clauses.append(f"provider = ${idx}")
            where_params.append(provider)
            idx += 1
        if model:
            where_clauses.append(f"model = ${idx}")
            where_params.append(model)
            idx += 1
        if status:
            now_where_idx = idx
            status_idx = idx + 1
            where_clauses.append(
                f"(CASE WHEN status = 'in_progress' AND deadline_at < ${now_where_idx}::timestamptz "
                f"THEN 'unknown' ELSE status END) = ${status_idx}"
            )
            where_params.extend([ref_now, status])
            idx += 2
        if start_date is not None:
            where_clauses.append(f"started_at >= ${idx}::timestamptz")
            where_params.append(normalize_utc(start_date))
            idx += 1
        if end_date is not None:
            where_clauses.append(f"started_at < ${idx}::timestamptz")
            where_params.append(normalize_utc(end_date))
            idx += 1

        where_sql = " AND ".join(where_clauses)
        now_select_idx = idx
        limit_idx = idx + 1
        offset_idx = idx + 2
        async with self.acquire() as conn:
            total = int(
                await conn.fetchval(
                    f"SELECT COUNT(*) FROM {ASR_USAGE_TABLE} WHERE {where_sql}",
                    *where_params,
                )
            )
            rows = await conn.fetch(
                f"""
                SELECT id,
                       tenant_schema,
                       bank_id,
                       bank_internal_id,
                       provider,
                       model,
                       (CASE WHEN status = 'in_progress' AND deadline_at < ${now_select_idx}::timestamptz THEN 'unknown' ELSE status END) AS effective_status,
                       started_at,
                       ended_at,
                       deadline_at,
                       duration_ms,
                       input_audio_ms,
                       provider_audio_ms,
                       provider_request_id,
                       error_code,
                       error
                FROM {ASR_USAGE_TABLE}
                WHERE {where_sql}
                ORDER BY started_at DESC, id DESC
                LIMIT ${limit_idx} OFFSET ${offset_idx}
                """,
                *where_params,
                ref_now,
                limit,
                offset,
            )

        items = [
            AsrUsageEntry(
                id=str(row["id"]),
                tenant_schema=row["tenant_schema"],
                bank_id=row["bank_id"],
                bank_internal_id=str(row["bank_internal_id"]),
                provider=row["provider"],
                model=row["model"],
                status=row["effective_status"],
                started_at=row["started_at"].isoformat(),
                ended_at=row["ended_at"].isoformat() if row["ended_at"] is not None else None,
                deadline_at=row["deadline_at"].isoformat(),
                duration_ms=row["duration_ms"],
                input_audio_ms=int(row["input_audio_ms"]),
                provider_audio_ms=int(row["provider_audio_ms"]) if row["provider_audio_ms"] is not None else None,
                provider_request_id=row["provider_request_id"],
                error_code=row["error_code"],
                error=row["error"],
            )
            for row in rows
        ]
        return AsrUsageListResponse(
            bank_id=bank_id,
            total=total,
            limit=limit,
            offset=offset,
            items=items,
            retention_days=self.retention_days,
        )

    async def get_usage_stats(
        self,
        *,
        tenant_schema: str,
        bank_id: str,
        bank_internal_id: UUID | None,
        period: Literal["1d", "7d", "30d"] = "7d",
        split_by: Literal["model", "provider"] | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        now: datetime | None = None,
    ) -> AsrUsageStatsResponse:
        """Aggregate ASR usage attempts and audio duration sums over time buckets."""
        if split_by not in (None, "model", "provider"):
            raise ValueError(f"Unsupported split_by {split_by!r}; expected 'model' or 'provider'")

        ref_now = normalize_utc(now) if now is not None else datetime.now(timezone.utc)
        if start_date is not None or end_date is not None:
            if start_date is not None and end_date is not None and normalize_utc(start_date) >= normalize_utc(end_date):
                raise ValueError("start_date must be earlier than end_date")
            effective_period = "custom"
            trunc = "day"
            effective_end = normalize_utc(end_date) if end_date is not None else None
            effective_start = (
                normalize_utc(start_date)
                if start_date is not None
                else effective_end - timedelta(days=7)  # type: ignore[operator]
            )
        else:
            effective_period = period
            effective_end = None
            if period == "1d":
                trunc = "hour"
                effective_start = ref_now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=23)
            elif period == "30d":
                trunc = "day"
                effective_start = ref_now - timedelta(days=30)
            else:
                trunc = "day"
                effective_start = ref_now - timedelta(days=7)

        self._schedule_prune_expired(now=ref_now)

        empty_totals = AsrUsageStatsTotals(
            statuses={},
            total=0,
            input_audio_ms=0,
            provider_audio_ms=0,
            provider_duration_count=0,
            series={} if split_by else None,
        )
        if bank_internal_id is None:
            return AsrUsageStatsResponse(
                bank_id=bank_id,
                period=effective_period,
                trunc=trunc,
                start=effective_start.isoformat(),
                buckets=[],
                totals=empty_totals,
                retention_days=self.retention_days,
            )

        effective_status_sql = (
            "CASE WHEN status = 'in_progress' AND deadline_at < $1::timestamptz THEN 'unknown' ELSE status END"
        )
        where_clauses = ["tenant_schema = $2", "bank_internal_id = $3", "started_at >= $4"]
        params: list[Any] = [ref_now, tenant_schema, bank_internal_id, effective_start]
        if effective_end is not None:
            where_clauses.append("started_at < $5")
            params.append(effective_end)
        where_sql = " AND ".join(where_clauses)

        # split_by is validated strictly above against ('model', 'provider').
        series_sql = f"COALESCE({split_by}, 'unknown')" if split_by else "''"

        async with self.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT date_trunc('{trunc}', started_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS bucket,
                       ({effective_status_sql}) AS effective_status,
                       {series_sql} AS series_key,
                       COUNT(*) AS attempts,
                       COALESCE(SUM(input_audio_ms), 0) AS input_audio_ms,
                       COALESCE(SUM(provider_audio_ms), 0) AS provider_audio_ms,
                       COUNT(provider_audio_ms) AS provider_duration_count
                FROM {ASR_USAGE_TABLE}
                WHERE {where_sql}
                GROUP BY bucket, effective_status, series_key
                ORDER BY bucket ASC
                """,
                *params,
            )

        buckets_order: list[str] = []
        bucket_statuses: dict[str, dict[str, int]] = {}
        bucket_sums: dict[str, dict[str, int]] = {}
        bucket_series: dict[str, dict[str, AsrUsageSeriesSums]] = {}

        total_statuses: dict[str, int] = {}
        total_attempts = 0
        total_input_ms = 0
        total_provider_ms = 0
        total_provider_count = 0
        total_series: dict[str, AsrUsageSeriesSums] = {}

        for row in rows:
            key = row["bucket"].isoformat()
            if key not in bucket_statuses:
                buckets_order.append(key)
                bucket_statuses[key] = {}
                bucket_sums[key] = {
                    "total": 0,
                    "input_audio_ms": 0,
                    "provider_audio_ms": 0,
                    "provider_duration_count": 0,
                }
                bucket_series[key] = {}

            eff_status = row["effective_status"]
            attempts = int(row["attempts"])
            in_ms = int(row["input_audio_ms"])
            prov_ms = int(row["provider_audio_ms"])
            prov_count = int(row["provider_duration_count"])

            bucket_statuses[key][eff_status] = bucket_statuses[key].get(eff_status, 0) + attempts
            b_sum = bucket_sums[key]
            b_sum["total"] += attempts
            b_sum["input_audio_ms"] += in_ms
            b_sum["provider_audio_ms"] += prov_ms
            b_sum["provider_duration_count"] += prov_count

            total_statuses[eff_status] = total_statuses.get(eff_status, 0) + attempts
            total_attempts += attempts
            total_input_ms += in_ms
            total_provider_ms += prov_ms
            total_provider_count += prov_count

            if split_by:
                s_key = row["series_key"]
                b_entry = bucket_series[key].setdefault(
                    s_key,
                    AsrUsageSeriesSums(
                        attempts=0,
                        input_audio_ms=0,
                        provider_audio_ms=0,
                        provider_duration_count=0,
                    ),
                )
                b_entry.attempts += attempts
                b_entry.input_audio_ms += in_ms
                b_entry.provider_audio_ms += prov_ms
                b_entry.provider_duration_count += prov_count

                t_entry = total_series.setdefault(
                    s_key,
                    AsrUsageSeriesSums(
                        attempts=0,
                        input_audio_ms=0,
                        provider_audio_ms=0,
                        provider_duration_count=0,
                    ),
                )
                t_entry.attempts += attempts
                t_entry.input_audio_ms += in_ms
                t_entry.provider_audio_ms += prov_ms
                t_entry.provider_duration_count += prov_count

        return AsrUsageStatsResponse(
            bank_id=bank_id,
            period=effective_period,
            trunc=trunc,
            start=effective_start.isoformat(),
            buckets=[
                AsrUsageStatsBucket(
                    time=key,
                    statuses=bucket_statuses[key],
                    total=bucket_sums[key]["total"],
                    input_audio_ms=bucket_sums[key]["input_audio_ms"],
                    provider_audio_ms=bucket_sums[key]["provider_audio_ms"],
                    provider_duration_count=bucket_sums[key]["provider_duration_count"],
                    series=bucket_series[key] if split_by else None,
                )
                for key in buckets_order
            ],
            totals=AsrUsageStatsTotals(
                statuses=total_statuses,
                total=total_attempts,
                input_audio_ms=total_input_ms,
                provider_audio_ms=total_provider_ms,
                provider_duration_count=total_provider_count,
                series=total_series if split_by else None,
            ),
            retention_days=self.retention_days,
        )
