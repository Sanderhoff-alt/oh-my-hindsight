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
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _utc_or_now(dt: datetime | None) -> datetime:
    return normalize_utc(dt) if dt is not None else datetime.now(timezone.utc)


def _effective_status_sql(now_param: str) -> str:
    return f"CASE WHEN status = 'in_progress' AND deadline_at < {now_param}::timestamptz THEN 'unknown' ELSE status END"


def _build_usage_where(
    tenant_schema: str,
    bank_internal_id: UUID,
    *,
    ref_now: datetime,
    provider: str | None = None,
    model: str | None = None,
    status: str | None = None,
    start_date: datetime | None = None,
    end_date: datetime | None = None,
    initial_params: list[Any] | None = None,
) -> tuple[str, list[Any]]:
    params: list[Any] = list(initial_params or [])
    clauses: list[str] = []

    def _add(expr_tpl: str, *vals: Any) -> None:
        base = len(params) + 1
        clauses.append(expr_tpl.format(*(f"${base + i}" for i in range(len(vals)))))
        params.extend(vals)

    _add("tenant_schema = {0}", tenant_schema)
    _add("bank_internal_id = {0}", bank_internal_id)
    if provider:
        _add("provider = {0}", provider)
    if model:
        _add("model = {0}", model)
    if status:
        _add(f"({_effective_status_sql('{0}')}) = {{1}}", ref_now, status)
    if start_date is not None:
        _add("started_at >= {0}::timestamptz", normalize_utc(start_date))
    if end_date is not None:
        _add("started_at < {0}::timestamptz", normalize_utc(end_date))
    return " AND ".join(clauses), params


def _accumulate_rollup(
    acc: AsrUsageStatsTotals,
    eff_status: str,
    attempts: int,
    in_ms: int,
    prov_ms: int,
    prov_count: int,
    series_key: str | None,
) -> None:
    acc.statuses[eff_status] = acc.statuses.get(eff_status, 0) + attempts
    acc.total += attempts
    acc.input_audio_ms += in_ms
    acc.provider_audio_ms += prov_ms
    acc.provider_duration_count += prov_count
    if series_key is not None and acc.series is not None:
        s = acc.series.setdefault(
            series_key,
            AsrUsageSeriesSums(attempts=0, input_audio_ms=0, provider_audio_ms=0, provider_duration_count=0),
        )
        s.attempts += attempts
        s.input_audio_ms += in_ms
        s.provider_audio_ms += prov_ms
        s.provider_duration_count += prov_count


def resolve_current_schema_name() -> str:
    """Resolve current PostgreSQL schema name, falling back to configured default."""
    return get_current_schema() or get_config().database_schema or "public"


def resolve_current_tenant_and_bank() -> tuple[str, str, UUID] | None:
    """Read active `(tenant_schema, bank_id, bank_internal_id)` from Hindsight ContextVars."""
    if (bound := _job_bank.get()) is None:
        return None
    return resolve_current_schema_name(), bound.bank_id, UUID(str(bound.internal_id))


async def resolve_bank_internal_id(memory: Any, bank_id: str) -> UUID | None:
    """Look up current ``banks.internal_id`` in the already-authenticated tenant schema."""
    if (pool := getattr(memory, "_pool", None)) is None:
        raise RuntimeError("MemoryEngine database pool is not initialized")
    async with acquire_with_retry(pool) as conn:
        value = await conn.fetchval(f"SELECT internal_id FROM {fq_table('banks')} WHERE bank_id = $1", bank_id)
    return UUID(str(value)) if value is not None else None


class AsrUsageRepository:
    """Persistence and billing query repository for ``_omh_voice_memory.asr_usage``."""

    def __init__(self, memory: Any = None, config: VoiceMemoryConfig | None = None) -> None:
        self._memory = memory
        self._config = config or load_voice_memory_config()
        self._owned_pool: asyncpg.Pool | None = None
        self._pool_lock = asyncio.Lock()
        self._next_prune_monotonic: float = 0.0
        self._prune_task: asyncio.Task[None] | None = None

    @property
    def retention_days(self) -> int | None:
        return self._config.usage_retention_days if self._config.usage_retention_days > 0 else None

    async def _get_pool(self) -> Any:
        if ext_url := self._config.database_url:
            async with self._pool_lock:
                if self._owned_pool is None:
                    self._owned_pool = await asyncpg.create_pool(
                        to_libpq_url(ext_url), min_size=1, max_size=5, statement_cache_size=0
                    )
                return self._owned_pool
        if (pool := getattr(self._memory, "_pool", None)) is None:
            raise RuntimeError(
                "No database pool available for AsrUsageRepository "
                "(MemoryEngine._pool is uninitialized and EXT_VOICE_MEMORY_DATABASE_URL is unset)"
            )
        return pool

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[Any]:
        async with acquire_with_retry(await self._get_pool()) as conn:
            yield conn

    async def close(self) -> None:
        """Close the dedicated extension pool if one was opened (never closes ``memory._pool``)."""
        prune_task, self._prune_task = self._prune_task, None
        if prune_task is not None and not prune_task.done():
            prune_task.cancel()
            try:
                await prune_task
            except BaseException:
                pass
        async with self._pool_lock:
            pool, self._owned_pool = self._owned_pool, None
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
        if (days := self._config.usage_retention_days) <= 0:
            return 0
        if batch_size < 1:
            raise ValueError("batch_size must be >= 1")
        cutoff = _utc_or_now(now) - timedelta(days=days)
        total_deleted, batches = 0, 0
        while max_batches is None or batches < max_batches:
            async with self.acquire() as conn:
                tag = await conn.execute(
                    f"DELETE FROM {ASR_USAGE_TABLE} WHERE id IN ("
                    f"SELECT id FROM {ASR_USAGE_TABLE} WHERE started_at < $1 ORDER BY started_at ASC LIMIT $2 FOR UPDATE SKIP LOCKED)",
                    cutoff,
                    batch_size,
                )
            try:
                deleted = int(str(tag).rsplit(" ", 1)[-1])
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
            cooldown = _PRUNE_CATCHUP_INTERVAL_SECONDS if deleted >= _PRUNE_BATCH_SIZE else _PRUNE_INTERVAL_SECONDS
            self._next_prune_monotonic = time.monotonic() + cooldown
        except asyncio.CancelledError:
            raise
        except Exception:
            self._next_prune_monotonic = time.monotonic() + _PRUNE_INTERVAL_SECONDS
            logger.warning("Failed to prune expired _omh_voice_memory.asr_usage rows", exc_info=True)

    def _schedule_prune_expired(self, *, now: datetime | None = None) -> None:
        if (
            self._config.usage_retention_days <= 0
            or (self._prune_task is not None and not self._prune_task.done())
            or time.monotonic() < self._next_prune_monotonic
        ):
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
                f"INSERT INTO {ASR_USAGE_TABLE} ("
                "tenant_schema, bank_id, bank_internal_id, provider, model, status, started_at, deadline_at, input_audio_ms"
                ") VALUES ($1, $2, $3, $4, $5, 'in_progress', $6, $7, $8) RETURNING id",
                tenant_schema, bank_id, bank_internal_id, provider, model,
                normalize_utc(started_at), normalize_utc(deadline_at), input_audio_ms,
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
                f"UPDATE {ASR_USAGE_TABLE} SET status = $2, ended_at = $3, duration_ms = $4, "
                "provider_audio_ms = COALESCE($5, provider_audio_ms), "
                "provider_request_id = COALESCE($6, provider_request_id), error_code = $7, error = $8 "
                "WHERE id = $1 AND status = 'in_progress'",
                usage_id, status, normalize_utc(ended_at), duration_ms,
                provider_audio_ms, provider_request_id, error_code, error,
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
        ref_now = _utc_or_now(now)
        self._schedule_prune_expired(now=ref_now)
        if bank_internal_id is None:
            return AsrUsageListResponse(
                bank_id=bank_id, total=0, limit=limit, offset=offset, items=[], retention_days=self.retention_days
            )

        where_sql, where_params = _build_usage_where(
            tenant_schema, bank_internal_id,
            ref_now=ref_now, provider=provider, model=model, status=status, start_date=start_date, end_date=end_date,
        )
        n = len(where_params)
        eff_sql = _effective_status_sql(f"${n + 1}")
        async with self.acquire() as conn:
            total = int(await conn.fetchval(f"SELECT COUNT(*) FROM {ASR_USAGE_TABLE} WHERE {where_sql}", *where_params))
            rows = await conn.fetch(
                f"SELECT id, tenant_schema, bank_id, bank_internal_id, provider, model, ({eff_sql}) AS effective_status, "
                "started_at, ended_at, deadline_at, duration_ms, input_audio_ms, provider_audio_ms, "
                f"provider_request_id, error_code, error FROM {ASR_USAGE_TABLE} WHERE {where_sql} "
                f"ORDER BY started_at DESC, id DESC LIMIT ${n + 2} OFFSET ${n + 3}",
                *where_params, ref_now, limit, offset,
            )

        items = [
            AsrUsageEntry(
                id=str(r["id"]),
                tenant_schema=r["tenant_schema"],
                bank_id=r["bank_id"],
                bank_internal_id=str(r["bank_internal_id"]),
                provider=r["provider"],
                model=r["model"],
                status=r["effective_status"],
                started_at=r["started_at"].isoformat(),
                ended_at=r["ended_at"].isoformat() if r["ended_at"] is not None else None,
                deadline_at=r["deadline_at"].isoformat(),
                duration_ms=r["duration_ms"],
                input_audio_ms=int(r["input_audio_ms"]),
                provider_audio_ms=int(r["provider_audio_ms"]) if r["provider_audio_ms"] is not None else None,
                provider_request_id=r["provider_request_id"],
                error_code=r["error_code"],
                error=r["error"],
            )
            for r in rows
        ]
        return AsrUsageListResponse(
            bank_id=bank_id, total=total, limit=limit, offset=offset, items=items, retention_days=self.retention_days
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

        ref_now = _utc_or_now(now)
        if start_date is not None or end_date is not None:
            if start_date is not None and end_date is not None and normalize_utc(start_date) >= normalize_utc(end_date):
                raise ValueError("start_date must be earlier than end_date")
            effective_period, trunc = "custom", "day"
            effective_end = normalize_utc(end_date) if end_date is not None else None
            if start_date is not None:
                effective_start = normalize_utc(start_date)
            else:
                assert effective_end is not None
                effective_start = effective_end - timedelta(days=7)
        else:
            effective_period, effective_end = period, None
            if period == "1d":
                trunc, effective_start = "hour", ref_now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=23)
            else:
                trunc, effective_start = "day", ref_now - timedelta(days=30 if period == "30d" else 7)

        self._schedule_prune_expired(now=ref_now)
        new_rollup = lambda: AsrUsageStatsTotals(  # noqa: E731
            statuses={}, total=0, input_audio_ms=0, provider_audio_ms=0, provider_duration_count=0,
            series={} if split_by else None,
        )
        totals = new_rollup()
        if bank_internal_id is None:
            return AsrUsageStatsResponse(
                bank_id=bank_id, period=effective_period, trunc=trunc, start=effective_start.isoformat(),
                buckets=[], totals=totals, retention_days=self.retention_days,
            )

        where_sql, params = _build_usage_where(
            tenant_schema, bank_internal_id,
            ref_now=ref_now, start_date=effective_start, end_date=effective_end, initial_params=[ref_now],
        )
        series_sql = f"COALESCE({split_by}, 'unknown')" if split_by else "''"
        async with self.acquire() as conn:
            rows = await conn.fetch(
                f"SELECT date_trunc('{trunc}', started_at AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' AS bucket, "
                f"({_effective_status_sql('$1')}) AS effective_status, {series_sql} AS series_key, "
                "COUNT(*) AS attempts, COALESCE(SUM(input_audio_ms), 0) AS input_audio_ms, "
                f"COALESCE(SUM(provider_audio_ms), 0) AS provider_audio_ms, COUNT(provider_audio_ms) AS provider_duration_count "
                f"FROM {ASR_USAGE_TABLE} WHERE {where_sql} GROUP BY bucket, effective_status, series_key ORDER BY bucket ASC",
                *params,
            )

        by_bucket: dict[str, AsrUsageStatsTotals] = {}
        for row in rows:
            key = row["bucket"].isoformat()
            bucket_acc = by_bucket.setdefault(key, new_rollup())
            args = (
                row["effective_status"],
                int(row["attempts"]),
                int(row["input_audio_ms"]),
                int(row["provider_audio_ms"]),
                int(row["provider_duration_count"]),
                row["series_key"] if split_by else None,
            )
            _accumulate_rollup(bucket_acc, *args)
            _accumulate_rollup(totals, *args)

        buckets = [
            AsrUsageStatsBucket(
                time=key,
                statuses=acc.statuses,
                total=acc.total,
                input_audio_ms=acc.input_audio_ms,
                provider_audio_ms=acc.provider_audio_ms,
                provider_duration_count=acc.provider_duration_count,
                series=acc.series,
            )
            for key, acc in by_bucket.items()
        ]
        return AsrUsageStatsResponse(
            bank_id=bank_id, period=effective_period, trunc=trunc, start=effective_start.isoformat(),
            buckets=buckets, totals=totals, retention_days=self.retention_days,
        )
