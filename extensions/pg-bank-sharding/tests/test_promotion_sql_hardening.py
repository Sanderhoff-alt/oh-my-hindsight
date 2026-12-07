"""Tests for Issue #59 online promotion SQL boundary hardening."""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import asyncpg
import pytest
from hindsight_api.models import RequestContext

from pg_bank_sharding.promotion import (
    AUTO_SAMPLE_INTERVAL,
    BATCH_SIZE,
    CLEANUP_BATCH_INITIAL,
    CLEANUP_BATCH_MIN,
    CLEANUP_BATCH_STEP,
    CLEANUP_MIN_BATCH_RETRIES,
    DDL_FAILURE_BACKOFF,
    FAILURE_BACKOFF,
    LEDGER,
    Promotion,
    PromotionWorker,
    Table,
    WORKER_TICK_INTERVAL,
    catalog,
)
from pg_bank_sharding.router import ROUTES_TABLE, fq_ident
from conftest import managed_engine, pg_conn
from hindsight_api.engine.memories import get_memories
from test_online_promotion import assert_equal, seeded


def _make_store() -> Any:
    return SimpleNamespace(
        _sharding_config=SimpleNamespace(
            route_cache_ttl_seconds=0,
            max_concurrent_migrations=2,
            max_sharded_banks=10,
        )
    )


def _make_table(name: str = 'memory_units', *, direct: bool = True) -> Table:
    return Table(
        name=name,
        schema='public',
        prefix='bank_test',
        pk=['id'],
        columns=['id', 'bank_id'] if direct else ['unit_id', 'entity_id'],
        fks=[],
        direct=direct,
        index_keys=['id'],
        identities=[],
        nullable_keys=[],
    )


class _FakeCleanupConn:
    def __init__(self, *, remaining: int, fail_above: int, fail_error: type[Exception] = asyncpg.QueryCanceledError):
        self.remaining = remaining
        self.fail_above = fail_above
        self.fail_error = fail_error
        self.attempted_batches: list[int] = []
        self.committed_batches: list[int] = []

    @asynccontextmanager
    async def transaction(self):
        yield

    async def execute(self, sql: str, *args: Any) -> str:
        if sql.startswith('SET LOCAL'):
            return 'SET'
        if sql.startswith('DELETE FROM'):
            batch = int(args[1])
            self.attempted_batches.append(batch)
            if batch > self.fail_above:
                raise self.fail_error('canceling statement due to statement timeout')
            deleted = min(self.remaining, batch)
            self.remaining -= deleted
            self.committed_batches.append(batch)
            return f'DELETE {deleted}'
        raise AssertionError(f'Unexpected SQL: {sql}')


async def test_cleanup_table_aimd_halves_on_timeout_and_ramps_up_when_fast(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr('pg_bank_sharding.promotion.asyncio.sleep', _no_sleep)
    job = Promotion(_make_store())
    job.bank, job.schema, job.attempt = 'bank_a', 'public', 'att1'
    saved: list[dict[str, Any]] = []

    async def _save(_conn: Any, _state: str | None = None) -> None:
        saved.append(dict(job.progress.get('cleanup', {})))

    monkeypatch.setattr(job, 'save', _save)
    conn = _FakeCleanupConn(remaining=600, fail_above=300)

    await job._cleanup_table(conn, _make_table())

    assert conn.remaining == 0
    assert job.progress['cleanup']['memory_units'] is True
    # Starts at 1000 -> halves to 500 -> halves to 250 -> succeeds (fast) -> ramps to 500 -> halves to 250 -> finishes.
    assert conn.attempted_batches[:4] == [CLEANUP_BATCH_INITIAL, 500, 250, 250 + CLEANUP_BATCH_STEP]
    assert conn.committed_batches == [250, 250, 250, 250]
    assert saved[-1]['memory_units'] is True


async def test_cleanup_table_raises_after_min_batch_retries_exhausted(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr('pg_bank_sharding.promotion.asyncio.sleep', _no_sleep)
    job = Promotion(_make_store())
    job.bank, job.schema, job.attempt = 'bank_a', 'public', 'att1'
    conn = _FakeCleanupConn(remaining=10, fail_above=0, fail_error=asyncpg.LockNotAvailableError)

    with pytest.raises(asyncpg.LockNotAvailableError):
        await job._cleanup_table(conn, _make_table())

    assert conn.attempted_batches[-CLEANUP_MIN_BATCH_RETRIES:] == [CLEANUP_BATCH_MIN] * CLEANUP_MIN_BATCH_RETRIES
    assert conn.committed_batches == []


async def test_cleanup_table_skips_already_completed_table() -> None:
    job = Promotion(_make_store())
    job.bank, job.schema, job.attempt = 'bank_a', 'public', 'att1'
    job.progress = {'cleanup': {'memory_units': True}}
    conn = _FakeCleanupConn(remaining=100, fail_above=BATCH_SIZE)

    await job._cleanup_table(conn, _make_table())

    assert conn.attempted_batches == []


async def test_ddl_retries_beyond_legacy_10_within_budget_and_caps_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    sleeps: list[float] = []

    async def _record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    monkeypatch.setattr('pg_bank_sharding.promotion.asyncio.sleep', _record_sleep)
    attempts = 0

    class _FlakyDDLConn:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def execute(self, sql: str) -> str:
            nonlocal attempts
            if sql.startswith('SET LOCAL'):
                return 'SET'
            attempts += 1
            if attempts <= 12:
                raise asyncpg.LockNotAvailableError('could not obtain lock')
            return 'CREATE TRIGGER'

    job = Promotion(_make_store())
    await job.ddl(_FlakyDDLConn(), 'CREATE TRIGGER omh_promotion_capture ...')

    assert attempts == 13
    assert len(sleeps) == 12
    assert sleeps[0] < 0.08
    assert max(sleeps) <= 0.21


async def test_ddl_stops_when_budget_expires(monkeypatch: pytest.MonkeyPatch) -> None:
    now = [0.0]

    def _monotonic() -> float:
        return now[0]

    async def _advance_sleep(seconds: float) -> None:
        now[0] += seconds + 0.05

    monkeypatch.setattr('pg_bank_sharding.promotion.time.monotonic', _monotonic)
    monkeypatch.setattr('pg_bank_sharding.promotion.asyncio.sleep', _advance_sleep)
    monkeypatch.setattr('pg_bank_sharding.promotion.DDL_BUDGET', 0.3)

    class _AlwaysLockedConn:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def execute(self, sql: str) -> str:
            if sql.startswith('SET LOCAL'):
                return 'SET'
            raise asyncpg.LockNotAvailableError('could not obtain lock')

    job = Promotion(_make_store())
    with pytest.raises(asyncpg.LockNotAvailableError):
        await job.ddl(_AlwaysLockedConn(), 'CREATE TRIGGER omh_promotion_capture ...')

    assert now[0] >= 0.3


async def test_execute_promotion_uses_short_backoff_on_prepare_ddl_lock_error(monkeypatch: pytest.MonkeyPatch) -> None:
    job = Promotion(_make_store())
    job.bank, job.schema = 'bank_a', 'public'
    aborts: list[tuple[str, int]] = []

    async def _fail_prepare(_conn: Any) -> None:
        raise asyncpg.LockNotAvailableError('lock timeout')

    async def _state(_conn: Any) -> dict[str, Any]:
        return {'backend': 'shared', 'migration_state': 'preparing'}

    async def _abort(_conn: Any, error: str, *, backoff: int = FAILURE_BACKOFF) -> None:
        aborts.append((error, backoff))

    monkeypatch.setattr(job, 'prepare', _fail_prepare)
    monkeypatch.setattr(job, 'state', _state)
    monkeypatch.setattr(job, 'abort', _abort)

    with pytest.raises(asyncpg.LockNotAvailableError):
        await job._execute_promotion(object())

    assert aborts == [('lock timeout', DDL_FAILURE_BACKOFF)]

    aborts.clear()

    async def _fail_other(_conn: Any) -> None:
        raise RuntimeError('schema parity failed')

    monkeypatch.setattr(job, 'prepare', _fail_other)
    with pytest.raises(RuntimeError):
        await job._execute_promotion(object())

    assert aborts == [('schema parity failed', FAILURE_BACKOFF)]


def test_trigger_body_short_circuits_direct_and_indirect_tables() -> None:
    job = Promotion(_make_store())
    job.schema = 'public'
    direct = _make_table('memory_units', direct=True)
    indirect = _make_table('unit_entities', direct=False)

    direct_sql = job.trigger_body(direct, ['bank_a', 'bank_b'])
    assert "IF NOT (NEW.bank_id = ANY(ARRAY['bank_a','bank_b']::text[])) THEN RETURN NEW; END IF;" in direct_sql
    assert "IF NOT (OLD.bank_id = ANY(ARRAY['bank_a','bank_b']::text[])) THEN RETURN OLD; END IF;" in direct_sql
    assert "OLD.bank_id = ANY(ARRAY['bank_a','bank_b']::text[]) OR NEW.bank_id = ANY(ARRAY['bank_a','bank_b']::text[])" in direct_sql

    indirect_sql = job.trigger_body(indirect, ['bank_a'])
    assert 'SELECT p.bank_id INTO v_bank_id FROM "public"."memory_units" p WHERE p.id=OLD.unit_id;' in indirect_sql
    assert 'IF v_bank_id IS NULL THEN' in indirect_sql
    assert "ELSIF v_bank_id = ANY(ARRAY['bank_a']::text[]) THEN" in indirect_sql
    assert "IF v_bank_id IS NOT NULL AND v_bank_id = ANY(ARRAY['bank_a']::text[]) THEN" in indirect_sql

    legacy_sql = job.trigger_body(direct, None)
    assert 'ANY(ARRAY[' not in legacy_sql


async def test_concurrent_promotions_update_and_shrink_active_trigger_allowlist(
    pg_db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION', 'false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS', '0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url, mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async('bank_a', [{'content': 'Alpha builds rockets.'}], document_id='da', request_context=rc)
        await mem.retain_batch_async('bank_b', [{'content': 'Beta grows apples.'}], document_id='db', request_context=rc)
        await mem.retain_batch_async('unrelated', [{'content': 'Gamma stays shared.'}], document_id='du', request_context=rc)

        async with pg_conn(pg_db_url) as conn:
            store = get_memories()
            job_a = Promotion(store)
            job_a.bank, job_a.schema, job_a.prefix, job_a.attempt = 'bank_a', 'public', 'bank_conc_a', 'att_a'
            job_a.tables = await catalog(conn, job_a.schema, job_a.prefix)
            await conn.execute(
                f"UPDATE {ROUTES_TABLE} SET migration_state='preparing',promotion_prefix=$1,attempt_id=$2 WHERE bank_id='bank_a'",
                job_a.prefix,
                job_a.attempt,
            )
            await job_a.prepare(conn)

            fn_src = await conn.fetchval(
                "SELECT prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace "
                "WHERE n.nspname='_omh_pg_bank_sharding' AND p.proname='capture_public_memory_units'"
            )
            assert "'bank_a'" in fn_src
            assert "'bank_b'" not in fn_src

            # Second bank joins concurrently: function allowlist expands without breaking bank_a.
            job_b = Promotion(store)
            job_b.bank, job_b.schema, job_b.prefix, job_b.attempt = 'bank_b', 'public', 'bank_conc_b', 'att_b'
            job_b.tables = await catalog(conn, job_b.schema, job_b.prefix)
            await conn.execute(
                f"UPDATE {ROUTES_TABLE} SET migration_state='preparing',promotion_prefix=$1,attempt_id=$2 WHERE bank_id='bank_b'",
                job_b.prefix,
                job_b.attempt,
            )
            await job_b.prepare(conn)

            fn_src = await conn.fetchval(
                "SELECT prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace "
                "WHERE n.nspname='_omh_pg_bank_sharding' AND p.proname='capture_public_memory_units'"
            )
            assert "ARRAY['bank_a','bank_b']::text[]" in fn_src

            # Concurrent writes to unrelated bank must not populate the ledger, while both active banks do.
            await conn.execute("UPDATE documents SET original_text='u2' WHERE bank_id='unrelated'")
            await conn.execute("UPDATE documents SET original_text='a2' WHERE bank_id='bank_a'")
            await conn.execute("UPDATE documents SET original_text='b2' WHERE bank_id='bank_b'")
            assert await conn.fetchval(f"SELECT count(*) FROM {LEDGER} WHERE bank_id='unrelated'") == 0
            assert await conn.fetchval(f"SELECT count(*) FROM {LEDGER} WHERE bank_id='bank_a'") > 0
            assert await conn.fetchval(f"SELECT count(*) FROM {LEDGER} WHERE bank_id='bank_b'") > 0

            # bank_a completes and detaches: trigger remains for bank_b and allowlist shrinks to bank_b only.
            await job_a.copy_and_verify(conn)
            await assert_equal(conn, job_a)
            await job_a.cutover(conn)
            await job_a.cleanup(conn)

            assert await conn.fetchval("SELECT count(*) FROM pg_trigger WHERE tgname='omh_promotion_capture'") == len(job_a.tables)
            fn_src = await conn.fetchval(
                "SELECT prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace "
                "WHERE n.nspname='_omh_pg_bank_sharding' AND p.proname='capture_public_memory_units'"
            )
            assert "ARRAY['bank_b']::text[]" in fn_src
            assert "'bank_a'" not in fn_src

            # bank_b completes and detaches: triggers and functions are dropped cleanly.
            await job_b.copy_and_verify(conn)
            await assert_equal(conn, job_b)
            await job_b.cutover(conn)
            await job_b.cleanup(conn)

            assert await conn.fetchval("SELECT count(*) FROM pg_trigger WHERE tgname='omh_promotion_capture'") == 0
            assert await conn.fetchval(
                f"SELECT count(*) FROM {fq_ident('public', 'documents')} WHERE bank_id='unrelated'"
            ) == 1


async def test_worker_splits_60s_tick_from_10m_auto_sample_and_prefilters_cooldown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert WORKER_TICK_INTERVAL == 60
    assert AUTO_SAMPLE_INTERVAL == 600

    now = datetime(2026, 12, 7, 12, 0, 0, tzinfo=timezone.utc)
    rows = [
        # Recently sampled (2 minutes ago): skipped before _evaluate_candidate.
        {
            'bank_id': 'cool_bank',
            'policy': 'auto',
            'backend': 'shared',
            'migration_state': 'idle',
            'retry_after': None,
            'sampled_at': now - timedelta(seconds=120),
            'now_ts': now,
        },
        # Sampled > 10 minutes ago: eligible for evaluation.
        {
            'bank_id': 'due_auto_bank',
            'policy': 'auto',
            'backend': 'shared',
            'migration_state': 'idle',
            'retry_after': None,
            'sampled_at': now - timedelta(seconds=601),
            'now_ts': now,
        },
        # Explicitly pinned_sharded: always eligible even if sampled recently.
        {
            'bank_id': 'pinned_bank',
            'policy': 'pinned_sharded',
            'backend': 'shared',
            'migration_state': 'idle',
            'retry_after': None,
            'sampled_at': now - timedelta(seconds=10),
            'now_ts': now,
        },
        # Already sharded / non-idle / retry_after active: all skipped.
        {
            'bank_id': 'sharded_bank',
            'policy': 'auto',
            'backend': 'sharded',
            'migration_state': 'idle',
            'retry_after': None,
            'sampled_at': None,
            'now_ts': now,
        },
        {
            'bank_id': 'recovering_bank',
            'policy': 'auto',
            'backend': 'shared',
            'migration_state': 'cleaning_up',
            'retry_after': None,
            'sampled_at': None,
            'now_ts': now,
        },
        {
            'bank_id': 'backoff_bank',
            'policy': 'auto',
            'backend': 'shared',
            'migration_state': 'idle',
            'retry_after': now + timedelta(seconds=30),
            'sampled_at': None,
            'now_ts': now,
        },
    ]

    class _FakeConn:
        async def fetchval(self, _sql: str, *_args: Any) -> bool:
            return True

        async def fetch(self, _sql: str, *_args: Any) -> list[dict[str, Any]]:
            return rows

    class _FakePool:
        @asynccontextmanager
        async def acquire(self, timeout: int = 5):
            yield _FakeConn()

    worker = PromotionWorker(_make_store())
    evaluated: list[str] = []

    async def _eval(_conn: Any, _schema: str, bank: str, _config: Any) -> bool:
        evaluated.append(bank)
        return True

    monkeypatch.setattr(worker, '_evaluate_candidate', _eval)
    config = SimpleNamespace(mode='auto', promote_min_rows=500000)

    due = await worker._collect_due_banks(_FakePool(), 'public', config)
    assert evaluated == ['due_auto_bank', 'pinned_bank']
    assert due == ['due_auto_bank', 'pinned_bank']

    # In mode='none', only pinned_sharded is evaluated; auto banks are pre-filtered.
    evaluated.clear()
    worker.cursors.clear()
    due_none = await worker._collect_due_banks(_FakePool(), 'public', SimpleNamespace(mode='none', promote_min_rows=0))
    assert evaluated == ['pinned_bank']
    assert due_none == ['pinned_bank']

