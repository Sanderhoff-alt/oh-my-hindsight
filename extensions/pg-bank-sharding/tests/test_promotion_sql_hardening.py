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
        self.delete_calls: list[tuple[str, tuple[Any, ...]]] = []

    @asynccontextmanager
    async def transaction(self):
        yield

    async def fetchval(self, sql: str, *_args: Any) -> Any:
        if sql.startswith('SELECT EXISTS'):
            return self.remaining > 0
        if 'pg_relation_size' in sql:
            return 1
        if 'relfilenode' in sql:
            return 100
        raise AssertionError(f'Unexpected fetchval SQL: {sql}')

    async def fetch(self, sql: str, *_args: Any) -> list[dict[str, Any]]:
        if 'SELECT s.ctid' in sql:
            return [{'ctid': f'(0,{i + 1})'} for i in range(self.remaining)]
        raise AssertionError(f'Unexpected fetch SQL: {sql}')

    async def execute(self, sql: str, *args: Any) -> str:
        if sql.startswith('SET LOCAL'):
            return 'SET'
        if sql.startswith('DELETE FROM'):
            self.delete_calls.append((sql, args))
            chunk = list(args[0])
            batch = len(chunk)
            self.attempted_batches.append(batch)
            if batch > self.fail_above:
                raise self.fail_error('canceling statement due to statement timeout')
            self.remaining -= batch
            self.committed_batches.append(batch)
            return f'DELETE {batch}'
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
    conn = _FakeCleanupConn(remaining=1200, fail_above=300)

    await job._cleanup_table(conn, _make_table())

    assert conn.remaining == 0
    assert job.progress['cleanup']['memory_units'] is True
    # Starts at 1000 -> halves to 500 -> halves to 250 -> succeeds (fast) -> ramps to 500 -> halves to 250 -> finishes.
    assert conn.attempted_batches[:4] == [CLEANUP_BATCH_INITIAL, 500, 250, 250 + CLEANUP_BATCH_STEP]
    assert sum(conn.committed_batches) == 1200
    assert saved[-1]['memory_units'] is True
    assert conn.delete_calls
    for sql, args in conn.delete_calls:
        assert 's.ctid = ANY($1::tid[])' in sql
        assert 's.bank_id = $2' in sql
        assert args[1] == 'bank_a'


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


async def test_ddl_yields_regular_autovacuum_and_skips_wraparound(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr('pg_bank_sharding.promotion.asyncio.sleep', _no_sleep)
    canceled_pids: list[int] = []
    ddl_attempts = 0

    class _AutovacConn:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def execute(self, sql: str) -> str:
            nonlocal ddl_attempts
            if sql.startswith('SET LOCAL'):
                return 'SET'
            ddl_attempts += 1
            if ddl_attempts == 1:
                raise asyncpg.LockNotAvailableError('lock timeout')
            return 'CREATE TRIGGER'

        async def fetch(self, _sql: str, *_args: Any) -> list[dict[str, Any]]:
            return [
                {'pid': 101, 'query': 'autovacuum: VACUUM public.memory_units'},
                {'pid': 202, 'query': 'autovacuum: VACUUM public.memory_units (to prevent wraparound)'},
            ]

        async def fetchval(self, sql: str, *args: Any) -> bool:
            if 'pg_cancel_backend' in sql:
                canceled_pids.append(int(args[0]))
                return True
            return False

    job = Promotion(_make_store())
    await job.ddl(_AutovacConn(), 'CREATE TRIGGER ...', relation='"public"."memory_units"')

    assert ddl_attempts == 2
    assert canceled_pids == [101]


async def test_ddl_autovacuum_cancel_permission_error_is_non_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr('pg_bank_sharding.promotion.asyncio.sleep', _no_sleep)
    ddl_attempts = 0

    class _NoPermConn:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def execute(self, sql: str) -> str:
            nonlocal ddl_attempts
            if sql.startswith('SET LOCAL'):
                return 'SET'
            ddl_attempts += 1
            if ddl_attempts == 1:
                raise asyncpg.LockNotAvailableError('lock timeout')
            return 'CREATE TRIGGER'

        async def fetch(self, _sql: str, *_args: Any) -> list[dict[str, Any]]:
            return [{'pid': 303, 'query': 'autovacuum: VACUUM public.memory_units'}]

        async def fetchval(self, _sql: str, *_args: Any) -> bool:
            raise asyncpg.InsufficientPrivilegeError('must be member of pg_signal_backend')

    job = Promotion(_make_store())
    await job.ddl(_NoPermConn(), 'CREATE TRIGGER ...', relation='"public"."memory_units"')
    assert ddl_attempts == 2


async def test_key_page_pushes_cursor_via_lateral_and_defers_secondary_indexes(
    pg_db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION', 'false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS', '0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url, mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async(
            'bank_fast',
            [{'content': f'Fact {i} about distributed indexing.'} for i in range(5)],
            document_id='doc_fast',
            request_context=rc,
        )
        async with pg_conn(pg_db_url) as conn:
            job = Promotion(get_memories())
            job.bank, job.schema, job.prefix, job.attempt = 'bank_fast', 'public', 'bank_defer01', 'att_defer'
            job.tables = await catalog(conn, job.schema, job.prefix)
            await conn.execute(
                f"UPDATE {ROUTES_TABLE} SET migration_state='preparing',promotion_prefix=$1,attempt_id=$2 WHERE bank_id='bank_fast'",
                job.prefix,
                job.attempt,
            )
            await job.prepare(conn)

            # Secondary non-unique indexes (e.g., GIN text_search) are deferred during copy.
            non_unique_before = await conn.fetchval(
                "SELECT count(*) FROM pg_index ix JOIN pg_class t ON t.oid=ix.indrelid "
                "WHERE t.relname=$1 AND NOT ix.indisunique",
                f'{job.prefix}_memory_units',
            )
            assert non_unique_before == 0

            # Verify LATERAL cursor query executes cleanly for both copy (union=False) and verify (union=True).
            mu = job.tables['memory_units']
            first_page = await job.key_page(conn, mu, None, union=False)
            assert first_page
            after_first = await job.key_page(conn, mu, first_page[0], union=False)
            assert len(after_first) == len(first_page) - 1
            after_first_union = await job.key_page(conn, mu, first_page[0], union=True)
            assert after_first_union == after_first

            await job.copy_and_verify(conn)
            await assert_equal(conn, job)

            # After copy_and_verify, all secondary non-unique indexes (including GIN) + vector index are built.
            non_unique_after = await conn.fetchval(
                "SELECT count(*) FROM pg_index ix JOIN pg_class t ON t.oid=ix.indrelid "
                "WHERE t.relname=$1 AND NOT ix.indisunique AND ix.indisvalid",
                f'{job.prefix}_memory_units',
            )
            assert non_unique_after > 0

            await job.cutover(conn)
            await job.cleanup(conn)


async def test_verify_table_repairs_missing_source_rows_and_phantom_target_rows(
    pg_db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv('HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION', 'false')
    monkeypatch.setenv('HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS', '0')
    await seeded(pg_db_url)
    async with managed_engine(pg_db_url, mode='none') as mem:
        rc = RequestContext(internal=True)
        await mem.retain_batch_async(
            'bank_verify',
            [{'content': f'Verify fact {i}.'} for i in range(4)],
            document_id='doc_v',
            request_context=rc,
        )
        async with pg_conn(pg_db_url) as conn:
            job = Promotion(get_memories())
            job.bank, job.schema, job.prefix, job.attempt = 'bank_verify', 'public', 'bank_ver01', 'att_ver'
            job.tables = await catalog(conn, job.schema, job.prefix)
            await conn.execute(
                f"UPDATE {ROUTES_TABLE} SET migration_state='preparing',promotion_prefix=$1,attempt_id=$2 WHERE bank_id='bank_verify'",
                job.prefix,
                job.attempt,
            )
            await job.prepare(conn)
            for t in job.tables.values():
                await job._copy_table(conn, t)

            # Simulate:
            # 1) a missing row in target (Phase 2 source_scan must detect and restore it)
            # 2) a stale/corrupted column in target (Phase 2 source_scan EXCEPT must fix it)
            # 3) a phantom row in target deleted from source bypassing trigger (Phase 1 must delete it)
            mu = job.tables['memory_units']
            ids = await conn.fetch(f'SELECT id FROM {mu.relation(True)} ORDER BY id LIMIT 3')
            assert len(ids) == 3
            await conn.execute(f'DELETE FROM {mu.relation(True)} WHERE id=$1', ids[0]['id'])
            await conn.execute(f"UPDATE {mu.relation(True)} SET text='corrupted' WHERE id=$1", ids[1]['id'])
            await conn.execute(f'ALTER TABLE {mu.relation()} DISABLE TRIGGER omh_promotion_capture')
            try:
                await conn.execute(f'DELETE FROM {mu.relation()} WHERE id=$1', ids[2]['id'])
            finally:
                await conn.execute(f'ALTER TABLE {mu.relation()} ENABLE TRIGGER omh_promotion_capture')

            for t in job.tables.values():
                await job._verify_table(conn, t)
            assert job.progress['verify']['memory_units'] == 'done'
            await assert_equal(conn, job)

            # Re-verifying an already-equal table must be read-only (zero reconcile writes).
            reconcile_calls = 0
            orig_reconcile = job.reconcile

            async def _counting_reconcile(c: Any, dirty: dict[str, list]) -> None:
                nonlocal reconcile_calls
                reconcile_calls += 1
                await orig_reconcile(c, dirty)

            monkeypatch.setattr(job, 'reconcile', _counting_reconcile)
            job.progress['verify'] = {}
            await job._verify_table(conn, mu)
            assert reconcile_calls == 0

            await job.abort(conn, 'test cleanup')


async def test_preflight_warns_when_maintenance_work_mem_is_low(caplog: pytest.LogCaptureFixture) -> None:
    class _LowMwmConn:
        def __init__(self, mwm_bytes: int, display: str) -> None:
            self.mwm_bytes = mwm_bytes
            self.display = display

        async def fetchval(self, sql: str, *_args: Any) -> Any:
            if 'pg_trigger' in sql:
                return False
            if 'pg_size_bytes' in sql:
                return self.mwm_bytes
            if sql == 'SHOW maintenance_work_mem':
                return self.display
            return False

    job = Promotion(_make_store())
    job.bank, job.schema, job.tables = 'bank_a', 'public', {}

    with caplog.at_level('WARNING', logger='pg_bank_sharding.promotion'):
        await job.preflight(_LowMwmConn(64 * 1024 * 1024, '64MB'))
    assert any('maintenance_work_mem is 64MB' in r.message for r in caplog.records)

    caplog.clear()
    with caplog.at_level('WARNING', logger='pg_bank_sharding.promotion'):
        await job.preflight(_LowMwmConn(1024 * 1024 * 1024, '1GB'))
    assert not caplog.records


async def test_ctid_scans_restart_when_relfilenode_changes(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr('pg_bank_sharding.promotion.asyncio.sleep', _no_sleep)

    class _RewriteConn:
        def __init__(self) -> None:
            self.nodes = [101, 202, 202]
            self.scan_ranges: list[tuple[int, int]] = []

        @asynccontextmanager
        async def transaction(self, **_kwargs: Any):
            yield

        async def fetchval(self, sql: str, *_args: Any) -> Any:
            if sql.startswith('SELECT EXISTS'):
                return True
            if 'pg_relation_size' in sql:
                return 2
            if 'relfilenode' in sql:
                return self.nodes.pop(0) if len(self.nodes) > 1 else self.nodes[0]
            raise AssertionError(f'Unexpected fetchval SQL: {sql}')

        async def fetch(self, _sql: str, *args: Any) -> list[dict[str, Any]]:
            self.scan_ranges.append((int(args[1]), int(args[2])))
            return []

        async def execute(self, sql: str, *args: Any) -> str:
            if sql.lstrip().startswith('INSERT INTO'):
                self.scan_ranges.append((int(args[1]), int(args[2])))
            return 'OK'

    t = _make_table()
    for phase, runner in (
        ('copy', lambda j, c: j._copy_table(c, t)),
        ('verify', lambda j, c: j._verify_source_blocks(c, t)),
        ('cleanup', lambda j, c: j._cleanup_table(c, t)),
    ):
        job = Promotion(_make_store())
        job.bank, job.schema, job.attempt = 'bank_a', 'public', 'att1'

        async def _noop_save(_conn: Any, _state: str | None = None) -> None:
            return None

        monkeypatch.setattr(job, 'save', _noop_save)
        conn = _RewriteConn()
        caplog.clear()
        with caplog.at_level('WARNING', logger='pg_bank_sharding.promotion'):
            await runner(job, conn)
        assert len(conn.scan_ranges) == 2, f'{phase} should restart ctid scan after relfilenode change'
        assert conn.scan_ranges == [(0, 2), (0, 2)]
        assert any('relfilenode changed (101 -> 202)' in r.message for r in caplog.records)


async def test_ddl_non_transactional_retries_and_yields_autovacuum(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr('pg_bank_sharding.promotion.asyncio.sleep', _no_sleep)

    class _ConcurrentDdlConn:
        def __init__(self) -> None:
            self.executed: list[str] = []
            self.canceled: list[int] = []
            self.attempts = 0

        @asynccontextmanager
        async def transaction(self):
            raise AssertionError('transactional=False DDL must not open a transaction block')
            yield

        async def fetch(self, _sql: str, *_args: Any) -> list[dict[str, Any]]:
            return [{'pid': 777, 'query': 'autovacuum: VACUUM public.memory_units'}]

        async def fetchval(self, sql: str, *args: Any) -> Any:
            if 'pg_cancel_backend' in sql:
                self.canceled.append(int(args[0]))
                return True
            return False

        async def execute(self, sql: str, *_args: Any) -> str:
            self.executed.append(sql)
            if sql.startswith('DROP INDEX CONCURRENTLY'):
                self.attempts += 1
                if self.attempts == 1:
                    raise asyncpg.LockNotAvailableError('canceling statement due to lock timeout')
            return 'OK'

    job = Promotion(_make_store())
    conn = _ConcurrentDdlConn()
    await job.ddl(
        conn,
        'DROP INDEX CONCURRENTLY IF EXISTS "public"."idx_test"',
        relation='"public"."memory_units"',
        transactional=False,
        statement_timeout='5s',
    )

    assert conn.attempts == 2
    assert conn.canceled == [777]
    assert conn.executed.count('RESET lock_timeout') == 2
    assert conn.executed.count('RESET statement_timeout') == 2


def test_ctid_scan_start_excludes_bool_checkpoints() -> None:
    job = Promotion(_make_store())
    res = job._ctid_scan_start(False, 100, 'memory_units', 'cleanup')
    assert res == 0
    assert type(res) is int

    dict_res = job._ctid_scan_start({'block': False, 'relfilenode': 100}, 100, 'memory_units', 'cleanup')
    assert dict_res == 0
    assert type(dict_res) is int


async def test_yield_blocking_autovacuum_skips_redacted_or_empty_query(caplog: pytest.LogCaptureFixture) -> None:
    canceled_pids: list[int] = []

    class _RedactedAutovacConn:
        async def fetch(self, _sql: str, *_args: Any) -> list[dict[str, Any]]:
            return [
                {'pid': 401, 'query': '<insufficient privilege>'},
                {'pid': 402, 'query': ''},
                {'pid': 403, 'query': None},
                {'pid': 404, 'query': 'autovacuum: VACUUM public.memory_units'},
            ]

        async def fetchval(self, sql: str, *args: Any) -> bool:
            if 'pg_cancel_backend' in sql:
                canceled_pids.append(int(args[0]))
                return True
            return False

    job = Promotion(_make_store())
    with caplog.at_level('WARNING', logger='pg_bank_sharding.promotion'):
        canceled = await job._yield_blocking_autovacuum(_RedactedAutovacConn(), '"public"."memory_units"')

    assert canceled is True
    assert canceled_pids == [404]
    assert sum('anti-wraparound or uninspectable autovacuum' in r.message for r in caplog.records) == 3


async def test_copy_block_uses_untargeted_on_conflict_do_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    executed: list[str] = []

    class _CopyConn:
        @asynccontextmanager
        async def transaction(self, **_kwargs: Any):
            yield

        async def execute(self, sql: str, *_args: Any) -> str:
            executed.append(sql)
            return 'INSERT 0 0'

    job = Promotion(_make_store())
    job.bank, job.schema, job.attempt = 'bank_a', 'public', 'att1'

    async def _noop_save(_conn: Any, _state: str | None = None) -> None:
        return None

    monkeypatch.setattr(job, 'save', _noop_save)
    await job._copy_block(_CopyConn(), _make_table(), 0, 10)

    insert_sql = next(sql for sql in executed if sql.lstrip().startswith('INSERT INTO'))
    assert 'ON CONFLICT DO NOTHING' in insert_sql
    assert 'ON CONFLICT (' not in insert_sql




