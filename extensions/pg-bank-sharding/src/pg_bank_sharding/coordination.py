"""Cross-process operation and transaction leases, independent of route caches."""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

import asyncpg
from sqlalchemy.engine import make_url

from pg_bank_sharding.ddl import _advisory_key
from pg_bank_sharding.router import _unwrap_conn

# Global strictly acyclic advisory lock partial order:
#   SCANNER(0) -> OWNER(schema, bank_id) -> FENCE(schema, bank_id) -> SLOTS(slot) -> BUCKET(schema, key) -> ADMISSION(0)
# No holder of BUCKET may ever acquire SCANNER, OWNER, FENCE, or SLOTS.
SCANNER = 0x4F4D484B  # 'OMHK'
FENCE = 0x4F4D4846
OWNER = 0x4F4D4853
SLOTS = 0x4F4D484A
BUCKET = 0x4F4D4842  # 'OMHB'
ADMISSION = 0x4F4D4841
LOCK_BUDGET = 5.0


def database_identity(dsn: str) -> tuple:
    """Conservative ordinary DSN equivalence; proxies/alias discovery are excluded."""
    u = make_url(dsn.replace('postgres://', 'postgresql://', 1))
    host = u.host or u.query.get('host') or 'localhost'
    raw_port = u.query.get('port', '5432')
    port = u.port or int(raw_port[0] if isinstance(raw_port, tuple) else raw_port)
    return (str(host).lower(), port, u.database,
            tuple(sorted((k, v) for k, v in u.query.items() if k not in {'application_name', 'sslmode', 'host', 'port'})))


@asynccontextmanager
async def session_lock(conn: Any, namespace: int, key: int, *, shared: bool = False, budget: float | None = None):
    raw = _unwrap_conn(conn)
    suffix = '_shared' if shared else ''
    acquired = False
    try:
        async with asyncio.timeout(LOCK_BUDGET if budget is None else budget):
            while not acquired:
                acquired = await raw.fetchval(f'SELECT pg_try_advisory_lock{suffix}($1,$2)', namespace, key)
                if not acquired:
                    await asyncio.sleep(.025)
        yield
    finally:
        if acquired and not raw.is_closed():
            try:
                await raw.fetchval(f'SELECT pg_advisory_unlock{suffix}($1,$2)', namespace, key)
            except BaseException:
                raw.terminate()
                raise


@dataclass
class Lease:
    schema: str
    bank: str
    conn: Any
    route: Any = None
    live: bool = True
    exclusive: bool = False


@dataclass
class Frame:
    store: Any
    leases: dict[tuple[str, str], Lease] = field(default_factory=dict)
    stack: Any = None
    live: bool = True
    owner: Any = None
    tasks: set = field(default_factory=set)
    locks: dict = field(default_factory=dict)


class SharedFenceMux:
    """Multiplex shared ``FENCE`` session advisory locks onto one dedicated PG connection.

    PostgreSQL session advisory locks permit a single backend connection to hold
    arbitrarily many distinct shared keys concurrently. Reference-counting per
    32-bit advisory lock key decouples in-flight request concurrency (including
    long LLM/embedding waits) from ``_coord_pool`` size while preserving strict
    session-level mutual exclusion against exclusive ``FENCE`` locks acquired on
    separate connections.
    """

    def __init__(self, resolve_dsn: Callable[[], Awaitable[str]]) -> None:
        self._resolve_dsn = resolve_dsn
        self._conn: asyncpg.Connection | None = None
        self._conn_lock: asyncio.Lock | None = None
        self._lock_loop: asyncio.AbstractEventLoop | None = None
        self._refs: dict[int, int] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    def _lock(self) -> asyncio.Lock:
        running = asyncio.get_running_loop()
        if self._conn_lock is None or self._lock_loop is not running:
            self._conn_lock = asyncio.Lock()
            self._lock_loop = running
        return self._conn_lock

    def _track_bg(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)

        def _done(done_task: asyncio.Task[Any]) -> None:
            self._bg_tasks.discard(done_task)
            if not done_task.cancelled():
                # Retrieve any background exception so detached rollback/release tasks never
                # trigger "Task exception was never retrieved" warnings on GC.
                done_task.exception()

        task.add_done_callback(_done)
        return task

    async def _ensure_conn(self) -> asyncpg.Connection:
        if self._conn is not None and not self._conn.is_closed():
            conn_loop = getattr(self._conn, '_loop', None)
            if conn_loop is None or not conn_loop.is_closed():
                return self._conn
            self._conn = None
            self._refs.clear()
        dsn = await self._resolve_dsn()
        self._conn = await asyncpg.connect(dsn, statement_cache_size=0, timeout=LOCK_BUDGET)
        self._refs.clear()
        return self._conn

    def _drop_conn(self, conn: asyncpg.Connection | None) -> None:
        if conn is not None and self._conn is conn:
            self._conn = None
            self._refs.clear()
        if conn is not None and not conn.is_closed():
            try:
                conn.terminate()
            except Exception:
                pass

    async def _try_acquire_key(self, lock_key: int) -> tuple[bool, asyncpg.Connection]:
        async with self._lock():
            conn = await self._ensure_conn()
            if self._refs.get(lock_key, 0) > 0:
                self._refs[lock_key] += 1
                return True, conn
            try:
                ok = bool(await conn.fetchval('SELECT pg_try_advisory_lock_shared($1,$2)', FENCE, lock_key))
            except BaseException:
                self._drop_conn(conn)
                raise
            if ok:
                self._refs[lock_key] = 1
            return ok, conn

    async def _release_lock_key(self, lock_key: int, held_conn: asyncpg.Connection) -> None:
        async with self._lock():
            if self._conn is held_conn and lock_key in self._refs:
                remaining = self._refs[lock_key] - 1
                if remaining > 0:
                    self._refs[lock_key] = remaining
                else:
                    del self._refs[lock_key]
                    if not held_conn.is_closed():
                        try:
                            await held_conn.fetchval('SELECT pg_advisory_unlock_shared($1,$2)', FENCE, lock_key)
                        except BaseException:
                            self._drop_conn(held_conn)
                            raise

    @asynccontextmanager
    async def shared_fence(self, schema: str, bank: str, *, budget: float | None = None):
        lock_key = _advisory_key(schema, bank)
        held_conn: asyncpg.Connection | None = None
        acquired = False
        try:
            async with asyncio.timeout(LOCK_BUDGET if budget is None else budget):
                while not acquired:
                    # Shield the shared-connection RPC from individual caller cancellation/timeout
                    # so one aborted caller never terminates the multiplexed connection for others.
                    attempt = self._track_bg(self._try_acquire_key(lock_key))
                    try:
                        ok, conn = await asyncio.shield(attempt)
                    except BaseException:
                        def _rollback_orphan(done: asyncio.Task[tuple[bool, asyncpg.Connection]]) -> None:
                            if done.cancelled() or done.exception() is not None:
                                return
                            got_lock, got_conn = done.result()
                            if got_lock:
                                self._track_bg(self._release_lock_key(lock_key, got_conn))

                        attempt.add_done_callback(_rollback_orphan)
                        raise
                    if ok:
                        held_conn = conn
                        acquired = True
                    else:
                        await asyncio.sleep(.025)
            yield held_conn
        finally:
            if acquired and held_conn is not None:
                release_task = self._track_bg(self._release_lock_key(lock_key, held_conn))
                await asyncio.shield(release_task)

    async def close(self) -> None:
        try:
            async with asyncio.timeout(5):
                # Loop because finishing orphan attempts may schedule rollback unlock tasks.
                while self._bg_tasks:
                    await asyncio.gather(*list(self._bg_tasks), return_exceptions=True)
        except BaseException:
            pass
        self._bg_tasks.clear()
        conn = self._conn
        self._conn = None
        self._conn_lock = None
        self._lock_loop = None
        self._refs.clear()
        if conn is not None and not conn.is_closed():
            try:
                async with asyncio.timeout(5):
                    await conn.close()
            except BaseException:
                conn.terminate()


operation_frame: ContextVar[Frame | None] = ContextVar('omh_operation_frame', default=None)
active_lease: ContextVar[Lease | None] = ContextVar('omh_active_lease', default=None)


async def transaction_fence(conn: Any, schema: str, bank: str) -> None:
    raw = _unwrap_conn(conn)
    if raw is None or not callable(getattr(raw, 'is_in_transaction', None)) or not raw.is_in_transaction():
        return
    isolation = await raw.fetchval('SHOW transaction_isolation')
    if isolation != 'read committed':
        raise RuntimeError('Routed transactions require READ COMMITTED; retry on a fresh transaction boundary')
    async with asyncio.timeout(LOCK_BUDGET):
        while not await raw.fetchval('SELECT pg_try_advisory_xact_lock_shared($1,$2)', FENCE, _advisory_key(schema, bank)):
            await asyncio.sleep(.025)
