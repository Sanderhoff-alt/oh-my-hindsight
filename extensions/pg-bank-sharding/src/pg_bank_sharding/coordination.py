"""Cross-process operation and transaction leases, independent of route caches."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy.engine import make_url

from pg_bank_sharding.ddl import _advisory_key
from pg_bank_sharding.router import _unwrap_conn

# Global strictly acyclic advisory lock partial order:
#   OWNER(schema, bank_id) -> FENCE(schema, bank_id) -> SLOTS(slot) -> BUCKET(schema, key) -> ADMISSION(0)
# No holder of BUCKET may ever acquire OWNER, FENCE, or SLOTS.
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
    connection: Any = None
    connection_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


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
