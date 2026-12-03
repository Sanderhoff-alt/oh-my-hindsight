"""Routing metadata store and Phase-1 bounded LRU/TTL cache for pg-bank-sharding."""

from __future__ import annotations

import logging
import os
import secrets
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from dataclasses import dataclass
from typing import Any, Literal

import asyncpg
import psycopg2
from hindsight_api.db_url import to_libpq_url
from hindsight_api.engine.memories.base import StoreWriteUnavailable
from hindsight_api.engine.schema import STORE_TABLES

from pg_bank_sharding.shard_steps import (
    initial_shard_schema_version_for_revisions,
    latest_shard_schema_version,
)

logger = logging.getLogger(__name__)

ROUTES_SCHEMA = "_omh_pg_bank_sharding"
ROUTES_TABLE = f"{ROUTES_SCHEMA}.bank_storage_routes"

ENV_MODE = "EXT_PG_BANK_SHARDING_MODE"
ENV_TENANT_ALLOWLIST = "EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST"
ENV_ROUTE_CACHE_TTL_SECONDS = "EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS"
ENV_DATABASE_URL = "EXT_PG_BANK_SHARDING_DATABASE_URL"

DEFAULT_MODE: Literal["none", "all_new", "allowlist"] = "all_new"
DEFAULT_ROUTE_CACHE_TTL_SECONDS = 30.0
DEFAULT_ROUTE_CACHE_MAX_ENTRIES = 4096
_DEFAULT_NEGATIVE_CACHE_MAX_TTL_SECONDS = 5.0
_VALID_MODES = frozenset({"none", "all_new", "allowlist"})
_MAX_PREFIX_ATTEMPTS = 32
_MISSING_ROUTE = object()
_SYNC_UNAVAILABLE = object()


def quote_ident(identifier: str) -> str:
    """Safely double-quote a PostgreSQL identifier."""
    return '"' + identifier.replace('"', '""') + '"'


def fq_ident(schema: str, table: str) -> str:
    """Return a quoted ``"schema"."table"`` identifier."""
    return f"{quote_ident(schema)}.{quote_ident(table)}"


async def run_ignoring_missing_table(
    conn: asyncpg.Connection,
    fn: Callable[[], Any],
    default: Any,
) -> Any:
    """Execute ``fn()`` returning ``default`` on ``UndefinedTableError`` without aborting open transactions."""
    try:
        if conn.is_in_transaction():
            async with conn.transaction():
                return await fn()
        return await fn()
    except asyncpg.UndefinedTableError:
        return default


def make_table_resolver(tenant_schema: str, table_prefix: str | None) -> Callable[[str], str]:
    """Build a synchronous ``fq_table(logical_table)`` resolver for a bank route.

    Only ``STORE_TABLES`` are rewritten to ``<table_prefix>_<logical_table>``;
    control-plane tables always resolve directly inside ``tenant_schema``.
    """

    def _resolve(table_name: str) -> str:
        if table_prefix and table_name in STORE_TABLES:
            return fq_ident(tenant_schema, f"{table_prefix}_{table_name}")
        return fq_ident(tenant_schema, table_name)

    return _resolve


@dataclass(frozen=True, slots=True)
class ShardingConfig:
    """Configuration controlling new-bank shard assignment and route cache behavior."""

    mode: Literal["none", "all_new", "allowlist"] = DEFAULT_MODE
    tenant_allowlist: frozenset[str] = frozenset()
    route_cache_ttl_seconds: float = DEFAULT_ROUTE_CACHE_TTL_SECONDS
    route_cache_max_entries: int = DEFAULT_ROUTE_CACHE_MAX_ENTRIES
    database_url: str | None = None

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "ShardingConfig":
        env = environ if environ is not None else os.environ
        raw_mode = (env.get(ENV_MODE) or DEFAULT_MODE).strip().lower()
        if raw_mode not in _VALID_MODES:
            raise ValueError(
                f"Invalid {ENV_MODE}={raw_mode!r}; expected one of {sorted(_VALID_MODES)}"
            )
        raw_allowlist = env.get(ENV_TENANT_ALLOWLIST, "")
        allowlist = frozenset(item.strip() for item in raw_allowlist.split(",") if item.strip())

        raw_ttl = env.get(ENV_ROUTE_CACHE_TTL_SECONDS)
        ttl = float(raw_ttl) if raw_ttl is not None and raw_ttl.strip() else DEFAULT_ROUTE_CACHE_TTL_SECONDS

        raw_db_url = (env.get(ENV_DATABASE_URL) or "").strip() or None
        return cls(
            mode=raw_mode,  # type: ignore[arg-type]
            tenant_allowlist=allowlist,
            route_cache_ttl_seconds=ttl,
            database_url=raw_db_url,
        )

    def should_shard_new_bank(self, tenant_schema: str) -> bool:
        """Return whether a newly created bank in ``tenant_schema`` should be sharded."""
        if self.mode == "none":
            return False
        if self.mode == "all_new":
            return True
        return tenant_schema in self.tenant_allowlist


@dataclass(frozen=True, slots=True)
class BankRoute:
    """Committed storage assignment for a ``(tenant_schema, bank_id)`` pair."""

    tenant_schema: str
    bank_id: str
    backend: Literal["shared", "sharded"]
    table_prefix: str | None = None

    @property
    def is_sharded(self) -> bool:
        return self.backend == "sharded" and bool(self.table_prefix)

    def table_resolver(self) -> Callable[[str], str]:
        return make_table_resolver(self.tenant_schema, self.table_prefix if self.is_sharded else None)


class RouteCache:
    """Thread-safe per-process ``OrderedDict`` LRU + TTL cache keyed by ``(schema, bank_id)``."""

    def __init__(
        self,
        *,
        ttl_seconds: float = DEFAULT_ROUTE_CACHE_TTL_SECONDS,
        max_entries: int = DEFAULT_ROUTE_CACHE_MAX_ENTRIES,
        now_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._ttl = float(ttl_seconds)
        self._max_entries = max(0, int(max_entries))
        self._now = now_fn
        self._entries: OrderedDict[tuple[str, str], tuple[float, BankRoute | object]] = OrderedDict()
        self._lock = threading.Lock()

    @property
    def enabled(self) -> bool:
        return self._ttl > 0 and self._max_entries > 0

    def get_entry(self, tenant_schema: str, bank_id: str) -> tuple[bool, BankRoute | None]:
        """Return ``(cache_hit, route_or_none)`` supporting both positive and negative cache hits."""
        if not self.enabled:
            return False, None
        key = (tenant_schema, bank_id)
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return False, None
            expires_at, value = entry
            if expires_at <= self._now():
                self._entries.pop(key, None)
                return False, None
            self._entries.move_to_end(key)
            if value is _MISSING_ROUTE:
                return True, None
            return True, value  # type: ignore[return-value]

    def get(self, tenant_schema: str, bank_id: str) -> BankRoute | None:
        _, route = self.get_entry(tenant_schema, bank_id)
        return route

    def _put_raw(self, key: tuple[str, str], value: BankRoute | object, ttl: float) -> None:
        if not self.enabled or ttl <= 0:
            return
        expires_at = self._now() + ttl
        with self._lock:
            self._entries[key] = (expires_at, value)
            self._entries.move_to_end(key)
            while len(self._entries) > self._max_entries:
                self._entries.popitem(last=False)

    def put(self, route: BankRoute) -> None:
        self._put_raw((route.tenant_schema, route.bank_id), route, self._ttl)

    def put_missing(self, tenant_schema: str, bank_id: str) -> None:
        """Negative-cache absent routes for a short window to avoid miss storms."""
        neg_ttl = min(self._ttl, _DEFAULT_NEGATIVE_CACHE_MAX_TTL_SECONDS)
        self._put_raw((tenant_schema, bank_id), _MISSING_ROUTE, neg_ttl)

    def invalidate(self, tenant_schema: str, bank_id: str) -> None:
        with self._lock:
            self._entries.pop((tenant_schema, bank_id), None)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


class RouteStore:
    """Reads and atomically allocates per-bank storage routes in PostgreSQL."""

    def __init__(
        self,
        config: ShardingConfig,
        *,
        sync_db_url_provider: Callable[[], str | None] | None = None,
    ) -> None:
        self.config = config
        self.cache = RouteCache(
            ttl_seconds=config.route_cache_ttl_seconds,
            max_entries=config.route_cache_max_entries,
        )
        self._sync_db_url_provider = sync_db_url_provider
        self._sync_executor: ThreadPoolExecutor | None = None
        self._executor_lock = threading.Lock()
        self._sync_conn: Any = None
        self._sync_conn_url: str | None = None
        self._sync_conn_lock = threading.Lock()

    def _close_sync_conn(self) -> None:
        with self._sync_conn_lock:
            if self._sync_conn is not None:
                try:
                    self._sync_conn.close()
                except Exception:
                    pass
                self._sync_conn = None
                self._sync_conn_url = None

    def close(self) -> None:
        with self._executor_lock:
            if self._sync_executor is not None:
                self._sync_executor.shutdown(wait=True)
                self._sync_executor = None
        self._close_sync_conn()
        self.cache.clear()

    def _get_sync_executor(self) -> ThreadPoolExecutor:
        with self._executor_lock:
            if self._sync_executor is None:
                self._sync_executor = ThreadPoolExecutor(
                    max_workers=2,
                    thread_name_prefix="pg-sharding-route",
                )
            return self._sync_executor

    @staticmethod
    def _row_to_route(tenant_schema: str, bank_id: str, row: Mapping[str, Any]) -> BankRoute:
        backend: Literal["shared", "sharded"] = row["backend"]
        return BankRoute(
            tenant_schema=tenant_schema,
            bank_id=bank_id,
            backend=backend,
            table_prefix=row["table_prefix"],
        )

    def _cache_if_committed(self, conn: asyncpg.Connection, route: BankRoute) -> None:
        # Never publish uncommitted transactional rows into the process-wide cache.
        if not conn.is_in_transaction():
            self.cache.put(route)

    async def _run_ignoring_missing_table(
        self,
        conn: asyncpg.Connection,
        fn: Callable[[], Any],
        default: Any,
    ) -> Any:
        return await run_ignoring_missing_table(conn, fn, default)

    async def get_route(
        self,
        conn: asyncpg.Connection,
        tenant_schema: str,
        bank_id: str,
        *,
        use_cache: bool = True,
    ) -> BankRoute | None:
        if use_cache:
            hit, cached = self.cache.get_entry(tenant_schema, bank_id)
            if hit:
                return cached
        row = await self._run_ignoring_missing_table(
            conn,
            lambda: conn.fetchrow(
                f"SELECT backend, table_prefix FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND bank_id = $2 AND backend <> 'deleted'",
                tenant_schema,
                bank_id,
            ),
            None,
        )
        if row is None:
            if use_cache and not conn.is_in_transaction():
                self.cache.put_missing(tenant_schema, bank_id)
            else:
                self.cache.invalidate(tenant_schema, bank_id)
            return None
        route = self._row_to_route(tenant_schema, bank_id, row)
        self._cache_if_committed(conn, route)
        return route

    async def get_routes_many(
        self,
        conn: asyncpg.Connection,
        tenant_schema: str,
        bank_ids: Sequence[str],
    ) -> dict[str, BankRoute]:
        if not bank_ids:
            return {}
        unique_ids = list(dict.fromkeys(bank_ids))
        rows = await self._run_ignoring_missing_table(
            conn,
            lambda: conn.fetch(
                f"SELECT bank_id, backend, table_prefix FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND bank_id = ANY($2::text[]) AND backend <> 'deleted'",
                tenant_schema,
                unique_ids,
            ),
            [],
        )
        found: dict[str, BankRoute] = {}
        for row in rows:
            route = self._row_to_route(tenant_schema, row["bank_id"], row)
            self._cache_if_committed(conn, route)
            found[route.bank_id] = route
        return found

    async def list_sharded_routes(
        self,
        conn: asyncpg.Connection,
        *,
        tenant_schema: str | None = None,
    ) -> list[BankRoute]:
        """Return all persisted ``'sharded'`` routes (optionally scoped to one tenant)."""
        if tenant_schema is not None:
            rows = await self._run_ignoring_missing_table(
                conn,
                lambda: conn.fetch(
                    f"SELECT tenant_schema, bank_id, backend, table_prefix FROM {ROUTES_TABLE} "
                    "WHERE backend = 'sharded' AND tenant_schema = $1 ORDER BY bank_id",
                    tenant_schema,
                ),
                [],
            )
        else:
            rows = await self._run_ignoring_missing_table(
                conn,
                lambda: conn.fetch(
                    f"SELECT tenant_schema, bank_id, backend, table_prefix FROM {ROUTES_TABLE} "
                    "WHERE backend = 'sharded' ORDER BY tenant_schema, bank_id"
                ),
                [],
            )
        return [self._row_to_route(row["tenant_schema"], row["bank_id"], row) for row in rows]

    async def get_route_or_tombstone(
        self,
        conn: asyncpg.Connection,
        tenant_schema: str,
        bank_id: str,
    ) -> tuple[BankRoute | None, bool]:
        """Return ``(active_route, is_deleted_tombstone)`` directly from PostgreSQL."""
        row = await self._run_ignoring_missing_table(
            conn,
            lambda: conn.fetchrow(
                f"SELECT backend, table_prefix FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND bank_id = $2",
                tenant_schema,
                bank_id,
            ),
            None,
        )
        if row is None:
            self.cache.invalidate(tenant_schema, bank_id)
            return None, False
        if row["backend"] == "deleted":
            self.cache.invalidate(tenant_schema, bank_id)
            return None, True
        route = self._row_to_route(tenant_schema, bank_id, row)
        self._cache_if_committed(conn, route)
        return route, False

    async def ensure_route(
        self,
        conn: asyncpg.Connection,
        tenant_schema: str,
        bank_id: str,
        *,
        in_core_banks: bool | None = None,
        core_conn: asyncpg.Connection | None = None,
    ) -> BankRoute:
        """Resolve or atomically persist the immutable route for ``(tenant_schema, bank_id)``.

        Existing banks already recorded in ``<tenant_schema>.banks`` without a route row
        are recorded permanently as ``'shared'`` so policy changes never orphan legacy data.
        Deleted sharded banks leave a ``'deleted'`` tombstone so a stale worker creating the
        ``banks`` row concurrently never pins a recreated bank to ``'shared'``.
        """
        existing, is_deleted = await self.get_route_or_tombstone(conn, tenant_schema, bank_id)
        if existing is not None:
            return existing

        core_exists = False
        if not is_deleted:
            if in_core_banks is not None:
                core_exists = bool(in_core_banks)
            else:
                # Legacy safety net: if the bank already exists in core banks, lock it to 'shared'.
                data_conn = core_conn or conn
                banks_table = fq_ident(tenant_schema, "banks")
                core_exists = bool(
                    await self._run_ignoring_missing_table(
                        data_conn,
                        lambda: data_conn.fetchval(
                            f"SELECT EXISTS (SELECT 1 FROM {banks_table} WHERE bank_id = $1)",
                            bank_id,
                        ),
                        False,
                    )
                )

        if core_exists or not self.config.should_shard_new_bank(tenant_schema):
            return await self._insert_shared_route(conn, tenant_schema, bank_id)

        return await self._allocate_sharded_route(conn, tenant_schema, bank_id, core_conn=core_conn)

    async def _insert_shared_route(
        self,
        conn: asyncpg.Connection,
        tenant_schema: str,
        bank_id: str,
    ) -> BankRoute:
        row = await conn.fetchrow(
            f"""
            INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix, shard_schema_version)
            VALUES ($1, $2, 'shared', NULL, 0)
            ON CONFLICT (tenant_schema, bank_id) DO UPDATE
            SET backend = 'shared', table_prefix = NULL, synced_core_revision = NULL, shard_schema_version = 0
            WHERE {ROUTES_TABLE}.backend = 'deleted'
            RETURNING backend, table_prefix
            """,
            tenant_schema,
            bank_id,
        )
        if row is None:
            row = await conn.fetchrow(
                f"SELECT backend, table_prefix FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND bank_id = $2 AND backend <> 'deleted'",
                tenant_schema,
                bank_id,
            )
            if row is None:
                return BankRoute(tenant_schema=tenant_schema, bank_id=bank_id, backend="shared")
        route = self._row_to_route(tenant_schema, bank_id, row)
        self._cache_if_committed(conn, route)
        return route

    async def _resolve_initial_shard_version(
        self,
        data_conn: asyncpg.Connection,
        tenant_schema: str,
    ) -> int:
        if latest_shard_schema_version() == 0:
            return 0
        alembic_table = fq_ident(tenant_schema, "alembic_version")
        rows = await self._run_ignoring_missing_table(
            data_conn,
            lambda: data_conn.fetch(
                f"SELECT version_num FROM {alembic_table} ORDER BY version_num"
            ),
            None,
        )
        if rows is None:
            return initial_shard_schema_version_for_revisions(None)
        revisions = [str(row["version_num"]) for row in rows if row["version_num"]]
        return initial_shard_schema_version_for_revisions(revisions)

    async def _allocate_sharded_route(
        self,
        conn: asyncpg.Connection,
        tenant_schema: str,
        bank_id: str,
        *,
        core_conn: asyncpg.Connection | None = None,
    ) -> BankRoute:
        initial_shard_version = await self._resolve_initial_shard_version(
            core_conn or conn,
            tenant_schema,
        )
        for _ in range(_MAX_PREFIX_ATTEMPTS):
            candidate = f"bank_{secrets.token_hex(4)}"
            row = await conn.fetchrow(
                f"""
                INSERT INTO {ROUTES_TABLE} (
                    tenant_schema, bank_id, backend, table_prefix, shard_schema_version
                )
                VALUES ($1, $2, 'sharded', $3, $4)
                ON CONFLICT DO NOTHING
                RETURNING backend, table_prefix
                """,
                tenant_schema,
                bank_id,
                candidate,
                initial_shard_version,
            )
            if row is not None:
                route = self._row_to_route(tenant_schema, bank_id, row)
                self._cache_if_committed(conn, route)
                return route

            existing = await conn.fetchrow(
                f"SELECT backend, table_prefix FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND bank_id = $2",
                tenant_schema,
                bank_id,
            )
            if existing is not None and existing["backend"] != "deleted":
                route = self._row_to_route(tenant_schema, bank_id, existing)
                self._cache_if_committed(conn, route)
                return route

            if existing is not None and existing["backend"] == "deleted":
                try:
                    async with conn.transaction():
                        revived = await conn.fetchrow(
                            f"""
                            UPDATE {ROUTES_TABLE}
                            SET backend = 'sharded',
                                table_prefix = $3,
                                synced_core_revision = NULL,
                                shard_schema_version = $4
                            WHERE tenant_schema = $1 AND bank_id = $2 AND backend = 'deleted'
                            RETURNING backend, table_prefix
                            """,
                            tenant_schema,
                            bank_id,
                            candidate,
                            initial_shard_version,
                        )
                except asyncpg.UniqueViolationError:
                    continue
                if revived is not None:
                    route = self._row_to_route(tenant_schema, bank_id, revived)
                    self._cache_if_committed(conn, route)
                    return route
            # Otherwise table_prefix collided under UNIQUE (tenant_schema, table_prefix); retry.

        raise RuntimeError(
            f"Failed to allocate unique table_prefix for ({tenant_schema}, {bank_id}) "
            f"after {_MAX_PREFIX_ATTEMPTS} attempts"
        )

    async def delete_route(
        self,
        conn: asyncpg.Connection,
        tenant_schema: str,
        bank_id: str,
    ) -> None:
        try:
            await self._run_ignoring_missing_table(
                conn,
                lambda: conn.execute(
                    f"""
                    INSERT INTO {ROUTES_TABLE} (
                        tenant_schema, bank_id, backend, table_prefix, synced_core_revision, shard_schema_version
                    )
                    VALUES ($1, $2, 'deleted', NULL, NULL, 0)
                    ON CONFLICT (tenant_schema, bank_id) DO UPDATE
                    SET backend = 'deleted',
                        table_prefix = NULL,
                        synced_core_revision = NULL,
                        shard_schema_version = 0
                    """,
                    tenant_schema,
                    bank_id,
                ),
                None,
            )
        finally:
            self.cache.invalidate(tenant_schema, bank_id)

    @staticmethod
    def _resolve_sync_libpq_url(db_url: str) -> str | None:
        if not db_url:
            return None
        if db_url.startswith("pg0"):
            try:
                from hindsight_api.pg0 import parse_pg0_url
                from pg0 import Pg0
            except ImportError:
                return None
            parsed = parse_pg0_url(db_url)
            if not parsed.is_pg0:
                return None
            kwargs: dict[str, Any] = {"name": parsed.instance_name or "hindsight"}
            if parsed.port is not None:
                kwargs["port"] = parsed.port
            if parsed.username is not None:
                kwargs["username"] = parsed.username
            if parsed.password is not None:
                kwargs["password"] = parsed.password
            if parsed.config is not None:
                kwargs["config"] = parsed.config
            try:
                info = Pg0(**kwargs).info()
            except Exception:
                return None
            if not info or not getattr(info, "running", False) or not getattr(info, "uri", None):
                return None
            return to_libpq_url(info.uri)
        return to_libpq_url(db_url)

    def _sync_query_route(self, db_url: str, tenant_schema: str, bank_id: str) -> BankRoute | None | object:
        libpq_url = self._resolve_sync_libpq_url(db_url)
        if not libpq_url:
            return _SYNC_UNAVAILABLE
        with self._sync_conn_lock:
            for attempt in range(2):
                if self._sync_conn is None or self._sync_conn.closed or self._sync_conn_url != libpq_url:
                    if self._sync_conn is not None:
                        try:
                            self._sync_conn.close()
                        except Exception:
                            pass
                        self._sync_conn = None
                    self._sync_conn = psycopg2.connect(libpq_url, connect_timeout=2)
                    self._sync_conn.autocommit = True
                    with self._sync_conn.cursor() as setup_cur:
                        setup_cur.execute("SET statement_timeout = 2000")
                    self._sync_conn_url = libpq_url
                try:
                    with self._sync_conn.cursor() as cur:
                        cur.execute(
                            f"SELECT backend, table_prefix FROM {ROUTES_TABLE} "
                            "WHERE tenant_schema = %s AND bank_id = %s AND backend <> 'deleted'",
                            (tenant_schema, bank_id),
                        )
                        row = cur.fetchone()
                    if row is None:
                        return None
                    return BankRoute(
                        tenant_schema=tenant_schema,
                        bank_id=bank_id,
                        backend=row[0],
                        table_prefix=row[1],
                    )
                except psycopg2.errors.UndefinedTable:
                    return None
                except (psycopg2.OperationalError, psycopg2.InterfaceError):
                    try:
                        self._sync_conn.close()
                    except Exception:
                        pass
                    self._sync_conn = None
                    self._sync_conn_url = None
                    if attempt == 1:
                        raise
            return _SYNC_UNAVAILABLE

    def get_route_sync(self, tenant_schema: str, bank_id: str) -> BankRoute | None:
        """Synchronous route lookup for ``MemoriesExtension.store_owned_for``.

        Reads the in-process LRU/TTL cache first (including negative entries) and
        offloads cache misses onto a worker thread with a persistent psycopg2
        connection.
        """
        hit, cached = self.cache.get_entry(tenant_schema, bank_id)
        if hit:
            return cached

        db_url = self.config.database_url or (
            self._sync_db_url_provider() if self._sync_db_url_provider is not None else None
        )
        if not db_url:
            err = StoreWriteUnavailable(
                f"Routing lookup unavailable for bank {bank_id!r}: no database URL configured"
            )
            err.retry_after = 5
            raise err

        executor = self._get_sync_executor()
        try:
            result = executor.submit(self._sync_query_route, db_url, tenant_schema, bank_id).result(timeout=4.5)
        except (FuturesTimeoutError, psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
            err = StoreWriteUnavailable(f"Routing lookup temporarily unavailable for bank {bank_id!r}: {exc}")
            err.retry_after = 5
            raise err from exc
        if result is _SYNC_UNAVAILABLE:
            err = StoreWriteUnavailable(
                f"Routing lookup temporarily unavailable for bank {bank_id!r}: database URL unresolved"
            )
            err.retry_after = 5
            raise err
        if result is not None:
            route = result  # type: ignore[assignment]
            self.cache.put(route)
            return route
        self.cache.put_missing(tenant_schema, bank_id)
        return None

    def is_sharded_sync(self, tenant_schema: str, bank_id: str) -> bool:
        route = self.get_route_sync(tenant_schema, bank_id)
        return bool(route and route.is_sharded)
