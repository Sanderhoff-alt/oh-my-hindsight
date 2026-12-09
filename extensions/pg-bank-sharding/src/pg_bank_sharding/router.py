"""Routing metadata store for pg-bank-sharding."""

from __future__ import annotations

import logging
import os
import secrets
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, cast

import asyncpg
from hindsight_api.config import get_config
from hindsight_api.engine.schema import STORE_TABLES
from hindsight_api.pg0 import parse_pg0_url

from pg_bank_sharding.shard_steps import (
    initial_shard_schema_version_for_revisions,
    latest_shard_schema_version,
)

logger = logging.getLogger(__name__)

ROUTES_SCHEMA = "_omh_pg_bank_sharding"
ROUTES_TABLE = f"{ROUTES_SCHEMA}.bank_storage_routes"
BUCKETS_TABLE = f"{ROUTES_SCHEMA}.storage_buckets"

ENV_MODE = "EXT_PG_BANK_SHARDING_MODE"
ENV_TENANT_ALLOWLIST = "EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST"
ENV_DATABASE_URL = "EXT_PG_BANK_SHARDING_DATABASE_URL"
ENV_POOL_MAX_BANKS = "EXT_PG_BANK_SHARDING_POOL_MAX_BANKS"

DEFAULT_MODE: Literal["auto", "none", "all_new", "allowlist"] = "auto"
DEFAULT_POOL_MAX_BANKS = 200
_KNOWN_BACKEND_MAX_ENTRIES = 4096
_VALID_MODES = frozenset({"auto", "none", "all_new", "allowlist"})
_MAX_PREFIX_ATTEMPTS = 32
BackendKind = Literal["shared", "pooled", "sharded"]


def quote_ident(identifier: str) -> str:
    """Safely double-quote a PostgreSQL identifier."""
    return '"' + identifier.replace('"', '""') + '"'


def fq_ident(schema: str, table: str) -> str:
    """Return a quoted ``"schema"."table"`` identifier."""
    return f"{quote_ident(schema)}.{quote_ident(table)}"


def _unwrap_conn(conn: Any) -> Any:
    return getattr(conn, "_conn", conn)


def _is_in_transaction(conn: Any) -> bool:
    in_tx = getattr(_unwrap_conn(conn), "is_in_transaction", None)
    return bool(in_tx()) if callable(in_tx) else False


def resolve_core_database_url(
    *,
    context: Any | None = None,
    engine: Any | None = None,
    extra_urls: Sequence[Any] = (),
    include_migration_url: bool = False,
) -> str | None:
    """Resolve core PostgreSQL URL, preferring resolved libpq DSNs over unresolved ``pg0`` markers."""
    if engine is None and context is not None:
        get_eng = getattr(context, "get_memory_engine", None)
        if callable(get_eng):
            try:
                engine = get_eng()
            except Exception:
                engine = None
        if engine is None:
            engine = getattr(context, "_memory_engine", None)

    if include_migration_url:
        mig_env = os.environ.get("HINDSIGHT_API_MIGRATION_DATABASE_URL", "").strip()
        if mig_env:
            return mig_env

    db_env = os.environ.get("HINDSIGHT_API_DATABASE_URL", "").strip()
    ctx_urls = (getattr(context, "database_url", None), getattr(context, "_database_url", None))
    primary = (
        (db_env, getattr(engine, "db_url", None), *ctx_urls)
        if include_migration_url
        else (getattr(engine, "db_url", None), *extra_urls, *ctx_urls, db_env)
    )
    pg0_fallback: str | None = None
    for raw in primary:
        if isinstance(raw, str) and (s := raw.strip()):
            if not parse_pg0_url(s).is_pg0:
                return s
            if pg0_fallback is None:
                pg0_fallback = s
    if pg0_fallback:
        return pg0_fallback

    cfg = get_config()
    cfg_urls = (cfg.migration_database_url, cfg.database_url) if include_migration_url else (cfg.database_url,)
    for raw in cfg_urls:
        if isinstance(raw, str) and (s := raw.strip()):
            return s
    return None


async def run_ignoring_missing_table(
    conn: Any,
    fn: Callable[[], Any],
    default: Any,
    *,
    regclass_name: str | None = None,
) -> Any:
    """Execute ``fn()`` returning ``default`` when a target table does not exist yet."""
    if regclass_name is not None:
        if not await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", regclass_name):
            return default
    raw = _unwrap_conn(conn)
    try:
        if _is_in_transaction(raw):
            async with raw.transaction():
                return await fn()
        return await fn()
    except asyncpg.UndefinedTableError:
        return default


def make_table_resolver(tenant_schema: str, table_prefix: str | None) -> Callable[[str], str]:
    """Build a synchronous ``fq_table(logical_table)`` resolver for a bank route."""

    def _resolve(table_name: str) -> str:
        target = f"{table_prefix}_{table_name}" if table_prefix and table_name in STORE_TABLES else table_name
        return fq_ident(tenant_schema, target)

    return _resolve


@dataclass(frozen=True, slots=True)
class ShardingConfig:
    """Configuration controlling new-bank shard assignment, pooled rollover, and online promotion."""

    mode: Literal["auto", "none", "all_new", "allowlist"] = DEFAULT_MODE
    tenant_allowlist: frozenset[str] = frozenset()
    database_url: str | None = None
    promote_min_rows: int = 500000
    max_concurrent_migrations: int = 1
    max_sharded_banks: int = 2000
    pool_max_banks: int = DEFAULT_POOL_MAX_BANKS

    def __post_init__(self) -> None:
        if (
            self.promote_min_rows < 0
            or self.pool_max_banks < 0
            or min(self.max_concurrent_migrations, self.max_sharded_banks) <= 0
        ):
            raise ValueError("Promotion and pool thresholds must be nonnegative and caps positive")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "ShardingConfig":
        env = environ if environ is not None else os.environ
        raw_mode = (env.get(ENV_MODE) or DEFAULT_MODE).strip().lower()
        if raw_mode not in _VALID_MODES:
            raise ValueError(f"Invalid {ENV_MODE}={raw_mode!r}; expected one of {sorted(_VALID_MODES)}")
        allowlist = frozenset(s for item in env.get(ENV_TENANT_ALLOWLIST, "").split(",") if (s := item.strip()))
        return cls(
            mode=cast(Literal["auto", "none", "all_new", "allowlist"], raw_mode),
            tenant_allowlist=allowlist,
            database_url=(env.get(ENV_DATABASE_URL) or "").strip() or None,
            promote_min_rows=int(env.get("EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS", "500000")),
            max_concurrent_migrations=int(env.get("EXT_PG_BANK_SHARDING_MAX_CONCURRENT_MIGRATIONS", "1")),
            max_sharded_banks=int(env.get("EXT_PG_BANK_SHARDING_MAX_SHARDED_BANKS", "2000")),
            pool_max_banks=int(env.get(ENV_POOL_MAX_BANKS, str(DEFAULT_POOL_MAX_BANKS))),
        )

    def should_shard_new_bank(self, tenant_schema: str) -> bool:
        if self.mode in {"none", "auto"}:
            return False
        return True if self.mode == "all_new" else tenant_schema in self.tenant_allowlist

    def should_use_pooled_rollover(self) -> bool:
        return self.mode == "auto" and self.pool_max_banks > 0


@dataclass(frozen=True, slots=True)
class BankRoute:
    """Committed storage assignment for a ``(tenant_schema, bank_id)`` pair."""

    tenant_schema: str
    bank_id: str
    backend: BackendKind
    table_prefix: str | None = None

    @property
    def has_prefix(self) -> bool:
        return self.backend in {"pooled", "sharded"} and bool(self.table_prefix)

    @property
    def is_dedicated(self) -> bool:
        return self.backend == "sharded" and bool(self.table_prefix)

    @property
    def is_pooled(self) -> bool:
        return self.backend == "pooled" and bool(self.table_prefix)

    @property
    def uses_partial_vector_indexes(self) -> bool:
        return self.backend in {"shared", "pooled"}

    @property
    def is_sharded(self) -> bool:
        return self.is_dedicated


@dataclass(frozen=True, slots=True)
class StorageBucket:
    """Shared pool bucket row in ``_omh_pg_bank_sharding.storage_buckets``."""

    tenant_schema: str
    table_prefix: str
    state: Literal["active", "sealed", "dropping", "dropped"]
    synced_core_revision: str | None = None
    shard_schema_version: int = 0
    created_at: Any | None = None
    sealed_at: Any | None = None
    dropped_at: Any | None = None

    @property
    def is_native(self) -> bool:
        return self.table_prefix == ""


class RouteStore:
    """Reads and atomically allocates per-bank storage routes in PostgreSQL."""

    def __init__(self, config: ShardingConfig) -> None:
        self.config = config
        self._routes_table_exists = False
        self._buckets_table_exists = False
        self._known_backends: OrderedDict[tuple[str, str], BackendKind] = OrderedDict()
        self._known_lock = threading.Lock()
        self._known_max = _KNOWN_BACKEND_MAX_ENTRIES

    def close(self) -> None:
        self._routes_table_exists = False
        self._buckets_table_exists = False
        with self._known_lock:
            self._known_backends.clear()

    def _record_known_backend(self, route: BankRoute) -> None:
        key = (route.tenant_schema, route.bank_id)
        with self._known_lock:
            self._known_backends[key] = route.backend
            self._known_backends.move_to_end(key)
            while len(self._known_backends) > self._known_max:
                self._known_backends.popitem(last=False)

    def _forget_known_backend(self, tenant_schema: str, bank_id: str) -> None:
        with self._known_lock:
            self._known_backends.pop((tenant_schema, bank_id), None)

    def invalidate_local(self, tenant_schema: str, bank_id: str) -> None:
        self._forget_known_backend(tenant_schema, bank_id)

    def known_backend(self, tenant_schema: str, bank_id: str) -> BackendKind | None:
        """Return last committed backend seen for observability labels (never used for SQL routing)."""
        with self._known_lock:
            return self._known_backends.get((tenant_schema, bank_id))

    def _publish_row(self, conn: Any, tenant_schema: str, bank_id: str, row: Mapping[str, Any]) -> BankRoute:
        route = BankRoute(tenant_schema, bank_id, row["backend"], row["table_prefix"])
        # Never publish uncommitted transactional rows into process-wide state.
        if not _is_in_transaction(conn):
            self._record_known_backend(route)
        return route

    async def _routes_table_ready(self, conn: Any) -> bool:
        if self._routes_table_exists:
            return True
        exists = bool(await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", ROUTES_TABLE))
        if exists and not _is_in_transaction(conn):
            self._routes_table_exists = True
        return exists

    async def _query_routes_table(self, conn: Any, fn: Callable[[], Any], default: Any) -> Any:
        if not await self._routes_table_ready(conn):
            return default
        try:
            return await fn()
        except asyncpg.UndefinedTableError:
            self._routes_table_exists = False
            if _is_in_transaction(conn):
                raise
            return default

    async def _buckets_table_ready(self, conn: Any) -> bool:
        if self._buckets_table_exists:
            return True
        exists = bool(await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", BUCKETS_TABLE))
        if exists and not _is_in_transaction(conn):
            self._buckets_table_exists = True
        return exists

    async def _query_buckets_table(self, conn: Any, fn: Callable[[], Any], default: Any) -> Any:
        if not await self._buckets_table_ready(conn):
            return default
        try:
            return await fn()
        except asyncpg.UndefinedTableError:
            self._buckets_table_exists = False
            if _is_in_transaction(conn):
                raise
            return default

    async def get_route(
        self,
        conn: Any,
        tenant_schema: str,
        bank_id: str,
    ) -> BankRoute | None:
        row = await self._query_routes_table(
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
            self.invalidate_local(tenant_schema, bank_id)
            return None
        return self._publish_row(conn, tenant_schema, bank_id, row)

    async def get_routes_many(
        self,
        conn: Any,
        tenant_schema: str,
        bank_ids: Sequence[str],
    ) -> dict[str, BankRoute]:
        if not bank_ids:
            return {}
        unique_ids = list(dict.fromkeys(bank_ids))
        rows = await self._query_routes_table(
            conn,
            lambda: conn.fetch(
                f"SELECT bank_id, backend, table_prefix FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND bank_id = ANY($2::text[]) AND backend <> 'deleted'",
                tenant_schema,
                unique_ids,
            ),
            [],
        )
        return {row["bank_id"]: self._publish_row(conn, tenant_schema, row["bank_id"], row) for row in rows}

    async def list_sharded_routes(
        self,
        conn: Any,
        *,
        tenant_schema: str | None = None,
    ) -> list[BankRoute]:
        where = (
            "WHERE backend = 'sharded' AND tenant_schema = $1 ORDER BY bank_id"
            if tenant_schema is not None
            else "WHERE backend = 'sharded' ORDER BY tenant_schema, bank_id"
        )
        args = (tenant_schema,) if tenant_schema is not None else ()
        rows = await self._query_routes_table(
            conn,
            lambda: conn.fetch(
                f"SELECT tenant_schema, bank_id, backend, table_prefix FROM {ROUTES_TABLE} {where}",
                *args,
            ),
            [],
        )
        return [self._publish_row(conn, row["tenant_schema"], row["bank_id"], row) for row in rows]

    async def list_prefixed_routes(
        self,
        conn: Any,
        *,
        tenant_schema: str | None = None,
    ) -> list[BankRoute]:
        """List all routes pointing to prefixed physical tables (``'sharded'`` and ``'pooled'``)."""
        where = (
            "WHERE backend IN ('sharded', 'pooled') AND tenant_schema = $1 ORDER BY bank_id"
            if tenant_schema is not None
            else "WHERE backend IN ('sharded', 'pooled') ORDER BY tenant_schema, bank_id"
        )
        args = (tenant_schema,) if tenant_schema is not None else ()
        rows = await self._query_routes_table(
            conn,
            lambda: conn.fetch(
                f"SELECT tenant_schema, bank_id, backend, table_prefix FROM {ROUTES_TABLE} {where}",
                *args,
            ),
            [],
        )
        return [self._publish_row(conn, row["tenant_schema"], row["bank_id"], row) for row in rows]

    async def list_pool_members(
        self,
        conn: Any,
        tenant_schema: str,
        table_prefix: str,
    ) -> list[str]:
        """Return ordered live ``bank_id``s currently routed to rollover pool ``table_prefix``."""
        rows = await self._query_routes_table(
            conn,
            lambda: conn.fetch(
                f"SELECT bank_id FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND backend = 'pooled' AND table_prefix = $2 "
                "ORDER BY bank_id",
                tenant_schema,
                table_prefix,
            ),
            [],
        )
        return [str(r["bank_id"]) for r in rows]

    @staticmethod
    def _row_to_bucket(row: Mapping[str, Any]) -> StorageBucket:
        return StorageBucket(
            tenant_schema=str(row["tenant_schema"]),
            table_prefix=str(row["table_prefix"]),
            state=cast(Literal["active", "sealed", "dropping", "dropped"], row["state"]),
            synced_core_revision=row["synced_core_revision"],
            shard_schema_version=int(row["shard_schema_version"] or 0),
            created_at=row.get("created_at") if isinstance(row, dict) else row["created_at"],
            sealed_at=row.get("sealed_at") if isinstance(row, dict) else row["sealed_at"],
            dropped_at=row.get("dropped_at") if isinstance(row, dict) else row["dropped_at"],
        )

    async def list_buckets(
        self,
        conn: Any,
        *,
        tenant_schema: str | None = None,
        states: Sequence[str] = ("active", "sealed"),
        include_native: bool = False,
    ) -> list[StorageBucket]:
        """List shared storage buckets filtered by schema, state, and native ``pool 0`` inclusion."""
        if not states:
            return []
        clauses = ["state = ANY($1::text[])"]
        args: list[Any] = [list(states)]
        if tenant_schema is not None:
            args.append(tenant_schema)
            clauses.append(f"tenant_schema = ${len(args)}")
        if not include_native:
            clauses.append("table_prefix <> ''")
        where = " AND ".join(clauses)
        rows = await self._query_buckets_table(
            conn,
            lambda: conn.fetch(
                f"SELECT tenant_schema, table_prefix, state, synced_core_revision, "
                f"       shard_schema_version, created_at, sealed_at, dropped_at "
                f"FROM {BUCKETS_TABLE} WHERE {where} ORDER BY tenant_schema, table_prefix",
                *args,
            ),
            [],
        )
        return [self._row_to_bucket(r) for r in rows]

    async def ensure_active_bucket(self, conn: Any, tenant_schema: str) -> StorageBucket:
        """Return the active bucket for ``tenant_schema``, seeding native ``pool 0`` (``''``) on first use."""
        row = await conn.fetchrow(
            f"SELECT tenant_schema, table_prefix, state, synced_core_revision, "
            f"       shard_schema_version, created_at, sealed_at, dropped_at "
            f"FROM {BUCKETS_TABLE} WHERE tenant_schema = $1 AND state = 'active'",
            tenant_schema,
        )
        if row is not None:
            return self._row_to_bucket(row)
        await conn.execute(
            f"INSERT INTO {BUCKETS_TABLE} (tenant_schema, table_prefix, state) "
            "VALUES ($1, '', 'active') ON CONFLICT DO NOTHING",
            tenant_schema,
        )
        row = await conn.fetchrow(
            f"SELECT tenant_schema, table_prefix, state, synced_core_revision, "
            f"       shard_schema_version, created_at, sealed_at, dropped_at "
            f"FROM {BUCKETS_TABLE} WHERE tenant_schema = $1 AND state = 'active'",
            tenant_schema,
        )
        if row is None:
            raise RuntimeError(f"No active storage bucket found for tenant schema {tenant_schema!r}")
        if not _is_in_transaction(conn):
            self._buckets_table_exists = True
        return self._row_to_bucket(row)

    async def count_bucket_live_banks(
        self,
        conn: Any,
        data_conn: Any,
        tenant_schema: str,
        table_prefix: str,
    ) -> int:
        """Count live memory banks currently residing in ``table_prefix`` (``''`` = native ``pool 0``)."""
        if table_prefix:
            cnt = await conn.fetchval(
                f"SELECT COUNT(*) FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND backend = 'pooled' AND table_prefix = $2",
                tenant_schema,
                table_prefix,
            )
            return int(cnt or 0)

        banks_tbl = fq_ident(tenant_schema, "banks")
        banks_exist = bool(await data_conn.fetchval("SELECT to_regclass($1) IS NOT NULL", banks_tbl))
        if banks_exist and conn is data_conn:
            has_kind = bool(
                await data_conn.fetchval(
                    "SELECT EXISTS ("
                    "SELECT 1 FROM pg_attribute a "
                    "JOIN pg_class c ON c.oid = a.attrelid "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = $1 AND c.relname = 'banks' AND a.attname = 'kind' AND NOT a.attisdropped"
                    ")",
                    tenant_schema,
                )
            )
            kind_clause = "AND b.kind = 'memory'" if has_kind else ""
            kind_or = " OR b.kind = 'memory'" if has_kind else ""
            cnt = await conn.fetchval(
                f"SELECT COUNT(*) FROM ("
                f"  SELECT b.bank_id FROM {banks_tbl} b "
                f"  LEFT JOIN {ROUTES_TABLE} r ON r.tenant_schema = $1 AND r.bank_id = b.bank_id "
                f"  WHERE (r.bank_id IS NULL OR r.backend = 'shared') {kind_clause} "
                f"  UNION "
                f"  SELECT r.bank_id FROM {ROUTES_TABLE} r "
                f"  LEFT JOIN {banks_tbl} b ON b.bank_id = r.bank_id "
                f"  WHERE r.tenant_schema = $1 AND r.backend = 'shared' "
                f"    AND (b.bank_id IS NULL{kind_or})"
                f") live_pool0",
                tenant_schema,
            )
            return int(cnt or 0)

        cnt = await conn.fetchval(
            f"SELECT COUNT(*) FROM {ROUTES_TABLE} "
            "WHERE tenant_schema = $1 AND backend = 'shared'",
            tenant_schema,
        )
        return int(cnt or 0)

    async def next_pool_prefix(self, conn: Any, tenant_schema: str) -> str:
        """Allocate the next strictly monotonic ``pool_NNNN`` prefix (never reusing dropped rows)."""
        max_num = await conn.fetchval(
            f"SELECT COALESCE(MAX(substring(table_prefix FROM '^pool_([0-9]+)$')::bigint), 0) "
            f"FROM {BUCKETS_TABLE} WHERE tenant_schema = $1 AND table_prefix ~ '^pool_[0-9]+$'",
            tenant_schema,
        )
        return f"pool_{int(max_num or 0) + 1:04d}"

    async def count_total_capacity(self, conn: Any) -> dict[str, int]:
        """Return cluster-wide capacity usage across dedicated shards, promotions, and rollover pools."""
        dedicated = int(
            await self._query_routes_table(
                conn,
                lambda: conn.fetchval(f"SELECT COUNT(*) FROM {ROUTES_TABLE} WHERE backend = 'sharded'"),
                0,
            )
            or 0
        )
        reserved = int(
            await self._query_routes_table(
                conn,
                lambda: conn.fetchval(
                    f"SELECT COUNT(*) FROM {ROUTES_TABLE} "
                    "WHERE backend <> 'sharded' AND promotion_prefix IS NOT NULL"
                ),
                0,
            )
            or 0
        )
        pools = int(
            await self._query_buckets_table(
                conn,
                lambda: conn.fetchval(
                    f"SELECT COUNT(*) FROM {BUCKETS_TABLE} "
                    "WHERE table_prefix <> '' AND state IN ('active', 'sealed')"
                ),
                0,
            )
            or 0
        )
        return {
            "dedicated_shards": dedicated,
            "reserved_promotions": reserved,
            "active_and_sealed_pools": pools,
            "total": dedicated + reserved + pools,
        }

    async def insert_pooled_route(
        self,
        conn: Any,
        tenant_schema: str,
        bank_id: str,
        table_prefix: str,
    ) -> BankRoute:
        """Atomically persist a ``'pooled'`` route for ``(tenant_schema, bank_id)`` into ``table_prefix``."""
        row = await conn.fetchrow(
            f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix, shard_schema_version) "
            "VALUES ($1, $2, 'pooled', $3, 0) "
            "ON CONFLICT (tenant_schema, bank_id) DO UPDATE "
            "SET backend = 'pooled', table_prefix = $3, synced_core_revision = NULL, shard_schema_version = 0 "
            f"WHERE {ROUTES_TABLE}.backend = 'deleted' "
            "RETURNING backend, table_prefix",
            tenant_schema,
            bank_id,
            table_prefix,
        )
        if not _is_in_transaction(conn):
            self._routes_table_exists = True
        if row is None:
            row = await conn.fetchrow(
                f"SELECT backend, table_prefix FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND bank_id = $2 AND backend <> 'deleted'",
                tenant_schema,
                bank_id,
            )
            if row is None:
                return BankRoute(tenant_schema=tenant_schema, bank_id=bank_id, backend="pooled", table_prefix=table_prefix)
        return self._publish_row(conn, tenant_schema, bank_id, row)

    async def seal_and_open_pool(
        self,
        conn: Any,
        tenant_schema: str,
        *,
        current_prefix: str,
        next_prefix: str,
        shard_schema_version: int,
        core_revision: str | None,
    ) -> StorageBucket:
        """Seal ``current_prefix`` and open ``next_prefix`` as the tenant's sole active pool."""
        await conn.execute(
            f"UPDATE {BUCKETS_TABLE} SET state = 'sealed', sealed_at = clock_timestamp() "
            "WHERE tenant_schema = $1 AND table_prefix = $2 AND state = 'active'",
            tenant_schema,
            current_prefix,
        )
        row = await conn.fetchrow(
            f"INSERT INTO {BUCKETS_TABLE} "
            "(tenant_schema, table_prefix, state, synced_core_revision, shard_schema_version) "
            "VALUES ($1, $2, 'active', $3, $4) "
            "RETURNING tenant_schema, table_prefix, state, synced_core_revision, "
            "          shard_schema_version, created_at, sealed_at, dropped_at",
            tenant_schema,
            next_prefix,
            core_revision,
            shard_schema_version,
        )
        if not _is_in_transaction(conn):
            self._buckets_table_exists = True
        return self._row_to_bucket(row)

    async def get_route_or_tombstone(
        self,
        conn: Any,
        tenant_schema: str,
        bank_id: str,
    ) -> tuple[BankRoute | None, bool]:
        """Return ``(active_route, is_deleted_tombstone)`` directly from PostgreSQL."""
        row = await self._query_routes_table(
            conn,
            lambda: conn.fetchrow(
                f"SELECT backend, table_prefix FROM {ROUTES_TABLE} WHERE tenant_schema = $1 AND bank_id = $2",
                tenant_schema,
                bank_id,
            ),
            None,
        )
        if row is None or row["backend"] == "deleted":
            self.invalidate_local(tenant_schema, bank_id)
            return None, row is not None
        return self._publish_row(conn, tenant_schema, bank_id, row), False

    async def ensure_route(
        self,
        conn: Any,
        tenant_schema: str,
        bank_id: str,
        *,
        in_core_banks: bool | None = None,
        core_conn: Any | None = None,
    ) -> BankRoute:
        """Resolve or atomically persist the immutable route for ``(tenant_schema, bank_id)``."""
        existing, is_deleted = await self.get_route_or_tombstone(conn, tenant_schema, bank_id)
        if existing is not None:
            return existing

        core_exists = False
        if not is_deleted:
            if in_core_banks is not None:
                core_exists = bool(in_core_banks)
            else:
                data_conn = core_conn or conn
                banks_table = fq_ident(tenant_schema, "banks")
                core_exists = bool(
                    await run_ignoring_missing_table(
                        data_conn,
                        lambda: data_conn.fetchval(
                            f"SELECT EXISTS (SELECT 1 FROM {banks_table} WHERE bank_id = $1)",
                            bank_id,
                        ),
                        False,
                        regclass_name=banks_table,
                    )
                )

        if core_exists or not self.config.should_shard_new_bank(tenant_schema):
            return await self._insert_shared_route(conn, tenant_schema, bank_id)
        return await self._allocate_sharded_route(conn, tenant_schema, bank_id, core_conn=core_conn)

    async def _insert_shared_route(self, conn: Any, tenant_schema: str, bank_id: str) -> BankRoute:
        row = await conn.fetchrow(
            f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix, shard_schema_version) "
            "VALUES ($1, $2, 'shared', NULL, 0) "
            "ON CONFLICT (tenant_schema, bank_id) DO UPDATE "
            "SET backend = 'shared', table_prefix = NULL, synced_core_revision = NULL, shard_schema_version = 0 "
            f"WHERE {ROUTES_TABLE}.backend = 'deleted' "
            "RETURNING backend, table_prefix",
            tenant_schema,
            bank_id,
        )
        if not _is_in_transaction(conn):
            self._routes_table_exists = True
        if row is None:
            row = await conn.fetchrow(
                f"SELECT backend, table_prefix FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND bank_id = $2 AND backend <> 'deleted'",
                tenant_schema,
                bank_id,
            )
            if row is None:
                return BankRoute(tenant_schema=tenant_schema, bank_id=bank_id, backend="shared")
        return self._publish_row(conn, tenant_schema, bank_id, row)

    async def _resolve_initial_shard_version(self, data_conn: Any, tenant_schema: str) -> int:
        if latest_shard_schema_version() == 0:
            return 0
        alembic_table = fq_ident(tenant_schema, "alembic_version")
        rows = await run_ignoring_missing_table(
            data_conn,
            lambda: data_conn.fetch(f"SELECT version_num FROM {alembic_table} ORDER BY version_num"),
            None,
            regclass_name=alembic_table,
        )
        revs = None if rows is None else [str(r["version_num"]) for r in rows if r["version_num"]]
        return initial_shard_schema_version_for_revisions(revs)

    async def _allocate_sharded_route(
        self,
        conn: Any,
        tenant_schema: str,
        bank_id: str,
        *,
        core_conn: Any | None = None,
    ) -> BankRoute:
        initial_shard_version = await self._resolve_initial_shard_version(core_conn or conn, tenant_schema)
        raw_conn = _unwrap_conn(conn)
        for _ in range(_MAX_PREFIX_ATTEMPTS):
            candidate = f"bank_{secrets.token_hex(4)}"
            row = await conn.fetchrow(
                f"INSERT INTO {ROUTES_TABLE} "
                "(tenant_schema, bank_id, backend, table_prefix, shard_schema_version) "
                "VALUES ($1, $2, 'sharded', $3, $4) ON CONFLICT DO NOTHING "
                "RETURNING backend, table_prefix",
                tenant_schema,
                bank_id,
                candidate,
                initial_shard_version,
            )
            if not _is_in_transaction(conn):
                self._routes_table_exists = True
            if row is not None:
                return self._publish_row(conn, tenant_schema, bank_id, row)

            existing = await conn.fetchrow(
                f"SELECT backend, table_prefix FROM {ROUTES_TABLE} WHERE tenant_schema = $1 AND bank_id = $2",
                tenant_schema,
                bank_id,
            )
            if existing is not None and existing["backend"] != "deleted":
                return self._publish_row(conn, tenant_schema, bank_id, existing)

            if existing is not None and existing["backend"] == "deleted":
                try:
                    async with raw_conn.transaction():
                        revived = await conn.fetchrow(
                            f"UPDATE {ROUTES_TABLE} "
                            "SET backend = 'sharded', table_prefix = $3, "
                            "    synced_core_revision = NULL, shard_schema_version = $4 "
                            "WHERE tenant_schema = $1 AND bank_id = $2 AND backend = 'deleted' "
                            "RETURNING backend, table_prefix",
                            tenant_schema,
                            bank_id,
                            candidate,
                            initial_shard_version,
                        )
                except asyncpg.UniqueViolationError:
                    continue
                if revived is not None:
                    return self._publish_row(conn, tenant_schema, bank_id, revived)

        raise RuntimeError(
            f"Failed to allocate unique table_prefix for ({tenant_schema}, {bank_id}) "
            f"after {_MAX_PREFIX_ATTEMPTS} attempts"
        )

    async def delete_route(self, conn: Any, tenant_schema: str, bank_id: str) -> None:
        """Write a ``'deleted'`` tombstone for a sharded or pooled route and invalidate local caches."""
        async def _write_tombstone() -> None:
            has_promo_cols = bool(
                await conn.fetchval(
                    "SELECT EXISTS ("
                    "SELECT 1 FROM pg_attribute a "
                    "JOIN pg_class c ON c.oid = a.attrelid "
                    "JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = $1 AND c.relname = 'bank_storage_routes' "
                    "  AND a.attname = 'promotion_source_prefix' AND NOT a.attisdropped"
                    ")",
                    ROUTES_SCHEMA,
                )
            )
            if has_promo_cols:
                await conn.execute(
                    f"INSERT INTO {ROUTES_TABLE} "
                    "(tenant_schema, bank_id, backend, table_prefix, synced_core_revision, shard_schema_version) "
                    "VALUES ($1, $2, 'deleted', NULL, NULL, 0) "
                    "ON CONFLICT (tenant_schema, bank_id) DO UPDATE "
                    "SET backend = 'deleted', table_prefix = NULL, "
                    "    synced_core_revision = NULL, shard_schema_version = 0, "
                    "    policy = 'auto', migration_state = 'idle', "
                    "    promotion_prefix = NULL, promotion_source_prefix = NULL, "
                    "    attempt_id = NULL, capture_ready = false, progress = '{}'::jsonb, "
                    "    retry_after = NULL, last_error = NULL, "
                    "    threshold_samples = 0, sampled_at = NULL, updated_at = clock_timestamp()",
                    tenant_schema,
                    bank_id,
                )
            else:
                await conn.execute(
                    f"INSERT INTO {ROUTES_TABLE} "
                    "(tenant_schema, bank_id, backend, table_prefix, synced_core_revision, shard_schema_version) "
                    "VALUES ($1, $2, 'deleted', NULL, NULL, 0) "
                    "ON CONFLICT (tenant_schema, bank_id) DO UPDATE "
                    "SET backend = 'deleted', table_prefix = NULL, "
                    "    synced_core_revision = NULL, shard_schema_version = 0",
                    tenant_schema,
                    bank_id,
                )

        try:
            await self._query_routes_table(conn, _write_tombstone, None)
        finally:
            self.invalidate_local(tenant_schema, bank_id)

    async def delete_shared_route(self, conn: Any, tenant_schema: str, bank_id: str) -> None:
        """Remove a committed ``'shared'`` route so a deleted bank can be recreated under the active policy."""
        try:
            await self._query_routes_table(
                conn,
                lambda: conn.execute(
                    f"DELETE FROM {ROUTES_TABLE} "
                    "WHERE tenant_schema = $1 AND bank_id = $2 AND backend = 'shared'",
                    tenant_schema,
                    bank_id,
                ),
                None,
            )
        finally:
            self.invalidate_local(tenant_schema, bank_id)
