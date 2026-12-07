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

ENV_MODE = "EXT_PG_BANK_SHARDING_MODE"
ENV_TENANT_ALLOWLIST = "EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST"
ENV_DATABASE_URL = "EXT_PG_BANK_SHARDING_DATABASE_URL"

DEFAULT_MODE: Literal["auto", "none", "all_new", "allowlist"] = "auto"
_KNOWN_BACKEND_MAX_ENTRIES = 4096
_VALID_MODES = frozenset({"auto", "none", "all_new", "allowlist"})
_MAX_PREFIX_ATTEMPTS = 32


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
    """Configuration controlling new-bank shard assignment and online promotion."""

    mode: Literal["auto", "none", "all_new", "allowlist"] = DEFAULT_MODE
    tenant_allowlist: frozenset[str] = frozenset()
    database_url: str | None = None
    promote_min_rows: int = 500000
    max_concurrent_migrations: int = 1
    max_sharded_banks: int = 2000

    def __post_init__(self) -> None:
        if self.promote_min_rows < 0 or min(self.max_concurrent_migrations, self.max_sharded_banks) <= 0:
            raise ValueError("Promotion threshold must be nonnegative and caps positive")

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
        )

    def should_shard_new_bank(self, tenant_schema: str) -> bool:
        if self.mode in {"none", "auto"}:
            return False
        return True if self.mode == "all_new" else tenant_schema in self.tenant_allowlist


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


class RouteStore:
    """Reads and atomically allocates per-bank storage routes in PostgreSQL."""

    def __init__(self, config: ShardingConfig) -> None:
        self.config = config
        self._routes_table_exists = False
        self._known_backends: OrderedDict[tuple[str, str], Literal["shared", "sharded"]] = OrderedDict()
        self._known_lock = threading.Lock()
        self._known_max = _KNOWN_BACKEND_MAX_ENTRIES

    def close(self) -> None:
        self._routes_table_exists = False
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

    def known_backend(self, tenant_schema: str, bank_id: str) -> Literal["shared", "sharded"] | None:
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
        """Write a ``'deleted'`` tombstone for a sharded route and invalidate local caches."""
        try:
            await self._query_routes_table(
                conn,
                lambda: conn.execute(
                    f"INSERT INTO {ROUTES_TABLE} "
                    "(tenant_schema, bank_id, backend, table_prefix, synced_core_revision, shard_schema_version) "
                    "VALUES ($1, $2, 'deleted', NULL, NULL, 0) "
                    "ON CONFLICT (tenant_schema, bank_id) DO UPDATE "
                    "SET backend = 'deleted', table_prefix = NULL, "
                    "    synced_core_revision = NULL, shard_schema_version = 0",
                    tenant_schema,
                    bank_id,
                ),
                None,
            )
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
