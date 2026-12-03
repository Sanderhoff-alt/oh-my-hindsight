"""Sharded PostgreSQL MemoriesExtension subclassing upstream ``PostgresMemories``."""

from __future__ import annotations

import asyncio
from collections import Counter, OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
import functools
import inspect
import logging
import os
import time
from typing import Any
from weakref import WeakKeyDictionary

import asyncpg
from hindsight_api._vector_index import configured_vector_extension
from hindsight_api.config import DEFAULT_DATABASE_SCHEMA, DEFAULT_EMBEDDING_DIMENSION, get_config
from hindsight_api.engine.db.base import DatabaseConnection
from hindsight_api.engine.db.ops_postgresql import PostgreSQLOps
from hindsight_api.engine.db.postgresql import PostgreSQLBackend
from hindsight_api.engine.db_utils import acquire_with_retry
from hindsight_api.engine.memories import raise_if_bank_gone
from hindsight_api.engine.memories.base import (
    BankContentCounts,
    MemoryLocation,
    StoreWriteUnavailable,
    TypedMemoryScope,
)
from hindsight_api.engine.memories.pg.entity_resolver import EntityResolver
from hindsight_api.engine.memories.pg.link_expansion import LinkExpansionRetriever
from hindsight_api.engine.memories.postgres import PostgresMemories
from hindsight_api.engine.schema import fq_table_explicit, get_current_schema
from hindsight_api.engine.search.graph_retrieval import GraphRetriever
from hindsight_api.models import RequestContext
from hindsight_api.pg0 import resolve_database_url
from hindsight_api.schema_context import _current_schema
from hindsight_ext_composite.migrations import run_extension_migrations

from pg_bank_sharding._seams import (
    get_active_route_ctx,
    get_active_shard_prefix,
    install_sharding_seams,
    shard_prefix_scope,
    shard_route_scope,
)
from pg_bank_sharding.ddl import (
    SHARD_TABLE_ORDER,
    bank_xact_advisory_lock,
    drop_bank_tables,
    get_column_vector_dimension,
    is_shard_reembed_active,
    provision_bank_tables,
    shard_tables_and_vector_index_ready,
)
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import (
    ROUTES_TABLE,
    BankRoute,
    RouteStore,
    ShardingConfig,
    _is_in_transaction,
    _unwrap_conn,
    fq_ident,
    make_table_resolver,
    run_ignoring_missing_table,
)

install_sharding_seams()

logger = logging.getLogger(__name__)

_SHARD_BATCH_SIZE = 50
_CONFIG_DIM_FIELDS_BY_PROVIDER: dict[str, str] = {
    "onnx": "embeddings_onnx_dimensions",
    "openai": "embeddings_openai_dimensions",
    "openrouter": "embeddings_openai_dimensions",
    "requesty": "embeddings_openai_dimensions",
    "zeroentropy": "embeddings_zeroentropy_dimensions",
    "nvidia": "embeddings_nvidia_dimensions",
    "cohere": "embeddings_cohere_output_dimensions",
    "litellm": "embeddings_litellm_dimensions",
    "litellm-sdk": "embeddings_litellm_sdk_output_dimensions",
    "google": "embeddings_gemini_output_dimensionality",
}


def _watermark_select_sql(docs_tbl: str, mu_tbl: str, param: str) -> str:
    return (
        f"SELECT {param}::text AS bank_id, "
        f"(SELECT MAX(created_at) FROM {docs_tbl} WHERE bank_id = {param}) AS last_document_at, "
        f"(SELECT MAX(updated_at) FROM {docs_tbl} WHERE bank_id = {param}) AS last_document_write_at, "
        f"(SELECT MAX(updated_at) FROM {mu_tbl} WHERE bank_id = {param}) AS last_fact_at"
    )


def _overlay_watermarks(
    rows: list[Any],
    watermarks: Mapping[str, tuple[datetime | None, datetime | None, datetime | None]],
) -> list[Any]:
    merged: list[Any] = []
    for row in rows:
        bid = str(row["bank_id"])
        if bid not in watermarks:
            merged.append(row)
            continue
        doc_at, doc_write_at, fact_at = watermarks[bid]
        updated = dict(row)
        updated["last_document_at"] = doc_at
        updated["last_document_write_at"] = doc_write_at
        updated["last_fact_at"] = fact_at
        merged.append(updated)
    return merged


class _ShardedLinkExpansionRetriever(LinkExpansionRetriever):
    """Graph retriever ensuring ``LinkExpansionRetriever.retrieve`` scopes ``<prefix>_*`` tables."""

    def __init__(self, store: "ShardedPostgresMemories") -> None:
        super().__init__()
        self._store = store

    async def retrieve(
        self,
        pool: Any,
        query_embedding_str: str,
        bank_id: str,
        fact_type: str,
        budget: int,
        **kwargs: Any,
    ) -> Any:
        async with self._store._scoped_bank_route(bank_id, conn_or_pool=pool):
            return await super().retrieve(
                pool, query_embedding_str, bank_id, fact_type, budget, **kwargs
            )


class ShardedEntityResolver(EntityResolver):
    """``EntityResolver`` subclass isolating pending entity stats and co-occurrences per bank shard."""

    def __init__(self, store: "ShardedPostgresMemories", pool: Any, **kwargs: Any) -> None:
        super().__init__(pool, **kwargs)
        self._store = store

    @staticmethod
    def _raw_task_id() -> int:
        task = asyncio.current_task()
        return id(task) if task is not None else 0

    def _task_key(self) -> Any:  # type: ignore[override]
        return (self._raw_task_id(), self._store._schema(), get_active_shard_prefix())

    async def resolve_entities_batch(
        self,
        bank_id: str,
        entities_data: list[dict],
        context: str,
        unit_event_date: Any,
        conn: Any = None,
        entity_labels: list | None = None,
    ) -> list:
        async with self._store._scoped_bank_route(bank_id, conn_or_pool=conn or self.pool):
            return await super().resolve_entities_batch(
                bank_id,
                entities_data,
                context,
                unit_event_date,
                conn=conn,
                entity_labels=entity_labels,
            )

    async def reassert_entities_batch(
        self, bank_id: str, resolved_entities: list, conn: Any
    ) -> None:
        async with self._store._scoped_bank_route(bank_id, conn_or_pool=conn or self.pool):
            await super().reassert_entities_batch(bank_id, resolved_entities, conn)

    async def link_units_to_entities_batch(
        self,
        unit_entity_pairs: list,
        conn: Any = None,
        bank_id: str | None = None,
    ) -> Any:
        if bank_id is not None:
            async with self._store._scoped_bank_route(bank_id, conn_or_pool=conn or self.pool):
                return await super().link_units_to_entities_batch(
                    unit_entity_pairs, conn=conn, bank_id=bank_id
                )
        return await super().link_units_to_entities_batch(
            unit_entity_pairs, conn=conn, bank_id=bank_id
        )

    def discard_pending_stats(self) -> None:
        raw_id = self._raw_task_id()
        for key in [k for k in self._pending_stats if k[0] == raw_id]:
            self._pending_stats.pop(key, None)
        for key in [k for k in self._pending_cooccurrences if k[0] == raw_id]:
            self._pending_cooccurrences.pop(key, None)

    def forget_pending_mentions(self, entity_ids: list[str]) -> None:
        if not entity_ids:
            return
        raw_id = self._raw_task_id()
        left = Counter(entity_ids)
        for key in [k for k in self._pending_stats if k[0] == raw_id]:
            pending = self._pending_stats.get(key)
            if not pending:
                continue
            kept = []
            for stat in pending:
                if left[stat.entity_id] > 0:
                    left[stat.entity_id] -= 1
                else:
                    kept.append(stat)
            if kept:
                pending[:] = kept
            else:
                self._pending_stats.pop(key, None)

    async def flush_pending_stats(self, conn: Any | None = None) -> None:
        raw_id = self._raw_task_id()
        keys = sorted(
            {
                k
                for k in (*self._pending_stats.keys(), *self._pending_cooccurrences.keys())
                if k[0] == raw_id
            },
            key=lambda item: (item[1], item[2] or ""),
        )
        try:
            for _, schema, prefix in keys:
                token = _current_schema.set(schema)
                try:
                    with shard_prefix_scope(prefix):
                        await super().flush_pending_stats(conn=conn)
                finally:
                    _current_schema.reset(token)
        finally:
            self.discard_pending_stats()


class ShardedPostgresMemories(PostgresMemories):
    """Routes sharded banks to per-bank ``<prefix>_*`` tables while keeping legacy banks shared."""

    name = "pg_bank_sharding"
    store_owned = False
    _drop_bank_storage_on_delete = True

    def __init__(self, config: Mapping[str, Any] | None = None, context: Any | None = None) -> None:
        install_sharding_seams()
        super().__init__(dict(config or {}))
        self._context = context
        self._sharding_config = ShardingConfig.from_env()
        self._route_store = RouteStore(self._sharding_config)
        self._core_backend: Any = None
        self._owns_core_backend = False
        self._core_dsn: str | None = None
        self._route_pool: asyncpg.Pool | None = None
        self._init_lock: asyncio.Lock | None = None
        self._route_schema_ready = False
        self._ensured_banks: OrderedDict[tuple[str, str], float] = OrderedDict()
        self._ensured_banks_max = 4096
        self._route_epoch = 0
        self._conn_route_memo: WeakKeyDictionary[
            DatabaseConnection, tuple[int, dict[tuple[str, str], BankRoute | None]]
        ] = WeakKeyDictionary()

    def _get_lock(self) -> asyncio.Lock:
        if self._init_lock is None:
            self._init_lock = asyncio.Lock()
        return self._init_lock

    @staticmethod
    def _schema() -> str:
        return get_current_schema() or DEFAULT_DATABASE_SCHEMA

    def _resolve_engine(self) -> Any:
        if self._context is None:
            return None
        get_engine = getattr(self._context, "get_memory_engine", None)
        if callable(get_engine):
            try:
                eng = get_engine()
                if eng is not None:
                    return eng
            except Exception:
                pass
        return getattr(self._context, "_memory_engine", None)

    def _resolve_core_db_url(self) -> str | None:
        engine = self._resolve_engine()
        candidates = (
            getattr(engine, "db_url", None) if engine is not None else None,
            self._core_dsn,
            getattr(self._core_backend, "dsn", None) if self._core_backend is not None else None,
            getattr(self._context, "database_url", None) if self._context is not None else None,
            os.getenv("HINDSIGHT_API_DATABASE_URL", "").strip() or None,
            get_config().database_url,
        )
        pg0_fallback: str | None = None
        for url in candidates:
            if not url:
                continue
            s = str(url).strip()
            if not s:
                continue
            if not s.startswith("pg0"):
                return s
            if pg0_fallback is None:
                pg0_fallback = s
        return pg0_fallback

    def _capture_backend(self, backend: Any) -> None:
        if backend is None:
            return
        if self._core_backend is None and hasattr(backend, "acquire"):
            self._core_backend = backend
        dsn = getattr(backend, "dsn", None)
        if dsn and (not self._core_dsn or str(self._core_dsn).startswith("pg0")):
            self._core_dsn = str(dsn)

    def _adopt_engine_backend(self) -> Any | None:
        engine = self._resolve_engine()
        eng_backend = getattr(engine, "_backend", None) if engine is not None else None
        if (
            eng_backend is not None
            and hasattr(eng_backend, "acquire")
            and getattr(eng_backend, "_pool", None) is not None
        ):
            self._core_backend = eng_backend
            self._owns_core_backend = False
            eng_dsn = getattr(engine, "db_url", None) or getattr(eng_backend, "dsn", None)
            if eng_dsn and not str(eng_dsn).startswith("pg0"):
                self._core_dsn = str(eng_dsn)
            return eng_backend
        return None

    async def _ensure_core_backend(self) -> Any:
        if self._core_backend is not None:
            return self._core_backend
        adopted = self._adopt_engine_backend()
        if adopted is not None:
            return adopted
        async with self._get_lock():
            if self._core_backend is not None:
                return self._core_backend
            adopted = self._adopt_engine_backend()
            if adopted is not None:
                return adopted
            raw_url = self._resolve_core_db_url()
            if not raw_url:
                raise RuntimeError("ShardedPostgresMemories requires a PostgreSQL database URL")
            resolved_url = await resolve_database_url(raw_url)
            self._core_dsn = resolved_url
            backend = PostgreSQLBackend()
            await backend.initialize(resolved_url, min_size=1, max_size=8, statement_cache_size=0)
            self._core_backend = backend
            self._owns_core_backend = True
            return backend

    async def _ensure_route_pool(self) -> asyncpg.Pool | None:
        route_url = self._sharding_config.database_url
        if not route_url:
            return None
        if self._route_pool is not None:
            pool_loop = getattr(self._route_pool, "_loop", None)
            if not getattr(self._route_pool, "_closed", False) and (
                pool_loop is None or not pool_loop.is_closed()
            ):
                return self._route_pool
            self._route_pool = None
        async with self._get_lock():
            if self._route_pool is None:
                resolved = await resolve_database_url(route_url)
                self._route_pool = await asyncpg.create_pool(resolved, min_size=1, max_size=4)
            return self._route_pool

    @asynccontextmanager
    async def _acquire_route_conn(self, core_conn: Any | None = None) -> AsyncIterator[Any]:
        route_pool = await self._ensure_route_pool()
        if route_pool is not None:
            async with route_pool.acquire() as rconn:
                yield rconn
            return
        if core_conn is not None:
            yield _unwrap_conn(core_conn)
            return
        backend = await self._ensure_core_backend()
        async with acquire_with_retry(backend) as conn:
            yield _unwrap_conn(conn)

    @asynccontextmanager
    async def _with_conn(self, conn: Any | None) -> AsyncIterator[Any]:
        if conn is not None:
            yield conn
            return
        backend = await self._ensure_core_backend()
        async with acquire_with_retry(backend) as acquired:
            yield acquired

    async def _ensure_route_table_ready(self) -> None:
        if self._route_schema_ready:
            return
        route_db_url = self._sharding_config.database_url or self._resolve_core_db_url()
        if route_db_url and route_db_url.startswith(("postgres://", "postgresql://")):
            await run_extension_migrations(
                MANIFEST.id,
                version_locations=MIGRATIONS_VERSIONS_DIR,
                schema=MANIFEST.migration_schema,
                database_url=route_db_url,
            )
            self._route_schema_ready = True

    def _memo_lookup(
        self, conn: DatabaseConnection, tenant_schema: str, bank_id: str
    ) -> tuple[bool, BankRoute | None]:
        entry = self._conn_route_memo.get(conn)
        if entry is None or entry[0] != self._route_epoch or (tenant_schema, bank_id) not in entry[1]:
            return False, None
        return True, entry[1][(tenant_schema, bank_id)]

    def _memo_store(
        self, conn: DatabaseConnection, tenant_schema: str, bank_id: str, route: BankRoute | None
    ) -> None:
        entry = self._conn_route_memo.get(conn)
        if entry is None or entry[0] != self._route_epoch:
            self._conn_route_memo[conn] = (self._route_epoch, {(tenant_schema, bank_id): route})
        else:
            entry[1][(tenant_schema, bank_id)] = route

    async def _resolve_route(
        self,
        bank_id: str,
        *,
        conn_or_pool: Any | None = None,
        schema: str | None = None,
        use_cache: bool = True,
    ) -> BankRoute | None:
        tenant_schema = schema or self._schema()
        if use_cache:
            hit, cached = self._route_store.cache.get_entry(tenant_schema, bank_id)
            if hit:
                return cached
            if isinstance(conn_or_pool, DatabaseConnection):
                m_hit, m_route = self._memo_lookup(conn_or_pool, tenant_schema, bank_id)
                if m_hit:
                    return m_route

        route_pool = await self._ensure_route_pool()
        if route_pool is not None:
            async with route_pool.acquire() as rconn:
                route = await self._route_store.get_route(
                    rconn, tenant_schema, bank_id, use_cache=use_cache
                )
        elif conn_or_pool is not None and hasattr(conn_or_pool, "fetchrow"):
            route = await self._route_store.get_route(
                conn_or_pool, tenant_schema, bank_id, use_cache=use_cache
            )
        elif conn_or_pool is not None and hasattr(conn_or_pool, "acquire"):
            self._capture_backend(conn_or_pool)
            async with acquire_with_retry(conn_or_pool) as acquired:
                route = await self._route_store.get_route(
                    acquired, tenant_schema, bank_id, use_cache=use_cache
                )
        else:
            backend = await self._ensure_core_backend()
            async with acquire_with_retry(backend) as acquired:
                route = await self._route_store.get_route(
                    acquired, tenant_schema, bank_id, use_cache=use_cache
                )

        if (
            use_cache
            and isinstance(conn_or_pool, DatabaseConnection)
            and not _is_in_transaction(conn_or_pool)
        ):
            self._memo_store(conn_or_pool, tenant_schema, bank_id, route)
        return route

    async def _resolve_schema_and_prefix(
        self,
        bank_id: str,
        *,
        conn_or_pool: Any | None = None,
        schema: str | None = None,
    ) -> tuple[str, str | None]:
        tenant_schema = schema or self._schema()
        active_ctx = get_active_route_ctx()
        if active_ctx is not None and active_ctx[0] == tenant_schema and active_ctx[1] == bank_id:
            return tenant_schema, active_ctx[2]
        route = await self._resolve_route(bank_id, conn_or_pool=conn_or_pool, schema=tenant_schema)
        prefix = route.table_prefix if route and route.is_sharded else None
        return tenant_schema, prefix

    def _invalidate_bank_route_state(self, tenant_schema: str, bank_id: str) -> None:
        self._route_epoch += 1
        self._ensured_banks.pop((tenant_schema, bank_id), None)
        self._route_store.cache.invalidate(tenant_schema, bank_id)
        self._route_store._forget_known_backend(tenant_schema, bank_id)

    async def _handle_missing_shard_table(
        self, tenant_schema: str, bank_id: str, conn_or_pool: Any = None
    ) -> None:
        self._invalidate_bank_route_state(tenant_schema, bank_id)
        if not _is_in_transaction(conn_or_pool):
            await raise_if_bank_gone(bank_id)

    @asynccontextmanager
    async def _scoped_bank_route(
        self,
        bank_id: str,
        *,
        conn_or_pool: Any = None,
        schema: str | None = None,
    ) -> AsyncIterator[tuple[str, str | None]]:
        resolved_schema, prefix = await self._resolve_schema_and_prefix(
            bank_id, conn_or_pool=conn_or_pool, schema=schema
        )
        try:
            with shard_route_scope(resolved_schema, bank_id, prefix):
                yield resolved_schema, prefix
        except asyncpg.UndefinedTableError:
            if prefix:
                await self._handle_missing_shard_table(resolved_schema, bank_id, conn_or_pool)
            raise

    @staticmethod
    async def _shard_tables_exist(
        conn: Any, schema: str, prefix: str | None, *tables: str
    ) -> bool:
        if not prefix:
            return False
        names = [fq_ident(schema, f"{prefix}_{t}") for t in (tables or ("memory_units",))]
        return bool(
            await conn.fetchval(
                "SELECT bool_and(to_regclass(n) IS NOT NULL) FROM unnest($1::text[]) AS n",
                names,
            )
        )

    async def is_sharded_on_conn(self, conn: Any, schema: str, bank_id: str) -> bool:
        """Return True when ``(schema, bank_id)`` is routed to per-bank shard tables."""
        route = await self._resolve_route(bank_id, conn_or_pool=conn, schema=schema)
        return bool(route and route.is_sharded)

    async def _get_routes_many_on_conn(
        self, conn: Any, tenant_schema: str, bank_ids: Sequence[str]
    ) -> dict[str, BankRoute]:
        async with self._acquire_route_conn(conn) as rconn:
            return await self._route_store.get_routes_many(rconn, tenant_schema, bank_ids)

    async def _list_sharded_routes_on_conn(self, conn: Any, tenant_schema: str) -> list[BankRoute]:
        async with self._acquire_route_conn(conn) as rconn:
            return await self._route_store.list_sharded_routes(rconn, tenant_schema=tenant_schema)

    # ------------------------------------------------------------------ lifecycle & ownership

    def store_owned_for(self, bank_id: str) -> bool:
        del bank_id
        return False

    def backend_name_for(self, bank_id: str) -> str:
        if get_active_shard_prefix():
            return "pg_bank_sharding:sharded"
        if self._route_store.known_backend(self._schema(), bank_id) == "sharded":
            return "pg_bank_sharding:sharded"
        return "postgres"

    @classmethod
    def alembic_version_locations(cls) -> list[str]:
        return []

    async def initialize(self) -> None:
        # Must remain connection-free here because MemoryEngine runs init_memories() in parallel with start_pg0().
        return None

    def _configured_embedding_dimension(self) -> int | None:
        engine = self._resolve_engine()
        embeddings = getattr(engine, "embeddings", None) if engine is not None else None
        dim = getattr(embeddings, "dimension", None) if embeddings is not None else None
        if isinstance(dim, int) and dim > 0:
            return int(dim)

        cfg = get_config()
        passage_cfg = getattr(cfg, "passage_embeddings", None) or cfg
        provider = str(getattr(passage_cfg, "embeddings_provider", "") or "").strip().lower()
        attr = _CONFIG_DIM_FIELDS_BY_PROVIDER.get(provider)
        if attr:
            explicit = getattr(passage_cfg, attr, None)
            if isinstance(explicit, int) and explicit > 0:
                return int(explicit)
        return None

    def _is_bank_ensured(self, tenant_schema: str, bank_id: str) -> bool:
        ttl = float(self._sharding_config.route_cache_ttl_seconds)
        if ttl <= 0:
            return False
        key = (tenant_schema, bank_id)
        ts = self._ensured_banks.get(key)
        if ts is None:
            return False
        if (time.monotonic() - ts) >= ttl:
            self._ensured_banks.pop(key, None)
            return False
        self._ensured_banks.move_to_end(key)
        return True

    def _mark_bank_ensured(self, tenant_schema: str, bank_id: str) -> None:
        ttl = float(self._sharding_config.route_cache_ttl_seconds)
        if ttl <= 0:
            return
        key = (tenant_schema, bank_id)
        self._ensured_banks[key] = time.monotonic()
        self._ensured_banks.move_to_end(key)
        while len(self._ensured_banks) > self._ensured_banks_max:
            self._ensured_banks.popitem(last=False)

    async def shutdown(self) -> None:
        self._route_epoch += 1
        self._ensured_banks.clear()
        self._conn_route_memo.clear()
        self._route_store.close()
        if self._route_pool is not None:
            try:
                await self._route_pool.close()
            except Exception:
                pass
            self._route_pool = None
        if self._owns_core_backend and self._core_backend is not None:
            try:
                await self._core_backend.shutdown()
            except Exception:
                pass
            self._core_backend = None
            self._owns_core_backend = False

    async def _bank_exists_in_core(self, raw_core: Any, tenant_schema: str, bank_id: str) -> bool:
        banks_table = fq_ident(tenant_schema, "banks")
        return bool(
            await run_ignoring_missing_table(
                raw_core,
                lambda: raw_core.fetchval(
                    f"SELECT EXISTS (SELECT 1 FROM {banks_table} WHERE bank_id = $1)",
                    bank_id,
                ),
                False,
                regclass_name=banks_table,
            )
        )

    async def ensure_bank_storage(self, bank_id: str) -> None:
        tenant_schema = self._schema()
        if self._is_bank_ensured(tenant_schema, bank_id):
            return
        backend = await self._ensure_core_backend()
        await self._ensure_route_table_ready()

        async with acquire_with_retry(backend) as core_conn:
            raw_core = _unwrap_conn(core_conn)
            async with self._acquire_route_conn(raw_core) as rconn:
                existing, is_deleted = await self._route_store.get_route_or_tombstone(
                    rconn, tenant_schema, bank_id
                )
                if existing is not None:
                    route = existing
                else:
                    in_core = (
                        False
                        if is_deleted
                        else await self._bank_exists_in_core(raw_core, tenant_schema, bank_id)
                    )
                    route = await self._route_store.ensure_route(
                        rconn, tenant_schema, bank_id, in_core_banks=in_core, core_conn=raw_core
                    )
                self._route_epoch += 1

            if not route.is_sharded:
                self._mark_bank_ensured(tenant_schema, bank_id)
                return

            dim = (
                self._configured_embedding_dimension()
                or await get_column_vector_dimension(raw_core, tenant_schema, "memory_units")
                or DEFAULT_EMBEDDING_DIMENSION
            )
            target_dim: int | None = int(dim)
            if route.table_prefix:
                if await shard_tables_and_vector_index_ready(
                    raw_core,
                    tenant_schema,
                    route.table_prefix,
                    expected_dimension=target_dim,
                ):
                    self._mark_bank_ensured(tenant_schema, bank_id)
                    return
                if await is_shard_reembed_active(
                    raw_core, tenant_schema, f"{route.table_prefix}_memory_units"
                ):
                    target_dim = None
                    if await shard_tables_and_vector_index_ready(
                        raw_core,
                        tenant_schema,
                        route.table_prefix,
                        expected_dimension=None,
                    ):
                        self._mark_bank_ensured(tenant_schema, bank_id)
                        return

            try:
                await provision_bank_tables(
                    raw_core,
                    route,
                    embedding_dimension=target_dim,
                    vector_extension=configured_vector_extension(),
                )
            except RuntimeError as exc:
                if str(exc).startswith("Cannot resize "):
                    raise StoreWriteUnavailable(
                        f"{exc} (different vector dimensions). "
                        "Run `pg-bank-sharding-admin reembed` or retry once re-embedding completes."
                    ) from exc
                raise
            self._mark_bank_ensured(tenant_schema, bank_id)

    async def drop_bank_storage(self, bank_id: str) -> None:
        tenant_schema = self._schema()
        self._invalidate_bank_route_state(tenant_schema, bank_id)
        backend = await self._ensure_core_backend()
        async with acquire_with_retry(backend) as core_conn:
            raw_core = _unwrap_conn(core_conn)
            async with self._acquire_route_conn(raw_core) as rconn:
                same_conn = rconn is raw_core
                deferred_action: str | None = None
                async with bank_xact_advisory_lock(raw_core, tenant_schema, bank_id):
                    route = await self._route_store.get_route(rconn, tenant_schema, bank_id, use_cache=False)
                    if route is None:
                        self._route_store.cache.invalidate(tenant_schema, bank_id)
                        return
                    if route.is_sharded and route.table_prefix:
                        await drop_bank_tables(raw_core, tenant_schema, route.table_prefix)
                        if same_conn:
                            await self._route_store.delete_route(rconn, tenant_schema, bank_id)
                        else:
                            deferred_action = "sharded"
                    else:
                        if same_conn:
                            await self._route_store.delete_shared_route(rconn, tenant_schema, bank_id)
                        else:
                            deferred_action = "shared"
                if deferred_action == "sharded":
                    await self._route_store.delete_route(rconn, tenant_schema, bank_id)
                elif deferred_action == "shared":
                    await self._route_store.delete_shared_route(rconn, tenant_schema, bank_id)

    # ------------------------------------------------------------------ graph & entity resolver hooks

    def graph_retriever(self) -> GraphRetriever:
        retriever_type = get_config().graph_retriever.lower()
        if retriever_type != "link_expansion":
            logger.warning("Unknown graph retriever %r, falling back to link_expansion", retriever_type)
        return _ShardedLinkExpansionRetriever(self)

    def create_entity_resolver(
        self,
        *,
        backend: Any,
        entity_lookup: str,
        entity_resolution_batch_size: int,
        intrabatch_merge_similarity: float,
        entity_resolution_max_candidates: int,
        merge_min_similarity: float,
    ) -> ShardedEntityResolver:
        self._capture_backend(backend)
        return ShardedEntityResolver(
            self,
            backend,
            entity_lookup=entity_lookup,
            entity_resolution_batch_size=entity_resolution_batch_size,
            intrabatch_merge_similarity=intrabatch_merge_similarity,
            entity_resolution_max_candidates=entity_resolution_max_candidates,
            merge_min_similarity=merge_min_similarity,
        )

    # ------------------------------------------------------------------ vector index & write guards

    async def insert_facts(
        self,
        *,
        conn: Any,
        ops: Any,
        bank_id: str,
        facts: list,
        document_id: str | None = None,
        defer_index: bool = False,
    ) -> list[str]:
        async with self._with_conn(conn) as c:
            active_ops = ops if ops is not None else PostgreSQLOps()
            try:
                async with self._scoped_bank_route(bank_id, conn_or_pool=c):
                    return await super().insert_facts(
                        conn=c,
                        ops=active_ops,
                        bank_id=bank_id,
                        facts=facts,
                        document_id=document_id,
                        defer_index=defer_index,
                    )
            except asyncpg.DataError as exc:
                msg = str(exc).lower()
                if "dimensions" in msg or "vector" in msg:
                    raise StoreWriteUnavailable(
                        f"{exc}. Run `pg-bank-sharding-admin reembed` or retry once re-embedding completes."
                    ) from exc
                raise

    async def count_bank_contents(
        self, *, conn: Any, fq_table: Any, bank_id: str
    ) -> BankContentCounts:
        async with self._with_conn(conn) as c:
            schema, prefix = await self._resolve_schema_and_prefix(bank_id, conn_or_pool=c)
            if prefix and not await self._shard_tables_exist(
                c, schema, prefix, "memory_units", "entities", "documents"
            ):
                self._invalidate_bank_route_state(schema, bank_id)
                return BankContentCounts()
            with shard_route_scope(schema, bank_id, prefix):
                return await super().count_bank_contents(conn=c, fq_table=fq_table, bank_id=bank_id)

    async def purge_bank_rows(
        self, *, conn: Any, fq_table: Any, bank_id: str
    ) -> list[str]:
        async with self._with_conn(conn) as c:
            schema, prefix = await self._resolve_schema_and_prefix(bank_id, conn_or_pool=c)
            if prefix and not await self._shard_tables_exist(
                c, schema, prefix, *SHARD_TABLE_ORDER
            ):
                self._invalidate_bank_route_state(schema, bank_id)
                prefix = None
            with shard_route_scope(schema, bank_id, prefix):
                return await super().purge_bank_rows(conn=c, fq_table=fq_table, bank_id=bank_id)

    async def bank_memories_of_type(
        self, *, conn: Any, fq_table: Any, bank_id: str, fact_type: str
    ) -> TypedMemoryScope:
        async with self._with_conn(conn) as c:
            schema, prefix = await self._resolve_schema_and_prefix(bank_id, conn_or_pool=c)
            if prefix and not await self._shard_tables_exist(c, schema, prefix, "memory_units"):
                self._invalidate_bank_route_state(schema, bank_id)
                return TypedMemoryScope()
            with shard_route_scope(schema, bank_id, prefix):
                return await super().bank_memories_of_type(
                    conn=c, fq_table=fq_table, bank_id=bank_id, fact_type=fact_type
                )

    async def delete_bank_memories_of_type(
        self,
        *,
        conn: Any,
        ops: Any,
        fq_table: Any,
        bank_id: str,
        fact_type: str,
        unit_ids: list[str],
    ) -> None:
        async with self._with_conn(conn) as c:
            active_ops = ops if ops is not None else PostgreSQLOps()
            schema, prefix = await self._resolve_schema_and_prefix(bank_id, conn_or_pool=c)
            if prefix and not await self._shard_tables_exist(
                c, schema, prefix, "memory_links", "memory_units", "invalidated_memory_units"
            ):
                self._invalidate_bank_route_state(schema, bank_id)
                return
            with shard_route_scope(schema, bank_id, prefix):
                await super().delete_bank_memories_of_type(
                    conn=c,
                    ops=active_ops,
                    fq_table=fq_table,
                    bank_id=bank_id,
                    fact_type=fact_type,
                    unit_ids=unit_ids,
                )

    async def create_bank_vector_indexes(
        self,
        *,
        conn: Any,
        ops: Any,
        fq_table: Any,
        bank_id: str,
        internal_id: str,
        index_clause: str,
        fact_types: dict[str, str],
    ) -> None:
        if await self.is_sharded_on_conn(conn, self._schema(), bank_id):
            return
        await super().create_bank_vector_indexes(
            conn=conn,
            ops=ops,
            fq_table=fq_table,
            bank_id=bank_id,
            internal_id=internal_id,
            index_clause=index_clause,
            fact_types=fact_types,
        )

    async def capped_memory_counts(
        self, *, conn: Any, schema: str, bank_id: str, fact_types: list[str], cap: int
    ) -> dict[str, int]:
        if await self.is_sharded_on_conn(conn, schema, bank_id):
            return {}
        return await super().capped_memory_counts(
            conn=conn, schema=schema, bank_id=bank_id, fact_types=fact_types, cap=cap
        )

    # ------------------------------------------------------------------ nullable-bank_id lookups

    async def _first_across_shards(
        self,
        conn: Any | None,
        bank_id: str | None,
        probe: Callable[[Any, str | None], Awaitable[Any]],
        *,
        table_hint: str = "memory_units",
    ) -> Any:
        async with self._with_conn(conn) as c:
            if bank_id is not None:
                async with self._scoped_bank_route(bank_id, conn_or_pool=c):
                    return await probe(c, bank_id)
            with shard_prefix_scope(None):
                hit = await probe(c, None)
            if hit is not None:
                return hit
            tenant_schema = self._schema()
            for route in await self._list_sharded_routes_on_conn(c, tenant_schema):
                target_tbl = make_table_resolver(tenant_schema, route.table_prefix)(table_hint)

                async def _probe_shard(r: BankRoute = route) -> Any:
                    with shard_route_scope(tenant_schema, r.bank_id, r.table_prefix):
                        return await probe(c, r.bank_id)

                hit = await run_ignoring_missing_table(
                    c, _probe_shard, None, regclass_name=target_tbl
                )
                if hit is not None:
                    return hit
            return None

    async def get_chunk_row(
        self, *, conn: Any, fq_table: Any, bank_id: str | None, chunk_id: str
    ) -> Mapping[str, Any] | None:
        return await self._first_across_shards(
            conn,
            bank_id,
            lambda c, bid: super(ShardedPostgresMemories, self).get_chunk_row(
                conn=c, fq_table=fq_table, bank_id=bid, chunk_id=chunk_id
            ),
            table_hint="chunks",
        )

    async def locate_memory(
        self, *, conn: Any, fq_table: Any, bank_id: str | None, unit_id: str
    ) -> MemoryLocation | None:
        return await self._first_across_shards(
            conn,
            bank_id,
            lambda c, bid: super(ShardedPostgresMemories, self).locate_memory(
                conn=c, fq_table=fq_table, bank_id=bid, unit_id=unit_id
            ),
        )

    async def locate_memories(
        self, *, conn: Any, fq_table: Any, bank_id: str | None, unit_ids: list[str]
    ) -> list[MemoryLocation]:
        if not unit_ids:
            return []
        async with self._with_conn(conn) as c:
            if bank_id is not None:
                async with self._scoped_bank_route(bank_id, conn_or_pool=c):
                    return await super().locate_memories(
                        conn=c, fq_table=fq_table, bank_id=bank_id, unit_ids=unit_ids
                    )
            with shard_prefix_scope(None):
                results = list(
                    await super().locate_memories(
                        conn=c, fq_table=fq_table, bank_id=None, unit_ids=unit_ids
                    )
                )
            seen = {loc.unit_id for loc in results}
            remaining = [uid for uid in unit_ids if uid not in seen]
            if not remaining:
                return results
            tenant_schema = self._schema()
            for route in await self._list_sharded_routes_on_conn(c, tenant_schema):
                if not remaining:
                    break
                mu_tbl = make_table_resolver(tenant_schema, route.table_prefix)("memory_units")

                async def _locate_shard(
                    r: BankRoute = route, rem: list[str] = remaining
                ) -> list[MemoryLocation]:
                    with shard_route_scope(tenant_schema, r.bank_id, r.table_prefix):
                        return await super(ShardedPostgresMemories, self).locate_memories(
                            conn=c, fq_table=fq_table, bank_id=r.bank_id, unit_ids=rem
                        )

                hits = await run_ignoring_missing_table(
                    c, _locate_shard, [], regclass_name=mu_tbl
                )
                for hit in hits:
                    if hit.unit_id not in seen:
                        seen.add(hit.unit_id)
                        results.append(hit)
                remaining = [uid for uid in remaining if uid not in seen]
            return results

    async def delete_memory(
        self, *, conn: Any, ops: Any, fq_table: Any, bank_id: str | None, unit_id: str
    ) -> str | None:
        active_ops = ops if ops is not None else PostgreSQLOps()
        return await self._first_across_shards(
            conn,
            bank_id,
            lambda c, bid: super(ShardedPostgresMemories, self).delete_memory(
                conn=c, ops=active_ops, fq_table=fq_table, bank_id=bid, unit_id=unit_id
            ),
        )

    # ------------------------------------------------------------------ mixed-bank listings & gauges

    async def _fetch_sharded_bank_watermarks(
        self,
        conn: Any,
        tenant_schema: str,
        sharded_routes: Sequence[BankRoute],
    ) -> dict[str, tuple[datetime | None, datetime | None, datetime | None]]:
        out: dict[str, tuple[datetime | None, datetime | None, datetime | None]] = {}
        for start in range(0, len(sharded_routes), _SHARD_BATCH_SIZE):
            batch = sharded_routes[start : start + _SHARD_BATCH_SIZE]
            selects: list[str] = []
            params: list[Any] = []
            for route in batch:
                fq = make_table_resolver(tenant_schema, route.table_prefix)
                idx = len(params) + 1
                params.append(route.bank_id)
                selects.append(_watermark_select_sql(fq("documents"), fq("memory_units"), f"${idx}"))
            union_q = " UNION ALL ".join(selects)
            batch_rows = await run_ignoring_missing_table(
                conn,
                lambda q=union_q, p=params: conn.fetch(q, *p),
                None,
            )
            if batch_rows is None:
                batch_rows = []
                for route in batch:
                    fq = make_table_resolver(tenant_schema, route.table_prefix)
                    mu_tbl = fq("memory_units")
                    single_q = _watermark_select_sql(fq("documents"), mu_tbl, "$1")
                    row = await run_ignoring_missing_table(
                        conn,
                        lambda q=single_q, bid=route.bank_id: conn.fetchrow(q, bid),
                        None,
                        regclass_name=mu_tbl,
                    )
                    if row is not None:
                        batch_rows.append(row)
                    else:
                        self._invalidate_bank_route_state(tenant_schema, route.bank_id)
            for row in batch_rows:
                out[str(row["bank_id"])] = (
                    row["last_document_at"],
                    row["last_document_write_at"],
                    row["last_fact_at"],
                )
        return out

    async def list_bank_rows(
        self, *, conn: Any, fq_table: Any, where_clause: str, params: list[str]
    ) -> list:
        with shard_prefix_scope(None):
            rows = await super().list_bank_rows(
                conn=conn, fq_table=fq_table, where_clause=where_clause, params=params
            )
        if not rows:
            return rows
        tenant_schema = self._schema()
        routes = await self._get_routes_many_on_conn(
            conn, tenant_schema, [str(r["bank_id"]) for r in rows]
        )
        sharded = [r for r in routes.values() if r.is_sharded]
        if not sharded:
            return rows
        watermarks = await self._fetch_sharded_bank_watermarks(conn, tenant_schema, sharded)
        return _overlay_watermarks(rows, watermarks)

    async def bank_page_rows(
        self, *, conn: Any, fq_table: Any, bank_ids: list[str], sql_owned: list[str]
    ) -> list:
        if not bank_ids:
            return []
        tenant_schema = self._schema()
        routes = await self._get_routes_many_on_conn(conn, tenant_schema, bank_ids)
        sharded_ids = {bid for bid, r in routes.items() if r.is_sharded}
        shared_sql_owned = [bid for bid in sql_owned if bid not in sharded_ids]
        with shard_prefix_scope(None):
            rows = await super().bank_page_rows(
                conn=conn, fq_table=fq_table, bank_ids=bank_ids, sql_owned=shared_sql_owned
            )
        if not sharded_ids or not rows:
            return rows
        sharded = [routes[str(r["bank_id"])] for r in rows if str(r["bank_id"]) in sharded_ids]
        watermarks = await self._fetch_sharded_bank_watermarks(conn, tenant_schema, sharded)
        return _overlay_watermarks(rows, watermarks)

    async def bank_fact_counts(
        self, *, conn: Any, fq_table: Any, bank_ids: list[str]
    ) -> dict[str, int]:
        if not bank_ids:
            return {}
        tenant_schema = self._schema()
        routes = await self._get_routes_many_on_conn(conn, tenant_schema, bank_ids)
        sharded = [r for r in routes.values() if r.is_sharded]
        sharded_ids = {r.bank_id for r in sharded}
        shared_ids = [bid for bid in bank_ids if bid not in sharded_ids]
        counts: dict[str, int] = {}
        if shared_ids:
            with shard_prefix_scope(None):
                counts.update(
                    await super().bank_fact_counts(conn=conn, fq_table=fq_table, bank_ids=shared_ids)
                )
        for start in range(0, len(sharded), _SHARD_BATCH_SIZE):
            batch = sharded[start : start + _SHARD_BATCH_SIZE]
            selects: list[str] = []
            params: list[Any] = []
            for route in batch:
                mu_tbl = make_table_resolver(tenant_schema, route.table_prefix)("memory_units")
                idx = len(params) + 1
                params.append(route.bank_id)
                selects.append(
                    f"SELECT ${idx}::text AS bank_id, "
                    f"(SELECT COUNT(*) FROM {mu_tbl} WHERE bank_id = ${idx}) AS fact_count"
                )
            union_q = " UNION ALL ".join(selects)
            batch_rows = await run_ignoring_missing_table(
                conn,
                lambda q=union_q, p=params: conn.fetch(q, *p),
                None,
            )
            if batch_rows is None:
                for route in batch:
                    mu_tbl = make_table_resolver(tenant_schema, route.table_prefix)("memory_units")
                    raw_cnt = await run_ignoring_missing_table(
                        conn,
                        lambda tbl=mu_tbl, bid=route.bank_id: conn.fetchval(
                            f"SELECT COUNT(*) FROM {tbl} WHERE bank_id = $1", bid
                        ),
                        None,
                        regclass_name=mu_tbl,
                    )
                    if raw_cnt is None:
                        self._invalidate_bank_route_state(tenant_schema, route.bank_id)
                    elif raw_cnt:
                        counts[route.bank_id] = int(raw_cnt)
            else:
                for row in batch_rows:
                    cnt = int(row["fact_count"] or 0)
                    if cnt:
                        counts[str(row["bank_id"])] = cnt
        return counts

    async def count_consolidation_backlog(
        self,
        *,
        conn: Any,
        schema: str,
        per_bank: bool,
        bank_ids: Callable[[], Awaitable[list[str]]] | None = None,
    ) -> dict[str | None, int]:
        async with self._with_conn(conn) as c:
            with shard_prefix_scope(None):
                counts = await super().count_consolidation_backlog(
                    conn=c,
                    schema=schema,
                    per_bank=per_bank,
                    bank_ids=bank_ids or (lambda: asyncio.sleep(0, result=[])),
                )
            for route in await self._list_sharded_routes_on_conn(c, schema):
                mu_tbl = make_table_resolver(schema, route.table_prefix)("memory_units")
                cnt = int(
                    await run_ignoring_missing_table(
                        c,
                        lambda tbl=mu_tbl, bid=route.bank_id: c.fetchval(
                            f"SELECT COUNT(*) FROM {tbl} "
                            "WHERE bank_id = $1 AND consolidated_at IS NULL "
                            "AND consolidation_failed_at IS NULL "
                            "AND fact_type IN ('experience', 'world')",
                            bid,
                        ),
                        0,
                        regclass_name=mu_tbl,
                    )
                    or 0
                )
                if cnt:
                    key: str | None = route.bank_id if per_bank else None
                    counts[key] = counts.get(key, 0) + cnt
            return counts

    async def count_consolidation_failed(
        self,
        *,
        conn: Any,
        schema: str,
        per_bank: bool,
        bank_ids: Callable[[], Awaitable[list[str]]] | None = None,
    ) -> dict[str | None, int]:
        async with self._with_conn(conn) as c:
            with shard_prefix_scope(None):
                counts = await super().count_consolidation_failed(
                    conn=c,
                    schema=schema,
                    per_bank=per_bank,
                    bank_ids=bank_ids or (lambda: asyncio.sleep(0, result=[])),
                )
            for route in await self._list_sharded_routes_on_conn(c, schema):
                mu_tbl = make_table_resolver(schema, route.table_prefix)("memory_units")
                cnt = int(
                    await run_ignoring_missing_table(
                        c,
                        lambda tbl=mu_tbl, bid=route.bank_id: c.fetchval(
                            f"SELECT COUNT(*) FROM {tbl} "
                            "WHERE bank_id = $1 AND consolidation_failed_at IS NOT NULL "
                            "AND fact_type IN ('experience', 'world')",
                            bid,
                        ),
                        0,
                        regclass_name=mu_tbl,
                    )
                    or 0
                )
                if cnt:
                    key: str | None = route.bank_id if per_bank else None
                    counts[key] = counts.get(key, 0) + cnt
            return counts

    async def reconcile_sharded_consolidation(
        self, engine: Any, *, stop_event: asyncio.Event | None = None
    ) -> int:
        """Schedule background consolidation for sharded banks with eligible unconsolidated facts."""
        tenants = []
        tenant_ext = getattr(engine, "_tenant_extension", None)
        if tenant_ext is not None:
            try:
                tenants = await tenant_ext.list_tenants()
            except Exception as exc:
                logger.warning("Sharded consolidation reconcile tenant discovery failed: %s", exc)
                return 0

        tenant_by_schema = {t.schema: t for t in tenants if t.schema}
        default_schema = get_config().database_schema or DEFAULT_DATABASE_SCHEMA
        schemas = sorted({default_schema, *tenant_by_schema})
        submitted = 0

        for schema in schemas:
            if stop_event is not None and stop_event.is_set():
                break
            try:
                async with acquire_with_retry(engine._backend, max_retries=1) as conn:
                    sharded_routes = await self._list_sharded_routes_on_conn(conn, schema)
                    if not sharded_routes:
                        continue
                    ops_tbl = fq_table_explicit("async_operations", schema)
                    due_banks: list[str] = []
                    for route in sharded_routes:
                        mu_tbl = make_table_resolver(schema, route.table_prefix)("memory_units")
                        needs = await run_ignoring_missing_table(
                            conn,
                            lambda tbl=mu_tbl, bid=route.bank_id, ot=ops_tbl: conn.fetchval(
                                f"SELECT EXISTS ("
                                f"SELECT 1 FROM {tbl} m "
                                "WHERE m.bank_id = $1 AND m.consolidated_at IS NULL "
                                "AND m.consolidation_failed_at IS NULL "
                                "AND m.fact_type IN ('experience', 'world') "
                                f"AND NOT EXISTS (SELECT 1 FROM {ot} o WHERE o.bank_id = $1 "
                                "AND o.operation_type = 'consolidation' "
                                "AND o.status IN ('pending', 'processing'))"
                                ")",
                                bid,
                            ),
                            False,
                            regclass_name=mu_tbl,
                        )
                        if needs:
                            due_banks.append(route.bank_id)
            except Exception as exc:
                logger.warning("Sharded consolidation discovery failed for schema %s: %s", schema, exc)
                continue

            tenant = tenant_by_schema.get(schema)
            tenant_id = tenant.tenant_id if tenant is not None else None
            for bank_id in due_banks:
                if stop_event is not None and stop_event.is_set():
                    break
                token = _current_schema.set(schema)
                try:
                    req_ctx = RequestContext(internal=True, tenant_id=tenant_id)
                    resolved = await engine._config_resolver.resolve_full_config(bank_id, req_ctx)
                    if not (resolved.enable_observations and resolved.enable_auto_consolidation):
                        continue
                    await engine.submit_async_consolidation(bank_id=bank_id, request_context=req_ctx)
                    submitted += 1
                except Exception as exc:
                    logger.warning(
                        "Sharded consolidation reconcile failed for bank %s in %s: %s",
                        bank_id,
                        schema,
                        exc,
                    )
                finally:
                    _current_schema.reset(token)
        return submitted


def _extract_bank_id(sig: inspect.Signature, args: tuple[Any, ...], kwargs: dict[str, Any]) -> str | None:
    if "bank_id" in kwargs:
        return kwargs["bank_id"]
    bound = sig.bind_partial(None, *args, **kwargs)
    return bound.arguments.get("bank_id")


def _wrap_postgres_method(name: str, orig_fn: Callable[..., Any]) -> Callable[..., Any]:
    sig = inspect.signature(orig_fn)
    params = sig.parameters
    has_conn = "conn" in params
    has_backend = "backend" in params
    has_ops = "ops" in params
    is_pool_conn = name == "recall_unified"

    if inspect.isasyncgenfunction(orig_fn):

        @functools.wraps(orig_fn)
        async def _wrapped_asyncgen(self: ShardedPostgresMemories, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
            call_kwargs = dict(kwargs)
            if has_backend and call_kwargs.get("backend") is None:
                call_kwargs["backend"] = await self._ensure_core_backend()
            bank_id = _extract_bank_id(sig, args, call_kwargs)
            conn_or_pool = call_kwargs.get("backend") if has_backend else call_kwargs.get("conn")
            explicit_schema = call_kwargs.get("schema")
            if bank_id is not None:
                schema, prefix = await self._resolve_schema_and_prefix(
                    bank_id, conn_or_pool=conn_or_pool, schema=explicit_schema
                )
            else:
                schema = explicit_schema or self._schema()
                prefix = get_active_shard_prefix()

            agen = orig_fn(self, *args, **call_kwargs)
            try:
                while True:
                    try:
                        if bank_id is not None:
                            with shard_route_scope(schema, bank_id, prefix):
                                item = await agen.__anext__()
                        else:
                            with shard_prefix_scope(prefix):
                                item = await agen.__anext__()
                    except StopAsyncIteration:
                        break
                    except asyncpg.UndefinedTableError:
                        if bank_id is not None and prefix:
                            await self._handle_missing_shard_table(schema, bank_id, conn_or_pool)
                        raise
                    yield item
            finally:
                with shard_prefix_scope(prefix):
                    await agen.aclose()

        return _wrapped_asyncgen

    @functools.wraps(orig_fn)
    async def _wrapped_coro(self: ShardedPostgresMemories, *args: Any, **kwargs: Any) -> Any:
        call_kwargs = dict(kwargs)
        if has_ops and "ops" in call_kwargs and call_kwargs["ops"] is None:
            call_kwargs["ops"] = PostgreSQLOps()
        if has_backend and "backend" in call_kwargs and call_kwargs["backend"] is None:
            call_kwargs["backend"] = await self._ensure_core_backend()
        if is_pool_conn and "conn" in call_kwargs and call_kwargs["conn"] is None:
            call_kwargs["conn"] = await self._ensure_core_backend()

        bank_id = _extract_bank_id(sig, args, call_kwargs)
        explicit_schema = call_kwargs.get("schema")

        if has_conn and not is_pool_conn and "conn" in call_kwargs and call_kwargs["conn"] is None:
            async with self._with_conn(None) as acquired_conn:
                call_kwargs["conn"] = acquired_conn
                if bank_id is not None:
                    async with self._scoped_bank_route(
                        bank_id, conn_or_pool=acquired_conn, schema=explicit_schema
                    ):
                        return await orig_fn(self, *args, **call_kwargs)
                return await orig_fn(self, *args, **call_kwargs)

        conn_or_pool = call_kwargs.get("conn") if has_conn else call_kwargs.get("backend")
        if bank_id is not None:
            async with self._scoped_bank_route(
                bank_id, conn_or_pool=conn_or_pool, schema=explicit_schema
            ):
                return await orig_fn(self, *args, **call_kwargs)
        return await orig_fn(self, *args, **call_kwargs)

    return _wrapped_coro


def _install_postgres_method_wrappers() -> None:
    explicit_overrides = set(ShardedPostgresMemories.__dict__)
    for attr_name, attr_val in PostgresMemories.__dict__.items():
        if attr_name.startswith("_") or attr_name in explicit_overrides or not callable(attr_val):
            continue
        if not (inspect.iscoroutinefunction(attr_val) or inspect.isasyncgenfunction(attr_val)):
            continue
        if "bank_id" not in inspect.signature(attr_val).parameters:
            continue
        setattr(ShardedPostgresMemories, attr_name, _wrap_postgres_method(attr_name, attr_val))


_install_postgres_method_wrappers()

__all__ = ["ROUTES_TABLE", "SHARD_TABLE_ORDER", "ShardedEntityResolver", "ShardedPostgresMemories"]
