"""Sharded PostgreSQL MemoriesExtension subclassing upstream ``PostgresMemories``."""

from __future__ import annotations

import asyncio
from collections import Counter, OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
import functools
import inspect
import logging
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
    resolve_core_database_url,
    run_ignoring_missing_table,
)

from pg_bank_sharding.coordination import (
    FENCE, OWNER, Frame, Lease, active_lease, operation_frame, session_lock,
    transaction_fence, database_identity,
)
from pg_bank_sharding.ddl import _advisory_key

install_sharding_seams()

logger = logging.getLogger(__name__)

_SHARD_BATCH_SIZE = 50
_BACKLOG_PREDICATE = (
    "consolidated_at IS NULL AND consolidation_failed_at IS NULL AND fact_type IN ('experience', 'world')"
)
_FAILED_PREDICATE = "consolidation_failed_at IS NOT NULL AND fact_type IN ('experience', 'world')"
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


def _watermark_select_sql(fq: Callable[[str], str], param: str) -> str:
    docs_tbl, mu_tbl = fq("documents"), fq("memory_units")
    return (
        f"SELECT {param}::text AS bank_id, "
        f"(SELECT MAX(created_at) FROM {docs_tbl} WHERE bank_id = {param}) AS last_document_at, "
        f"(SELECT MAX(updated_at) FROM {docs_tbl} WHERE bank_id = {param}) AS last_document_write_at, "
        f"(SELECT MAX(updated_at) FROM {mu_tbl} WHERE bank_id = {param}) AS last_fact_at"
    )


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
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        async with self._store._scoped_bank_route(bank_id, conn_or_pool=pool):
            return await super().retrieve(pool, query_embedding_str, bank_id, fact_type, budget, *args, **kwargs)


class ShardedEntityResolver(EntityResolver):
    """``EntityResolver`` subclass isolating pending entity stats and co-occurrences per bank shard."""

    def __init__(self, store: "ShardedPostgresMemories", pool: Any, **kwargs: Any) -> None:
        super().__init__(pool, **kwargs)
        self._store = store
        self._pending_stats: dict[Any, Any] = self._pending_stats
        self._pending_cooccurrences: dict[Any, Any] = self._pending_cooccurrences
        self._buffer_leases: dict[Any, tuple[Any, Lease]] = {}
        self._release_tasks: set[asyncio.Task] = set()
        self._flush_key: ContextVar[Any] = ContextVar("omh_resolver_flush_key", default=None)

    @staticmethod
    def _raw_task_id() -> int:
        task = asyncio.current_task()
        return id(task) if task is not None else 0

    def _task_key(self) -> Any:  # type: ignore[override]
        explicit = self._flush_key.get()
        if explicit is not None:
            return explicit
        lease = active_lease.get()
        if lease is None or not lease.live:
            raise RuntimeError("Entity buffers require a live bank operation lease")
        return (self._raw_task_id(), lease.schema, lease.bank, id(lease))

    @asynccontextmanager
    async def _buffer_scope(self, bank_id: str, conn: Any):
        frame = operation_frame.get()
        if frame and frame.store is self._store and frame.live:
            async with self._store._scoped_bank_route(bank_id, conn_or_pool=conn):
                yield
            return
        schema = self._store._schema()
        bucket = (self._raw_task_id(), schema, bank_id)
        found = next((v for k,v in self._buffer_leases.items() if k[:3]==bucket and v[1].live), None)
        if found is None:
            manager = self._store._new_lease(schema,bank_id,caller=conn)
            lease = await manager.__aenter__()
            self._buffer_leases[(*bucket,id(lease))] = (manager,lease)
        else:
            manager,lease = found
        temporary = Frame(self._store, leases={(schema,bank_id):lease},owner=asyncio.current_task())
        token = operation_frame.set(temporary)
        try:
            async with self._store._scoped_bank_route(bank_id,conn_or_pool=conn):
                yield
        except BaseException:
            self.discard_pending_stats()
            raise
        finally:
            temporary.live = False
            operation_frame.reset(token)

    async def resolve_entities_batch(
        self,
        bank_id: str,
        entities_data: list[dict],
        context: str,
        unit_event_date: Any,
        conn: Any = None,
        entity_labels: list | None = None,
    ) -> list:
        async with self._buffer_scope(bank_id, conn or self.pool):
            return await super().resolve_entities_batch(
                bank_id, entities_data, context, unit_event_date, conn=conn, entity_labels=entity_labels
            )

    async def reassert_entities_batch(self, bank_id: str, resolved_entities: list, conn: Any) -> None:
        async with self._buffer_scope(bank_id, conn or self.pool):
            await super().reassert_entities_batch(bank_id, resolved_entities, conn)

    async def link_units_to_entities_batch(
        self, unit_entity_pairs: list, conn: Any = None, bank_id: str | None = None
    ) -> Any:
        if bank_id is None:
            groups: dict[str,list] = {}
            for pair in unit_entity_pairs:
                location = await self._store.locate_memory(conn=conn,fq_table=None,bank_id=None,unit_id=str(pair[0]))
                if location is None:
                    raise ValueError("Cannot attribute entity link to a live memory bank")
                groups.setdefault(location.bank_id,[]).append(pair)
            for bank in sorted(groups):
                await self.link_units_to_entities_batch(groups[bank],conn=conn,bank_id=bank)
            return None
        async with self._buffer_scope(bank_id, conn or self.pool):
            return await super().link_units_to_entities_batch(unit_entity_pairs, conn=conn, bank_id=bank_id)

    def discard_pending_stats(self) -> None:
        raw_id = self._raw_task_id()
        for bucket in (self._pending_stats, self._pending_cooccurrences):
            for key in [k for k in bucket if k[0] == raw_id]:
                bucket.pop(key, None)
        for key in [k for k in self._buffer_leases if k[0]==raw_id]:
            manager,_ = self._buffer_leases.pop(key)
            task = asyncio.create_task(manager.__aexit__(None,None,None))
            self._release_tasks.add(task)
            task.add_done_callback(self._release_tasks.discard)

    def forget_pending_mentions(self, entity_ids: list[str]) -> None:
        if not entity_ids:
            return
        raw_id = self._raw_task_id()
        left = Counter(entity_ids)
        for key in [k for k in self._pending_stats if k[0] == raw_id]:
            if not (pending := self._pending_stats.get(key)):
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
        keys = sorted({k for k in (*self._pending_stats,*self._pending_cooccurrences) if k[0]==raw_id})
        try:
            for key in keys:
                _,schema,bank,lease_id = key
                frame = operation_frame.get()
                lease = frame.leases.get((schema,bank)) if frame and frame.live else None
                if lease is None:
                    entry = self._buffer_leases.get(key)
                    lease = entry[1] if entry else None
                if lease is None or not lease.live or id(lease)!=lease_id:
                    raise RuntimeError("Buffered entity flush lost its owning operation lease")
                token = _current_schema.set(schema)
                key_token = self._flush_key.set(key)
                try:
                    await transaction_fence(conn,schema,bank)
                    prefix = lease.route.table_prefix if lease.route and lease.route.is_sharded else None
                    with shard_route_scope(schema,bank,prefix):
                        await super().flush_pending_stats(conn=conn)
                finally:
                    self._flush_key.reset(key_token)
                    _current_schema.reset(token)
        finally:
            self.discard_pending_stats()
            if self._release_tasks:
                await asyncio.gather(*self._release_tasks,return_exceptions=True)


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
        self._coord_pool: asyncpg.Pool | None = None
        self._promotion_task: asyncio.Task | None = None
        self._promotion_stopping = False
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
        if callable(get_engine := getattr(self._context, "get_memory_engine", None)):
            try:
                if (eng := get_engine()) is not None:
                    return eng
            except Exception:
                pass
        return getattr(self._context, "_memory_engine", None)

    def _resolve_core_db_url(self) -> str | None:
        return resolve_core_database_url(
            context=self._context,
            engine=self._resolve_engine(),
            extra_urls=(self._core_dsn, getattr(self._core_backend, "dsn", None)),
        )

    def _capture_backend(self, backend: Any) -> None:
        if backend is None:
            return
        if self._core_backend is None and hasattr(backend, "acquire"):
            self._core_backend = backend
        if (dsn := getattr(backend, "dsn", None)) and (not self._core_dsn or str(self._core_dsn).startswith("pg0")):
            self._core_dsn = str(dsn)

    def _adopt_engine_backend(self) -> Any | None:
        engine = self._resolve_engine()
        eng_backend = getattr(engine, "_backend", None)
        if eng_backend is not None and hasattr(eng_backend, "acquire") and getattr(eng_backend, "_pool", None) is not None:
            self._core_backend = eng_backend
            self._owns_core_backend = False
            if (eng_dsn := getattr(engine, "db_url", None) or getattr(eng_backend, "dsn", None)) and not str(
                eng_dsn
            ).startswith("pg0"):
                self._core_dsn = str(eng_dsn)
            return eng_backend
        return None

    def _ready_core_backend(self) -> Any | None:
        """Passively find a ready backend; native startup owns pg0 and its pool."""
        backend = self._core_backend or self._adopt_engine_backend()
        pool = getattr(backend, "_pool", None)
        if pool is None or getattr(pool, "_closed", False):
            return None
        loop = getattr(pool, "_loop", None)
        if loop is not None and loop.is_closed():
            return None
        return backend

    async def _ensure_core_backend(self) -> Any:
        if self._core_backend is not None and self._owns_core_backend:
            pool = getattr(self._core_backend,"_pool",None)
            loop = getattr(pool,"_loop",None)
            if pool is not None and loop is not None and loop.is_closed():
                try:
                    pool.terminate()
                except Exception:
                    pass
                self._core_backend = None
                self._owns_core_backend = False
        if self._core_backend is not None:
            return self._core_backend
        if (adopted := self._adopt_engine_backend()) is not None:
            return adopted
        async with self._get_lock():
            if self._core_backend is not None:
                return self._core_backend
            if (adopted := self._adopt_engine_backend()) is not None:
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
        core_url = self._resolve_core_db_url()
        if core_url and not core_url.startswith("pg0") and database_identity(route_url) == database_identity(core_url):
            return None
        if self._route_pool is not None:
            pool_loop = getattr(self._route_pool, "_loop", None)
            if not getattr(self._route_pool, "_closed", False) and (pool_loop is None or not pool_loop.is_closed()):
                return self._route_pool
            self._route_pool = None
        async with self._get_lock():
            if self._route_pool is None:
                self._route_pool = await asyncpg.create_pool(
                    await resolve_database_url(route_url), min_size=1, max_size=4
                )
            return self._route_pool

    @asynccontextmanager
    async def _acquire_route_conn(self, conn_or_pool: Any | None = None, *, unwrap: bool = True) -> AsyncIterator[Any]:
        route_pool = await self._ensure_route_pool()
        if route_pool is not None:
            async with route_pool.acquire() as rconn:
                yield rconn
            return
        if conn_or_pool is not None and hasattr(conn_or_pool, "fetchrow"):
            yield _unwrap_conn(conn_or_pool) if unwrap else conn_or_pool
            return
        if conn_or_pool is not None and hasattr(conn_or_pool, "acquire"):
            self._capture_backend(conn_or_pool)
            pool = conn_or_pool
        else:
            pool = await self._ensure_core_backend()
        async with acquire_with_retry(pool) as conn:
            yield _unwrap_conn(conn) if unwrap else conn

    @asynccontextmanager
    async def _with_conn(self, conn: Any | None) -> AsyncIterator[Any]:
        if conn is not None:
            yield conn
            return
        async with acquire_with_retry(await self._ensure_core_backend()) as acquired:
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

        async with self._acquire_route_conn(conn_or_pool, unwrap=False) as rconn:
            route = await self._route_store.get_route(rconn, tenant_schema, bank_id, use_cache=use_cache)

        if use_cache and isinstance(conn_or_pool, DatabaseConnection) and not _is_in_transaction(conn_or_pool):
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
        return tenant_schema, (route.table_prefix if route and route.is_sharded else None)

    def _invalidate_bank_route_state(self, tenant_schema: str, bank_id: str) -> None:
        self._route_epoch += 1
        self._ensured_banks.pop((tenant_schema, bank_id), None)
        self._route_store.invalidate_local(tenant_schema, bank_id)

    async def _handle_missing_shard_table(
        self, tenant_schema: str, bank_id: str, conn_or_pool: Any = None
    ) -> None:
        self._invalidate_bank_route_state(tenant_schema, bank_id)
        if not _is_in_transaction(conn_or_pool):
            await raise_if_bank_gone(bank_id)

    async def _ensure_coord_pool(self) -> Any:
        if self._coord_pool is None:
            await self._ensure_core_backend()
            async with self._get_lock():
                if self._coord_pool is None:
                    self._coord_pool = await asyncpg.create_pool(
                        self._core_dsn or self._resolve_core_db_url(), min_size=0, max_size=32,
                        statement_cache_size=0)
        return self._coord_pool

    @asynccontextmanager
    async def operation(self):
        current = operation_frame.get()
        if current is not None and current.store is self and current.live:
            task = asyncio.current_task()
            if task is not current.owner:
                current.tasks.add(task)
            yield current
            return
        async with AsyncExitStack() as stack:
            frame = Frame(self, stack=stack, owner=asyncio.current_task())
            token = operation_frame.set(frame)
            try:
                yield frame
            finally:
                # Native gather may raise before its sibling tasks complete. Their
                # inherited frame stays protected until every storage child finishes.
                while pending := [t for t in frame.tasks if t is not None and not t.done()]:
                    await asyncio.gather(*pending,return_exceptions=True)
                frame.live = False
                operation_frame.reset(token)

    @asynccontextmanager
    async def _coord_connection(self, supplied: Any = None):
        if supplied is not None:
            yield supplied
            return
        pool = await self._ensure_coord_pool()
        async with pool.acquire(timeout=5) as conn:
            yield conn

    @asynccontextmanager
    async def _new_lease(self, schema: str, bank: str, *, exclusive: bool = False, caller: Any = None, connection: Any = None):
        async with self._coord_connection(connection) as conn:
            async with session_lock(conn, FENCE, _advisory_key(schema, bank), shared=not exclusive):
                lease = Lease(schema, bank, conn, exclusive=exclusive)
                try:
                    # Route selection follows BOTH boundaries for caller transactions.
                    if not exclusive:
                        await transaction_fence(caller,schema,bank)
                    route_source = caller if callable(getattr(caller,"fetchrow",None)) else conn
                    async with self._acquire_route_conn(route_source) as route_conn:
                        lease.route = await self._route_store.get_route(route_conn, schema, bank, use_cache=False)
                    yield lease
                finally:
                    lease.live = False

    @asynccontextmanager
    async def bank_lifecycle(self, bank_ids: Sequence[str], *, schema: str | None = None):
        schema = schema or self._schema()
        current = operation_frame.get()
        if current and current.live and any((schema, b) in current.leases for b in bank_ids):
            raise RuntimeError("Cannot upgrade a storage operation lease to lifecycle ownership")
        async with self.operation() as frame:
            async with AsyncExitStack() as stack:
                pool = await self._ensure_coord_pool()
                conn = await stack.enter_async_context(pool.acquire(timeout=5))
                for bank in sorted(set(bank_ids)):
                    await stack.enter_async_context(session_lock(conn, OWNER, _advisory_key(schema, bank)))
                for bank in sorted(set(bank_ids)):
                    lease = await stack.enter_async_context(self._new_lease(schema, bank, exclusive=True))
                    frame.leases[(schema, bank)] = lease
                try:
                    yield
                finally:
                    for bank in bank_ids:
                        frame.leases.pop((schema, bank), None)

    @asynccontextmanager
    async def _scoped_bank_route(self, bank_id: str, *, conn_or_pool: Any = None,
                                 schema: str | None = None):
        schema = schema or self._schema()
        frame = operation_frame.get()
        key = (schema, bank_id)
        owned_frame = frame is not None and frame.store is self and frame.live
        if owned_frame:
            task = asyncio.current_task()
            if task is not frame.owner:
                frame.tasks.add(task)
        async with AsyncExitStack() as stack:
            lease = None
            if owned_frame:
                mutex = frame.locks.setdefault(key,asyncio.Lock())
                async with mutex:
                    lease = frame.leases.get(key)
                    if lease is None or not lease.live or lease.conn.is_closed():
                        async with frame.connection_lock:
                            if frame.connection is None:
                                pool = await self._ensure_coord_pool()
                                frame.connection = await frame.stack.enter_async_context(pool.acquire(timeout=5))
                            lease = await frame.stack.enter_async_context(self._new_lease(schema,bank_id,caller=conn_or_pool,connection=frame.connection))
                            frame.leases[key] = lease
            else:
                lease = await stack.enter_async_context(self._new_lease(schema,bank_id,caller=conn_or_pool))
            if not lease.exclusive:
                await transaction_fence(conn_or_pool, schema, bank_id)
            prefix = lease.route.table_prefix if lease.route and lease.route.is_sharded else None
            token = active_lease.set(lease)
            try:
                with shard_route_scope(schema, bank_id, prefix):
                    yield schema, prefix
            except asyncpg.UndefinedTableError:
                if prefix:
                    await self._handle_missing_shard_table(schema, bank_id, conn_or_pool)
                raise
            finally:
                active_lease.reset(token)

    @staticmethod
    async def _shard_tables_exist(conn: Any, schema: str, prefix: str | None, *tables: str) -> bool:
        if not prefix:
            return False
        names = [fq_ident(schema, f"{prefix}_{t}") for t in (tables or ("memory_units",))]
        return bool(
            await conn.fetchval("SELECT bool_and(to_regclass(n) IS NOT NULL) FROM unnest($1::text[]) AS n", names)
        )

    async def is_sharded_on_conn(self, conn: Any, schema: str, bank_id: str) -> bool:
        """Return True when ``(schema, bank_id)`` is routed to per-bank shard tables."""
        async with self._scoped_bank_route(bank_id,conn_or_pool=conn,schema=schema) as (_,prefix):
            return bool(prefix)

    async def _get_routes_many_on_conn(
        self, conn: Any, tenant_schema: str, bank_ids: Sequence[str]
    ) -> dict[str, BankRoute]:
        async with self._acquire_route_conn(conn) as rconn:
            return await self._route_store.get_routes_many(rconn, tenant_schema, bank_ids)

    async def _list_sharded_routes_on_conn(self, conn: Any, tenant_schema: str) -> list[BankRoute]:
        async with self._acquire_route_conn(conn) as rconn:
            return await self._route_store.list_sharded_routes(rconn, tenant_schema=tenant_schema)

    @asynccontextmanager
    async def _coherent_banks(self, conn: Any, schema: str, banks: Sequence[str]):
        async with self.operation():
            for bank in sorted(set(banks)):
                async with self._scoped_bank_route(bank,conn_or_pool=conn,schema=schema):
                    pass
            yield

    def store_owned_for(self, bank_id: str) -> bool:
        del bank_id
        return False

    def backend_name_for(self, bank_id: str) -> str:
        if get_active_shard_prefix() or self._route_store.known_backend(self._schema(), bank_id) == "sharded":
            return "pg_bank_sharding:sharded"
        return "postgres"

    @classmethod
    def alembic_version_locations(cls) -> list[str]:
        return []

    async def initialize(self) -> None:
        if self._promotion_task is None:
            from pg_bank_sharding.promotion import PromotionWorker
            self._promotion_stopping = False
            self._promotion_task = asyncio.create_task(PromotionWorker(self).run(), name="pg-bank-promotion")

    def _configured_embedding_dimension(self) -> int | None:
        embeddings = getattr(self._resolve_engine(), "embeddings", None)
        if isinstance(dim := getattr(embeddings, "dimension", None), int) and dim > 0:
            return int(dim)

        cfg = get_config()
        passage_cfg = getattr(cfg, "passage_embeddings", None) or cfg
        provider = str(getattr(passage_cfg, "embeddings_provider", "") or "").strip().lower()
        if (attr := _CONFIG_DIM_FIELDS_BY_PROVIDER.get(provider)) and isinstance(
            explicit := getattr(passage_cfg, attr, None), int
        ) and explicit > 0:
            return int(explicit)
        return None

    def _is_bank_ensured(self, tenant_schema: str, bank_id: str) -> bool:
        ttl = float(self._sharding_config.route_cache_ttl_seconds)
        key = (tenant_schema, bank_id)
        if ttl <= 0 or (ts := self._ensured_banks.get(key)) is None:
            return False
        if (time.monotonic() - ts) >= ttl:
            self._ensured_banks.pop(key, None)
            return False
        self._ensured_banks.move_to_end(key)
        return True

    def _mark_bank_ensured(self, tenant_schema: str, bank_id: str) -> None:
        if float(self._sharding_config.route_cache_ttl_seconds) <= 0:
            return
        key = (tenant_schema, bank_id)
        self._ensured_banks[key] = time.monotonic()
        self._ensured_banks.move_to_end(key)
        while len(self._ensured_banks) > self._ensured_banks_max:
            self._ensured_banks.popitem(last=False)

    async def shutdown(self) -> None:
        self._promotion_stopping = True
        if self._promotion_task is not None:
            self._promotion_task.cancel()
            await asyncio.gather(self._promotion_task, return_exceptions=True)
            self._promotion_task = None
        if self._coord_pool is not None:
            try:
                async with asyncio.timeout(5):
                    await self._coord_pool.close()
            except TimeoutError:
                self._coord_pool.terminate()
            self._coord_pool = None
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
                lambda: raw_core.fetchval(f"SELECT EXISTS (SELECT 1 FROM {banks_table} WHERE bank_id = $1)", bank_id),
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
                existing, is_deleted = await self._route_store.get_route_or_tombstone(rconn, tenant_schema, bank_id)
                if existing is not None:
                    route = existing
                else:
                    in_core = False if is_deleted else await self._bank_exists_in_core(raw_core, tenant_schema, bank_id)
                    route = await self._route_store.ensure_route(
                        rconn, tenant_schema, bank_id, in_core_banks=in_core, core_conn=raw_core
                    )
                self._route_epoch += 1
                frame = operation_frame.get()
                if frame and frame.store is self and frame.live:
                    lease = frame.leases.get((tenant_schema,bank_id))
                    if lease and lease.live:
                        lease.route = route

            if not route.is_sharded:
                self._mark_bank_ensured(tenant_schema, bank_id)
                return

            target_dim: int | None = int(
                self._configured_embedding_dimension()
                or await get_column_vector_dimension(raw_core, tenant_schema, "memory_units")
                or DEFAULT_EMBEDDING_DIMENSION
            )
            if route.table_prefix:
                if await shard_tables_and_vector_index_ready(
                    raw_core, tenant_schema, route.table_prefix, expected_dimension=target_dim
                ):
                    self._mark_bank_ensured(tenant_schema, bank_id)
                    return
                if await is_shard_reembed_active(raw_core, tenant_schema, f"{route.table_prefix}_memory_units"):
                    target_dim = None
                    if await shard_tables_and_vector_index_ready(
                        raw_core, tenant_schema, route.table_prefix, expected_dimension=None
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
                delete_method: Callable[[Any, str, str], Awaitable[None]] | None = None
                async with bank_xact_advisory_lock(raw_core, tenant_schema, bank_id):
                    route = await self._route_store.get_route(rconn, tenant_schema, bank_id, use_cache=False)
                    if route is None:
                        self._route_store.invalidate_local(tenant_schema, bank_id)
                        return
                    if route.is_sharded and route.table_prefix:
                        await drop_bank_tables(raw_core, tenant_schema, route.table_prefix)
                        delete_method = self._route_store.delete_route
                    else:
                        delete_method = self._route_store.delete_shared_route
                    if same_conn:
                        await delete_method(rconn, tenant_schema, bank_id)
                        delete_method = None
                if delete_method is not None:
                    await delete_method(rconn, tenant_schema, bank_id)

    def graph_retriever(self) -> GraphRetriever:
        retriever_type = get_config().graph_retriever.lower()
        if retriever_type != "link_expansion":
            logger.warning("Unknown graph retriever %r, falling back to link_expansion", retriever_type)
        return _ShardedLinkExpansionRetriever(self)

    def create_entity_resolver(self, *, backend: Any, **kwargs: Any) -> ShardedEntityResolver:
        self._capture_backend(backend)
        return ShardedEntityResolver(self, backend, **kwargs)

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
            try:
                async with self._scoped_bank_route(bank_id, conn_or_pool=c):
                    return await super().insert_facts(
                        conn=c,
                        ops=ops if ops is not None else PostgreSQLOps(),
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

    async def _run_with_existing_shard(
        self,
        conn: Any | None,
        bank_id: str,
        required_tables: Sequence[str],
        fn: Callable[[Any], Awaitable[Any]],
        *,
        missing_default: Any = None,
        fallback_shared_if_missing: bool = False,
    ) -> Any:
        async with self._with_conn(conn) as c:
            schema, prefix = await self._resolve_schema_and_prefix(bank_id, conn_or_pool=c)
            if prefix and not await self._shard_tables_exist(c, schema, prefix, *required_tables):
                self._invalidate_bank_route_state(schema, bank_id)
                if not fallback_shared_if_missing:
                    return missing_default
                prefix = None
            with shard_route_scope(schema, bank_id, prefix):
                return await fn(c)

    async def count_bank_contents(self, *, conn: Any, fq_table: Any, bank_id: str) -> BankContentCounts:
        return await self._run_with_existing_shard(
            conn,
            bank_id,
            ("memory_units", "entities", "documents"),
            lambda c: super(ShardedPostgresMemories, self).count_bank_contents(conn=c, fq_table=fq_table, bank_id=bank_id),
            missing_default=BankContentCounts(),
        )

    async def purge_bank_rows(self, *, conn: Any, fq_table: Any, bank_id: str) -> list[str]:
        return await self._run_with_existing_shard(
            conn,
            bank_id,
            SHARD_TABLE_ORDER,
            lambda c: super(ShardedPostgresMemories, self).purge_bank_rows(conn=c, fq_table=fq_table, bank_id=bank_id),
            fallback_shared_if_missing=True,
        )

    async def bank_memories_of_type(
        self, *, conn: Any, fq_table: Any, bank_id: str, fact_type: str
    ) -> TypedMemoryScope:
        return await self._run_with_existing_shard(
            conn,
            bank_id,
            ("memory_units",),
            lambda c: super(ShardedPostgresMemories, self).bank_memories_of_type(
                conn=c, fq_table=fq_table, bank_id=bank_id, fact_type=fact_type
            ),
            missing_default=TypedMemoryScope(),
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
        active_ops = ops if ops is not None else PostgreSQLOps()
        await self._run_with_existing_shard(
            conn,
            bank_id,
            ("memory_links", "memory_units", "invalidated_memory_units"),
            lambda c: super(ShardedPostgresMemories, self).delete_bank_memories_of_type(
                conn=c, ops=active_ops, fq_table=fq_table, bank_id=bank_id, fact_type=fact_type, unit_ids=unit_ids
            ),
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
            tenant_schema = self._schema()
            banks = await c.fetch(f"SELECT bank_id FROM {fq_ident(tenant_schema,'banks')} ORDER BY bank_id")
            for row in banks:
                async with self._scoped_bank_route(row['bank_id'],conn_or_pool=c) as (_,prefix):
                    table = make_table_resolver(tenant_schema,prefix)(table_hint)
                    hit = await run_ignoring_missing_table(c,lambda bank=row['bank_id']: probe(c,bank),None,regclass_name=table)
                    hit_bank = getattr(hit,"bank_id",None)
                    if isinstance(hit,Mapping):
                        hit_bank = hit.get("bank_id",hit_bank)
                    if hit is not None and (hit_bank is None or hit_bank==row['bank_id']):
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
                    return await super().locate_memories(conn=c, fq_table=fq_table, bank_id=bank_id, unit_ids=unit_ids)
            results = []
            for uid in unit_ids:
                hit = await self.locate_memory(conn=c,fq_table=fq_table,bank_id=None,unit_id=uid)
                if hit is not None:
                    results.append(hit)
            return results

    async def delete_memory(
        self, *, conn: Any, ops: Any, fq_table: Any, bank_id: str | None, unit_id: str
    ) -> str | None:
        active_ops = ops if ops is not None else PostgreSQLOps()
        if bank_id is None:
            async with self._with_conn(conn) as c:
                location = await self.locate_memory(conn=c,fq_table=fq_table,bank_id=None,unit_id=unit_id)
                if location is None:
                    return None
                async with self._scoped_bank_route(location.bank_id,conn_or_pool=c):
                    return await super().delete_memory(conn=c,ops=active_ops,fq_table=fq_table,bank_id=location.bank_id,unit_id=unit_id)
        return await self._first_across_shards(
            conn,
            bank_id,
            lambda c, bid: super(ShardedPostgresMemories, self).delete_memory(
                conn=c, ops=active_ops, fq_table=fq_table, bank_id=bid, unit_id=unit_id
            ),
        )

    async def _query_sharded_batches(
        self,
        conn: Any,
        tenant_schema: str,
        sharded_routes: Sequence[BankRoute],
        build_select: Callable[[Callable[[str], str], str], str],
    ) -> list[Any]:
        rows_out: list[Any] = []
        for start in range(0, len(sharded_routes), _SHARD_BATCH_SIZE):
            batch = sharded_routes[start : start + _SHARD_BATCH_SIZE]
            union_q = " UNION ALL ".join(
                build_select(make_table_resolver(tenant_schema, r.table_prefix), f"${i}")
                for i, r in enumerate(batch, start=1)
            )
            params = [r.bank_id for r in batch]
            batch_rows = await run_ignoring_missing_table(conn, lambda q=union_q, p=params: conn.fetch(q, *p), None)
            if batch_rows is not None:
                rows_out.extend(batch_rows)
                continue
            for route in batch:
                fq = make_table_resolver(tenant_schema, route.table_prefix)
                single_q = build_select(fq, "$1")
                row = await run_ignoring_missing_table(
                    conn,
                    lambda q=single_q, bid=route.bank_id: conn.fetchrow(q, bid),
                    None,
                    regclass_name=fq("memory_units"),
                )
                if row is None:
                    self._invalidate_bank_route_state(tenant_schema, route.bank_id)
                else:
                    rows_out.append(row)
        return rows_out

    async def _overlay_sharded_watermarks(
        self,
        conn: Any,
        tenant_schema: str,
        rows: list[Any],
        sharded_routes: Sequence[BankRoute],
    ) -> list[Any]:
        if not rows or not sharded_routes:
            return rows
        wm_rows = await self._query_sharded_batches(conn, tenant_schema, sharded_routes, _watermark_select_sql)
        watermarks = {
            str(r["bank_id"]): (r["last_document_at"], r["last_document_write_at"], r["last_fact_at"])
            for r in wm_rows
        }
        merged: list[Any] = []
        for row in rows:
            if (wm := watermarks.get(str(row["bank_id"]))) is None:
                merged.append(row)
            else:
                merged.append(
                    {
                        **dict(row),
                        "last_document_at": wm[0],
                        "last_document_write_at": wm[1],
                        "last_fact_at": wm[2],
                    }
                )
        return merged

    async def list_bank_rows(
        self, *, conn: Any, fq_table: Any, where_clause: str, params: list[str]
    ) -> list:
        with shard_prefix_scope(None):
            rows = await super().list_bank_rows(conn=conn, fq_table=fq_table, where_clause=where_clause, params=params)
        if not rows:
            return rows
        tenant_schema = self._schema()
        routes = await self._get_routes_many_on_conn(conn, tenant_schema, [str(r["bank_id"]) for r in rows])
        return await self._overlay_sharded_watermarks(
            conn, tenant_schema, rows, [r for r in routes.values() if r.is_sharded]
        )

    async def bank_page_rows(
        self, *, conn: Any, fq_table: Any, bank_ids: list[str], sql_owned: list[str]
    ) -> list:
        if not bank_ids:
            return []
        tenant_schema = self._schema()
        routes = await self._get_routes_many_on_conn(conn, tenant_schema, bank_ids)
        sharded_ids = {bid for bid, r in routes.items() if r.is_sharded}
        with shard_prefix_scope(None):
            rows = await super().bank_page_rows(
                conn=conn,
                fq_table=fq_table,
                bank_ids=bank_ids,
                sql_owned=[bid for bid in sql_owned if bid not in sharded_ids],
            )
        sharded = [routes[str(r["bank_id"])] for r in rows if str(r["bank_id"]) in sharded_ids]
        return await self._overlay_sharded_watermarks(conn, tenant_schema, rows, sharded)

    async def bank_fact_counts(self, *, conn: Any, fq_table: Any, bank_ids: list[str]) -> dict[str, int]:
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
                counts.update(await super().bank_fact_counts(conn=conn, fq_table=fq_table, bank_ids=shared_ids))
        if sharded:
            rows = await self._query_sharded_batches(
                conn,
                tenant_schema,
                sharded,
                lambda fq, p: f"SELECT {p}::text AS bank_id, (SELECT COUNT(*) FROM {fq('memory_units')} WHERE bank_id = {p}) AS fact_count",
            )
            for row in rows:
                if cnt := int(row["fact_count"] or 0):
                    counts[str(row["bank_id"])] = cnt
        return counts

    async def _count_consolidation_metric(
        self,
        *,
        conn: Any,
        schema: str,
        per_bank: bool,
        shared_fn: Callable[..., Awaitable[dict[str | None, int]]],
        predicate: str,
        bank_ids: Callable[[], Awaitable[list[str]]] | None = None,
    ) -> dict[str | None, int]:
        counts: dict[str | None,int] = {}
        async with self._with_conn(conn) as c:
            rows = await c.fetch(f"SELECT bank_id FROM {fq_ident(schema,'banks')} ORDER BY bank_id")
            async with self.operation():
                for row in rows:
                    bank = row['bank_id']
                    async with self._scoped_bank_route(bank,conn_or_pool=c,schema=schema) as (_,prefix):
                        table = make_table_resolver(schema,prefix)('memory_units')
                        n = int(await c.fetchval(f'SELECT count(*) FROM {table} WHERE bank_id=$1 AND {predicate}',bank) or 0)
                        if n:
                            key = bank if per_bank else None
                            counts[key] = counts.get(key,0)+n
        return counts

    async def count_consolidation_backlog(
        self,
        *,
        conn: Any,
        schema: str,
        per_bank: bool,
        bank_ids: Callable[[], Awaitable[list[str]]] | None = None,
    ) -> dict[str | None, int]:
        return await self._count_consolidation_metric(
            conn=conn,
            schema=schema,
            per_bank=per_bank,
            shared_fn=super().count_consolidation_backlog,
            predicate=_BACKLOG_PREDICATE,
            bank_ids=bank_ids,
        )

    async def count_consolidation_failed(
        self,
        *,
        conn: Any,
        schema: str,
        per_bank: bool,
        bank_ids: Callable[[], Awaitable[list[str]]] | None = None,
    ) -> dict[str | None, int]:
        return await self._count_consolidation_metric(
            conn=conn,
            schema=schema,
            per_bank=per_bank,
            shared_fn=super().count_consolidation_failed,
            predicate=_FAILED_PREDICATE,
            bank_ids=bank_ids,
        )

    async def reconcile_sharded_consolidation(
        self, engine: Any, *, stop_event: asyncio.Event | None = None
    ) -> int:
        """Schedule background consolidation for sharded banks with eligible unconsolidated facts."""
        tenants = []
        if (tenant_ext := getattr(engine, "_tenant_extension", None)) is not None:
            try:
                tenants = await tenant_ext.list_tenants()
            except Exception as exc:
                logger.warning("Sharded consolidation reconcile tenant discovery failed: %s", exc)
                return 0

        tenant_by_schema = {t.schema: t for t in tenants if t.schema}
        schemas = sorted({get_config().database_schema or DEFAULT_DATABASE_SCHEMA, *tenant_by_schema})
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
                        if await run_ignoring_missing_table(
                            conn,
                            lambda tbl=mu_tbl, bid=route.bank_id, ot=ops_tbl: conn.fetchval(
                                f"SELECT EXISTS ("
                                f"SELECT 1 FROM {tbl} m WHERE m.bank_id = $1 AND {_BACKLOG_PREDICATE} "
                                f"AND NOT EXISTS (SELECT 1 FROM {ot} o WHERE o.bank_id = $1 "
                                "AND o.operation_type = 'consolidation' AND o.status IN ('pending', 'processing'))"
                                ")",
                                bid,
                            ),
                            False,
                            regclass_name=mu_tbl,
                        ):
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
                    if resolved.enable_observations and resolved.enable_auto_consolidation:
                        await engine.submit_async_consolidation(bank_id=bank_id, request_context=req_ctx)
                        submitted += 1
                except Exception as exc:
                    logger.warning("Sharded consolidation reconcile failed for bank %s in %s: %s", bank_id, schema, exc)
                finally:
                    _current_schema.reset(token)
        return submitted


async def _raise_if_tombstoned_bank_gone(
    store: ShardedPostgresMemories, target_conn_or_pool: Any, bank_id: str
) -> None:
    lease = active_lease.get()
    if not (lease and lease.route is None and not lease.exclusive):
        return
    async with store._acquire_route_conn(target_conn_or_pool) as rc:
        _, deleted = await store._route_store.get_route_or_tombstone(rc, lease.schema, bank_id)
    if deleted:
        source = target_conn_or_pool if callable(getattr(target_conn_or_pool, "fetchval", None)) else lease.conn
        if not await store._bank_exists_in_core(source, lease.schema, bank_id):
            await raise_if_bank_gone(bank_id)


def _wrap_postgres_asyncgen(
    orig_fn: Callable[..., Any], sig: inspect.Signature, *, has_backend: bool
) -> Callable[..., Any]:
    @functools.wraps(orig_fn)
    async def _wrapped_asyncgen(self: ShardedPostgresMemories, *args: Any, **kwargs: Any) -> AsyncIterator[Any]:
        bound = sig.bind(self, *args, **kwargs)
        bound.apply_defaults()
        if has_backend and bound.arguments.get("backend") is None:
            bound.arguments["backend"] = await self._ensure_core_backend()
        bank_id = bound.arguments.get("bank_id")
        conn_or_pool = bound.arguments.get("backend") if has_backend else bound.arguments.get("conn")
        explicit_schema = bound.arguments.get("schema")
        async with AsyncExitStack() as stack:
            if bank_id is not None:
                lease = await stack.enter_async_context(
                    self._new_lease(explicit_schema or self._schema(), bank_id, caller=conn_or_pool)
                )
                schema = lease.schema
                prefix = lease.route.table_prefix if lease.route and lease.route.is_sharded else None
                await transaction_fence(conn_or_pool, schema, bank_id)
            else:
                schema, prefix = explicit_schema or self._schema(), get_active_shard_prefix()
            agen = orig_fn(*bound.args, **bound.kwargs)
            try:
                while True:
                    try:
                        scope = (
                            shard_route_scope(schema, bank_id, prefix)
                            if bank_id is not None
                            else shard_prefix_scope(prefix)
                        )
                        with scope:
                            item = await agen.__anext__()
                    except StopAsyncIteration:
                        break
                    yield item
            finally:
                with shard_prefix_scope(prefix):
                    await agen.aclose()

    return _wrapped_asyncgen


def _wrap_postgres_coro(
    orig_fn: Callable[..., Any],
    sig: inspect.Signature,
    *,
    has_conn: bool,
    has_backend: bool,
    has_ops: bool,
    is_pool_conn: bool,
) -> Callable[..., Any]:
    @functools.wraps(orig_fn)
    async def _wrapped_coro(self: ShardedPostgresMemories, *args: Any, **kwargs: Any) -> Any:
        bound = sig.bind(self, *args, **kwargs)
        bound.apply_defaults()
        if has_ops and bound.arguments.get("ops") is None:
            bound.arguments["ops"] = PostgreSQLOps()
        if has_backend and bound.arguments.get("backend") is None:
            bound.arguments["backend"] = await self._ensure_core_backend()
        if is_pool_conn and bound.arguments.get("conn") is None:
            bound.arguments["conn"] = await self._ensure_core_backend()

        bank_id = bound.arguments.get("bank_id")
        explicit_schema = bound.arguments.get("schema")

        async def _invoke(target_conn_or_pool: Any) -> Any:
            if bank_id is not None:
                async with self._scoped_bank_route(bank_id, conn_or_pool=target_conn_or_pool, schema=explicit_schema):
                    await _raise_if_tombstoned_bank_gone(self, target_conn_or_pool, bank_id)
                    return await orig_fn(*bound.args, **bound.kwargs)
            return await orig_fn(*bound.args, **bound.kwargs)

        async with AsyncExitStack() as stack:
            resolver = bound.arguments.get("entity_resolver")
            if bank_id is not None and isinstance(resolver, ShardedEntityResolver):
                # Direct retain helpers may buffer across several store calls.
                # Establish their existing persistent lease before the short
                # coroutine frame, so that frame exit cannot expire the buffer.
                await stack.enter_async_context(resolver._buffer_scope(bank_id, bound.arguments.get("conn")))
            await stack.enter_async_context(self.operation())
            if has_conn and not is_pool_conn and bound.arguments.get("conn") is None:
                async with self._with_conn(None) as acquired_conn:
                    bound.arguments["conn"] = acquired_conn
                    return await _invoke(acquired_conn)
            return await _invoke(bound.arguments.get("conn") if has_conn else bound.arguments.get("backend"))

    return _wrapped_coro


def _wrap_postgres_method(name: str, orig_fn: Callable[..., Any]) -> Callable[..., Any]:
    sig = inspect.signature(orig_fn)
    params = sig.parameters
    has_conn, has_backend, has_ops = "conn" in params, "backend" in params, "ops" in params
    is_pool_conn = name == "recall_unified"

    if inspect.isasyncgenfunction(orig_fn):
        return _wrap_postgres_asyncgen(orig_fn, sig, has_backend=has_backend)
    return _wrap_postgres_coro(
        orig_fn,
        sig,
        has_conn=has_conn,
        has_backend=has_backend,
        has_ops=has_ops,
        is_pool_conn=is_pool_conn,
    )


def _install_postgres_method_wrappers() -> None:
    explicit_overrides = set(ShardedPostgresMemories.__dict__)
    for name,fn in list(ShardedPostgresMemories.__dict__.items()):
        if name.startswith('_') or name in {'ensure_bank_storage','drop_bank_storage','bank_lifecycle'} or not inspect.iscoroutinefunction(fn):
            continue
        if 'bank_id' in inspect.signature(fn).parameters:
            setattr(ShardedPostgresMemories,name,_wrap_postgres_method(name,fn))
    for name in ('bank_page_rows','bank_fact_counts','list_bank_rows'):
        fn = getattr(ShardedPostgresMemories,name)
        def aggregate(original: Any) -> Any:
            @functools.wraps(original)
            async def wrapped(self: ShardedPostgresMemories, *args: Any, **kwargs: Any):
                conn = kwargs['conn']
                schema = self._schema()
                banks = kwargs.get('bank_ids')
                if banks is not None:
                    async with self._coherent_banks(conn,schema,banks):
                        return await original(self,*args,**kwargs)
                for _ in range(3):
                    with shard_prefix_scope(None):
                        candidates = await super(ShardedPostgresMemories,self).list_bank_rows(*args,**kwargs)
                    banks = [str(r['bank_id']) for r in candidates]
                    token = operation_frame.set(None)
                    try:
                        async with self._coherent_banks(conn,schema,banks):
                            rows = await original(self,*args,**kwargs)
                            if {str(r['bank_id']) for r in rows} <= set(banks):
                                return rows
                    finally:
                        operation_frame.reset(token)
                raise StoreWriteUnavailable("Bank membership changed during listing; retry")
            return wrapped
        setattr(ShardedPostgresMemories,name,aggregate(fn))
    for attr_name, attr_val in PostgresMemories.__dict__.items():
        if attr_name.startswith("_") or attr_name in explicit_overrides or not callable(attr_val):
            continue
        if (inspect.iscoroutinefunction(attr_val) or inspect.isasyncgenfunction(attr_val)) and (
            "bank_id" in inspect.signature(attr_val).parameters
        ):
            setattr(ShardedPostgresMemories, attr_name, _wrap_postgres_method(attr_name, attr_val))


_install_postgres_method_wrappers()

__all__ = ["ROUTES_TABLE", "SHARD_TABLE_ORDER", "ShardedEntityResolver", "ShardedPostgresMemories"]
