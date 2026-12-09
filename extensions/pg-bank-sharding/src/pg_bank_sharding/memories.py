"""Sharded PostgreSQL MemoriesExtension subclassing upstream ``PostgresMemories``."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
import functools
import inspect
import logging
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
    provision_pool_tables,
    shard_tables_and_vector_index_ready,
)
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import (
    BUCKETS_TABLE,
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
    ADMISSION, BUCKET, FENCE, OWNER, Frame, Lease, SharedFenceMux, active_lease, operation_frame,
    session_lock, transaction_fence, database_identity,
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
        found = next(
            (v for k, v in self._buffer_leases.items() if k[:3] == bucket and v[1].live and not v[1].conn.is_closed()),
            None,
        )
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
                if lease is None or not lease.live or lease.conn.is_closed() or id(lease)!=lease_id:
                    raise RuntimeError("Buffered entity flush lost its owning operation lease")
                token = _current_schema.set(schema)
                key_token = self._flush_key.set(key)
                try:
                    await transaction_fence(conn,schema,bank)
                    prefix = lease.route.table_prefix if lease.route and lease.route.has_prefix else None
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
        self._fence_mux = SharedFenceMux(self._resolve_coord_dsn)
        self._promotion_task: asyncio.Task | None = None
        self._promotion_stopping = False
        self._route_pool: asyncpg.Pool | None = None
        self._init_lock: asyncio.Lock | None = None
        self._route_schema_ready = False
        self._warned_separate_route_db_pool = False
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
        if use_cache and isinstance(conn_or_pool, DatabaseConnection):
            m_hit, m_route = self._memo_lookup(conn_or_pool, tenant_schema, bank_id)
            if m_hit:
                return m_route

        async with self._acquire_route_conn(conn_or_pool, unwrap=False) as rconn:
            route = await self._route_store.get_route(rconn, tenant_schema, bank_id)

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
        return tenant_schema, (route.table_prefix if route and route.has_prefix else None)

    def _invalidate_bank_route_state(self, tenant_schema: str, bank_id: str) -> None:
        self._route_epoch += 1
        self._route_store.invalidate_local(tenant_schema, bank_id)

    async def _handle_missing_shard_table(
        self, tenant_schema: str, bank_id: str, conn_or_pool: Any = None
    ) -> None:
        self._invalidate_bank_route_state(tenant_schema, bank_id)
        if not _is_in_transaction(conn_or_pool):
            await raise_if_bank_gone(bank_id)

    async def _resolve_coord_dsn(self) -> str:
        await self._ensure_core_backend()
        dsn = self._core_dsn or self._resolve_core_db_url()
        if not dsn:
            raise RuntimeError("ShardedPostgresMemories requires a resolved PostgreSQL URL for coordination")
        return await resolve_database_url(dsn)

    async def _ensure_coord_pool(self) -> Any:
        if self._coord_pool is not None:
            pool_loop = getattr(self._coord_pool, "_loop", None)
            if not getattr(self._coord_pool, "_closed", False) and (pool_loop is None or not pool_loop.is_closed()):
                return self._coord_pool
            self._coord_pool = None
        dsn = await self._resolve_coord_dsn()
        async with self._get_lock():
            if self._coord_pool is None:
                self._coord_pool = await asyncpg.create_pool(
                    dsn, min_size=0, max_size=8, statement_cache_size=0
                )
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
        if not exclusive and connection is None:
            async with self._fence_mux.shared_fence(schema, bank) as conn:
                lease = Lease(schema, bank, conn, exclusive=False)
                try:
                    # Route selection follows BOTH boundaries for caller transactions.
                    await transaction_fence(caller, schema, bank)
                    async with self._acquire_route_conn(caller) as route_conn:
                        lease.route = await self._route_store.get_route(route_conn, schema, bank)
                    yield lease
                finally:
                    lease.live = False
            return
        async with self._coord_connection(connection) as conn:
            async with session_lock(conn, FENCE, _advisory_key(schema, bank), shared=not exclusive):
                lease = Lease(schema, bank, conn, exclusive=exclusive)
                try:
                    # Route selection follows BOTH boundaries for caller transactions.
                    if not exclusive:
                        await transaction_fence(caller,schema,bank)
                    route_source = caller if callable(getattr(caller,"fetchrow",None)) else conn
                    async with self._acquire_route_conn(route_source) as route_conn:
                        lease.route = await self._route_store.get_route(route_conn, schema, bank)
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
                        lease = await frame.stack.enter_async_context(self._new_lease(schema,bank_id,caller=conn_or_pool))
                        frame.leases[key] = lease
            else:
                lease = await stack.enter_async_context(self._new_lease(schema,bank_id,caller=conn_or_pool))
            if not lease.exclusive:
                await transaction_fence(conn_or_pool, schema, bank_id)
            prefix = lease.route.table_prefix if lease.route and lease.route.has_prefix else None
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

    async def route_on_conn(self, conn: Any, schema: str, bank_id: str) -> BankRoute | None:
        """Return the committed :class:`BankRoute` for ``(schema, bank_id)`` under a valid bank lease."""
        async with self._scoped_bank_route(bank_id, conn_or_pool=conn, schema=schema):
            lease = active_lease.get()
            return lease.route if lease is not None else None

    async def is_sharded_on_conn(self, conn: Any, schema: str, bank_id: str) -> bool:
        """Return True when ``(schema, bank_id)`` is routed to a dedicated per-bank shard."""
        route = await self.route_on_conn(conn, schema, bank_id)
        return bool(route and route.is_dedicated)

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
        unique_banks = sorted(set(banks))
        if not unique_banks:
            yield
            return
        async with self._acquire_route_conn(conn) as rconn:
            migrating_rows = await self._route_store._query_routes_table(
                rconn,
                lambda: rconn.fetch(
                    f"SELECT bank_id FROM {ROUTES_TABLE} "
                    "WHERE tenant_schema = $1 AND bank_id = ANY($2::text[]) AND migration_state <> 'idle' "
                    "ORDER BY bank_id",
                    schema,
                    unique_banks,
                ),
                [],
            )
        migrating = [str(r["bank_id"]) for r in migrating_rows]
        if not migrating:
            yield
            return
        async with self.operation():
            for bank in migrating:
                async with self._scoped_bank_route(bank, conn_or_pool=conn, schema=schema):
                    pass
            yield

    def store_owned_for(self, bank_id: str) -> bool:
        del bank_id
        return False

    def backend_name_for(self, bank_id: str) -> str:
        lease = active_lease.get()
        if lease is not None and lease.live and lease.bank == bank_id and lease.route is not None:
            if lease.route.is_dedicated:
                return "pg_bank_sharding:sharded"
            if lease.route.is_pooled:
                return "pg_bank_sharding:pooled"
            return "postgres"
        known = self._route_store.known_backend(self._schema(), bank_id)
        if known == "sharded":
            return "pg_bank_sharding:sharded"
        if known == "pooled":
            return "pg_bank_sharding:pooled"
        prefix = get_active_shard_prefix()
        if prefix:
            return "pg_bank_sharding:pooled" if prefix.startswith("pool_") else "pg_bank_sharding:sharded"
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

    async def shutdown(self) -> None:
        self._promotion_stopping = True
        if self._promotion_task is not None:
            self._promotion_task.cancel()
            await asyncio.gather(self._promotion_task, return_exceptions=True)
            self._promotion_task = None
        await self._fence_mux.close()
        if self._coord_pool is not None:
            try:
                async with asyncio.timeout(5):
                    await self._coord_pool.close()
            except TimeoutError:
                self._coord_pool.terminate()
            self._coord_pool = None
        self._route_epoch += 1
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

    async def _admit_into_active_pool(self, raw_core: Any, tenant_schema: str, bank_id: str) -> BankRoute:
        """Admit a brand-new bank into the active shared pool, sealing and rolling over at ``pool_max_banks``."""
        async with session_lock(raw_core, BUCKET, _advisory_key(tenant_schema, "allocator")):
            existing, _ = await self._route_store.get_route_or_tombstone(raw_core, tenant_schema, bank_id)
            if existing is not None:
                return existing

            bucket = await self._route_store.ensure_active_bucket(raw_core, tenant_schema)
            live_count = await self._route_store.count_bucket_live_banks(
                raw_core, raw_core, tenant_schema, bucket.table_prefix
            )
            if live_count < self._sharding_config.pool_max_banks:
                if bucket.is_native:
                    return await self._route_store._insert_shared_route(raw_core, tenant_schema, bank_id)
                return await self._route_store.insert_pooled_route(raw_core, tenant_schema, bank_id, bucket.table_prefix)

            async with session_lock(raw_core, ADMISSION, 0):
                cap = await self._route_store.count_total_capacity(raw_core)
                if cap["total"] >= self._sharding_config.max_sharded_banks:
                    logger.error(
                        "Pooled rollover capacity cap reached (%d/%d: dedicated=%d, promotions=%d, pools=%d); "
                        "admitting bank %r into current active pool %r to preserve write availability.",
                        cap["total"],
                        self._sharding_config.max_sharded_banks,
                        cap["dedicated_shards"],
                        cap["reserved_promotions"],
                        cap["active_and_sealed_pools"],
                        bank_id,
                        bucket.table_prefix or "pool_0",
                    )
                    if bucket.is_native:
                        return await self._route_store._insert_shared_route(raw_core, tenant_schema, bank_id)
                    return await self._route_store.insert_pooled_route(
                        raw_core, tenant_schema, bank_id, bucket.table_prefix
                    )

                next_prefix = await self._route_store.next_pool_prefix(raw_core, tenant_schema)
                target_dim: int | None = int(
                    self._configured_embedding_dimension()
                    or await get_column_vector_dimension(raw_core, tenant_schema, "memory_units")
                    or DEFAULT_EMBEDDING_DIMENSION
                )
                alembic_tbl = fq_ident(tenant_schema, "alembic_version")
                rev_rows = await run_ignoring_missing_table(
                    raw_core,
                    lambda: raw_core.fetch(f"SELECT version_num FROM {alembic_tbl} ORDER BY version_num"),
                    None,
                    regclass_name=alembic_tbl,
                )
                core_rev = (
                    ",".join(str(r["version_num"]) for r in rev_rows if r["version_num"])
                    if rev_rows
                    else None
                )
                initial_shard_ver = await self._route_store._resolve_initial_shard_version(raw_core, tenant_schema)

                async with raw_core.transaction():
                    await provision_pool_tables(
                        raw_core,
                        tenant_schema,
                        next_prefix,
                        embedding_dimension=target_dim,
                    )
                    await self._route_store.seal_and_open_pool(
                        raw_core,
                        tenant_schema,
                        current_prefix=bucket.table_prefix,
                        next_prefix=next_prefix,
                        shard_schema_version=initial_shard_ver,
                        core_revision=core_rev,
                    )
                    route = await self._route_store.insert_pooled_route(
                        raw_core, tenant_schema, bank_id, next_prefix
                    )
                self._route_store._record_known_backend(route)
                return route

    async def _try_gc_empty_sealed_pool(
        self,
        conn: Any,
        schema: str,
        pool_prefix: str,
        *,
        budget: float | None = None,
    ) -> bool:
        """Safely drop a sealed rollover pool once zero live or cleaning-up routes reference it."""
        if not pool_prefix:
            return False
        raw = _unwrap_conn(conn)
        if not await raw.fetchval("SELECT to_regclass($1) IS NOT NULL", BUCKETS_TABLE):
            return False
        try:
            async with session_lock(raw, BUCKET, _advisory_key(schema, pool_prefix), budget=budget):
                async with raw.transaction():
                    state = await raw.fetchval(
                        f"SELECT state FROM {BUCKETS_TABLE} "
                        "WHERE tenant_schema = $1 AND table_prefix = $2 FOR UPDATE",
                        schema,
                        pool_prefix,
                    )
                    if state not in {"sealed", "dropping"}:
                        return False
                    if state == "sealed":
                        still_referenced = await raw.fetchval(
                            f"SELECT EXISTS ("
                            f"SELECT 1 FROM {ROUTES_TABLE} "
                            f"WHERE tenant_schema = $1 "
                            f"  AND ((backend = 'pooled' AND table_prefix = $2) OR promotion_source_prefix = $2)"
                            f")",
                            schema,
                            pool_prefix,
                        )
                        if still_referenced:
                            return False
                        await raw.execute(
                            f"UPDATE {BUCKETS_TABLE} SET state = 'dropping' "
                            "WHERE tenant_schema = $1 AND table_prefix = $2 AND state = 'sealed'",
                            schema,
                            pool_prefix,
                        )
                await drop_bank_tables(raw, schema, pool_prefix)
                await raw.execute(
                    f"UPDATE {BUCKETS_TABLE} SET state = 'dropped', dropped_at = clock_timestamp() "
                    "WHERE tenant_schema = $1 AND table_prefix = $2 AND state = 'dropping'",
                    schema,
                    pool_prefix,
                )
                return True
        except TimeoutError:
            logger.debug("Empty sealed pool GC deferred for %s.%s (bucket lock busy)", schema, pool_prefix)
            return False

    async def ensure_bank_storage(self, bank_id: str) -> None:
        tenant_schema = self._schema()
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
                    if not in_core and self._sharding_config.should_use_pooled_rollover():
                        if rconn is not raw_core:
                            if not self._warned_separate_route_db_pool:
                                self._warned_separate_route_db_pool = True
                                logger.warning(
                                    "Pooled rollover requires routing metadata in the same PostgreSQL database "
                                    "as core data; falling back to 'shared' route for new banks."
                                )
                            route = await self._route_store._insert_shared_route(rconn, tenant_schema, bank_id)
                        else:
                            route = await self._admit_into_active_pool(raw_core, tenant_schema, bank_id)
                    else:
                        route = await self._route_store.ensure_route(
                            rconn, tenant_schema, bank_id, in_core_banks=in_core, core_conn=raw_core
                        )
                self._route_epoch += 1
                frame = operation_frame.get()
                if frame and frame.store is self and frame.live:
                    lease = frame.leases.get((tenant_schema,bank_id))
                    if lease and lease.live:
                        lease.route = route

            if not route.is_dedicated:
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
                    return
                if await is_shard_reembed_active(raw_core, tenant_schema, f"{route.table_prefix}_memory_units"):
                    target_dim = None
                    if await shard_tables_and_vector_index_ready(
                        raw_core, tenant_schema, route.table_prefix, expected_dimension=None
                    ):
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

    async def drop_bank_storage(self, bank_id: str) -> None:
        tenant_schema = self._schema()
        self._invalidate_bank_route_state(tenant_schema, bank_id)
        backend = await self._ensure_core_backend()
        pool_prefix_to_gc: str | None = None
        async with acquire_with_retry(backend) as core_conn:
            raw_core = _unwrap_conn(core_conn)
            async with self._acquire_route_conn(raw_core) as rconn:
                same_conn = rconn is raw_core
                delete_method: Callable[[Any, str, str], Awaitable[None]] | None = None
                async with bank_xact_advisory_lock(raw_core, tenant_schema, bank_id):
                    route = await self._route_store.get_route(rconn, tenant_schema, bank_id)
                    if route is None:
                        self._route_store.invalidate_local(tenant_schema, bank_id)
                        return
                    if route.is_dedicated and route.table_prefix:
                        await drop_bank_tables(raw_core, tenant_schema, route.table_prefix)
                        delete_method = self._route_store.delete_route
                    elif route.is_pooled and route.table_prefix:
                        delete_method = self._route_store.delete_route
                        if same_conn:
                            pool_prefix_to_gc = route.table_prefix
                    else:
                        delete_method = self._route_store.delete_shared_route
                    if same_conn:
                        await delete_method(rconn, tenant_schema, bank_id)
                        delete_method = None
                if delete_method is not None:
                    await delete_method(rconn, tenant_schema, bank_id)
            if pool_prefix_to_gc:
                await self._try_gc_empty_sealed_pool(raw_core, tenant_schema, pool_prefix_to_gc, budget=1.0)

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
        schema = self._schema()
        route = await self.route_on_conn(conn, schema, bank_id)
        if route and route.is_dedicated:
            return
        prefix = route.table_prefix if route and route.is_pooled else None
        with shard_route_scope(schema, bank_id, prefix):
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
        route = await self.route_on_conn(conn, schema, bank_id)
        if route and route.is_dedicated:
            return {}
        if route and route.is_pooled and route.table_prefix:
            if not fact_types:
                return {}
            mu_tbl = make_table_resolver(schema, route.table_prefix)("memory_units")
            rows = await conn.fetch(
                f"""
                SELECT t.fact_type,
                       (
                           SELECT count(*) FROM (
                               SELECT 1 FROM {mu_tbl}
                               WHERE bank_id = $1 AND fact_type = t.fact_type
                               LIMIT $2
                           ) capped
                       ) AS row_count
                FROM unnest($3::text[]) AS t(fact_type)
                """,
                bank_id,
                cap,
                fact_types,
            )
            return {row["fact_type"]: int(row["row_count"]) for row in rows}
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
            async with self._acquire_route_conn(c) as rconn:
                buckets = await self._route_store.list_buckets(
                    rconn, tenant_schema=tenant_schema, states=("active", "sealed"), include_native=False
                )
                dedicated_routes = await self._route_store.list_sharded_routes(rconn, tenant_schema=tenant_schema)

            # Probe distinct physical buckets: native pool 0 once, each active/sealed pool_NNNN once,
            # and each dedicated bank_<hex> shard once. Verify any hit still routes to that physical bucket.
            candidates: list[tuple[str | None, str | None]] = [(None, None)]
            candidates.extend((b.table_prefix, None) for b in buckets if b.table_prefix)
            candidates.extend((r.table_prefix, r.bank_id) for r in dedicated_routes if r.table_prefix)

            for prefix, expected_bank in candidates:
                table = make_table_resolver(tenant_schema, prefix)(table_hint)
                if expected_bank is not None:
                    async with self._scoped_bank_route(expected_bank, conn_or_pool=c, schema=tenant_schema) as (_, live_prefix):
                        if live_prefix != prefix:
                            continue
                        hit = await run_ignoring_missing_table(
                            c, lambda bank=expected_bank: probe(c, bank), None, regclass_name=table
                        )
                        if hit is not None:
                            return hit
                else:
                    with shard_prefix_scope(prefix):
                        hit = await run_ignoring_missing_table(
                            c, lambda: probe(c, None), None, regclass_name=table
                        )
                    if hit is None:
                        continue
                    hit_bank = getattr(hit, "bank_id", None)
                    if isinstance(hit, Mapping):
                        hit_bank = hit.get("bank_id", hit_bank)
                    if hit_bank is None:
                        return hit
                    async with self._scoped_bank_route(str(hit_bank), conn_or_pool=c, schema=tenant_schema) as (_, live_prefix):
                        if live_prefix == prefix:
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

    async def _overlay_prefixed_watermarks(
        self,
        conn: Any,
        tenant_schema: str,
        rows: list[Any],
        prefixed_routes: Sequence[BankRoute],
    ) -> list[Any]:
        if not rows or not prefixed_routes:
            return rows
        dedicated = [r for r in prefixed_routes if r.is_dedicated]
        pooled_by_prefix: dict[str, list[str]] = {}
        for r in prefixed_routes:
            if r.is_pooled and r.table_prefix:
                pooled_by_prefix.setdefault(r.table_prefix, []).append(r.bank_id)

        watermarks: dict[str, tuple[Any, Any, Any]] = {}
        if dedicated:
            wm_rows = await self._query_sharded_batches(conn, tenant_schema, dedicated, _watermark_select_sql)
            for r in wm_rows:
                watermarks[str(r["bank_id"])] = (
                    r["last_document_at"],
                    r["last_document_write_at"],
                    r["last_fact_at"],
                )

        # One correlated per-bank index probe per rollover pool (never UNION ALL across multiple pool_* tables).
        for prefix in sorted(pooled_by_prefix):
            pool_banks = pooled_by_prefix[prefix]
            fq = make_table_resolver(tenant_schema, prefix)
            docs_tbl, mu_tbl = fq("documents"), fq("memory_units")
            pool_rows = await run_ignoring_missing_table(
                conn,
                lambda dt=docs_tbl, mt=mu_tbl, b=pool_banks: conn.fetch(
                    f"SELECT b.bank_id, d.last_document_at, d.last_document_write_at, "
                    f"(SELECT MAX(m.updated_at) FROM {mt} m WHERE m.bank_id = b.bank_id) AS last_fact_at "
                    f"FROM unnest($1::text[]) AS b(bank_id) "
                    f"LEFT JOIN ("
                    f"  SELECT bank_id, MAX(created_at) AS last_document_at, MAX(updated_at) AS last_document_write_at "
                    f"  FROM {dt} WHERE bank_id = ANY($1::text[]) GROUP BY bank_id"
                    f") d ON d.bank_id = b.bank_id",
                    b,
                ),
                None,
                regclass_name=mu_tbl,
            )
            if pool_rows is None:
                continue
            for r in pool_rows:
                watermarks[str(r["bank_id"])] = (
                    r["last_document_at"],
                    r["last_document_write_at"],
                    r["last_fact_at"],
                )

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
        return await self._overlay_prefixed_watermarks(
            conn, tenant_schema, rows, [r for r in routes.values() if r.has_prefix]
        )

    async def bank_page_rows(
        self, *, conn: Any, fq_table: Any, bank_ids: list[str], sql_owned: list[str]
    ) -> list:
        if not bank_ids:
            return []
        tenant_schema = self._schema()
        routes = await self._get_routes_many_on_conn(conn, tenant_schema, bank_ids)
        prefixed_ids = {bid for bid, r in routes.items() if r.has_prefix}
        sql_owned_set = set(sql_owned)
        with shard_prefix_scope(None):
            rows = await super().bank_page_rows(
                conn=conn,
                fq_table=fq_table,
                bank_ids=bank_ids,
                sql_owned=[bid for bid in sql_owned if bid not in prefixed_ids],
            )
        prefixed = [
            routes[str(r["bank_id"])]
            for r in rows
            if str(r["bank_id"]) in prefixed_ids and str(r["bank_id"]) in sql_owned_set
        ]
        return await self._overlay_prefixed_watermarks(conn, tenant_schema, rows, prefixed)

    async def bank_fact_counts(self, *, conn: Any, fq_table: Any, bank_ids: list[str]) -> dict[str, int]:
        if not bank_ids:
            return {}
        tenant_schema = self._schema()
        routes = await self._get_routes_many_on_conn(conn, tenant_schema, bank_ids)
        dedicated = [r for r in routes.values() if r.is_dedicated]
        pooled_by_prefix: dict[str, list[str]] = {}
        for r in routes.values():
            if r.is_pooled and r.table_prefix:
                pooled_by_prefix.setdefault(r.table_prefix, []).append(r.bank_id)
        prefixed_ids = {bid for bid, r in routes.items() if r.has_prefix}
        shared_ids = [bid for bid in bank_ids if bid not in prefixed_ids]
        counts: dict[str, int] = {}
        if shared_ids:
            with shard_prefix_scope(None):
                counts.update(await super().bank_fact_counts(conn=conn, fq_table=fq_table, bank_ids=shared_ids))
        for prefix in sorted(pooled_by_prefix):
            pool_banks = pooled_by_prefix[prefix]
            mu_tbl = make_table_resolver(tenant_schema, prefix)("memory_units")
            pool_rows = await run_ignoring_missing_table(
                conn,
                lambda mt=mu_tbl, b=pool_banks: conn.fetch(
                    f"SELECT bank_id, COUNT(*) AS fact_count FROM {mt} "
                    "WHERE bank_id = ANY($1::text[]) GROUP BY bank_id",
                    b,
                ),
                None,
                regclass_name=mu_tbl,
            )
            if pool_rows:
                for row in pool_rows:
                    if cnt := int(row["fact_count"] or 0):
                        counts[str(row["bank_id"])] = cnt
        if dedicated:
            rows = await self._query_sharded_batches(
                conn,
                tenant_schema,
                dedicated,
                lambda fq, p: f"SELECT {p}::text AS bank_id, (SELECT COUNT(*) FROM {fq('memory_units')} WHERE bank_id = {p}) AS fact_count",
            )
            for row in rows:
                if cnt := int(row["fact_count"] or 0):
                    counts[str(row["bank_id"])] = cnt
        return counts

    @staticmethod
    def _accumulate_consolidation_counts(
        counts: dict[str | None, int], rows: list[Any], *, per_bank: bool
    ) -> None:
        for row in rows:
            if n := int(row["cnt"] or 0):
                key = str(row["bank_id"]) if per_bank else None
                counts[key] = counts.get(key, 0) + n

    @staticmethod
    def _partition_banks_by_tier(
        all_banks: list[str], routes: dict[str, BankRoute]
    ) -> tuple[list[str], dict[str, list[str]], list[BankRoute]]:
        pool0_banks: list[str] = []
        pooled_by_prefix: dict[str, list[str]] = {}
        dedicated: list[BankRoute] = []
        for bank in all_banks:
            route = routes.get(bank)
            if route is None or route.backend == "shared":
                pool0_banks.append(bank)
            elif route.is_pooled and route.table_prefix:
                pooled_by_prefix.setdefault(route.table_prefix, []).append(bank)
            elif route.is_dedicated:
                dedicated.append(route)
            else:
                pool0_banks.append(bank)
        return pool0_banks, pooled_by_prefix, dedicated

    @staticmethod
    async def _run_with_seqscan_off(
        c: Any,
        fn: Callable[[], Awaitable[Any]],
        default: Any,
        *,
        regclass_name: str | None = None,
        enabled: bool = True,
    ) -> Any:
        if enabled and not _is_in_transaction(c):
            async def _run() -> Any:
                async with c.transaction():
                    await c.execute("SET LOCAL enable_seqscan = off")
                    return await fn()

            return await run_ignoring_missing_table(c, _run, default, regclass_name=regclass_name)
        return await run_ignoring_missing_table(c, fn, default, regclass_name=regclass_name)

    @classmethod
    async def _count_consolidation_bucket_grouped(
        cls, c: Any, mu_tbl: str, members: list[str], predicate: str, *, use_index_nudge: bool
    ) -> list[Any]:
        if not members:
            return []
        sql = (
            f"SELECT bank_id, COUNT(*) AS cnt FROM {mu_tbl} "
            f"WHERE bank_id = ANY($1::text[]) AND {predicate} GROUP BY bank_id"
        )
        return await cls._run_with_seqscan_off(
            c, lambda: c.fetch(sql, members), [], regclass_name=mu_tbl, enabled=use_index_nudge
        )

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
        counts: dict[str | None, int] = {}
        use_index_nudge = predicate == _BACKLOG_PREDICATE

        async with self._with_conn(conn) as c:
            async with self._acquire_route_conn(c) as rconn:
                has_non_shared = await self._route_store._query_routes_table(
                    rconn,
                    lambda: rconn.fetchval(
                        f"SELECT EXISTS ("
                        f"SELECT 1 FROM {ROUTES_TABLE} "
                        "WHERE tenant_schema = $1 "
                        "  AND (backend IN ('sharded', 'pooled') OR migration_state <> 'idle')"
                        ")",
                        schema,
                    ),
                    False,
                )
            if not has_non_shared:
                return await shared_fn(conn=c, schema=schema, per_bank=per_bank, bank_ids=bank_ids)

            bank_rows = await c.fetch(f"SELECT bank_id FROM {fq_ident(schema, 'banks')} ORDER BY bank_id")
            all_banks = [str(r["bank_id"]) for r in bank_rows]
            if not all_banks:
                return counts

            async with self._acquire_route_conn(c) as rconn:
                migrating_rows = await self._route_store._query_routes_table(
                    rconn,
                    lambda: rconn.fetch(
                        f"SELECT bank_id FROM {ROUTES_TABLE} "
                        "WHERE tenant_schema = $1 AND migration_state <> 'idle' ORDER BY bank_id",
                        schema,
                    ),
                    [],
                )
            migrating = sorted({str(r["bank_id"]) for r in migrating_rows} & set(all_banks))

            async with AsyncExitStack() as stack:
                if migrating:
                    await stack.enter_async_context(self.operation())
                    for bank in migrating:
                        async with self._scoped_bank_route(bank, conn_or_pool=c, schema=schema):
                            pass

                routes = await self._get_routes_many_on_conn(c, schema, all_banks)
                pool0_banks, pooled_by_prefix, dedicated = self._partition_banks_by_tier(all_banks, routes)

                if pool0_banks:
                    mu0 = fq_ident(schema, "memory_units")
                    rows = await self._count_consolidation_bucket_grouped(
                        c, mu0, pool0_banks, predicate, use_index_nudge=use_index_nudge
                    )
                    self._accumulate_consolidation_counts(counts, rows, per_bank=per_bank)

                for prefix in sorted(pooled_by_prefix):
                    mu_pool = make_table_resolver(schema, prefix)("memory_units")
                    rows = await self._count_consolidation_bucket_grouped(
                        c, mu_pool, pooled_by_prefix[prefix], predicate, use_index_nudge=use_index_nudge
                    )
                    self._accumulate_consolidation_counts(counts, rows, per_bank=per_bank)

                if dedicated:
                    def _build_ded(fq: Callable[[str], str], p: str) -> str:
                        return (
                            f"SELECT {p}::text AS bank_id, "
                            f"(SELECT COUNT(*) FROM {fq('memory_units')} WHERE bank_id = {p} AND {predicate}) AS cnt"
                        )

                    if use_index_nudge and not _is_in_transaction(c):
                        async with c.transaction():
                            await c.execute("SET LOCAL enable_seqscan = off")
                            rows = await self._query_sharded_batches(c, schema, dedicated, _build_ded)
                    else:
                        rows = await self._query_sharded_batches(c, schema, dedicated, _build_ded)
                    self._accumulate_consolidation_counts(counts, rows, per_bank=per_bank)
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

    async def _find_due_sharded_consolidation_banks(
        self,
        conn: Any,
        schema: str,
        *,
        sharded_routes: list[BankRoute] | None = None,
        pool_buckets: list[Any] | None = None,
    ) -> list[str]:
        async with self._acquire_route_conn(conn) as rconn:
            if sharded_routes is None:
                sharded_routes = await self._route_store.list_sharded_routes(rconn, tenant_schema=schema)
            if pool_buckets is None:
                pool_buckets = await self._route_store.list_buckets(
                    rconn, tenant_schema=schema, states=("active", "sealed"), include_native=False
                )
            pool_members_by_prefix: dict[str, list[str]] = {}
            for bucket in pool_buckets:
                members = await self._route_store.list_pool_members(rconn, schema, bucket.table_prefix)
                if members:
                    pool_members_by_prefix[bucket.table_prefix] = members
        if not sharded_routes and not pool_members_by_prefix:
            return []

        ops_tbl = fq_table_explicit("async_operations", schema)
        due_banks: list[str] = []
        for prefix in sorted(pool_members_by_prefix):
            mu_tbl = make_table_resolver(schema, prefix)("memory_units")
            members = pool_members_by_prefix[prefix]
            pool_sql = (
                f"SELECT DISTINCT m.bank_id FROM {mu_tbl} m "
                f"WHERE m.bank_id = ANY($1::text[]) AND {_BACKLOG_PREDICATE} "
                f"AND NOT EXISTS (SELECT 1 FROM {ops_tbl} o WHERE o.bank_id = m.bank_id "
                "AND o.operation_type = 'consolidation' AND o.status IN ('pending', 'processing')) "
                "ORDER BY m.bank_id"
            )
            pool_due = await self._run_with_seqscan_off(
                conn, lambda sql=pool_sql, bids=members: conn.fetch(sql, bids), [], regclass_name=mu_tbl
            )
            due_banks.extend(str(r["bank_id"]) for r in pool_due)
        for route in sharded_routes:
            mu_tbl = make_table_resolver(schema, route.table_prefix)("memory_units")
            ded_sql = (
                f"SELECT EXISTS ("
                f"SELECT 1 FROM {mu_tbl} m WHERE m.bank_id = $1 AND {_BACKLOG_PREDICATE} "
                f"AND NOT EXISTS (SELECT 1 FROM {ops_tbl} o WHERE o.bank_id = $1 "
                "AND o.operation_type = 'consolidation' AND o.status IN ('pending', 'processing'))"
                ")"
            )
            if await self._run_with_seqscan_off(
                conn, lambda sql=ded_sql, bid=route.bank_id: conn.fetchval(sql, bid), False, regclass_name=mu_tbl
            ):
                due_banks.append(route.bank_id)
        return due_banks

    async def _load_consolidation_targets(
        self, engine: Any
    ) -> tuple[dict[str, list[BankRoute]], dict[str, list[Any]]] | None:
        try:
            async with acquire_with_retry(engine._backend, max_retries=1) as conn:
                async with self._acquire_route_conn(conn) as rconn:
                    all_sharded = await self._route_store.list_sharded_routes(rconn)
                    all_buckets = await self._route_store.list_buckets(
                        rconn, states=("active", "sealed"), include_native=False
                    )
        except Exception as exc:
            logger.warning("Sharded consolidation metadata discovery failed: %s", exc)
            return None
        sharded_by_schema: dict[str, list[BankRoute]] = {}
        buckets_by_schema: dict[str, list[Any]] = {}
        for route in all_sharded:
            sharded_by_schema.setdefault(route.tenant_schema, []).append(route)
        for bucket in all_buckets:
            buckets_by_schema.setdefault(bucket.tenant_schema, []).append(bucket)
        return sharded_by_schema, buckets_by_schema

    async def _submit_consolidation_for_schema(
        self,
        engine: Any,
        schema: str,
        due_banks: list[str],
        tenant_id: str | None,
        *,
        stop_event: asyncio.Event | None,
    ) -> int:
        submitted = 0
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

    async def reconcile_sharded_consolidation(
        self, engine: Any, *, stop_event: asyncio.Event | None = None
    ) -> int:
        """Schedule background consolidation for sharded/pooled banks with eligible unconsolidated facts."""
        # Metadata-first discovery: query routing/bucket tables once globally instead of polling every cold tenant.
        targets = await self._load_consolidation_targets(engine)
        if targets is None:
            return 0
        sharded_by_schema, buckets_by_schema = targets
        candidate_schemas = sorted(set(sharded_by_schema) | set(buckets_by_schema))
        if not candidate_schemas:
            return 0

        tenants = []
        if (tenant_ext := getattr(engine, "_tenant_extension", None)) is not None:
            try:
                tenants = await tenant_ext.list_tenants()
            except Exception as exc:
                logger.warning("Sharded consolidation reconcile tenant discovery failed: %s", exc)
                return 0

        tenant_by_schema = {t.schema: t for t in tenants if t.schema}
        known_schemas = {get_config().database_schema or DEFAULT_DATABASE_SCHEMA, *tenant_by_schema}
        submitted = 0

        for schema in candidate_schemas:
            if stop_event is not None and stop_event.is_set():
                break
            if schema not in known_schemas:
                continue
            try:
                async with acquire_with_retry(engine._backend, max_retries=1) as conn:
                    due_banks = await self._find_due_sharded_consolidation_banks(
                        conn,
                        schema,
                        sharded_routes=sharded_by_schema.get(schema, []),
                        pool_buckets=buckets_by_schema.get(schema, []),
                    )
            except Exception as exc:
                logger.warning("Sharded consolidation discovery failed for schema %s: %s", schema, exc)
                continue
            if not due_banks:
                continue
            tenant = tenant_by_schema.get(schema)
            submitted += await self._submit_consolidation_for_schema(
                engine,
                schema,
                due_banks,
                tenant.tenant_id if tenant is not None else None,
                stop_event=stop_event,
            )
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
        if callable(getattr(target_conn_or_pool, "fetchval", None)):
            if not await store._bank_exists_in_core(target_conn_or_pool, lease.schema, bank_id):
                await raise_if_bank_gone(bank_id)
        else:
            async with store._with_conn(None) as core_conn:
                if not await store._bank_exists_in_core(core_conn, lease.schema, bank_id):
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
                prefix = lease.route.table_prefix if lease.route and lease.route.has_prefix else None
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


async def _schema_route_epoch_sig(
    store: ShardedPostgresMemories, conn: Any, schema: str
) -> tuple[bool, int, Any]:
    async with store._acquire_route_conn(conn) as rconn:
        st = await store._route_store._query_routes_table(
            rconn,
            lambda: rconn.fetchrow(
                f"SELECT "
                f"  EXISTS (SELECT 1 FROM {ROUTES_TABLE} "
                f"          WHERE tenant_schema = $1 AND migration_state <> 'idle') AS has_migrating, "
                f"  (SELECT COUNT(*) FROM {ROUTES_TABLE} "
                f"   WHERE tenant_schema = $1 AND backend = 'sharded' AND table_prefix IS NOT NULL) AS sharded_cnt, "
                f"  (SELECT MAX(updated_at) FROM {ROUTES_TABLE} "
                f"   WHERE tenant_schema = $1 AND backend = 'sharded' AND table_prefix IS NOT NULL) AS max_sharded_updated_at",
                schema,
            ),
            None,
        )
    if st is None:
        return False, 0, None
    return bool(st["has_migrating"]), int(st["sharded_cnt"]), st["max_sharded_updated_at"]


def _wrap_aggregate_method(original: Any) -> Any:
    @functools.wraps(original)
    async def wrapped(self: ShardedPostgresMemories, *args: Any, **kwargs: Any):
        conn = kwargs['conn']
        schema = self._schema()
        banks = kwargs.get('bank_ids')
        if banks is not None:
            async with self._coherent_banks(conn, schema, banks):
                return await original(self, *args, **kwargs)
        for _ in range(3):
            migrating_before, cnt_before, ts_before = await _schema_route_epoch_sig(self, conn, schema)
            if not migrating_before:
                rows = await original(self, *args, **kwargs)
                migrating_after, cnt_after, ts_after = await _schema_route_epoch_sig(self, conn, schema)
                if not migrating_after and (cnt_before, ts_before) == (cnt_after, ts_after):
                    return rows
            with shard_prefix_scope(None):
                candidates = await super(ShardedPostgresMemories, self).list_bank_rows(*args, **kwargs)
            banks = [str(r['bank_id']) for r in candidates]
            token = operation_frame.set(None)
            try:
                async with self._coherent_banks(conn, schema, banks):
                    rows = await original(self, *args, **kwargs)
                    if {str(r['bank_id']) for r in rows} <= set(banks):
                        return rows
            finally:
                operation_frame.reset(token)
        raise StoreWriteUnavailable("Bank membership changed during listing; retry")

    return wrapped


def _install_postgres_method_wrappers() -> None:
    explicit_overrides = set(ShardedPostgresMemories.__dict__)
    for name,fn in list(ShardedPostgresMemories.__dict__.items()):
        if name.startswith('_') or name in {'ensure_bank_storage','drop_bank_storage','bank_lifecycle'} or not inspect.iscoroutinefunction(fn):
            continue
        if 'bank_id' in inspect.signature(fn).parameters:
            setattr(ShardedPostgresMemories,name,_wrap_postgres_method(name,fn))
    for name in ('bank_page_rows','bank_fact_counts','list_bank_rows'):
        setattr(ShardedPostgresMemories, name, _wrap_aggregate_method(getattr(ShardedPostgresMemories, name)))
    for attr_name, attr_val in PostgresMemories.__dict__.items():
        if attr_name.startswith("_") or attr_name in explicit_overrides or not callable(attr_val):
            continue
        if (inspect.iscoroutinefunction(attr_val) or inspect.isasyncgenfunction(attr_val)) and (
            "bank_id" in inspect.signature(attr_val).parameters
        ):
            setattr(ShardedPostgresMemories, attr_name, _wrap_postgres_method(attr_name, attr_val))


_install_postgres_method_wrappers()

__all__ = ["ROUTES_TABLE", "SHARD_TABLE_ORDER", "ShardedEntityResolver", "ShardedPostgresMemories"]
