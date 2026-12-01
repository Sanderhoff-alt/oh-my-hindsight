"""Sharded PostgreSQL MemoriesExtension routing each bank to shared or ``<prefix>_*`` tables."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import os
import time
import uuid
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

import asyncpg
from hindsight_api._vector_index import configured_vector_extension
from hindsight_api.config import DEFAULT_DATABASE_SCHEMA, DEFAULT_EMBEDDING_DIMENSION, get_config
from hindsight_api.engine.chunk_ids import build_chunk_id
from hindsight_api.engine.db import create_data_access_ops
from hindsight_api.engine.db.ops_postgresql import pg_search_vector_expr
from hindsight_api.engine.db.postgresql import PostgreSQLBackend
from hindsight_api.engine.db_utils import acquire_with_retry
from hindsight_api.engine.memories import sql_memories
from hindsight_api.engine.memories.base import (
    AttachmentRef,
    BankContentCounts,
    BankWritePage,
    BankWriteTime,
    CausalEdgeRecord,
    DeletedDocument,
    DeletePredicate,
    DocumentBase,
    DocumentChunkState,
    DocumentSourceUnits,
    DocumentTags,
    EntityPrunePassResult,
    EntityResolverHandle,
    ExistingChunk,
    MemoriesExtension,
    MemoryLocation,
    MemoryPatch,
    MemoryScopeWatermark,
    ObservationChunkIds,
    PageEntry,
    PageMatch,
    PageRef,
    RecallArms,
    RelabelResult,
    RelinkPassResult,
    RetainSession,
    RetagResult,
    ScanPage,
    SemanticBm25Result,
    StoredMemory,
    StoreWriteConflict,
    StoreWriteUnavailable,
    TypedMemoryScope,
)
from hindsight_api.engine.memories.postgres import PostgresMemories
from hindsight_api.engine.retain.types import EmbeddingLike, EntityResolutionResult, embedding_to_pgvector
from hindsight_api.engine.schema import get_current_schema
from hindsight_api.engine.search.bm25_term_selection import build_bm25_query_text
from hindsight_api.engine.search.retrieval import GraphRetriever, get_default_graph_retriever, tokenize_query
from hindsight_api.engine.search.tags import (
    TagGroup,
    TagsMatch,
    build_tag_groups_where_clause,
    build_tags_where_clause_simple,
)
from hindsight_api.engine.sql import create_sql_dialect
from hindsight_api.engine.sql.postgresql import page_bm25_arm
from hindsight_api.pg0 import resolve_database_url
from hindsight_ext_composite.migrations import run_extension_migrations

from pg_bank_sharding import _pg_sharded
from pg_bank_sharding.ddl import (
    SHARD_TABLE_ORDER,
    drop_bank_tables,
    get_column_vector_dimension,
    provision_bank_tables,
    shard_tables_and_vector_index_ready,
)
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.retain_session import (
    ShardedRetainSession,
    _delete_units_for_chunks,
    delete_document_with_cleanup,
    delete_units_with_cleanup,
    encode_document_metadata,
    parse_document_metadata,
    persist_sharded_facts,
    resolve_exact_entities,
)
from pg_bank_sharding.router import (
    ROUTES_TABLE,
    BankRoute,
    RouteStore,
    ShardingConfig,
    fq_ident,
    make_table_resolver,
)

logger = logging.getLogger(__name__)

_PAGE_RRF_K = 60
_PAGE_RRF_NORM = float(_PAGE_RRF_K + 1)
_CAUSAL_LINK_TYPES = ("caused_by", "causes", "enables", "prevents")


def _encode_write_cursor(ts: datetime, bank_id: str) -> str:
    payload = json.dumps({"ts": ts.isoformat(), "bank_id": bank_id}).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii")


def _decode_write_cursor(token: str) -> tuple[datetime, str] | None:
    if not token:
        return None
    try:
        raw = base64.urlsafe_b64decode(token.encode("ascii"))
        data = json.loads(raw.decode("utf-8"))
        return datetime.fromisoformat(data["ts"]), str(data["bank_id"])
    except Exception:
        return None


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


def _unwrap_asyncpg_conn(conn: Any) -> Any:
    return getattr(conn, "_conn", conn)


class ShardedPostgresMemories(MemoriesExtension):
    """Routes sharded banks to per-bank ``<prefix>_*`` tables while keeping legacy banks shared."""

    name = "pg_bank_sharding"
    store_owned = False

    def __init__(self, config: Mapping[str, Any] | None = None, context: Any | None = None) -> None:
        super().__init__(dict(config or {}))
        self._context = context
        self._sharding_config = ShardingConfig.from_env()
        self._route_store = RouteStore(
            self._sharding_config,
            sync_db_url_provider=self._resolve_sync_db_url,
        )
        self._core_backend: Any = None
        self._owns_core_backend = False
        self._core_dsn: str | None = None
        self._route_pool: asyncpg.Pool | None = None
        self._init_lock: asyncio.Lock | None = None
        self._route_schema_ready = False
        self._ensured_banks: OrderedDict[tuple[str, str], float] = OrderedDict()
        self._ensured_banks_max = 4096

    def _get_lock(self) -> asyncio.Lock:
        if self._init_lock is None:
            self._init_lock = asyncio.Lock()
        return self._init_lock

    @staticmethod
    def _schema() -> str:
        return get_current_schema() or DEFAULT_DATABASE_SCHEMA

    def _base_fq_table(self) -> Callable[[str], str]:
        return make_table_resolver(self._schema(), None)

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

    def _resolve_sync_db_url(self) -> str | None:
        if self._sharding_config.database_url:
            return self._sharding_config.database_url
        return self._resolve_core_db_url()

    def _capture_backend(self, backend: Any) -> None:
        if backend is None:
            return
        if self._core_backend is None and hasattr(backend, "acquire"):
            self._core_backend = backend
        dsn = getattr(backend, "dsn", None)
        if dsn and (not self._core_dsn or str(self._core_dsn).startswith("pg0")):
            self._core_dsn = str(dsn)

    async def _ensure_core_backend(self) -> Any:
        if self._core_backend is not None:
            return self._core_backend
        engine = self._resolve_engine()
        eng_backend = getattr(engine, "_backend", None) if engine is not None else None
        if eng_backend is not None and hasattr(eng_backend, "acquire") and getattr(eng_backend, "_pool", None) is not None:
            self._core_backend = eng_backend
            self._owns_core_backend = False
            eng_dsn = getattr(engine, "db_url", None) or getattr(eng_backend, "dsn", None)
            if eng_dsn and not str(eng_dsn).startswith("pg0"):
                self._core_dsn = str(eng_dsn)
            return eng_backend
        async with self._get_lock():
            if self._core_backend is not None:
                return self._core_backend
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
            return self._route_pool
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
            yield _unwrap_asyncpg_conn(core_conn)
            return
        backend = await self._ensure_core_backend()
        async with acquire_with_retry(backend) as conn:
            yield _unwrap_asyncpg_conn(conn)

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

    async def _resolve_route(
        self,
        bank_id: str,
        *,
        conn: Any | None = None,
        schema: str | None = None,
        use_cache: bool = True,
    ) -> BankRoute | None:
        tenant_schema = schema or self._schema()
        if use_cache:
            cached = self._route_store.cache.get(tenant_schema, bank_id)
            if cached is not None:
                return cached
        async with self._acquire_route_conn(conn) as rconn:
            return await self._route_store.get_route(rconn, tenant_schema, bank_id, use_cache=use_cache)

    async def _fq_and_route(
        self,
        bank_id: str,
        *,
        conn: Any | None = None,
        schema: str | None = None,
    ) -> tuple[Callable[[str], str], BankRoute | None]:
        tenant_schema = schema or self._schema()
        route = await self._resolve_route(bank_id, conn=conn, schema=tenant_schema)
        prefix = route.table_prefix if route and route.is_sharded else None
        return make_table_resolver(tenant_schema, prefix), route

    def _sync_fq_table_for_bank(self, bank_id: str) -> Callable[[str], str]:
        tenant_schema = self._schema()
        route = self._route_store.get_route_sync(tenant_schema, bank_id)
        prefix = route.table_prefix if route and route.is_sharded else None
        return make_table_resolver(tenant_schema, prefix)

    async def _is_sharded(self, bank_id: str, *, conn: Any | None = None, schema: str | None = None) -> bool:
        route = await self._resolve_route(bank_id, conn=conn, schema=schema)
        return bool(route and route.is_sharded)

    def _ops_for(self, ops: Any, fq_table: Callable[[str], str], route: BankRoute | None) -> Any:
        if route is not None and route.is_sharded:
            return _pg_sharded.ShardedPostgreSQLOps(fq_table)
        return ops if ops is not None else create_data_access_ops("postgresql")

    def _backend_proxy_for(self, backend: Any, fq_table: Callable[[str], str], route: BankRoute | None) -> Any:
        if route is not None and route.is_sharded:
            return _pg_sharded.ShardedBackendProxy(backend, fq_table)
        return backend

    @staticmethod
    def _shared_store() -> PostgresMemories:
        return sql_memories()

    # ------------------------------------------------------------------ lifecycle & ownership

    def store_owned_for(self, bank_id: str) -> bool:
        tenant_schema = self._schema()
        route = self._route_store.get_route_sync(tenant_schema, bank_id)
        return bool(route and route.is_sharded)

    def backend_name_for(self, bank_id: str) -> str:
        return "pg_bank_sharding:sharded" if self.store_owned_for(bank_id) else "postgres"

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
        self._ensured_banks.clear()
        self._route_store.close()
        if self._route_pool is not None:
            await self._route_pool.close()
            self._route_pool = None
        if self._owns_core_backend and self._core_backend is not None:
            try:
                await self._core_backend.shutdown()
            except Exception:
                pass
            self._core_backend = None
            self._owns_core_backend = False

    async def ensure_bank_storage(self, bank_id: str) -> None:
        tenant_schema = self._schema()
        if self._is_bank_ensured(tenant_schema, bank_id):
            return
        backend = await self._ensure_core_backend()
        await self._ensure_route_table_ready()

        async with acquire_with_retry(backend) as core_conn:
            raw_core = _unwrap_asyncpg_conn(core_conn)
            async with self._acquire_route_conn(raw_core) as rconn:
                existing = await self._route_store.get_route(rconn, tenant_schema, bank_id, use_cache=False)
                if existing is not None and not existing.is_sharded:
                    # A deleted shared bank leaves its 'shared' route behind because upstream only invokes
                    # drop_bank_storage when store_owned_for() is True. Re-evaluate once its `banks` row is gone.
                    banks_table = fq_ident(tenant_schema, "banks")
                    in_core = bool(
                        await self._route_store._run_ignoring_missing_table(
                            raw_core,
                            lambda: raw_core.fetchval(
                                f"SELECT EXISTS (SELECT 1 FROM {banks_table} WHERE bank_id = $1)",
                                bank_id,
                            ),
                            False,
                        )
                    )
                    if not in_core and self._sharding_config.should_shard_new_bank(tenant_schema):
                        await self._route_store.delete_route(rconn, tenant_schema, bank_id)
                        route = await self._route_store.ensure_route(rconn, tenant_schema, bank_id)
                    else:
                        route = existing
                elif existing is None and self._sharding_config.database_url:
                    # On split-DB setups, check legacy bank existence against core DB before allocating a shard.
                    banks_table = fq_ident(tenant_schema, "banks")
                    in_core = bool(
                        await self._route_store._run_ignoring_missing_table(
                            raw_core,
                            lambda: raw_core.fetchval(
                                f"SELECT EXISTS (SELECT 1 FROM {banks_table} WHERE bank_id = $1)",
                                bank_id,
                            ),
                            False,
                        )
                    )
                    route = (
                        await self._route_store._insert_shared_route(rconn, tenant_schema, bank_id)
                        if in_core
                        else await self._route_store.ensure_route(rconn, tenant_schema, bank_id)
                    )
                else:
                    route = existing or await self._route_store.ensure_route(rconn, tenant_schema, bank_id)

            if not route.is_sharded:
                self._mark_bank_ensured(tenant_schema, bank_id)
                return

            dim = (
                self._configured_embedding_dimension()
                or await get_column_vector_dimension(raw_core, tenant_schema, "memory_units")
                or DEFAULT_EMBEDDING_DIMENSION
            )
            if route.table_prefix and await shard_tables_and_vector_index_ready(
                raw_core,
                tenant_schema,
                route.table_prefix,
                expected_dimension=int(dim),
            ):
                self._mark_bank_ensured(tenant_schema, bank_id)
                return

            try:
                async with raw_core.transaction():
                    await provision_bank_tables(
                        raw_core,
                        route,
                        embedding_dimension=int(dim),
                        vector_extension=configured_vector_extension(),
                    )
            except RuntimeError as exc:
                if str(exc).startswith("Cannot resize "):
                    raise StoreWriteUnavailable(
                        f"{exc}. Run `pg-bank-sharding-admin reembed` or retry once re-embedding completes."
                    ) from exc
                raise
            self._mark_bank_ensured(tenant_schema, bank_id)

    async def drop_bank_storage(self, bank_id: str) -> None:
        tenant_schema = self._schema()
        self._ensured_banks.pop((tenant_schema, bank_id), None)
        backend = await self._ensure_core_backend()
        async with acquire_with_retry(backend) as core_conn:
            raw_core = _unwrap_asyncpg_conn(core_conn)
            async with self._acquire_route_conn(raw_core) as rconn:
                route = await self._route_store.get_route(rconn, tenant_schema, bank_id, use_cache=False)
                if route is None:
                    self._route_store.cache.invalidate(tenant_schema, bank_id)
                    return
                if route.is_sharded and route.table_prefix:
                    async with raw_core.transaction():
                        await drop_bank_tables(raw_core, tenant_schema, route.table_prefix)
                await self._route_store.delete_route(rconn, tenant_schema, bank_id)

    # ------------------------------------------------------------------ retain & writes

    async def begin_retain(self, *, bank_id: str, config: Any) -> RetainSession:
        return ShardedRetainSession(
            bank_id=bank_id,
            config=config,
            backend_provider=self._ensure_core_backend,
            fq_table_provider=self._resolve_fq_table_for_backend,
        )

    async def _resolve_fq_table_for_backend(self, backend: Any, bank_id: str) -> Callable[[str], str]:
        self._capture_backend(backend)
        async with acquire_with_retry(backend) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            return fq_table

    async def retain(
        self,
        bank_id: str,
        unit_ids: list[str],
        facts: list,
        *,
        document_id: str | None = None,
        unit_entity_names: dict[str, list[str]] | None = None,
        unit_exact_entity_names: dict[str, list[str]] | None = None,
        replace_document_id: str = "",
        replace_chunk_ids: list[str] | None = None,
        replace_keep_chunk_ids: list[str] | None = None,
        resolve_threshold: float = 0.0,
        enable_text_search: bool = True,
        enable_graph_retrieval: bool = True,
    ) -> dict[str, Any]:
        del resolve_threshold, enable_text_search, enable_graph_retrieval
        backend = await self._ensure_core_backend()
        async with acquire_with_retry(backend) as conn:
            fq_table, route = await self._fq_and_route(bank_id, conn=conn)
            proxy = _pg_sharded.ShardedBackendProxy(backend, fq_table)
            ops = proxy.ops

            # Pre-attach unit_ids onto facts if caller passed ProcessedFacts without unit_id
            prepared_facts = list(facts)
            for uid, fact in zip(unit_ids, prepared_facts, strict=True):
                if getattr(fact, "unit_id", None) is None:
                    fact.unit_id = uuid.UUID(str(uid))

            sem_thresh = float(getattr(get_config(), "semantic_link_min_similarity", 0.5))
            ann_links: list[tuple] = []
            if prepared_facts:
                try:
                    async with acquire_with_retry(backend) as ann_conn:
                        ann_links = await _pg_sharded.links.compute_semantic_links_ann(
                            ann_conn,
                            bank_id,
                            [str(u) for u in unit_ids],
                            [f.embedding for f in prepared_facts],
                            fact_types=[f.fact_type for f in prepared_facts],
                            threshold=sem_thresh,
                            fq_table=fq_table,
                        )
                except Exception as exc:
                    logger.warning(
                        "Failed to precompute sharded semantic ANN links for bank=%s: %s",
                        bank_id,
                        exc,
                        exc_info=True,
                    )
                    ann_links = []

            entity_lookup = str(getattr(get_config(), "retain_entity_lookup", "full") or "full")
            async with conn.transaction():
                # Check scoped chunk replacements BEFORE replace_document_id because delta retain
                # sends both non-empty (orchestrator.py:1393-1394). Keep the chunk rows themselves
                # because _store_document_bodies already wrote the updated chunks before retain().
                if replace_chunk_ids:
                    await _delete_units_for_chunks(
                        conn, ops, fq_table, bank_id, list(replace_chunk_ids), delete_chunks=False
                    )
                elif replace_keep_chunk_ids is not None and document_id:
                    rows = await conn.fetch(
                        f"SELECT chunk_id FROM {fq_table('chunks')} WHERE bank_id = $1 AND document_id = $2",
                        bank_id,
                        document_id,
                    )
                    keep_set = set(replace_keep_chunk_ids)
                    to_drop = [r["chunk_id"] for r in rows if r["chunk_id"] not in keep_set]
                    if to_drop:
                        await _delete_units_for_chunks(
                            conn, ops, fq_table, bank_id, to_drop, delete_chunks=False
                        )
                elif replace_document_id:
                    await delete_document_with_cleanup(conn, ops, fq_table, bank_id, replace_document_id)

                written_ids, minted = await persist_sharded_facts(
                    conn=conn,
                    proxy=proxy,
                    fq_table=fq_table,
                    bank_id=bank_id,
                    facts=prepared_facts,
                    document_id=document_id,
                    unit_entity_names=unit_entity_names,
                    unit_exact_entity_names=unit_exact_entity_names,
                    entity_lookup=entity_lookup,
                    ann_links=ann_links,
                )
        del route
        return {"seq": 0, "unit_ids": written_ids, "new_entities": minted}

    async def insert_facts(
        self,
        *,
        conn,
        ops,
        bank_id: str,
        facts: list,
        document_id: str | None = None,
        defer_index: bool = False,
    ) -> list[str]:
        if defer_index:
            return [str(uuid.uuid4()) for _ in facts]
        async with self._with_conn(conn) as c:
            fq_table, route = await self._fq_and_route(bank_id, conn=c)
            if not (route and route.is_sharded) and conn is not None:
                return await self._shared_store().insert_facts(
                    conn=c, ops=ops, bank_id=bank_id, facts=facts, document_id=document_id, defer_index=defer_index
                )
            active_ops = self._ops_for(ops, fq_table, route)
            return await _pg_sharded.writes.insert_facts(
                conn=c, ops=active_ops, bank_id=bank_id, facts=facts, document_id=document_id
            )

    async def delete_facts(self, bank_id: str, unit_ids: list[str]) -> None:
        if not unit_ids:
            return
        async with self._with_conn(None) as conn:
            fq_table, route = await self._fq_and_route(bank_id, conn=conn)
            ops = self._ops_for(None, fq_table, route)
            async with conn.transaction():
                await delete_units_with_cleanup(
                    conn, ops, fq_table, bank_id, [str(u) for u in unit_ids], cleanup_observations=True
                )

    async def delete_where(self, bank_id: str, predicate: DeletePredicate) -> int:
        if predicate.is_empty() and not predicate.delete_all:
            raise ValueError("Refusing empty DeletePredicate without delete_all=True")
        async with self._with_conn(None) as conn:
            fq_table, route = await self._fq_and_route(bank_id, conn=conn)
            ops = self._ops_for(None, fq_table, route)
            async with conn.transaction():
                if predicate.delete_all:
                    rows = await conn.fetch(
                        f"SELECT id::text AS id FROM {fq_table('memory_units')} WHERE bank_id = $1",
                        bank_id,
                    )
                    unit_ids = [r["id"] for r in rows]
                    deleted = await delete_units_with_cleanup(
                        conn, ops, fq_table, bank_id, unit_ids, cleanup_observations=True
                    )
                    await conn.execute(
                        f"DELETE FROM {fq_table('observation_history')} WHERE bank_id = $1",
                        bank_id,
                    )
                    await conn.execute(
                        f"DELETE FROM {fq_table('invalidated_memory_units')} WHERE bank_id = $1",
                        bank_id,
                    )
                    return deleted

                where = ["bank_id = $1"]
                params: list[Any] = [bank_id]
                if predicate.fact_types:
                    params.append(list(predicate.fact_types))
                    where.append(f"fact_type = ANY(${len(params)}::text[])")
                if predicate.metadata_equals:
                    params.append(json.dumps(predicate.metadata_equals))
                    where.append(f"metadata @> ${len(params)}::jsonb")
                tags_clause = build_tags_where_clause_simple(predicate.tags, len(params) + 1, match=predicate.tags_match)
                if predicate.tags:
                    params.append(list(predicate.tags))

                rows = await conn.fetch(
                    f"SELECT id::text AS id FROM {fq_table('memory_units')} "
                    f"WHERE {' AND '.join(where)} {tags_clause}",
                    *params,
                )
                unit_ids = [r["id"] for r in rows]
                if not unit_ids:
                    return 0
                return await delete_units_with_cleanup(
                    conn,
                    ops,
                    fq_table,
                    bank_id,
                    unit_ids,
                    cleanup_observations=(not predicate.fact_types or any(ft != "observation" for ft in predicate.fact_types)),
                )

    async def delete_document(self, *, conn, fq_table, bank_id: str, document_id: str) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.writes.delete_document(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
            )

    async def delete_observations(self, *, conn, fq_table, bank_id: str) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.writes.delete_observations(conn=c, fq_table=resolved_fq, bank_id=bank_id)

    async def update_memories(self, bank_id: str, patches: list[MemoryPatch]) -> None:
        if not patches:
            return
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            mu = fq_table("memory_units")
            sv_cfg = get_config()
            async with conn.transaction():
                for patch in patches:
                    sets: list[str] = ["updated_at = now()"]
                    params: list[Any] = [uuid.UUID(str(patch.unit_id)), bank_id]
                    if patch.text is not None:
                        params.append(patch.text)
                        t_idx = len(params)
                        sets.append(f"text = ${t_idx}")
                        sv_expr = pg_search_vector_expr(sv_cfg, text_col=f"${t_idx}", context_col="COALESCE(context, '')")
                        if sv_expr:
                            sets.append(f"search_vector = {sv_expr}")
                    if patch.embedding is not None:
                        params.append(embedding_to_pgvector(patch.embedding))
                        sets.append(f"embedding = ${len(params)}::vector")
                    if patch.tags is not None:
                        params.append(list(patch.tags))
                        sets.append(f"tags = ${len(params)}::varchar[]")
                    if patch.event_date is not None:
                        params.append(patch.event_date)
                        sets.append(f"event_date = ${len(params)}::timestamptz")
                    if patch.occurred_start is not None:
                        params.append(patch.occurred_start)
                        sets.append(f"occurred_start = ${len(params)}::timestamptz")
                    if patch.occurred_end is not None:
                        params.append(patch.occurred_end)
                        sets.append(f"occurred_end = ${len(params)}::timestamptz")
                    if patch.mentioned_at is not None:
                        params.append(patch.mentioned_at)
                        sets.append(f"mentioned_at = ${len(params)}::timestamptz")
                    if patch.metadata is not None:
                        params.append(json.dumps(patch.metadata))
                        sets.append(f"metadata = COALESCE(metadata, '{{}}'::jsonb) || ${len(params)}::jsonb")
                    if patch.proof_count_delta:
                        params.append(int(patch.proof_count_delta))
                        sets.append(f"proof_count = proof_count + ${len(params)}")
                    await conn.execute(
                        f"UPDATE {mu} SET {', '.join(sets)} WHERE id = $1 AND bank_id = $2",
                        *params,
                    )

    async def apply_edit(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        unit_id: str,
        text: str,
        context: str | None,
        fact_type: str,
        occurred_start,
        occurred_end,
        event_date,
        mentioned_at,
        entity_ids: list[str] | None,
        entity_names: list[str] | None = None,
        embedding=None,
        current_fact_type: str | None = None,
        exact_entity_names: bool = False,
    ) -> None:
        del fq_table, current_fact_type
        backend = await self._ensure_core_backend()
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            proxy = self._backend_proxy_for(backend, resolved_fq, route)
            ops = self._ops_for(None, resolved_fq, route)
            own_tx = conn is None
            if own_tx:
                async with c.transaction():
                    await self._apply_edit_tx(
                        conn=c,
                        proxy=proxy,
                        ops=ops,
                        fq_table=resolved_fq,
                        bank_id=bank_id,
                        unit_id=unit_id,
                        text=text,
                        context=context,
                        fact_type=fact_type,
                        occurred_start=occurred_start,
                        occurred_end=occurred_end,
                        event_date=event_date,
                        mentioned_at=mentioned_at,
                        entity_ids=entity_ids,
                        entity_names=entity_names,
                        embedding=embedding,
                        exact_entity_names=exact_entity_names,
                    )
            else:
                await self._apply_edit_tx(
                    conn=c,
                    proxy=proxy,
                    ops=ops,
                    fq_table=resolved_fq,
                    bank_id=bank_id,
                    unit_id=unit_id,
                    text=text,
                    context=context,
                    fact_type=fact_type,
                    occurred_start=occurred_start,
                    occurred_end=occurred_end,
                    event_date=event_date,
                    mentioned_at=mentioned_at,
                    entity_ids=entity_ids,
                    entity_names=entity_names,
                    embedding=embedding,
                    exact_entity_names=exact_entity_names,
                )

    async def _apply_edit_tx(
        self,
        *,
        conn,
        proxy,
        ops,
        fq_table,
        bank_id: str,
        unit_id: str,
        text: str,
        context: str | None,
        fact_type: str,
        occurred_start,
        occurred_end,
        event_date,
        mentioned_at,
        entity_ids: list[str] | None,
        entity_names: list[str] | None,
        embedding,
        exact_entity_names: bool,
    ) -> None:
        uid_str = str(unit_id)
        if entity_names is not None or entity_ids is not None:
            await _pg_sharded.graph.enqueue_entity_prune_candidates(
                conn=conn, fq_table=fq_table, bank_id=bank_id, affected_unit_ids=[uid_str]
            )
            await _pg_sharded.writes.clear_unit_entities(
                conn=conn, fq_table=fq_table, bank_id=bank_id, unit_id=uid_str
            )

        # When `entity_names` is non-None it is the authoritative set per MemoriesExtension contract.
        resolved_eids = list(entity_ids) if entity_ids is not None else []
        if entity_names is not None:
            resolved_eids = []
            if entity_names:
                resolver = _pg_sharded.entity_resolver.EntityResolver(proxy, fq_table=fq_table)
                if exact_entity_names:
                    id_map, _ = await resolve_exact_entities(conn, fq_table, bank_id, entity_names)
                    matched_eids = [id_map[n.strip().lower()] for n in entity_names if n and n.strip().lower() in id_map]
                else:
                    res = await resolver.resolve_entities_batch(
                        bank_id=bank_id,
                        entities_data=[{"text": n, "event_date": event_date, "nearby_entities": []} for n in entity_names],
                        context=context or "",
                        unit_event_date=event_date,
                        conn=conn,
                        fq_table=fq_table,
                    )
                    matched_eids = [str(r.entity_id) for r in res]
                if matched_eids:
                    pairs = sorted({(uid_str, eid): event_date for eid in matched_eids}.items())
                    await ops.bulk_insert_unit_entities(
                        conn, fq_table("unit_entities"), [p[0][0] for p in pairs], [p[0][1] for p in pairs]
                    )
                    await resolver.record_unit_entity_postings(
                        [(p[0][0], p[0][1], p[1]) for p in pairs],
                        bank_id=bank_id,
                        store_write=False,
                        fq_table=fq_table,
                    )
                    await resolver.flush_pending_stats(conn=conn)

        if resolved_eids:
            pairs = sorted({(uid_str, str(eid)) for eid in resolved_eids})
            await ops.bulk_insert_unit_entities(
                conn, fq_table("unit_entities"), [p[0] for p in pairs], [p[1] for p in pairs]
            )

        await _pg_sharded.graph.enqueue_relink_victims(
            conn=conn,
            fq_table=fq_table,
            bank_id=bank_id,
            affected_unit_ids=[uid_str],
            include_affected_units=True,
        )
        await _pg_sharded.writes.apply_edit(
            conn=conn,
            fq_table=fq_table,
            bank_id=bank_id,
            unit_id=uid_str,
            text=text,
            context=context,
            fact_type=fact_type,
            occurred_start=occurred_start,
            occurred_end=occurred_end,
            event_date=event_date,
            mentioned_at=mentioned_at,
            entity_ids=entity_ids,
            embedding=embedding,
        )

    # ------------------------------------------------------------------ recall

    async def recall_unified(
        self,
        *,
        conn,
        bank_id: str,
        fact_types: list[str],
        query_embedding: str,
        query_text: str,
        limit: int,
        temporal_window: tuple[datetime, datetime] | None = None,
        temporal_semantic_threshold: float = 0.1,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        min_semantic: float | None = None,
        min_keyword: float | None = None,
        enable_text_search: bool = True,
        enable_graph: bool = True,
    ) -> dict[str, RecallArms]:
        pool = conn if conn is not None else await self._ensure_core_backend()
        self._capture_backend(pool)

        graph_seed_min_similarity = None
        retriever = None
        if enable_graph:
            graph_seed_min_similarity = get_config().graph_seed_min_similarity
            retriever = get_default_graph_retriever()

        async with acquire_with_retry(pool) as db_conn:
            fq_table, route = await self._fq_and_route(bank_id, conn=db_conn)
            semantic_bm25 = await self._search_fq(
                conn=db_conn,
                fq_table=fq_table,
                bank_id=bank_id,
                fact_types=fact_types,
                query_embedding=query_embedding,
                query_text=query_text,
                limit=limit,
                tags=tags,
                tags_match=tags_match,
                tag_groups=tag_groups,
                created_after=created_after,
                created_before=created_before,
                min_semantic=min_semantic,
                min_keyword=min_keyword,
                graph_seed_min_similarity=graph_seed_min_similarity,
                enable_text_search=enable_text_search,
            )

            temporal_by_ft: dict[str, list] = {}
            if temporal_window is not None:
                start_date, end_date = temporal_window
                temporal_by_ft = await self._temporal_search_fq(
                    conn=db_conn,
                    fq_table=fq_table,
                    bank_id=bank_id,
                    fact_types=fact_types,
                    query_embedding=query_embedding,
                    start_date=start_date,
                    end_date=end_date,
                    limit=limit,
                    semantic_threshold=temporal_semantic_threshold,
                    tags=tags,
                    tags_match=tags_match,
                    tag_groups=tag_groups,
                    created_after=created_after,
                    created_before=created_before,
                )

        graph_by_ft: dict[str, list] = {ft: [] for ft in fact_types}
        if enable_graph:
            assert retriever is not None
            graph_pool = self._backend_proxy_for(pool, fq_table, route)

            async def _run_graph(ft: str) -> list:
                retrieved = await retriever.retrieve(
                    pool=graph_pool,
                    query_embedding_str=query_embedding,
                    bank_id=bank_id,
                    fact_type=ft,
                    budget=limit,
                    query_text=query_text,
                    tags=tags,
                    tags_match=tags_match,
                    tag_groups=tag_groups,
                    created_after=created_after,
                    created_before=created_before,
                    preselected_semantic_seeds=semantic_bm25[ft].graph_seeds,
                )
                return retrieved.results

            graph_lists = await asyncio.gather(*[_run_graph(ft) for ft in fact_types])
            graph_by_ft = dict(zip(fact_types, graph_lists, strict=True))

        return {
            ft: RecallArms(
                semantic=semantic_bm25[ft].semantic,
                bm25=semantic_bm25[ft].bm25,
                graph=graph_by_ft.get(ft, []),
                temporal=temporal_by_ft.get(ft, []),
            )
            for ft in fact_types
        }

    def graph_retriever(self) -> GraphRetriever:
        return _pg_sharded.link_expansion.LinkExpansionRetriever(
            fq_table_for_bank=self._sync_fq_table_for_bank,
        )

    async def _search_fq(
        self,
        *,
        conn,
        fq_table: Callable[[str], str],
        bank_id: str,
        fact_types: list[str],
        query_embedding: str,
        query_text: str,
        limit: int,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        min_semantic: float | None = None,
        min_keyword: float | None = None,
        graph_seed_min_similarity: float | None = None,
        enable_text_search: bool = True,
    ) -> dict[str, SemanticBm25Result]:
        return await _pg_sharded.recall.retrieve_semantic_bm25_combined_sql(
            conn,
            query_embedding,
            query_text,
            bank_id,
            fact_types,
            limit,
            tags=tags,
            tags_match=tags_match,
            tag_groups=tag_groups,
            created_after=created_after,
            created_before=created_before,
            min_semantic=min_semantic,
            min_keyword=min_keyword,
            graph_seed_min_similarity=graph_seed_min_similarity,
            enable_text_search=enable_text_search,
            fq_table=fq_table,
        )

    async def _temporal_search_fq(
        self,
        *,
        conn,
        fq_table: Callable[[str], str],
        bank_id: str,
        fact_types: list[str],
        query_embedding: str,
        start_date: datetime,
        end_date: datetime,
        limit: int,
        semantic_threshold: float = 0.1,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
    ) -> dict[str, list]:
        return await _pg_sharded.recall.retrieve_temporal_combined_sql(
            conn,
            query_embedding,
            bank_id,
            fact_types,
            start_date,
            end_date,
            limit,
            semantic_threshold=semantic_threshold,
            tags=tags,
            tags_match=tags_match,
            tag_groups=tag_groups,
            created_after=created_after,
            created_before=created_before,
            fq_table=fq_table,
        )

    async def search(
        self,
        *,
        conn,
        bank_id: str,
        fact_types: list[str],
        query_embedding: str,
        query_text: str,
        limit: int,
        **kwargs,
    ) -> dict[str, SemanticBm25Result]:
        async with self._with_conn(conn) as c:
            fq_table, _ = await self._fq_and_route(bank_id, conn=c)
            return await self._search_fq(
                conn=c,
                fq_table=fq_table,
                bank_id=bank_id,
                fact_types=fact_types,
                query_embedding=query_embedding,
                query_text=query_text,
                limit=limit,
                **kwargs,
            )

    async def temporal_search(
        self,
        *,
        conn,
        bank_id: str,
        fact_types: list[str],
        query_embedding: str,
        start_date: datetime,
        end_date: datetime,
        limit: int,
        **kwargs,
    ) -> dict[str, list]:
        async with self._with_conn(conn) as c:
            fq_table, _ = await self._fq_and_route(bank_id, conn=c)
            return await self._temporal_search_fq(
                conn=c,
                fq_table=fq_table,
                bank_id=bank_id,
                fact_types=fact_types,
                query_embedding=query_embedding,
                start_date=start_date,
                end_date=end_date,
                limit=limit,
                **kwargs,
            )

    # ------------------------------------------------------------------ pages (control-plane mental_models)

    async def index_pages(self, bank_id: str, entries: list[PageEntry]) -> None:
        if not entries:
            return
        async with self._with_conn(None) as conn:
            mm_table = fq_ident(self._schema(), "mental_models")
            async with conn.transaction():
                for entry in entries:
                    if entry.embedding is None:
                        continue
                    await conn.execute(
                        f"UPDATE {mm_table} SET embedding = $3::vector WHERE id = $1 AND bank_id = $2",
                        entry.page_id,
                        bank_id,
                        embedding_to_pgvector(entry.embedding),
                    )

    async def delete_pages(self, bank_id: str, page_ids: list[str]) -> None:
        # The authority rows live in <schema>.mental_models and are deleted by core.
        del bank_id, page_ids

    async def search_pages(
        self,
        bank_id: str,
        *,
        embedding: list[float] | None,
        text: str,
        limit: int,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
    ) -> list[PageMatch]:
        if limit <= 0:
            return []
        cfg = get_config()
        tokens = tokenize_query(text or "")
        include_bm25 = bool(tokens)
        emb_str = embedding_to_pgvector(embedding) if embedding is not None else None
        if not include_bm25 and emb_str is None:
            return []

        async with self._with_conn(None) as conn:
            mm_table = fq_ident(self._schema(), "mental_models")
            if emb_str is not None and not include_bm25:
                where_parts, extra_params, _ = _page_filter_clauses(
                    bank_id_param_idx=2,
                    next_idx=3,
                    tags=tags,
                    tags_match=tags_match,
                    tag_groups=tag_groups,
                )
                rows = await conn.fetch(
                    f"""
                    SELECT id AS page_id,
                           {_PAGE_RRF_NORM} / ({_PAGE_RRF_K} + ROW_NUMBER() OVER (ORDER BY embedding <=> $1::vector)) AS score
                    FROM {mm_table}
                    WHERE {' AND '.join(where_parts)} AND embedding IS NOT NULL
                    ORDER BY embedding <=> $1::vector
                    LIMIT {int(limit)}
                    """,
                    emb_str,
                    bank_id,
                    *extra_params,
                )
                return [PageMatch(page_id=str(r["page_id"]), score=float(r["score"])) for r in rows]

            backend_type = getattr(conn, "backend_type", "postgresql")
            bm25_text = await build_bm25_query_text(
                conn,
                create_sql_dialect(backend_type),
                tokens=tokens,
                query_text=text,
                table="mental_models",
                language="english",
                config=cfg,
            )

            if emb_str is not None:
                where_parts, extra_params, _ = _page_filter_clauses(
                    bank_id_param_idx=2,
                    next_idx=4,
                    tags=tags,
                    tags_match=tags_match,
                    tag_groups=tag_groups,
                    table_alias="mm.",
                )
                bm25 = page_bm25_arm(
                    cfg.text_search_extension,
                    table_alias="mm",
                    text_param="$3",
                    pg_search_function_schema=cfg.text_search_extension_pg_search_function_schema,
                    pg_search_tokenizer=cfg.text_search_extension_pg_search_tokenizer,
                    max_query_terms=cfg.bm25_max_query_terms,
                    backend_type=backend_type,
                )
                where_sql = " AND ".join(where_parts)
                rows = await conn.fetch(
                    f"""
                    WITH vec AS (
                        SELECT mm.id AS page_id,
                               ROW_NUMBER() OVER (ORDER BY mm.embedding <=> $1::vector) AS rnk
                        FROM {mm_table} mm
                        WHERE {where_sql} AND mm.embedding IS NOT NULL
                        ORDER BY mm.embedding <=> $1::vector
                        LIMIT {int(limit) * 4}
                    ),
                    bm AS (
                        SELECT mm.id AS page_id,
                               ROW_NUMBER() OVER (ORDER BY {bm25.order_by}) AS rnk
                        FROM {mm_table} mm
                        WHERE {where_sql} {bm25.match_filter}
                        ORDER BY {bm25.order_by}
                        LIMIT {int(limit) * 4}
                    ),
                    fused AS (
                        SELECT COALESCE(vec.page_id, bm.page_id) AS page_id,
                               ({_PAGE_RRF_NORM} / 2) * (COALESCE(1.0 / ({_PAGE_RRF_K} + vec.rnk), 0)
                                                            + COALESCE(1.0 / ({_PAGE_RRF_K} + bm.rnk), 0)) AS score
                        FROM vec FULL OUTER JOIN bm ON vec.page_id = bm.page_id
                    )
                    SELECT page_id, score FROM fused ORDER BY score DESC LIMIT {int(limit)}
                    """,
                    emb_str,
                    bank_id,
                    bm25_text,
                    *extra_params,
                )
            else:
                where_parts, extra_params, _ = _page_filter_clauses(
                    bank_id_param_idx=1,
                    next_idx=3,
                    tags=tags,
                    tags_match=tags_match,
                    tag_groups=tag_groups,
                    table_alias="mm.",
                )
                bm25 = page_bm25_arm(
                    cfg.text_search_extension,
                    table_alias="mm",
                    text_param="$2",
                    pg_search_function_schema=cfg.text_search_extension_pg_search_function_schema,
                    pg_search_tokenizer=cfg.text_search_extension_pg_search_tokenizer,
                    max_query_terms=cfg.bm25_max_query_terms,
                    backend_type=backend_type,
                )
                where_sql = " AND ".join(where_parts)
                rows = await conn.fetch(
                    f"""
                    SELECT mm.id AS page_id,
                           {_PAGE_RRF_NORM} / ({_PAGE_RRF_K} + ROW_NUMBER() OVER (ORDER BY {bm25.order_by})) AS score
                    FROM {mm_table} mm
                    WHERE {where_sql} {bm25.match_filter}
                    ORDER BY {bm25.order_by}
                    LIMIT {int(limit)}
                    """,
                    bank_id,
                    bm25_text,
                    *extra_params,
                )
            return [PageMatch(page_id=str(r["page_id"]), score=float(r["score"])) for r in rows]

    async def search_pages_semantic(
        self,
        bank_id: str,
        *,
        embedding: list[float],
        limit: int,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
        exclude_ids: list[str] | None = None,
    ) -> list[PageMatch]:
        if limit <= 0:
            return []
        async with self._with_conn(None) as conn:
            mm_table = fq_ident(self._schema(), "mental_models")
            where_parts, extra_params, next_cur = _page_filter_clauses(
                bank_id_param_idx=2,
                next_idx=3,
                tags=tags,
                tags_match=tags_match,
                tag_groups=tag_groups,
            )
            if exclude_ids:
                extra_params.append(list(exclude_ids))
                where_parts.append(f"id != ALL(${next_cur}::text[])")
            emb_str = embedding_to_pgvector(embedding)
            rows = await conn.fetch(
                f"""
                SELECT id AS page_id, GREATEST(0.0, 1.0 - (embedding <=> $1::vector)) AS score
                FROM {mm_table}
                WHERE {' AND '.join(where_parts)} AND embedding IS NOT NULL
                ORDER BY embedding <=> $1::vector
                LIMIT {int(limit)}
                """,
                emb_str,
                bank_id,
                *extra_params,
            )
            return [PageMatch(page_id=str(r["page_id"]), score=float(r["score"])) for r in rows]

    async def list_pages(self, bank_id: str) -> list[PageRef]:
        async with self._with_conn(None) as conn:
            mm_table = fq_ident(self._schema(), "mental_models")
            rows = await conn.fetch(
                f"SELECT id AS page_id, last_refreshed_at AS updated_at FROM {mm_table} WHERE bank_id = $1",
                bank_id,
            )
            return [PageRef(page_id=str(r["page_id"]), updated_at=r["updated_at"]) for r in rows]

    # ------------------------------------------------------------------ document & chunk bodies

    async def put_document(
        self,
        *,
        bank_id: str,
        document_id: str,
        content_hash: str,
        original_text: str | None,
        chunk_texts: list[str],
        tags: list[str] | None = None,
        metadata: dict | None = None,
        file_bytes: bytes | None = None,
        file_content_type: str = "",
        file_original_name: str = "",
        expect_content_hash: str | None = None,
        keep_chunk_text: bool = True,
    ) -> None:
        del file_bytes  # Stored via FileStorage separately when configured
        async with self._with_conn(None) as conn:
            fq_table, route = await self._fq_and_route(bank_id, conn=conn)
            ops = self._ops_for(None, fq_table, route)
            docs_table = fq_table("documents")
            chunks_table = fq_table("chunks")
            retain_params, _, file_storage_key = parse_document_metadata(metadata)
            stored_body = original_text if keep_chunk_text else None

            async with conn.transaction():
                existing = await conn.fetchrow(
                    f"SELECT content_hash, file_storage_key, file_original_name, file_content_type, created_at "
                    f"FROM {docs_table} WHERE id = $1 AND bank_id = $2 FOR UPDATE",
                    document_id,
                    bank_id,
                )
                if expect_content_hash is not None:
                    actual = (existing["content_hash"] or "") if existing else ""
                    if actual != expect_content_hash:
                        raise StoreWriteConflict(
                            f"Concurrent document write conflict for ({bank_id!r}, {document_id!r})"
                        )

                prior_chunk_rows = await conn.fetch(
                    f"SELECT chunk_index, content_hash FROM {chunks_table} "
                    "WHERE bank_id = $1 AND document_id = $2",
                    bank_id,
                    document_id,
                )
                prior_hashes = {int(r["chunk_index"]): r["content_hash"] for r in prior_chunk_rows}

                await conn.execute(
                    f"""
                    INSERT INTO {docs_table}
                        (id, bank_id, original_text, content_hash, retain_params, tags,
                         file_storage_key, file_original_name, file_content_type, created_at, updated_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, COALESCE($10, NOW()), NOW())
                    ON CONFLICT (id, bank_id) DO UPDATE
                    SET original_text = EXCLUDED.original_text,
                        content_hash = EXCLUDED.content_hash,
                        retain_params = EXCLUDED.retain_params,
                        tags = EXCLUDED.tags,
                        file_storage_key = COALESCE(EXCLUDED.file_storage_key, {docs_table}.file_storage_key),
                        file_original_name = CASE
                            WHEN EXCLUDED.file_original_name = '' THEN {docs_table}.file_original_name
                            ELSE EXCLUDED.file_original_name
                        END,
                        file_content_type = CASE
                            WHEN EXCLUDED.file_content_type = '' THEN {docs_table}.file_content_type
                            ELSE EXCLUDED.file_content_type
                        END,
                        updated_at = NOW()
                    """,
                    document_id,
                    bank_id,
                    stored_body,
                    content_hash,
                    json.dumps(retain_params) if retain_params else None,
                    list(tags or []),
                    file_storage_key,
                    file_original_name or None,
                    file_content_type or None,
                    existing["created_at"] if existing else None,
                )

                # Upsert chunks rather than deleting all prior chunks upfront: chunks.chunk_id
                # carries memory_units_chunk_fkey (ON DELETE CASCADE), so deleting live chunks
                # before upsert would wipe existing facts on delta/append/sub-batch writes.
                trailing_rows = await conn.fetch(
                    f"SELECT chunk_id FROM {chunks_table} "
                    "WHERE bank_id = $1 AND document_id = $2 AND chunk_index >= $3",
                    bank_id,
                    document_id,
                    len(chunk_texts),
                )
                if trailing_rows:
                    await _delete_units_for_chunks(
                        conn,
                        ops,
                        fq_table,
                        bank_id,
                        [r["chunk_id"] for r in trailing_rows],
                        delete_chunks=True,
                    )
                if chunk_texts:
                    indices = list(range(len(chunk_texts)))
                    c_ids = [build_chunk_id(bank_id, document_id, idx) for idx in indices]
                    stored_texts = [t if keep_chunk_text else "" for t in chunk_texts]
                    c_hashes = [
                        (
                            prior_hashes.get(idx) or hashlib.sha256(b"").hexdigest()
                            if t == "" and idx in prior_hashes
                            else hashlib.sha256(t.encode("utf-8")).hexdigest()
                        )
                        for idx, t in enumerate(chunk_texts)
                    ]
                    await conn.execute(
                        f"""
                        INSERT INTO {chunks_table}
                            (chunk_id, document_id, bank_id, chunk_index, chunk_text, content_hash)
                        SELECT u.chunk_id, $2, $1, u.chunk_index, u.chunk_text, u.content_hash
                        FROM unnest($3::text[], $4::int[], $5::text[], $6::text[])
                            AS u(chunk_id, chunk_index, chunk_text, content_hash)
                        ON CONFLICT (chunk_id) DO UPDATE
                        SET chunk_index = EXCLUDED.chunk_index,
                            chunk_text = EXCLUDED.chunk_text,
                            content_hash = EXCLUDED.content_hash
                        """,
                        bank_id,
                        document_id,
                        c_ids,
                        indices,
                        stored_texts,
                        c_hashes,
                    )

    async def document_content_hash(self, *, bank_id: str, document_id: str) -> str | None:
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            return await conn.fetchval(
                f"SELECT content_hash FROM {fq_table('documents')} WHERE id = $1 AND bank_id = $2",
                document_id,
                bank_id,
            )

    async def get_document_record(self, *, bank_id: str, document_id: str, include_text: bool = False) -> dict | None:
        records = await self.get_document_records(bank_id=bank_id, document_ids=[document_id])
        rec = records.get(document_id)
        if rec is None or not include_text:
            return rec
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            rec["original_text"] = await conn.fetchval(
                f"SELECT original_text FROM {fq_table('documents')} WHERE id = $1 AND bank_id = $2",
                document_id,
                bank_id,
            )
            return rec

    async def get_document_records(self, *, bank_id: str, document_ids: list[str]) -> dict[str, dict]:
        if not document_ids:
            return {}
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            rows = await conn.fetch(
                f"""
                SELECT id, content_hash, retain_params, tags,
                       file_storage_key, file_original_name, file_content_type,
                       created_at, updated_at
                FROM {fq_table('documents')}
                WHERE bank_id = $1 AND id = ANY($2::text[])
                """,
                bank_id,
                list(dict.fromkeys(document_ids)),
            )
            out: dict[str, dict] = {}
            for row in rows:
                out[row["id"]] = {
                    "id": row["id"],
                    "content_hash": row["content_hash"] or "",
                    "tags": list(row["tags"] or []),
                    "retain_params": row["retain_params"],
                    "metadata": encode_document_metadata(
                        row["retain_params"],
                        file_storage_key=row["file_storage_key"],
                    ),
                    "file_storage_key": row["file_storage_key"],
                    "file_original_name": row["file_original_name"],
                    "file_content_type": row["file_content_type"],
                    "created_at": row["created_at"],
                    "updated_at": row["updated_at"],
                }
            return out

    async def list_documents(
        self,
        *,
        bank_id: str,
        search_query: str | None = None,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any_strict",
        tag_groups: list[TagGroup] | None = None,
        time_field: str | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> dict:
        backend = await self._ensure_core_backend()
        fq_table = await self._resolve_fq_table_for_backend(backend, bank_id)
        return await _pg_sharded.documents.list_documents(
            backend=backend,
            fq_table=fq_table,
            bank_id=bank_id,
            search_query=search_query,
            tags=tags,
            tags_match=tags_match,
            tag_groups=tag_groups,
            time_field=time_field,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            offset=offset,
        )

    async def count_documents(self, *, bank_id: str) -> int:
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            return await _pg_sharded.engine_curation.count_bank_documents(
                conn=conn, fq_table=fq_table, bank_id=bank_id
            )

    async def get_entity_graph(
        self,
        *,
        bank_id: str,
        limit: int = 1000,
        min_count: int = 1,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
    ) -> dict:
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            return await _pg_sharded.engine_curation.entity_graph(
                conn=conn,
                fq_table=fq_table,
                bank_id=bank_id,
                limit=limit,
                min_count=min_count,
                tags=tags,
                tags_match=tags_match,
                tag_groups=tag_groups,
            )

    async def get_chunk_text(self, *, bank_id: str, document_id: str, chunk_index: int) -> str | None:
        results = await self.get_chunk_texts(bank_id=bank_id, refs=[(document_id, chunk_index)])
        return results[0]

    async def get_chunk_texts(self, *, bank_id: str, refs: list[tuple[str, int]]) -> list[str | None]:
        if not refs:
            return []
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            doc_ids = list({d for d, _ in refs})
            rows = await conn.fetch(
                f"SELECT document_id, chunk_index, chunk_text FROM {fq_table('chunks')} "
                "WHERE bank_id = $1 AND document_id = ANY($2::text[])",
                bank_id,
                doc_ids,
            )
            by_key = {(r["document_id"], int(r["chunk_index"])): r["chunk_text"] for r in rows}
            return [by_key.get((d, int(idx))) for d, idx in refs]

    async def list_chunk_texts(self, *, bank_id: str, document_id: str) -> list[str] | None:
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            exists = await conn.fetchval(
                f"SELECT EXISTS (SELECT 1 FROM {fq_table('documents')} WHERE id = $1 AND bank_id = $2)",
                document_id,
                bank_id,
            )
            if not exists:
                return None
            rows = await conn.fetch(
                f"SELECT chunk_text FROM {fq_table('chunks')} "
                "WHERE bank_id = $1 AND document_id = $2 ORDER BY chunk_index",
                bank_id,
                document_id,
            )
            return [r["chunk_text"] or "" for r in rows]

    async def set_document_tags(self, *, bank_id: str, document_id: str, tags: list[str]) -> None:
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            await _pg_sharded.documents.update_document_tags(
                conn=conn, fq_table=fq_table, bank_id=bank_id, document_id=document_id, tags=list(tags)
            )

    async def set_document_observation_scopes(
        self, *, bank_id: str, document_id: str, observation_scopes: list | str
    ) -> None:
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            await _pg_sharded.documents.update_document_tags(
                conn=conn,
                fq_table=fq_table,
                bank_id=bank_id,
                document_id=document_id,
                tags=None,
                observation_scopes=observation_scopes,
            )

    async def set_document_file(
        self,
        *,
        bank_id: str,
        document_id: str,
        storage_key: str,
        original_name: str,
        content_type: str,
    ) -> bool:
        backend = await self._ensure_core_backend()
        fq_table = await self._resolve_fq_table_for_backend(backend, bank_id)
        return await _pg_sharded.documents.record_document_file(
            backend=backend,
            fq_table=fq_table,
            bank_id=bank_id,
            document_id=document_id,
            storage_key=storage_key,
            original_name=original_name,
            content_type=content_type,
        )

    async def delete_document_record(self, *, bank_id: str, document_id: str) -> None:
        async with self._with_conn(None) as conn:
            fq_table, _ = await self._fq_and_route(bank_id, conn=conn)
            await conn.execute(
                f"DELETE FROM {fq_table('documents')} WHERE id = $1 AND bank_id = $2",
                document_id,
                bank_id,
            )

    # ------------------------------------------------------------------ mixed-bank & worker gauges

    async def count_memories_many(
        self, *, bank_ids: list[str], strong: bool = False
    ) -> dict[str, dict[str, int]]:
        del strong
        if not bank_ids:
            return {}
        tenant_schema = self._schema()
        async with self._with_conn(None) as conn:
            async with self._acquire_route_conn(conn) as rconn:
                routes = await self._route_store.get_routes_many(rconn, tenant_schema, bank_ids)
            out: dict[str, dict[str, int]] = {}
            for bid in bank_ids:
                route = routes.get(bid)
                if not (route and route.is_sharded):
                    continue
                fq_table = make_table_resolver(tenant_schema, route.table_prefix)
                counts = await _pg_sharded.reads.count_memories(conn=conn, fq_table=fq_table, bank_id=bid)
                if counts:
                    out[bid] = counts
            return out

    async def last_write_at_many(self, *, bank_ids: list[str]) -> dict[str, datetime]:
        if not bank_ids:
            return {}
        tenant_schema = self._schema()
        batch_size = 50
        async with self._with_conn(None) as conn:
            async with self._acquire_route_conn(conn) as rconn:
                routes = await self._route_store.get_routes_many(rconn, tenant_schema, bank_ids)
            sharded_targets: list[tuple[str, str, str]] = []
            for bid in dict.fromkeys(bank_ids):
                route = routes.get(bid)
                if not (route and route.is_sharded):
                    continue
                fq_table = make_table_resolver(tenant_schema, route.table_prefix)
                sharded_targets.append((bid, fq_table("memory_units"), fq_table("documents")))

            out: dict[str, datetime] = {}
            for start in range(0, len(sharded_targets), batch_size):
                batch = sharded_targets[start : start + batch_size]
                selects: list[str] = []
                params: list[Any] = []
                for bid, mu_table, docs_table in batch:
                    param_idx = len(params) + 1
                    params.append(bid)
                    selects.append(
                        f"SELECT ${param_idx}::text AS bank_id, "
                        f"GREATEST("
                        f"(SELECT MAX(updated_at) FROM {mu_table} WHERE bank_id = ${param_idx}), "
                        f"(SELECT MAX(updated_at) FROM {docs_table} WHERE bank_id = ${param_idx})"
                        f") AS ts"
                    )
                rows = await conn.fetch(
                    f"SELECT bank_id, ts FROM ({' UNION ALL '.join(selects)}) sub WHERE ts IS NOT NULL",
                    *params,
                )
                for row in rows:
                    out[str(row["bank_id"])] = row["ts"]
            return out

    async def last_document_at_many(self, *, bank_ids: list[str]) -> dict[str, datetime]:
        if not bank_ids:
            return {}
        tenant_schema = self._schema()
        async with self._with_conn(None) as conn:
            async with self._acquire_route_conn(conn) as rconn:
                routes = await self._route_store.get_routes_many(rconn, tenant_schema, bank_ids)
            out: dict[str, datetime] = {}
            for bid in bank_ids:
                route = routes.get(bid)
                if not (route and route.is_sharded):
                    continue
                fq_table = make_table_resolver(tenant_schema, route.table_prefix)
                doc_at = await conn.fetchval(
                    f"SELECT MAX(created_at) FROM {fq_table('documents')} WHERE bank_id = $1", bid
                )
                if doc_at is not None:
                    out[bid] = doc_at
            return out

    async def list_banks_by_write(self, *, limit: int = 100, page_token: str = "") -> BankWritePage:
        if limit <= 0:
            return BankWritePage()
        tenant_schema = self._schema()
        async with self._with_conn(None) as conn:
            async with self._acquire_route_conn(conn) as rconn:
                sharded_routes = await self._route_store.list_sharded_routes(rconn, tenant_schema=tenant_schema)
            if not sharded_routes:
                return BankWritePage()
            sharded_ids = {r.bank_id for r in sharded_routes}
            base_fq = make_table_resolver(tenant_schema, None)
            all_bank_rows = await conn.fetch(f"SELECT bank_id, created_at FROM {base_fq('banks')}")
            # Per bank_utils.list_banks_page contract, return empty on mixed tenants so caller falls back to _ranked().
            if not all_bank_rows or any(row["bank_id"] not in sharded_ids for row in all_bank_rows):
                return BankWritePage()
            times = await self.last_write_at_many(bank_ids=list(sharded_ids))
            entries: list[BankWriteTime] = []
            for row in all_bank_rows:
                bid = str(row["bank_id"])
                ts = times.get(bid) or row["created_at"]
                if ts is not None:
                    entries.append(BankWriteTime(bank_id=bid, last_write_at=ts))
            ordered = sorted(
                entries,
                key=lambda item: (item.last_write_at, item.bank_id),
                reverse=True,
            )
            cursor = _decode_write_cursor(page_token)
            if cursor is not None:
                c_ts, c_bank = cursor
                ordered = [it for it in ordered if (it.last_write_at, it.bank_id) < (c_ts, c_bank)]
            page = ordered[:limit]
            next_token = _encode_write_cursor(page[-1].last_write_at, page[-1].bank_id) if len(ordered) > limit else ""
            return BankWritePage(banks=page, next_page_token=next_token)

    async def count_consolidation_backlog(
        self,
        *,
        conn,
        schema: str,
        per_bank: bool,
        bank_ids: Callable[[], Awaitable[list[str]]] | None = None,
    ) -> dict[str | None, int]:
        del bank_ids
        async with self._with_conn(conn) as c:
            counts = await _pg_sharded.admin.count_consolidation_backlog(conn=c, schema=schema, per_bank=per_bank)
            async with self._acquire_route_conn(c) as rconn:
                sharded_routes = await self._route_store.list_sharded_routes(rconn, tenant_schema=schema)
            for route in sharded_routes:
                fq_table = make_table_resolver(schema, route.table_prefix)
                cnt = int(
                    await c.fetchval(
                        f"SELECT COUNT(*) FROM {fq_table('memory_units')} "
                        "WHERE bank_id = $1 AND consolidated_at IS NULL AND consolidation_failed_at IS NULL "
                        "AND fact_type IN ('experience', 'world')",
                        route.bank_id,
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
        conn,
        schema: str,
        per_bank: bool,
        bank_ids: Callable[[], Awaitable[list[str]]] | None = None,
    ) -> dict[str | None, int]:
        del bank_ids
        async with self._with_conn(conn) as c:
            counts = await _pg_sharded.admin.count_consolidation_failed(conn=c, schema=schema, per_bank=per_bank)
            async with self._acquire_route_conn(c) as rconn:
                sharded_routes = await self._route_store.list_sharded_routes(rconn, tenant_schema=schema)
            for route in sharded_routes:
                fq_table = make_table_resolver(schema, route.table_prefix)
                cnt = int(
                    await c.fetchval(
                        f"SELECT COUNT(*) FROM {fq_table('memory_units')} "
                        "WHERE bank_id = $1 AND consolidation_failed_at IS NOT NULL "
                        "AND fact_type IN ('experience', 'world')",
                        route.bank_id,
                    )
                    or 0
                )
                if cnt:
                    key: str | None = route.bank_id if per_bank else None
                    counts[key] = counts.get(key, 0) + cnt
            return counts

    # ------------------------------------------------------------------ reads, consolidation & scans

    async def _hydrate_sharded_edges(
        self, conn: Any, fq_table: Callable[[str], str], bank_id: str, memories: list[StoredMemory]
    ) -> None:
        if not memories:
            return
        unit_ids = [m.unit_id for m in memories]
        ent_map = await _pg_sharded.graph.entities_for_units(
            conn=conn, fq_table=fq_table, bank_id=bank_id, unit_ids=unit_ids
        )
        causal_rows = await conn.fetch(
            f"""
            SELECT from_unit_id::text AS from_id, to_unit_id::text AS to_id, link_type
            FROM {fq_table('memory_links')}
            WHERE bank_id = $1
              AND from_unit_id = ANY($2::uuid[])
              AND link_type = ANY($3::text[])
            """,
            bank_id,
            [uuid.UUID(u) for u in unit_ids],
            list(_CAUSAL_LINK_TYPES),
        )
        causal_by_unit: dict[str, list[CausalEdgeRecord]] = {}
        for r in causal_rows:
            causal_by_unit.setdefault(r["from_id"], []).append(
                CausalEdgeRecord(target_unit_id=r["to_id"], relation_type=r["link_type"])
            )
        for mem in memories:
            mem.entity_ids = ent_map.get(mem.unit_id, [])
            mem.causal_edges = causal_by_unit.get(mem.unit_id, [])

    async def get_memories(self, *, conn, fq_table, bank_id: str, unit_ids: list[str]) -> list[StoredMemory]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            items = await _pg_sharded.reads.get_memories(conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids)
            if route and route.is_sharded:
                await self._hydrate_sharded_edges(c, resolved_fq, bank_id, items)
            return items

    async def scan_memories(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        fact_types: list[str] | None = None,
        limit: int = 100,
        page_token: str = "",
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
        document_id: str | None = None,
        metadata_equals: dict[str, str] | None = None,
        skip: int = 0,
        include_edges: bool = False,
    ) -> ScanPage:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            page = await _pg_sharded.reads.scan_memories(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                fact_types=fact_types,
                limit=limit,
                page_token=page_token,
                tags=tags,
                tags_match=tags_match,
                tag_groups=tag_groups,
                document_id=document_id,
                metadata_equals=metadata_equals,
                skip=skip,
                include_edges=include_edges,
            )
            if include_edges and route and route.is_sharded and page.memories:
                await self._hydrate_sharded_edges(c, resolved_fq, bank_id, page.memories)
            return page

    async def count_memories(self, *, conn, fq_table, bank_id: str) -> dict[str, int]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.count_memories(conn=c, fq_table=resolved_fq, bank_id=bank_id)

    async def list_tags(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        pattern: str | None = None,
        limit: int = 100,
        offset: int = 0,
        tag_groups: list[TagGroup] | None = None,
    ) -> dict[str, Any]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.list_tags(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                pattern=pattern,
                limit=limit,
                offset=offset,
                tag_groups=tag_groups,
            )

    async def find_unconsolidated(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        fact_types: list[str],
        limit: int,
        scope_tags: list[str] | None = None,
    ) -> list[StoredMemory]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.find_unconsolidated(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                fact_types=list(fact_types),
                limit=limit,
                scope_tags=scope_tags,
            )

    async def count_unconsolidated(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        fact_types: list[str],
        scopes: list[list[str] | None],
        limit: int,
    ) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.count_unconsolidated(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, fact_types=fact_types, scopes=scopes, limit=limit
            )

    async def mark_consolidated(
        self, *, conn, fq_table, bank_id: str, unit_ids: list[str], when: datetime | None, failed: bool = False
    ) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.reads.mark_consolidated(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids, when=when, failed=failed
            )

    async def any_memory_updated_since(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        since: datetime,
        fact_types: list[str] | None = None,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
    ) -> bool:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.any_memory_updated_since(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                since=since,
                fact_types=fact_types,
                tags=tags,
                tags_match=tags_match,
                tag_groups=tag_groups,
            )

    async def any_memory_updated_since_batch(
        self, *, conn, fq_table, bank_id: str, scopes: list[MemoryScopeWatermark]
    ) -> dict[str, bool]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.any_memory_updated_since_batch(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, scopes=scopes
            )

    async def newest_memory_updated_at(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        until: datetime,
        since: datetime | None = None,
        fact_types: list[str] | None = None,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
    ) -> datetime | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.newest_memory_updated_at(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                until=until,
                since=since,
                fact_types=fact_types,
                tags=tags,
                tags_match=tags_match,
                tag_groups=tag_groups,
            )

    async def memories_updated_between(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        until: datetime,
        since: datetime,
        limit: int,
        fact_types: list[str] | None = None,
        tags: list[str] | None = None,
        tags_match: TagsMatch = "any",
        tag_groups: list | None = None,
    ) -> list[StoredMemory] | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.memories_updated_between(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                until=until,
                since=since,
                limit=limit,
                fact_types=fact_types,
                tags=tags,
                tags_match=tags_match,
                tag_groups=tag_groups,
            )

    async def latest_memory_write_at(self, *, conn, fq_table, bank_id: str) -> datetime | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.latest_memory_write_at(conn=c, fq_table=resolved_fq, bank_id=bank_id)

    async def live_memory_ids(self, *, conn, fq_table, bank_id: str, unit_ids: list[Any]) -> set[str]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.reads.live_memory_ids(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def consolidation_freshness(self, *, conn, fq_table, bank_id: str) -> dict[str, Any]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.counts.consolidation_freshness(conn=c, fq_table=resolved_fq, bank_id=bank_id)

    async def has_pending_consolidation(self, *, conn, fq_table, bank_id: str) -> bool:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.counts.has_pending_consolidation(conn=c, fq_table=resolved_fq, bank_id=bank_id)

    async def document_memory_counts(self, *, conn, fq_table, bank_id: str, document_ids: list[str]) -> dict[str, int]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.counts.document_memory_counts(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_ids=document_ids
            )

    async def link_counts(self, *, conn, fq_table, bank_id: str) -> dict[str, int]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.counts.link_counts(conn=c, fq_table=resolved_fq, bank_id=bank_id)

    async def memories_timeseries(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        time_field: str,
        trunc: str,
        since: datetime,
        tag_groups: list[TagGroup] | None = None,
    ) -> list[dict[str, Any]]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.counts.memories_timeseries(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                time_field=time_field,
                trunc=trunc,
                since=since,
                tag_groups=tag_groups,
            )

    async def observation_scope_counts(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        limit: int = 100,
        offset: int = 0,
        tag_groups: list[TagGroup] | None = None,
    ) -> dict[str, Any]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.counts.observation_scope_counts(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, limit=limit, offset=offset, tag_groups=tag_groups
            )

    async def observations_for_sources(self, *, conn, ops, fq_table, bank_id: str, unit_ids: list[str]) -> list[StoredMemory]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.writes.observations_for_sources(
                conn=c, ops=self._ops_for(ops, resolved_fq, route), fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def delete_stale_observations(self, *, conn, ops, fq_table, bank_id: str, fact_ids: list) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.writes.delete_stale_observations(
                conn=c, ops=self._ops_for(ops, resolved_fq, route), fq_table=resolved_fq, bank_id=bank_id, fact_ids=fact_ids
            )

    async def list_memory_units(
        self,
        *,
        conn,
        ops,
        fq_table,
        bank_id: str,
        **kwargs,
    ) -> dict[str, Any]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.curation.list_memory_units(
                conn=c, ops=self._ops_for(ops, resolved_fq, route), fq_table=resolved_fq, bank_id=bank_id, **kwargs
            )

    async def get_memory_unit(self, *, conn, ops, fq_table, bank_id: str, unit_id: str) -> dict[str, Any] | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.curation.get_memory_unit(
                conn=c, ops=self._ops_for(ops, resolved_fq, route), fq_table=resolved_fq, bank_id=bank_id, unit_id=unit_id
            )

    async def get_archived_memory(self, *, conn, fq_table, bank_id: str, unit_id: str) -> StoredMemory | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.writes.get_archived_memory(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_id=unit_id
            )

    async def invalidate_memory(self, *, conn, fq_table, bank_id: str, unit_id: str, reason: str | None) -> bool:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.writes.invalidate_memory(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_id=unit_id, reason=reason
            )

    async def set_invalidation_reason(self, *, conn, fq_table, bank_id: str, unit_id: str, reason: str | None) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.writes.set_invalidation_reason(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_id=unit_id, reason=reason
            )

    async def restore_memory(self, *, conn, fq_table, bank_id: str, unit_id: str) -> StoredMemory | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.writes.restore_memory(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_id=unit_id
            )

    async def set_memory_embedding(self, *, conn, fq_table, bank_id: str, unit_id: str, embedding) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.writes.set_memory_embedding(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                unit_id=unit_id,
                embedding=embedding_to_pgvector(embedding) if not isinstance(embedding, str) else embedding,
            )

    async def clear_unit_entities(self, *, conn, fq_table, bank_id: str, unit_id: str) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.writes.clear_unit_entities(conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_id=unit_id)

    async def list_entities(self, *, conn, fq_table, bank_id: str, **kwargs) -> dict[str, Any]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.curation.list_entities(conn=c, fq_table=resolved_fq, bank_id=bank_id, **kwargs)

    async def graph_units(self, *, conn, fq_table, bank_id: str, **kwargs) -> list[dict[str, Any]]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.graph.graph_units(conn=c, fq_table=resolved_fq, bank_id=bank_id, **kwargs)

    async def graph_entity_rows(self, *, conn, fq_table, bank_id: str, unit_ids: list[str]) -> list[dict[str, Any]]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.graph.graph_entity_rows(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def graph_direct_links(self, *, conn, fq_table, bank_id: str, unit_ids: list[str]) -> list[dict[str, Any]]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.graph.graph_direct_links(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def entity_memory_counts(self, *, conn, fq_table, bank_id: str, **kwargs) -> dict[str, int]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.graph.entity_memory_counts(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, **kwargs
            )

    async def entities_for_units(self, *, conn, fq_table, bank_id: str, unit_ids: list[str]) -> dict[str, list[str]]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.graph.entities_for_units(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def entity_map_for_units(
        self, *, conn, fq_table, bank_id: str, unit_ids: list[str]
    ) -> dict[str, list[dict[str, str]]]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.graph.entity_map_for_units(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def resolve_entity_names(self, *, conn, fq_table, bank_id: str, entity_ids: list[str]) -> dict[str, str]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.graph.resolve_entity_names(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, entity_ids=entity_ids
            )

    async def record_unit_entities(
        self,
        *,
        conn,
        ops,
        fq_table,
        bank_id: str | None = None,
        unit_ids: list[Any],
        entity_ids: list[Any],
    ) -> None:
        async with self._with_conn(conn) as c:
            if bank_id is not None:
                resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
                active_ops = self._ops_for(ops, resolved_fq, route)
            else:
                resolved_fq = fq_table or self._base_fq_table()
                active_ops = ops if ops is not None else create_data_access_ops("postgresql")
            await active_ops.bulk_insert_unit_entities(c, resolved_fq("unit_entities"), unit_ids, entity_ids)

    async def enqueue_relink_victims(
        self, *, conn, fq_table, bank_id: str, affected_unit_ids: list, include_affected_units: bool = False
    ) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.graph.enqueue_relink_victims(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                affected_unit_ids=affected_unit_ids,
                include_affected_units=include_affected_units,
            )

    async def relink_pass(
        self, *, backend, fq_table, bank_id: str, config, deadline: float | None = None
    ) -> RelinkPassResult:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        async with acquire_with_retry(active_backend) as c:
            route = await self._resolve_route(bank_id, conn=c)
        return await _pg_sharded.graph.relink_pass(
            backend=self._backend_proxy_for(active_backend, resolved_fq, route),
            fq_table=resolved_fq,
            bank_id=bank_id,
            config=config,
            deadline=deadline,
        )

    async def enqueue_entity_prune_candidates(self, *, conn, fq_table, bank_id: str, affected_unit_ids: list) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.graph.enqueue_entity_prune_candidates(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, affected_unit_ids=affected_unit_ids
            )

    async def entity_prune_pass(
        self, *, backend, fq_table, bank_id: str, deadline: float | None = None
    ) -> EntityPrunePassResult:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        async with acquire_with_retry(active_backend) as c:
            route = await self._resolve_route(bank_id, conn=c)
        return await _pg_sharded.graph.entity_prune_pass(
            backend=self._backend_proxy_for(active_backend, resolved_fq, route),
            fq_table=resolved_fq,
            bank_id=bank_id,
            deadline=deadline,
        )

    # ------------------------------------------------------------------ documents, chunks & curation

    async def record_document_file(
        self,
        *,
        backend,
        fq_table,
        bank_id: str,
        document_id: str,
        storage_key: str,
        original_name: str,
        content_type: str,
    ) -> bool:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        return await _pg_sharded.documents.record_document_file(
            backend=active_backend,
            fq_table=resolved_fq,
            bank_id=bank_id,
            document_id=document_id,
            storage_key=storage_key,
            original_name=original_name,
            content_type=content_type,
        )

    async def memory_attachment_refs(self, *, conn, fq_table, bank_id: str, unit_ids: list[str]) -> dict[str, AttachmentRef]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.memory_attachment_refs(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def recall_observation_chunk_ids(
        self,
        *,
        backend,
        ops,
        fq_table,
        bank_id: str,
        observation_ids: list[uuid.UUID],
        carried_sources: Mapping[str, list[str] | None],
    ) -> ObservationChunkIds:
        del fq_table, carried_sources
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        async with acquire_with_retry(active_backend) as c:
            route = await self._resolve_route(bank_id, conn=c)
        return await _pg_sharded.documents.recall_observation_chunk_ids(
            backend=active_backend,
            ops=self._ops_for(ops, resolved_fq, route),
            fq_table=resolved_fq,
            observation_ids=observation_ids,
        )

    async def recall_chunks(self, *, backend, fq_table, bank_id: str, chunk_ids: list[str]) -> dict[str, Any]:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        return await _pg_sharded.documents.recall_chunks(
            backend=active_backend, fq_table=resolved_fq, chunk_ids=chunk_ids
        )

    async def recall_observation_sources(
        self, *, conn, fq_table, bank_id: str, observation_ids: list[uuid.UUID]
    ) -> dict[str, Any]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.recall_observation_sources(
                conn=c, fq_table=resolved_fq, observation_ids=observation_ids
            )

    async def recall_source_facts(self, *, conn, fq_table, bank_id: str, unit_ids: list[str]) -> dict[str, StoredMemory]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.recall_source_facts(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def get_document_with_counts(
        self, *, conn, ops, fq_table, bank_id: str, document_id: str
    ) -> Mapping[str, Any] | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.get_document_with_counts(
                conn=c,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_id=document_id,
            )

    async def document_source_units(self, *, conn, fq_table, bank_id: str, document_id: str) -> DocumentSourceUnits:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.document_source_units(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
            )

    async def delete_document_rows(
        self, *, conn, ops, fq_table, bank_id: str, document_id: str, unit_ids: list[str]
    ) -> DeletedDocument:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.delete_document_rows(
                conn=c,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_id=document_id,
                unit_ids=unit_ids,
            )

    async def current_document_tags(
        self, *, conn, fq_table, bank_id: str, document_id: str, for_update: bool = False
    ) -> DocumentTags:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.current_document_tags(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id, for_update=for_update
            )

    async def existing_documents_tags(
        self, *, conn, fq_table, bank_id: str, document_ids: list[str]
    ) -> dict[str, list[str] | None]:
        return dict(await self.documents_tags(conn=conn, fq_table=fq_table, bank_id=bank_id, document_ids=document_ids))

    async def documents_tags(self, *, conn, fq_table, bank_id: str, document_ids: list[str]) -> dict[str, list[str]]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.documents_tags(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_ids=document_ids
            )

    async def update_document_tags(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        document_id: str,
        tags: list[str] | None,
        found: bool,
        observation_scopes: list | str | None = None,
    ) -> bool:
        del fq_table, found
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.update_document_tags(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_id=document_id,
                tags=tags,
                observation_scopes=observation_scopes,
            )

    async def retag_document_memories(
        self,
        *,
        conn,
        ops,
        fq_table,
        bank_id: str,
        document_id: str,
        tags: list[str] | None,
        retagged: Callable[[list[str] | None], list[str]],
        rescoped: Callable[[Any], str | None],
    ) -> RetagResult:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.documents.retag_document_memories(
                conn=c,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_id=document_id,
                tags=tags,
                retagged=retagged,
                rescoped=rescoped,
            )

    async def list_documents_page(self, *, backend, fq_table, bank_id: str, **kwargs) -> dict:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        return await _pg_sharded.documents.list_documents(
            backend=active_backend, fq_table=resolved_fq, bank_id=bank_id, **kwargs
        )

    async def get_chunk_row(self, *, conn, fq_table, bank_id: str | None, chunk_id: str) -> Mapping[str, Any] | None:
        del fq_table
        async with self._with_conn(conn) as c:
            if bank_id is not None:
                resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
                return await _pg_sharded.documents.get_chunk_row(conn=c, fq_table=resolved_fq, chunk_id=chunk_id)
            row = await _pg_sharded.documents.get_chunk_row(conn=c, fq_table=self._base_fq_table(), chunk_id=chunk_id)
            if row is not None:
                return row
            tenant_schema = self._schema()
            async with self._acquire_route_conn(c) as rconn:
                sharded_routes = await self._route_store.list_sharded_routes(rconn, tenant_schema=tenant_schema)
            for route in sharded_routes:
                row = await _pg_sharded.documents.get_chunk_row(
                    conn=c, fq_table=make_table_resolver(tenant_schema, route.table_prefix), chunk_id=chunk_id
                )
                if row is not None:
                    return row
            return None

    async def list_document_chunks(
        self, *, backend, fq_table, bank_id: str, document_id: str, limit: int, offset: int
    ) -> dict | None:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        return await _pg_sharded.documents.list_document_chunks(
            backend=active_backend,
            fq_table=resolved_fq,
            bank_id=bank_id,
            document_id=document_id,
            limit=limit,
            offset=offset,
        )

    async def locate_memory(self, *, conn, fq_table, bank_id: str | None, unit_id: str) -> MemoryLocation | None:
        del fq_table
        async with self._with_conn(conn) as c:
            if bank_id is not None:
                resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
                return await _pg_sharded.engine_curation.locate_memory(conn=c, fq_table=resolved_fq, unit_id=unit_id)
            loc = await _pg_sharded.engine_curation.locate_memory(
                conn=c, fq_table=self._base_fq_table(), unit_id=unit_id
            )
            if loc is not None:
                return loc
            tenant_schema = self._schema()
            async with self._acquire_route_conn(c) as rconn:
                sharded_routes = await self._route_store.list_sharded_routes(rconn, tenant_schema=tenant_schema)
            for route in sharded_routes:
                loc = await _pg_sharded.engine_curation.locate_memory(
                    conn=c, fq_table=make_table_resolver(tenant_schema, route.table_prefix), unit_id=unit_id
                )
                if loc is not None:
                    return loc
            return None

    async def locate_memories(
        self, *, conn, fq_table, bank_id: str | None, unit_ids: list[str]
    ) -> list[MemoryLocation]:
        del fq_table
        async with self._with_conn(conn) as c:
            if bank_id is not None:
                resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
                return await _pg_sharded.engine_curation.locate_memories(
                    conn=c, fq_table=resolved_fq, unit_ids=unit_ids
                )
            results = list(
                await _pg_sharded.engine_curation.locate_memories(
                    conn=c, fq_table=self._base_fq_table(), unit_ids=unit_ids
                )
            )
            seen = {loc.unit_id for loc in results}
            remaining = [uid for uid in unit_ids if uid not in seen]
            if not remaining:
                return results
            tenant_schema = self._schema()
            async with self._acquire_route_conn(c) as rconn:
                sharded_routes = await self._route_store.list_sharded_routes(rconn, tenant_schema=tenant_schema)
            for route in sharded_routes:
                if not remaining:
                    break
                hits = await _pg_sharded.engine_curation.locate_memories(
                    conn=c,
                    fq_table=make_table_resolver(tenant_schema, route.table_prefix),
                    unit_ids=remaining,
                )
                for hit in hits:
                    if hit.unit_id not in seen:
                        seen.add(hit.unit_id)
                        results.append(hit)
                remaining = [uid for uid in remaining if uid not in seen]
            return results

    async def delete_memory(self, *, conn, ops, fq_table, bank_id: str | None, unit_id: str) -> str | None:
        del fq_table
        async with self._with_conn(conn) as c:
            if bank_id is not None:
                resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
                return await _pg_sharded.engine_curation.delete_memory(
                    conn=c,
                    ops=self._ops_for(ops, resolved_fq, route),
                    fq_table=resolved_fq,
                    bank_id=bank_id,
                    unit_id=unit_id,
                )
            deleted_bank = await _pg_sharded.engine_curation.delete_memory(
                conn=c,
                ops=ops if ops is not None else create_data_access_ops("postgresql"),
                fq_table=self._base_fq_table(),
                bank_id=None,
                unit_id=unit_id,
            )
            if deleted_bank is not None:
                return deleted_bank
            tenant_schema = self._schema()
            async with self._acquire_route_conn(c) as rconn:
                sharded_routes = await self._route_store.list_sharded_routes(rconn, tenant_schema=tenant_schema)
            for route in sharded_routes:
                shard_fq = make_table_resolver(tenant_schema, route.table_prefix)
                deleted_bank = await _pg_sharded.engine_curation.delete_memory(
                    conn=c,
                    ops=self._ops_for(ops, shard_fq, route),
                    fq_table=shard_fq,
                    bank_id=route.bank_id,
                    unit_id=unit_id,
                )
                if deleted_bank is not None:
                    return deleted_bank
            return None

    async def delete_memories(self, *, conn, ops, fq_table, bank_id: str, unit_ids: list[str]) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.delete_memories(
                conn=c,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
                bank_id=bank_id,
                unit_ids=unit_ids,
            )

    async def bank_memories_of_type(self, *, conn, fq_table, bank_id: str, fact_type: str) -> TypedMemoryScope:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.bank_memories_of_type(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, fact_type=fact_type
            )

    async def delete_bank_memories_of_type(
        self, *, conn, ops, fq_table, bank_id: str, fact_type: str, unit_ids: list[str]
    ) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.engine_curation.delete_bank_memories_of_type(
                conn=c,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
                bank_id=bank_id,
                fact_type=fact_type,
                unit_ids=unit_ids,
            )

    async def count_bank_contents(self, *, conn, fq_table, bank_id: str) -> BankContentCounts:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.count_bank_contents(
                conn=c, fq_table=resolved_fq, bank_id=bank_id
            )

    async def purge_bank_rows(self, *, conn, fq_table, bank_id: str) -> list[str]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.purge_bank_rows(conn=c, fq_table=resolved_fq, bank_id=bank_id)

    async def clear_observations_and_requeue(self, *, conn, fq_table, bank_id: str) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.clear_observations_and_requeue(
                conn=c, fq_table=resolved_fq, bank_id=bank_id
            )

    async def requeue_failed_consolidation(self, *, conn, fq_table, bank_id: str) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.requeue_failed_consolidation(
                conn=c, fq_table=resolved_fq, bank_id=bank_id
            )

    async def requeue_source_memory(self, *, conn, fq_table, bank_id: str, unit_id: uuid.UUID) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.engine_curation.requeue_source_memory(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_id=unit_id
            )

    async def entity_names_by_id(self, *, conn, fq_table, bank_id: str, entity_ids: list[str]) -> list[str]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.entity_names_by_id(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, entity_ids=entity_ids
            )

    async def observation_head(self, *, conn, fq_table, bank_id: str, unit_id: uuid.UUID) -> MemoryLocation | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.observation_head(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_id=unit_id
            )

    async def source_fact_summaries(
        self, *, conn, fq_table, bank_id: str, unit_ids: list[uuid.UUID]
    ) -> list[StoredMemory]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.source_fact_summaries(
                conn=c, fq_table=resolved_fq, unit_ids=unit_ids
            )

    async def entity_graph(self, *, conn, fq_table, bank_id: str, **kwargs) -> dict:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.entity_graph(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, **kwargs
            )

    async def count_bank_documents(self, *, conn, fq_table, bank_id: str) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.count_bank_documents(
                conn=c, fq_table=resolved_fq, bank_id=bank_id
            )

    async def get_entity_detail(
        self, *, conn, fq_table, bank_id: str, entity_id: uuid.UUID, **kwargs
    ) -> dict[str, Any] | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.engine_curation.get_entity_detail(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, entity_id=entity_id, **kwargs
            )

    # ------------------------------------------------------------------ retain/SQL helpers & links

    async def read_document_base(self, *, conn, fq_table, bank_id: str, document_id: str) -> DocumentBase | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.read_document_base(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
            )

    async def document_updated_at(self, *, backend, fq_table, bank_id: str, document_id: str) -> datetime | None:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        return await _pg_sharded.retain.document_updated_at(
            pool=active_backend, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
        )

    async def recovery_chunk_hashes(
        self, *, backend, fq_table, bank_id: str, document_id: str, content_hash: str
    ) -> set[str]:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        return await _pg_sharded.retain.recovery_chunk_hashes(
            pool=active_backend,
            fq_table=resolved_fq,
            bank_id=bank_id,
            document_id=document_id,
            content_hash=content_hash,
        )

    async def lock_document_for_write(self, *, conn, ops, fq_table, bank_id: str, document_id: str) -> str | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.lock_document_for_write(
                conn=c,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_id=document_id,
            )

    async def lock_pending_document(self, *, conn, fq_table, bank_id: str, document_id: str) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.retain.lock_pending_document(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
            )

    async def lock_document_row(self, *, conn, fq_table, bank_id: str, document_id: str) -> None:
        await self.lock_document_hash(conn=conn, fq_table=fq_table, bank_id=bank_id, document_id=document_id)

    async def lock_document_hash(self, *, conn, fq_table, bank_id: str, document_id: str) -> str | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.lock_document_hash(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
            )

    async def load_document_chunks(
        self, *, backend, fq_table, bank_id: str, document_id: str, include_text: bool
    ) -> DocumentChunkState:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        return await _pg_sharded.retain.load_document_chunks(
            pool=active_backend,
            fq_table=resolved_fq,
            bank_id=bank_id,
            document_id=document_id,
            include_text=include_text,
        )

    async def load_existing_chunks(
        self, *, conn, fq_table, bank_id: str, document_id: str, chunk_indices: list[int] | None = None
    ) -> list[ExistingChunk]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.load_existing_chunks(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id, chunk_indices=chunk_indices
            )

    async def current_document_hash(self, *, backend, fq_table, bank_id: str, document_id: str) -> str | None:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        return await _pg_sharded.retain.current_document_hash(
            pool=active_backend, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
        )

    async def document_original_text(self, *, conn, fq_table, bank_id: str, document_id: str) -> str | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.document_original_text(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
            )

    async def count_document_memories(self, *, conn, fq_table, bank_id: str, document_id: str) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.count_document_memories(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
            )

    async def document_unit_ids(self, *, conn, fq_table, bank_id: str, document_id: str) -> list[str]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.document_unit_ids(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
            )

    async def delete_document_for_replace(
        self, *, conn, ops, fq_table, bank_id: str, document_id: str, outgoing_unit_ids: list[str]
    ) -> datetime | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.delete_document_for_replace(
                conn=c,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_id=document_id,
                outgoing_unit_ids=outgoing_unit_ids,
            )

    async def upsert_document_row(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        document_id: str,
        original_text: str | None,
        content_hash: str,
        retain_params: dict | None,
        document_tags: list[str] | None,
        preserved_created_at: datetime | None,
    ) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.retain.upsert_document_row(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_id=document_id,
                original_text=original_text,
                content_hash=content_hash,
                retain_params=retain_params,
                document_tags=document_tags,
                preserved_created_at=preserved_created_at,
            )

    async def relabel_document_memories(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        document_id: str,
        tags: list[str],
        metadata: dict[str, Any],
        observation_scopes: list | str | None,
        final_tags: Callable[[list[str] | None], list[str]],
    ) -> RelabelResult:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.relabel_document_memories(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_id=document_id,
                tags=tags,
                metadata=metadata,
                observation_scopes=observation_scopes,
                final_tags=final_tags,
            )

    async def memory_ids_for_chunks(self, *, conn, fq_table, bank_id: str, chunk_ids: list[str]) -> list[str]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.memory_ids_for_chunks(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, chunk_ids=chunk_ids
            )

    async def delete_chunks(self, *, conn, fq_table, bank_id: str, chunk_ids: list[str]) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.retain.delete_chunks(conn=c, fq_table=resolved_fq, bank_id=bank_id, chunk_ids=chunk_ids)

    async def upsert_chunks(
        self,
        *,
        conn,
        ops,
        fq_table,
        bank_id: str,
        document_id: str,
        chunk_ids: list[str],
        chunk_texts: list[str],
        chunk_indices: list[int],
        content_hashes: list[str],
    ) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.retain.upsert_chunks(
                conn=c,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_id=document_id,
                chunk_ids=chunk_ids,
                chunk_texts=chunk_texts,
                chunk_indices=chunk_indices,
                content_hashes=content_hashes,
            )

    async def unit_embeddings(self, *, conn, fq_table, bank_id: str, unit_ids: list[str]) -> list:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.retain.unit_embeddings(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def resolve_entities(
        self,
        *,
        entity_resolver: EntityResolverHandle,
        conn,
        bank_id: str,
        unit_ids: list[str],
        sentences: list[str],
        context: str,
        fact_dates: list,
        llm_entities: list[list[dict]],
        log_buffer: list[str] | None = None,
        entity_labels: list | None = None,
    ) -> EntityResolutionResult:
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            if not (route and route.is_sharded):
                return await self._shared_store().resolve_entities(
                    entity_resolver=entity_resolver,
                    conn=c,
                    bank_id=bank_id,
                    unit_ids=unit_ids,
                    sentences=sentences,
                    context=context,
                    fact_dates=fact_dates,
                    llm_entities=llm_entities,
                    log_buffer=log_buffer,
                    entity_labels=entity_labels,
                )
            return await _pg_sharded.links.resolve_entities_only(
                entity_resolver,
                c,
                bank_id,
                unit_ids,
                sentences,
                context,
                fact_dates,
                llm_entities,
                log_buffer,
                entity_labels=entity_labels,
                fq_table=resolved_fq,
            )

    async def compute_semantic_links_ann(
        self,
        *,
        conn,
        bank_id: str,
        unit_ids: list[str],
        embeddings: Sequence[EmbeddingLike],
        fact_types: list[str] | None = None,
        top_k: int = 50,
        threshold: float,
        log_buffer: list[str] | None = None,
    ) -> list[tuple]:
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.links.compute_semantic_links_ann(
                c,
                bank_id,
                unit_ids,
                embeddings,
                fact_types=fact_types,
                top_k=top_k,
                threshold=threshold,
                log_buffer=log_buffer,
                fq_table=resolved_fq,
            )

    async def create_temporal_links(self, *, conn, ops, bank_id: str, unit_ids: list[str]) -> int:
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.links.create_temporal_links_batch_per_fact(
                c, bank_id, unit_ids, log_buffer=[], ops=self._ops_for(ops, resolved_fq, route), fq_table=resolved_fq
            )

    async def create_semantic_links(
        self,
        *,
        conn,
        ops,
        bank_id: str,
        unit_ids: list[str],
        embeddings: Sequence[EmbeddingLike],
        threshold: float,
        pre_computed_ann_links: list[tuple] | None = None,
    ) -> int:
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.links.create_semantic_links_batch(
                c,
                bank_id,
                unit_ids,
                embeddings,
                threshold=threshold,
                log_buffer=[],
                pre_computed_ann_links=pre_computed_ann_links,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
            )

    async def create_causal_links(
        self, *, conn, ops, bank_id: str, unit_ids: list[str], causal_relations_per_fact: list
    ) -> int:
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.links.create_causal_links_batch(
                c,
                bank_id,
                unit_ids,
                causal_relations_per_fact,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
            )

    async def restore_legacy_causal_links(
        self, *, conn, ops, bank_id: str, unit_ids: list[str], causal_relations_per_fact: list
    ) -> int:
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.links.restore_legacy_causal_links_batch(
                c,
                bank_id,
                unit_ids,
                causal_relations_per_fact,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
            )

    async def insert_links(self, *, conn, ops, bank_id: str, links: list[tuple]) -> None:
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.links._bulk_insert_links(
                c, links, bank_id=bank_id, ops=self._ops_for(ops, resolved_fq, route), fq_table=resolved_fq
            )

    # ------------------------------------------------------------------ consolidation, expand, transfer

    async def lock_live_memory_ids(self, *, conn, fq_table, bank_id: str, unit_ids: list[uuid.UUID]) -> set[str]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.consolidation.lock_live_memory_ids(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def lock_consolidation_write_set(
        self, *, conn, fq_table, bank_id: str, fact_ids: list[str], observation_ids: list[str]
    ) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.consolidation.lock_consolidation_write_set(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, fact_ids=fact_ids, observation_ids=observation_ids
            )

    async def lock_observation_tags(self, *, conn, fq_table, bank_id: str, observation_id: str) -> list[str] | None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.consolidation.lock_observation_tags(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, observation_id=observation_id
            )

    async def memories_changed_since(self, *, conn, fq_table, bank_id: str, read_at: dict[str, datetime]) -> list[str]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.consolidation.memories_changed_since(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, read_at=read_at
            )

    async def count_observations_with_tags(self, *, conn, fq_table, bank_id: str, tags: list[str]) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.consolidation.count_observations_with_tags(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, tags=tags
            )

    async def insert_observation(
        self,
        *,
        conn,
        ops,
        fq_table,
        bank_id: str,
        observation_id: uuid.UUID,
        text: str,
        embedding: str | None,
        source_memory_ids: list[uuid.UUID],
        tags: list[str],
        event_date: datetime | None,
        occurred_start: datetime | None,
        occurred_end: datetime | None,
        mentioned_at: datetime | None,
        created_at: datetime,
    ) -> str:
        del fq_table, created_at
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.consolidation.insert_observation(
                conn=c,
                ops=self._ops_for(ops, resolved_fq, route),
                fq_table=resolved_fq,
                bank_id=bank_id,
                observation_id=observation_id,
                text=text,
                embedding=embedding,
                source_memory_ids=source_memory_ids,
                tags=tags,
                event_date=event_date,
                occurred_start=occurred_start,
                occurred_end=occurred_end,
                mentioned_at=mentioned_at,
            )

    async def rewrite_observation(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        observation_id: str,
        text: str,
        embedding: str | None,
        source_memory_ids: list[uuid.UUID],
        tags: list[str],
        bounds: Any,
        previous: Any,
    ) -> bool:
        del fq_table, previous
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.consolidation.rewrite_observation(
                conn=c,
                fq_table=resolved_fq,
                observation_id=observation_id,
                text=text,
                embedding=embedding,
                source_memory_ids=source_memory_ids,
                tags=tags,
                bounds=bounds,
            )

    async def fold_sources_into_observation(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        observation_id: str,
        expected_text: str,
        merged_text: str,
        source_memory_ids: list[uuid.UUID],
        bounds: Any,
        embeddings: Any,
    ) -> bool:
        del fq_table, embeddings
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.consolidation.fold_sources_into_observation(
                conn=c,
                fq_table=resolved_fq,
                observation_id=observation_id,
                expected_text=expected_text,
                merged_text=merged_text,
                source_memory_ids=source_memory_ids,
                bounds=bounds,
            )

    async def fold_observation_into_twin(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        observation_id: str,
        observation_text: str,
        twin_id: str,
        twin_text: str,
        merged_text: str,
        embeddings: Any,
    ) -> bool:
        del fq_table, embeddings
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.consolidation.fold_observation_into_twin(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                observation_id=observation_id,
                observation_text=observation_text,
                twin_id=twin_id,
                twin_text=twin_text,
                merged_text=merged_text,
            )

    async def delete_observation(self, *, conn, fq_table, bank_id: str, observation_id: str) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.consolidation.delete_observation(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, observation_id=observation_id
            )

    async def expand_memories(self, *, conn, fq_table, bank_id: str, unit_ids: list[uuid.UUID]) -> list:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.expand.expand_memories(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_ids=unit_ids
            )

    async def expand_chunks(
        self, *, conn, fq_table, bank_id: str, memories: list, chunk_ids: list[str]
    ) -> dict[str, Any]:
        del fq_table, memories
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.expand.expand_chunks(conn=c, fq_table=resolved_fq, chunk_ids=chunk_ids)

    async def expand_documents(self, *, conn, fq_table, bank_id: str, document_ids: list[str]) -> dict[str, Any]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.expand.expand_documents(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_ids=document_ids
            )

    async def iter_transfer_documents(
        self,
        *,
        backend,
        fq_table,
        bank_id: str,
        document_ids: list[str] | None,
        include_lifecycle: bool,
        batch_size: int,
    ) -> AsyncIterator[Any]:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        async for loaded in _pg_sharded.transfer.iter_documents(
            backend=active_backend,
            fq_table=resolved_fq,
            bank_id=bank_id,
            document_ids=document_ids,
            include_lifecycle=include_lifecycle,
            batch_size=batch_size,
        ):
            yield loaded

    async def load_transfer_documents(
        self, *, conn, fq_table, bank_id: str, document_ids: list[str] | None, include_lifecycle: bool
    ) -> Any:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.transfer.load_documents(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                document_ids=document_ids,
                include_lifecycle=include_lifecycle,
            )

    async def load_transfer_observations(self, *, conn, fq_table, bank_id: str, unit_index: dict) -> list:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.transfer.load_observations(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, unit_index=unit_index
            )

    async def iter_entity_maintenance_queue(
        self, *, backend, fq_table, bank_id: str, page_size: int
    ) -> AsyncIterator[list[dict]]:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        async for page in _pg_sharded.transfer.iter_entity_maintenance_queue(
            backend=active_backend, fq_table=resolved_fq, bank_id=bank_id, page_size=page_size
        ):
            yield page

    async def iter_archived_memories(
        self, *, backend, fq_table, bank_id: str, page_size: int
    ) -> AsyncIterator[list[dict]]:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        async for page in _pg_sharded.transfer.iter_archived_memories(
            backend=active_backend, fq_table=resolved_fq, bank_id=bank_id, page_size=page_size
        ):
            yield page

    async def restore_archived_memories(
        self,
        *,
        conn,
        fq_table,
        bank_id: str,
        rows: list[dict],
        unit_id_map: dict[str, str],
        document_id_map: dict[str, str],
        bank_rows_json_encoding: str,
    ) -> int:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.transfer.restore_archived_memories(
                conn=c,
                fq_table=resolved_fq,
                bank_id=bank_id,
                rows=rows,
                unit_id_map=unit_id_map,
                document_id_map=document_id_map,
                bank_rows_json_encoding=bank_rows_json_encoding,
            )

    async def resolve_entity_ids_by_name(self, *, conn, fq_table, bank_id: str, names: set[str]) -> dict[str, Any]:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            return await _pg_sharded.transfer.resolve_entity_ids_by_name(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, names=names
            )

    async def transfer_document_exists(self, *, backend, fq_table, bank_id: str, document_id: str) -> bool:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        return await _pg_sharded.transfer.document_exists(
            backend=active_backend, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id
        )

    async def restore_document_created_at(
        self, *, conn, fq_table, bank_id: str, document_id: str, created_at: datetime
    ) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.transfer.restore_document_created_at(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, document_id=document_id, created_at=created_at
            )

    async def restore_fact_lifecycle(self, *, conn, fq_table, bank_id: str, rows: list) -> None:
        del fq_table
        async with self._with_conn(conn) as c:
            resolved_fq, _ = await self._fq_and_route(bank_id, conn=c)
            await _pg_sharded.transfer.restore_fact_lifecycle(
                conn=c, fq_table=resolved_fq, bank_id=bank_id, rows=rows
            )

    async def import_transfer_observations(
        self,
        *,
        backend,
        ops,
        fq_table,
        bank_id: str,
        resolved: list,
        processed: list,
        outcome: Any,
    ) -> Any:
        del fq_table
        active_backend = backend if backend is not None else await self._ensure_core_backend()
        resolved_fq = await self._resolve_fq_table_for_backend(active_backend, bank_id)
        async with acquire_with_retry(active_backend) as c:
            route = await self._resolve_route(bank_id, conn=c)
        return await _pg_sharded.transfer.import_observations(
            backend=self._backend_proxy_for(active_backend, resolved_fq, route),
            ops=self._ops_for(ops, resolved_fq, route),
            fq_table=resolved_fq,
            bank_id=bank_id,
            resolved=resolved,
            processed=processed,
            outcome=outcome,
        )

    async def admin_sweep_orphan_observations(self, *, conn, schema: str, bank_id: str, dry_run: bool) -> int:
        async with self._with_conn(conn) as c:
            resolved_fq, route = await self._fq_and_route(bank_id, conn=c, schema=schema)
            return await _pg_sharded.admin.sweep_orphan_observations(
                conn=c,
                ops=self._ops_for(None, resolved_fq, route),
                fq_table_explicit=lambda tbl, s=None: make_table_resolver(
                    s or schema, route.table_prefix if route and route.is_sharded else None
                )(tbl),
                schema=schema,
                bank_id=bank_id,
                dry_run=dry_run,
            )

    async def admin_rebuild_observation_search_vectors(
        self, *, conn, schema: str, bank_id: str, dry_run: bool
    ) -> int:
        async with self._with_conn(conn) as c:
            _resolved_fq, route = await self._fq_and_route(bank_id, conn=c, schema=schema)
            return await _pg_sharded.admin.rebuild_observation_search_vectors(
                conn=c,
                fq_table_explicit=lambda tbl, s=None: make_table_resolver(
                    s or schema, route.table_prefix if route and route.is_sharded else None
                )(tbl),
                schema=schema,
                bank_id=bank_id,
                dry_run=dry_run,
            )


def _page_filter_clauses(
    *,
    bank_id_param_idx: int,
    next_idx: int,
    tags: list[str] | None,
    tags_match: TagsMatch,
    tag_groups: list | None,
    table_alias: str = "",
) -> tuple[list[str], list[Any], int]:
    where = [f"{table_alias}bank_id = ${bank_id_param_idx}"]
    extra_params: list[Any] = []
    cur = next_idx
    if tags or tags_match == "exact":
        clause = build_tags_where_clause_simple(tags, cur, table_alias=table_alias, match=tags_match)
        if clause.startswith(" AND "):
            where.append(clause[5:])
        elif clause:
            where.append(clause)
        if tags:
            extra_params.append(list(tags))
            cur += 1
    if tag_groups:
        built = build_tag_groups_where_clause(tag_groups, param_offset=cur, table_alias=table_alias)
        if built.sql:
            where.append(built.sql[5:] if built.sql.startswith(" AND ") else built.sql)
            extra_params.extend(built.params)
            cur = built.next_param_offset
    return where, extra_params, cur


__all__ = ["ROUTES_TABLE", "SHARD_TABLE_ORDER", "ShardedPostgresMemories"]
