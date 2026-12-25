"""Shared PostgreSQL fixtures, deterministic ML stubs, and helpers for pg-bank-sharding tests."""

from __future__ import annotations

import asyncio
import hashlib
import os
import sys
import uuid
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import Any

import asyncpg
import pytest
from hindsight_api.config import clear_config_cache
from hindsight_api.engine.cross_encoder import CrossEncoderModel
from hindsight_api.engine.embeddings import Embeddings
from hindsight_api.engine.memories import get_memories, set_memories
from hindsight_api.engine.memory_engine import MemoryEngine
from hindsight_api.engine.query_analyzer import DateparserQueryAnalyzer
from hindsight_api.engine.search.retrieval import set_default_graph_retriever
from hindsight_api.engine.task_backend import SyncTaskBackend
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_api.schema_context import _current_schema
from hindsight_ext_composite.migrations import run_extension_migrations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from pg_bank_sharding.coordination import FENCE, session_lock
from pg_bank_sharding.ddl import _advisory_key
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.memories import ShardedPostgresMemories
from pg_bank_sharding.promotion import Promotion, catalog
from pg_bank_sharding.router import ROUTES_TABLE, RouteStore, ShardingConfig

sys.modules["_omh_sharding_conftest"] = sys.modules[__name__]


@contextmanager
def temp_db(admin_url: str, prefix: str = "omh_sharding") -> Iterator[str]:
    db_name = f"{prefix}_{uuid.uuid4().hex[:10]}"
    eng = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with eng.connect() as conn:
            conn.execute(text(f'CREATE DATABASE "{db_name}"'))
        yield make_url(admin_url).set(database=db_name).render_as_string(hide_password=False)
    finally:
        try:
            with eng.connect() as conn:
                conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)'))
        finally:
            eng.dispose()


@pytest.fixture(scope="session")
def pg0_instance_name() -> str:
    return f"omh-sharding-suite-{os.getpid()}"


@pytest.fixture(scope="session")
def pg_server_url(pg0_instance_name: str) -> Iterator[str]:
    if env_url := os.getenv("OMH_TEST_POSTGRES_URL", "").strip():
        yield env_url
        return
    from hindsight_api.pg0 import EmbeddedPostgres

    pg0 = EmbeddedPostgres(name=pg0_instance_name)
    url = asyncio.run(pg0.start())
    try:
        yield url
    finally:
        try:
            asyncio.run(pg0.stop())
        finally:
            try:
                pg0._get_pg0().drop()
            except Exception:
                pass


@pytest.fixture
def pg_db_url(pg_server_url: str) -> Iterator[str]:
    with temp_db(pg_server_url) as db_url:
        try:
            yield db_url
        finally:
            clear_config_cache()


@asynccontextmanager
async def pg_conn(db_url: str) -> AsyncIterator[asyncpg.Connection]:
    conn = await asyncpg.connect(db_url)
    try:
        yield conn
    finally:
        await conn.close()


async def route_prefix(conn: asyncpg.Connection, bank_id: str, schema: str = "public") -> str | None:
    return await conn.fetchval(
        f"SELECT table_prefix FROM {ROUTES_TABLE} WHERE tenant_schema = $1 AND bank_id = $2",
        schema,
        bank_id,
    )


async def route_backend(conn: asyncpg.Connection, bank_id: str, schema: str = "public") -> str | None:
    return await conn.fetchval(
        f"SELECT backend FROM {ROUTES_TABLE} WHERE tenant_schema = $1 AND bank_id = $2",
        schema,
        bank_id,
    )


@contextmanager
def route_store(mode: str = "none", **cfg_kwargs: Any) -> Iterator[RouteStore]:
    store = RouteStore(ShardingConfig(mode=mode, **cfg_kwargs))
    try:
        yield store
    finally:
        store.close()


async def allocate_sharded_route(
    conn: Any,
    store: RouteStore,
    tenant_schema: str,
    bank_id: str,
    *,
    prefix: str | None = None,
    core_conn: Any | None = None,
) -> Any:
    """Insert or revive a dedicated ``'sharded'`` route row for tests."""
    import secrets
    from pg_bank_sharding.router import BankRoute

    ver = await store._resolve_initial_shard_version(core_conn or conn, tenant_schema)
    table_prefix = prefix or f"bank_{secrets.token_hex(4)}"
    row = await conn.fetchrow(
        f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend, table_prefix, shard_schema_version) "
        "VALUES ($1, $2, 'sharded', $3, $4) "
        "ON CONFLICT (tenant_schema, bank_id) DO UPDATE "
        "SET backend = 'sharded', table_prefix = EXCLUDED.table_prefix, "
        "    synced_core_revision = NULL, shard_schema_version = EXCLUDED.shard_schema_version "
        f"WHERE {ROUTES_TABLE}.backend = 'deleted' "
        "RETURNING backend, table_prefix",
        tenant_schema,
        bank_id,
        table_prefix,
        ver,
    )
    if row is None:
        row = await conn.fetchrow(
            f"SELECT backend, table_prefix FROM {ROUTES_TABLE} WHERE tenant_schema = $1 AND bank_id = $2",
            tenant_schema,
            bank_id,
        )
    store._mark_table_ready(conn, ROUTES_TABLE)
    return store._publish_row(conn, tenant_schema, bank_id, row) if row is not None else BankRoute(
        tenant_schema, bank_id, "sharded", table_prefix
    )


async def ensure_sharded_bank(mem: Any, bank_id: str, schema: str | None = None) -> Any:
    """Allocate a dedicated ``'sharded'`` route and provision its 8 tables via ``ensure_bank_storage``."""
    store = get_memories()
    target_schema = schema or store._schema()
    async with (await mem._get_backend()).acquire() as conn:
        route = await allocate_sharded_route(conn, store._route_store, target_schema, bank_id)
    tok = _current_schema.set(target_schema) if schema else None
    try:
        await store.ensure_bank_storage(bank_id)
    finally:
        if tok is not None:
            _current_schema.reset(tok)
    return route


@asynccontextmanager
async def native_file_storage(db_url: str, schema: str = "public") -> AsyncIterator[Any]:
    from hindsight_api.engine.storage import create_file_storage

    pool = await asyncpg.create_pool(db_url, min_size=1, max_size=2)
    try:
        yield create_file_storage(storage_type="native", pool_getter=lambda: pool, schema=schema)
    finally:
        await pool.close()


async def setup_sharding_db(
    db_url: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    schemas: Sequence[str] = ("public",),
    dim: int = 384,
    vector_index_min_rows: str | None = "0",
    pool_max_banks: str | None = None,
    extra_env: dict[str, str] | None = None,
) -> str:
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    if vector_index_min_rows is not None:
        monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", vector_index_min_rows)
    if pool_max_banks is not None:
        monkeypatch.setenv("EXT_PG_BANK_SHARDING_POOL_MAX_BANKS", pool_max_banks)
    for k, v in (extra_env or {}).items():
        monkeypatch.setenv(k, v)
    clear_config_cache()
    return await migrate_core_and_ext(db_url, schemas=schemas, dim=dim)


async def stop_worker(store: Any, *, reset_flag: bool = False) -> None:
    store._promotion_stopping = True
    if store._promotion_task is not None:
        store._promotion_task.cancel()
        await asyncio.gather(store._promotion_task, return_exceptions=True)
        store._promotion_task = None
    if reset_flag:
        store._promotion_stopping = False


async def assert_fence_blocked(
    conn: Any, bank_id: str, *, schema: str = "public", budget: float = 0.08
) -> None:
    with pytest.raises(TimeoutError):
        async with session_lock(conn, FENCE, _advisory_key(schema, bank_id), budget=budget):
            pass


async def assert_fence_free(
    conn: Any, bank_id: str, *, schema: str = "public", budget: float = 0.2
) -> None:
    async with session_lock(conn, FENCE, _advisory_key(schema, bank_id), budget=budget):
        pass


async def assert_promotion_equal(conn: Any, job: Promotion) -> None:
    for t in job.tables.values():
        cols = ",".join('"' + c + '"' for c in t.columns)
        assert not await conn.fetchval(
            f"SELECT EXISTS((SELECT {cols} FROM {t.relation()} s WHERE {t.predicate()} "
            f"EXCEPT SELECT {cols} FROM {t.relation(True)}) UNION ALL "
            f"(SELECT {cols} FROM {t.relation(True)} EXCEPT SELECT {cols} FROM {t.relation()} s WHERE {t.predicate()}))",
            job.bank,
        ), t.name


async def prepare_promotion_job(
    store: Any,
    conn: Any,
    bank: str = "promote",
    *,
    schema: str = "public",
    prefix: str = "bank_test26",
    attempt: str = "attempt-test",
    preflight: bool = True,
) -> Promotion:
    job = Promotion(store)
    await job.validate()
    job.bank, job.schema, job.prefix, job.attempt = bank, schema, prefix, attempt
    job.tables = await catalog(conn, schema, prefix)
    await conn.execute(
        f"UPDATE {ROUTES_TABLE} SET migration_state='preparing', promotion_prefix=$2, attempt_id=$3 "
        "WHERE tenant_schema=$4 AND bank_id=$1",
        bank,
        prefix,
        attempt,
        schema,
    )
    if preflight:
        await job.preflight(conn)
    await job.prepare(conn)
    return job


def pause_promotion_at_copy(
    monkeypatch: pytest.MonkeyPatch, *, after: bool = False
) -> tuple[asyncio.Event, asyncio.Event]:
    entered, release = asyncio.Event(), asyncio.Event()
    orig = Promotion.copy_and_verify

    async def _paused(self: Promotion, conn: Any) -> None:
        if after:
            await orig(self, conn)
        entered.set()
        await release.wait()
        if not after:
            await orig(self, conn)

    monkeypatch.setattr(Promotion, "copy_and_verify", _paused)
    return entered, release


class SqlSpyConn:
    """Thin asyncpg connection proxy recording executed SQL statements."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.sqls: list[str] = []

    async def fetch(self, query: str, *args: Any, **kwargs: Any) -> Any:
        self.sqls.append(query)
        return await self._inner.fetch(query, *args, **kwargs)

    async def fetchrow(self, query: str, *args: Any, **kwargs: Any) -> Any:
        self.sqls.append(query)
        return await self._inner.fetchrow(query, *args, **kwargs)

    async def fetchval(self, query: str, *args: Any, **kwargs: Any) -> Any:
        self.sqls.append(query)
        return await self._inner.fetchval(query, *args, **kwargs)

    async def execute(self, query: str, *args: Any, **kwargs: Any) -> Any:
        self.sqls.append(query)
        return await self._inner.execute(query, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


async def col_names(conn: asyncpg.Connection, table: str, schema: str = "public") -> set[str]:
    rows = await conn.fetch(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2",
        schema,
        table,
    )
    return {r["column_name"] for r in rows}


async def migrate_core_and_ext(
    db_url: str,
    schemas: Sequence[str] = ("public",),
    *,
    dim: int = 384,
    store_owned: bool = False,
    ensure_extensions: bool = False,
    ext_db_url: str | None = None,
) -> str:
    await asyncio.to_thread(
        run_migrations_for_schemas,
        db_url,
        list(schemas),
        embedding_dimension=dim,
        vector_extension="pgvector",
        store_owned_memories=store_owned,
        ensure_extensions=ensure_extensions,
    )
    return await run_extension_migrations(
        MANIFEST.id,
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=MANIFEST.migration_schema,
        database_url=ext_db_url or db_url,
    )


class FakeEmbeddings(Embeddings):
    def __init__(self, dim: int = 384) -> None:
        self._dim = dim

    @property
    def provider_name(self) -> str:
        return "fake"

    @property
    def dimension(self) -> int:
        return self._dim

    async def initialize(self) -> None:
        return None

    async def encode(self, texts: list[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for item in texts:
            vec = [0.0] * self._dim
            tokens = [t.strip(".,!?:;\"'()").lower() for t in (item or "").split() if t.strip()]
            for tok in tokens:
                vec[int.from_bytes(hashlib.blake2b(tok.encode(), digest_size=4).digest(), "little") % self._dim] += 1.0
            if not tokens:
                vec[0] = 1.0
            norm = sum(v * v for v in vec) ** 0.5 or 1.0
            out.append([v / norm for v in vec])
        return out


class FakeCrossEncoder(CrossEncoderModel):
    @property
    def provider_name(self) -> str:
        return "fake"

    async def initialize(self) -> None:
        return None

    async def predict(self, pairs: list[tuple[str, str]]) -> list[float]:
        return [min(1.0, 0.2 + 0.15 * len(set((q or "").lower().split()) & set((d or "").lower().split()))) for q, d in pairs]


def make_mock_engine(
    db_url: str,
    *,
    dim: int = 384,
    run_migrations: bool = False,
    tenant_extension: Any = None,
    pool_max_size: int = 6,
) -> MemoryEngine:
    return MemoryEngine(
        db_url=db_url,
        memory_llm_provider="mock",
        memory_llm_api_key="",
        memory_llm_model="mock",
        embeddings=FakeEmbeddings(dim),
        cross_encoder=FakeCrossEncoder(),
        query_analyzer=DateparserQueryAnalyzer(),
        pool_min_size=1,
        pool_max_size=pool_max_size,
        run_migrations=run_migrations,
        tenant_extension=tenant_extension,
        task_backend=SyncTaskBackend(),
    )


@asynccontextmanager
async def managed_engine(
    db_url: str,
    *,
    dim: int = 384,
    mode: str = "none",
    run_migrations: bool = False,
    tenant_extension: Any = None,
    schema: str | None = None,
    bind_context: bool = True,
) -> AsyncIterator[MemoryEngine]:
    updates = {
        "HINDSIGHT_API_DATABASE_URL": db_url,
        "EXT_PG_BANK_SHARDING_MODE": mode,
    }
    saved_env = {k: os.environ.get(k) for k in updates}
    mem: MemoryEngine | None = None
    store: ShardedPostgresMemories | None = None
    tok = None
    try:
        os.environ.update(updates)
        clear_config_cache()
        store = ShardedPostgresMemories()
        set_memories(store)
        set_default_graph_retriever(None)
        mem = make_mock_engine(
            db_url,
            dim=dim,
            run_migrations=run_migrations,
            tenant_extension=tenant_extension,
        )
        await mem.initialize()
        if bind_context:
            store.set_context(mem._ext_ctx)
        if schema:
            tok = _current_schema.set(schema)
        yield mem
    finally:
        if tok is not None:
            _current_schema.reset(tok)
        for fn in (
            *([store.shutdown] if store is not None else []),
            *([cur.shutdown] if (cur := get_memories()) is not store else []),
            *([mem.close] if mem is not None else []),
        ):
            try:
                await fn()
            except Exception:
                pass
        set_memories(None)
        set_default_graph_retriever(None)
        for k, prev in saved_env.items():
            if prev is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = prev
        clear_config_cache()
