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

from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.memories import ShardedPostgresMemories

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
        "SELECT table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes WHERE tenant_schema = $1 AND bank_id = $2",
        schema,
        bank_id,
    )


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


@asynccontextmanager
async def managed_engine(
    db_url: str,
    *,
    dim: int = 384,
    mode: str = "all_new",
    ttl: float = 0.0,
    run_migrations: bool = False,
    tenant_extension: Any = None,
    schema: str | None = None,
    bind_context: bool = True,
) -> AsyncIterator[MemoryEngine]:
    updates = {
        "HINDSIGHT_API_DATABASE_URL": db_url,
        "EXT_PG_BANK_SHARDING_MODE": mode,
        "EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS": str(ttl),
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
        mem = MemoryEngine(
            db_url=db_url,
            memory_llm_provider="mock",
            memory_llm_api_key="",
            memory_llm_model="mock",
            embeddings=FakeEmbeddings(dim),
            cross_encoder=FakeCrossEncoder(),
            query_analyzer=DateparserQueryAnalyzer(),
            pool_min_size=1,
            pool_max_size=6,
            run_migrations=run_migrations,
            tenant_extension=tenant_extension,
            task_backend=SyncTaskBackend(),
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
