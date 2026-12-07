"""Exercise scheduler readiness during real native, cold embedded-PG startup."""

import asyncio
import uuid

import pytest
from hindsight_api.config import clear_config_cache
from hindsight_api.engine.db.postgresql import PostgreSQLBackend
from hindsight_api.engine.memories import get_memories, set_memories
from hindsight_api.engine.memory_engine import MemoryEngine
from hindsight_api.engine.query_analyzer import DateparserQueryAnalyzer
from hindsight_api.engine.task_backend import SyncTaskBackend
from hindsight_api.pg0 import EmbeddedPostgres
from hindsight_ext_composite import OmhLifecycleBridgeHttpExtension

from pg_bank_sharding.manifest import MANIFEST
from pg_bank_sharding.memories import ShardedPostgresMemories
from pg_bank_sharding.promotion import Promotion, PromotionWorker
from pg_bank_sharding.router import ROUTES_TABLE

from conftest import FakeCrossEncoder, FakeEmbeddings


async def test_lazy_cold_native_startup_passive_until_backend_and_metadata(monkeypatch):
    name = f"omh-cold-promotion-{uuid.uuid4().hex[:10]}"
    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", f"pg0://{name}")
    monkeypatch.setenv("HINDSIGHT_API_MEMORIES_EXTENSION", "pg_bank_sharding.memories:ShardedPostgresMemories")
    monkeypatch.setenv("HINDSIGHT_API_ENABLE_AUTO_CONSOLIDATION", "false")
    monkeypatch.setenv("HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS", "0")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_MODE", "auto")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS", "1")
    monkeypatch.setenv("EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS", "0")
    clear_config_cache()
    set_memories(None)

    server_entered, allow_server = asyncio.Event(), asyncio.Event()
    pool_entered, allow_pool = asyncio.Event(), asyncio.Event()
    metadata_entered, allow_metadata = asyncio.Event(), asyncio.Event()
    ticks = asyncio.Queue()
    owners, pool_owners, validations = [], [], []
    original_start = EmbeddedPostgres.start
    original_initialize = PostgreSQLBackend.initialize
    original_tick = PromotionWorker.tick
    original_validate = Promotion.validate
    original_prepare = OmhLifecycleBridgeHttpExtension._prepare_runtime

    async def start(pg0, *args, **kwargs):
        owners.append(pg0)
        assert len(owners) == 1, "scheduler attempted a second embedded-PG owner"
        server_entered.set()
        await allow_server.wait()
        return await original_start(pg0, *args, **kwargs)

    async def initialize(backend, *args, **kwargs):
        pool_owners.append(backend)
        pool_entered.set()
        await allow_pool.wait()
        await original_initialize(backend, *args, **kwargs)

    async def tick(worker):
        done = await ticks.get()
        try:
            await original_tick(worker)
        finally:
            done.set()

    async def validate(promotion):
        validations.append(promotion)
        return await original_validate(promotion)

    async def prepare(bridge, *args, **kwargs):
        metadata_entered.set()
        await allow_metadata.wait()
        return await original_prepare(bridge, *args, **kwargs)

    async def advance():
        done = asyncio.Event()
        ticks.put_nowait(done)
        await asyncio.wait_for(done.wait(), 15)

    monkeypatch.setattr(EmbeddedPostgres, "start", start)
    monkeypatch.setattr(PostgreSQLBackend, "initialize", initialize)
    monkeypatch.setattr(PromotionWorker, "tick", tick)
    monkeypatch.setattr(Promotion, "validate", validate)
    monkeypatch.setattr(OmhLifecycleBridgeHttpExtension, "_prepare_runtime", prepare)
    # The queue controls tick boundaries; no elapsed boot delay controls readiness.
    monkeypatch.setattr("pg_bank_sharding.promotion.WORKER_TICK_INTERVAL", 0)
    mem = MemoryEngine(
        db_url=f"pg0://{name}",
        memory_llm_provider="mock",
        memory_llm_api_key="",
        memory_llm_model="mock",
        embeddings=FakeEmbeddings(),
        cross_encoder=FakeCrossEncoder(),
        query_analyzer=DateparserQueryAnalyzer(),
        pool_min_size=1,
        pool_max_size=6,
        task_backend=SyncTaskBackend(),
        run_migrations=True,
    )
    bridge = OmhLifecycleBridgeHttpExtension(
        {"enabled_extensions": MANIFEST.id}, manifests={MANIFEST.id: MANIFEST}
    )
    bridge.get_router(mem)
    init = asyncio.create_task(mem.initialize())
    adopted = captured = None
    try:
        await asyncio.wait_for(server_entered.wait(), 15)
        store = get_memories()
        assert isinstance(store, ShardedPostgresMemories)
        assert store._context is None  # ordinary API lazy loader, without fixture context binding
        await advance()
        assert len(owners) == 1 and owners[0].name == name
        assert not pool_owners and not validations
        assert store._core_backend is None and store._coord_pool is None
        assert store._route_pool is None

        allow_server.set()
        await asyncio.wait_for(pool_entered.wait(), 45)
        assert pool_owners == [mem._backend]
        assert mem._backend._pool is None
        await advance()
        # A resolved pg0 URL still does not authorize the scheduler to create a pool.
        assert store._core_backend is None and not validations
        captured = ShardedPostgresMemories()
        captured._capture_backend(mem._backend)
        adopted = ShardedPostgresMemories(context=mem._ext_ctx)
        await original_tick(PromotionWorker(captured))
        await original_tick(PromotionWorker(adopted))
        assert captured._coord_pool is None and adopted._core_backend is None
        assert not validations and pool_owners == [mem._backend]

        allow_pool.set()
        await asyncio.wait_for(metadata_entered.wait(), 45)
        # Native create_entity_resolver captures the now-ready backend with context still None.
        assert store._core_backend is mem._backend and not store._owns_core_backend
        assert store._context is None
        await advance()
        await original_tick(PromotionWorker(adopted))
        assert adopted._core_backend is mem._backend and not adopted._owns_core_backend
        assert not validations and store._coord_pool is None and adopted._coord_pool is None
        async with mem._backend.acquire() as conn:
            assert not await conn.fetchval("SELECT to_regclass('_omh_pg_bank_sharding.promotion_deltas')")

        allow_metadata.set()
        await asyncio.wait_for(init, 45)
        async with mem._backend.acquire() as conn:
            await conn.execute("INSERT INTO banks(bank_id) VALUES('cold-sample')")
            await conn.execute("INSERT INTO memory_units(bank_id,text,fact_type) VALUES('cold-sample','fact','world')")
        await advance()
        async with mem._backend.acquire() as conn:
            assert await conn.fetchval(f"SELECT threshold_samples FROM {ROUTES_TABLE} WHERE bank_id='cold-sample'") == 1
        # Recover an interrupted published job using the same scheduler after readiness.
        cleanup = Promotion.cleanup

        async def fail_cleanup(*args, **kwargs):
            raise RuntimeError("interrupted cleanup")

        monkeypatch.setattr(Promotion, "cleanup", fail_cleanup)
        with pytest.raises(RuntimeError, match="interrupted cleanup"):
            await Promotion(store).run("cold-sample")
        monkeypatch.setattr(Promotion, "cleanup", cleanup)
        await advance()
        async with mem._backend.acquire() as conn:
            row = await conn.fetchrow(f"SELECT backend,migration_state FROM {ROUTES_TABLE} WHERE bank_id='cold-sample'")
            assert dict(row) == {"backend": "sharded", "migration_state": "idle"}
        assert validations and pool_owners == [mem._backend]
        assert len(owners) == 1 and mem._pg0 is owners[0]
        assert not store._owns_core_backend
        task = store._promotion_task
        await store.shutdown()
        assert task.done() and store._promotion_task is None and store._coord_pool is None
        assert mem._backend.is_ready  # store shutdown leaves the native owner's pool alive
    finally:
        allow_server.set()
        allow_pool.set()
        allow_metadata.set()
        if not init.done():
            init.cancel()
        await asyncio.gather(init, return_exceptions=True)
        for extra in (adopted, captured):
            if extra is not None:
                await extra.shutdown()
        await mem.close()
        for owner in owners:
            if owner._pg0 is not None:
                await owner.stop()
                owner._get_pg0().drop()
        set_memories(None)
        clear_config_cache()
