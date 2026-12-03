"""Tests for pg-bank-sharding manifest, Alembic migration, and RouteStore."""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import Iterator

import asyncpg
import pytest
from hindsight_ext_composite.migrations import run_extension_migrations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import (
    DEFAULT_ROUTE_CACHE_TTL_SECONDS,
    BankRoute,
    RouteCache,
    RouteStore,
    ShardingConfig,
    make_table_resolver,
)


def _create_temp_database(admin_url: str, db_name: str) -> str:
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with engine.connect() as conn:
            conn.execute(text(f'CREATE DATABASE "{db_name}"'))
    finally:
        engine.dispose()
    return make_url(admin_url).set(database=db_name).render_as_string(hide_password=False)


def _drop_temp_database(admin_url: str, db_name: str) -> None:
    engine = create_engine(admin_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with engine.connect() as conn:
            conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
    finally:
        engine.dispose()


@pytest.fixture(scope="module")
def pg_server_url() -> Iterator[str]:
    env_url = os.getenv("OMH_TEST_POSTGRES_URL", "").strip()
    if env_url:
        yield env_url
        return

    from hindsight_api.pg0 import EmbeddedPostgres

    pg0 = EmbeddedPostgres(name=f"omh-sharding-router-test-{os.getpid()}")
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
    db_name = f"omh_sharding_{uuid.uuid4().hex[:12]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


def test_manifest_contract_and_resolver() -> None:
    assert MANIFEST.id == "pg_bank_sharding"
    assert MANIFEST.migration_schema == "_omh_pg_bank_sharding"
    assert MANIFEST.migration_hook == "pg_bank_sharding.upgrade:run_migrations_and_sync"
    assert MANIFEST.migration_versions is None
    assert MANIFEST.has_ui is False
    assert MIGRATIONS_VERSIONS_DIR.is_dir()

    resolver = make_table_resolver("tenant_a", "bank_deadbeef")
    assert resolver("memory_units") == '"tenant_a"."bank_deadbeef_memory_units"'
    assert resolver("banks") == '"tenant_a"."banks"'
    assert resolver("observation_history") == '"tenant_a"."observation_history"'

    shared_resolver = make_table_resolver("tenant_a", None)
    assert shared_resolver("memory_units") == '"tenant_a"."memory_units"'


def test_route_cache_lru_ttl_and_zero_disable() -> None:
    now = [100.0]
    cache = RouteCache(ttl_seconds=10.0, max_entries=2, now_fn=lambda: now[0])
    r1 = BankRoute("s1", "b1", "sharded", "bank_11111111")
    r2 = BankRoute("s1", "b2", "shared", None)
    r3 = BankRoute("s1", "b3", "sharded", "bank_33333333")

    cache.put(r1)
    cache.put(r2)
    assert cache.get("s1", "b1") == r1  # touches b1, making b2 LRU
    cache.put(r3)
    assert cache.get("s1", "b2") is None
    assert cache.get("s1", "b1") == r1
    assert cache.get("s1", "b3") == r3

    now[0] += 11.0
    assert cache.get("s1", "b1") is None

    disabled = RouteCache(ttl_seconds=0.0, max_entries=100)
    disabled.put(r1)
    assert disabled.enabled is False
    assert disabled.get("s1", "b1") is None


def test_sharding_config_modes() -> None:
    assert DEFAULT_ROUTE_CACHE_TTL_SECONDS == 0.0
    cfg_default = ShardingConfig.from_env({})
    assert cfg_default.mode == "all_new"
    assert cfg_default.route_cache_ttl_seconds == 0.0
    assert cfg_default.should_shard_new_bank("public") is True

    cfg_none = ShardingConfig.from_env({"EXT_PG_BANK_SHARDING_MODE": "none"})
    assert cfg_none.should_shard_new_bank("public") is False

    cfg_allow = ShardingConfig.from_env(
        {
            "EXT_PG_BANK_SHARDING_MODE": "allowlist",
            "EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST": "tenant_a, tenant_b",
            "EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS": "30",
        }
    )
    assert cfg_allow.should_shard_new_bank("tenant_a") is True
    assert cfg_allow.should_shard_new_bank("tenant_c") is False
    assert cfg_allow.route_cache_ttl_seconds == 30.0

    with pytest.raises(ValueError):
        ShardingConfig.from_env({"EXT_PG_BANK_SHARDING_MODE": "invalid"})


async def test_route_store_lifecycle_legacy_isolation_and_open_tx_safety(
    pg_db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Worker degradation check BEFORE extension migration runs (including inside open PG transactions!)
    store_unmigrated = RouteStore(ShardingConfig(mode="all_new"))
    try:
        conn = await asyncpg.connect(pg_db_url)
        try:
            assert await store_unmigrated.get_route(conn, "public", "any_bank") is None
            assert await store_unmigrated.get_routes_many(conn, "public", ["any_bank"]) == {}
            assert await store_unmigrated.list_sharded_routes(conn, tenant_schema="public") == []
            # Probing & deleting inside an open transaction before migrations must NOT abort the outer tx!
            async with conn.transaction():
                assert await store_unmigrated.get_route(conn, "public", "tx_bank") is None
                assert await store_unmigrated.get_routes_many(conn, "public", ["tx_bank"]) == {}
                assert await store_unmigrated.list_sharded_routes(conn) == []
                await store_unmigrated.delete_route(conn, "public", "any_bank")
                await store_unmigrated.delete_shared_route(conn, "public", "any_bank")
                assert await conn.fetchval("SELECT 1") == 1
        finally:
            await conn.close()
    finally:
        store_unmigrated.close()

    # 2. Run isolated Alembic migration for _omh_pg_bank_sharding.bank_storage_routes
    version_table = await run_extension_migrations(
        MANIFEST.id,
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=MANIFEST.migration_schema,
        database_url=pg_db_url,
    )
    assert version_table == "alembic_version_ext_pg_bank_sharding"

    conn = await asyncpg.connect(pg_db_url)
    store_cached = RouteStore(ShardingConfig(mode="all_new", route_cache_ttl_seconds=30.0))
    store_uncached = RouteStore(ShardingConfig(mode="all_new", route_cache_ttl_seconds=0.0))
    try:
        # Prepare two tenant schemas with core banks tables
        for schema in ("tenant_a", "tenant_b"):
            await conn.execute(f'CREATE SCHEMA "{schema}"')
            await conn.execute(f'CREATE TABLE "{schema}".banks (bank_id TEXT PRIMARY KEY)')

        # Legacy bank already present in tenant_a.banks before route assignment
        await conn.execute('INSERT INTO "tenant_a".banks (bank_id) VALUES ($1)', "legacy_bank")
        legacy_route = await store_cached.ensure_route(conn, "tenant_a", "legacy_bank")
        assert legacy_route.backend == "shared"
        assert legacy_route.is_sharded is False
        assert legacy_route.table_prefix is None
        assert store_cached.known_backend("tenant_a", "legacy_bank") == "shared"

        # Identical bank_id across tenant_a and tenant_b get distinct prefixes and isolation
        route_a = await store_cached.ensure_route(conn, "tenant_a", "shared_name")
        route_b = await store_cached.ensure_route(conn, "tenant_b", "shared_name")
        assert route_a.is_sharded is True
        assert route_b.is_sharded is True
        assert route_a.table_prefix != route_b.table_prefix
        assert route_a.table_prefix is not None and route_a.table_prefix.startswith("bank_")
        assert len(route_a.table_prefix) == 13
        assert store_cached.known_backend("tenant_a", "shared_name") == "sharded"

        # Subsequent policy flip to 'none' does not re-route committed sharded bank
        store_none = RouteStore(ShardingConfig(mode="none"))
        try:
            kept = await store_none.ensure_route(conn, "tenant_a", "shared_name")
            assert kept == route_a
        finally:
            store_none.close()

        # Prefix collision retry: force first token_hex draw to match route_a's prefix, then succeed
        tokens = iter([route_a.table_prefix.removeprefix("bank_"), "cafebabe"])
        monkeypatch.setattr("pg_bank_sharding.router.secrets.token_hex", lambda _: next(tokens))
        colliding_route = await store_cached.ensure_route(conn, "tenant_a", "colliding_bank")
        assert colliding_route.table_prefix == "bank_cafebabe"
        monkeypatch.undo()

        # Independent second RouteStore with default TTL=0 reads committed route directly on conn
        r_uncached_a = await store_uncached.get_route(conn, "tenant_a", "shared_name")
        r_uncached_leg = await store_uncached.get_route(conn, "tenant_a", "legacy_bank")
        assert r_uncached_a == route_a
        assert r_uncached_leg == legacy_route

        # Rolled-back transaction must NOT poison RouteCache / known_backends or abort on missing banks table
        tx = conn.transaction()
        await tx.start()
        try:
            uncommitted = await store_cached.ensure_route(conn, "schema_without_banks", "tx_rollback_bank")
            assert uncommitted.is_sharded is True
            assert store_cached.cache.get("schema_without_banks", "tx_rollback_bank") is None
            assert store_cached.known_backend("schema_without_banks", "tx_rollback_bank") is None
        finally:
            await tx.rollback()
        assert store_cached.cache.get("schema_without_banks", "tx_rollback_bank") is None
        assert await store_cached.get_route(conn, "schema_without_banks", "tx_rollback_bank") is None

        # Concurrent ensure_route across two independent connections converges on same prefix
        conn1 = await asyncpg.connect(pg_db_url)
        conn2 = await asyncpg.connect(pg_db_url)
        try:
            r_c1, r_c2 = await asyncio.gather(
                store_cached.ensure_route(conn1, "tenant_a", "race_bank"),
                store_uncached.ensure_route(conn2, "tenant_a", "race_bank"),
            )
            assert r_c1 == r_c2
            assert r_c1.is_sharded is True
        finally:
            await conn1.close()
            await conn2.close()

        # get_route(..., use_cache=False) replaces stale cached 'shared' entry once DB changes
        stale_cached = BankRoute("tenant_a", "stale_bank", "shared", None)
        store_cached.cache.put(stale_cached)
        await conn.execute(
            "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, bank_id, backend, table_prefix) "
            "VALUES ('tenant_a', 'stale_bank', 'sharded', 'bank_faceb00c')"
        )
        refreshed = await store_cached.get_route(conn, "tenant_a", "stale_bank", use_cache=False)
        assert refreshed == BankRoute("tenant_a", "stale_bank", "sharded", "bank_faceb00c")
        assert store_cached.cache.get("tenant_a", "stale_bank") == refreshed

        # Batch lookup & sharded listing
        many = await store_uncached.get_routes_many(conn, "tenant_a", ["legacy_bank", "shared_name", "missing"])
        assert set(many) == {"legacy_bank", "shared_name"}
        listed = await store_cached.list_sharded_routes(conn, tenant_schema="tenant_a")
        assert {r.bank_id for r in listed} == {"shared_name", "colliding_bank", "race_bank", "stale_bank"}

        # Delete sharded route writes tombstone and invalidates cache
        await store_cached.delete_route(conn, "tenant_a", "colliding_bank")
        assert store_cached.cache.get("tenant_a", "colliding_bank") is None
        assert store_cached.known_backend("tenant_a", "colliding_bank") is None
        assert await store_uncached.get_route(conn, "tenant_a", "colliding_bank") is None

        # Negative cache under opt-in TTL>0 avoids repeated DB queries, while get_route_or_tombstone refreshes
        assert await store_cached.get_route(conn, "tenant_a", "never_created_bank") is None
        hit, neg_val = store_cached.cache.get_entry("tenant_a", "never_created_bank")
        assert hit is True and neg_val is None

        store_cached.cache.put_missing("tenant_a", "shared_name")
        found_route, is_del = await store_cached.get_route_or_tombstone(conn, "tenant_a", "shared_name")
        assert found_route == route_a and is_del is False
        assert store_cached.cache.get("tenant_a", "shared_name") == route_a

        # delete_shared_route behavior: TTL > 0 preserves 'shared' row; TTL <= 0 deletes it for clean re-routing!
        store_none_tmp = RouteStore(ShardingConfig(mode="none"))
        try:
            shared_reusable = await store_none_tmp.ensure_route(
                conn, "tenant_a", "reusable_shared", in_core_banks=False
            )
            assert shared_reusable.backend == "shared"
        finally:
            store_none_tmp.close()

        # Under TTL=30 (store_cached), delete_shared_route keeps the DB row
        await store_cached.delete_shared_route(conn, "tenant_a", "reusable_shared")
        kept_shared = await store_uncached.ensure_route(
            conn, "tenant_a", "reusable_shared", in_core_banks=False
        )
        assert kept_shared.backend == "shared"

        # Under TTL=0 (store_uncached), delete_shared_route removes the row so mode=all_new shards on recreate!
        await store_uncached.delete_shared_route(conn, "tenant_a", "reusable_shared")
        resharded = await store_uncached.ensure_route(
            conn, "tenant_a", "reusable_shared", in_core_banks=False
        )
        assert resharded.is_sharded is True and resharded.table_prefix is not None
    finally:
        store_cached.close()
        store_uncached.close()
        await conn.close()
