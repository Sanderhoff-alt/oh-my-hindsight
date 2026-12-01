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
    assert disabled.get("s1", "b1") is None


def test_sharding_config_modes() -> None:
    cfg_default = ShardingConfig.from_env({})
    assert cfg_default.mode == "all_new"
    assert cfg_default.route_cache_ttl_seconds == 30.0
    assert cfg_default.should_shard_new_bank("public") is True

    cfg_none = ShardingConfig.from_env({"EXT_PG_BANK_SHARDING_MODE": "none"})
    assert cfg_none.should_shard_new_bank("public") is False

    cfg_allow = ShardingConfig.from_env(
        {
            "EXT_PG_BANK_SHARDING_MODE": "allowlist",
            "EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST": "tenant_a, tenant_b",
            "EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS": "0",
        }
    )
    assert cfg_allow.should_shard_new_bank("tenant_a") is True
    assert cfg_allow.should_shard_new_bank("tenant_c") is False
    assert cfg_allow.route_cache_ttl_seconds == 0.0

    with pytest.raises(ValueError):
        ShardingConfig.from_env({"EXT_PG_BANK_SHARDING_MODE": "invalid"})


async def test_route_store_lifecycle_legacy_isolation_and_sync_lookup(
    pg_db_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. Worker degradation check BEFORE extension migration runs
    store_unmigrated = RouteStore(
        ShardingConfig(mode="all_new", route_cache_ttl_seconds=30.0),
        sync_db_url_provider=lambda: pg_db_url,
    )
    try:
        conn = await asyncpg.connect(pg_db_url)
        try:
            assert await store_unmigrated.get_route(conn, "public", "any_bank") is None
            assert await store_unmigrated.get_routes_many(conn, "public", ["any_bank"]) == {}
            # Deleting inside an open transaction before migrations must not abort the outer tx
            async with conn.transaction():
                await store_unmigrated.delete_route(conn, "public", "any_bank")
                assert await conn.fetchval("SELECT 1") == 1
        finally:
            await conn.close()
        assert store_unmigrated.is_sharded_sync("public", "any_bank") is False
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
    store_a = RouteStore(
        ShardingConfig(mode="all_new", route_cache_ttl_seconds=30.0),
        sync_db_url_provider=lambda: pg_db_url,
    )
    store_b = RouteStore(
        ShardingConfig(mode="all_new", route_cache_ttl_seconds=0.0),
        sync_db_url_provider=lambda: pg_db_url,
    )
    try:
        # Prepare two tenant schemas with core banks tables
        for schema in ("tenant_a", "tenant_b"):
            await conn.execute(f'CREATE SCHEMA "{schema}"')
            await conn.execute(f'CREATE TABLE "{schema}".banks (bank_id TEXT PRIMARY KEY)')

        # Legacy bank already present in tenant_a.banks before route assignment
        await conn.execute('INSERT INTO "tenant_a".banks (bank_id) VALUES ($1)', "legacy_bank")
        legacy_route = await store_a.ensure_route(conn, "tenant_a", "legacy_bank")
        assert legacy_route.backend == "shared"
        assert legacy_route.is_sharded is False
        assert legacy_route.table_prefix is None

        # Identical bank_id across tenant_a and tenant_b get distinct prefixes and isolation
        route_a = await store_a.ensure_route(conn, "tenant_a", "shared_name")
        route_b = await store_a.ensure_route(conn, "tenant_b", "shared_name")
        assert route_a.is_sharded is True
        assert route_b.is_sharded is True
        assert route_a.table_prefix != route_b.table_prefix
        assert route_a.table_prefix is not None and route_a.table_prefix.startswith("bank_")
        assert len(route_a.table_prefix) == 13

        # Subsequent policy flip to 'none' does not re-route committed sharded bank
        store_none = RouteStore(ShardingConfig(mode="none"))
        try:
            kept = await store_none.ensure_route(conn, "tenant_a", "shared_name")
            assert kept == route_a
        finally:
            store_none.close()

        # Prefix collision retry: force two token_hex draws to match route_a's prefix, then succeed
        tokens = iter([route_a.table_prefix.removeprefix("bank_"), "cafebabe"])
        monkeypatch.setattr("pg_bank_sharding.router.secrets.token_hex", lambda _: next(tokens))
        colliding_route = await store_a.ensure_route(conn, "tenant_a", "colliding_bank")
        assert colliding_route.table_prefix == "bank_cafebabe"
        monkeypatch.undo()

        # Independent second process with TTL=0 reads committed route synchronously inside active asyncio loop
        assert store_b.is_sharded_sync("tenant_a", "shared_name") is True
        assert store_b.is_sharded_sync("tenant_a", "legacy_bank") is False

        # ShardingConfig.database_url takes precedence even if sync_db_url_provider is pg0/None
        store_override = RouteStore(
            ShardingConfig(mode="all_new", route_cache_ttl_seconds=0.0, database_url=pg_db_url),
            sync_db_url_provider=lambda: "pg0://ignored",
        )
        try:
            assert store_override.is_sharded_sync("tenant_a", "shared_name") is True
        finally:
            store_override.close()

        # Rolled-back transaction must NOT poison RouteCache or abort on missing core banks table
        tx = conn.transaction()
        await tx.start()
        try:
            uncommitted = await store_a.ensure_route(conn, "schema_without_banks", "tx_rollback_bank")
            assert uncommitted.is_sharded is True
            assert store_a.cache.get("schema_without_banks", "tx_rollback_bank") is None
        finally:
            await tx.rollback()
        assert store_a.cache.get("schema_without_banks", "tx_rollback_bank") is None
        assert await store_a.get_route(conn, "schema_without_banks", "tx_rollback_bank") is None

        # Concurrent ensure_route across two independent connections converges on same prefix
        conn1 = await asyncpg.connect(pg_db_url)
        conn2 = await asyncpg.connect(pg_db_url)
        try:
            r_c1, r_c2 = await asyncio.gather(
                store_a.ensure_route(conn1, "tenant_a", "race_bank"),
                store_b.ensure_route(conn2, "tenant_a", "race_bank"),
            )
            assert r_c1 == r_c2
            assert r_c1.is_sharded is True
        finally:
            await conn1.close()
            await conn2.close()

        # get_route(..., use_cache=False) replaces stale cached 'shared' entry once DB changes
        stale_cached = BankRoute("tenant_a", "stale_bank", "shared", None)
        store_a.cache.put(stale_cached)
        await conn.execute(
            "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, bank_id, backend, table_prefix) "
            "VALUES ('tenant_a', 'stale_bank', 'sharded', 'bank_faceb00c')"
        )
        refreshed = await store_a.get_route(conn, "tenant_a", "stale_bank", use_cache=False)
        assert refreshed == BankRoute("tenant_a", "stale_bank", "sharded", "bank_faceb00c")
        assert store_a.cache.get("tenant_a", "stale_bank") == refreshed

        # Batch lookup & sharded listing
        many = await store_b.get_routes_many(conn, "tenant_a", ["legacy_bank", "shared_name", "missing"])
        assert set(many) == {"legacy_bank", "shared_name"}
        listed = await store_a.list_sharded_routes(conn, tenant_schema="tenant_a")
        assert {r.bank_id for r in listed} == {"shared_name", "colliding_bank", "race_bank", "stale_bank"}

        # Delete route invalidates cache and clears DB row; get_route(..., use_cache=False) clears stale cache
        await store_a.delete_route(conn, "tenant_a", "colliding_bank")
        assert store_a.cache.get("tenant_a", "colliding_bank") is None
        assert store_b.is_sharded_sync("tenant_a", "colliding_bank") is False

        store_a.cache.put(BankRoute("tenant_a", "deleted_elsewhere", "shared", None))
        assert await store_a.get_route(conn, "tenant_a", "deleted_elsewhere", use_cache=False) is None
        assert store_a.cache.get("tenant_a", "deleted_elsewhere") is None

        # Negative cache avoids repeated DB queries for un-routed banks while cache.get() stays None
        cached_store = RouteStore(
            ShardingConfig(mode="all_new", route_cache_ttl_seconds=30.0, database_url=pg_db_url)
        )
        try:
            sync_calls = 0
            orig_sync_query = cached_store._sync_query_route

            def _counting_sync_query(url: str, schema: str, bid: str):
                nonlocal sync_calls
                sync_calls += 1
                return orig_sync_query(url, schema, bid)

            cached_store._sync_query_route = _counting_sync_query  # type: ignore[method-assign]
            assert cached_store.get_route_sync("tenant_a", "never_created_bank") is None
            assert cached_store.cache.get("tenant_a", "never_created_bank") is None
            assert cached_store.get_route_sync("tenant_a", "never_created_bank") is None
            assert sync_calls == 1

            # get_route_or_tombstone must refresh a stale negative cache entry immediately in-process
            cached_store.cache.put_missing("tenant_a", "shared_name")
            found_route, is_del = await cached_store.get_route_or_tombstone(conn, "tenant_a", "shared_name")
            assert found_route == route_a and is_del is False
            assert cached_store.cache.get("tenant_a", "shared_name") == route_a

            # Persistent psycopg2 connection is reused across distinct bank misses
            assert cached_store.get_route_sync("tenant_a", "shared_name") == route_a
            conn_after_first = cached_store._sync_conn
            assert conn_after_first is not None and not conn_after_first.closed
            assert cached_store.get_route_sync("tenant_a", "legacy_bank") == legacy_route
            assert cached_store._sync_conn is conn_after_first
        finally:
            cached_store.close()
            assert cached_store._sync_conn is None

        # pg0:// URLs resolve synchronously when the embedded pg0 instance is running
        fake_pg0_info = type("_Pg0Info", (), {"running": True, "uri": pg_db_url})()
        fake_pg0_cls = lambda **_: type("_FakePg0", (), {"info": lambda self: fake_pg0_info})()  # noqa: E731
        monkeypatch.setattr("pg0.Pg0", fake_pg0_cls)
        store_pg0 = RouteStore(
            ShardingConfig(mode="all_new", route_cache_ttl_seconds=0.0),
            sync_db_url_provider=lambda: "pg0://live-instance",
        )
        try:
            assert store_pg0.is_sharded_sync("tenant_a", "shared_name") is True
        finally:
            store_pg0.close()
            monkeypatch.undo()
    finally:
        store_a.close()
        store_b.close()
        await conn.close()


def test_route_store_sync_lookup_timeout_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    """Sync route lookup timeouts, connection errors, or missing URL fail closed with StoreWriteUnavailable (HTTP 503)."""
    from hindsight_api.engine.memories.base import StoreWriteUnavailable
    from pg_bank_sharding.router import _SYNC_UNAVAILABLE

    # Missing DB URL must fail closed rather than treating sharded banks as shared
    store_no_url = RouteStore(ShardingConfig(mode="all_new", route_cache_ttl_seconds=30.0))
    try:
        with pytest.raises(StoreWriteUnavailable) as no_url_exc:
            store_no_url.get_route_sync("tenant_cold", "missing-bank")
        assert no_url_exc.value.retry_after == 5
    finally:
        store_no_url.close()

    store = RouteStore(
        ShardingConfig(mode="all_new", route_cache_ttl_seconds=30.0),
        sync_db_url_provider=lambda: "postgresql://postgres:postgres@127.0.0.1:5432/postgres",
    )
    try:
        def _raise_timeout(*_args, **_kwargs) -> BankRoute | None:
            raise TimeoutError("simulated slow db")

        monkeypatch.setattr(store, "_sync_query_route", _raise_timeout)
        with pytest.raises(StoreWriteUnavailable) as exc_info:
            store.get_route_sync("tenant_cold", "missing-bank")
        assert exc_info.value.retry_after == 5

        monkeypatch.setattr(store, "_sync_query_route", lambda *_args, **_kwargs: _SYNC_UNAVAILABLE)
        with pytest.raises(StoreWriteUnavailable) as unavail_exc:
            store.get_route_sync("tenant_cold", "unstarted-pg0-bank")
        assert unavail_exc.value.retry_after == 5
    finally:
        store.close()
