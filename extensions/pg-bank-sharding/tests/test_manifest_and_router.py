"""Tests for pg-bank-sharding manifest, Alembic migration, and RouteStore."""

from __future__ import annotations

import asyncio

import pytest
from _omh_sharding_conftest import pg_conn
from hindsight_ext_composite.migrations import run_extension_migrations

from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import (
    DEFAULT_ROUTE_CACHE_TTL_SECONDS,
    BankRoute,
    RouteCache,
    RouteStore,
    ShardingConfig,
    make_table_resolver,
)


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
    assert make_table_resolver("tenant_a", None)("memory_units") == '"tenant_a"."memory_units"'
    assert DEFAULT_ROUTE_CACHE_TTL_SECONDS == 0.0
    with pytest.raises(ValueError):
        ShardingConfig.from_env({"EXT_PG_BANK_SHARDING_MODE": "invalid"})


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
    assert disabled.enabled is False and disabled.get("s1", "b1") is None


@pytest.mark.parametrize(
    ("env", "expected_mode", "expected_ttl", "checks"),
    [
        ({}, "all_new", 0.0, [("public", True)]),
        ({"EXT_PG_BANK_SHARDING_MODE": "none"}, "none", 0.0, [("public", False)]),
        (
            {
                "EXT_PG_BANK_SHARDING_MODE": "allowlist",
                "EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST": "tenant_a, tenant_b",
                "EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS": "30",
            },
            "allowlist",
            30.0,
            [("tenant_a", True), ("tenant_c", False)],
        ),
    ],
)
def test_sharding_config_modes(
    env: dict[str, str], expected_mode: str, expected_ttl: float, checks: list[tuple[str, bool]]
) -> None:
    cfg = ShardingConfig.from_env(env)
    assert cfg.mode == expected_mode and cfg.route_cache_ttl_seconds == expected_ttl
    for tenant, expected in checks:
        assert cfg.should_shard_new_bank(tenant) is expected


async def test_route_store_lifecycle_legacy_isolation_and_open_tx_safety(
    pg_db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. Worker degradation check before extension migration runs (including inside open PG transactions)
    store_unmigrated = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn:
            assert await store_unmigrated.get_route(conn, "public", "any_bank") is None
            assert await store_unmigrated.get_routes_many(conn, "public", ["any_bank"]) == {}
            assert await store_unmigrated.list_sharded_routes(conn, tenant_schema="public") == []
            async with conn.transaction():
                assert await store_unmigrated.get_route(conn, "public", "tx_bank") is None
                assert await store_unmigrated.get_routes_many(conn, "public", ["tx_bank"]) == {}
                assert await store_unmigrated.list_sharded_routes(conn) == []
                await store_unmigrated.delete_route(conn, "public", "any_bank")
                await store_unmigrated.delete_shared_route(conn, "public", "any_bank")
                assert await conn.fetchval("SELECT 1") == 1
    finally:
        store_unmigrated.close()

    # 2. Run isolated Alembic migration for _omh_pg_bank_sharding.bank_storage_routes
    version_table = await run_extension_migrations(
        MANIFEST.id, version_locations=MIGRATIONS_VERSIONS_DIR, schema=MANIFEST.migration_schema, database_url=pg_db_url
    )
    assert version_table == "alembic_version_ext_pg_bank_sharding"

    store_cached = RouteStore(ShardingConfig(mode="all_new", route_cache_ttl_seconds=30.0))
    store_uncached = RouteStore(ShardingConfig(mode="all_new", route_cache_ttl_seconds=0.0))
    try:
        async with pg_conn(pg_db_url) as conn:
            for schema in ("tenant_a", "tenant_b"):
                await conn.execute(f'CREATE SCHEMA "{schema}"')
                await conn.execute(f'CREATE TABLE "{schema}".banks (bank_id TEXT PRIMARY KEY)')

            # Legacy bank already in tenant_a.banks stays shared
            await conn.execute('INSERT INTO "tenant_a".banks (bank_id) VALUES ($1)', "legacy_bank")
            legacy_route = await store_cached.ensure_route(conn, "tenant_a", "legacy_bank")
            assert (legacy_route.backend, legacy_route.is_sharded, legacy_route.table_prefix) == ("shared", False, None)
            assert store_cached.known_backend("tenant_a", "legacy_bank") == "shared"

            # Identical bank_id across tenant_a and tenant_b get distinct 13-char prefixes
            route_a = await store_cached.ensure_route(conn, "tenant_a", "shared_name")
            route_b = await store_cached.ensure_route(conn, "tenant_b", "shared_name")
            assert route_a.is_sharded and route_b.is_sharded and route_a.table_prefix != route_b.table_prefix
            assert route_a.table_prefix is not None and route_a.table_prefix.startswith("bank_") and len(route_a.table_prefix) == 13
            assert store_cached.known_backend("tenant_a", "shared_name") == "sharded"

            # Policy flip to 'none' does not re-route committed sharded bank
            store_none = RouteStore(ShardingConfig(mode="none"))
            try:
                assert await store_none.ensure_route(conn, "tenant_a", "shared_name") == route_a
            finally:
                store_none.close()

            # Prefix collision retry
            tokens = iter([route_a.table_prefix.removeprefix("bank_"), "cafebabe"])
            monkeypatch.setattr("pg_bank_sharding.router.secrets.token_hex", lambda _: next(tokens))
            colliding_route = await store_cached.ensure_route(conn, "tenant_a", "colliding_bank")
            assert colliding_route.table_prefix == "bank_cafebabe"
            monkeypatch.undo()

            # Uncached RouteStore reads committed routes directly
            assert await store_uncached.get_route(conn, "tenant_a", "shared_name") == route_a
            assert await store_uncached.get_route(conn, "tenant_a", "legacy_bank") == legacy_route

            # Rolled-back tx must NOT poison cache / known_backends or abort on missing banks table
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
            async with pg_conn(pg_db_url) as c1, pg_conn(pg_db_url) as c2:
                r_c1, r_c2 = await asyncio.gather(
                    store_cached.ensure_route(c1, "tenant_a", "race_bank"),
                    store_uncached.ensure_route(c2, "tenant_a", "race_bank"),
                )
                assert r_c1 == r_c2 and r_c1.is_sharded

            # get_route(..., use_cache=False) refreshes stale cached 'shared' entry
            store_cached.cache.put(BankRoute("tenant_a", "stale_bank", "shared", None))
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

            # Negative cache under TTL>0 & get_route_or_tombstone refresh
            assert await store_cached.get_route(conn, "tenant_a", "never_created_bank") is None
            assert store_cached.cache.get_entry("tenant_a", "never_created_bank") == (True, None)
            store_cached.cache.put_missing("tenant_a", "shared_name")
            assert await store_cached.get_route_or_tombstone(conn, "tenant_a", "shared_name") == (route_a, False)
            assert store_cached.cache.get("tenant_a", "shared_name") == route_a

            # delete_shared_route: TTL>0 preserves 'shared' row; TTL<=0 deletes it for clean re-routing
            store_none_tmp = RouteStore(ShardingConfig(mode="none"))
            try:
                shared_reusable = await store_none_tmp.ensure_route(conn, "tenant_a", "reusable_shared", in_core_banks=False)
                assert shared_reusable.backend == "shared"
            finally:
                store_none_tmp.close()

            await store_cached.delete_shared_route(conn, "tenant_a", "reusable_shared")
            assert (await store_uncached.ensure_route(conn, "tenant_a", "reusable_shared", in_core_banks=False)).backend == "shared"

            await store_uncached.delete_shared_route(conn, "tenant_a", "reusable_shared")
            resharded = await store_uncached.ensure_route(conn, "tenant_a", "reusable_shared", in_core_banks=False)
            assert resharded.is_sharded and resharded.table_prefix is not None
    finally:
        store_cached.close()
        store_uncached.close()
