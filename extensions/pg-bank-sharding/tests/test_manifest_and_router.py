"""Tests for pg-bank-sharding manifest, Alembic migration, and RouteStore."""

from __future__ import annotations

import asyncio

import pytest
from _omh_sharding_conftest import pg_conn
from hindsight_ext_composite.migrations import run_extension_migrations

from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import (
    BankRoute,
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
    with pytest.raises(ValueError):
        ShardingConfig.from_env({"EXT_PG_BANK_SHARDING_MODE": "invalid"})
    with pytest.raises(ValueError):
        ShardingConfig(pool_max_banks=-1)
    with pytest.raises(ValueError):
        ShardingConfig.from_env({"EXT_PG_BANK_SHARDING_POOL_MAX_BANKS": "-5"})

    default_cfg = ShardingConfig.from_env({})
    assert default_cfg.pool_max_banks == 200
    assert default_cfg.should_use_pooled_rollover() is True
    assert ShardingConfig(mode="auto", pool_max_banks=0).should_use_pooled_rollover() is False
    assert ShardingConfig(mode="none", pool_max_banks=200).should_use_pooled_rollover() is False
    assert ShardingConfig(mode="all_new", pool_max_banks=200).should_use_pooled_rollover() is False

    shared_r = BankRoute("public", "b1", "shared", None)
    pooled_r = BankRoute("public", "b2", "pooled", "pool_0001")
    ded_r = BankRoute("public", "b3", "sharded", "bank_deadbeef")
    assert (shared_r.has_prefix, shared_r.is_dedicated, shared_r.is_pooled, shared_r.uses_partial_vector_indexes) == (
        False, False, False, True
    )
    assert (pooled_r.has_prefix, pooled_r.is_dedicated, pooled_r.is_pooled, pooled_r.uses_partial_vector_indexes) == (
        True, False, True, True
    )
    assert (ded_r.has_prefix, ded_r.is_dedicated, ded_r.is_pooled, ded_r.uses_partial_vector_indexes) == (
        True, True, False, False
    )


@pytest.mark.parametrize(
    ("env", "expected_mode", "checks"),
    [
        ({}, "auto", [("public", False)]),
        ({"EXT_PG_BANK_SHARDING_MODE": "none"}, "none", [("public", False)]),
        (
            {
                "EXT_PG_BANK_SHARDING_MODE": "allowlist",
                "EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST": "tenant_a, tenant_b",
            },
            "allowlist",
            [("tenant_a", True), ("tenant_c", False)],
        ),
    ],
)
def test_sharding_config_modes(
    env: dict[str, str], expected_mode: str, checks: list[tuple[str, bool]]
) -> None:
    cfg = ShardingConfig.from_env(env)
    assert cfg.mode == expected_mode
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

    store_a = RouteStore(ShardingConfig(mode="all_new"))
    store_b = RouteStore(ShardingConfig(mode="all_new"))
    try:
        async with pg_conn(pg_db_url) as conn:
            for schema in ("tenant_a", "tenant_b"):
                await conn.execute(f'CREATE SCHEMA "{schema}"')
                await conn.execute(f'CREATE TABLE "{schema}".banks (bank_id TEXT PRIMARY KEY)')

            # Legacy bank already in tenant_a.banks stays shared
            await conn.execute('INSERT INTO "tenant_a".banks (bank_id) VALUES ($1)', "legacy_bank")
            legacy_route = await store_a.ensure_route(conn, "tenant_a", "legacy_bank")
            assert (legacy_route.backend, legacy_route.is_sharded, legacy_route.table_prefix) == ("shared", False, None)
            assert store_a.known_backend("tenant_a", "legacy_bank") == "shared"

            # Identical bank_id across tenant_a and tenant_b get distinct 13-char prefixes
            route_a = await store_a.ensure_route(conn, "tenant_a", "shared_name")
            route_b = await store_a.ensure_route(conn, "tenant_b", "shared_name")
            assert route_a.is_sharded and route_b.is_sharded and route_a.table_prefix != route_b.table_prefix
            assert route_a.table_prefix is not None and route_a.table_prefix.startswith("bank_") and len(route_a.table_prefix) == 13
            assert store_a.known_backend("tenant_a", "shared_name") == "sharded"

            # Policy flip to 'none' does not re-route committed sharded bank
            store_none = RouteStore(ShardingConfig(mode="none"))
            try:
                assert await store_none.ensure_route(conn, "tenant_a", "shared_name") == route_a
            finally:
                store_none.close()

            # Prefix collision retry
            tokens = iter([route_a.table_prefix.removeprefix("bank_"), "cafebabe"])
            monkeypatch.setattr("pg_bank_sharding.router.secrets.token_hex", lambda _: next(tokens))
            colliding_route = await store_a.ensure_route(conn, "tenant_a", "colliding_bank")
            assert colliding_route.table_prefix == "bank_cafebabe"
            monkeypatch.undo()

            # Independent RouteStore reads committed routes directly
            assert await store_b.get_route(conn, "tenant_a", "shared_name") == route_a
            assert await store_b.get_route(conn, "tenant_a", "legacy_bank") == legacy_route

            # Rolled-back tx must NOT poison known_backends or abort on missing banks table
            tx = conn.transaction()
            await tx.start()
            try:
                uncommitted = await store_a.ensure_route(conn, "schema_without_banks", "tx_rollback_bank")
                assert uncommitted.is_sharded is True
                assert store_a.known_backend("schema_without_banks", "tx_rollback_bank") is None
            finally:
                await tx.rollback()
            assert await store_a.get_route(conn, "schema_without_banks", "tx_rollback_bank") is None

            # Concurrent ensure_route across two independent connections converges on same prefix
            async with pg_conn(pg_db_url) as c1, pg_conn(pg_db_url) as c2:
                r_c1, r_c2 = await asyncio.gather(
                    store_a.ensure_route(c1, "tenant_a", "race_bank"),
                    store_b.ensure_route(c2, "tenant_a", "race_bank"),
                )
                assert r_c1 == r_c2 and r_c1.is_sharded

            # Direct DB route update is visible immediately via get_route
            await conn.execute(
                "INSERT INTO _omh_pg_bank_sharding.bank_storage_routes (tenant_schema, bank_id, backend, table_prefix) "
                "VALUES ('tenant_a', 'direct_bank', 'sharded', 'bank_faceb00c')"
            )
            refreshed = await store_a.get_route(conn, "tenant_a", "direct_bank")
            assert refreshed == BankRoute("tenant_a", "direct_bank", "sharded", "bank_faceb00c")

            # Batch lookup & sharded listing
            many = await store_b.get_routes_many(conn, "tenant_a", ["legacy_bank", "shared_name", "missing"])
            assert set(many) == {"legacy_bank", "shared_name"}
            listed = await store_a.list_sharded_routes(conn, tenant_schema="tenant_a")
            assert {r.bank_id for r in listed} == {"shared_name", "colliding_bank", "race_bank", "direct_bank"}

            # Delete sharded route writes tombstone and clears known_backend
            await store_a.delete_route(conn, "tenant_a", "colliding_bank")
            assert store_a.known_backend("tenant_a", "colliding_bank") is None
            assert await store_b.get_route(conn, "tenant_a", "colliding_bank") is None
            assert await store_a.get_route_or_tombstone(conn, "tenant_a", "shared_name") == (route_a, False)

            # delete_shared_route removes committed 'shared' row for clean re-routing
            store_none_tmp = RouteStore(ShardingConfig(mode="none"))
            try:
                shared_reusable = await store_none_tmp.ensure_route(conn, "tenant_a", "reusable_shared", in_core_banks=False)
                assert shared_reusable.backend == "shared"
            finally:
                store_none_tmp.close()

            await store_b.delete_shared_route(conn, "tenant_a", "reusable_shared")
            resharded = await store_b.ensure_route(conn, "tenant_a", "reusable_shared", in_core_banks=False)
            assert resharded.is_sharded and resharded.table_prefix is not None
    finally:
        store_a.close()
        store_b.close()
