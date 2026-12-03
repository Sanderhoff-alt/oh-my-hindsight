"""Unit tests for run_extension_migrations() URL fallback, dialect validation, and lock ids."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from hindsight_ext_composite.migrations import (
    OMH_ADVISORY_LOCK_CLASSID,
    compute_advisory_lock_objid,
    normalize_package_slug,
    resolve_extension_database_url,
    run_extension_migrations,
    validate_postgresql_url,
    version_table_name,
)


def test_package_slug_version_table_and_advisory_lock() -> None:
    assert normalize_package_slug("Billing-Pro") == "billing_pro"
    assert version_table_name("billing-pro") == "alembic_version_ext_billing_pro"
    for bad_slug, pat in (("   ", "non-empty"), ("1bad", "Invalid extension package identifier"), ("a" * 50, "too long")):
        with pytest.raises(ValueError, match=pat):
            normalize_package_slug(bad_slug)

    a1, a2 = compute_advisory_lock_objid("billing"), compute_advisory_lock_objid("billing")
    b1, s1 = compute_advisory_lock_objid("audit"), compute_advisory_lock_objid("billing", schema="tenant_x")
    assert OMH_ADVISORY_LOCK_CLASSID == 0x4F4D48 and a1 == a2
    assert 0 <= a1 <= 2_147_483_647 and 0 <= s1 <= 2_147_483_647
    assert a1 != b1 and a1 != s1


@pytest.mark.parametrize(
    ("env", "use_ctx", "expected"),
    [
        ({"HINDSIGHT_API_DATABASE_URL": "postgresql://core/db", "HINDSIGHT_API_MIGRATION_DATABASE_URL": "postgresql://core-direct/db"}, False, "postgresql://core-direct/db"),
        ({"HINDSIGHT_API_DATABASE_URL": "postgresql://core/db"}, False, "postgresql://core/db"),
        (
            {"EXT_BILLING_DATABASE_URL": "postgresql://billing/db", "HINDSIGHT_API_MIGRATION_DATABASE_URL": "postgresql://core-direct/db", "HINDSIGHT_API_DATABASE_URL": "postgresql://core/db"},
            False,
            "postgresql://billing/db",
        ),
        (
            {"EXT_BILLING_DATABASE_URL": "postgresql://billing-pooler/db", "EXT_BILLING_MIGRATION_DATABASE_URL": "postgresql://billing-direct/db"},
            False,
            "postgresql://billing-direct/db",
        ),
        ({"HINDSIGHT_API_DATABASE_URL": "pg0?max_connections=300"}, True, "postgresql://hindsight:hindsight@127.0.0.1:54321/hindsight"),
    ],
)
def test_resolve_extension_database_url_fallback_precedence(env: dict[str, str], use_ctx: bool, expected: str) -> None:
    ctx = SimpleNamespace(_memory_engine=SimpleNamespace(db_url=expected), _database_url="pg0") if use_ctx else None
    assert resolve_extension_database_url("billing", environ=env, context=ctx) == expected


@pytest.mark.parametrize(
    "bad_url",
    [
        "sqlite:///tmp/test.db",
        "oracle+oracledb://user:pass@host:1521/?service_name=FREEPDB1",
        "mysql://user:pass@host/db",
        "pg0",
        "pg0?max_connections=300",
        "pg0://custom",
        "",
    ],
)
def test_validate_postgresql_url_rejects_bad_urls(bad_url: str) -> None:
    with pytest.raises(ValueError, match="PostgreSQL"):
        validate_postgresql_url(bad_url)


async def test_url_normalization_missing_env_and_non_pg_migration_rejection(tmp_path) -> None:
    with pytest.raises(ValueError, match="EXT_BILLING_DATABASE_URL"):
        resolve_extension_database_url("billing", environ={})
    assert validate_postgresql_url("postgresql+asyncpg://user:pass@db.example.com:5432/app?ssl=require") == (
        "postgresql://user:pass@db.example.com:5432/app?sslmode=require"
    )
    with pytest.raises(ValueError, match="PostgreSQL"):
        await run_extension_migrations("billing", version_locations=tmp_path, database_url="oracle+oracledb://user:pass@localhost:1521/pdb1")
