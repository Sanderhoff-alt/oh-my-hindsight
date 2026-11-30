"""Unit tests for run_extension_migrations() URL fallback, dialect validation, and lock ids."""

from __future__ import annotations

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


def test_package_slug_and_version_table_naming() -> None:
    assert normalize_package_slug("Billing-Pro") == "billing_pro"
    assert version_table_name("billing-pro") == "alembic_version_ext_billing_pro"

    with pytest.raises(ValueError, match="non-empty"):
        normalize_package_slug("   ")
    with pytest.raises(ValueError, match="Invalid extension package identifier"):
        normalize_package_slug("1bad")
    with pytest.raises(ValueError, match="too long"):
        normalize_package_slug("a" * 50)


def test_advisory_lock_objid_is_signed_int32_and_deterministic() -> None:
    a1 = compute_advisory_lock_objid("billing")
    a2 = compute_advisory_lock_objid("billing")
    b1 = compute_advisory_lock_objid("audit")
    s1 = compute_advisory_lock_objid("billing", schema="tenant_x")

    assert OMH_ADVISORY_LOCK_CLASSID == 0x4F4D48
    assert a1 == a2
    assert 0 <= a1 <= 2_147_483_647
    assert 0 <= s1 <= 2_147_483_647
    assert a1 != b1
    assert a1 != s1


def test_resolve_extension_database_url_fallback_precedence() -> None:
    # 1. Control-plane fallback when extension DB vars are unset
    url = resolve_extension_database_url(
        "billing",
        environ={
            "HINDSIGHT_API_DATABASE_URL": "postgresql://core/db",
            "HINDSIGHT_API_MIGRATION_DATABASE_URL": "postgresql://core-direct/db",
        },
    )
    assert url == "postgresql://core-direct/db"

    url_core_only = resolve_extension_database_url(
        "billing",
        environ={"HINDSIGHT_API_DATABASE_URL": "postgresql://core/db"},
    )
    assert url_core_only == "postgresql://core/db"

    # 2. Extension-scoped DB must NOT inherit core HINDSIGHT_API_MIGRATION_DATABASE_URL
    ext_url = resolve_extension_database_url(
        "billing",
        environ={
            "EXT_BILLING_DATABASE_URL": "postgresql://billing/db",
            "HINDSIGHT_API_MIGRATION_DATABASE_URL": "postgresql://core-direct/db",
            "HINDSIGHT_API_DATABASE_URL": "postgresql://core/db",
        },
    )
    assert ext_url == "postgresql://billing/db"

    # 3. EXT_<PKG>_MIGRATION_DATABASE_URL overrides EXT_<PKG>_DATABASE_URL
    ext_mig_url = resolve_extension_database_url(
        "billing",
        environ={
            "EXT_BILLING_DATABASE_URL": "postgresql://billing-pooler/db",
            "EXT_BILLING_MIGRATION_DATABASE_URL": "postgresql://billing-direct/db",
        },
    )
    assert ext_mig_url == "postgresql://billing-direct/db"

    # 4. pg0 fallback resolves via context._memory_engine.db_url
    class _FakeEngine:
        db_url = "postgresql://hindsight:hindsight@127.0.0.1:54321/hindsight"

    class _FakeCtx:
        _memory_engine = _FakeEngine()
        _database_url = "pg0"

    assert (
        resolve_extension_database_url(
            "billing",
            environ={"HINDSIGHT_API_DATABASE_URL": "pg0?max_connections=300"},
            context=_FakeCtx(),
        )
        == "postgresql://hindsight:hindsight@127.0.0.1:54321/hindsight"
    )

    with pytest.raises(ValueError, match="EXT_BILLING_DATABASE_URL"):
        resolve_extension_database_url("billing", environ={})


def test_validate_postgresql_url_rejects_non_pg_and_normalizes_asyncpg() -> None:
    normalized = validate_postgresql_url("postgresql+asyncpg://user:pass@db.example.com:5432/app?ssl=require")
    assert normalized == "postgresql://user:pass@db.example.com:5432/app?sslmode=require"

    for bad_url in (
        "sqlite:///tmp/test.db",
        "oracle+oracledb://user:pass@host:1521/?service_name=FREEPDB1",
        "mysql://user:pass@host/db",
        "pg0",
        "pg0?max_connections=300",
        "pg0://custom",
        "",
    ):
        with pytest.raises(ValueError, match="PostgreSQL"):
            validate_postgresql_url(bad_url)


async def test_run_extension_migrations_fails_fast_on_non_pg_dialect(tmp_path) -> None:
    with pytest.raises(ValueError, match="PostgreSQL"):
        await run_extension_migrations(
            "billing",
            version_locations=tmp_path,
            database_url="oracle+oracledb://user:pass@localhost:1521/pdb1",
        )
