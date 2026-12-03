"""Real PostgreSQL integration tests for run_extension_migrations()."""

from __future__ import annotations

import asyncio
import threading
import time
from pathlib import Path

import pytest
from _omh_composite_conftest import query_scalar, query_scalars, temp_db, write_revision
from fastapi import APIRouter
from hindsight_api.extensions import HttpExtension
from hindsight_api.extensions.loader import collect_alembic_version_locations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from hindsight_ext_composite import CompositeHttpExtension
from hindsight_ext_composite.migrations import OMH_ADVISORY_LOCK_CLASSID, compute_advisory_lock_objid, run_extension_migrations


def _migrating_http_ext(pkg_id: str, versions_dir: Path) -> HttpExtension:
    class _Ext(HttpExtension):
        def get_router(self, memory) -> APIRouter:
            return APIRouter()

        async def on_startup(self) -> None:
            await run_extension_migrations(pkg_id, version_locations=versions_dir)

    return _Ext({})


async def test_package_switchover_a_plus_b_to_b_plus_c_preserves_core_alembic_version(
    pg_db_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    engine = create_engine(pg_db_url, poolclass=NullPool)
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL PRIMARY KEY)"))
            conn.execute(text("INSERT INTO alembic_version (version_num) VALUES ('core_rev_v130')"))
    finally:
        engine.dispose()

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
    ext_a_dir, ext_b_dir, ext_c_dir = tmp_path / "ext_a", tmp_path / "ext_b", tmp_path / "ext_c"
    write_revision(ext_a_dir, filename="0001_a.py", revision="a_0001", upgrade_sql="CREATE TABLE ext_a_items (id TEXT PRIMARY KEY)")
    write_revision(ext_b_dir, filename="0001_b.py", revision="b_0001", upgrade_sql="CREATE TABLE ext_b_items (id TEXT PRIMARY KEY)")

    comp_ab = CompositeHttpExtension(children=[_migrating_http_ext("pkg_a", ext_a_dir), _migrating_http_ext("pkg_b", ext_b_dir)])
    assert CompositeHttpExtension.alembic_version_locations() == [] and collect_alembic_version_locations() == []
    await comp_ab.on_startup()

    write_revision(ext_b_dir, filename="0002_b.py", revision="b_0002", down_revision="b_0001", upgrade_sql="ALTER TABLE ext_b_items ADD COLUMN note TEXT")
    write_revision(ext_c_dir, filename="0001_c.py", revision="c_0001", upgrade_sql="CREATE TABLE ext_c_items (id TEXT PRIMARY KEY)")
    await CompositeHttpExtension(children=[_migrating_http_ext("pkg_b", ext_b_dir), _migrating_http_ext("pkg_c", ext_c_dir)]).on_startup()

    for tbl, expected in (
        ("alembic_version", ["core_rev_v130"]),
        ("alembic_version_ext_pkg_a", ["a_0001"]),
        ("alembic_version_ext_pkg_b", ["b_0002"]),
        ("alembic_version_ext_pkg_c", ["c_0001"]),
    ):
        assert query_scalars(pg_db_url, f"SELECT version_num FROM {tbl}") == expected
    assert query_scalars(pg_db_url, "SELECT column_name FROM information_schema.columns WHERE table_name = 'ext_b_items' ORDER BY ordinal_position") == ["id", "note"]
    assert query_scalar(pg_db_url, "SELECT to_regclass('public.ext_c_items')") == "ext_c_items"


async def test_dedicated_ext_database_url_isolates_from_core_db(
    pg_server_url: str, pg_db_url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with temp_db(pg_server_url, "omh_billing") as billing_db_url:
        billing_versions = tmp_path / "billing_versions"
        write_revision(billing_versions, filename="0001_billing.py", revision="bill_0001", upgrade_sql="CREATE TABLE ext_billing_ledger (id TEXT PRIMARY KEY)")
        monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
        monkeypatch.setenv("HINDSIGHT_API_MIGRATION_DATABASE_URL", pg_db_url)
        monkeypatch.setenv("EXT_BILLING_DATABASE_URL", billing_db_url)

        assert await run_extension_migrations("billing", version_locations=billing_versions) == "alembic_version_ext_billing"
        assert query_scalar(pg_db_url, "SELECT to_regclass('public.ext_billing_ledger')") is None
        assert query_scalar(billing_db_url, "SELECT to_regclass('public.ext_billing_ledger')") == "ext_billing_ledger"
        assert query_scalars(billing_db_url, "SELECT version_num FROM alembic_version_ext_billing") == ["bill_0001"]


async def test_two_arg_advisory_lock_coordinates_concurrent_startup_and_ignores_core_lock(
    pg_db_url: str, tmp_path: Path
) -> None:
    versions_dir, versions_v2 = tmp_path / "lock_versions", tmp_path / "lock_versions_2"
    write_revision(versions_dir, filename="0001_lock.py", revision="lock_0001", upgrade_sql="CREATE TABLE ext_lock_check (id INT PRIMARY KEY)")
    write_revision(versions_v2, filename="0001_lock2.py", revision="lock2_0001", upgrade_sql="CREATE TABLE ext_lock_check_2 (id INT PRIMARY KEY)")

    objid, objid2 = compute_advisory_lock_objid("lockpkg"), compute_advisory_lock_objid("lockpkg_wait")
    lock_eng = create_engine(pg_db_url, poolclass=NullPool)
    try:
        with lock_eng.connect() as core_conn:
            assert core_conn.execute(text("SELECT pg_try_advisory_lock(:id)"), {"id": objid}).scalar() is True
            core_conn.commit()
            try:
                await run_extension_migrations("lockpkg", version_locations=versions_dir, database_url=pg_db_url, poll_interval_secs=0.05)
            finally:
                core_conn.execute(text("SELECT pg_advisory_unlock(:id)"), {"id": objid})
                core_conn.commit()

        with lock_eng.connect() as holder_conn:
            assert holder_conn.execute(text("SELECT pg_try_advisory_lock(:c, :o)"), {"c": OMH_ADVISORY_LOCK_CLASSID, "o": objid2}).scalar() is True
            holder_conn.commit()
            lock_rows = holder_conn.execute(
                text("SELECT classid, objid, objsubid FROM pg_locks WHERE locktype = 'advisory' AND classid = :c AND objid = :o AND granted"),
                {"c": OMH_ADVISORY_LOCK_CLASSID, "o": objid2},
            ).fetchall()
            assert lock_rows == [(OMH_ADVISORY_LOCK_CLASSID, objid2, 2)]
            holder_conn.commit()

            done, errors = threading.Event(), []

            def _worker() -> None:
                try:
                    asyncio.run(run_extension_migrations("lockpkg_wait", version_locations=versions_v2, database_url=pg_db_url, poll_interval_secs=0.05))
                except BaseException as exc:  # pragma: no cover
                    errors.append(exc)
                finally:
                    done.set()

            threading.Thread(target=_worker, daemon=True).start()
            time.sleep(0.25)
            assert not done.is_set()
            holder_conn.execute(text("SELECT pg_advisory_unlock(:c, :o)"), {"c": OMH_ADVISORY_LOCK_CLASSID, "o": objid2})
            holder_conn.commit()
            assert done.wait(timeout=10.0) and not errors
    finally:
        lock_eng.dispose()


async def test_readonly_session_schema_and_multiple_heads_and_rolling_resolution(
    pg_server_url: str, pg_db_url: str, tmp_path: Path
) -> None:
    db_name = make_url(pg_db_url).database
    admin_eng = create_engine(pg_server_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with admin_eng.connect() as conn:
            conn.execute(text(f'ALTER DATABASE "{db_name}" SET default_transaction_read_only = on'))
    finally:
        admin_eng.dispose()

    dir1, dir2 = tmp_path / "head_one", tmp_path / "head_two"
    write_revision(dir1, filename="0001_h1.py", revision="h1_0001", upgrade_sql="CREATE TABLE ext_ro_one (id TEXT PRIMARY KEY)")
    write_revision(dir2, filename="0001_h2.py", revision="h2_0001", upgrade_sql="CREATE TABLE ext_ro_two (id TEXT PRIMARY KEY)")

    assert await run_extension_migrations("ro_pkg", version_locations=[dir1, dir2], schema="ext_ro_schema", database_url=pg_db_url) == "alembic_version_ext_ro_pkg"
    (dir2 / "0001_h2.py").unlink()
    assert await run_extension_migrations("ro_pkg", version_locations=[dir1], schema="ext_ro_schema", database_url=pg_db_url) == "alembic_version_ext_ro_pkg"
    assert query_scalar(pg_db_url, "SELECT to_regclass('ext_ro_schema.ext_ro_one')", read_write=True) == "ext_ro_schema.ext_ro_one"
    assert query_scalar(pg_db_url, "SELECT to_regclass('ext_ro_schema.ext_ro_two')", read_write=True) == "ext_ro_schema.ext_ro_two"
