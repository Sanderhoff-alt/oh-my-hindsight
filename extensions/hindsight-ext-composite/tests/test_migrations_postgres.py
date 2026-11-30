"""Real PostgreSQL integration tests for run_extension_migrations()."""

from __future__ import annotations

import asyncio
import os
import threading
import time
import uuid
from pathlib import Path
from typing import Iterator

import pytest
from fastapi import APIRouter
from hindsight_api.extensions import HttpExtension
from hindsight_api.extensions.loader import collect_alembic_version_locations
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from hindsight_ext_composite import CompositeHttpExtension
from hindsight_ext_composite.migrations import (
    OMH_ADVISORY_LOCK_CLASSID,
    compute_advisory_lock_objid,
    run_extension_migrations,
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
    """Provide a live PostgreSQL server URL from OMH_TEST_POSTGRES_URL or embedded pg0."""
    env_url = os.getenv("OMH_TEST_POSTGRES_URL", "").strip()
    if env_url:
        yield env_url
        return

    from hindsight_api.pg0 import EmbeddedPostgres

    pg0 = EmbeddedPostgres(name=f"omh-composite-test-{os.getpid()}")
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
    db_name = f"omh_ext_test_{uuid.uuid4().hex[:12]}"
    db_url = _create_temp_database(pg_server_url, db_name)
    try:
        yield db_url
    finally:
        _drop_temp_database(pg_server_url, db_name)


def _write_revision(
    versions_dir: Path,
    *,
    filename: str,
    revision: str,
    down_revision: str | None,
    upgrade_sql: str,
) -> None:
    versions_dir.mkdir(parents=True, exist_ok=True)
    content = f'''"""revision {revision}"""
from alembic import op

revision = {revision!r}
down_revision = {down_revision!r}
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute({upgrade_sql!r})


def downgrade() -> None:
    pass
'''
    (versions_dir / filename).write_text(content, encoding="utf-8")


async def test_package_switchover_a_plus_b_to_b_plus_c_preserves_core_alembic_version(
    pg_db_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Seed simulated Hindsight core alembic_version row and confirm extensions never modify it.
    engine = create_engine(pg_db_url, poolclass=NullPool)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE alembic_version (version_num VARCHAR(32) NOT NULL PRIMARY KEY)"))
        conn.execute(text("INSERT INTO alembic_version (version_num) VALUES ('core_rev_v130')"))
    engine.dispose()

    monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)

    ext_a_dir = tmp_path / "ext_a_versions"
    ext_b_dir = tmp_path / "ext_b_versions"
    ext_c_dir = tmp_path / "ext_c_versions"

    _write_revision(
        ext_a_dir,
        filename="0001_a.py",
        revision="a_0001",
        down_revision=None,
        upgrade_sql="CREATE TABLE ext_a_items (id TEXT PRIMARY KEY)",
    )
    _write_revision(
        ext_b_dir,
        filename="0001_b.py",
        revision="b_0001",
        down_revision=None,
        upgrade_sql="CREATE TABLE ext_b_items (id TEXT PRIMARY KEY)",
    )

    class _PkgA(HttpExtension):
        def get_router(self, memory) -> APIRouter:
            return APIRouter()

        async def on_startup(self) -> None:
            await run_extension_migrations("pkg_a", version_locations=ext_a_dir)

    class _PkgB(HttpExtension):
        def get_router(self, memory) -> APIRouter:
            return APIRouter()

        async def on_startup(self) -> None:
            await run_extension_migrations("pkg_b", version_locations=ext_b_dir)

    class _PkgC(HttpExtension):
        def get_router(self, memory) -> APIRouter:
            return APIRouter()

        async def on_startup(self) -> None:
            await run_extension_migrations("pkg_c", version_locations=ext_c_dir)

    # Phase 1: A + B active
    comp_ab = CompositeHttpExtension(children=[_PkgA({}), _PkgB({})])
    assert CompositeHttpExtension.alembic_version_locations() == []
    assert collect_alembic_version_locations() == []
    await comp_ab.on_startup()

    # Phase 2: Switch to B + C (A removed leaving orphaned alembic_version_ext_pkg_a; B adds a column)
    _write_revision(
        ext_b_dir,
        filename="0002_b.py",
        revision="b_0002",
        down_revision="b_0001",
        upgrade_sql="ALTER TABLE ext_b_items ADD COLUMN note TEXT",
    )
    _write_revision(
        ext_c_dir,
        filename="0001_c.py",
        revision="c_0001",
        down_revision=None,
        upgrade_sql="CREATE TABLE ext_c_items (id TEXT PRIMARY KEY)",
    )

    comp_bc = CompositeHttpExtension(children=[_PkgB({}), _PkgC({})])
    await comp_bc.on_startup()

    verify_engine = create_engine(pg_db_url, poolclass=NullPool)
    try:
        with verify_engine.connect() as conn:
            core_revs = conn.execute(text("SELECT version_num FROM alembic_version")).scalars().all()
            assert core_revs == ["core_rev_v130"]

            a_revs = conn.execute(text("SELECT version_num FROM alembic_version_ext_pkg_a")).scalars().all()
            b_revs = conn.execute(text("SELECT version_num FROM alembic_version_ext_pkg_b")).scalars().all()
            c_revs = conn.execute(text("SELECT version_num FROM alembic_version_ext_pkg_c")).scalars().all()
            assert a_revs == ["a_0001"]
            assert b_revs == ["b_0002"]
            assert c_revs == ["c_0001"]

            b_cols = conn.execute(
                text(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_name = 'ext_b_items' ORDER BY ordinal_position"
                )
            ).scalars().all()
            assert b_cols == ["id", "note"]

            c_exists = conn.execute(text("SELECT to_regclass('public.ext_c_items')")).scalar()
            assert c_exists == "ext_c_items"
    finally:
        verify_engine.dispose()


async def test_dedicated_ext_database_url_isolates_from_core_db(
    pg_server_url: str,
    pg_db_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    billing_db_name = f"omh_billing_{uuid.uuid4().hex[:10]}"
    billing_db_url = _create_temp_database(pg_server_url, billing_db_name)
    try:
        billing_versions = tmp_path / "billing_versions"
        _write_revision(
            billing_versions,
            filename="0001_billing.py",
            revision="bill_0001",
            down_revision=None,
            upgrade_sql="CREATE TABLE ext_billing_ledger (id TEXT PRIMARY KEY)",
        )

        monkeypatch.setenv("HINDSIGHT_API_DATABASE_URL", pg_db_url)
        monkeypatch.setenv("HINDSIGHT_API_MIGRATION_DATABASE_URL", pg_db_url)
        monkeypatch.setenv("EXT_BILLING_DATABASE_URL", billing_db_url)

        table_name = await run_extension_migrations("billing", version_locations=billing_versions)
        assert table_name == "alembic_version_ext_billing"

        core_eng = create_engine(pg_db_url, poolclass=NullPool)
        bill_eng = create_engine(billing_db_url, poolclass=NullPool)
        try:
            with core_eng.connect() as conn:
                assert conn.execute(text("SELECT to_regclass('public.ext_billing_ledger')")).scalar() is None
            with bill_eng.connect() as conn:
                assert conn.execute(text("SELECT to_regclass('public.ext_billing_ledger')")).scalar() == "ext_billing_ledger"
                assert conn.execute(text("SELECT version_num FROM alembic_version_ext_billing")).scalars().all() == ["bill_0001"]
        finally:
            core_eng.dispose()
            bill_eng.dispose()
    finally:
        _drop_temp_database(pg_server_url, billing_db_name)


async def test_two_arg_advisory_lock_coordinates_concurrent_startup_and_ignores_core_lock(
    pg_db_url: str,
    tmp_path: Path,
) -> None:
    versions_dir = tmp_path / "lock_versions"
    _write_revision(
        versions_dir,
        filename="0001_lock.py",
        revision="lock_0001",
        down_revision=None,
        upgrade_sql="CREATE TABLE ext_lock_check (id INT PRIMARY KEY)",
    )

    objid = compute_advisory_lock_objid("lockpkg")
    lock_eng = create_engine(pg_db_url, poolclass=NullPool)
    try:
        # Step 1: Verify single-arg core lock (classid=0, objid=objid) does NOT block extension two-arg lock.
        with lock_eng.connect() as core_conn:
            assert core_conn.execute(text("SELECT pg_try_advisory_lock(:id)"), {"id": objid}).scalar() is True
            core_conn.commit()
            try:
                await run_extension_migrations(
                    "lockpkg",
                    version_locations=versions_dir,
                    database_url=pg_db_url,
                    poll_interval_secs=0.05,
                )
            finally:
                core_conn.execute(text("SELECT pg_advisory_unlock(:id)"), {"id": objid})
                core_conn.commit()

        # Step 2: Hold two-arg extension lock (0x4F4D48, objid) on conn 1, confirm migration waits until release.
        versions_v2 = tmp_path / "lock_versions_2"
        _write_revision(
            versions_v2,
            filename="0001_lock2.py",
            revision="lock2_0001",
            down_revision=None,
            upgrade_sql="CREATE TABLE ext_lock_check_2 (id INT PRIMARY KEY)",
        )
        objid2 = compute_advisory_lock_objid("lockpkg_wait")

        with lock_eng.connect() as holder_conn:
            acquired = holder_conn.execute(
                text("SELECT pg_try_advisory_lock(:classid, :objid)"),
                {"classid": OMH_ADVISORY_LOCK_CLASSID, "objid": objid2},
            ).scalar()
            assert acquired is True
            holder_conn.commit()

            lock_rows = holder_conn.execute(
                text(
                    "SELECT classid, objid, objsubid FROM pg_locks "
                    "WHERE locktype = 'advisory' AND classid = :classid AND objid = :objid AND granted"
                ),
                {"classid": OMH_ADVISORY_LOCK_CLASSID, "objid": objid2},
            ).fetchall()
            assert lock_rows == [(OMH_ADVISORY_LOCK_CLASSID, objid2, 2)]
            holder_conn.commit()

            done = threading.Event()
            errors: list[BaseException] = []

            def _worker() -> None:
                try:
                    asyncio.run(
                        run_extension_migrations(
                            "lockpkg_wait",
                            version_locations=versions_v2,
                            database_url=pg_db_url,
                            poll_interval_secs=0.05,
                        )
                    )
                except BaseException as exc:  # pragma: no cover
                    errors.append(exc)
                finally:
                    done.set()

            thread = threading.Thread(target=_worker, daemon=True)
            thread.start()
            time.sleep(0.25)
            assert not done.is_set(), "Migration should block while another replica holds (0x4F4D48, objid)"

            holder_conn.execute(
                text("SELECT pg_advisory_unlock(:classid, :objid)"),
                {"classid": OMH_ADVISORY_LOCK_CLASSID, "objid": objid2},
            )
            holder_conn.commit()

            assert done.wait(timeout=10.0), "Migration did not finish after advisory lock release"
            assert not errors
    finally:
        lock_eng.dispose()


async def test_readonly_session_schema_and_multiple_heads_and_rolling_resolution(
    pg_server_url: str,
    pg_db_url: str,
    tmp_path: Path,
) -> None:
    db_name = make_url(pg_db_url).database
    admin_eng = create_engine(pg_server_url, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        with admin_eng.connect() as conn:
            conn.execute(text(f'ALTER DATABASE "{db_name}" SET default_transaction_read_only = on'))
    finally:
        admin_eng.dispose()

    dir1 = tmp_path / "head_one"
    dir2 = tmp_path / "head_two"
    _write_revision(
        dir1,
        filename="0001_h1.py",
        revision="h1_0001",
        down_revision=None,
        upgrade_sql="CREATE TABLE ext_ro_one (id TEXT PRIMARY KEY)",
    )
    _write_revision(
        dir2,
        filename="0001_h2.py",
        revision="h2_0001",
        down_revision=None,
        upgrade_sql="CREATE TABLE ext_ro_two (id TEXT PRIMARY KEY)",
    )

    table = await run_extension_migrations(
        "ro_pkg",
        version_locations=[dir1, dir2],
        schema="ext_ro_schema",
        database_url=pg_db_url,
    )
    assert table == "alembic_version_ext_ro_pkg"

    # Simulate an older replica running against a database already stamped at a newer revision.
    (dir2 / "0001_h2.py").unlink()
    table_after_rollback = await run_extension_migrations(
        "ro_pkg",
        version_locations=[dir1],
        schema="ext_ro_schema",
        database_url=pg_db_url,
    )
    assert table_after_rollback == "alembic_version_ext_ro_pkg"

    verify_eng = create_engine(pg_db_url, poolclass=NullPool)
    try:
        with verify_eng.connect() as conn:
            conn.execute(text("SET TRANSACTION READ WRITE"))
            assert conn.execute(text("SELECT to_regclass('ext_ro_schema.ext_ro_one')")).scalar() == "ext_ro_schema.ext_ro_one"
            assert conn.execute(text("SELECT to_regclass('ext_ro_schema.ext_ro_two')")).scalar() == "ext_ro_schema.ext_ro_two"
    finally:
        verify_eng.dispose()
