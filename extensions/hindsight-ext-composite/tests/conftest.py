"""Shared PostgreSQL fixtures, revision builders, and query helpers for hindsight-ext-composite tests."""

from __future__ import annotations

import asyncio
import os
import sys
import types
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

sys.modules["_omh_composite_conftest"] = sys.modules[__name__]


@contextmanager
def temp_db(admin_url: str, prefix: str = "omh_comp") -> Iterator[str]:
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
def pg_server_url() -> Iterator[str]:
    if env_url := os.getenv("OMH_TEST_POSTGRES_URL", "").strip():
        yield env_url
        return
    from hindsight_api.pg0 import EmbeddedPostgres

    pg0 = EmbeddedPostgres(name=f"omh-composite-suite-{os.getpid()}")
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
        yield db_url


def write_revision(
    versions_dir: Path, *, filename: str, revision: str, upgrade_sql: str, down_revision: str | None = None
) -> None:
    versions_dir.mkdir(parents=True, exist_ok=True)
    (versions_dir / filename).write_text(
        f"from alembic import op\nrevision = {revision!r}\ndown_revision = {down_revision!r}\n"
        f"branch_labels = None\ndepends_on = None\n\ndef upgrade() -> None:\n    op.execute({upgrade_sql!r})\n\n"
        "def downgrade() -> None:\n    pass\n",
        encoding="utf-8",
    )


def register_temp_module(monkeypatch: pytest.MonkeyPatch, prefix: str = "_omh_mod", **attrs: Any) -> str:
    mod_name = f"{prefix}_{uuid.uuid4().hex[:8]}"
    mod = types.ModuleType(mod_name)
    for k, v in attrs.items():
        setattr(mod, k, v)
    monkeypatch.setitem(sys.modules, mod_name, mod)
    return mod_name


def query_scalar(db_url: str, sql: str, *, read_write: bool = False) -> Any:
    eng = create_engine(db_url, poolclass=NullPool)
    try:
        with eng.connect() as conn:
            if read_write:
                conn.execute(text("SET TRANSACTION READ WRITE"))
            return conn.execute(text(sql)).scalar()
    finally:
        eng.dispose()


def query_scalars(db_url: str, sql: str) -> list[Any]:
    eng = create_engine(db_url, poolclass=NullPool)
    try:
        with eng.connect() as conn:
            return list(conn.execute(text(sql)).scalars().all())
    finally:
        eng.dispose()
