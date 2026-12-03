"""Self-managed PostgreSQL Alembic migration helper for extension packages."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from alembic import command
from alembic.config import Config
from alembic.script.revision import ResolutionError
from alembic.util.exc import CommandError
from hindsight_api.db_url import to_libpq_url
from hindsight_api.migrations import _alembic_lock
from hindsight_api.pg0 import parse_pg0_url
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

logger = logging.getLogger(__name__)

# ASCII "OMH": isolates extension advisory locks (classid=0x4F4D48, objsubid=2) from core migrations.
OMH_ADVISORY_LOCK_CLASSID = 0x4F4D48

_PKG_SLUG_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_VERSION_TABLE_PREFIX = "alembic_version_ext_"
_PG_MAX_IDENT_LEN = 63
_LOCK_POLL_INTERVAL_SECS = 0.25


def normalize_package_slug(pkg: str) -> str:
    """Normalize a package identifier into a safe PostgreSQL version-table suffix."""
    if not isinstance(pkg, str) or not pkg.strip():
        raise ValueError("Extension package identifier must be a non-empty string")
    slug = pkg.strip().lower().replace("-", "_")
    if not _PKG_SLUG_RE.fullmatch(slug):
        raise ValueError(
            f"Invalid extension package identifier {pkg!r}; expected alphanumeric characters starting with a letter"
        )
    if len(slug) > _PG_MAX_IDENT_LEN - len(_VERSION_TABLE_PREFIX):
        raise ValueError(
            f"Extension package identifier {pkg!r} is too long for PostgreSQL version table "
            f"({len(_VERSION_TABLE_PREFIX) + len(slug)} > {_PG_MAX_IDENT_LEN})"
        )
    return slug


def version_table_name(pkg: str) -> str:
    """Return the isolated Alembic version table name for an extension package."""
    return f"{_VERSION_TABLE_PREFIX}{normalize_package_slug(pkg)}"


def compute_advisory_lock_objid(pkg: str, schema: str | None = None) -> int:
    """Compute a deterministic signed 32-bit advisory lock objid for ``(0x4F4D48, objid)``."""
    digest = hashlib.sha256(f"{normalize_package_slug(pkg)}:{schema or 'public'}".encode()).digest()[:4]
    return int.from_bytes(digest, "big") & 0x7FFFFFFF


def _is_pg0_marker(url: str) -> bool:
    return parse_pg0_url(url.strip()).is_pg0


def resolve_extension_database_url(
    pkg: str, *, environ: Mapping[str, str] | None = None, database_url: str | None = None,
    migration_database_url: str | None = None, context: Any | None = None,
) -> str:
    """Resolve extension migration URL with control-plane fallback."""
    env = os.environ if environ is None else environ
    pkg_upper = normalize_package_slug(pkg).upper()

    for candidate in (
        migration_database_url, database_url,
        env.get(f"EXT_{pkg_upper}_MIGRATION_DATABASE_URL"),
        env.get(f"EXT_{pkg_upper}_DATABASE_URL"),
        env.get("HINDSIGHT_API_MIGRATION_DATABASE_URL"),
    ):
        if candidate and candidate.strip():
            return candidate.strip()

    core_db = env.get("HINDSIGHT_API_DATABASE_URL", "").strip()
    engine = getattr(context, "_memory_engine", None) if context is not None else None
    for candidate in (core_db, getattr(engine, "db_url", None) if engine else None, getattr(context, "_database_url", None) if context else None):
        if isinstance(candidate, str) and candidate.strip() and not _is_pg0_marker(candidate):
            return candidate.strip()

    if core_db:
        return core_db
    raise ValueError(f"No database URL resolved for extension {pkg!r}; set EXT_{pkg_upper}_DATABASE_URL or HINDSIGHT_API_DATABASE_URL")


def validate_postgresql_url(raw_url: str) -> str:
    """Normalize a PostgreSQL URL for sync psycopg2 Alembic and fail fast on non-PG dialects."""
    if not raw_url or not raw_url.strip():
        raise ValueError("Extension migrations require a non-empty PostgreSQL URL")
    if _is_pg0_marker(raw_url):
        raise ValueError("Extension migrations require a resolved PostgreSQL URL, got unresolved 'pg0' marker")

    normalized = to_libpq_url(raw_url.strip())
    try:
        dialect_name = make_url(normalized).get_dialect().name
    except Exception as exc:
        raise ValueError(f"Unsupported or invalid database URL for extension migrations: {exc}") from exc
    if dialect_name != "postgresql":
        raise ValueError(f"Extension migrations support PostgreSQL only; got dialect {dialect_name!r}")
    return normalized


def _resolve_alembic_paths(
    version_locations: str | Path | Sequence[str | Path] | None,
    script_location: str | Path | None,
) -> tuple[str, list[str] | None]:
    default_env = Path(__file__).resolve().parent / "_alembic_env"
    if version_locations is not None:
        raw = [version_locations] if isinstance(version_locations, (str, Path)) else list(version_locations)
        locs = [str(Path(loc).resolve()) for loc in raw]
        for loc in locs:
            if not Path(loc).is_dir():
                raise FileNotFoundError(f"Extension Alembic version location does not exist: {loc}")
        chosen_script = str(Path(script_location).resolve()) if script_location else str(default_env)
        if not Path(chosen_script).is_dir():
            raise FileNotFoundError(f"Alembic script location does not exist: {chosen_script}")
        return chosen_script, locs

    if script_location is not None:
        script_dir = Path(script_location).resolve()
        if not script_dir.is_dir():
            raise FileNotFoundError(f"Extension migration directory does not exist: {script_dir}")
        return (str(script_dir), None) if (script_dir / "env.py").is_file() else (str(default_env), [str(script_dir)])

    raise ValueError("Either 'version_locations' or 'script_location' must be provided")


def run_extension_migrations_sync(
    pkg: str, *, version_locations: str | Path | Sequence[str | Path] | None = None,
    script_location: str | Path | None = None, schema: str | None = None,
    database_url: str | None = None, migration_database_url: str | None = None,
    environ: Mapping[str, str] | None = None, context: Any | None = None,
    poll_interval_secs: float = _LOCK_POLL_INTERVAL_SECS,
) -> str:
    """Synchronously run isolated Alembic migrations for extension ``pkg`` on PostgreSQL."""
    slug = normalize_package_slug(pkg)
    table_name = version_table_name(slug)
    pg_url = validate_postgresql_url(
        resolve_extension_database_url(slug, environ=environ, database_url=database_url, migration_database_url=migration_database_url, context=context)
    )
    alembic_script, explicit_locations = _resolve_alembic_paths(version_locations, script_location)

    alembic_cfg = Config()
    opts: dict[str, str] = {
        "script_location": alembic_script, "sqlalchemy.url": pg_url, "path_separator": "os",
        "omh.version_table": table_name, "version_table": table_name,
    }
    if explicit_locations is not None:
        opts["version_locations"] = os.pathsep.join(explicit_locations)
    if schema:
        opts["omh.target_schema"] = opts["target_schema"] = schema
    for k, v in opts.items():
        alembic_cfg.set_main_option(k, v.replace("%", "%%"))

    lock_params = {"classid": OMH_ADVISORY_LOCK_CLASSID, "objid": compute_advisory_lock_objid(slug, schema=schema)}
    engine = create_engine(pg_url, poolclass=NullPool)
    try:
        with engine.connect() as conn:
            while True:
                acquired = conn.execute(text("SELECT pg_try_advisory_lock(:classid, :objid)"), lock_params).scalar()
                conn.commit()
                if acquired:
                    break
                time.sleep(poll_interval_secs)

            try:
                try:
                    with _alembic_lock:
                        command.upgrade(alembic_cfg, "heads")
                except (ResolutionError, CommandError) as exc:
                    if isinstance(exc, CommandError) and not isinstance(exc.__cause__, ResolutionError):
                        raise
                    logger.warning(
                        "Extension %s database version table %s is at a newer revision than this code knows "
                        "about; skipping migration during rolling deployment: %s",
                        slug, table_name, exc,
                    )
            finally:
                try:
                    conn.rollback()
                except Exception:
                    logger.warning("Failed to rollback extension migration lock connection", exc_info=True)
                try:
                    conn.execute(text("SELECT pg_advisory_unlock(:classid, :objid)"), lock_params)
                    conn.commit()
                except Exception:
                    logger.error(
                        "Failed to release extension advisory lock (%s, %s)",
                        OMH_ADVISORY_LOCK_CLASSID, lock_params["objid"], exc_info=True,
                    )
    finally:
        engine.dispose()

    return table_name


async def run_extension_migrations(
    pkg: str,
    *,
    version_locations: str | Path | Sequence[str | Path] | None = None,
    script_location: str | Path | None = None,
    schema: str | None = None,
    database_url: str | None = None,
    migration_database_url: str | None = None,
    environ: Mapping[str, str] | None = None,
    context: Any | None = None,
    poll_interval_secs: float = _LOCK_POLL_INTERVAL_SECS,
) -> str:
    """Async entrypoint for ``Extension.on_startup()``, executing Alembic via ``asyncio.to_thread``."""
    return await asyncio.to_thread(
        run_extension_migrations_sync, pkg,
        version_locations=version_locations, script_location=script_location, schema=schema,
        database_url=database_url, migration_database_url=migration_database_url,
        environ=environ, context=context, poll_interval_secs=poll_interval_secs,
    )
