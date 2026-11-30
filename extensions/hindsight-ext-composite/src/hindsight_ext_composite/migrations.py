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
from sqlalchemy import create_engine, text
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import NullPool

from hindsight_api.db_url import to_libpq_url
from hindsight_api.migrations import _alembic_lock
from hindsight_api.pg0 import parse_pg0_url

logger = logging.getLogger(__name__)

# ASCII "OMH": isolates extension advisory locks (classid=0x4F4D48, objsubid=2)
# from Hindsight core migrations (classid=0, objsubid=1).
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
            f"Invalid extension package identifier {pkg!r}; "
            "expected alphanumeric characters starting with a letter"
        )
    max_slug_len = _PG_MAX_IDENT_LEN - len(_VERSION_TABLE_PREFIX)
    if len(slug) > max_slug_len:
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
    slug = normalize_package_slug(pkg)
    key = f"{slug}:{schema or 'public'}"
    digest = hashlib.sha256(key.encode("utf-8")).digest()[:4]
    return int.from_bytes(digest, "big") & 0x7FFFFFFF


def _is_pg0_marker(url: str) -> bool:
    return parse_pg0_url(url.strip()).is_pg0


def resolve_extension_database_url(
    pkg: str,
    *,
    environ: Mapping[str, str] | None = None,
    database_url: str | None = None,
    migration_database_url: str | None = None,
    context: Any | None = None,
) -> str:
    """Resolve extension migration URL with control-plane fallback.

    Precedence:
      1. Explicit ``migration_database_url`` / ``database_url`` arguments
      2. ``EXT_<PKG>_MIGRATION_DATABASE_URL`` / ``EXT_<PKG>_DATABASE_URL`` (never falls back to
         ``HINDSIGHT_API_MIGRATION_DATABASE_URL`` when the extension configures its own DB)
      3. ``HINDSIGHT_API_MIGRATION_DATABASE_URL`` / ``HINDSIGHT_API_DATABASE_URL``
      4. Resolved ``context._memory_engine.db_url`` or ``context._database_url`` (for ``pg0``)
    """
    if migration_database_url and migration_database_url.strip():
        return migration_database_url.strip()
    if database_url and database_url.strip():
        return database_url.strip()

    env = os.environ if environ is None else environ
    pkg_upper = normalize_package_slug(pkg).upper()

    ext_migration = env.get(f"EXT_{pkg_upper}_MIGRATION_DATABASE_URL", "").strip()
    if ext_migration:
        return ext_migration

    ext_db = env.get(f"EXT_{pkg_upper}_DATABASE_URL", "").strip()
    if ext_db:
        return ext_db

    core_migration = env.get("HINDSIGHT_API_MIGRATION_DATABASE_URL", "").strip()
    if core_migration:
        return core_migration

    core_db = env.get("HINDSIGHT_API_DATABASE_URL", "").strip()
    if core_db and not _is_pg0_marker(core_db):
        return core_db

    if context is not None:
        engine = getattr(context, "_memory_engine", None)
        engine_url = getattr(engine, "db_url", None) if engine is not None else None
        if isinstance(engine_url, str) and engine_url.strip() and not _is_pg0_marker(engine_url):
            return engine_url.strip()
        ctx_url = getattr(context, "_database_url", None)
        if isinstance(ctx_url, str) and ctx_url.strip() and not _is_pg0_marker(ctx_url):
            return ctx_url.strip()

    if core_db:
        return core_db

    raise ValueError(
        f"No database URL resolved for extension {pkg!r}; set EXT_{pkg_upper}_DATABASE_URL "
        "or HINDSIGHT_API_DATABASE_URL"
    )


def validate_postgresql_url(raw_url: str) -> str:
    """Normalize a PostgreSQL URL for sync psycopg2 Alembic and fail fast on non-PG dialects."""
    if not raw_url or not raw_url.strip():
        raise ValueError("Extension migrations require a non-empty PostgreSQL URL")
    if _is_pg0_marker(raw_url):
        raise ValueError(
            "Extension migrations require a resolved PostgreSQL URL, got unresolved 'pg0' marker"
        )

    normalized = to_libpq_url(raw_url.strip())
    try:
        parsed = make_url(normalized)
        dialect_name = parsed.get_dialect().name
    except Exception as exc:
        raise ValueError(f"Unsupported or invalid database URL for extension migrations: {exc}") from exc

    if dialect_name != "postgresql":
        raise ValueError(
            f"Extension migrations support PostgreSQL only; got dialect {dialect_name!r}"
        )
    return normalized


def _resolve_alembic_paths(
    version_locations: str | Path | Sequence[str | Path] | None,
    script_location: str | Path | None,
) -> tuple[str, list[str] | None]:
    default_env = Path(__file__).resolve().parent / "_alembic_env"

    if version_locations is not None:
        if isinstance(version_locations, (str, Path)):
            raw_locs = [version_locations]
        else:
            raw_locs = list(version_locations)
        resolved_locs = [str(Path(loc).resolve()) for loc in raw_locs]
        for loc in resolved_locs:
            if not Path(loc).is_dir():
                raise FileNotFoundError(f"Extension Alembic version location does not exist: {loc}")
        chosen_script = str(Path(script_location).resolve()) if script_location else str(default_env)
        if not Path(chosen_script).is_dir():
            raise FileNotFoundError(f"Alembic script location does not exist: {chosen_script}")
        return chosen_script, resolved_locs

    if script_location is not None:
        script_dir = Path(script_location).resolve()
        if not script_dir.is_dir():
            raise FileNotFoundError(f"Extension migration directory does not exist: {script_dir}")
        if (script_dir / "env.py").is_file():
            return str(script_dir), None
        # Allow extensions to pass their version directory directly without shipping env.py.
        return str(default_env), [str(script_dir)]

    raise ValueError("Either 'version_locations' or 'script_location' must be provided")


def _set_alembic_option(cfg: Config, key: str, value: str) -> None:
    cfg.set_main_option(key, value.replace("%", "%%"))


def run_extension_migrations_sync(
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
    """Synchronously run isolated Alembic migrations for extension ``pkg`` on PostgreSQL.

    Returns the isolated ``version_table`` name.
    """
    slug = normalize_package_slug(pkg)
    table_name = version_table_name(slug)
    raw_url = resolve_extension_database_url(
        slug,
        environ=environ,
        database_url=database_url,
        migration_database_url=migration_database_url,
        context=context,
    )
    pg_url = validate_postgresql_url(raw_url)
    alembic_script, explicit_locations = _resolve_alembic_paths(version_locations, script_location)

    alembic_cfg = Config()
    _set_alembic_option(alembic_cfg, "script_location", alembic_script)
    if explicit_locations is not None:
        _set_alembic_option(alembic_cfg, "version_locations", os.pathsep.join(explicit_locations))
    _set_alembic_option(alembic_cfg, "sqlalchemy.url", pg_url)
    _set_alembic_option(alembic_cfg, "path_separator", "os")
    _set_alembic_option(alembic_cfg, "omh.version_table", table_name)
    _set_alembic_option(alembic_cfg, "version_table", table_name)
    if schema:
        _set_alembic_option(alembic_cfg, "omh.target_schema", schema)
        _set_alembic_option(alembic_cfg, "target_schema", schema)

    objid = compute_advisory_lock_objid(slug, schema=schema)
    engine = create_engine(pg_url, poolclass=NullPool)
    try:
        with engine.connect() as conn:
            while True:
                acquired = conn.execute(
                    text("SELECT pg_try_advisory_lock(:classid, :objid)"),
                    {"classid": OMH_ADVISORY_LOCK_CLASSID, "objid": objid},
                ).scalar()
                # End transaction after each probe so idle waiters never hold snapshots.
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
                        slug,
                        table_name,
                        exc,
                    )
            finally:
                try:
                    conn.rollback()
                except Exception:
                    logger.warning("Failed to rollback extension migration lock connection", exc_info=True)
                try:
                    conn.execute(
                        text("SELECT pg_advisory_unlock(:classid, :objid)"),
                        {"classid": OMH_ADVISORY_LOCK_CLASSID, "objid": objid},
                    )
                    conn.commit()
                except Exception:
                    logger.error(
                        "Failed to release extension advisory lock (%s, %s)",
                        OMH_ADVISORY_LOCK_CLASSID,
                        objid,
                        exc_info=True,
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
        run_extension_migrations_sync,
        pkg,
        version_locations=version_locations,
        script_location=script_location,
        schema=schema,
        database_url=database_url,
        migration_database_url=migration_database_url,
        environ=environ,
        context=context,
        poll_interval_secs=poll_interval_secs,
    )
