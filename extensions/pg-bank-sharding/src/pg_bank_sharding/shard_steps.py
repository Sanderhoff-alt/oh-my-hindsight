"""Linear versioned shard evolution step registry and upstream Alembic audit baseline.

Additive upstream Hindsight schema upgrades are handled automatically by the ``pg_catalog``
template-diff engine in :mod:`pg_bank_sharding.upgrade`. Non-additive or data-bearing changes
on the 8 sharded ``STORE_TABLES`` append a strictly monotonic :class:`ShardStep` (``1..N``) to
:data:`SHARD_STEPS`.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import asyncpg

if TYPE_CHECKING:
    from pg_bank_sharding.router import BankRoute, StorageBucket

logger = logging.getLogger(__name__)


class ShardRouteInactiveError(RuntimeError):
    """Raised when a sharded route is deleted or replaced mid-evolution."""


# Audited upstream Hindsight core Alembic head revision(s).
VERIFIED_UPSTREAM_ALEMBIC_HEADS: tuple[str, ...] = ("d4f8b2e6a1c9",)

ShardStepFn = Callable[[asyncpg.Connection, "BankRoute"], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class ShardStep:
    """One strictly ordered, idempotent per-bank shard migration step."""

    version: int
    name: str
    upstream_revision: str
    apply: ShardStepFn


# Contiguous sequence 1..len(SHARD_STEPS) of non-additive / data-bearing per-bank migrations.
SHARD_STEPS: tuple[ShardStep, ...] = ()


def validate_shard_steps(steps: Sequence[ShardStep]) -> tuple[ShardStep, ...]:
    """Validate that ``steps`` is strictly linear (``1..N``) with unique names."""
    normalized = tuple(steps)
    seen_names: set[str] = set()
    for expected_version, step in enumerate(normalized, start=1):
        if step.version != expected_version:
            raise ValueError(
                f"ShardStep versions must be strictly contiguous starting at 1; "
                f"expected version {expected_version} at index {expected_version - 1}, "
                f"got {step.version} ({step.name!r})"
            )
        name = step.name.strip()
        if not name:
            raise ValueError(f"ShardStep version {step.version} must have a non-empty name")
        if name in seen_names:
            raise ValueError(f"Duplicate ShardStep name {name!r} at version {step.version}")
        seen_names.add(name)
        if not step.upstream_revision or not step.upstream_revision.strip():
            raise ValueError(f"ShardStep version {step.version} ({name!r}) must declare upstream_revision")
        if not callable(step.apply):
            raise TypeError(f"ShardStep version {step.version} ({name!r}) apply must be callable")
    return normalized


def latest_shard_schema_version(steps: Sequence[ShardStep] | None = None) -> int:
    """Return the latest shard step version (``0`` when no steps are registered)."""
    validated = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    return validated[-1].version if validated else 0


@functools.lru_cache(maxsize=1)
def _upstream_alembic_script_directory() -> Any | None:
    try:
        import hindsight_api
        from alembic.config import Config
        from alembic.script import ScriptDirectory

        alembic_dir = Path(hindsight_api.__file__).resolve().parent / "alembic"
        if not alembic_dir.is_dir():
            return None
        cfg = Config()
        cfg.set_main_option("script_location", str(alembic_dir).replace("%", "%%"))
        return ScriptDirectory.from_config(cfg)
    except Exception:
        return None


@functools.lru_cache(maxsize=1)
def _known_upstream_revisions() -> frozenset[str]:
    script_dir = _upstream_alembic_script_directory()
    return frozenset() if script_dir is None else frozenset(s.revision for s in script_dir.walk_revisions())


@functools.lru_cache(maxsize=64)
def _ancestors_for_revision(rev: str) -> tuple[frozenset[str], bool]:
    """Return ``(reachable_revs, is_unknown_revision)`` for a single Alembic revision ID."""
    script_dir = _upstream_alembic_script_directory()
    if script_dir is None:
        return frozenset({rev}), False
    if rev not in _known_upstream_revisions():
        return frozenset({rev}), True
    try:
        revs = frozenset(script.revision for script in script_dir.iterate_revisions(rev, "base"))
        return revs | {rev}, False
    except Exception:
        return frozenset({rev}), True


def initial_shard_schema_version_for_revisions(
    current_revisions: Sequence[str] | None,
    steps: Sequence[ShardStep] | None = None,
) -> int:
    """Compute the longest contiguous ShardStep prefix already satisfied by ``current_revisions``."""
    validated = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    if not validated:
        return 0
    if current_revisions is None or _upstream_alembic_script_directory() is None:
        return validated[-1].version

    normalized = [r.strip() for r in current_revisions if r and r.strip()]
    if not normalized:
        return 0

    reachable: set[str] = set()
    has_known_core_rev = False
    has_unknown_rev = False
    for rev in normalized:
        ancestors, is_unknown = _ancestors_for_revision(rev)
        reachable.update(ancestors)
        if is_unknown:
            has_unknown_rev = True
        else:
            has_known_core_rev = True

    treat_known_steps_as_past = has_unknown_rev and not has_known_core_rev
    known_revs = _known_upstream_revisions() if treat_known_steps_as_past else frozenset()
    satisfied = 0
    for step in validated:
        if step.upstream_revision in reachable or (treat_known_steps_as_past and step.upstream_revision in known_revs):
            satisfied = step.version
        else:
            break
    return satisfied


def validate_route_conn_transaction(
    conn: asyncpg.Connection,
    route_conn: asyncpg.Connection | None,
) -> None:
    """Reject uncommitted data-connection transactions paired with an autocommit separate route DB."""
    r_conn = route_conn or conn
    if r_conn is not conn and conn.is_in_transaction() and not r_conn.is_in_transaction():
        raise RuntimeError(
            "Cannot apply shard evolution while data conn is in an uncommitted transaction "
            "and separate route_conn is autocommit; use an autocommit data connection or manage "
            "an explicit transaction on route_conn as well."
        )


def updated_row_count(command_tag: str | None) -> int:
    parts = str(command_tag or "").split()
    return int(parts[-1]) if len(parts) >= 2 and parts[0].upper() == "UPDATE" and parts[-1].isdigit() else 0


async def apply_pending_shard_steps(
    conn: asyncpg.Connection,
    route: BankRoute,
    current_version: int,
    *,
    route_conn: asyncpg.Connection | None = None,
    steps: Sequence[ShardStep] | None = None,
    max_version: int | None = None,
) -> tuple[int, int]:
    """Apply pending :class:`ShardStep` entries in ascending order and return ``(new_version, applied_count)``."""
    validated = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    pending = [
        s for s in validated if s.version > current_version and (max_version is None or s.version <= max_version)
    ]
    if not pending:
        return current_version, 0

    from pg_bank_sharding.router import ROUTES_TABLE

    r_conn = route_conn or conn
    validate_route_conn_transaction(conn, r_conn)

    version = current_version
    for step in pending:
        logger.info(
            "Applying shard step v%d (%s, upstream=%s) to (%s, %s, prefix=%s)",
            step.version,
            step.name,
            step.upstream_revision,
            route.tenant_schema,
            route.bank_id,
            route.table_prefix,
        )
        await step.apply(conn, route)
        status = await r_conn.execute(
            f"UPDATE {ROUTES_TABLE} "
            "SET shard_schema_version = GREATEST(shard_schema_version, $1), synced_core_revision = NULL "
            "WHERE tenant_schema = $2 AND bank_id = $3 AND backend = 'sharded' AND table_prefix = $4",
            step.version,
            route.tenant_schema,
            route.bank_id,
            route.table_prefix,
        )
        if updated_row_count(status) == 0:
            raise ShardRouteInactiveError(
                f"Sharded route ({route.tenant_schema}, {route.bank_id}, prefix={route.table_prefix}) "
                f"was deleted or replaced while applying shard step v{step.version} ({step.name})"
            )
        version = step.version

    return version, len(pending)


async def apply_pending_bucket_steps(
    conn: asyncpg.Connection,
    bucket: StorageBucket,
    current_version: int,
    *,
    route_conn: asyncpg.Connection | None = None,
    steps: Sequence[ShardStep] | None = None,
    max_version: int | None = None,
) -> tuple[int, int]:
    """Apply pending :class:`ShardStep` entries to a rollover pool bucket once per bucket."""
    validated = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    pending = [
        s for s in validated if s.version > current_version and (max_version is None or s.version <= max_version)
    ]
    if not pending:
        return current_version, 0

    from pg_bank_sharding.router import BUCKETS_TABLE, BankRoute

    r_conn = route_conn or conn
    validate_route_conn_transaction(conn, r_conn)

    synthetic_route = BankRoute(
        tenant_schema=bucket.tenant_schema,
        bank_id=f"__bucket__:{bucket.table_prefix}",
        backend="pooled",
        table_prefix=bucket.table_prefix,
    )
    version = current_version
    for step in pending:
        logger.info(
            "Applying shard step v%d (%s, upstream=%s) to pool bucket (%s, prefix=%s)",
            step.version,
            step.name,
            step.upstream_revision,
            bucket.tenant_schema,
            bucket.table_prefix,
        )
        await step.apply(conn, synthetic_route)
        status = await r_conn.execute(
            f"UPDATE {BUCKETS_TABLE} "
            "SET shard_schema_version = GREATEST(shard_schema_version, $1), synced_core_revision = NULL "
            "WHERE tenant_schema = $2 AND table_prefix = $3 AND state IN ('active', 'sealed')",
            step.version,
            bucket.tenant_schema,
            bucket.table_prefix,
        )
        if updated_row_count(status) == 0:
            raise ShardRouteInactiveError(
                f"Storage bucket ({bucket.tenant_schema}, prefix={bucket.table_prefix}) "
                f"became inactive while applying shard step v{step.version} ({step.name})"
            )
        version = step.version

    return version, len(pending)
