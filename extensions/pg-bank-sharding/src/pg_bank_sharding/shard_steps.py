"""Linear versioned shard evolution step registry and upstream Alembic audit baseline.

Most upstream Hindsight schema upgrades (additive columns, indexes, constraints,
and ``varchar -> text`` widening) are handled automatically by the ``pg_catalog``
template-diff engine in :mod:`pg_bank_sharding.upgrade`.

When an upstream migration performs a non-additive or data-bearing operation on
any of the 8 sharded ``STORE_TABLES`` (column rename, data backfill, non-trivial
type change, index/column drop, trigger addition), append a self-contained,
idempotent :class:`ShardStep` to :data:`SHARD_STEPS` with the next strictly
monotonic ``version`` integer (``1, 2, ..., N``):

- Newly provisioned banks are stamped with :func:`latest_shard_schema_version`
  at route allocation time so they never replay historical steps.
- Existing banks execute only steps where ``step.version > shard_schema_version``
  in strict ascending order, persisting ``shard_schema_version`` after each step
  for per-bank, per-step resumability, followed by a single template-diff sweep.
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
    from pg_bank_sharding.router import BankRoute

logger = logging.getLogger(__name__)


class ShardRouteInactiveError(RuntimeError):
    """Raised when a sharded route is deleted or replaced mid-evolution."""

# Audited upstream Hindsight core Alembic head revision(s).
# CI fails when upstream/hindsight adds new revisions beyond this baseline,
# forcing an explicit review of whether template-diff suffices or a new
# ShardStep must be appended below.
VERIFIED_UPSTREAM_ALEMBIC_HEADS: tuple[str, ...] = ("kbtok1a2b3c4",)

ShardStepFn = Callable[[asyncpg.Connection, "BankRoute"], Awaitable[None]]


@dataclass(frozen=True, slots=True)
class ShardStep:
    """One strictly ordered, idempotent per-bank shard migration step."""

    version: int
    name: str
    upstream_revision: str
    apply: ShardStepFn


# Strictly linear registry of non-additive / data-bearing per-bank migrations.
# Versions MUST form the exact contiguous sequence 1..len(SHARD_STEPS).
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
            raise ValueError(
                f"ShardStep version {step.version} ({name!r}) must declare upstream_revision"
            )
        if not callable(step.apply):
            raise TypeError(f"ShardStep version {step.version} ({name!r}) apply must be callable")
    return normalized


def latest_shard_schema_version(steps: Sequence[ShardStep] | None = None) -> int:
    """Return the latest shard step version (``0`` when no steps are registered)."""
    validated = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    return validated[-1].version if validated else 0


@functools.lru_cache(maxsize=1)
def _upstream_alembic_script_directory() -> Any | None:
    """Return Alembic ``ScriptDirectory`` for upstream ``hindsight_api``, or None if unavailable."""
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


def _reachable_upstream_revisions(current_revisions: Sequence[str]) -> set[str]:
    """Return all upstream revisions reachable from ``current_revisions`` (inclusive)."""
    reachable: set[str] = {r.strip() for r in current_revisions if r and r.strip()}
    if not reachable:
        return reachable
    script_dir = _upstream_alembic_script_directory()
    if script_dir is None:
        return reachable
    for rev in list(reachable):
        try:
            for script in script_dir.iterate_revisions(rev, "base"):
                reachable.add(script.revision)
        except Exception:
            # Unknown/synthetic revision (e.g., newer release or test revision); retain rev itself.
            continue
    return reachable


def initial_shard_schema_version_for_revisions(
    current_revisions: Sequence[str] | None,
    steps: Sequence[ShardStep] | None = None,
) -> int:
    """Compute the highest linear ShardStep version already satisfied by ``current_revisions``.

    When ``current_revisions`` is ``None`` (e.g. target schema has no ``alembic_version``
    table), falls back to :func:`latest_shard_schema_version`. When ``current_revisions``
    is known, only counts steps up to the highest step whose ``upstream_revision`` is
    reachable from ``current_revisions`` so banks created in lagging tenant schemas do not
    skip pending :class:`ShardStep` migrations once that tenant upgrades.
    """
    validated = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    if not validated:
        return 0
    if current_revisions is None:
        return validated[-1].version
    reachable = _reachable_upstream_revisions(current_revisions)
    return max(
        (step.version for step in validated if step.upstream_revision in reachable),
        default=0,
    )


def _updated_row_count(command_tag: str | None) -> int:
    if not command_tag:
        return 0
    parts = str(command_tag).split()
    if len(parts) >= 2 and parts[0].upper() == "UPDATE":
        try:
            return int(parts[-1])
        except ValueError:
            return 0
    return 0


async def apply_pending_shard_steps(
    conn: asyncpg.Connection,
    route: BankRoute,
    current_version: int,
    *,
    route_conn: asyncpg.Connection | None = None,
    steps: Sequence[ShardStep] | None = None,
    routes_table: str | None = None,
    max_version: int | None = None,
) -> tuple[int, int]:
    """Apply all pending :class:`ShardStep` entries for ``route`` in strict order.

    Persists ``shard_schema_version`` immediately after each step completes so a
    failure mid-way resumes from the exact failing step on retry.

    Returns ``(new_version, applied_count)``.
    """
    validated = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    pending = [
        step
        for step in validated
        if step.version > current_version and (max_version is None or step.version <= max_version)
    ]
    if not pending:
        return current_version, 0

    if routes_table is None:
        from pg_bank_sharding.router import ROUTES_TABLE

        target_routes_table = ROUTES_TABLE
    else:
        target_routes_table = routes_table

    r_conn = route_conn or conn
    if r_conn is not conn and conn.is_in_transaction() and not r_conn.is_in_transaction():
        raise RuntimeError(
            "Cannot apply pending shard steps while data conn is in an uncommitted transaction "
            "and separate route_conn is autocommit; use an autocommit data connection or manage "
            "an explicit transaction on route_conn as well."
        )

    version = current_version
    applied = 0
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
            f"UPDATE {target_routes_table} "
            "SET shard_schema_version = GREATEST(shard_schema_version, $1), "
            "    synced_core_revision = NULL "
            "WHERE tenant_schema = $2 AND bank_id = $3 "
            "  AND backend = 'sharded' AND table_prefix = $4",
            step.version,
            route.tenant_schema,
            route.bank_id,
            route.table_prefix,
        )
        if _updated_row_count(status) == 0:
            raise ShardRouteInactiveError(
                f"Sharded route ({route.tenant_schema}, {route.bank_id}, prefix={route.table_prefix}) "
                f"was deleted or replaced while applying shard step v{step.version} ({step.name})"
            )
        version = step.version
        applied += 1

    return version, applied
