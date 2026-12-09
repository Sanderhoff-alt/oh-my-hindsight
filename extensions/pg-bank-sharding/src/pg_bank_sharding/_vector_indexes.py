"""Isolated pre-#7072 partial vector index routing seams for pooled tables.

Once upstream Hindsight exposes native table-aware ``vector_index_health`` hooks
(https://github.com/vectorize-io/hindsight/issues/7072), this entire module and
its corresponding rebindings in :mod:`pg_bank_sharding._seams` can be deleted
without any schema or metadata migration.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from hindsight_api._vector_index import (
    per_bank_index_build_bound,
    per_bank_index_keep_bound,
    per_bank_indexes_are_eager,
)
from hindsight_api.engine import vector_index_health as _vih_mod
from hindsight_api.engine.db_utils import retry_with_backoff
from hindsight_api.engine.memories import get_memories
from hindsight_api.engine.retain.bank_utils import (
    _BANK_INDEX_FACT_TYPES,
    _bank_index_name,
    bank_indexes_are_store_owned,
)

from pg_bank_sharding.router import BUCKETS_TABLE, fq_ident, quote_ident

logger = logging.getLogger(__name__)

_core_reembed_only: ContextVar[bool] = ContextVar("omh_pg_bank_sharding_core_reembed_only", default=False)


@contextmanager
def core_reembed_only_scope() -> Iterator[None]:
    """Skip ``'pooled'`` banks while core ``reembed_schema()`` runs on native ``memory_units``."""
    token = _core_reembed_only.set(True)
    try:
        yield
    finally:
        _core_reembed_only.reset(token)


@dataclass
class _RoutedBankIndexPlan(_vih_mod.BankIndexPlan):
    """Bank index plan carrying the physical target ``memory_units`` relation name."""

    table_name: str = "memory_units"


async def _index_health_on_table(
    conn: Any,
    schema: str,
    table_name: str,
    index_names: list[str],
    bank_id: str,
    *,
    column_name: str = "embedding",
) -> dict[str, bool]:
    if not index_names:
        return {}
    rows = await conn.fetch(
        """
        SELECT c.relname AS index_name,
               (i.indisvalid AND i.indisready
                AND t.relname = $6
                AND am.amname = ANY($3::text[])
                AND EXISTS (
                    SELECT 1 FROM pg_attribute a
                    WHERE a.attrelid = t.oid
                      AND a.attnum = ANY(i.indkey)
                      AND a.attname = $7
                      AND NOT a.attisdropped
                )
                AND pg_get_indexdef(i.indexrelid) LIKE $4
                AND (
                    strpos(pg_get_indexdef(i.indexrelid), '(bank_id = ' || quote_literal($5::text) || '::text)') > 0
                    OR strpos(pg_get_indexdef(i.indexrelid), '(bank_id = ' || CASE
                        WHEN current_setting('standard_conforming_strings') = 'on'
                        THEN '''' || replace($5::text, '''', '''''') || ''''
                        ELSE ltrim(quote_literal($5::text), 'E')
                    END || '::text)') > 0
                )
               ) AS healthy
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_index i ON i.indexrelid = c.oid
        JOIN pg_class t ON t.oid = i.indrelid
        JOIN pg_am am ON am.oid = c.relam
        WHERE n.nspname = $1 AND c.relname = ANY($2::text[])
        """,
        schema,
        index_names,
        list(_vih_mod._SUPPORTED_INDEX_AM),
        "%" + _vih_mod._BANK_INDEX_PARTIAL_SUFFIX + "%",
        bank_id,
        table_name,
        column_name,
    )
    return {row["index_name"]: bool(row["healthy"]) for row in rows}


async def _capped_memory_counts_on_table(
    conn: Any,
    schema: str,
    table_name: str,
    bank_id: str,
    fact_types: list[str],
    cap: int,
) -> dict[str, int]:
    if not fact_types:
        return {}
    mu_tbl = fq_ident(schema, table_name)
    rows = await conn.fetch(
        f"""
        SELECT t.fact_type,
               (
                   SELECT count(*) FROM (
                       SELECT 1 FROM {mu_tbl}
                       WHERE bank_id = $1 AND fact_type = t.fact_type
                       LIMIT $2
                   ) capped
               ) AS row_count
        FROM unnest($3::text[]) AS t(fact_type)
        """,
        bank_id,
        cap,
        fact_types,
    )
    return {row["fact_type"]: int(row["row_count"]) for row in rows}


def _target_column_from_index_clause(index_clause: str) -> str:
    return "embedding_next" if "embedding_next" in index_clause else "embedding"


async def _plan_table_bank_vector_indexes(
    conn: Any,
    schema: str,
    table_name: str,
    bank_id: str,
    *,
    trigger: Any = _vih_mod.CoverageTrigger.FULL,
    column_name: str = "embedding",
    count_fn: Any | None = None,
) -> _RoutedBankIndexPlan:
    """Plan per-bank partial vector indexes directly against an explicit ``table_name``."""
    plan = _RoutedBankIndexPlan(bank_id=bank_id, table_name=table_name)
    if bank_indexes_are_store_owned(bank_id):
        return plan

    qschema = quote_ident(schema)
    internal_id = await conn.fetchval(
        f"SELECT internal_id FROM {qschema}.banks WHERE bank_id = $1",
        bank_id,
    )
    if internal_id is None:
        return plan

    names = {ft: _bank_index_name(ft, str(internal_id)) for ft in _BANK_INDEX_FACT_TYPES}
    health = await _index_health_on_table(
        conn,
        schema,
        table_name,
        list(names.values()),
        bank_id,
        column_name=column_name,
    )

    if per_bank_indexes_are_eager():
        for fact_type, index_name in names.items():
            if health.get(index_name) is True:
                plan.already_present += 1
            else:
                plan.to_build.append(fact_type)
        return plan

    to_count: list[str] = []
    for fact_type, index_name in names.items():
        healthy = health.get(index_name)
        if trigger is _vih_mod.CoverageTrigger.GREW and healthy is True:
            plan.already_present += 1
            continue
        if trigger is _vih_mod.CoverageTrigger.SHRANK and healthy is None:
            continue
        to_count.append(fact_type)

    if not to_count:
        return plan

    build_bound = per_bank_index_build_bound()
    keep_bound = per_bank_index_keep_bound()
    if count_fn is not None:
        counts = await count_fn(to_count, build_bound)
    else:
        counts = await _capped_memory_counts_on_table(conn, schema, table_name, bank_id, to_count, build_bound)

    for fact_type in to_count:
        index_name = names[fact_type]
        healthy = health.get(index_name)
        row_count = counts.get(fact_type, 0)
        if row_count >= build_bound:
            if healthy is True:
                plan.already_present += 1
            else:
                plan.to_build.append(fact_type)
        elif healthy is not None and row_count < keep_bound:
            plan.to_drop.append(index_name)

    return plan


async def _apply_table_bank_index_plan(
    conn: Any,
    schema: str,
    index_clause: str,
    plan: _RoutedBankIndexPlan,
    *,
    dry_run: bool = False,
) -> _vih_mod.BankIndexResult:
    """Apply ``plan`` directly against ``plan.table_name`` on ``conn`` without ``get_memories()``."""
    result = _vih_mod.BankIndexResult(bank_id=plan.bank_id, already_present=plan.already_present)
    qschema = quote_ident(schema)
    qtable = quote_ident(plan.table_name)

    for index_name in plan.to_drop:
        if dry_run:
            result.would_drop += 1
            continue
        qualified = f"{qschema}.{quote_ident(index_name)}"
        try:
            await retry_with_backoff(
                lambda qualified=qualified: conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {qualified}")
            )
            result.dropped += 1
        except Exception as exc:  # noqa: BLE001 — one failed drop must not abort the rest
            result.failed += 1
            result.failed_indexes.append(qualified)
            logger.warning("Failed to drop stale pooled vector index %s: %s", qualified, exc)

    if not plan.to_build:
        return result

    bank_id_literal = await conn.fetchval("SELECT quote_literal($1::text)", plan.bank_id)
    internal_id = await conn.fetchval(
        f"SELECT internal_id FROM {qschema}.banks WHERE bank_id = $1",
        plan.bank_id,
    )
    if internal_id is None:
        return result

    for fact_type in plan.to_build:
        if dry_run:
            result.skipped += 1
            continue
        qindex = quote_ident(_bank_index_name(fact_type, str(internal_id)))
        qualified = f"{qschema}.{qindex}"

        async def _rebuild(qindex: str = qindex, qualified: str = qualified, fact_type: str = fact_type) -> None:
            await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {qualified}")
            await conn.execute(
                f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {qindex} "
                f"ON {qschema}.{qtable} {index_clause} "
                f"WHERE fact_type = '{fact_type}' AND bank_id = {bank_id_literal}"
            )

        try:
            await retry_with_backoff(_rebuild)
            result.created += 1
            logger.info(
                "Built pooled vector index %s on %s.%s (bank=%s, fact_type=%s)",
                qualified,
                schema,
                plan.table_name,
                plan.bank_id,
                fact_type,
            )
        except Exception as exc:  # noqa: BLE001 — one failed index must not abort the rest
            result.failed += 1
            result.failed_indexes.append(qualified)
            logger.warning(
                "Failed to build pooled vector index %s on %s.%s (bank=%s, fact_type=%s): %s — "
                "dropping the invalid leftover so a re-run can retry.",
                qualified,
                schema,
                plan.table_name,
                plan.bank_id,
                fact_type,
                exc,
            )
            try:
                await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {qualified}")
            except Exception as cleanup_exc:  # noqa: BLE001
                logger.warning("Cleanup DROP INDEX for %s also failed: %s", qualified, cleanup_exc)

    return result


async def reconcile_table_bank_vector_indexes(
    conn: Any,
    schema: str,
    table_name: str,
    bank_id: str,
    index_clause: str,
    *,
    dry_run: bool = False,
) -> _vih_mod.BankIndexResult:
    """Plan and apply partial vector indexes directly on ``schema.table_name`` without ``FENCE`` or ``get_memories()``."""
    plan = await _plan_table_bank_vector_indexes(
        conn,
        schema,
        table_name,
        bank_id,
        trigger=_vih_mod.CoverageTrigger.FULL,
        column_name=_target_column_from_index_clause(index_clause),
    )
    return await _apply_table_bank_index_plan(conn, schema, index_clause, plan, dry_run=dry_run)


async def routed_plan_bank_vector_indexes(
    orig_plan_fn: Any,
    conn: Any,
    schema: str,
    bank_id: str,
    *,
    trigger: Any = _vih_mod.CoverageTrigger.FULL,
) -> _vih_mod.BankIndexPlan:
    """Plan per-bank partial vector indexes across native, pooled, and dedicated tiers."""
    store: Any = get_memories()
    route_fn = getattr(store, "route_on_conn", None)
    route = await route_fn(conn, schema, bank_id) if callable(route_fn) else None
    if route is None:
        is_sharded_fn = getattr(store, "is_sharded_on_conn", None)
        if callable(is_sharded_fn) and await is_sharded_fn(conn, schema, bank_id):
            return _vih_mod.BankIndexPlan(bank_id=bank_id)
        return await orig_plan_fn(conn, schema, bank_id, trigger=trigger)

    if route.is_dedicated:
        return _vih_mod.BankIndexPlan(bank_id=bank_id)
    if not route.is_pooled:
        return await orig_plan_fn(conn, schema, bank_id, trigger=trigger)

    if _core_reembed_only.get():
        return _vih_mod.BankIndexPlan(bank_id=bank_id)

    table_name = f"{route.table_prefix}_memory_units"
    return await _plan_table_bank_vector_indexes(
        conn,
        schema,
        table_name,
        bank_id,
        trigger=trigger,
        count_fn=lambda fact_types, cap: store.capped_memory_counts(
            conn=conn,
            schema=schema,
            bank_id=bank_id,
            fact_types=fact_types,
            cap=cap,
        ),
    )


async def routed_apply_bank_index_plan(
    orig_apply_fn: Any,
    conn: Any,
    schema: str,
    index_clause: str,
    plan: _vih_mod.BankIndexPlan,
    *,
    dry_run: bool = False,
) -> _vih_mod.BankIndexResult:
    """Apply ``plan`` against ``plan.table_name`` for pooled banks, else delegate to upstream."""
    if not isinstance(plan, _RoutedBankIndexPlan) or plan.table_name == "memory_units":
        return await orig_apply_fn(conn, schema, index_clause, plan, dry_run=dry_run)
    return await _apply_table_bank_index_plan(conn, schema, index_clause, plan, dry_run=dry_run)


async def routed_drop_orphaned_bank_indexes(
    orig_drop_fn: Any,
    conn: Any,
    schema: str,
    *,
    dry_run: bool = False,
) -> list[str]:
    """Drop orphaned per-bank partial indexes across native ``memory_units`` and live rollover pools."""
    dropped = list(await orig_drop_fn(conn, schema, dry_run=dry_run))
    if not await conn.fetchval("SELECT to_regclass($1) IS NOT NULL", BUCKETS_TABLE):
        return dropped

    bucket_rows = await conn.fetch(
        f"SELECT table_prefix FROM {BUCKETS_TABLE} "
        "WHERE tenant_schema = $1 AND table_prefix <> '' AND state IN ('active', 'sealed') "
        "ORDER BY table_prefix",
        schema,
    )
    if not bucket_rows:
        return dropped

    pool_tables = [f"{r['table_prefix']}_memory_units" for r in bucket_rows]
    qschema = quote_ident(schema)
    live = {
        str(row["internal_id"]).replace("-", "")[:16]
        for row in await conn.fetch(f"SELECT internal_id FROM {qschema}.banks")
    }
    rows = await conn.fetch(
        """
        SELECT c.relname AS index_name
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_index i ON i.indexrelid = c.oid
        JOIN pg_class t ON t.oid = i.indrelid
        WHERE n.nspname = $1
          AND t.relname = ANY($2::text[])
          AND c.relname LIKE 'idx\\_mu\\_emb\\_%'
        ORDER BY c.relname
        """,
        schema,
        pool_tables,
    )
    orphans = [row["index_name"] for row in rows if row["index_name"].rsplit("_", 1)[-1] not in live]
    if dry_run:
        dropped.extend(orphans)
        return dropped

    for index_name in orphans:
        qualified = f"{qschema}.{quote_ident(index_name)}"
        try:
            await retry_with_backoff(
                lambda qualified=qualified: conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {qualified}")
            )
            dropped.append(index_name)
            logger.info("Dropped orphaned pooled vector index %s (no matching bank)", qualified)
        except Exception as exc:  # noqa: BLE001 — one failure must not abort the rest
            logger.warning("Failed to drop orphaned pooled vector index %s: %s", qualified, exc)
    return dropped
