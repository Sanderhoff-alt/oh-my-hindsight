"""Lifecycle migration hook, dimension reconciliation, and pg_catalog template-diff sync."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
import logging
from typing import Any

import asyncpg
from hindsight_api._vector_index import (
    configured_vector_extension,
    index_using_clause,
    minimum_rows_for_index,
    per_bank_indexes_are_eager,
    should_defer_index_creation,
    uses_per_bank_vector_indexes,
)
from hindsight_api.config import DEFAULT_DATABASE_SCHEMA, get_config
from hindsight_api.db_url import to_libpq_url
from hindsight_api.extensions import TenantExtension, load_extension
from hindsight_api.pg0 import resolve_database_url
from hindsight_api.schema_context import _current_schema
from hindsight_ext_composite.migrations import resolve_extension_database_url, run_extension_migrations

from pg_bank_sharding._vector_indexes import reconcile_table_bank_vector_indexes
from pg_bank_sharding.ddl import (
    SHARD_TABLE_ORDER,
    all_shard_tables_exist,
    bank_advisory_lock,
    bucket_advisory_lock,
    detect_vector_extension_async,
    ensure_empty_vector_dimension,
    ensure_full_table_vector_index,
    ensure_mental_models_vector_index,
    ensure_shard_text_search_reconciled,
    ensure_shard_vector_index,
    get_column_vector_dimension,
    is_shard_reembed_active,
    sync_table_constraints_and_indexes,
    table_exists,
)
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import (
    BUCKETS_TABLE,
    ROUTES_TABLE,
    BankRoute,
    RouteStore,
    ShardingConfig,
    StorageBucket,
    fq_ident,
    quote_ident,
    resolve_core_database_url,
    run_ignoring_missing_table,
)
from pg_bank_sharding.shard_steps import (
    SHARD_STEPS,
    ShardRouteInactiveError,
    ShardStep,
    apply_pending_bucket_steps,
    apply_pending_shard_steps,
    initial_shard_schema_version_for_revisions,
    validate_route_conn_transaction,
    validate_shard_steps,
)

logger = logging.getLogger(__name__)


async def _get_core_alembic_revision(conn: asyncpg.Connection, schema: str) -> str | None:
    query = f"SELECT version_num FROM {fq_ident(schema, 'alembic_version')} ORDER BY version_num"
    rows = await run_ignoring_missing_table(conn, lambda: conn.fetch(query), None)
    if not rows:
        return None
    revs = [str(r["version_num"]) for r in rows if r["version_num"]]
    return ",".join(revs) if revs else None


async def _fetch_columns_metadata(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
) -> list[asyncpg.Record]:
    return await conn.fetch(
        "SELECT a.attname AS column_name, format_type(a.atttypid, a.atttypmod) AS full_type, "
        "       a.atttypid, a.atttypmod, a.attnotnull, a.attgenerated::text AS attgenerated, "
        "       pg_get_expr(ad.adbin, ad.adrelid) AS default_expr "
        "FROM pg_attribute a "
        "JOIN pg_class c ON c.oid = a.attrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum "
        "WHERE n.nspname = $1 AND c.relname = $2 AND a.attnum > 0 AND NOT a.attisdropped "
        "ORDER BY a.attnum",
        schema,
        table_name,
    )


def _format_add_column_ddl(col: asyncpg.Record) -> str:
    col_ident = quote_ident(col["column_name"])
    full_type = col["full_type"]
    default_expr = col["default_expr"]
    if (col["attgenerated"] or "") == "s" and default_expr:
        return f"ADD COLUMN IF NOT EXISTS {col_ident} {full_type} GENERATED ALWAYS AS ({default_expr}) STORED"
    parts = [f"ADD COLUMN IF NOT EXISTS {col_ident} {full_type}"]
    if default_expr is not None:
        parts.append(f"DEFAULT {default_expr}")
        if col["attnotnull"]:
            parts.append("NOT NULL")
    return " ".join(parts)


async def sync_shard_table_from_template(
    conn: asyncpg.Connection,
    schema: str,
    logical_table: str,
    prefix: str,
    *,
    concurrently: bool = True,
    include_text_search_index: bool = True,
) -> None:
    """Apply additive column diffs, constraints, and non-vector indexes to one shard table."""
    shard_table = f"{prefix}_{logical_table}"
    if not await table_exists(conn, schema, shard_table):
        return

    template_cols = await _fetch_columns_metadata(conn, schema, logical_table)
    shard_cols = {r["column_name"]: r for r in await _fetch_columns_metadata(conn, schema, shard_table)}
    shard_fq = fq_ident(schema, shard_table)

    for col in template_cols:
        col_name = col["column_name"]
        if logical_table == "memory_units" and col_name == "embedding_next":
            continue
        if col_name not in shard_cols:
            await conn.execute(f"ALTER TABLE {shard_fq} {_format_add_column_ddl(col)}")
            continue
        existing = shard_cols[col_name]
        if (
            col["full_type"] != existing["full_type"]
            and col_name != "embedding"
            and col["atttypid"] == 25  # text
            and existing["atttypid"] == 1043  # varchar
        ):
            await conn.execute(f"ALTER TABLE {shard_fq} ALTER COLUMN {quote_ident(col_name)} TYPE text")

    await sync_table_constraints_and_indexes(
        conn,
        schema,
        logical_table,
        prefix,
        concurrently=concurrently,
        include_text_search_index=include_text_search_index,
    )


async def maybe_build_deferred_shard_vector_index(
    conn: asyncpg.Connection,
    route: BankRoute,
    *,
    vector_extension: str | None = None,
    concurrently: bool = True,
) -> bool:
    """Build a deferred min-rows vector index (e.g. AlloyDB ScaNN) when a shard becomes eligible."""
    if not route.is_sharded or route.table_prefix is None:
        return False
    resolved_ext = await detect_vector_extension_async(conn, vector_extension or configured_vector_extension())
    if minimum_rows_for_index(resolved_ext) <= 0:
        return False
    if await is_shard_reembed_active(conn, route.tenant_schema, f"{route.table_prefix}_memory_units"):
        return False
    return await ensure_shard_vector_index(
        conn,
        route.tenant_schema,
        route.table_prefix,
        vector_extension=resolved_ext,
        concurrently=concurrently,
    )


async def sync_route_tables_and_revision(
    conn: asyncpg.Connection,
    route: BankRoute,
    core_revision: str | None,
    *,
    route_conn: asyncpg.Connection | None = None,
    embedding_dimension: int | None = None,
    vector_extension: str | None = None,
    text_search_extension: str | None = None,
    pg_search_tokenizer: str | None = None,
    concurrently: bool = True,
    steps: Sequence[ShardStep] | None = None,
    reconcile_text_search: bool = True,
) -> bool:
    """Apply pending linear ``ShardStep`` entries and template-diff sync for ``route``."""
    validated_steps = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    if not route.is_dedicated or route.table_prefix is None:
        return False

    schema = route.tenant_schema
    prefix = route.table_prefix
    shard_mu = f"{prefix}_memory_units"
    r_conn = route_conn or conn
    validate_route_conn_transaction(conn, r_conn)

    async def _reconcile_fts() -> bool:
        return await ensure_shard_text_search_reconciled(
            conn,
            schema,
            prefix,
            bank_id=route.bank_id,
            text_search_extension=text_search_extension,
            pg_search_tokenizer=pg_search_tokenizer,
            concurrently=concurrently,
        )

    async with bank_advisory_lock(conn, schema, route.bank_id):
        if not await all_shard_tables_exist(conn, schema, prefix):
            return False

        state_row = await r_conn.fetchrow(
            f"SELECT synced_core_revision, shard_schema_version FROM {ROUTES_TABLE} "
            "WHERE tenant_schema = $1 AND bank_id = $2 AND backend = 'sharded' AND table_prefix = $3",
            schema,
            route.bank_id,
            prefix,
        )
        if state_row is None:
            return False

        recorded_core_rev: str | None = state_row["synced_core_revision"]
        recorded_shard_ver = int(state_row["shard_schema_version"] or 0)
        max_step_version = (
            initial_shard_schema_version_for_revisions(
                [rev.strip() for rev in core_revision.split(",") if rev.strip()],
                validated_steps,
            )
            if core_revision is not None
            else None
        )

        try:
            _, steps_applied = await apply_pending_shard_steps(
                conn,
                route,
                recorded_shard_ver,
                route_conn=r_conn,
                steps=validated_steps,
                max_version=max_step_version,
            )
        except ShardRouteInactiveError:
            logger.info("Aborting shard sync for (%s, %s, prefix=%s): route became inactive", schema, route.bank_id, prefix)
            return False

        if steps_applied == 0 and core_revision is not None and recorded_core_rev == core_revision:
            dim_matches = (
                embedding_dimension is None
                or await get_column_vector_dimension(conn, schema, shard_mu, "embedding") == embedding_dimension
            )
            if dim_matches:
                fts_changed = await _reconcile_fts() if reconcile_text_search else False
                vec_built = await maybe_build_deferred_shard_vector_index(
                    conn,
                    route,
                    vector_extension=vector_extension,
                    concurrently=concurrently,
                )
                return fts_changed or vec_built

        for logical_table in SHARD_TABLE_ORDER:
            await sync_shard_table_from_template(
                conn,
                schema,
                logical_table,
                prefix,
                concurrently=concurrently,
                include_text_search_index=False,
            )

        if reconcile_text_search:
            await _reconcile_fts()

        dim_aligned = True
        if embedding_dimension is not None:
            try:
                await ensure_empty_vector_dimension(conn, schema, shard_mu, embedding_dimension)
            except RuntimeError as exc:
                dim_aligned = False
                logger.warning("Skipping memory_units dimension alignment on shard %s.%s: %s", schema, shard_mu, exc)

        if not await is_shard_reembed_active(conn, schema, shard_mu):
            await ensure_shard_vector_index(
                conn,
                schema,
                prefix,
                vector_extension=vector_extension,
                concurrently=concurrently,
            )

        if core_revision is not None and dim_aligned:
            await r_conn.execute(
                f"UPDATE {ROUTES_TABLE} SET synced_core_revision = $1 "
                "WHERE tenant_schema = $2 AND bank_id = $3 AND backend = 'sharded' AND table_prefix = $4",
                core_revision,
                schema,
                route.bank_id,
                prefix,
            )
        return True


async def _restore_pool_memory_units_vector_indexes(
    conn: asyncpg.Connection,
    schema: str,
    pool_prefix: str,
    route_store: RouteStore,
    *,
    route_conn: asyncpg.Connection,
    vector_extension: str,
) -> None:
    """Restore eager per-bank partial vector indexes on an empty resized pool table."""
    resolved_ext = await detect_vector_extension_async(conn, vector_extension)
    if not uses_per_bank_vector_indexes(resolved_ext) or not per_bank_indexes_are_eager():
        return
    members = await route_store.list_pool_members(route_conn, schema, pool_prefix)
    if not members:
        return

    idx_clause = index_using_clause(resolved_ext)
    pool_mu = f"{pool_prefix}_memory_units"
    for bank_id in members:
        await reconcile_table_bank_vector_indexes(conn, schema, pool_mu, bank_id, idx_clause)


async def sync_bucket_tables_and_revision(
    conn: asyncpg.Connection,
    bucket: StorageBucket,
    core_revision: str | None,
    *,
    route_conn: asyncpg.Connection | None = None,
    route_store: RouteStore | None = None,
    embedding_dimension: int | None = None,
    vector_extension: str | None = None,
    text_search_extension: str | None = None,
    pg_search_tokenizer: str | None = None,
    concurrently: bool = True,
    steps: Sequence[ShardStep] | None = None,
    reconcile_text_search: bool = True,
) -> bool:
    """Apply pending ``ShardStep`` entries and template-diff sync once per rollover pool bucket."""
    validated_steps = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    if bucket.is_native or not bucket.table_prefix:
        return False

    schema = bucket.tenant_schema
    prefix = bucket.table_prefix
    pool_mu = f"{prefix}_memory_units"
    r_conn = route_conn or conn
    validate_route_conn_transaction(conn, r_conn)

    async def _reconcile_fts() -> bool:
        return await ensure_shard_text_search_reconciled(
            conn,
            schema,
            prefix,
            text_search_extension=text_search_extension,
            pg_search_tokenizer=pg_search_tokenizer,
            concurrently=concurrently,
        )

    async with bucket_advisory_lock(conn, schema, prefix):
        if not await all_shard_tables_exist(conn, schema, prefix):
            return False

        state_row = await r_conn.fetchrow(
            f"SELECT synced_core_revision, shard_schema_version FROM {BUCKETS_TABLE} "
            "WHERE tenant_schema = $1 AND table_prefix = $2 AND state IN ('active', 'sealed')",
            schema,
            prefix,
        )
        if state_row is None:
            return False

        recorded_core_rev: str | None = state_row["synced_core_revision"]
        recorded_shard_ver = int(state_row["shard_schema_version"] or 0)
        max_step_version = (
            initial_shard_schema_version_for_revisions(
                [rev.strip() for rev in core_revision.split(",") if rev.strip()],
                validated_steps,
            )
            if core_revision is not None
            else None
        )

        try:
            _, steps_applied = await apply_pending_bucket_steps(
                conn,
                bucket,
                recorded_shard_ver,
                route_conn=r_conn,
                steps=validated_steps,
                max_version=max_step_version,
            )
        except ShardRouteInactiveError:
            logger.info("Aborting pool sync for (%s, prefix=%s): bucket became inactive", schema, prefix)
            return False

        if steps_applied == 0 and core_revision is not None and recorded_core_rev == core_revision:
            dim_matches = (
                embedding_dimension is None
                or await get_column_vector_dimension(conn, schema, pool_mu, "embedding") == embedding_dimension
            )
            if dim_matches:
                return await _reconcile_fts() if reconcile_text_search else False

        for logical_table in SHARD_TABLE_ORDER:
            await sync_shard_table_from_template(
                conn,
                schema,
                logical_table,
                prefix,
                concurrently=concurrently,
                include_text_search_index=False,
            )

        if reconcile_text_search:
            await _reconcile_fts()

        dim_aligned = True
        if embedding_dimension is not None:
            try:
                resized = await ensure_empty_vector_dimension(conn, schema, pool_mu, embedding_dimension)
                if resized and route_store is not None:
                    await _restore_pool_memory_units_vector_indexes(
                        conn,
                        schema,
                        prefix,
                        route_store,
                        route_conn=r_conn,
                        vector_extension=vector_extension or configured_vector_extension(),
                    )
            except RuntimeError as exc:
                dim_aligned = False
                logger.warning("Skipping memory_units dimension alignment on pool %s.%s: %s", schema, pool_mu, exc)

        # Rollover pools NEVER build a full-table vector index; they use per-bank partial indexes.
        if core_revision is not None and dim_aligned:
            await r_conn.execute(
                f"UPDATE {BUCKETS_TABLE} SET synced_core_revision = $1 "
                "WHERE tenant_schema = $2 AND table_prefix = $3 AND state IN ('active', 'sealed')",
                core_revision,
                schema,
                prefix,
            )
        return True


async def _discover_candidate_schemas(
    route_conn: asyncpg.Connection,
    route_store: RouteStore,
    *,
    tenant_extension: TenantExtension | None = None,
    context: Any | None = None,
) -> list[str]:
    schemas: list[str] = []
    if base_schema := (get_config().database_schema or DEFAULT_DATABASE_SCHEMA):
        schemas.append(base_schema)

    ext = tenant_extension
    if ext is None:
        try:
            ext = load_extension("TENANT", TenantExtension, context=context)
        except Exception:
            ext = None
    if ext is not None:
        try:
            schemas.extend(t.schema for t in await ext.list_tenants() if t.schema)
        except Exception as exc:
            logger.debug("Skipping tenant_ext.list_tenants() during sharding sync: %s", exc)

    schemas.extend(r.tenant_schema for r in await route_store.list_prefixed_routes(route_conn))
    schemas.extend(
        b.tenant_schema
        for b in await route_store.list_buckets(route_conn, states=("active", "sealed"), include_native=False)
    )
    return list(dict.fromkeys(schemas))


@asynccontextmanager
async def _reconcile_scope(
    conn: asyncpg.Connection,
    *,
    route_conn: asyncpg.Connection | None,
    schemas: list[str] | None,
    vector_extension: str | None,
    config: ShardingConfig | None,
    tenant_extension: TenantExtension | None,
    context: Any | None,
) -> AsyncIterator[tuple[asyncpg.Connection, RouteStore, list[str], str, bool]]:
    r_conn = route_conn or conn
    route_store = RouteStore(config or ShardingConfig.from_env())
    try:
        candidates = (
            schemas
            if schemas is not None
            else await _discover_candidate_schemas(r_conn, route_store, tenant_extension=tenant_extension, context=context)
        )
        if candidates:
            existing = {
                str(r["nspname"])
                for r in await conn.fetch(
                    "SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = ANY($1::text[]) AND c.relname = 'memory_units' AND c.relkind IN ('r', 'p')",
                    list(candidates),
                )
            }
            active = [s for s in candidates if s in existing]
        else:
            active = []
        yield r_conn, route_store, active, (vector_extension or configured_vector_extension()), not conn.is_in_transaction()
    finally:
        route_store.close()


async def _restore_shared_memory_units_vector_indexes(
    conn: asyncpg.Connection,
    schema: str,
    route_store: RouteStore,
    *,
    route_conn: asyncpg.Connection,
    vector_extension: str,
    concurrently: bool,
) -> None:
    """Restore shared ``memory_units`` vector indexes after ``ensure_empty_vector_dimension`` drops them."""
    resolved_ext = await detect_vector_extension_async(conn, vector_extension)
    if not uses_per_bank_vector_indexes(resolved_ext):
        row_count = int(
            await conn.fetchval(f"SELECT COUNT(*) FROM {fq_ident(schema, 'memory_units')} WHERE embedding IS NOT NULL")
            or 0
        )
        if not should_defer_index_creation(resolved_ext, row_count):
            await ensure_full_table_vector_index(
                conn,
                schema,
                "memory_units",
                vector_extension=resolved_ext,
                concurrently=concurrently,
            )
        return

    if not per_bank_indexes_are_eager():
        return

    from hindsight_api.engine.vector_index_health import reconcile_bank_vector_indexes

    bank_rows = await run_ignoring_missing_table(
        conn,
        lambda: conn.fetch(f"SELECT bank_id FROM {fq_ident(schema, 'banks')} ORDER BY bank_id"),
        None,
    )
    if not bank_rows:
        return

    prefixed_ids = {r.bank_id for r in await route_store.list_prefixed_routes(route_conn, tenant_schema=schema)}
    idx_clause = index_using_clause(resolved_ext)
    token = _current_schema.set(schema)
    try:
        for row in bank_rows:
            if (bid := str(row["bank_id"])) not in prefixed_ids:
                await reconcile_bank_vector_indexes(conn, schema, bid, idx_clause)
    finally:
        _current_schema.reset(token)


async def _collect_fts_reconcile_targets(
    conn: asyncpg.Connection,
    schema: str,
    routes: list[BankRoute],
    buckets: list[StorageBucket],
    *,
    text_search_extension: str | None,
    pg_search_tokenizer: str | None,
) -> tuple[list[BankRoute], list[StorageBucket]]:
    """Validate text-search compatibility across provisioned shards and pools before mutating any empty one."""
    routes_needing_fts: list[BankRoute] = []
    for route in routes:
        if not route.table_prefix or not await all_shard_tables_exist(conn, schema, route.table_prefix):
            continue
        prefix, bank_id = route.table_prefix, route.bank_id
        if await run_ignoring_missing_table(
            conn,
            lambda s=schema, p=prefix, b=bank_id: ensure_shard_text_search_reconciled(
                conn,
                s,
                p,
                bank_id=b,
                text_search_extension=text_search_extension,
                pg_search_tokenizer=pg_search_tokenizer,
                check_only=True,
            ),
            False,
        ):
            routes_needing_fts.append(route)

    buckets_needing_fts: list[StorageBucket] = []
    for bucket in buckets:
        if not bucket.table_prefix or not await all_shard_tables_exist(conn, schema, bucket.table_prefix):
            continue
        prefix = bucket.table_prefix
        if await run_ignoring_missing_table(
            conn,
            lambda s=schema, p=prefix: ensure_shard_text_search_reconciled(
                conn,
                s,
                p,
                text_search_extension=text_search_extension,
                pg_search_tokenizer=pg_search_tokenizer,
                check_only=True,
            ),
            False,
        ):
            buckets_needing_fts.append(bucket)

    return routes_needing_fts, buckets_needing_fts


async def _apply_fts_reconcile_targets(
    conn: asyncpg.Connection,
    r_conn: asyncpg.Connection,
    schema: str,
    routes_needing_fts: list[BankRoute],
    buckets_needing_fts: list[StorageBucket],
    *,
    text_search_extension: str | None,
    pg_search_tokenizer: str | None,
    concurrently: bool,
) -> tuple[set[str], set[str]]:
    """Reconcile text-search columns/indexes under per-bank and per-bucket advisory locks."""
    synced_bank_ids: set[str] = set()
    for route in routes_needing_fts:
        if not route.table_prefix:
            continue
        async with bank_advisory_lock(conn, schema, route.bank_id):
            if not await all_shard_tables_exist(conn, schema, route.table_prefix):
                continue
            still_active = await r_conn.fetchval(
                f"SELECT EXISTS (SELECT 1 FROM {ROUTES_TABLE} "
                "WHERE tenant_schema = $1 AND bank_id = $2 AND backend = 'sharded' AND table_prefix = $3)",
                schema,
                route.bank_id,
                route.table_prefix,
            )
            if still_active and await ensure_shard_text_search_reconciled(
                conn,
                schema,
                route.table_prefix,
                bank_id=route.bank_id,
                text_search_extension=text_search_extension,
                pg_search_tokenizer=pg_search_tokenizer,
                concurrently=concurrently,
            ):
                synced_bank_ids.add(route.bank_id)

    synced_pool_prefixes: set[str] = set()
    for bucket in buckets_needing_fts:
        if not bucket.table_prefix:
            continue
        async with bucket_advisory_lock(conn, schema, bucket.table_prefix):
            if not await all_shard_tables_exist(conn, schema, bucket.table_prefix):
                continue
            still_active = await r_conn.fetchval(
                f"SELECT EXISTS (SELECT 1 FROM {BUCKETS_TABLE} "
                "WHERE tenant_schema = $1 AND table_prefix = $2 AND state IN ('active', 'sealed'))",
                schema,
                bucket.table_prefix,
            )
            if still_active and await ensure_shard_text_search_reconciled(
                conn,
                schema,
                bucket.table_prefix,
                text_search_extension=text_search_extension,
                pg_search_tokenizer=pg_search_tokenizer,
                concurrently=concurrently,
            ):
                synced_pool_prefixes.add(bucket.table_prefix)

    return synced_bank_ids, synced_pool_prefixes


async def reconcile_schema_templates_and_shards(
    conn: asyncpg.Connection,
    *,
    route_conn: asyncpg.Connection | None = None,
    schemas: list[str] | None = None,
    embedding_dimension: int | None = None,
    vector_extension: str | None = None,
    text_search_extension: str | None = None,
    pg_search_tokenizer: str | None = None,
    config: ShardingConfig | None = None,
    tenant_extension: TenantExtension | None = None,
    context: Any | None = None,
    steps: Sequence[ShardStep] | None = None,
) -> int:
    """Reconcile empty template ``memory_units`` dimension, ``mental_models`` index, and sharded tables."""
    validated_steps = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    synced_count = 0
    async with _reconcile_scope(
        conn,
        route_conn=route_conn,
        schemas=schemas,
        vector_extension=vector_extension,
        config=config,
        tenant_extension=tenant_extension,
        context=context,
    ) as (r_conn, route_store, active_schemas, vec_ext, conc):
        routes_by_schema: dict[str, list[BankRoute]] = {}
        buckets_by_schema: dict[str, list[StorageBucket]] = {}
        if active_schemas:
            for route in await route_store.list_sharded_routes(r_conn):
                routes_by_schema.setdefault(route.tenant_schema, []).append(route)
            for bucket in await route_store.list_buckets(
                r_conn, states=("active", "sealed"), include_native=False
            ):
                buckets_by_schema.setdefault(bucket.tenant_schema, []).append(bucket)

        for schema in active_schemas:
            if embedding_dimension is not None:
                try:
                    if await ensure_empty_vector_dimension(conn, schema, "memory_units", embedding_dimension):
                        await _restore_shared_memory_units_vector_indexes(
                            conn,
                            schema,
                            route_store,
                            route_conn=r_conn,
                            vector_extension=vec_ext,
                            concurrently=conc,
                        )
                except RuntimeError as exc:
                    logger.warning("Skipping memory_units dimension alignment on schema %s: %s", schema, exc)

            await ensure_mental_models_vector_index(conn, schema, vector_extension=vec_ext, concurrently=conc)

            routes = routes_by_schema.get(schema, [])
            buckets = buckets_by_schema.get(schema, [])
            if not routes and not buckets:
                continue

            core_rev = await _get_core_alembic_revision(conn, schema)
            synced_bank_ids: set[str] = set()
            synced_pool_prefixes: set[str] = set()

            # Apply ShardSteps, template-diff, and vector reconciliation first so any newly added
            # or step-migrated search_vector column is present before validating text-search config.
            for route in routes:
                if await sync_route_tables_and_revision(
                    conn,
                    route,
                    core_rev,
                    route_conn=r_conn,
                    embedding_dimension=embedding_dimension,
                    vector_extension=vec_ext,
                    text_search_extension=text_search_extension,
                    pg_search_tokenizer=pg_search_tokenizer,
                    concurrently=conc,
                    steps=validated_steps,
                    reconcile_text_search=False,
                ):
                    synced_bank_ids.add(route.bank_id)

            for bucket in buckets:
                if await sync_bucket_tables_and_revision(
                    conn,
                    bucket,
                    core_rev,
                    route_conn=r_conn,
                    route_store=route_store,
                    embedding_dimension=embedding_dimension,
                    vector_extension=vec_ext,
                    text_search_extension=text_search_extension,
                    pg_search_tokenizer=pg_search_tokenizer,
                    concurrently=conc,
                    steps=validated_steps,
                    reconcile_text_search=False,
                ):
                    synced_pool_prefixes.add(bucket.table_prefix)

            routes_needing_fts, buckets_needing_fts = await _collect_fts_reconcile_targets(
                conn,
                schema,
                routes,
                buckets,
                text_search_extension=text_search_extension,
                pg_search_tokenizer=pg_search_tokenizer,
            )
            fts_banks, fts_pools = await _apply_fts_reconcile_targets(
                conn,
                r_conn,
                schema,
                routes_needing_fts,
                buckets_needing_fts,
                text_search_extension=text_search_extension,
                pg_search_tokenizer=pg_search_tokenizer,
                concurrently=conc,
            )
            synced_bank_ids |= fts_banks
            synced_pool_prefixes |= fts_pools
            synced_count += len(synced_bank_ids) + len(synced_pool_prefixes)
    return synced_count


async def reconcile_shard_vector_indexes(
    conn: asyncpg.Connection,
    *,
    route_conn: asyncpg.Connection | None = None,
    schemas: list[str] | None = None,
    vector_extension: str | None = None,
    config: ShardingConfig | None = None,
    tenant_extension: TenantExtension | None = None,
    context: Any | None = None,
) -> int:
    """Build missing/newly eligible shard vector indexes (e.g. deferred AlloyDB ScaNN) concurrently."""
    built_count = 0
    async with _reconcile_scope(
        conn,
        route_conn=route_conn,
        schemas=schemas,
        vector_extension=vector_extension,
        config=config,
        tenant_extension=tenant_extension,
        context=context,
    ) as (r_conn, route_store, active_schemas, vec_ext, conc):
        for schema in active_schemas:
            await ensure_mental_models_vector_index(conn, schema, vector_extension=vec_ext, concurrently=conc)
            for route in await route_store.list_sharded_routes(r_conn, tenant_schema=schema):
                if (
                    route.table_prefix
                    and await all_shard_tables_exist(conn, schema, route.table_prefix)
                    and not await is_shard_reembed_active(conn, schema, f"{route.table_prefix}_memory_units")
                    and await ensure_shard_vector_index(
                        conn, schema, route.table_prefix, vector_extension=vec_ext, concurrently=conc
                    )
                ):
                    built_count += 1
    return built_count


async def run_migrations_and_sync(context: Any | None, manifest: Any | None = None) -> None:
    """Lifecycle hook registered on ``MANIFEST.migration_hook``."""
    target_manifest = manifest or MANIFEST
    pkg_id = target_manifest.id
    schema = target_manifest.migration_schema or "_omh_pg_bank_sharding"

    await run_extension_migrations(
        pkg_id,
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=schema,
        context=context,
    )

    cfg = ShardingConfig.from_env()
    route_raw_url = cfg.database_url or resolve_extension_database_url(pkg_id, context=context)
    route_libpq = to_libpq_url(await resolve_database_url(route_raw_url))

    engine = getattr(context, "_memory_engine", None) if context is not None else None
    if context is not None:
        from hindsight_api.engine.memories import get_memories

        try:
            active_store = get_memories()
        except Exception:
            active_store = None
        if active_store is not None and getattr(active_store, "_context", None) is None:
            if callable(set_ctx := getattr(active_store, "set_context", None)):
                set_ctx(context)

    core_raw_url = resolve_core_database_url(context=context, engine=engine, include_migration_url=True) or route_raw_url
    core_libpq = to_libpq_url(await resolve_database_url(core_raw_url))

    embeddings = getattr(engine, "embeddings", None)
    data_conn = await asyncpg.connect(core_libpq)
    route_conn = data_conn if route_libpq == core_libpq else await asyncpg.connect(route_libpq)
    try:
        await reconcile_schema_templates_and_shards(
            data_conn,
            route_conn=route_conn,
            embedding_dimension=getattr(embeddings, "dimension", None),
            tenant_extension=getattr(engine, "tenant_extension", None),
            context=context,
        )
    finally:
        if route_conn is not data_conn:
            await route_conn.close()
        await data_conn.close()
