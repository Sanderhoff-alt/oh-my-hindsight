"""Lifecycle migration hook, dimension reconciliation, and pg_catalog template-diff sync."""

from __future__ import annotations

import logging
import os
from collections.abc import Sequence
from typing import Any

import asyncpg
from hindsight_api._vector_index import (
    configured_vector_extension,
    index_type_keyword,
    index_using_clause,
    minimum_rows_for_index,
    per_bank_indexes_are_eager,
    should_defer_index_creation,
    uses_per_bank_vector_indexes,
)
from hindsight_api.config import DEFAULT_DATABASE_SCHEMA, get_config
from hindsight_api.db_url import to_libpq_url
from hindsight_api.extensions import TenantExtension, load_extension
from hindsight_api.pg0 import parse_pg0_url, resolve_database_url
from hindsight_api.schema_context import _current_schema
from hindsight_ext_composite.migrations import resolve_extension_database_url, run_extension_migrations

from pg_bank_sharding.ddl import (
    _ADVISORY_CLASS_ID,
    SHARD_TABLE_ORDER,
    _advisory_key,
    acquire_session_advisory_lock,
    detect_vector_extension_async,
    ensure_empty_vector_dimension,
    ensure_mental_models_vector_index,
    ensure_shard_text_search_reconciled,
    ensure_shard_vector_index,
    get_column_vector_dimension,
    is_shard_reembed_active,
    list_shard_tables_for_prefix,
    release_session_advisory_lock,
    safe_prefixed_ident,
    sync_table_constraints_and_indexes,
)
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.router import ROUTES_TABLE, BankRoute, RouteStore, ShardingConfig, fq_ident, quote_ident
from pg_bank_sharding.shard_steps import (
    SHARD_STEPS,
    ShardRouteInactiveError,
    ShardStep,
    apply_pending_shard_steps,
    initial_shard_schema_version_for_revisions,
    validate_shard_steps,
)

logger = logging.getLogger(__name__)


async def _get_core_alembic_revision(conn: asyncpg.Connection, schema: str) -> str | None:
    query = f"SELECT version_num FROM {fq_ident(schema, 'alembic_version')} ORDER BY version_num"
    try:
        if conn.is_in_transaction():
            async with conn.transaction():
                rows = await conn.fetch(query)
        else:
            rows = await conn.fetch(query)
    except asyncpg.UndefinedTableError:
        return None
    revisions = [str(row["version_num"]) for row in rows if row["version_num"]]
    return ",".join(revisions) if revisions else None


async def _fetch_columns_metadata(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
) -> list[asyncpg.Record]:
    return await conn.fetch(
        """
        SELECT
            a.attname AS column_name,
            format_type(a.atttypid, a.atttypmod) AS full_type,
            a.atttypid,
            a.atttypmod,
            a.attnotnull,
            a.attgenerated::text AS attgenerated,
            pg_get_expr(ad.adbin, ad.adrelid) AS default_expr
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
        WHERE n.nspname = $1
          AND c.relname = $2
          AND a.attnum > 0
          AND NOT a.attisdropped
        ORDER BY a.attnum
        """,
        schema,
        table_name,
    )


def _format_add_column_ddl(col: asyncpg.Record) -> str:
    col_ident = quote_ident(col["column_name"])
    full_type = col["full_type"]
    attgenerated = col["attgenerated"] or ""
    default_expr = col["default_expr"]

    if attgenerated == "s" and default_expr:
        return f"ADD COLUMN IF NOT EXISTS {col_ident} {full_type} GENERATED ALWAYS AS ({default_expr}) STORED"

    parts = [f"ADD COLUMN IF NOT EXISTS {col_ident} {full_type}"]
    if default_expr is not None:
        parts.append(f"DEFAULT {default_expr}")
    if col["attnotnull"] and default_expr is not None:
        parts.append("NOT NULL")
    return " ".join(parts)


async def sync_shard_table_from_template(
    conn: asyncpg.Connection,
    schema: str,
    logical_table: str,
    prefix: str,
    *,
    concurrently: bool = True,
) -> None:
    """Apply additive column diffs, constraints, and non-vector indexes to one shard table."""
    shard_table = f"{prefix}_{logical_table}"
    shard_exists = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2)",
        schema,
        shard_table,
    )
    if not shard_exists:
        return

    template_cols = await _fetch_columns_metadata(conn, schema, logical_table)
    shard_cols = {r["column_name"]: r for r in await _fetch_columns_metadata(conn, schema, shard_table)}
    shard_fq = fq_ident(schema, shard_table)

    for col in template_cols:
        col_name = col["column_name"]
        if logical_table == "memory_units" and col_name == "embedding_next":
            continue
        if col_name not in shard_cols:
            add_clause = _format_add_column_ddl(col)
            await conn.execute(f"ALTER TABLE {shard_fq} {add_clause}")
            continue

        existing = shard_cols[col_name]
        # Safe widening when template shifted varchar(N) -> text or grew varchar length.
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
    configured = vector_extension or configured_vector_extension()
    resolved_ext = await detect_vector_extension_async(conn, configured)
    if minimum_rows_for_index(resolved_ext) <= 0:
        return False
    shard_mu = f"{route.table_prefix}_memory_units"
    if await is_shard_reembed_active(conn, route.tenant_schema, shard_mu):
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
    """Sync all 8 ``<prefix>_*`` tables for ``route`` to match current core templates.

    Applies any pending linear :class:`ShardStep` migrations (where
    ``step.version > shard_schema_version``) before running template-diff sync.

    Returns True if sync ran (False when ``shard_schema_version`` and
    ``synced_core_revision`` already matched and text-search schema/indexes match,
    or when shard tables are not yet provisioned).
    """
    validated_steps = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    if not route.is_sharded or route.table_prefix is None:
        return False

    schema = route.tenant_schema
    r_conn = route_conn or conn
    if r_conn is not conn and conn.is_in_transaction() and not r_conn.is_in_transaction():
        raise RuntimeError(
            "Cannot sync shard route while data conn is in an uncommitted transaction "
            "and separate route_conn is autocommit; use an autocommit data connection or manage "
            "an explicit transaction on route_conn as well."
        )

    lock_key = _advisory_key(schema, route.bank_id)
    session_locked = False
    if conn.is_in_transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1, $2)", _ADVISORY_CLASS_ID, lock_key)
    else:
        await acquire_session_advisory_lock(conn, lock_key)
        session_locked = True

    try:
        existing_shards = await list_shard_tables_for_prefix(conn, schema, route.table_prefix)
        if len(existing_shards) < len(SHARD_TABLE_ORDER):
            logger.debug(
                "Skipping template-diff sync for (%s, %s): only %d/%d shard tables present",
                schema,
                route.bank_id,
                len(existing_shards),
                len(SHARD_TABLE_ORDER),
            )
            return False

        state_row = await r_conn.fetchrow(
            f"SELECT synced_core_revision, shard_schema_version FROM {ROUTES_TABLE} "
            "WHERE tenant_schema = $1 AND bank_id = $2 "
            "  AND backend = 'sharded' AND table_prefix = $3",
            schema,
            route.bank_id,
            route.table_prefix,
        )
        if state_row is None:
            logger.debug(
                "Skipping template-diff sync for (%s, %s): route no longer active for prefix %s",
                schema,
                route.bank_id,
                route.table_prefix,
            )
            return False

        recorded_core_rev: str | None = state_row["synced_core_revision"]
        recorded_shard_ver: int = int(state_row["shard_schema_version"] or 0)
        max_step_version: int | None = None
        if core_revision is not None:
            core_revs = [rev.strip() for rev in core_revision.split(",") if rev.strip()]
            max_step_version = initial_shard_schema_version_for_revisions(core_revs, validated_steps)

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
            logger.info(
                "Aborting shard sync for (%s, %s, prefix=%s): route was deleted or replaced mid-sync",
                schema,
                route.bank_id,
                route.table_prefix,
            )
            return False

        if steps_applied == 0 and core_revision is not None and recorded_core_rev == core_revision:
            dim_matches = True
            if embedding_dimension is not None:
                current_dim = await get_column_vector_dimension(
                    conn,
                    schema,
                    f"{route.table_prefix}_memory_units",
                    "embedding",
                )
                dim_matches = current_dim == embedding_dimension
            if dim_matches:
                fts_reconciled = False
                if reconcile_text_search:
                    fts_reconciled = await ensure_shard_text_search_reconciled(
                        conn,
                        schema,
                        route.table_prefix,
                        bank_id=route.bank_id,
                        text_search_extension=text_search_extension,
                        pg_search_tokenizer=pg_search_tokenizer,
                        concurrently=concurrently,
                    )
                vec_built = await maybe_build_deferred_shard_vector_index(
                    conn,
                    route,
                    vector_extension=vector_extension,
                    concurrently=concurrently,
                )
                return fts_reconciled or vec_built

        for logical_table in SHARD_TABLE_ORDER:
            await sync_shard_table_from_template(
                conn,
                schema,
                logical_table,
                route.table_prefix,
                concurrently=concurrently,
            )

        if reconcile_text_search:
            await ensure_shard_text_search_reconciled(
                conn,
                schema,
                route.table_prefix,
                bank_id=route.bank_id,
                text_search_extension=text_search_extension,
                pg_search_tokenizer=pg_search_tokenizer,
                concurrently=concurrently,
            )

        dim_aligned = True
        if embedding_dimension is not None:
            try:
                await ensure_empty_vector_dimension(
                    conn,
                    schema,
                    f"{route.table_prefix}_memory_units",
                    embedding_dimension,
                )
            except RuntimeError as exc:
                dim_aligned = False
                logger.warning(
                    "Skipping memory_units dimension alignment on shard %s.%s: %s",
                    schema,
                    f"{route.table_prefix}_memory_units",
                    exc,
                )

        if not await is_shard_reembed_active(conn, schema, f"{route.table_prefix}_memory_units"):
            await ensure_shard_vector_index(
                conn,
                schema,
                route.table_prefix,
                vector_extension=vector_extension,
                concurrently=concurrently,
            )

        if core_revision is not None and dim_aligned:
            await r_conn.execute(
                f"UPDATE {ROUTES_TABLE} SET synced_core_revision = $1 "
                "WHERE tenant_schema = $2 AND bank_id = $3 "
                "  AND backend = 'sharded' AND table_prefix = $4",
                core_revision,
                schema,
                route.bank_id,
                route.table_prefix,
            )
        return True
    finally:
        if session_locked:
            await release_session_advisory_lock(
                conn,
                lock_key,
                context_label=f"({schema}, {route.bank_id})",
            )


async def _discover_candidate_schemas(
    route_conn: asyncpg.Connection,
    route_store: RouteStore,
    *,
    tenant_extension: TenantExtension | None = None,
    context: Any | None = None,
) -> list[str]:
    schemas: list[str] = []
    base_schema = get_config().database_schema or DEFAULT_DATABASE_SCHEMA
    if base_schema:
        schemas.append(base_schema)

    ext = tenant_extension
    if ext is None:
        try:
            ext = load_extension("TENANT", TenantExtension, context=context)
        except Exception:
            ext = None
    if ext is not None:
        try:
            tenants = await ext.list_tenants()
            schemas.extend(t.schema for t in tenants if t.schema)
        except Exception as exc:
            logger.debug("Skipping tenant_ext.list_tenants() during sharding sync: %s", exc)

    sharded_routes = await route_store.list_sharded_routes(route_conn)
    schemas.extend(r.tenant_schema for r in sharded_routes)
    return list(dict.fromkeys(schemas))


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
            await conn.fetchval(
                f"SELECT COUNT(*) FROM {fq_ident(schema, 'memory_units')} WHERE embedding IS NOT NULL"
            )
            or 0
        )
        if should_defer_index_creation(resolved_ext, row_count):
            return
        kw = index_type_keyword(resolved_ext)
        conc_kw = "CONCURRENTLY " if concurrently and not conn.is_in_transaction() else ""
        await conn.execute(
            f"CREATE INDEX {conc_kw}IF NOT EXISTS {quote_ident(f'idx_memory_units_embedding_{kw}')} "
            f"ON {fq_ident(schema, 'memory_units')} {index_using_clause(resolved_ext)}"
        )
        return

    if not per_bank_indexes_are_eager():
        return

    from hindsight_api.engine.vector_index_health import reconcile_bank_vector_indexes

    banks_query = f"SELECT bank_id FROM {fq_ident(schema, 'banks')} ORDER BY bank_id"
    try:
        if conn.is_in_transaction():
            async with conn.transaction():
                bank_rows = await conn.fetch(banks_query)
        else:
            bank_rows = await conn.fetch(banks_query)
    except asyncpg.UndefinedTableError:
        return
    if not bank_rows:
        return

    sharded_ids = {r.bank_id for r in await route_store.list_sharded_routes(route_conn, tenant_schema=schema)}
    idx_clause = index_using_clause(resolved_ext)
    token = _current_schema.set(schema)
    try:
        for row in bank_rows:
            bid = str(row["bank_id"])
            if bid in sharded_ids:
                continue
            await reconcile_bank_vector_indexes(conn, schema, bid, idx_clause)
    finally:
        _current_schema.reset(token)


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
    """Reconcile empty template ``memory_units`` dimension, ``mental_models`` index, and sharded tables.

    ``conn`` should be autocommit (not inside an open transaction) so ``CREATE INDEX CONCURRENTLY``
    succeeds cleanly. ``route_conn`` defaults to ``conn`` unless routing metadata lives in a separate DB.
    """
    validated_steps = validate_shard_steps(SHARD_STEPS if steps is None else steps)
    cfg = config or ShardingConfig.from_env()
    r_conn = route_conn or conn
    route_store = RouteStore(cfg)
    synced_count = 0
    try:
        target_schemas = (
            schemas
            if schemas is not None
            else await _discover_candidate_schemas(
                r_conn,
                route_store,
                tenant_extension=tenant_extension,
                context=context,
            )
        )
        vec_ext = vector_extension or configured_vector_extension()

        for schema in target_schemas:
            mu_exists = await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = $1 AND table_name = 'memory_units')",
                schema,
            )
            if not mu_exists:
                continue

            if embedding_dimension is not None:
                try:
                    resized_mu = await ensure_empty_vector_dimension(
                        conn,
                        schema,
                        "memory_units",
                        embedding_dimension,
                    )
                    if resized_mu:
                        await _restore_shared_memory_units_vector_indexes(
                            conn,
                            schema,
                            route_store,
                            route_conn=r_conn,
                            vector_extension=vec_ext,
                            concurrently=not conn.is_in_transaction(),
                        )
                except RuntimeError as exc:
                    # Existing populated shared banks cannot be resized automatically; log loudly.
                    logger.warning("Skipping memory_units dimension alignment on schema %s: %s", schema, exc)

            await ensure_mental_models_vector_index(
                conn,
                schema,
                vector_extension=vec_ext,
                concurrently=not conn.is_in_transaction(),
            )

            core_rev = await _get_core_alembic_revision(conn, schema)
            routes = await route_store.list_sharded_routes(r_conn, tenant_schema=schema)
            synced_bank_ids: set[str] = set()
            conc = not conn.is_in_transaction()

            # Pass 1: Run ShardSteps, template-diff, and vector reconciliation first so any
            # missing or step-migrated search_vector column is in place before FTS validation.
            for route in routes:
                did_sync = await sync_route_tables_and_revision(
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
                )
                if did_sync:
                    synced_bank_ids.add(route.bank_id)

            # Pass 2: Validate FTS across all provisioned shards before mutating any empty shard
            # (mirrors upstream two-pass check without blocking ShardSteps or template-diff).
            routes_needing_fts: list[BankRoute] = []
            for route in routes:
                if not route.table_prefix:
                    continue
                if len(await list_shard_tables_for_prefix(conn, schema, route.table_prefix)) < len(SHARD_TABLE_ORDER):
                    continue
                needs_fts = await ensure_shard_text_search_reconciled(
                    conn,
                    schema,
                    route.table_prefix,
                    bank_id=route.bank_id,
                    text_search_extension=text_search_extension,
                    pg_search_tokenizer=pg_search_tokenizer,
                    check_only=True,
                )
                if needs_fts:
                    routes_needing_fts.append(route)

            # Pass 3: Reconcile FTS only for shards that need index or empty-table column updates.
            for route in routes_needing_fts:
                if not route.table_prefix:
                    continue
                lock_key = _advisory_key(schema, route.bank_id)
                session_locked = False
                if conn.is_in_transaction():
                    await conn.execute("SELECT pg_advisory_xact_lock($1, $2)", _ADVISORY_CLASS_ID, lock_key)
                else:
                    await acquire_session_advisory_lock(conn, lock_key)
                    session_locked = True
                try:
                    if len(await list_shard_tables_for_prefix(conn, schema, route.table_prefix)) < len(
                        SHARD_TABLE_ORDER
                    ):
                        continue
                    still_active = await r_conn.fetchval(
                        f"SELECT EXISTS (SELECT 1 FROM {ROUTES_TABLE} "
                        "WHERE tenant_schema = $1 AND bank_id = $2 "
                        "  AND backend = 'sharded' AND table_prefix = $3)",
                        schema,
                        route.bank_id,
                        route.table_prefix,
                    )
                    if not still_active:
                        continue
                    fts_reconciled = await ensure_shard_text_search_reconciled(
                        conn,
                        schema,
                        route.table_prefix,
                        bank_id=route.bank_id,
                        text_search_extension=text_search_extension,
                        pg_search_tokenizer=pg_search_tokenizer,
                        concurrently=conc,
                    )
                    if fts_reconciled:
                        synced_bank_ids.add(route.bank_id)
                finally:
                    if session_locked:
                        await release_session_advisory_lock(
                            conn,
                            lock_key,
                            context_label=f"({schema}, {route.bank_id})",
                        )

            synced_count += len(synced_bank_ids)
        return synced_count
    finally:
        route_store.close()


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
    cfg = config or ShardingConfig.from_env()
    r_conn = route_conn or conn
    route_store = RouteStore(cfg)
    built_count = 0
    try:
        target_schemas = (
            schemas
            if schemas is not None
            else await _discover_candidate_schemas(
                r_conn,
                route_store,
                tenant_extension=tenant_extension,
                context=context,
            )
        )
        vec_ext = vector_extension or configured_vector_extension()
        conc = not conn.is_in_transaction()
        for schema in target_schemas:
            mu_exists = await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = $1 AND table_name = 'memory_units')",
                schema,
            )
            if not mu_exists:
                continue
            await ensure_mental_models_vector_index(
                conn,
                schema,
                vector_extension=vec_ext,
                concurrently=conc,
            )
            routes = await route_store.list_sharded_routes(r_conn, tenant_schema=schema)
            for route in routes:
                if not route.table_prefix:
                    continue
                existing_shards = await list_shard_tables_for_prefix(conn, schema, route.table_prefix)
                if len(existing_shards) < len(SHARD_TABLE_ORDER):
                    continue
                if await is_shard_reembed_active(conn, schema, f"{route.table_prefix}_memory_units"):
                    continue
                if await ensure_shard_vector_index(
                    conn,
                    schema,
                    route.table_prefix,
                    vector_extension=vec_ext,
                    concurrently=conc,
                ):
                    built_count += 1
        return built_count
    finally:
        route_store.close()


def _resolve_core_db_url(context: Any | None, engine: Any | None) -> str | None:
    core_migration = os.environ.get("HINDSIGHT_API_MIGRATION_DATABASE_URL", "").strip()
    if core_migration:
        return core_migration

    core_env_db = os.environ.get("HINDSIGHT_API_DATABASE_URL", "").strip()
    if core_env_db and not parse_pg0_url(core_env_db).is_pg0:
        return core_env_db

    for candidate in (
        getattr(engine, "db_url", None) if engine is not None else None,
        getattr(context, "_database_url", None) if context is not None else None,
    ):
        if isinstance(candidate, str) and candidate.strip() and not parse_pg0_url(candidate.strip()).is_pg0:
            return candidate.strip()

    if core_env_db:
        return core_env_db

    cfg = get_config()
    for candidate in (cfg.migration_database_url, cfg.database_url):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return None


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
            set_ctx = getattr(active_store, "set_context", None)
            if callable(set_ctx):
                set_ctx(context)

    core_raw_url = _resolve_core_db_url(context, engine) or route_raw_url
    core_libpq = to_libpq_url(await resolve_database_url(core_raw_url))

    embeddings = getattr(engine, "embeddings", None) if engine is not None else None
    embedding_dimension = getattr(embeddings, "dimension", None) if embeddings is not None else None
    tenant_ext = getattr(engine, "tenant_extension", None) if engine is not None else None

    data_conn = await asyncpg.connect(core_libpq)
    route_conn = data_conn if route_libpq == core_libpq else await asyncpg.connect(route_libpq)
    try:
        await reconcile_schema_templates_and_shards(
            data_conn,
            route_conn=route_conn,
            embedding_dimension=embedding_dimension,
            tenant_extension=tenant_ext,
            context=context,
        )
    finally:
        if route_conn is not data_conn:
            await route_conn.close()
        await data_conn.close()


def prefix_index_name(prefix: str, base_name: str) -> str:
    """Re-exported helper for tests inspecting derived shard index names."""
    return safe_prefixed_ident(prefix, base_name)
