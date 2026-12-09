"""Extension maintenance CLI (`pg-bank-sharding-admin`) and `hindsight-admin` sharding bridges."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Any

import asyncpg
import typer
from hindsight_api._vector_index import (
    index_type_keyword,
    index_using_clause,
    should_defer_index_creation,
    uses_per_bank_vector_indexes,
)
from hindsight_api.admin.cli import (
    RenameBankError,
    _admin_connect,
    _move_bank_files,
    _resolve_schemas,
    _run_migration,
    _run_rename_bank,
    _set_fks_deferrable,
    _vector_index_clause,
)
from hindsight_api.admin.reembed import (
    NEXT,
    TABLES as CORE_REEMBED_TABLES,
    SchemaReembed,
    _column_dimension,
    _column_model,
    _create_index,
    _fill_body,
    _function,
    _guard_body,
    _install_function,
    _q,
    _resolve_vector_extension,
    _set_column_model,
    _table,
    _todo_predicate,
    _vector_index_names,
    fact_embedding_text,
    finish_schema,
    reembed_schema,
)
from hindsight_api.config import DEFAULT_DATABASE_SCHEMA, HindsightConfig
from hindsight_api.db_url import is_oracle_url, to_libpq_url
from hindsight_api.engine.embeddings import Embeddings, create_embeddings_from_env, embedding_model_id
from hindsight_api.engine.memories import get_memories, set_memories, sql_memories
from hindsight_api.engine.retain import embedding_processing
from hindsight_api.extensions import DefaultExtensionContext, TenantExtension, load_extension
from hindsight_api.pg0 import resolve_database_url
from hindsight_api.schema_context import _current_schema
from hindsight_ext_composite.migrations import run_extension_migrations

from pg_bank_sharding._vector_indexes import core_reembed_only_scope, reconcile_table_bank_vector_indexes
from pg_bank_sharding.coordination import ADMISSION, BUCKET, OWNER, database_identity, session_lock
from pg_bank_sharding.ddl import (
    SHARD_TABLE_ORDER,
    _advisory_key,
    bucket_advisory_lock,
    get_column_vector_dimension,
    is_shard_reembed_active,
    provision_pool_tables,
    table_exists,
)
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.memories import ShardedPostgresMemories
from pg_bank_sharding.router import (
    ROUTES_TABLE,
    BankRoute,
    RouteStore,
    ShardingConfig,
    StorageBucket,
    fq_ident,
    run_ignoring_missing_table,
)
from pg_bank_sharding.shard_steps import updated_row_count
from pg_bank_sharding.upgrade import reconcile_schema_templates_and_shards, reconcile_shard_vector_indexes

logger = logging.getLogger(__name__)

app = typer.Typer(
    name="pg-bank-sharding-admin",
    help="Sharding-aware maintenance commands for pg-bank-sharding.",
    no_args_is_help=True,
)


def _require_db_config(*, pg_only_cmd: str | None = None) -> HindsightConfig:
    config = HindsightConfig.from_env()
    if not config.database_url:
        typer.echo("Error: Database URL not configured.", err=True)
        raise typer.Exit(1)
    if pg_only_cmd and is_oracle_url(config.database_url):
        typer.echo(f"Error: {pg_only_cmd} is PostgreSQL-only.", err=True)
        raise typer.Exit(1)
    return config


@asynccontextmanager
async def _open_route_conn(
    core_conn: asyncpg.Connection, core_db_url: str
) -> AsyncIterator[tuple[asyncpg.Connection, bool]]:
    """Yield ``(route_conn, same_db)`` reusing ``core_conn`` when routing shares the core DB."""
    route_raw = ShardingConfig.from_env().database_url
    if not route_raw:
        yield core_conn, True
        return
    resolved_core = to_libpq_url(await resolve_database_url(core_db_url))
    resolved_route = to_libpq_url(await resolve_database_url(route_raw))
    if resolved_route == resolved_core:
        yield core_conn, True
        return
    rconn = await asyncpg.connect(resolved_route)
    try:
        yield rconn, False
    finally:
        await rconn.close()


@asynccontextmanager
async def _open_reconcile_conns(
    config: HindsightConfig,
    *,
    run_ext_migrations: bool = False,
) -> AsyncIterator[tuple[asyncpg.Connection, asyncpg.Connection, DefaultExtensionContext, TenantExtension | None]]:
    core_raw = config.migration_database_url or config.database_url
    assert core_raw is not None
    resolved_core = to_libpq_url(await resolve_database_url(core_raw))
    ctx = DefaultExtensionContext(database_url=resolved_core)
    if run_ext_migrations:
        await run_extension_migrations(
            MANIFEST.id,
            version_locations=MIGRATIONS_VERSIONS_DIR,
            schema=MANIFEST.migration_schema,
            context=ctx,
        )
    try:
        tenant_ext: TenantExtension | None = load_extension("TENANT", TenantExtension, context=ctx)
    except Exception:
        tenant_ext = None
    data_conn = await asyncpg.connect(resolved_core)
    try:
        async with _open_route_conn(data_conn, resolved_core) as (route_conn, _):
            yield data_conn, route_conn, ctx, tenant_ext
    finally:
        await data_conn.close()


async def _get_route_safe(route_conn: asyncpg.Connection, schema: str, bank_id: str) -> BankRoute | None:
    store = RouteStore(ShardingConfig.from_env())
    try:
        return await store.get_route(route_conn, schema, bank_id)
    finally:
        store.close()


async def _list_sharded_routes_safe(
    route_conn: asyncpg.Connection, *, schema: str | None = None
) -> list[BankRoute]:
    store = RouteStore(ShardingConfig.from_env())
    try:
        try:
            return await store.list_sharded_routes(route_conn, tenant_schema=schema)
        except asyncpg.UndefinedTableError:
            return []
    finally:
        store.close()


async def _list_prefixed_routes_safe(
    route_conn: asyncpg.Connection, *, schema: str | None = None
) -> list[BankRoute]:
    store = RouteStore(ShardingConfig.from_env())
    try:
        try:
            return await store.list_prefixed_routes(route_conn, tenant_schema=schema)
        except asyncpg.UndefinedTableError:
            return []
    finally:
        store.close()


async def _list_pool_buckets_safe(
    route_conn: asyncpg.Connection,
    *,
    schema: str | None = None,
    states: tuple[str, ...] = ("active", "sealed"),
) -> list[StorageBucket]:
    store = RouteStore(ShardingConfig.from_env())
    try:
        try:
            return await store.list_buckets(route_conn, tenant_schema=schema, states=states, include_native=False)
        except asyncpg.UndefinedTableError:
            return []
    finally:
        store.close()


@asynccontextmanager
async def _with_sharded_store(resolved_db_url: str) -> AsyncIterator[ShardedPostgresMemories]:
    """Scope ``get_memories()`` to a clean store against ``resolved_db_url`` and shut down on exit."""
    prev = get_memories()
    temp_store = ShardedPostgresMemories(context=DefaultExtensionContext(database_url=resolved_db_url))
    temp_store._core_dsn = resolved_db_url
    set_memories(temp_store)
    try:
        yield temp_store
    finally:
        try:
            await temp_store.shutdown()
        finally:
            set_memories(prev)


@asynccontextmanager
async def _with_schema_ctx(schema: str | None) -> AsyncIterator[None]:
    if not schema:
        yield
        return
    token = _current_schema.set(schema)
    try:
        yield
    finally:
        _current_schema.reset(token)


# ---------------------------------------------------------------------- migrate & repair-vector-indexes


async def _run_cli_migrate(
    config: HindsightConfig,
    *,
    schema: str | None,
    embedding_dimension: int | None,
    skip_extension_reconcile: bool,
) -> list[str]:
    schemas = await _run_migration(
        config.database_url,
        schema=schema,
        base_schema=config.database_schema,
        embedding_dimension=embedding_dimension,
        ensure_extensions=not skip_extension_reconcile,
    )
    async with _open_reconcile_conns(config, run_ext_migrations=True) as (data_conn, route_conn, ctx, tenant_ext):
        synced = await reconcile_schema_templates_and_shards(
            data_conn,
            route_conn=route_conn,
            schemas=[schema] if schema else None,
            embedding_dimension=embedding_dimension,
            vector_extension=config.vector_extension,
            text_search_extension=config.text_search_extension,
            pg_search_tokenizer=config.text_search_extension_pg_search_tokenizer,
            tenant_extension=tenant_ext,
            context=ctx,
        )
        logger.info("Synced %d sharded bank route(s)", synced)
    return schemas


@app.command(name="migrate")
def migrate(
    schema: str | None = typer.Option(
        None,
        "--schema",
        "-s",
        help="Database schema to migrate. If omitted, migrates the base schema and all discovered tenant schemas.",
    ),
    embedding_dimension: int | None = typer.Option(
        None, "--embedding-dimension", help="Expected embedding dimension to enforce after migrations."
    ),
    skip_extension_reconcile: bool = typer.Option(
        False, "--skip-extension-reconcile", help="Skip core post-migration vector/text-search reconcile."
    ),
) -> None:
    """Run core Alembic migrations plus pg_bank_sharding route & shard template-diff sync."""
    config = _require_db_config()
    schemas = asyncio.run(
        _run_cli_migrate(
            config,
            schema=schema,
            embedding_dimension=embedding_dimension,
            skip_extension_reconcile=skip_extension_reconcile,
        )
    )
    typer.echo(f"Migrated and synced pg_bank_sharding across {len(schemas)} schema(s).")


async def _run_cli_repair_vector_indexes(config: HindsightConfig, *, schema: str | None) -> int:
    async with _open_reconcile_conns(config) as (data_conn, route_conn, ctx, tenant_ext):
        return await reconcile_shard_vector_indexes(
            data_conn,
            route_conn=route_conn,
            schemas=[schema] if schema else None,
            vector_extension=config.vector_extension,
            tenant_extension=tenant_ext,
            context=ctx,
        )


@app.command(name="repair-vector-indexes")
def repair_vector_indexes(
    schema: str | None = typer.Option(
        None,
        "--schema",
        "-s",
        help="Database schema to inspect. If omitted, reconciles the base schema and all discovered tenant schemas.",
    ),
) -> None:
    """Build missing or newly eligible shard vector indexes (e.g. AlloyDB ScaNN >= 10k rows) CONCURRENTLY."""
    config = _require_db_config(pg_only_cmd="repair-vector-indexes")
    built = asyncio.run(_run_cli_repair_vector_indexes(config, schema=schema))
    typer.echo(f"Built {built} missing/deferred shard vector index(es).")


# ---------------------------------------------------------------------- rename-bank


_PREFIXED_STORE_TABLE_RE = re.compile(
    r"^(pool_\d+|bank_[0-9a-f]{8})_(" + "|".join(SHARD_TABLE_ORDER) + r")$"
)

_SCOPED_RIGID_BANK_ID_FKS_SQL = """
    SELECT c.conrelid::regclass::text AS tbl,
           c.conname,
           src.relname AS table_name,
           ref.relname AS referenced_table
    FROM pg_constraint c
    JOIN pg_namespace n ON n.oid = c.connamespace
    JOIN pg_class src ON src.oid = c.conrelid
    JOIN pg_class ref ON ref.oid = c.confrelid
    WHERE c.contype = 'f' AND n.nspname = $1 AND NOT c.condeferrable
      AND EXISTS (
          SELECT 1 FROM pg_attribute a
          WHERE a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey) AND a.attname = 'bank_id'
      )
"""


def _table_included_for_rename(table_name: str, route: BankRoute) -> bool:
    """Include control-plane tables and only the renamed bank's own 8-table store group."""
    own_store_tables = (
        {f"{route.table_prefix}_{t}" for t in SHARD_TABLE_ORDER}
        if route.has_prefix and route.table_prefix
        else set(SHARD_TABLE_ORDER)
    )
    if table_name in own_store_tables:
        return True
    if route.has_prefix and table_name in SHARD_TABLE_ORDER:
        return False
    return _PREFIXED_STORE_TABLE_RE.match(table_name) is None


async def _clear_deleted_tombstone(route_conn: asyncpg.Connection, schema: str, bank_id: str) -> None:
    await route_conn.execute(
        f"DELETE FROM {ROUTES_TABLE} WHERE tenant_schema = $1 AND bank_id = $2 AND backend = 'deleted'",
        schema,
        bank_id,
    )


async def _rename_route_row(
    route_conn: asyncpg.Connection, schema: str, old_bank_id: str, new_bank_id: str
) -> int:
    await _clear_deleted_tombstone(route_conn, schema, new_bank_id)
    status = await route_conn.execute(
        f"UPDATE {ROUTES_TABLE} SET bank_id = $1 WHERE tenant_schema = $2 AND bank_id = $3",
        new_bank_id,
        schema,
        old_bank_id,
    )
    return updated_row_count(status)


async def _move_scoped_bank_rows(
    conn: asyncpg.Connection,
    schema: str,
    old_bank_id: str,
    new_bank_id: str,
    route: BankRoute,
    *,
    dry_run: bool,
    rename_route_in_tx: bool = False,
) -> dict[str, int]:
    """Move control-plane rows + ``route``'s own store tables (and optionally route row) in one transaction."""
    banks = fq_ident(schema, "banks")
    aliases = fq_ident(schema, "bank_aliases")
    ops_tbl = fq_ident(schema, "async_operations")
    tx = conn.transaction()
    await tx.start()
    try:
        if not await conn.fetchval(f"SELECT 1 FROM {banks} WHERE bank_id = $1 FOR UPDATE", old_bank_id):
            raise RenameBankError(f"bank '{old_bank_id}' does not exist in schema '{schema}'")
        if await conn.fetchval(f"SELECT 1 FROM {banks} WHERE bank_id = $1", new_bank_id):
            raise RenameBankError(f"bank '{new_bank_id}' already exists in schema '{schema}'")
        alias_owner = await conn.fetchval(f"SELECT bank_id FROM {aliases} WHERE alias = $1", new_bank_id)
        if alias_owner is not None and alias_owner != old_bank_id:
            raise RenameBankError(f"'{new_bank_id}' is an alias of bank '{alias_owner}' in schema '{schema}'")
        if alias_owner is not None:
            await conn.execute(f"DELETE FROM {aliases} WHERE alias = $1", new_bank_id)
        active = await conn.fetchval(
            f"SELECT count(*) FROM {ops_tbl} WHERE bank_id = $1 AND status IN ('pending', 'processing')",
            old_bank_id,
        )
        if active:
            raise RenameBankError(
                f"bank '{old_bank_id}' has {active} pending or processing operation(s); "
                "wait for them to finish or cancel them, then retry"
            )
        all_tables = await conn.fetch(
            """
            SELECT c.table_name
            FROM information_schema.columns c
            JOIN information_schema.tables t
              ON t.table_schema = c.table_schema AND t.table_name = c.table_name
            WHERE c.table_schema = $1 AND c.column_name = 'bank_id' AND t.table_type = 'BASE TABLE'
            ORDER BY c.table_name
            """,
            schema,
        )
        scoped_tables = [row["table_name"] for row in all_tables if _table_included_for_rename(row["table_name"], route)]
        await conn.execute("SET CONSTRAINTS ALL DEFERRED")
        moved = await sql_memories().admin_move_bank_id(
            conn=conn,
            schema=schema,
            tables=scoped_tables,
            old_bank_id=old_bank_id,
            new_bank_id=new_bank_id,
        )
        await conn.execute("SET CONSTRAINTS ALL IMMEDIATE")
        if rename_route_in_tx:
            if route_rows := await _rename_route_row(conn, schema, old_bank_id, new_bank_id):
                moved[ROUTES_TABLE] = route_rows
    except BaseException:
        await tx.rollback()
        raise
    await (tx.rollback() if dry_run else tx.commit())
    return moved


def _invalidate_renamed_routes(
    stores: tuple[Any, ...], schema: str, old_bank_id: str, new_bank_id: str
) -> None:
    for st in stores:
        if isinstance(st, ShardedPostgresMemories):
            st._invalidate_bank_route_state(schema, old_bank_id)
            st._invalidate_bank_route_state(schema, new_bank_id)


async def run_sharded_rename_bank(
    db_url: str,
    schema: str,
    old_bank_id: str,
    new_bank_id: str,
    *,
    dry_run: bool,
) -> dict[str, int]:
    """Rename a shared or sharded bank, keeping ``_omh_pg_bank_sharding.bank_storage_routes`` in sync."""
    resolved_url = to_libpq_url(await resolve_database_url(db_url))
    prev_store = get_memories()
    conn = await _admin_connect(resolved_url)
    try:
        async with (
            _with_sharded_store(resolved_url) as active_store,
            _with_schema_ctx(schema),
            _open_route_conn(conn, resolved_url) as (route_conn, same_db),
        ):
            async with active_store.bank_lifecycle([old_bank_id, new_bank_id], schema=schema):
                for bank in (old_bank_id, new_bank_id):
                    if await route_conn.fetchval(f"SELECT EXISTS(SELECT 1 FROM {ROUTES_TABLE} WHERE tenant_schema=$1 AND bank_id=$2 AND migration_state<>'idle')", schema, bank):
                        raise RenameBankError("Rename requires promotion/recovery to finish; retry later")
                route = await _get_route_safe(route_conn, schema, old_bank_id)
                target_route = await _get_route_safe(route_conn, schema, new_bank_id)
                if target_route is not None:
                    raise RenameBankError(
                        f"route for bank '{new_bank_id}' already exists in schema '{schema}' ({target_route.backend})"
                    )

                if route is None:
                    moved = await _run_rename_bank(resolved_url, schema, old_bank_id, new_bank_id, dry_run=dry_run)
                    if not dry_run:
                        await _clear_deleted_tombstone(route_conn, schema, new_bank_id)
                        _invalidate_renamed_routes((active_store, prev_store), schema, old_bank_id, new_bank_id)
                    return moved

                all_rigid = await conn.fetch(_SCOPED_RIGID_BANK_ID_FKS_SQL, schema)
                rigid = [
                    fk
                    for fk in all_rigid
                    if _table_included_for_rename(fk["table_name"], route)
                    and _table_included_for_rename(fk["referenced_table"], route)
                ]
                try:
                    await _set_fks_deferrable(conn, rigid, "DEFERRABLE INITIALLY IMMEDIATE")
                except asyncpg.exceptions.LockNotAvailableError as exc:
                    raise RenameBankError(
                        "could not lock the bank tables within 5s to prepare the rename; retry when fewer long transactions run"
                    ) from exc
                try:
                    if same_db:
                        moved = await _move_scoped_bank_rows(
                            conn,
                            schema,
                            old_bank_id,
                            new_bank_id,
                            route,
                            dry_run=dry_run,
                            rename_route_in_tx=True,
                        )
                    else:
                        moved = await _move_scoped_bank_rows(
                            conn,
                            schema,
                            old_bank_id,
                            new_bank_id,
                            route,
                            dry_run=dry_run,
                            rename_route_in_tx=False,
                        )
                        if not dry_run:
                            if route_rows := await _rename_route_row(route_conn, schema, old_bank_id, new_bank_id):
                                moved[ROUTES_TABLE] = route_rows
                        else:
                            moved[ROUTES_TABLE] = 1
                finally:
                    try:
                        await _set_fks_deferrable(conn, rigid, "NOT DEFERRABLE")
                    except Exception:
                        pass

                if not dry_run:
                    _invalidate_renamed_routes((active_store, prev_store), schema, old_bank_id, new_bank_id)
                    from pg_bank_sharding._seams import shard_route_scope
                    from pg_bank_sharding.coordination import operation_frame
                    frame = operation_frame.get()
                    if frame and (schema,new_bank_id) in frame.leases:
                        frame.leases[(schema,new_bank_id)].route = BankRoute(schema,new_bank_id,route.backend,route.table_prefix)
                    with shard_route_scope(schema, new_bank_id, route.table_prefix):
                        files = await _move_bank_files(conn, resolved_url, schema, old_bank_id, new_bank_id)
                    typer.echo(f"Stored files: {files} re-keyed under the new bank id")
                    if route.uses_partial_vector_indexes and (idx_clause := _vector_index_clause()) is not None:
                        from hindsight_api.engine.vector_index_health import reconcile_bank_vector_indexes

                        try:
                            await reconcile_bank_vector_indexes(conn, schema, new_bank_id, idx_clause)
                        except Exception as exc:  # noqa: BLE001 — rename already committed
                            typer.echo(
                                f"Vector indexes: could not be rebuilt ({exc}). The rename itself succeeded. "
                                f"Re-run `hindsight-admin repair-bank --bank {new_bank_id}` once the cause is "
                                "cleared; until then recall on this bank runs without its index.",
                                err=True,
                            )
                return moved
    finally:
        await conn.close()


@app.command(name="rename-bank")
def rename_bank(
    old_bank_id: str = typer.Option(..., "--from", help="Current bank id."),
    new_bank_id: str = typer.Option(..., "--to", help="New bank id. Must not exist yet."),
    schema: str | None = typer.Option(
        None, "--schema", "-s", help="Database schema the bank lives in. Defaults to the configured base schema."
    ),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Run the whole rename, report what would move, then roll back."
    ),
) -> None:
    """Sharding-aware ``rename-bank``: moves core + ``<prefix>_*`` rows and updates ``bank_storage_routes``."""
    if not new_bank_id.strip() or new_bank_id == old_bank_id:
        typer.echo("Error: --to must be a non-empty id different from --from.", err=True)
        raise typer.Exit(2)

    config = _require_db_config(pg_only_cmd="rename-bank")
    target_schema = schema or config.database_schema or DEFAULT_DATABASE_SCHEMA
    typer.echo(f"Renaming bank '{old_bank_id}' -> '{new_bank_id}' in schema '{target_schema}'...")
    try:
        assert config.database_url is not None
        moved = asyncio.run(
            run_sharded_rename_bank(config.database_url, target_schema, old_bank_id, new_bank_id, dry_run=dry_run)
        )
    except RenameBankError as exc:
        typer.echo(f"Error: {exc}", err=True)
        raise typer.Exit(1) from exc

    for table, count in sorted(moved.items()):
        typer.echo(f"  {table}: {count}")
    if dry_run:
        typer.echo("Dry run complete; rolled back cleanly.")


# ---------------------------------------------------------------------- reembed


async def _shard_texts(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    after: Any | None,
    limit: int,
) -> list[tuple[Any, str, str]]:
    cursor = "AND x.id > $2" if after is not None else ""
    args: list[Any] = [limit, after] if after is not None else [limit]
    rows = await conn.fetch(
        f"SELECT x.id, x.xmin::text AS version, x.fact_type, x.text, "
        f"       x.occurred_start, x.occurred_end, x.mentioned_at, "
        f"       ARRAY(SELECT e.canonical_name FROM {_table(schema, f'{prefix}_unit_entities')} ue "
        f"             JOIN {_table(schema, f'{prefix}_entities')} e ON e.id = ue.entity_id "
        f"             WHERE ue.unit_id = x.id) AS entities "
        f"FROM {_table(schema, f'{prefix}_memory_units')} x "
        f"WHERE {_todo_predicate()} {cursor} ORDER BY x.id LIMIT $1",
        *args,
    )
    return [
        (
            r["id"],
            r["version"],
            fact_embedding_text(
                fact_type=r["fact_type"],
                text=r["text"],
                entities=list(r["entities"]),
                occurred_start=r["occurred_start"],
                occurred_end=r["occurred_end"],
                mentioned_at=r["mentioned_at"],
            ),
        )
        for r in rows
    ]


async def _fill_shard_pass(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    embeddings: Embeddings,
    *,
    batch_size: int,
    concurrency: int,
    sleep_s: float,
) -> int:
    update_sql = (
        f"UPDATE {_table(schema, f'{prefix}_memory_units')} x SET {NEXT} = v.e::vector "
        "FROM unnest($1::uuid[], $2::text[], $3::text[]) AS v(k0, version, e) "
        "WHERE x.id = v.k0 AND x.xmin::text = v.version"
    )
    db = asyncio.Lock()
    slots = asyncio.Semaphore(concurrency)

    async def embed_and_write(rows: list[tuple[Any, str, str]]) -> None:
        try:
            vectors = await embedding_processing.generate_embeddings_batch(embeddings, [r[2] for r in rows])
            async with db:
                await conn.execute(
                    update_sql,
                    [r[0] for r in rows],
                    [r[1] for r in rows],
                    ["[" + ",".join(str(float(x)) for x in v) + "]" for v in vectors],
                )
            if sleep_s:
                await asyncio.sleep(sleep_s)
        finally:
            slots.release()

    done = 0
    after = None
    async with asyncio.TaskGroup() as group:
        while True:
            await slots.acquire()
            async with db:
                rows = await _shard_texts(conn, schema, prefix, after, batch_size)
            if not rows:
                slots.release()
                break
            group.create_task(embed_and_write(rows))
            done += len(rows)
            after = rows[-1][0]
    return done


async def _finish_shard_table(conn: asyncpg.Connection, schema: str, mu_table: str) -> None:
    if await _column_dimension(conn, schema, mu_table, NEXT) is not None:
        if await is_shard_reembed_active(conn, schema, mu_table):
            raise RuntimeError(
                f"{schema}.{mu_table}: the re-embed has not swapped yet; run reembed without --finish first"
            )
        await conn.execute(f"ALTER TABLE {_table(schema, mu_table)} DROP COLUMN IF EXISTS {NEXT}")
    await conn.execute(f"DROP TRIGGER IF EXISTS hindsight_reembed ON {_table(schema, mu_table)}")
    await conn.execute(f"DROP FUNCTION IF EXISTS {_function(schema, mu_table)}()")


async def _reconcile_pool_post_swap_indexes(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    mu_table: str,
    ext: str,
    *,
    pool_members: list[str] | None,
    route_store: RouteStore | None,
    route_conn: asyncpg.Connection | None,
) -> None:
    if not uses_per_bank_vector_indexes(ext):
        return
    post_members = (
        await route_store.list_pool_members(route_conn or conn, schema, prefix)
        if route_store is not None
        else list(pool_members or ())
    )
    current_clause = index_using_clause(ext)
    for bank_id in post_members:
        await reconcile_table_bank_vector_indexes(conn, schema, mu_table, bank_id, current_clause)


async def _swap_shard_embedding_column(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    mu_table: str,
    mu_fq: str,
    model_id: str,
    embeddings: Embeddings,
    *,
    batch_size: int,
    concurrency: int,
) -> int:
    for attempt in range(1, 21):
        try:
            async with conn.transaction():
                await conn.execute("SET LOCAL lock_timeout = '5s'")
                await conn.execute(f"LOCK TABLE {mu_fq} IN SHARE ROW EXCLUSIVE MODE")
                tail = await _fill_shard_pass(
                    conn, schema, prefix, embeddings, batch_size=batch_size, concurrency=concurrency, sleep_s=0
                )
                await conn.execute(f"ALTER TABLE {mu_fq} DROP COLUMN embedding")
                await conn.execute(f"ALTER TABLE {mu_fq} RENAME COLUMN {NEXT} TO embedding")
                await _install_function(conn, schema, mu_table, _guard_body(model_id))
                return tail
        except (asyncpg.LockNotAvailableError, asyncpg.DeadlockDetectedError):
            await asyncio.sleep(min(attempt, 10))
    raise RuntimeError(f"{schema}.{mu_table}: could not acquire swap lock")


async def _reembed_shard_table(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    ext: str,
    embeddings: Embeddings,
    *,
    batch_size: int,
    concurrency: int,
    sleep_s: float,
    is_pool: bool = False,
    pool_members: list[str] | None = None,
    route_store: RouteStore | None = None,
    route_conn: asyncpg.Connection | None = None,
) -> int:
    mu_table = f"{prefix}_memory_units"
    mu_fq = _table(schema, mu_table)

    dim = embeddings.dimension
    model_id = embedding_model_id(embeddings)
    if await _column_dimension(conn, schema, mu_table, NEXT) is None and await is_shard_reembed_active(
        conn, schema, mu_table
    ):
        swapped_to = await _column_model(conn, schema, mu_table, "embedding")
        if swapped_to not in (None, model_id):
            raise RuntimeError(
                f"{schema}.{mu_table}: already swapped to {swapped_to}, but this run's model is {model_id}. "
                "To move to this model, run `reembed --finish` first, then re-run."
            )
        if await _column_dimension(conn, schema, mu_table, "embedding") == dim:
            if is_pool:
                # Heal post-swap partial indexes if a previous run crashed after RENAME COLUMN.
                await _reconcile_pool_post_swap_indexes(
                    conn,
                    schema,
                    prefix,
                    mu_table,
                    ext,
                    pool_members=pool_members,
                    route_store=route_store,
                    route_conn=route_conn,
                )
            return 0

    next_dim = await _column_dimension(conn, schema, mu_table, NEXT)
    if next_dim is not None and (next_dim != dim or await _column_model(conn, schema, mu_table, NEXT) != model_id):
        await conn.execute(f"ALTER TABLE {mu_fq} DROP COLUMN {NEXT}")
    await conn.execute(f"ALTER TABLE {mu_fq} ADD COLUMN IF NOT EXISTS {NEXT} vector({dim})")
    if await _column_model(conn, schema, mu_table, NEXT) != model_id:
        await _set_column_model(conn, schema, mu_table, NEXT, model_id)
    await _install_function(conn, schema, mu_table, _fill_body("memory_units"))
    await conn.execute(f"DROP TRIGGER IF EXISTS hindsight_reembed ON {mu_fq}")
    await conn.execute(
        f"CREATE TRIGGER hindsight_reembed BEFORE INSERT OR UPDATE ON {mu_fq} "
        f"FOR EACH ROW EXECUTE FUNCTION {_function(schema, mu_table)}()"
    )
    for name in await _vector_index_names(conn, schema, mu_table, "embedding"):
        await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_q(schema)}.{_q(name)}")
    await _create_index(
        conn, schema, f"hindsight_reembed_todo_{mu_table}", f"{mu_fq} (id) WHERE {_todo_predicate()}"
    )

    done = 0
    while True:
        n = await _fill_shard_pass(
            conn, schema, prefix, embeddings, batch_size=batch_size, concurrency=concurrency, sleep_s=sleep_s
        )
        done += n
        if n < batch_size:
            break

    next_clause = index_using_clause(ext).replace("(embedding ", f"({NEXT} ")
    if is_pool and uses_per_bank_vector_indexes(ext):
        for bank_id in pool_members or ():
            await reconcile_table_bank_vector_indexes(conn, schema, mu_table, bank_id, next_clause)
    else:
        rows_cnt = int(await conn.fetchval(f"SELECT count(*) FROM {mu_fq} WHERE {NEXT} IS NOT NULL") or 0)
        if not should_defer_index_creation(ext, rows_cnt):
            await _create_index(conn, schema, f"idx_{prefix}_mu_emb_{index_type_keyword(ext)}", f"{mu_fq} {next_clause}")

    done += await _swap_shard_embedding_column(
        conn,
        schema,
        prefix,
        mu_table,
        mu_fq,
        model_id,
        embeddings,
        batch_size=batch_size,
        concurrency=concurrency,
    )

    if is_pool:
        # Catch banks admitted to this pool during fill whose indexes lived on the dropped `embedding` column.
        await _reconcile_pool_post_swap_indexes(
            conn,
            schema,
            prefix,
            mu_table,
            ext,
            pool_members=pool_members,
            route_store=route_store,
            route_conn=route_conn,
        )

    await conn.execute(f"ANALYZE {mu_fq}")
    return done


async def _finish_schema_sharded(
    conn: asyncpg.Connection,
    target_schema: str,
    routes: list[BankRoute],
    pool_buckets: list[StorageBucket],
    migrating_banks: set[str],
) -> SchemaReembed:
    res = await finish_schema(conn, target_schema)
    for route in routes:
        if route.table_prefix:
            async with AsyncExitStack() as shard_lock:
                if route.bank_id not in migrating_banks:
                    await shard_lock.enter_async_context(
                        session_lock(conn, OWNER, _advisory_key(target_schema, route.bank_id))
                    )
                await _finish_shard_table(conn, target_schema, f"{route.table_prefix}_memory_units")
    for bucket in pool_buckets:
        async with bucket_advisory_lock(conn, target_schema, bucket.table_prefix):
            await _finish_shard_table(conn, target_schema, f"{bucket.table_prefix}_memory_units")
    return res


async def _reembed_schema_sharded(
    conn: asyncpg.Connection,
    route_conn: asyncpg.Connection,
    route_store: RouteStore,
    resolved_url: str,
    target_schema: str,
    routes: list[BankRoute],
    migrating_banks: set[str],
    ext: str,
    embeddings: Embeddings,
    *,
    batch_size: int,
    concurrency: int,
    sleep_s: float,
) -> SchemaReembed:
    core_exists = bool(await conn.fetchval("SELECT to_regclass($1)", f'"{target_schema}".{CORE_REEMBED_TABLES[0]}'))
    if core_exists:
        with core_reembed_only_scope():
            res = await reembed_schema(
                conn,
                resolved_url,
                target_schema,
                embeddings,
                batch_size=batch_size,
                concurrency=concurrency,
                sleep_s=sleep_s,
            )
    else:
        res = SchemaReembed(target_schema, "swapped", 0)

    shard_done = 0
    for route in routes:
        if route.table_prefix:
            async with AsyncExitStack() as shard_lock:
                if route.bank_id not in migrating_banks:
                    await shard_lock.enter_async_context(
                        session_lock(conn, OWNER, _advisory_key(target_schema, route.bank_id))
                    )
                shard_done += await _reembed_shard_table(
                    conn,
                    target_schema,
                    route.table_prefix,
                    ext,
                    embeddings,
                    batch_size=batch_size,
                    concurrency=concurrency,
                    sleep_s=sleep_s,
                    is_pool=False,
                )
    processed_pools: set[str] = set()
    while True:
        current_pools = await _list_pool_buckets_safe(route_conn, schema=target_schema)
        pending_pools = [b for b in current_pools if b.table_prefix not in processed_pools]
        if not pending_pools:
            break
        for bucket in pending_pools:
            processed_pools.add(bucket.table_prefix)
            async with bucket_advisory_lock(conn, target_schema, bucket.table_prefix):
                members = await route_store.list_pool_members(route_conn, target_schema, bucket.table_prefix)
                shard_done += await _reembed_shard_table(
                    conn,
                    target_schema,
                    bucket.table_prefix,
                    ext,
                    embeddings,
                    batch_size=batch_size,
                    concurrency=concurrency,
                    sleep_s=sleep_s,
                    is_pool=True,
                    pool_members=members,
                    route_store=route_store,
                    route_conn=route_conn,
                )
    return SchemaReembed(target_schema, res.status, res.rows_embedded + shard_done)


async def run_sharded_reembed(
    db_url: str,
    schemas: list[str],
    *,
    finish: bool,
    batch_size: int = 256,
    concurrency: int = 4,
    sleep_s: float = 0.0,
) -> list[SchemaReembed]:
    """Re-embed core shared tables, rollover ``pool_*_memory_units``, and dedicated ``bank_*_memory_units``."""
    resolved_url = to_libpq_url(await resolve_database_url(db_url))
    embeddings: Embeddings | None = None
    ext = "pgvector"
    if not finish:
        embeddings = create_embeddings_from_env()
        await embeddings.initialize()
        ext = await asyncio.to_thread(_resolve_vector_extension, resolved_url)

    conn = await _admin_connect(resolved_url)
    results: list[SchemaReembed] = []
    try:
        async with _with_sharded_store(resolved_url), _open_route_conn(conn, resolved_url) as (route_conn, _):
            route_store = RouteStore(ShardingConfig.from_env())
            try:
                for target_schema in schemas:
                    async with _with_schema_ctx(target_schema):
                        async with AsyncExitStack() as ownership:
                            # Lock hierarchy: OWNER(schema, bank_id) -> ... -> BUCKET(schema, pool_prefix).
                            # Fence only actively migrating banks (bounded by max_concurrent_migrations)
                            # rather than locking every bank in `banks` upfront (which blows lock tables at scale).
                            migrating_rows = await run_ignoring_missing_table(
                                route_conn,
                                lambda ts=target_schema: route_conn.fetch(
                                    f"SELECT bank_id FROM {ROUTES_TABLE} "
                                    "WHERE tenant_schema = $1 AND migration_state <> 'idle' ORDER BY bank_id",
                                    ts,
                                ),
                                [],
                                regclass_name=ROUTES_TABLE,
                            )
                            migrating_banks: set[str] = set()
                            for row in migrating_rows:
                                bank_id = str(row["bank_id"])
                                migrating_banks.add(bank_id)
                                await ownership.enter_async_context(
                                    session_lock(conn, OWNER, _advisory_key(target_schema, bank_id))
                                )

                            routes = await _list_sharded_routes_safe(route_conn, schema=target_schema)
                            if finish:
                                pool_buckets = await _list_pool_buckets_safe(route_conn, schema=target_schema)
                                results.append(
                                    await _finish_schema_sharded(
                                        conn, target_schema, routes, pool_buckets, migrating_banks
                                    )
                                )
                                continue

                            assert embeddings is not None
                            results.append(
                                await _reembed_schema_sharded(
                                    conn,
                                    route_conn,
                                    route_store,
                                    resolved_url,
                                    target_schema,
                                    routes,
                                    migrating_banks,
                                    ext,
                                    embeddings,
                                    batch_size=batch_size,
                                    concurrency=concurrency,
                                    sleep_s=sleep_s,
                                )
                            )
            finally:
                route_store.close()
        return results
    finally:
        await conn.close()


@app.command(name="reembed")
def reembed(
    schema: str | None = typer.Option(
        None, "--schema", "-s", help="Schema to re-embed. Mutually exclusive with --all-schemas."
    ),
    all_schemas: bool = typer.Option(
        False, "--all-schemas", help="Re-embed the base schema and every discovered tenant schema, one at a time."
    ),
    finish: bool = typer.Option(
        False, "--finish", help="Remove the write guard once every server runs the new embedding model."
    ),
    batch_size: int = typer.Option(256, "--batch-size", help="Rows embedded and written per transaction."),
    concurrency: int = typer.Option(4, "--concurrency", min=1, help="Batches sent to the embedding model at once."),
    sleep_s: float = typer.Option(0.0, "--sleep", help="Seconds to pause between batches."),
) -> None:
    """Sharding-aware ``reembed``: re-embeds core tables plus every ``<prefix>_memory_units`` shard."""
    if bool(schema) == all_schemas:
        typer.echo("Error: pass exactly one of --schema <name> or --all-schemas.", err=True)
        raise typer.Exit(2)
    config = _require_db_config(pg_only_cmd="reembed")
    assert config.database_url is not None
    schemas = [schema] if schema else asyncio.run(_resolve_schemas(config.database_schema))
    for r in asyncio.run(
        run_sharded_reembed(
            config.database_url,
            schemas,
            finish=finish,
            batch_size=batch_size,
            concurrency=concurrency,
            sleep_s=sleep_s,
        )
    ):
        rows = f", {r.rows_embedded} rows embedded" if r.rows_embedded else ""
        typer.echo(f"  {r.schema}: {r.status}{rows}")


# ---------------------------------------------------------------------- check-backup


async def _has_sharded_routes_for_schema(db_url: str, schema: str) -> bool:
    conn = await _admin_connect(db_url)
    try:
        async with _open_route_conn(conn, db_url) as (route_conn, _):
            if await _list_prefixed_routes_safe(route_conn, schema=schema):
                return True
            non_dropped_pools = await _list_pool_buckets_safe(
                route_conn, schema=schema, states=("active", "sealed", "dropping")
            )
            return bool(non_dropped_pools)
    finally:
        await conn.close()


def _extract_schema_flag(args: list[str], default_schema: str) -> str:
    for idx, arg in enumerate(args):
        if arg in ("--schema", "-s") and idx + 1 < len(args):
            return args[idx + 1]
        if arg.startswith("--schema="):
            return arg.split("=", 1)[1]
        if arg.startswith("-s") and len(arg) > 2:
            return arg[2:]
    return default_schema


@app.command(
    name="check-backup",
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True, "help_option_names": []},
)
def check_backup(
    ctx: typer.Context,
    command_name: str = typer.Argument(..., help="Upstream command being checked (backup or restore)."),
) -> None:
    """Block ``backup`` / ``restore`` on sharded schemas with actionable guidance."""
    config = HindsightConfig.from_env()
    target_schema = _extract_schema_flag(ctx.args, DEFAULT_DATABASE_SCHEMA)
    if (
        config.database_url
        and not is_oracle_url(config.database_url)
        and asyncio.run(_has_sharded_routes_for_schema(config.database_url, target_schema))
    ):
        typer.echo(
            f"Error: `hindsight-admin {command_name}` is unsafe on sharded schema '{target_schema}' "
            "because upstream backup/restore only walks static core tables and omits per-bank `<prefix>_*` shards "
            "and `_omh_pg_bank_sharding.bank_storage_routes`.\n"
            "Use `pg_dump` / physical snapshots (PITR) for full database backup/restore, or "
            "`hindsight-admin export-bank` / `hindsight-admin import-bank` for per-bank transfers.",
            err=True,
        )
        raise typer.Exit(1)


def main() -> None:
    app()




async def _run_promotion_command(config: HindsightConfig, bank: str, schema: str, dry_run: bool) -> dict:
    from pg_bank_sharding.promotion import Promotion
    resolved = to_libpq_url(await resolve_database_url(config.database_url))
    async with _with_sharded_store(resolved) as store:
        return await Promotion(store).run(bank, schema, dry_run=dry_run)


@app.command(name="promote-bank")
def promote_bank(bank: str, schema: str = typer.Option("public", "--schema", "-s"),
                 dry_run: bool = typer.Option(False, "--dry-run")) -> None:
    """Promote a shared bank online, or inspect all eight tables without artifacts."""
    import json
    result = asyncio.run(_run_promotion_command(_require_db_config(pg_only_cmd="promote-bank"), bank, schema, dry_run))
    typer.echo(json.dumps(result, indent=2, default=str))


async def _set_policy(config: HindsightConfig, bank: str, schema: str, policy: str) -> None:
    if policy not in {"auto", "pinned_shared", "pinned_sharded"}:
        raise ValueError("Policy must be auto, pinned_shared or pinned_sharded")
    from pg_bank_sharding.promotion import Promotion
    resolved = to_libpq_url(await resolve_database_url(config.database_url))
    async with _with_sharded_store(resolved) as store:
        # Promotion intent validates unsupported configurations before metadata changes.
        if policy == "pinned_sharded":
            await Promotion(store).validate()
        await store._ensure_route_table_ready()
        coord_pool = await store._ensure_coord_pool()
        async with coord_pool.acquire(timeout=5) as coord_conn:
            async with AsyncExitStack() as locks:
                # `pinned_shared` intentionally cancels an in-flight promotion copy (which holds OWNER);
                # other policy transitions serialize under OWNER to prevent concurrent policy/lifecycle races.
                if policy != "pinned_shared":
                    await locks.enter_async_context(session_lock(coord_conn, OWNER, _advisory_key(schema, bank)))
                await locks.enter_async_context(store._scoped_bank_route(bank, conn_or_pool=coord_conn, schema=schema))
                if not await table_exists(coord_conn, schema, "banks"):
                    raise ValueError("Bank does not exist")
                bank_row = await coord_conn.fetchrow(
                    f"SELECT kind FROM {_q(schema)}.banks WHERE bank_id = $1",
                    bank,
                )
                if bank_row is None:
                    raise ValueError("Bank does not exist")
                if bank_row["kind"] != "memory":
                    raise ValueError("Cannot set sharding policy on a knowledge bank")
                async with store._acquire_route_conn(coord_conn) as rconn:
                    row = await rconn.fetchrow(
                        f"SELECT backend,migration_state FROM {ROUTES_TABLE} WHERE tenant_schema=$1 AND bank_id=$2",
                        schema,
                        bank,
                    )
                    if row and row["backend"] == "sharded" and policy == "pinned_shared":
                        raise ValueError("Online demotion is unsupported")
                    await rconn.execute(
                        f"INSERT INTO {ROUTES_TABLE}(tenant_schema,bank_id,backend,policy) VALUES($1,$2,'shared',$3) "
                        "ON CONFLICT(tenant_schema,bank_id) DO UPDATE "
                        f"SET backend = CASE WHEN {ROUTES_TABLE}.backend = 'deleted' "
                        f"THEN 'shared' ELSE {ROUTES_TABLE}.backend END, "
                        "policy=$3,threshold_samples=0,sampled_at=NULL,updated_at=clock_timestamp()",
                        schema,
                        bank,
                        policy,
                    )
    if policy == "pinned_sharded":
        await _run_promotion_command(config, bank, schema, False)


@app.command(name="set-bank-policy")
def set_bank_policy(bank: str, policy: str, schema: str = typer.Option("public", "--schema", "-s")) -> None:
    """Set durable auto/shared/sharded intent; sharded intent runs promotion."""
    asyncio.run(_set_policy(_require_db_config(pg_only_cmd="set-bank-policy"),bank,schema,policy))
    typer.echo(f"{schema}/{bank}: {policy}")


async def _status(config: HindsightConfig, schema: str | None) -> dict:
    cfg = ShardingConfig.from_env()
    route_store = RouteStore(cfg)
    try:
        async with _open_reconcile_conns(config) as (data_conn, conn, _, _):
            rows = await conn.fetch(
                f"SELECT tenant_schema, bank_id, backend, table_prefix, policy, migration_state, "
                f"retry_after, last_error, progress, "
                f"(backend IN ('shared', 'pooled') AND migration_state='idle' "
                f" AND (policy='pinned_sharded' OR threshold_samples>=2)) AS queued "
                f"FROM {ROUTES_TABLE} "
                f"WHERE ($1::text IS NULL OR tenant_schema=$1) ORDER BY tenant_schema, bank_id",
                schema,
            )
            cap = await route_store.count_total_capacity(conn)
            buckets_out: list[dict[str, Any]] = []
            buckets = await route_store.list_buckets(
                conn,
                tenant_schema=schema,
                states=("active", "sealed", "dropping", "dropped"),
                include_native=True,
            )
            for b in buckets:
                live_banks = 0
                partial_indexes = 0
                if b.state in {"active", "sealed"}:
                    live_banks = await route_store.count_bucket_live_banks(
                        conn, data_conn, b.tenant_schema, b.table_prefix
                    )
                    mu_name = f"{b.table_prefix}_memory_units" if b.table_prefix else "memory_units"
                    partial_indexes = int(
                        await data_conn.fetchval(
                            "SELECT COUNT(*) FROM pg_index ix "
                            "JOIN pg_class t ON t.oid = ix.indrelid "
                            "JOIN pg_namespace n ON n.oid = t.relnamespace "
                            "JOIN pg_class ci ON ci.oid = ix.indexrelid "
                            "WHERE n.nspname = $1 AND t.relname = $2 "
                            "  AND ix.indpred IS NOT NULL AND ci.relname LIKE 'idx\\_mu\\_emb\\_%'",
                            b.tenant_schema,
                            mu_name,
                        )
                        or 0
                    )
                buckets_out.append(
                    {
                        "tenant_schema": b.tenant_schema,
                        "table_prefix": b.table_prefix,
                        "state": b.state,
                        "live_banks": live_banks,
                        "partial_vector_indexes": partial_indexes,
                        "synced_core_revision": b.synced_core_revision,
                        "shard_schema_version": b.shard_schema_version,
                        "created_at": b.created_at,
                        "sealed_at": b.sealed_at,
                        "dropped_at": b.dropped_at,
                    }
                )
            return {
                "routes": [dict(r) for r in rows],
                "buckets": buckets_out,
                "capacity_used": cap["total"],
                "capacity_breakdown": cap,
                "auto_capacity": cfg.max_sharded_banks,
                "pool_max_banks": cfg.pool_max_banks,
            }
    finally:
        route_store.close()


@app.command(name="sharding-status")
def sharding_status(schema: str | None = typer.Option(None, "--schema", "-s")) -> None:
    """Report durable policies, jobs, buckets, capacity and recovery/backoff errors."""
    import json
    typer.echo(json.dumps(asyncio.run(_status(_require_db_config(pg_only_cmd="sharding-status"),schema)),indent=2,default=str))


async def _run_seal_pool(config: HindsightConfig, schema: str) -> dict[str, Any]:
    cfg = ShardingConfig.from_env()
    core_raw = config.migration_database_url or config.database_url
    assert core_raw is not None
    resolved_core = to_libpq_url(await resolve_database_url(core_raw))
    if cfg.database_url:
        resolved_route = to_libpq_url(await resolve_database_url(cfg.database_url))
        if database_identity(resolved_route) != database_identity(resolved_core):
            raise ValueError("seal-pool requires routing metadata and core data in the same PostgreSQL database")

    ctx = DefaultExtensionContext(database_url=resolved_core)
    await run_extension_migrations(
        MANIFEST.id,
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=MANIFEST.migration_schema,
        context=ctx,
    )
    route_store = RouteStore(cfg)
    conn = await _admin_connect(resolved_core)
    try:
        if not await table_exists(conn, schema, "memory_units"):
            raise ValueError(f"Schema {schema!r} is not initialized (missing memory_units)")
        async with session_lock(conn, BUCKET, _advisory_key(schema, "allocator")):
            bucket = await route_store.ensure_active_bucket(conn, schema)
            async with session_lock(conn, ADMISSION, 0):
                cap = await route_store.count_total_capacity(conn)
                if cap["total"] >= cfg.max_sharded_banks:
                    logger.warning(
                        "Manual seal-pool exceeds configured shard capacity cap (%d/%d)",
                        cap["total"],
                        cfg.max_sharded_banks,
                    )
                next_prefix = await route_store.next_pool_prefix(conn, schema)
                target_dim = await get_column_vector_dimension(conn, schema, "memory_units")
                alembic_tbl = fq_ident(schema, "alembic_version")
                rev_rows = await run_ignoring_missing_table(
                    conn,
                    lambda: conn.fetch(f"SELECT version_num FROM {alembic_tbl} ORDER BY version_num"),
                    None,
                    regclass_name=alembic_tbl,
                )
                core_rev = (
                    ",".join(str(r["version_num"]) for r in rev_rows if r["version_num"])
                    if rev_rows
                    else None
                )
                initial_shard_ver = await route_store._resolve_initial_shard_version(conn, schema)

                async with conn.transaction():
                    await provision_pool_tables(conn, schema, next_prefix, embedding_dimension=target_dim)
                    opened = await route_store.seal_and_open_pool(
                        conn,
                        schema,
                        current_prefix=bucket.table_prefix,
                        next_prefix=next_prefix,
                        shard_schema_version=initial_shard_ver,
                        core_revision=core_rev,
                    )
        return {
            "tenant_schema": schema,
            "sealed_prefix": bucket.table_prefix,
            "active_prefix": opened.table_prefix,
            "state": opened.state,
        }
    finally:
        route_store.close()
        await conn.close()


@app.command(name="seal-pool")
def seal_pool(
    schema: str = typer.Option("public", "--schema", "-s", help="Tenant schema whose active pool should be sealed."),
) -> None:
    """Proactively seal the current active shared pool and open the next ``pool_NNNN`` bucket."""
    import json

    result = asyncio.run(_run_seal_pool(_require_db_config(pg_only_cmd="seal-pool"), schema))
    typer.echo(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
