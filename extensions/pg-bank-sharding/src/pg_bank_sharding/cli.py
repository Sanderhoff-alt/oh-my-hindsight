"""Extension maintenance CLI (`pg-bank-sharding-admin`) and `hindsight-admin` sharding bridges."""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import typer
from hindsight_api._vector_index import (
    index_type_keyword,
    index_using_clause,
    should_defer_index_creation,
)
from hindsight_api.admin.cli import (
    _RIGID_BANK_ID_FKS_SQL,
    RenameBankError,
    _admin_connect,
    _move_bank_rows,
    _resolve_schemas,
    _run_migration,
    _run_rename_bank,
    _set_fks_deferrable,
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
from hindsight_api.engine.memories import get_memories, set_memories
from hindsight_api.engine.retain import embedding_processing
from hindsight_api.engine.storage import bank_storage_prefix, create_file_storage
from hindsight_api.extensions import DefaultExtensionContext, TenantExtension, load_extension
from hindsight_api.pg0 import resolve_database_url
from hindsight_api.schema_context import _current_schema
from hindsight_ext_composite.migrations import run_extension_migrations

from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.memories import ShardedPostgresMemories
from pg_bank_sharding.router import ROUTES_TABLE, BankRoute, RouteStore, ShardingConfig
from pg_bank_sharding.upgrade import reconcile_schema_templates_and_shards, reconcile_shard_vector_indexes

logger = logging.getLogger(__name__)

app = typer.Typer(
    name="pg-bank-sharding-admin",
    help="Sharding-aware maintenance commands for pg-bank-sharding.",
    no_args_is_help=True,
)


@asynccontextmanager
async def _open_route_conn(core_conn: asyncpg.Connection, core_db_url: str):
    """Yield `(route_conn, same_db)` reusing `core_conn` when routing shares the core DB."""
    cfg = ShardingConfig.from_env()
    route_raw = cfg.database_url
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


async def _get_route_safe(
    route_conn: asyncpg.Connection, schema: str, bank_id: str
) -> BankRoute | None:
    store = RouteStore(ShardingConfig.from_env())
    try:
        return await store.get_route(route_conn, schema, bank_id, use_cache=False)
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


# ---------------------------------------------------------------------- migrate


@asynccontextmanager
async def _with_sharded_store(resolved_db_url: str):
    """Ensure `get_memories()` resolves routes against `resolved_db_url` even without `omh-bootstrap` or with `pg0://`."""
    prev = get_memories()
    prev_url = getattr(prev, "_resolve_core_db_url", lambda: None)() if isinstance(prev, ShardedPostgresMemories) else None
    if isinstance(prev, ShardedPostgresMemories) and prev_url == resolved_db_url:
        yield prev
        return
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
async def _with_schema_ctx(schema: str | None):
    if not schema:
        yield
        return
    token = _current_schema.set(schema)
    try:
        yield
    finally:
        _current_schema.reset(token)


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
    core_raw = config.migration_database_url or config.database_url
    resolved_core = to_libpq_url(await resolve_database_url(core_raw))
    ctx = DefaultExtensionContext(database_url=resolved_core)
    await run_extension_migrations(
        MANIFEST.id,
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=MANIFEST.migration_schema,
        context=ctx,
    )

    data_conn = await asyncpg.connect(resolved_core)
    try:
        async with _open_route_conn(data_conn, resolved_core) as (route_conn, _):
            tenant_ext: TenantExtension | None = None
            try:
                tenant_ext = load_extension("TENANT", TenantExtension, context=ctx)
            except Exception:
                tenant_ext = None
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
    finally:
        await data_conn.close()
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
        None,
        "--embedding-dimension",
        help="Expected embedding dimension to enforce after migrations.",
    ),
    skip_extension_reconcile: bool = typer.Option(
        False,
        "--skip-extension-reconcile",
        help="Skip core post-migration vector/text-search reconcile.",
    ),
) -> None:
    """Run core Alembic migrations plus pg_bank_sharding route & shard template-diff sync."""
    config = HindsightConfig.from_env()
    if not config.database_url:
        typer.echo("Error: Database URL not configured.", err=True)
        raise typer.Exit(1)

    schemas = asyncio.run(
        _run_cli_migrate(
            config,
            schema=schema,
            embedding_dimension=embedding_dimension,
            skip_extension_reconcile=skip_extension_reconcile,
        )
    )
    typer.echo(f"Migrated and synced pg_bank_sharding across {len(schemas)} schema(s).")


async def _run_cli_repair_vector_indexes(
    config: HindsightConfig,
    *,
    schema: str | None,
) -> int:
    core_raw = config.migration_database_url or config.database_url
    resolved_core = to_libpq_url(await resolve_database_url(core_raw))
    ctx = DefaultExtensionContext(database_url=resolved_core)
    data_conn = await asyncpg.connect(resolved_core)
    try:
        async with _open_route_conn(data_conn, resolved_core) as (route_conn, _):
            tenant_ext: TenantExtension | None = None
            try:
                tenant_ext = load_extension("TENANT", TenantExtension, context=ctx)
            except Exception:
                tenant_ext = None
            return await reconcile_shard_vector_indexes(
                data_conn,
                route_conn=route_conn,
                schemas=[schema] if schema else None,
                vector_extension=config.vector_extension,
                tenant_extension=tenant_ext,
                context=ctx,
            )
    finally:
        await data_conn.close()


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
    config = HindsightConfig.from_env()
    if not config.database_url:
        typer.echo("Error: Database URL not configured.", err=True)
        raise typer.Exit(1)
    if is_oracle_url(config.database_url):
        typer.echo("Error: repair-vector-indexes is PostgreSQL-only.", err=True)
        raise typer.Exit(1)

    built = asyncio.run(_run_cli_repair_vector_indexes(config, schema=schema))
    typer.echo(f"Built {built} missing/deferred shard vector index(es).")


# ---------------------------------------------------------------------- rename-bank


async def _move_sharded_bank_files(
    conn: asyncpg.Connection,
    db_url: str,
    schema: str,
    table_prefix: str,
    old_id: str,
    new_id: str,
) -> int:
    """Move stored object files from `<prefix>_documents` and `<schema>.attachments` on sharded rename."""
    old_prefix = bank_storage_prefix(old_id, schema)
    new_prefix = bank_storage_prefix(new_id, schema)
    pool = await asyncpg.create_pool(await resolve_database_url(db_url), min_size=1, max_size=2)
    try:
        storage = create_file_storage(
            storage_type=HindsightConfig.from_env().file_storage_type,
            pool_getter=lambda: pool,
            schema=schema,
        )
        rows = await conn.fetch(
            f"SELECT 'attachments' AS table_name, storage_key AS key FROM {_table(schema, 'attachments')} "
            f"WHERE bank_id = $1 AND starts_with(storage_key, $2) "
            f"UNION ALL "
            f"SELECT 'documents' AS table_name, file_storage_key AS key "
            f"FROM {_table(schema, f'{table_prefix}_documents')} "
            f"WHERE bank_id = $1 AND file_storage_key IS NOT NULL AND starts_with(file_storage_key, $2)",
            new_id,
            old_prefix,
        )
        moved = 0
        for row in rows:
            new_key = new_prefix + row["key"][len(old_prefix) :]
            try:
                data = await storage.retrieve(row["key"])
            except FileNotFoundError:
                typer.echo(f"Warning: {row['key']} has no stored bytes; its row keeps the old key.")
                continue
            await storage.store(file_data=data, key=new_key)
            if row["table_name"] == "attachments":
                await conn.execute(
                    f"UPDATE {_table(schema, 'attachments')} SET storage_key = $1 "
                    f"WHERE bank_id = $2 AND storage_key = $3",
                    new_key,
                    new_id,
                    row["key"],
                )
            else:
                await conn.execute(
                    f"UPDATE {_table(schema, f'{table_prefix}_documents')} SET file_storage_key = $1 "
                    f"WHERE bank_id = $2 AND file_storage_key = $3",
                    new_key,
                    new_id,
                    row["key"],
                )
            moved += 1
        try:
            await storage.delete_prefix(old_prefix)
        except Exception as exc:  # noqa: BLE001
            typer.echo(f"Warning: could not clear the old prefix {old_prefix} ({exc}); its files are now orphans.")
        return moved
    finally:
        await pool.close()


async def _clear_deleted_tombstone(
    route_conn: asyncpg.Connection, schema: str, bank_id: str
) -> None:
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
    return int(status.split()[-1])


async def _move_same_db_rows_with_route(
    conn: asyncpg.Connection,
    schema: str,
    old_bank_id: str,
    new_bank_id: str,
    *,
    dry_run: bool,
) -> dict[str, int]:
    """Move all rows in `schema` AND `_omh_pg_bank_sharding.bank_storage_routes` inside one PG transaction."""
    tx = conn.transaction()
    await tx.start()
    try:
        # `_move_bank_rows` opens a nested savepoint inside `tx` so both rewrites commit or roll back together.
        moved = await _move_bank_rows(conn, schema, old_bank_id, new_bank_id, dry_run=dry_run)
        route_rows = await _rename_route_row(conn, schema, old_bank_id, new_bank_id)
        if route_rows:
            moved[ROUTES_TABLE] = route_rows
    except BaseException:
        await tx.rollback()
        raise
    if dry_run:
        await tx.rollback()
    else:
        await tx.commit()
    return moved


async def run_sharded_rename_bank(
    db_url: str,
    schema: str,
    old_bank_id: str,
    new_bank_id: str,
    *,
    dry_run: bool,
) -> dict[str, int]:
    """Rename a shared or sharded bank, keeping `_omh_pg_bank_sharding.bank_storage_routes` in sync."""
    resolved_url = to_libpq_url(await resolve_database_url(db_url))
    conn = await _admin_connect(resolved_url)
    try:
        async with (
            _with_sharded_store(resolved_url),
            _with_schema_ctx(schema),
            _open_route_conn(conn, resolved_url) as (route_conn, same_db),
        ):
            route = await _get_route_safe(route_conn, schema, old_bank_id)
            target_route = await _get_route_safe(route_conn, schema, new_bank_id)
            if target_route is not None:
                raise RenameBankError(
                    f"route for bank '{new_bank_id}' already exists in schema '{schema}' ({target_route.backend})"
                )

            if route is None or not route.is_sharded:
                if same_db and route is not None:
                    # Single DB with 'shared' route: move rows + route atomically, then move files & indexes.
                    rigid = await conn.fetch(_RIGID_BANK_ID_FKS_SQL, schema)
                    try:
                        await _set_fks_deferrable(conn, rigid, "DEFERRABLE INITIALLY IMMEDIATE")
                    except asyncpg.exceptions.LockNotAvailableError as exc:
                        raise RenameBankError(
                            "could not lock the bank tables within 5s to prepare the rename; retry when fewer long transactions run"
                        ) from exc
                    try:
                        moved = await _move_same_db_rows_with_route(
                            conn, schema, old_bank_id, new_bank_id, dry_run=dry_run
                        )
                    finally:
                        try:
                            await _set_fks_deferrable(conn, rigid, "NOT DEFERRABLE")
                        except Exception:
                            pass
                    if not dry_run:
                        from hindsight_api.admin.cli import _move_bank_files, _vector_index_clause
                        from hindsight_api.engine.vector_index_health import reconcile_bank_vector_indexes

                        files = await _move_bank_files(conn, resolved_url, schema, old_bank_id, new_bank_id)
                        typer.echo(f"Stored files: {files} re-keyed under the new bank id")
                        idx_clause = _vector_index_clause()
                        if idx_clause is not None:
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
                moved = await _run_rename_bank(resolved_url, schema, old_bank_id, new_bank_id, dry_run=dry_run)
                if not dry_run:
                    if route is not None:
                        route_rows = await _rename_route_row(route_conn, schema, old_bank_id, new_bank_id)
                        if route_rows:
                            moved[ROUTES_TABLE] = route_rows
                    else:
                        await _clear_deleted_tombstone(route_conn, schema, new_bank_id)
                return moved

            # Sharded bank rename: rewrite only bank_id FKs deferrable, move rows + route atomically when same_db.
            rigid = await conn.fetch(_RIGID_BANK_ID_FKS_SQL, schema)
            try:
                await _set_fks_deferrable(conn, rigid, "DEFERRABLE INITIALLY IMMEDIATE")
            except asyncpg.exceptions.LockNotAvailableError as exc:
                raise RenameBankError(
                    "could not lock the bank tables within 5s to prepare the rename; retry when fewer long transactions run"
                ) from exc
            try:
                if same_db:
                    moved = await _move_same_db_rows_with_route(
                        conn, schema, old_bank_id, new_bank_id, dry_run=dry_run
                    )
                else:
                    moved = await _move_bank_rows(conn, schema, old_bank_id, new_bank_id, dry_run=dry_run)
                    if not dry_run:
                        route_rows = await _rename_route_row(route_conn, schema, old_bank_id, new_bank_id)
                        if route_rows:
                            moved[ROUTES_TABLE] = route_rows
                    else:
                        moved[ROUTES_TABLE] = 1
            finally:
                try:
                    await _set_fks_deferrable(conn, rigid, "NOT DEFERRABLE")
                except Exception:
                    pass

            if not dry_run:
                assert route.table_prefix is not None
                # Sharded banks carry a whole-table vector index keyed by table_prefix (not per-bank_id partial indexes).
                files = await _move_sharded_bank_files(
                    conn, resolved_url, schema, route.table_prefix, old_bank_id, new_bank_id
                )
                typer.echo(f"Stored files: {files} re-keyed under the new bank id")
            return moved
    finally:
        await conn.close()


@app.command(name="rename-bank")
def rename_bank(
    old_bank_id: str = typer.Option(..., "--from", help="Current bank id."),
    new_bank_id: str = typer.Option(..., "--to", help="New bank id. Must not exist yet."),
    schema: str | None = typer.Option(
        None,
        "--schema",
        "-s",
        help="Database schema the bank lives in. Defaults to the configured base schema.",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Run the whole rename, report what would move, then roll back.",
    ),
) -> None:
    """Sharding-aware `rename-bank`: moves core + `<prefix>_*` rows and updates `bank_storage_routes`."""
    if not new_bank_id.strip() or new_bank_id == old_bank_id:
        typer.echo("Error: --to must be a non-empty id different from --from.", err=True)
        raise typer.Exit(2)

    config = HindsightConfig.from_env()
    if not config.database_url:
        typer.echo("Error: Database URL not configured.", err=True)
        raise typer.Exit(1)
    if is_oracle_url(config.database_url):
        typer.echo("Error: rename-bank is PostgreSQL-only; Oracle backends are not supported.", err=True)
        raise typer.Exit(1)

    target_schema = schema or config.database_schema or DEFAULT_DATABASE_SCHEMA
    typer.echo(f"Renaming bank '{old_bank_id}' -> '{new_bank_id}' in schema '{target_schema}'...")
    try:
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


async def _shard_guard_installed(conn: asyncpg.Connection, schema: str, mu_table: str) -> bool:
    return bool(
        await conn.fetchval(
            """
            SELECT 1 FROM pg_trigger tg
            JOIN pg_class c ON c.oid = tg.tgrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2 AND tg.tgname = 'hindsight_reembed' AND NOT tg.tgisinternal
            """,
            schema,
            mu_table,
        )
    )


async def _shard_texts(
    conn: asyncpg.Connection,
    schema: str,
    mu_table: str,
    ue_table: str,
    ent_table: str,
    after: Any | None,
    limit: int,
) -> list[tuple[Any, str, str]]:
    cursor = "AND x.id > $2" if after is not None else ""
    args: list[Any] = [limit, after] if after is not None else [limit]
    rows = await conn.fetch(
        f"""
        SELECT x.id, x.xmin::text AS version, x.fact_type, x.text,
               x.occurred_start, x.occurred_end, x.mentioned_at,
               ARRAY(SELECT e.canonical_name FROM {_table(schema, ue_table)} ue
                     JOIN {_table(schema, ent_table)} e ON e.id = ue.entity_id
                     WHERE ue.unit_id = x.id) AS entities
        FROM {_table(schema, mu_table)} x
        WHERE {_todo_predicate()} {cursor}
        ORDER BY x.id
        LIMIT $1
        """,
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
    mu_table: str,
    ue_table: str,
    ent_table: str,
    embeddings: Embeddings,
    *,
    batch_size: int,
    concurrency: int,
    sleep_s: float,
) -> int:
    update_sql = (
        f"UPDATE {_table(schema, mu_table)} x SET {NEXT} = v.e::vector "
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
                rows = await _shard_texts(conn, schema, mu_table, ue_table, ent_table, after, batch_size)
            if not rows:
                slots.release()
                break
            group.create_task(embed_and_write(rows))
            done += len(rows)
            after = rows[-1][0]
    return done


async def _finish_shard_table(conn: asyncpg.Connection, schema: str, mu_table: str) -> None:
    if await _column_dimension(conn, schema, mu_table, NEXT) is not None:
        has_trigger = await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_trigger t
                JOIN pg_class c ON c.oid = t.tgrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = $2 AND t.tgname = 'hindsight_reembed' AND NOT t.tgisinternal
            )
            """,
            schema,
            mu_table,
        )
        if has_trigger:
            raise RuntimeError(f"{schema}.{mu_table}: the re-embed has not swapped yet; run reembed without --finish first")
        await conn.execute(f"ALTER TABLE {_table(schema, mu_table)} DROP COLUMN IF EXISTS {NEXT}")
    await conn.execute(f"DROP TRIGGER IF EXISTS hindsight_reembed ON {_table(schema, mu_table)}")
    await conn.execute(f"DROP FUNCTION IF EXISTS {_function(schema, mu_table)}()")


async def _reembed_shard_table(
    conn: asyncpg.Connection,
    schema: str,
    route: BankRoute,
    ext: str,
    embeddings: Embeddings,
    *,
    batch_size: int,
    concurrency: int,
    sleep_s: float,
) -> int:
    assert route.table_prefix is not None
    prefix = route.table_prefix
    mu_table = f"{prefix}_memory_units"
    ue_table = f"{prefix}_unit_entities"
    ent_table = f"{prefix}_entities"

    dim = embeddings.dimension
    model_id = embedding_model_id(embeddings)
    if await _column_dimension(conn, schema, mu_table, NEXT) is None and await _shard_guard_installed(
        conn, schema, mu_table
    ):
        swapped_to = await _column_model(conn, schema, mu_table, "embedding")
        if swapped_to not in (None, model_id):
            raise RuntimeError(
                f"{schema}.{mu_table}: already swapped to {swapped_to}, but this run's model is {model_id}. "
                "To move to this model, run `reembed --finish` first, then re-run."
            )
        return 0

    next_dim = await _column_dimension(conn, schema, mu_table, NEXT)
    if next_dim is not None and (next_dim != dim or await _column_model(conn, schema, mu_table, NEXT) != model_id):
        await conn.execute(f"ALTER TABLE {_table(schema, mu_table)} DROP COLUMN {NEXT}")
    await conn.execute(f"ALTER TABLE {_table(schema, mu_table)} ADD COLUMN IF NOT EXISTS {NEXT} vector({dim})")
    if await _column_model(conn, schema, mu_table, NEXT) != model_id:
        await _set_column_model(conn, schema, mu_table, NEXT, model_id)
    await _install_function(conn, schema, mu_table, _fill_body("memory_units"))
    await conn.execute(f"DROP TRIGGER IF EXISTS hindsight_reembed ON {_table(schema, mu_table)}")
    await conn.execute(
        f"CREATE TRIGGER hindsight_reembed BEFORE INSERT OR UPDATE ON {_table(schema, mu_table)} "
        f"FOR EACH ROW EXECUTE FUNCTION {_function(schema, mu_table)}()"
    )
    for name in await _vector_index_names(conn, schema, mu_table, "embedding"):
        await conn.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {_q(schema)}.{_q(name)}")
    await _create_index(
        conn,
        schema,
        f"hindsight_reembed_todo_{mu_table}",
        f"{_table(schema, mu_table)} (id) WHERE {_todo_predicate()}",
    )

    done = 0
    while True:
        n = await _fill_shard_pass(
            conn,
            schema,
            mu_table,
            ue_table,
            ent_table,
            embeddings,
            batch_size=batch_size,
            concurrency=concurrency,
            sleep_s=sleep_s,
        )
        done += n
        if n < batch_size:
            break

    # Build full-table vector index over embedding_next before swapping columns.
    rows_cnt = int(
        await conn.fetchval(f"SELECT count(*) FROM {_table(schema, mu_table)} WHERE {NEXT} IS NOT NULL") or 0
    )
    if not should_defer_index_creation(ext, rows_cnt):
        next_clause = index_using_clause(ext).replace("(embedding ", f"({NEXT} ")
        idx_name = f"idx_{prefix}_mu_emb_{index_type_keyword(ext)}"
        await _create_index(conn, schema, idx_name, f"{_table(schema, mu_table)} {next_clause}")

    for attempt in range(1, 21):
        try:
            async with conn.transaction():
                await conn.execute("SET LOCAL lock_timeout = '5s'")
                await conn.execute(f"LOCK TABLE {_table(schema, mu_table)} IN SHARE ROW EXCLUSIVE MODE")
                done += await _fill_shard_pass(
                    conn,
                    schema,
                    mu_table,
                    ue_table,
                    ent_table,
                    embeddings,
                    batch_size=batch_size,
                    concurrency=concurrency,
                    sleep_s=0,
                )
                await conn.execute(f"ALTER TABLE {_table(schema, mu_table)} DROP COLUMN embedding")
                await conn.execute(f"ALTER TABLE {_table(schema, mu_table)} RENAME COLUMN {NEXT} TO embedding")
                await _install_function(conn, schema, mu_table, _guard_body(model_id))
                break
        except (asyncpg.LockNotAvailableError, asyncpg.DeadlockDetectedError):
            await asyncio.sleep(min(attempt, 10))
    else:
        raise RuntimeError(f"{schema}.{mu_table}: could not acquire swap lock")

    await conn.execute(f"ANALYZE {_table(schema, mu_table)}")
    return done


async def run_sharded_reembed(
    db_url: str,
    schemas: list[str],
    *,
    finish: bool,
    batch_size: int = 256,
    concurrency: int = 4,
    sleep_s: float = 0.0,
) -> list[SchemaReembed]:
    """Re-embed core shared tables AND all `<prefix>_memory_units` shards across `schemas`."""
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
            for target_schema in schemas:
                async with _with_schema_ctx(target_schema):
                    if finish:
                        res = await finish_schema(conn, target_schema)
                        routes = await _list_sharded_routes_safe(route_conn, schema=target_schema)
                        for route in routes:
                            if route.table_prefix:
                                await _finish_shard_table(conn, target_schema, f"{route.table_prefix}_memory_units")
                        results.append(res)
                    else:
                        assert embeddings is not None
                        core_exists = bool(
                            await conn.fetchval(
                                "SELECT to_regclass($1)", f'"{target_schema}".{CORE_REEMBED_TABLES[0]}'
                            )
                        )
                        if core_exists:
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
                        routes = await _list_sharded_routes_safe(route_conn, schema=target_schema)
                        shard_done = 0
                        for route in routes:
                            shard_done += await _reembed_shard_table(
                                conn,
                                target_schema,
                                route,
                                ext,
                                embeddings,
                                batch_size=batch_size,
                                concurrency=concurrency,
                                sleep_s=sleep_s,
                            )
                        results.append(
                            SchemaReembed(
                                schema=target_schema,
                                status=res.status,
                                rows_embedded=res.rows_embedded + shard_done,
                            )
                        )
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
    """Sharding-aware `reembed`: re-embeds core tables plus every `<prefix>_memory_units` shard."""
    if bool(schema) == all_schemas:
        typer.echo("Error: pass exactly one of --schema <name> or --all-schemas.", err=True)
        raise typer.Exit(2)
    config = HindsightConfig.from_env()
    if not config.database_url:
        typer.echo("Error: Database URL not configured.", err=True)
        raise typer.Exit(1)
    if is_oracle_url(config.database_url):
        typer.echo("Error: reembed is PostgreSQL-only.", err=True)
        raise typer.Exit(1)

    schemas = [schema] if schema else asyncio.run(_resolve_schemas(config.database_schema))
    results = asyncio.run(
        run_sharded_reembed(
            config.database_url,
            schemas,
            finish=finish,
            batch_size=batch_size,
            concurrency=concurrency,
            sleep_s=sleep_s,
        )
    )
    for r in results:
        rows = f", {r.rows_embedded} rows embedded" if r.rows_embedded else ""
        typer.echo(f"  {r.schema}: {r.status}{rows}")


# ---------------------------------------------------------------------- check-backup


async def _has_sharded_routes_for_schema(db_url: str, schema: str) -> bool:
    conn = await _admin_connect(db_url)
    try:
        async with _open_route_conn(conn, db_url) as (route_conn, _):
            routes = await _list_sharded_routes_safe(route_conn, schema=schema)
            return len(routes) > 0
    finally:
        await conn.close()


def _extract_schema_flag(args: list[str], default_schema: str) -> str:
    idx = 0
    while idx < len(args):
        arg = args[idx]
        if arg in ("--schema", "-s") and idx + 1 < len(args):
            return args[idx + 1]
        if arg.startswith("--schema="):
            return arg.split("=", 1)[1]
        if arg.startswith("-s") and len(arg) > 2:
            return arg[2:]
        idx += 1
    return default_schema


@app.command(
    name="check-backup",
    context_settings={"allow_extra_args": True, "ignore_unknown_options": True, "help_option_names": []},
)
def check_backup(
    command_name: str = typer.Argument(..., help="Upstream command being checked (backup or restore)."),
    ctx: typer.Context = typer.Context,
) -> None:
    """Block `backup` / `restore` on sharded schemas with actionable guidance."""
    config = HindsightConfig.from_env()
    # Upstream `backup` / `restore` commands default `--schema` to `"public"`, not `config.database_schema`.
    target_schema = _extract_schema_flag(ctx.args, DEFAULT_DATABASE_SCHEMA)

    if config.database_url and not is_oracle_url(config.database_url):
        has_shards = asyncio.run(_has_sharded_routes_for_schema(config.database_url, target_schema))
        if has_shards:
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


if __name__ == "__main__":
    main()
