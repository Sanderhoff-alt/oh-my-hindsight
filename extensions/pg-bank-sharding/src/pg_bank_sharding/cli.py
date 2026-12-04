"""Extension maintenance CLI (`pg-bank-sharding-admin`) and `hindsight-admin` sharding bridges."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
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
    _move_bank_files,
    _move_bank_rows,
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
from hindsight_api.engine.memories import get_memories, set_memories
from hindsight_api.engine.retain import embedding_processing
from hindsight_api.extensions import DefaultExtensionContext, TenantExtension, load_extension
from hindsight_api.pg0 import resolve_database_url
from hindsight_api.schema_context import _current_schema
from hindsight_ext_composite.migrations import run_extension_migrations

from pg_bank_sharding.ddl import is_shard_reembed_active
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.memories import ShardedPostgresMemories
from pg_bank_sharding.router import ROUTES_TABLE, BankRoute, RouteStore, ShardingConfig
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


async def _move_same_db_rows_with_route(
    conn: asyncpg.Connection,
    schema: str,
    old_bank_id: str,
    new_bank_id: str,
    *,
    dry_run: bool,
) -> dict[str, int]:
    """Move all rows in ``schema`` and ``bank_storage_routes`` inside one PostgreSQL transaction."""
    tx = conn.transaction()
    await tx.start()
    try:
        moved = await _move_bank_rows(conn, schema, old_bank_id, new_bank_id, dry_run=dry_run)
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

                rigid = await conn.fetch(_RIGID_BANK_ID_FKS_SQL, schema)
                try:
                    await _set_fks_deferrable(conn, rigid, "DEFERRABLE INITIALLY IMMEDIATE")
                except asyncpg.exceptions.LockNotAvailableError as exc:
                    raise RenameBankError(
                        "could not lock the bank tables within 5s to prepare the rename; retry when fewer long transactions run"
                    ) from exc
                try:
                    if same_db:
                        moved = await _move_same_db_rows_with_route(conn, schema, old_bank_id, new_bank_id, dry_run=dry_run)
                    else:
                        moved = await _move_bank_rows(conn, schema, old_bank_id, new_bank_id, dry_run=dry_run)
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
                    if not route.is_sharded and (idx_clause := _vector_index_clause()) is not None:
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

    rows_cnt = int(await conn.fetchval(f"SELECT count(*) FROM {mu_fq} WHERE {NEXT} IS NOT NULL") or 0)
    if not should_defer_index_creation(ext, rows_cnt):
        next_clause = index_using_clause(ext).replace("(embedding ", f"({NEXT} ")
        await _create_index(conn, schema, f"idx_{prefix}_mu_emb_{index_type_keyword(ext)}", f"{mu_fq} {next_clause}")

    for attempt in range(1, 21):
        try:
            async with conn.transaction():
                await conn.execute("SET LOCAL lock_timeout = '5s'")
                await conn.execute(f"LOCK TABLE {mu_fq} IN SHARE ROW EXCLUSIVE MODE")
                done += await _fill_shard_pass(
                    conn, schema, prefix, embeddings, batch_size=batch_size, concurrency=concurrency, sleep_s=0
                )
                await conn.execute(f"ALTER TABLE {mu_fq} DROP COLUMN embedding")
                await conn.execute(f"ALTER TABLE {mu_fq} RENAME COLUMN {NEXT} TO embedding")
                await _install_function(conn, schema, mu_table, _guard_body(model_id))
                break
        except (asyncpg.LockNotAvailableError, asyncpg.DeadlockDetectedError):
            await asyncio.sleep(min(attempt, 10))
    else:
        raise RuntimeError(f"{schema}.{mu_table}: could not acquire swap lock")

    await conn.execute(f"ANALYZE {mu_fq}")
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
    """Re-embed core shared tables and all ``<prefix>_memory_units`` shards across ``schemas``."""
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
                    from pg_bank_sharding.coordination import OWNER, session_lock
                    from pg_bank_sharding.ddl import _advisory_key
                    async with AsyncExitStack() as ownership:
                        banks = await conn.fetch(f'SELECT bank_id FROM {_q(target_schema)}.banks ORDER BY bank_id')
                        for bank in banks:
                            await ownership.enter_async_context(session_lock(conn,OWNER,_advisory_key(target_schema,bank['bank_id'])))
                        routes = await _list_sharded_routes_safe(route_conn, schema=target_schema)
                        if finish:
                            res = await finish_schema(conn, target_schema)
                            for route in routes:
                                if route.table_prefix:
                                    await _finish_shard_table(conn, target_schema, f"{route.table_prefix}_memory_units")
                            results.append(res)
                            continue

                        assert embeddings is not None
                        core_exists = bool(
                            await conn.fetchval("SELECT to_regclass($1)", f'"{target_schema}".{CORE_REEMBED_TABLES[0]}')
                        )
                        res = (
                            await reembed_schema(
                                conn,
                                resolved_url,
                                target_schema,
                                embeddings,
                                batch_size=batch_size,
                                concurrency=concurrency,
                                sleep_s=sleep_s,
                            )
                            if core_exists
                            else SchemaReembed(target_schema, "swapped", 0)
                        )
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
                        results.append(SchemaReembed(target_schema, res.status, res.rows_embedded + shard_done))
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
            return bool(await _list_sharded_routes_safe(route_conn, schema=schema))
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
    command_name: str = typer.Argument(..., help="Upstream command being checked (backup or restore)."),
    ctx: typer.Context = typer.Context,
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
        async with store._scoped_bank_route(bank, schema=schema):
            async with store._acquire_route_conn() as conn:
                row = await conn.fetchrow(f"SELECT backend,migration_state FROM {ROUTES_TABLE} WHERE tenant_schema=$1 AND bank_id=$2",schema,bank)
                if row and row['backend']=='sharded' and policy=='pinned_shared':
                    raise ValueError("Online demotion is unsupported")
                if not await conn.fetchval(f'SELECT EXISTS(SELECT 1 FROM {_q(schema)}.banks WHERE bank_id=$1)',bank):
                    raise ValueError("Bank does not exist")
                await conn.execute(f"INSERT INTO {ROUTES_TABLE}(tenant_schema,bank_id,backend,policy) VALUES($1,$2,'shared',$3) ON CONFLICT(tenant_schema,bank_id) DO UPDATE SET policy=$3,threshold_samples=0,sampled_at=NULL,updated_at=clock_timestamp()",schema,bank,policy)
    if policy == "pinned_sharded":
        await _run_promotion_command(config,bank,schema,False)


@app.command(name="set-bank-policy")
def set_bank_policy(bank: str, policy: str, schema: str = typer.Option("public", "--schema", "-s")) -> None:
    """Set durable auto/shared/sharded intent; sharded intent runs promotion."""
    asyncio.run(_set_policy(_require_db_config(pg_only_cmd="set-bank-policy"),bank,schema,policy))
    typer.echo(f"{schema}/{bank}: {policy}")


async def _status(config: HindsightConfig, schema: str | None) -> dict:
    async with _open_reconcile_conns(config) as (_,conn,_,_):
        rows = await conn.fetch(f"SELECT tenant_schema,bank_id,backend,policy,migration_state,retry_after,last_error,progress, (backend='shared' AND migration_state='idle' AND (policy='pinned_sharded' OR threshold_samples>=2)) AS queued FROM {ROUTES_TABLE} WHERE ($1::text IS NULL OR tenant_schema=$1) ORDER BY tenant_schema,bank_id",schema)
        capacity = await conn.fetchval(f"SELECT count(*) FROM {ROUTES_TABLE} WHERE backend='sharded' OR promotion_prefix IS NOT NULL")
        return {"routes":[dict(r) for r in rows],"capacity_used":capacity,
                "auto_capacity":ShardingConfig.from_env().max_sharded_banks}


@app.command(name="sharding-status")
def sharding_status(schema: str | None = typer.Option(None, "--schema", "-s")) -> None:
    """Report durable policies, jobs, capacity and recovery/backoff errors."""
    import json
    typer.echo(json.dumps(asyncio.run(_status(_require_db_config(pg_only_cmd="sharding-status"),schema)),indent=2,default=str))


if __name__ == "__main__":
    main()
