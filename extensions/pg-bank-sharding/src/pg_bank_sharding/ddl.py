"""Per-bank PostgreSQL DDL provisioning, teardown, and schema-diff helpers."""

from __future__ import annotations

import asyncio
import hashlib
import logging
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager

import asyncpg
from hindsight_api._pg_search import pg_search_bm25_columns
from hindsight_api._vector_index import (
    configured_vector_extension,
    index_type_keyword,
    index_using_clause,
    minimum_rows_for_index,
    should_defer_index_creation,
)
from hindsight_api.config import get_config

from pg_bank_sharding.router import BankRoute, fq_ident, quote_ident

logger = logging.getLogger(__name__)

# Creation order respects parent -> child foreign keys among the 8 STORE_TABLES.
SHARD_TABLE_ORDER: tuple[str, ...] = (
    "documents",
    "entities",
    "chunks",
    "memory_units",
    "invalidated_memory_units",
    "unit_entities",
    "entity_cooccurrences",
    "memory_links",
)

SHARD_STORE_TABLE_SET = frozenset(SHARD_TABLE_ORDER)

_ADVISORY_CLASS_ID = 0x4F4D4853  # 'OMHS'
_ADVISORY_LOCK_POLL_INTERVAL_SECS = 0.05
_VECTOR_AM_NAMES = frozenset({"hnsw", "diskann", "vchordrq", "scann", "ivfflat"})
_TEXT_SEARCH_SPECS: dict[str, tuple[str, str, str, bool]] = {
    "native": ("tsvector", "tsvector", "gin", False),
    "vchord": ("bm25vector", "bm25_catalog.bm25vector", "bm25", False),
    "pg_textsearch": ("text", "TEXT", "bm25", False),
    "pgroonga": ("text", "TEXT", "pgroonga", False),
    "pg_search": ("text", "TEXT", "bm25", True),
}
_FK_ACTIONS = {
    "a": "NO ACTION",
    "r": "RESTRICT",
    "c": "CASCADE",
    "n": "SET NULL",
    "d": "SET DEFAULT",
}


def safe_prefixed_ident(prefix: str, base_name: str, *, max_bytes: int = 63) -> str:
    """Return ``<prefix>_<base_name>`` bounded safely to PG's 63-byte identifier limit."""
    candidate = f"{prefix}_{base_name}"
    encoded = candidate.encode("utf-8")
    if len(encoded) <= max_bytes:
        return candidate
    digest = hashlib.sha256(candidate.encode("utf-8")).hexdigest()[:6]
    budget = max_bytes - 1 - len(digest)
    trimmed = encoded[:budget].decode("utf-8", errors="ignore").rstrip("_")
    return f"{trimmed}_{digest}"


def _advisory_key(tenant_schema: str, bank_id: str) -> int:
    digest = hashlib.sha256(f"{tenant_schema}\0{bank_id}".encode()).digest()
    val = int.from_bytes(digest[:4], "big", signed=False)
    # PostgreSQL pg_advisory_xact_lock(int4, int4) takes signed 32-bit integers.
    return val - 0x100000000 if val >= 0x80000000 else val


@asynccontextmanager
async def bank_xact_advisory_lock(
    conn: asyncpg.Connection,
    tenant_schema: str,
    bank_id: str,
) -> AsyncIterator[None]:
    """Run a transaction holding ``pg_advisory_xact_lock`` for ``(tenant_schema, bank_id)``.

    Safe on pooled runtime connections (including PgBouncer transaction-mode pooling and
    ``_NoResetConnection``) because no session-level advisory lock is acquired, while
    rolling back contested probes before sleeping avoids holding a VirtualXid/snapshot
    (preventing deadlocks against concurrent ``CREATE INDEX CONCURRENTLY``).
    """
    lock_key = _advisory_key(tenant_schema, bank_id)
    if conn.is_in_transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1, $2)", _ADVISORY_CLASS_ID, lock_key)
        yield
        return

    while True:
        tx = conn.transaction()
        await tx.start()
        try:
            acquired = bool(
                await conn.fetchval(
                    "SELECT pg_try_advisory_xact_lock($1, $2)",
                    _ADVISORY_CLASS_ID,
                    lock_key,
                )
            )
        except BaseException:
            if not conn.is_closed():
                await tx.rollback()
            raise
        if acquired:
            try:
                yield
            except BaseException:
                if not conn.is_closed():
                    await tx.rollback()
                raise
            await tx.commit()
            return
        await tx.rollback()
        await asyncio.sleep(_ADVISORY_LOCK_POLL_INTERVAL_SECS)


@asynccontextmanager
async def bank_advisory_lock(
    conn: asyncpg.Connection,
    tenant_schema: str,
    bank_id: str,
) -> AsyncIterator[None]:
    """Serialize DDL/evolution operations for ``(tenant_schema, bank_id)`` on dedicated connections.

    Uses ``pg_advisory_xact_lock`` when ``conn`` is already inside a transaction and
    non-blocking ``pg_try_advisory_lock`` polling otherwise so autocommit callers running
    ``CREATE INDEX CONCURRENTLY`` do not hold snapshots while waiting.

    Any failure/cancellation during lock probing or unlock terminates ``conn`` so a
    session-level advisory lock can never leak.
    """
    lock_key = _advisory_key(tenant_schema, bank_id)
    if conn.is_in_transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1, $2)", _ADVISORY_CLASS_ID, lock_key)
        yield
        return

    acquired = False
    try:
        while True:
            try:
                acquired = bool(
                    await conn.fetchval(
                        "SELECT pg_try_advisory_lock($1, $2)",
                        _ADVISORY_CLASS_ID,
                        lock_key,
                    )
                )
            except BaseException:
                # Server may have granted the lock right before cancellation/timeout; drop the
                # socket so PostgreSQL releases it immediately.
                if not conn.is_closed():
                    conn.terminate()
                raise
            if acquired:
                break
            await asyncio.sleep(_ADVISORY_LOCK_POLL_INTERVAL_SECS)
        yield
    finally:
        if acquired and not conn.is_closed():
            try:
                unlocked = bool(
                    await conn.fetchval("SELECT pg_advisory_unlock($1, $2)", _ADVISORY_CLASS_ID, lock_key)
                )
                if not unlocked:
                    logger.warning(
                        "pg_advisory_unlock returned false for (%s, %s); terminating connection",
                        tenant_schema,
                        bank_id,
                    )
                    conn.terminate()
            except BaseException as exc:
                logger.warning(
                    "Failed to release shard advisory lock for (%s, %s); terminating connection",
                    tenant_schema,
                    bank_id,
                    exc_info=True,
                )
                conn.terminate()
                if isinstance(exc, (asyncio.CancelledError, KeyboardInterrupt)):
                    raise


async def detect_vector_extension_async(conn: asyncpg.Connection, configured: str) -> str:
    """Resolve the active PostgreSQL vector extension name for index creation."""
    if configured == "pgvectorscale":
        has_pg_diskann = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_diskann')"
        )
        if has_pg_diskann:
            return "pg_diskann"
    return configured


async def get_column_vector_dimension(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    column_name: str = "embedding",
) -> int | None:
    """Return the configured ``vector(N)`` dimension for ``schema.table.column``, or None."""
    return await conn.fetchval(
        """
        SELECT a.atttypmod
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = $1
          AND c.relname = $2
          AND a.attname = $3
          AND NOT a.attisdropped
          AND a.atttypmod > 0
        """,
        schema,
        table_name,
        column_name,
    )


async def ensure_empty_vector_dimension(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    required_dimension: int,
    *,
    drop_existing_vector_indexes: bool = True,
) -> bool:
    """Resize ``embedding`` on an empty table to ``vector(required_dimension)``.

    Returns True when an ``ALTER COLUMN`` was executed.
    """
    current_dim = await get_column_vector_dimension(conn, schema, table_name, "embedding")
    if current_dim is None or current_dim == required_dimension:
        return False

    qualified = fq_ident(schema, table_name)
    populated = await conn.fetchval(f"SELECT EXISTS (SELECT 1 FROM {qualified} WHERE embedding IS NOT NULL)")
    if populated:
        raise RuntimeError(
            f"Cannot resize {schema}.{table_name}.embedding from {current_dim} to {required_dimension} "
            "while populated embeddings exist."
        )

    if drop_existing_vector_indexes:
        await drop_vector_indexes_on_table(conn, schema, table_name)

    await conn.execute(
        f"ALTER TABLE {qualified} ALTER COLUMN embedding TYPE vector({int(required_dimension)})"
    )
    return True


async def drop_vector_indexes_on_table(conn: asyncpg.Connection, schema: str, table_name: str) -> None:
    rows = await conn.fetch(
        """
        SELECT ci.relname AS index_name
        FROM pg_index ix
        JOIN pg_class t ON t.oid = ix.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        JOIN pg_class ci ON ci.oid = ix.indexrelid
        JOIN pg_am am ON am.oid = ci.relam
        WHERE n.nspname = $1
          AND t.relname = $2
          AND am.amname = ANY($3::text[])
        """,
        schema,
        table_name,
        list(_VECTOR_AM_NAMES),
    )
    for row in rows:
        await conn.execute(f"DROP INDEX IF EXISTS {fq_ident(schema, row['index_name'])}")


async def _fetch_table_constraints(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
) -> list[asyncpg.Record]:
    return await conn.fetch(
        """
        SELECT
            c.conname,
            c.contype::text AS contype,
            pg_get_constraintdef(c.oid, true) AS condef,
            c.condeferrable,
            c.condeferred,
            c.confupdtype::text AS confupdtype,
            c.confdeltype::text AS confdeltype,
            rn.nspname AS ref_schema,
            rc.relname AS ref_table,
            (
                SELECT array_agg(a.attname ORDER BY k.ord)
                FROM unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
                JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
            ) AS local_cols,
            (
                SELECT array_agg(a.attname ORDER BY k.ord)
                FROM unnest(c.confkey) WITH ORDINALITY AS k(attnum, ord)
                JOIN pg_attribute a ON a.attrelid = c.confrelid AND a.attnum = k.attnum
            ) AS ref_cols
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        LEFT JOIN pg_class rc ON rc.oid = c.confrelid
        LEFT JOIN pg_namespace rn ON rn.oid = rc.relnamespace
        WHERE n.nspname = $1
          AND t.relname = $2
        ORDER BY
            CASE c.contype
                WHEN 'p' THEN 0
                WHEN 'u' THEN 1
                WHEN 'c' THEN 2
                WHEN 'f' THEN 3
                ELSE 4
            END,
            c.conname
        """,
        schema,
        table_name,
    )


async def _fetch_table_indexes(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
) -> list[asyncpg.Record]:
    return await conn.fetch(
        """
        SELECT
            ci.relname AS index_name,
            am.amname,
            ix.indisprimary,
            ix.indisunique,
            pg_get_indexdef(ix.indexrelid) AS indexdef
        FROM pg_index ix
        JOIN pg_class t ON t.oid = ix.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        JOIN pg_class ci ON ci.oid = ix.indexrelid
        JOIN pg_am am ON am.oid = ci.relam
        WHERE n.nspname = $1
          AND t.relname = $2
          AND ix.indisvalid
        ORDER BY ci.relname
        """,
        schema,
        table_name,
    )


def _rewrite_index_def(
    indexdef: str,
    *,
    schema: str,
    target_table: str,
    target_index_name: str,
    concurrently: bool,
) -> str:
    using_pos = indexdef.find(" USING ")
    if using_pos < 0:
        raise ValueError(f"Unexpected pg_get_indexdef output without USING clause: {indexdef}")
    tail = indexdef[using_pos:]
    unique_kw = "UNIQUE " if indexdef.upper().startswith("CREATE UNIQUE INDEX ") else ""
    conc_kw = "CONCURRENTLY " if concurrently else ""
    return (
        f"CREATE {unique_kw}INDEX {conc_kw}IF NOT EXISTS "
        f"{quote_ident(target_index_name)} ON {fq_ident(schema, target_table)}{tail}"
    )


def _build_fk_clause(
    prefix: str,
    schema: str,
    row: asyncpg.Record,
) -> str | None:
    if row["ref_schema"] != schema or row["ref_table"] not in SHARD_STORE_TABLE_SET:
        return None
    local_cols = ", ".join(quote_ident(c) for c in (row["local_cols"] or ()))
    ref_cols = ", ".join(quote_ident(c) for c in (row["ref_cols"] or ()))
    ref_table = fq_ident(schema, f"{prefix}_{row['ref_table']}")
    on_update = _FK_ACTIONS.get(row["confupdtype"], "NO ACTION")
    on_delete = _FK_ACTIONS.get(row["confdeltype"], "NO ACTION")
    defer_sql = ""
    if row["condeferrable"]:
        defer_sql = " DEFERRABLE INITIALLY DEFERRED" if row["condeferred"] else " DEFERRABLE INITIALLY IMMEDIATE"
    return (
        f"FOREIGN KEY ({local_cols}) REFERENCES {ref_table} ({ref_cols}) "
        f"ON UPDATE {on_update} ON DELETE {on_delete}{defer_sql}"
    )


async def _add_constraint_if_missing(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    constraint_name: str,
    constraint_sql: str,
) -> None:
    exists = await conn.fetchval(
        """
        SELECT EXISTS (
            SELECT 1
            FROM pg_constraint c
            JOIN pg_class t ON t.oid = c.conrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            WHERE n.nspname = $1 AND t.relname = $2 AND c.conname = $3
        )
        """,
        schema,
        table_name,
        constraint_name,
    )
    if exists:
        return
    await conn.execute(
        f"ALTER TABLE {fq_ident(schema, table_name)} "
        f"ADD CONSTRAINT {quote_ident(constraint_name)} {constraint_sql}"
    )


async def _drop_invalid_indexes(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    *,
    index_names: Sequence[str] | None = None,
    am_names: Sequence[str] | None = None,
    concurrently: bool = False,
) -> None:
    """Drop invalid indexes left behind by interrupted ``CREATE INDEX CONCURRENTLY`` runs."""
    if index_names is not None:
        if not index_names:
            return
        rows = await conn.fetch(
            """
            SELECT ci.relname AS index_name
            FROM pg_index ix
            JOIN pg_class t ON t.oid = ix.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN pg_class ci ON ci.oid = ix.indexrelid
            WHERE n.nspname = $1
              AND t.relname = $2
              AND NOT ix.indisvalid
              AND ci.relname = ANY($3::text[])
            """,
            schema,
            table_name,
            list(index_names),
        )
    elif am_names is not None:
        rows = await conn.fetch(
            """
            SELECT ci.relname AS index_name
            FROM pg_index ix
            JOIN pg_class t ON t.oid = ix.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN pg_class ci ON ci.oid = ix.indexrelid
            JOIN pg_am am ON am.oid = ci.relam
            WHERE n.nspname = $1
              AND t.relname = $2
              AND NOT ix.indisvalid
              AND am.amname = ANY($3::text[])
            """,
            schema,
            table_name,
            list(am_names),
        )
    else:
        return

    conc_kw = "CONCURRENTLY " if concurrently and not conn.is_in_transaction() else ""
    for row in rows:
        await conn.execute(f"DROP INDEX {conc_kw}IF EXISTS {fq_ident(schema, row['index_name'])}")


async def _has_valid_vector_index(conn: asyncpg.Connection, schema: str, table_name: str) -> bool:
    return bool(
        await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_index ix
                JOIN pg_class t ON t.oid = ix.indrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                JOIN pg_class ci ON ci.oid = ix.indexrelid
                JOIN pg_am am ON am.oid = ci.relam
                WHERE n.nspname = $1
                  AND t.relname = $2
                  AND am.amname = ANY($3::text[])
                  AND ix.indisvalid
            )
            """,
            schema,
            table_name,
            list(_VECTOR_AM_NAMES),
        )
    )


async def sync_table_constraints_and_indexes(
    conn: asyncpg.Connection,
    schema: str,
    logical_table: str,
    prefix: str,
    *,
    concurrently: bool = False,
    include_text_search_index: bool = True,
) -> None:
    """Synchronize PK/UNIQUE/CHECK/intra-group FK constraints and non-vector indexes from template."""
    shard_table = f"{prefix}_{logical_table}"
    template_constraints = await _fetch_table_constraints(conn, schema, logical_table)
    existing_constraints = await _fetch_table_constraints(conn, schema, shard_table)
    existing_con_names = {r["conname"] for r in existing_constraints}

    for row in template_constraints:
        contype = row["contype"]
        conname = row["conname"]
        target_name = safe_prefixed_ident(prefix, conname)
        if target_name in existing_con_names:
            continue
        if contype in {"p", "u", "c"}:
            await _add_constraint_if_missing(conn, schema, shard_table, target_name, row["condef"])
        elif contype == "f":
            fk_sql = _build_fk_clause(prefix, schema, row)
            if fk_sql is not None:
                await _add_constraint_if_missing(conn, schema, shard_table, target_name, fk_sql)

    template_indexes = await _fetch_table_indexes(conn, schema, logical_table)
    existing_indexes = await _fetch_table_indexes(conn, schema, shard_table)
    existing_idx_names = {r["index_name"] for r in existing_indexes}
    con_backing_names = {safe_prefixed_ident(prefix, r["conname"]) for r in template_constraints if r["contype"] in {"p", "u"}}

    missing_indexes: list[tuple[str, str]] = []
    for idx in template_indexes:
        idx_name = idx["index_name"]
        if idx["indisprimary"]:
            continue
        if idx_name.startswith(("idx_mu_emb_", "hindsight_reembed_todo_")) or idx["amname"] in _VECTOR_AM_NAMES:
            continue
        if not include_text_search_index and logical_table == "memory_units" and idx_name == "idx_memory_units_text_search":
            continue
        if "embedding_next" in idx["indexdef"]:
            continue
        target_idx_name = safe_prefixed_ident(prefix, idx_name)
        if target_idx_name in existing_idx_names or target_idx_name in con_backing_names:
            continue
        missing_indexes.append((target_idx_name, idx["indexdef"]))

    if not missing_indexes:
        return

    await _drop_invalid_indexes(
        conn,
        schema,
        shard_table,
        index_names=[name for name, _ in missing_indexes],
        concurrently=concurrently,
    )
    use_conc = concurrently and not conn.is_in_transaction()
    for target_idx_name, indexdef in missing_indexes:
        ddl_sql = _rewrite_index_def(
            indexdef,
            schema=schema,
            target_table=shard_table,
            target_index_name=target_idx_name,
            concurrently=use_conc,
        )
        await conn.execute(ddl_sql)


async def is_shard_reembed_active(conn: asyncpg.Connection, schema: str, table_name: str) -> bool:
    """Return True when ``hindsight_reembed`` trigger is active on ``schema.table_name``."""
    return bool(
        await conn.fetchval(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_trigger tg
                JOIN pg_class t ON t.oid = tg.tgrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = $1
                  AND t.relname = $2
                  AND tg.tgname = 'hindsight_reembed'
                  AND NOT tg.tgisinternal
            )
            """,
            schema,
            table_name,
        )
    )


async def ensure_shard_vector_index(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    *,
    vector_extension: str | None = None,
    concurrently: bool = False,
) -> bool:
    """Ensure the single full-table vector index exists on ``<prefix>_memory_units``.

    Returns True when a new vector index was created, or False when already present or deferred.
    """
    shard_mu = f"{prefix}_memory_units"
    configured = vector_extension or configured_vector_extension()
    resolved_ext = await detect_vector_extension_async(conn, configured)
    dim = await get_column_vector_dimension(conn, schema, shard_mu, "embedding")
    if resolved_ext == "pgvector" and dim is not None and dim > 2000:
        raise RuntimeError(
            f"Embedding dimension {dim} on {schema}.{shard_mu} exceeds pgvector HNSW limit of 2000."
        )

    if await _has_valid_vector_index(conn, schema, shard_mu):
        return False

    min_rows = minimum_rows_for_index(resolved_ext)
    if min_rows > 0:
        row_count = await conn.fetchval(
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {fq_ident(schema, shard_mu)} WHERE embedding IS NOT NULL LIMIT $1) sub",
            min_rows,
        )
        if should_defer_index_creation(resolved_ext, int(row_count or 0)):
            return False

    await _drop_invalid_indexes(
        conn,
        schema,
        shard_mu,
        am_names=list(_VECTOR_AM_NAMES),
        concurrently=concurrently,
    )
    kw = index_type_keyword(resolved_ext)
    idx_name = safe_prefixed_ident(prefix, f"idx_memory_units_embedding_{kw}")
    conc_kw = "CONCURRENTLY " if concurrently and not conn.is_in_transaction() else ""
    await conn.execute(
        f"CREATE INDEX {conc_kw}IF NOT EXISTS {quote_ident(idx_name)} "
        f"ON {fq_ident(schema, shard_mu)} {index_using_clause(resolved_ext)}"
    )
    return True


def _infer_text_search_extension(
    col_type: str | None, idx_type: str | None, *, is_pg_search: bool
) -> str:
    if col_type == "tsvector":
        return "native"
    if col_type == "bm25vector":
        return "vchord"
    if col_type == "text":
        if idx_type == "pgroonga":
            return "pgroonga"
        if idx_type == "bm25":
            return "pg_search" if is_pg_search else "pg_textsearch"
    return "unknown"


async def _create_shard_text_search_index(
    conn: asyncpg.Connection,
    schema: str,
    shard_mu: str,
    idx_name: str,
    text_search_extension: str,
    pg_search_tokenizer: str | None,
    *,
    concurrently: bool,
) -> None:
    conc_kw = "CONCURRENTLY " if concurrently and not conn.is_in_transaction() else ""
    q_idx = quote_ident(idx_name)
    shard_fq = fq_ident(schema, shard_mu)

    if text_search_extension == "vchord":
        using_sql = "USING bm25 (search_vector bm25_catalog.bm25_ops)"
    elif text_search_extension == "pg_textsearch":
        using_sql = "USING bm25((COALESCE(text, '') || ' ' || COALESCE(context, ''))) WITH (text_config='english')"
    elif text_search_extension == "pgroonga":
        has_pgroonga = await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgroonga')"
        )
        if not has_pgroonga:
            await conn.execute("CREATE EXTENSION IF NOT EXISTS pgroonga")
        expr = "(COALESCE(text, '') || ' ' || COALESCE(context, '') || ' ' || COALESCE(text_signals, ''))"
        using_sql = f"USING pgroonga ({expr}) WITH (tokenizer='TokenBigram', normalizer='NormalizerNFKC150')"
    elif text_search_extension == "pg_search":
        bm25_cols = pg_search_bm25_columns("id", ("text", "context", "text_signals"), pg_search_tokenizer)
        using_sql = f"USING bm25 ({bm25_cols}) WITH (key_field='id')"
    else:
        using_sql = "USING gin(search_vector)"

    await conn.execute(f"CREATE INDEX {conc_kw}IF NOT EXISTS {q_idx} ON {shard_fq} {using_sql}")


async def ensure_shard_text_search_reconciled(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    *,
    bank_id: str | None = None,
    text_search_extension: str | None = None,
    pg_search_tokenizer: str | None = None,
    concurrently: bool = False,
    check_only: bool = False,
) -> bool:
    """Ensure ``<prefix>_memory_units`` matches ``HINDSIGHT_API_TEXT_SEARCH_EXTENSION``.

    Mirrors upstream ``ensure_text_search_extension``: rebuilds missing/invalid indexes
    when ``search_vector`` matches, recreates column+index when mismatched on an empty
    shard, and fails fast with ``RuntimeError`` when mismatched on a populated shard.
    When ``check_only=True``, validates populated shards without executing any DDL.
    """
    cfg = get_config()
    target_ext = (text_search_extension or cfg.text_search_extension or "native").strip().lower()
    if target_ext not in _TEXT_SEARCH_SPECS:
        valid = ", ".join(sorted(_TEXT_SEARCH_SPECS))
        raise ValueError(f"Invalid text_search_extension: {target_ext!r}. Must be one of: {valid}")
    tokenizer = cfg.text_search_extension_pg_search_tokenizer if pg_search_tokenizer is None else pg_search_tokenizer

    target_col_type, target_col_ddl, target_idx_type, want_pg_search = _TEXT_SEARCH_SPECS[target_ext]
    shard_mu = f"{prefix}_memory_units"
    shard_idx_name = safe_prefixed_ident(prefix, "idx_memory_units_text_search")

    current_col_type = await conn.fetchval(
        """
        SELECT t.typname
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_type t ON t.oid = a.atttypid
        WHERE n.nspname = $1
          AND c.relname = $2
          AND a.attname = 'search_vector'
          AND NOT a.attisdropped
        """,
        schema,
        shard_mu,
    )
    idx_row = await conn.fetchrow(
        """
        SELECT am.amname, ix.indisvalid, pg_get_indexdef(ix.indexrelid) AS indexdef
        FROM pg_index ix
        JOIN pg_class t ON t.oid = ix.indrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        JOIN pg_class ci ON ci.oid = ix.indexrelid
        JOIN pg_am am ON am.oid = ci.relam
        WHERE n.nspname = $1
          AND t.relname = $2
          AND ci.relname = $3
        """,
        schema,
        shard_mu,
        shard_idx_name,
    )

    current_idx_type = idx_row["amname"] if idx_row is not None else None
    current_idx_valid = bool(idx_row["indisvalid"]) if idx_row is not None else False
    current_idx_def = idx_row["indexdef"] if idx_row is not None else None
    current_is_pg_search = bool(current_idx_def and "key_field" in current_idx_def)

    column_matches = current_col_type == target_col_type
    index_matches = current_idx_type == target_idx_type and current_idx_valid
    if column_matches and index_matches and target_idx_type == "bm25" and target_col_type == "text":
        if current_is_pg_search != want_pg_search:
            index_matches = False

    if column_matches and index_matches:
        return False

    if column_matches and (current_idx_type is None or not current_idx_valid):
        if check_only:
            return True
        if current_idx_type is not None and not current_idx_valid:
            await _drop_invalid_indexes(
                conn,
                schema,
                shard_mu,
                index_names=[shard_idx_name],
                concurrently=concurrently,
            )
        await _create_shard_text_search_index(
            conn,
            schema,
            shard_mu,
            shard_idx_name,
            target_ext,
            tokenizer,
            concurrently=concurrently,
        )
        return True

    shard_fq = fq_ident(schema, shard_mu)
    has_rows = bool(await conn.fetchval(f"SELECT EXISTS (SELECT 1 FROM {shard_fq})"))
    if has_rows:
        row_count = int(await conn.fetchval(f"SELECT COUNT(*) FROM {shard_fq}") or 0)
        current_ext = _infer_text_search_extension(
            current_col_type,
            current_idx_type,
            is_pg_search=current_is_pg_search,
        )
        bank_note = f" (bank '{bank_id}')" if bank_id else ""
        raise RuntimeError(
            f"Cannot change text search extension from {current_ext} to {target_ext}: "
            f"sharded table {schema}.{shard_mu}{bank_note} contains {row_count} row(s). "
            f"To resolve, either revert HINDSIGHT_API_TEXT_SEARCH_EXTENSION='{current_ext}' "
            f"or clear/delete the affected bank before switching."
        )

    if check_only:
        return True

    await conn.execute(f"DROP INDEX IF EXISTS {fq_ident(schema, shard_idx_name)}")
    if not column_matches:
        if current_col_type is not None:
            await conn.execute(f"ALTER TABLE {shard_fq} DROP COLUMN IF EXISTS search_vector")
        await conn.execute(f"ALTER TABLE {shard_fq} ADD COLUMN IF NOT EXISTS search_vector {target_col_ddl}")
    await _create_shard_text_search_index(
        conn,
        schema,
        shard_mu,
        shard_idx_name,
        target_ext,
        tokenizer,
        concurrently=concurrently,
    )
    return True


async def ensure_mental_models_vector_index(
    conn: asyncpg.Connection,
    schema: str,
    *,
    vector_extension: str | None = None,
    concurrently: bool = False,
) -> None:
    """Restore ``mental_models`` vector index if upstream dropped it under ``store_owned=True``."""
    exists = await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = 'mental_models')",
        schema,
    )
    if not exists:
        return
    if await _has_valid_vector_index(conn, schema, "mental_models"):
        return

    configured = vector_extension or configured_vector_extension()
    resolved_ext = await detect_vector_extension_async(conn, configured)
    dim = await get_column_vector_dimension(conn, schema, "mental_models", "embedding")
    if resolved_ext == "pgvector" and dim is not None and dim > 2000:
        return
    if resolved_ext == "scann":
        row_count = await conn.fetchval(
            f"SELECT COUNT(*) FROM {fq_ident(schema, 'mental_models')} WHERE embedding IS NOT NULL"
        )
        if should_defer_index_creation(resolved_ext, int(row_count or 0)):
            return

    await _drop_invalid_indexes(
        conn,
        schema,
        "mental_models",
        am_names=list(_VECTOR_AM_NAMES),
        concurrently=concurrently,
    )
    kw = index_type_keyword(resolved_ext)
    conc_kw = "CONCURRENTLY " if concurrently and not conn.is_in_transaction() else ""
    await conn.execute(
        f"CREATE INDEX {conc_kw}IF NOT EXISTS {quote_ident(f'idx_mental_models_embedding_{kw}')} "
        f"ON {fq_ident(schema, 'mental_models')} {index_using_clause(resolved_ext)}"
    )


async def shard_tables_and_vector_index_ready(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    *,
    expected_dimension: int | None = None,
) -> bool:
    """Fast check returning True when all 8 shard tables and a valid vector index already exist."""
    candidates = [f"{prefix}_{t}" for t in SHARD_TABLE_ORDER]
    mu_name = f"{prefix}_memory_units"
    row = await conn.fetchrow(
        """
        SELECT
            (
                SELECT COUNT(DISTINCT c.relname)
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1
                  AND c.relkind IN ('r', 'p')
                  AND c.relname = ANY($2::text[])
            ) AS table_count,
            EXISTS (
                SELECT 1
                FROM pg_index ix
                JOIN pg_class t ON t.oid = ix.indrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                JOIN pg_class ci ON ci.oid = ix.indexrelid
                JOIN pg_am am ON am.oid = ci.relam
                WHERE n.nspname = $1
                  AND t.relname = $3
                  AND am.amname = ANY($4::text[])
                  AND ix.indisvalid
            ) AS has_vector_idx,
            (
                SELECT a.atttypmod
                FROM pg_attribute a
                JOIN pg_class t ON t.oid = a.attrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = $1
                  AND t.relname = $3
                  AND a.attname = 'embedding'
                  AND NOT a.attisdropped
                  AND a.atttypmod > 0
                LIMIT 1
            ) AS embedding_dim,
            EXISTS (
                SELECT 1
                FROM pg_trigger tg
                JOIN pg_class t ON t.oid = tg.tgrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = $1
                  AND t.relname = $3
                  AND tg.tgname = 'hindsight_reembed'
                  AND NOT tg.tgisinternal
            ) AS is_reembedding
        """,
        schema,
        candidates,
        mu_name,
        list(_VECTOR_AM_NAMES),
    )
    if row is None or int(row["table_count"] or 0) != len(SHARD_TABLE_ORDER):
        return False
    if not bool(row["has_vector_idx"]) and not bool(row["is_reembedding"]):
        resolved_ext = await detect_vector_extension_async(conn, configured_vector_extension())
        # Backends with a minimum row floor (AlloyDB ScaNN) defer empty-shard index builds and are
        # reconciled out-of-band (CONCURRENTLY) rather than blocking the synchronous write hot path.
        if minimum_rows_for_index(resolved_ext) <= 0:
            return False
    if expected_dimension is not None and row["embedding_dim"] != int(expected_dimension):
        return False
    return True


async def provision_bank_tables(
    conn: asyncpg.Connection,
    route: BankRoute,
    *,
    embedding_dimension: int | None = None,
    vector_extension: str | None = None,
) -> None:
    """Provision the 8 ``<prefix>_*`` shard tables, intra-group FKs, and full-table vector index."""
    if not route.is_sharded or route.table_prefix is None:
        return
    schema = route.tenant_schema
    prefix = route.table_prefix

    async def _provision() -> None:
        for logical_table in SHARD_TABLE_ORDER:
            template_fq = fq_ident(schema, logical_table)
            shard_name = f"{prefix}_{logical_table}"
            shard_fq = fq_ident(schema, shard_name)
            existed_before = False
            if logical_table == "memory_units":
                existed_before = bool(
                    await conn.fetchval(
                        "SELECT EXISTS ("
                        "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')"
                        ")",
                        schema,
                        shard_name,
                    )
                )
            await conn.execute(
                f"CREATE TABLE IF NOT EXISTS {shard_fq} ("
                f"LIKE {template_fq} INCLUDING DEFAULTS INCLUDING GENERATED"
                ")"
            )
            if logical_table == "memory_units" and not existed_before:
                # Only drop template-inherited reembed swap column on initial creation so active shard reembed is untouched.
                await conn.execute(f"ALTER TABLE {shard_fq} DROP COLUMN IF EXISTS embedding_next")

        if embedding_dimension is not None:
            await ensure_empty_vector_dimension(
                conn,
                schema,
                f"{prefix}_memory_units",
                embedding_dimension,
                drop_existing_vector_indexes=False,
            )

        for logical_table in SHARD_TABLE_ORDER:
            await sync_table_constraints_and_indexes(
                conn,
                schema,
                logical_table,
                prefix,
                concurrently=False,
            )

        if not await is_shard_reembed_active(conn, schema, f"{prefix}_memory_units"):
            await ensure_shard_vector_index(
                conn,
                schema,
                prefix,
                vector_extension=vector_extension,
                concurrently=False,
            )

    async with bank_xact_advisory_lock(conn, schema, route.bank_id):
        await _provision()


async def drop_bank_tables(
    conn: asyncpg.Connection,
    tenant_schema: str,
    table_prefix: str,
) -> None:
    """Drop all 8 ``<prefix>_*`` shard tables in reverse dependency order."""
    for logical_table in reversed(SHARD_TABLE_ORDER):
        shard_fq = fq_ident(tenant_schema, f"{table_prefix}_{logical_table}")
        await conn.execute(f"DROP TABLE IF EXISTS {shard_fq} CASCADE")


async def list_shard_tables_for_prefix(
    conn: asyncpg.Connection,
    tenant_schema: str,
    table_prefix: str,
    *,
    tables: Sequence[str] = SHARD_TABLE_ORDER,
) -> list[str]:
    """Return existing shard table names matching ``<table_prefix>_<table>``."""
    candidates = [f"{table_prefix}_{t}" for t in tables]
    rows = await conn.fetch(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = $1 AND table_name = ANY($2::text[])
        ORDER BY table_name
        """,
        tenant_schema,
        candidates,
    )
    return [row["table_name"] for row in rows]
