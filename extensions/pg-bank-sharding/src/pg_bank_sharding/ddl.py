"""Per-bank PostgreSQL DDL provisioning, teardown, and schema-diff helpers."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import time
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

from pg_bank_sharding.router import (
    BankRoute,
    RouteStore,
    StorageBucket,
    fetch_core_alembic_revisions,
    fq_ident,
    quote_ident,
)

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
    digest = hashlib.sha256(encoded).hexdigest()[:6]
    trimmed = encoded[: max_bytes - 1 - len(digest)].decode("utf-8", errors="ignore").rstrip("_")
    return f"{trimmed}_{digest}"


def _advisory_key(tenant_schema: str, bank_id: str) -> int:
    val = int.from_bytes(hashlib.sha256(f"{tenant_schema}\0{bank_id}".encode()).digest()[:4], "big")
    return val - 0x100000000 if val >= 0x80000000 else val


def _conc_kw(conn: asyncpg.Connection, concurrently: bool) -> str:
    return "CONCURRENTLY " if concurrently and not conn.is_in_transaction() else ""


async def _poll_xact_advisory_lock(
    conn: asyncpg.Connection,
    namespace: int,
    key: int,
    *,
    budget: float,
    timeout_msg: str,
) -> None:
    deadline = time.monotonic() + budget
    while not await conn.fetchval("SELECT pg_try_advisory_xact_lock($1,$2)", namespace, key):
        if time.monotonic() >= deadline:
            raise TimeoutError(timeout_msg)
        await asyncio.sleep(0.025)


@asynccontextmanager
async def bank_xact_advisory_lock(
    conn: asyncpg.Connection,
    tenant_schema: str,
    bank_id: str,
) -> AsyncIterator[None]:
    """Run a transaction holding ``pg_advisory_xact_lock`` without holding snapshots while polling."""
    lock_key = _advisory_key(tenant_schema, bank_id)
    from pg_bank_sharding.coordination import operation_frame
    frame = operation_frame.get()
    lease = frame.leases.get((tenant_schema, bank_id)) if frame and frame.live else None
    if lease and lease.live and lease.exclusive:
        async with conn.transaction():
            yield
        return
    if conn.is_in_transaction():
        await _poll_xact_advisory_lock(
            conn, _ADVISORY_CLASS_ID, lock_key, budget=5.0, timeout_msg="Bank DDL ownership acquisition timed out"
        )
        yield
        return

    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        tx = conn.transaction()
        await tx.start()
        acquired = False
        try:
            acquired = bool(
                await conn.fetchval("SELECT pg_try_advisory_xact_lock($1, $2)", _ADVISORY_CLASS_ID, lock_key)
            )
            if acquired:
                yield
        except BaseException:
            if not conn.is_closed():
                await tx.rollback()
            raise
        if acquired:
            await tx.commit()
            return
        await tx.rollback()
        await asyncio.sleep(_ADVISORY_LOCK_POLL_INTERVAL_SECS)
    raise TimeoutError("Bank DDL ownership acquisition timed out")


@asynccontextmanager
async def bank_advisory_lock(
    conn: asyncpg.Connection,
    tenant_schema: str,
    bank_id: str,
) -> AsyncIterator[None]:
    """Serialize per-bank DDL on dedicated connections without holding transactions during ``CONCURRENTLY``."""
    from pg_bank_sharding.coordination import FENCE, OWNER, session_lock, transaction_fence
    key = _advisory_key(tenant_schema, bank_id)
    if conn.is_in_transaction():
        await _poll_xact_advisory_lock(
            conn, OWNER, key, budget=5.0, timeout_msg="Bank maintenance ownership acquisition timed out"
        )
        await transaction_fence(conn, tenant_schema, bank_id)
        yield
        return
    async with session_lock(conn, OWNER, key):
        async with session_lock(conn, FENCE, key, shared=True):
            yield


@asynccontextmanager
async def bucket_advisory_lock(
    conn: asyncpg.Connection,
    tenant_schema: str,
    bucket_key: str,
    *,
    budget: float | None = None,
) -> AsyncIterator[None]:
    """Serialize shared-pool bucket maintenance/allocation using the ``BUCKET`` lock namespace."""
    from pg_bank_sharding.coordination import BUCKET, LOCK_BUDGET, session_lock

    key = _advisory_key(tenant_schema, bucket_key)
    if conn.is_in_transaction():
        await _poll_xact_advisory_lock(
            conn,
            BUCKET,
            key,
            budget=LOCK_BUDGET if budget is None else budget,
            timeout_msg="Bucket advisory lock acquisition timed out",
        )
        yield
        return
    async with session_lock(conn, BUCKET, key, budget=budget):
        yield


async def table_exists(conn: asyncpg.Connection, schema: str, table_name: str) -> bool:
    """Return True when regular or partitioned table ``schema.table_name`` exists in ``pg_catalog``."""
    return bool(
        await conn.fetchval(
            "SELECT EXISTS ("
            "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p')"
            ")",
            schema,
            table_name,
        )
    )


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
        "SELECT c.relname AS table_name "
        "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = ANY($2::text[]) AND c.relkind IN ('r', 'p') "
        "ORDER BY c.relname",
        tenant_schema,
        candidates,
    )
    return [row["table_name"] for row in rows]


async def all_shard_tables_exist(conn: asyncpg.Connection, schema: str, prefix: str) -> bool:
    return len(await list_shard_tables_for_prefix(conn, schema, prefix)) == len(SHARD_TABLE_ORDER)


async def detect_vector_extension_async(conn: asyncpg.Connection, configured: str) -> str:
    """Resolve the active PostgreSQL vector extension name for index creation."""
    if configured == "pgvectorscale" and await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_diskann')"
    ):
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
        "SELECT a.atttypmod "
        "FROM pg_attribute a "
        "JOIN pg_class c ON c.oid = a.attrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3 "
        "  AND NOT a.attisdropped AND a.atttypmod > 0",
        schema,
        table_name,
        column_name,
    )


async def _list_table_index_names(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    *,
    valid: bool | None = None,
    index_names: Sequence[str] | None = None,
    am_names: Sequence[str] | None = None,
) -> list[str]:
    rows = await conn.fetch(
        "SELECT ci.relname AS index_name "
        "FROM pg_index ix "
        "JOIN pg_class t ON t.oid = ix.indrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "JOIN pg_class ci ON ci.oid = ix.indexrelid "
        "JOIN pg_am am ON am.oid = ci.relam "
        "WHERE n.nspname = $1 AND t.relname = $2 "
        "  AND ($3::bool IS NULL OR ix.indisvalid = $3) "
        "  AND ($4::text[] IS NULL OR ci.relname = ANY($4::text[])) "
        "  AND ($5::text[] IS NULL OR am.amname = ANY($5::text[]))",
        schema,
        table_name,
        valid,
        list(index_names) if index_names is not None else None,
        list(am_names) if am_names is not None else None,
    )
    return [row["index_name"] for row in rows]


async def drop_vector_indexes_on_table(conn: asyncpg.Connection, schema: str, table_name: str) -> None:
    for idx_name in await _list_table_index_names(conn, schema, table_name, am_names=tuple(_VECTOR_AM_NAMES)):
        await conn.execute(f"DROP INDEX IF EXISTS {fq_ident(schema, idx_name)}")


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
    if (index_names is not None and not index_names) or (index_names is None and am_names is None):
        return
    conc_kw = _conc_kw(conn, concurrently)
    for idx_name in await _list_table_index_names(
        conn,
        schema,
        table_name,
        valid=False,
        index_names=index_names,
        am_names=am_names,
    ):
        await conn.execute(f"DROP INDEX {conc_kw}IF EXISTS {fq_ident(schema, idx_name)}")


async def _has_valid_vector_index(conn: asyncpg.Connection, schema: str, table_name: str) -> bool:
    return bool(
        await _list_table_index_names(conn, schema, table_name, valid=True, am_names=tuple(_VECTOR_AM_NAMES))
    )


async def ensure_empty_vector_dimension(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    required_dimension: int,
    *,
    drop_existing_vector_indexes: bool = True,
) -> bool:
    """Resize ``embedding`` on an empty table to ``vector(required_dimension)``."""
    current_dim = await get_column_vector_dimension(conn, schema, table_name, "embedding")
    if current_dim is None or current_dim == required_dimension:
        return False

    qualified = fq_ident(schema, table_name)
    if await conn.fetchval(f"SELECT EXISTS (SELECT 1 FROM {qualified} WHERE embedding IS NOT NULL)"):
        raise RuntimeError(
            f"Cannot resize {schema}.{table_name}.embedding from {current_dim} to {required_dimension} "
            "while populated embeddings exist."
        )

    if drop_existing_vector_indexes:
        await drop_vector_indexes_on_table(conn, schema, table_name)
    await conn.execute(f"ALTER TABLE {qualified} ALTER COLUMN embedding TYPE vector({int(required_dimension)})")
    return True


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
        WHERE n.nspname = $1 AND t.relname = $2
        ORDER BY
            CASE c.contype WHEN 'p' THEN 0 WHEN 'u' THEN 1 WHEN 'c' THEN 2 WHEN 'f' THEN 3 ELSE 4 END,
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
        "SELECT ci.relname AS index_name, am.amname, ix.indisprimary, ix.indisunique, "
        "       pg_get_indexdef(ix.indexrelid) AS indexdef "
        "FROM pg_index ix "
        "JOIN pg_class t ON t.oid = ix.indrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "JOIN pg_class ci ON ci.oid = ix.indexrelid "
        "JOIN pg_am am ON am.oid = ci.relam "
        "WHERE n.nspname = $1 AND t.relname = $2 AND ix.indisvalid "
        "ORDER BY ci.relname",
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
    unique_kw = "UNIQUE " if indexdef.upper().startswith("CREATE UNIQUE INDEX ") else ""
    conc_kw = "CONCURRENTLY " if concurrently else ""
    return (
        f"CREATE {unique_kw}INDEX {conc_kw}IF NOT EXISTS "
        f"{quote_ident(target_index_name)} ON {fq_ident(schema, target_table)}{indexdef[using_pos:]}"
    )


def _build_fk_clause(prefix: str, schema: str, row: asyncpg.Record) -> str | None:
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


async def sync_table_constraints_and_indexes(
    conn: asyncpg.Connection,
    schema: str,
    logical_table: str,
    prefix: str,
    *,
    concurrently: bool = False,
    include_text_search_index: bool = True,
    include_non_unique_indexes: bool = True,
) -> None:
    """Synchronize PK/UNIQUE/CHECK/intra-group FK constraints and non-vector indexes from template."""
    shard_table = f"{prefix}_{logical_table}"
    shard_fq = fq_ident(schema, shard_table)
    template_constraints = await _fetch_table_constraints(conn, schema, logical_table)
    existing_con_names = {r["conname"] for r in await _fetch_table_constraints(conn, schema, shard_table)}

    for row in template_constraints:
        contype = row["contype"]
        target_name = safe_prefixed_ident(prefix, row["conname"])
        if target_name in existing_con_names:
            continue
        con_sql = row["condef"] if contype in {"p", "u", "c"} else (
            _build_fk_clause(prefix, schema, row) if contype == "f" else None
        )
        if con_sql is not None:
            await conn.execute(f"ALTER TABLE {shard_fq} ADD CONSTRAINT {quote_ident(target_name)} {con_sql}")
            existing_con_names.add(target_name)

    template_indexes = await _fetch_table_indexes(conn, schema, logical_table)
    existing_idx_names = {r["index_name"] for r in await _fetch_table_indexes(conn, schema, shard_table)}
    con_backing_names = {
        safe_prefixed_ident(prefix, r["conname"]) for r in template_constraints if r["contype"] in {"p", "u"}
    }

    missing_indexes: list[tuple[str, str]] = []
    for idx in template_indexes:
        idx_name = idx["index_name"]
        if (
            idx["indisprimary"]
            or (not include_non_unique_indexes and not idx["indisunique"])
            or idx_name.startswith(("idx_mu_emb_", "hindsight_reembed_todo_"))
            or idx["amname"] in _VECTOR_AM_NAMES
            or (not include_text_search_index and logical_table == "memory_units" and idx_name == "idx_memory_units_text_search")
            or "embedding_next" in idx["indexdef"]
        ):
            continue
        target_idx_name = safe_prefixed_ident(prefix, idx_name)
        if target_idx_name not in existing_idx_names and target_idx_name not in con_backing_names:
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
        await conn.execute(
            _rewrite_index_def(
                indexdef,
                schema=schema,
                target_table=shard_table,
                target_index_name=target_idx_name,
                concurrently=use_conc,
            )
        )


async def is_shard_reembed_active(conn: asyncpg.Connection, schema: str, table_name: str) -> bool:
    """Return True when ``hindsight_reembed`` trigger is active on ``schema.table_name``."""
    return bool(
        await conn.fetchval(
            "SELECT EXISTS ("
            "SELECT 1 FROM pg_trigger tg "
            "JOIN pg_class t ON t.oid = tg.tgrelid "
            "JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE n.nspname = $1 AND t.relname = $2 "
            "  AND tg.tgname = 'hindsight_reembed' AND NOT tg.tgisinternal"
            ")",
            schema,
            table_name,
        )
    )


async def ensure_full_table_vector_index(
    conn: asyncpg.Connection,
    schema: str,
    table_name: str,
    *,
    prefix: str | None = None,
    vector_extension: str | None = None,
    concurrently: bool = False,
    strict_pgvector_dim: bool = False,
) -> bool:
    """Ensure a valid full-table vector index exists on ``schema.table_name``."""
    resolved_ext = await detect_vector_extension_async(conn, vector_extension or configured_vector_extension())
    dim = await get_column_vector_dimension(conn, schema, table_name, "embedding")
    if resolved_ext == "pgvector" and dim is not None and dim > 2000:
        if strict_pgvector_dim:
            raise RuntimeError(
                f"Embedding dimension {dim} on {schema}.{table_name} exceeds pgvector HNSW limit of 2000."
            )
        return False

    if await _has_valid_vector_index(conn, schema, table_name):
        return False

    min_rows = minimum_rows_for_index(resolved_ext)
    if min_rows > 0:
        row_count = await conn.fetchval(
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {fq_ident(schema, table_name)} WHERE embedding IS NOT NULL LIMIT $1) sub",
            min_rows,
        )
        if should_defer_index_creation(resolved_ext, int(row_count or 0)):
            return False

    await _drop_invalid_indexes(
        conn,
        schema,
        table_name,
        am_names=tuple(_VECTOR_AM_NAMES),
        concurrently=concurrently,
    )
    kw = index_type_keyword(resolved_ext)
    base_table = table_name.removeprefix(f"{prefix}_") if prefix else table_name
    base_idx = f"idx_{base_table}_embedding_{kw}"
    idx_name = safe_prefixed_ident(prefix, base_idx) if prefix else base_idx
    conc_kw = _conc_kw(conn, concurrently)
    await conn.execute(
        f"CREATE INDEX {conc_kw}IF NOT EXISTS {quote_ident(idx_name)} "
        f"ON {fq_ident(schema, table_name)} {index_using_clause(resolved_ext)}"
    )
    return True


async def ensure_shard_vector_index(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    *,
    vector_extension: str | None = None,
    concurrently: bool = False,
) -> bool:
    """Ensure the single full-table vector index exists on ``<prefix>_memory_units``."""
    return await ensure_full_table_vector_index(
        conn,
        schema,
        f"{prefix}_memory_units",
        prefix=prefix,
        vector_extension=vector_extension,
        concurrently=concurrently,
        strict_pgvector_dim=True,
    )


async def ensure_mental_models_vector_index(
    conn: asyncpg.Connection,
    schema: str,
    *,
    vector_extension: str | None = None,
    concurrently: bool = False,
) -> None:
    """Restore ``mental_models`` vector index if upstream dropped it under ``store_owned=True``."""
    if not await table_exists(conn, schema, "mental_models"):
        return
    await ensure_full_table_vector_index(
        conn,
        schema,
        "mental_models",
        vector_extension=vector_extension,
        concurrently=concurrently,
        strict_pgvector_dim=False,
    )


def _infer_text_search_extension(col_type: str | None, idx_type: str | None, *, is_pg_search: bool) -> str:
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
    conc_kw = _conc_kw(conn, concurrently)
    if text_search_extension == "vchord":
        using_sql = "USING bm25 (search_vector bm25_catalog.bm25_ops)"
    elif text_search_extension == "pg_textsearch":
        using_sql = "USING bm25((COALESCE(text, '') || ' ' || COALESCE(context, ''))) WITH (text_config='english')"
    elif text_search_extension == "pgroonga":
        if not await conn.fetchval("SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgroonga')"):
            await conn.execute("CREATE EXTENSION IF NOT EXISTS pgroonga")
        expr = "(COALESCE(text, '') || ' ' || COALESCE(context, '') || ' ' || COALESCE(text_signals, ''))"
        using_sql = f"USING pgroonga ({expr}) WITH (tokenizer='TokenBigram', normalizer='NormalizerNFKC150')"
    elif text_search_extension == "pg_search":
        bm25_cols = pg_search_bm25_columns("id", ("text", "context", "text_signals"), pg_search_tokenizer)
        using_sql = f"USING bm25 ({bm25_cols}) WITH (key_field='id')"
    else:
        using_sql = "USING gin(search_vector)"

    await conn.execute(
        f"CREATE INDEX {conc_kw}IF NOT EXISTS {quote_ident(idx_name)} ON {fq_ident(schema, shard_mu)} {using_sql}"
    )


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
    """Ensure ``<prefix>_memory_units`` matches ``HINDSIGHT_API_TEXT_SEARCH_EXTENSION``."""
    cfg = get_config()
    target_ext = (text_search_extension or cfg.text_search_extension or "native").strip().lower()
    if target_ext not in _TEXT_SEARCH_SPECS:
        raise ValueError(
            f"Invalid text_search_extension: {target_ext!r}. Must be one of: {', '.join(sorted(_TEXT_SEARCH_SPECS))}"
        )
    tokenizer = cfg.text_search_extension_pg_search_tokenizer if pg_search_tokenizer is None else pg_search_tokenizer
    target_col_type, target_col_ddl, target_idx_type, want_pg_search = _TEXT_SEARCH_SPECS[target_ext]
    shard_mu = f"{prefix}_memory_units"
    shard_idx_name = safe_prefixed_ident(prefix, "idx_memory_units_text_search")

    current_col_type = await conn.fetchval(
        "SELECT t.typname "
        "FROM pg_attribute a "
        "JOIN pg_class c ON c.oid = a.attrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_type t ON t.oid = a.atttypid "
        "WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = 'search_vector' AND NOT a.attisdropped",
        schema,
        shard_mu,
    )
    idx_row = await conn.fetchrow(
        "SELECT am.amname, ix.indisvalid, pg_get_indexdef(ix.indexrelid) AS indexdef "
        "FROM pg_index ix "
        "JOIN pg_class t ON t.oid = ix.indrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "JOIN pg_class ci ON ci.oid = ix.indexrelid "
        "JOIN pg_am am ON am.oid = ci.relam "
        "WHERE n.nspname = $1 AND t.relname = $2 AND ci.relname = $3",
        schema,
        shard_mu,
        shard_idx_name,
    )

    current_idx_type = idx_row["amname"] if idx_row is not None else None
    current_idx_valid = bool(idx_row["indisvalid"]) if idx_row is not None else False
    current_is_pg_search = bool(idx_row and idx_row["indexdef"] and "key_field" in idx_row["indexdef"])

    column_matches = current_col_type == target_col_type
    index_matches = current_idx_type == target_idx_type and current_idx_valid
    if column_matches and index_matches and target_idx_type == "bm25" and target_col_type == "text":
        index_matches = current_is_pg_search == want_pg_search

    if column_matches and index_matches:
        return False

    rebuild_index_only = column_matches and (current_idx_type is None or not current_idx_valid)
    shard_fq = fq_ident(schema, shard_mu)
    if not rebuild_index_only and (row_count := int(await conn.fetchval(f"SELECT COUNT(*) FROM {shard_fq}") or 0)):
        current_ext = _infer_text_search_extension(
            current_col_type, current_idx_type, is_pg_search=current_is_pg_search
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

    if rebuild_index_only:
        if current_idx_type is not None:
            await _drop_invalid_indexes(conn, schema, shard_mu, index_names=[shard_idx_name], concurrently=concurrently)
    else:
        await conn.execute(f"DROP INDEX IF EXISTS {fq_ident(schema, shard_idx_name)}")
        if not column_matches:
            if current_col_type is not None:
                await conn.execute(f"ALTER TABLE {shard_fq} DROP COLUMN IF EXISTS search_vector")
            await conn.execute(f"ALTER TABLE {shard_fq} ADD COLUMN IF NOT EXISTS search_vector {target_col_ddl}")
    await _create_shard_text_search_index(
        conn, schema, shard_mu, shard_idx_name, target_ext, tokenizer, concurrently=concurrently
    )
    return True


async def shard_tables_and_vector_index_ready(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    *,
    expected_dimension: int | None = None,
) -> bool:
    """Fast single-query check returning True when all 8 shard tables and vector index are ready."""
    candidates = [f"{prefix}_{t}" for t in SHARD_TABLE_ORDER]
    mu_name = f"{prefix}_memory_units"
    row = await conn.fetchrow(
        "SELECT "
        "  (SELECT COUNT(DISTINCT c.relname) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "   WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND c.relname = ANY($2::text[])) AS table_count, "
        "  EXISTS (SELECT 1 FROM pg_index ix JOIN pg_class t ON t.oid = ix.indrelid "
        "   JOIN pg_namespace n ON n.oid = t.relnamespace JOIN pg_class ci ON ci.oid = ix.indexrelid "
        "   JOIN pg_am am ON am.oid = ci.relam "
        "   WHERE n.nspname = $1 AND t.relname = $3 AND am.amname = ANY($4::text[]) AND ix.indisvalid) AS has_vector_idx, "
        "  (SELECT a.atttypmod FROM pg_attribute a JOIN pg_class t ON t.oid = a.attrelid "
        "   JOIN pg_namespace n ON n.oid = t.relnamespace "
        "   WHERE n.nspname = $1 AND t.relname = $3 AND a.attname = 'embedding' "
        "     AND NOT a.attisdropped AND a.atttypmod > 0 LIMIT 1) AS embedding_dim, "
        "  EXISTS (SELECT 1 FROM pg_trigger tg JOIN pg_class t ON t.oid = tg.tgrelid "
        "   JOIN pg_namespace n ON n.oid = t.relnamespace "
        "   WHERE n.nspname = $1 AND t.relname = $3 AND tg.tgname = 'hindsight_reembed' "
        "     AND NOT tg.tgisinternal) AS is_reembedding",
        schema,
        candidates,
        mu_name,
        list(_VECTOR_AM_NAMES),
    )
    if row is None or int(row["table_count"] or 0) != len(SHARD_TABLE_ORDER):
        return False
    if not row["has_vector_idx"] and not row["is_reembedding"]:
        resolved_ext = await detect_vector_extension_async(conn, configured_vector_extension())
        if minimum_rows_for_index(resolved_ext) <= 0:
            return False
    return expected_dimension is None or row["embedding_dim"] == int(expected_dimension)


async def _provision_prefixed_tables(
    conn: asyncpg.Connection,
    schema: str,
    prefix: str,
    *,
    embedding_dimension: int | None = None,
    vector_extension: str | None = None,
    create_full_vector_index: bool = True,
    defer_secondary_indexes: bool = False,
) -> None:
    """Clone the 8 ``STORE_TABLES`` under ``prefix`` with intra-group FKs and non-vector indexes."""
    for logical_table in SHARD_TABLE_ORDER:
        shard_name = f"{prefix}_{logical_table}"
        shard_fq = fq_ident(schema, shard_name)
        existed = logical_table == "memory_units" and await table_exists(conn, schema, shard_name)
        await conn.execute(
            f"CREATE TABLE IF NOT EXISTS {shard_fq} "
            f"(LIKE {fq_ident(schema, logical_table)} INCLUDING DEFAULTS INCLUDING GENERATED INCLUDING IDENTITY)"
        )
        if logical_table == "memory_units" and not existed:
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
            include_non_unique_indexes=not defer_secondary_indexes,
        )

    if create_full_vector_index and not await is_shard_reembed_active(conn, schema, f"{prefix}_memory_units"):
        await ensure_shard_vector_index(
            conn,
            schema,
            prefix,
            vector_extension=vector_extension,
            concurrently=False,
        )


async def provision_bank_tables(
    conn: asyncpg.Connection,
    route: BankRoute,
    *,
    embedding_dimension: int | None = None,
    vector_extension: str | None = None,
    defer_vector_index: bool = False,
    defer_secondary_indexes: bool = False,
) -> None:
    """Provision the 8 ``<prefix>_*`` shard tables, intra-group FKs, and full-table vector index."""
    if not route.is_dedicated or route.table_prefix is None:
        return
    schema = route.tenant_schema
    prefix = route.table_prefix

    async with bank_xact_advisory_lock(conn, schema, route.bank_id):
        await _provision_prefixed_tables(
            conn,
            schema,
            prefix,
            embedding_dimension=embedding_dimension,
            vector_extension=vector_extension,
            create_full_vector_index=not defer_vector_index,
            defer_secondary_indexes=defer_secondary_indexes,
        )


async def provision_pool_tables(
    conn: asyncpg.Connection,
    schema: str,
    pool_prefix: str,
    *,
    embedding_dimension: int | None = None,
) -> None:
    """Provision the 8 empty ``pool_NNNN_*`` tables without a full-table vector index."""
    await _provision_prefixed_tables(
        conn,
        schema,
        pool_prefix,
        embedding_dimension=embedding_dimension,
        create_full_vector_index=False,
        defer_secondary_indexes=False,
    )


async def seal_and_provision_next_pool(
    conn: asyncpg.Connection,
    route_store: RouteStore,
    schema: str,
    current_prefix: str,
    *,
    embedding_dimension: int | None,
    admit_bank_id: str | None = None,
) -> tuple[StorageBucket, BankRoute | None]:
    """Provision the next ``pool_NNNN`` bucket, seal ``current_prefix``, and optionally admit ``admit_bank_id``."""
    next_prefix = await route_store.next_pool_prefix(conn, schema)
    revs = await fetch_core_alembic_revisions(conn, schema)
    core_rev = ",".join(revs) if revs else None
    initial_shard_ver = await route_store._resolve_initial_shard_version(conn, schema)

    async with conn.transaction():
        await provision_pool_tables(conn, schema, next_prefix, embedding_dimension=embedding_dimension)
        opened = await route_store.seal_and_open_pool(
            conn,
            schema,
            current_prefix=current_prefix,
            next_prefix=next_prefix,
            shard_schema_version=initial_shard_ver,
            core_revision=core_rev,
        )
        route = (
            await route_store.insert_pooled_route(conn, schema, admit_bank_id, next_prefix)
            if admit_bank_id is not None
            else None
        )
    if route is not None:
        route_store._record_known_backend(route)
    return opened, route


async def drop_bank_tables(conn: asyncpg.Connection, tenant_schema: str, table_prefix: str) -> None:
    """Drop all 8 ``<prefix>_*`` shard tables in reverse dependency order."""
    for logical_table in reversed(SHARD_TABLE_ORDER):
        await conn.execute(f"DROP TABLE IF EXISTS {fq_ident(tenant_schema, f'{table_prefix}_{logical_table}')} CASCADE")
