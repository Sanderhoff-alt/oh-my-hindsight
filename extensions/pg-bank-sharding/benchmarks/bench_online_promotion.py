"""Manual microbenchmark for pg-bank-sharding online promotion on PostgreSQL 18.

Not run in CI. See benchmarks/README.md for Docker setup and recorded baselines.
"""

from __future__ import annotations

import argparse
import asyncio
import math
import os
import random
import statistics
import time
import uuid
from typing import Any

import asyncpg
from hindsight_api.config import clear_config_cache
from hindsight_api.engine.retain.bank_utils import _BANK_INDEX_FACT_TYPES, _bank_index_name
from hindsight_api.migrations import run_migrations_for_schemas
from hindsight_ext_composite.migrations import run_extension_migrations

import pg_bank_sharding.promotion as prom_mod
from pg_bank_sharding.manifest import MANIFEST, MIGRATIONS_VERSIONS_DIR
from pg_bank_sharding.memories import ShardedPostgresMemories
from pg_bank_sharding.promotion import LEDGER, Promotion, catalog
from pg_bank_sharding.router import ROUTES_TABLE, ShardingConfig

CHUNK_SIZE = 100_000


def _random_unit_vector(rng: random.Random, dim: int) -> str:
    vals = [rng.gauss(0.0, 1.0) for _ in range(dim)]
    norm = math.sqrt(sum(v * v for v in vals)) or 1.0
    return "[" + ",".join(f"{v / norm:.5f}" for v in vals) + "]"


async def _wait_pg_ready(db_url: str) -> str:
    for _ in range(60):
        try:
            conn = await asyncpg.connect(db_url)
            ver = str(await conn.fetchval("SHOW server_version"))
            await conn.close()
            print(f"[PG] Ready: PostgreSQL {ver}", flush=True)
            return ver
        except Exception:
            await asyncio.sleep(0.5)
    raise RuntimeError("PostgreSQL did not become ready in time")


async def _migrate(db_url: str, dim: int) -> None:
    t0 = time.monotonic()
    run_migrations_for_schemas(db_url, schemas=["public"], embedding_dimension=dim, vector_extension="pgvector")
    await run_extension_migrations(
        MANIFEST.id,
        version_locations=MIGRATIONS_VERSIONS_DIR,
        schema=MANIFEST.migration_schema,
        database_url=db_url,
    )
    print(f"[MIGRATE] Core + extension migrations completed in {time.monotonic() - t0:.2f}s", flush=True)


async def _seed_whale_bank(
    conn: asyncpg.Connection,
    *,
    whale_units: int,
    vec_pool: list[str],
    t0: float,
) -> None:
    whale_docs = min(1000, max(10, whale_units // 500))
    whale_entities = min(5000, max(50, whale_units // 100))
    whale_links = min(100_000, max(0, whale_units // 5))
    print(
        f"[SEED] Seeding whale_bank ({whale_units:,} memory_units + {whale_units:,} unit_entities + {whale_links:,} memory_links)...",
        flush=True,
    )
    await conn.execute(
        "INSERT INTO documents (id, bank_id, original_text) "
        "SELECT 'doc_' || g, 'whale_bank', 'Whale document #' || g FROM generate_series(1, $1::int) g",
        whale_docs,
    )
    await conn.execute(
        "INSERT INTO entities (id, bank_id, canonical_name, mention_count) "
        "SELECT gen_random_uuid(), 'whale_bank', 'entity_' || g, 100 FROM generate_series(1, $1::int) g",
        whale_entities,
    )
    for offset in range(0, whale_units, CHUNK_SIZE):
        end = min(offset + CHUNK_SIZE, whale_units)
        await conn.execute(
            """
            INSERT INTO memory_units (id, bank_id, document_id, text, fact_type, embedding)
            SELECT gen_random_uuid(),
                   'whale_bank',
                   'doc_' || ((g % $4::int) + 1),
                   'Whale memory fact #' || g || ' about distributed systems and vector search.',
                   CASE WHEN g % 10 = 0 THEN 'experience' ELSE 'world' END,
                   ($3::vector[])[(g % 32) + 1]
            FROM generate_series($1::int, $2::int) g
            """,
            offset + 1,
            end,
            vec_pool,
            whale_docs,
        )
    print(f"[SEED] whale_bank memory_units done ({time.monotonic() - t0:.1f}s)", flush=True)

    await conn.execute(
        """
        WITH ent AS (
            SELECT id, row_number() OVER () AS rn FROM entities WHERE bank_id = 'whale_bank'
        ),
        units AS (
            SELECT id, row_number() OVER () AS rn FROM memory_units WHERE bank_id = 'whale_bank'
        )
        INSERT INTO unit_entities (unit_id, entity_id)
        SELECT u.id, e.id
        FROM units u
        JOIN ent e ON e.rn = ((u.rn - 1) % $1::int) + 1
        """,
        whale_entities,
    )
    if whale_links > 0:
        await conn.execute(
            """
            WITH units AS (
                SELECT id, row_number() OVER () AS rn
                FROM memory_units
                WHERE bank_id = 'whale_bank'
                LIMIT $1::int
            )
            INSERT INTO memory_links (from_unit_id, to_unit_id, link_type, weight, bank_id)
            SELECT a.id, b.id, 'semantic', 0.85, 'whale_bank'
            FROM units a
            JOIN units b ON b.rn = a.rn + 1
            """,
            whale_links + 1,
        )
    print(f"[SEED] whale_bank child tables done ({time.monotonic() - t0:.1f}s)", flush=True)

    internal_id = await conn.fetchval("SELECT internal_id FROM banks WHERE bank_id = 'whale_bank'")
    idx_t0 = time.monotonic()
    for fact_type in _BANK_INDEX_FACT_TYPES:
        idx_name = _bank_index_name(fact_type, str(internal_id))
        await conn.execute(
            f'CREATE INDEX IF NOT EXISTS "{idx_name}" ON public.memory_units '
            f"USING hnsw (embedding vector_cosine_ops) "
            f"WHERE bank_id = 'whale_bank' AND fact_type = '{fact_type}'"
        )
    print(
        f"[SEED] whale_bank native partial HNSW indexes ({len(_BANK_INDEX_FACT_TYPES)}) built in {time.monotonic() - idx_t0:.2f}s",
        flush=True,
    )


async def _seed(
    conn: asyncpg.Connection,
    *,
    dim: int,
    whale_units: int,
    bg_banks: int,
    bg_units_per_bank: int,
) -> None:
    t0 = time.monotonic()
    await conn.execute("SET synchronous_commit = off")
    await conn.execute(
        "TRUNCATE memory_links, entity_cooccurrences, unit_entities, invalidated_memory_units, "
        "memory_units, chunks, entities, documents, banks CASCADE"
    )
    await conn.execute(f"TRUNCATE {ROUTES_TABLE}, {LEDGER}")

    banks = ["whale_bank", "unrelated", *[f"bg_{i:02d}" for i in range(bg_banks)]]
    await conn.executemany(
        "INSERT INTO banks (bank_id, name) VALUES ($1, $1) ON CONFLICT DO NOTHING",
        [(b,) for b in banks],
    )
    await conn.executemany(
        f"INSERT INTO {ROUTES_TABLE} (tenant_schema, bank_id, backend) VALUES ('public', $1, 'shared') ON CONFLICT DO NOTHING",
        [(b,) for b in banks],
    )

    rng = random.Random(42)
    vec_pool = [_random_unit_vector(rng, dim) for _ in range(32)]
    await _seed_whale_bank(conn, whale_units=whale_units, vec_pool=vec_pool, t0=t0)

    await conn.execute(
        "INSERT INTO documents (id, bank_id, original_text) "
        "SELECT 'udoc_' || g, 'unrelated', 'Unrelated doc #' || g FROM generate_series(1, 100) g"
    )
    await conn.execute(
        "INSERT INTO memory_units (id, bank_id, document_id, text, fact_type, embedding) "
        "SELECT gen_random_uuid(), 'unrelated', 'udoc_' || g, 'Unrelated fact #' || g, 'world', ($1::vector[])[1] "
        "FROM generate_series(1, 100) g",
        vec_pool,
    )

    total_bg = bg_banks * bg_units_per_bank
    if total_bg > 0:
        print(f"[SEED] Seeding {total_bg:,} background memory_units across {bg_banks} shared banks...", flush=True)
        for b_idx in range(bg_banks):
            b_name = f"bg_{b_idx:02d}"
            for offset in range(0, bg_units_per_bank, CHUNK_SIZE):
                end = min(offset + CHUNK_SIZE, bg_units_per_bank)
                await conn.execute(
                    """
                    INSERT INTO memory_units (id, bank_id, text, fact_type, embedding)
                    SELECT gen_random_uuid(), $3, 'Background shared fact #' || g, 'world', ($4::vector[])[(g % 32) + 1]
                    FROM generate_series($1::int, $2::int) g
                    """,
                    offset + 1,
                    end,
                    b_name,
                    vec_pool,
                )
            print(
                f"[SEED]   {b_name} done (total bg={(b_idx + 1) * bg_units_per_bank:,}, elapsed={time.monotonic() - t0:.1f}s)",
                flush=True,
            )

    await conn.execute("SET synchronous_commit = on")
    print("[SEED] Running ANALYZE on shared tables...", flush=True)
    await conn.execute("ANALYZE")
    total_rows = await conn.fetchval("SELECT count(*) FROM memory_units")
    size_pretty = await conn.fetchval("SELECT pg_size_pretty(pg_total_relation_size('memory_units'))")
    print(f"[SEED] Complete in {time.monotonic() - t0:.1f}s | memory_units={total_rows:,} rows ({size_pretty})", flush=True)


async def _unrelated_mixed_writer(
    db_url: str,
    stop: asyncio.Event,
    vec: str,
    latencies_ms: list[float],
) -> None:
    """Continuously run INSERT / UPDATE / DELETE on an unrelated shared bank."""
    wconn = await asyncpg.connect(db_url)
    inserted: list[str] = []
    try:
        i = 0
        while not stop.is_set():
            i += 1
            t = time.monotonic()
            op = i % 3
            if op == 1:
                uid = str(uuid.uuid4())
                await wconn.execute(
                    "INSERT INTO memory_units (id, bank_id, document_id, text, fact_type, embedding) "
                    "VALUES ($1::uuid, 'unrelated', 'udoc_1', $2, 'world', $3::vector)",
                    uid,
                    f"unrelated_live_{i}",
                    vec,
                )
                inserted.append(uid)
            elif op == 2 and inserted:
                await wconn.execute(
                    "UPDATE memory_units SET text = $1 WHERE id = $2::uuid",
                    f"unrelated_updated_{i}",
                    inserted[-1],
                )
            elif inserted:
                victim = inserted.pop(0)
                await wconn.execute("DELETE FROM memory_units WHERE id = $1::uuid", victim)
            else:
                await wconn.execute(
                    "UPDATE documents SET original_text = $1 WHERE bank_id = 'unrelated' AND id = $2",
                    f"live_unrelated_{i}",
                    f"udoc_{(i % 100) + 1}",
                )
            latencies_ms.append((time.monotonic() - t) * 1000)
            await asyncio.sleep(0.02)
    finally:
        await wconn.close()


async def _whale_mixed_writer(
    db_url: str,
    stop: asyncio.Event,
    vec: str,
    whale_docs: int,
    expected_live: dict[str, str],
    deleted_ids: set[str],
    counters: dict[str, int],
) -> None:
    """Continuously run INSERT / UPDATE / DELETE / ON DELETE CASCADE on the promoting whale bank."""
    wconn = await asyncpg.connect(db_url)
    live_queue: list[str] = []
    try:
        i = 0
        while not stop.is_set():
            i += 1
            try:
                mode = i % 5
                if mode in (1, 2):
                    uid = str(uuid.uuid4())
                    text = f"whale_live_insert_{i}"
                    await wconn.execute(
                        "INSERT INTO memory_units (id, bank_id, document_id, text, fact_type, embedding) "
                        "VALUES ($1::uuid, 'whale_bank', $2, $3, 'world', $4::vector)",
                        uid,
                        f"doc_{(i % whale_docs) + 1}",
                        text,
                        vec,
                    )
                    expected_live[uid] = text
                    live_queue.append(uid)
                    counters["inserts"] += 1
                elif mode == 3 and live_queue:
                    uid = live_queue[-1]
                    text = f"whale_live_updated_{i}"
                    await wconn.execute("UPDATE memory_units SET text = $1 WHERE id = $2::uuid", text, uid)
                    expected_live[uid] = text
                    counters["updates"] += 1
                elif mode == 4 and len(live_queue) > 5:
                    victim = live_queue.pop(0)
                    await wconn.execute("DELETE FROM memory_units WHERE id = $1::uuid", victim)
                    expected_live.pop(victim, None)
                    deleted_ids.add(victim)
                    counters["deletes"] += 1
                else:
                    # Insert a temporary document + child memory, then delete the document to exercise ON DELETE CASCADE.
                    tmp_doc = f"cascade_doc_{i}"
                    tmp_uid = str(uuid.uuid4())
                    async with wconn.transaction():
                        await wconn.execute(
                            "INSERT INTO documents (id, bank_id, original_text) VALUES ($1, 'whale_bank', 'cascade tmp')",
                            tmp_doc,
                        )
                        await wconn.execute(
                            "INSERT INTO memory_units (id, bank_id, document_id, text, fact_type, embedding) "
                            "VALUES ($1::uuid, 'whale_bank', $2, 'cascade child', 'world', $3::vector)",
                            tmp_uid,
                            tmp_doc,
                            vec,
                        )
                    await wconn.execute("DELETE FROM documents WHERE bank_id = 'whale_bank' AND id = $1", tmp_doc)
                    deleted_ids.add(tmp_uid)
                    counters["cascades"] += 1
            except Exception:
                pass
            await asyncio.sleep(0.05)
    finally:
        await wconn.close()


async def _verify_live_mutations(
    conn: asyncpg.Connection,
    prefix: str,
    expected_live: dict[str, str],
    deleted_ids: set[str],
) -> None:
    if expected_live:
        rows = await conn.fetch(
            f'SELECT id::text AS id, text FROM "{prefix}_memory_units" WHERE id = ANY($1::uuid[])',
            list(expected_live),
        )
        actual = {r["id"]: r["text"] for r in rows}
        assert actual == expected_live, (
            f"Live insert/update mismatch: expected {len(expected_live)} rows, matched {len(actual)}"
        )
    if deleted_ids:
        ghosts = await conn.fetchval(
            f'SELECT count(*) FROM "{prefix}_memory_units" WHERE id = ANY($1::uuid[])',
            list(deleted_ids),
        )
        assert ghosts == 0, f"Found {ghosts} deleted/cascaded rows still present in target shard"


async def _run_promotion(db_url: str, *, dim: int, whale_docs: int) -> None:
    store = ShardedPostgresMemories()
    store._core_dsn = db_url
    store._sharding_config = ShardingConfig.from_env()
    pool = await asyncpg.create_pool(db_url, min_size=2, max_size=6)
    store._coord_pool = pool

    timings: dict[str, float] = {
        "copy": 0.0,
        "secondary_indexes": 0.0,
        "vector_index": 0.0,
        "verify": 0.0,
    }
    job = Promotion(store)
    job.bank, job.schema = "whale_bank", "public"
    job.prefix, job.attempt = f"bank_{uuid.uuid4().hex[:8]}", uuid.uuid4().hex

    orig_copy_table = job._copy_table
    orig_verify_table = job._verify_table
    orig_cleanup_table = job._cleanup_table
    orig_sync_idx = prom_mod.sync_table_constraints_and_indexes
    orig_vec_idx = prom_mod.ensure_shard_vector_index

    async def _timed_copy_table(conn: Any, t: Any) -> None:
        t0 = time.monotonic()
        await orig_copy_table(conn, t)
        timings["copy"] += time.monotonic() - t0

    async def _timed_verify_table(conn: Any, t: Any) -> None:
        t0 = time.monotonic()
        await orig_verify_table(conn, t)
        timings["verify"] += time.monotonic() - t0

    async def _timed_cleanup_table(conn: Any, t: Any) -> None:
        t0 = time.monotonic()
        await orig_cleanup_table(conn, t)
        print(f"[CLEANUP]   table={t.name:<25} elapsed={time.monotonic() - t0:.2f}s", flush=True)

    async def _timed_sync_idx(*args: Any, **kwargs: Any) -> Any:
        t0 = time.monotonic()
        res = await orig_sync_idx(*args, **kwargs)
        timings["secondary_indexes"] += time.monotonic() - t0
        return res

    async def _timed_vec_idx(*args: Any, **kwargs: Any) -> Any:
        t0 = time.monotonic()
        res = await orig_vec_idx(*args, **kwargs)
        timings["vector_index"] = time.monotonic() - t0
        print(f"[PHASE] vector_index (HNSW) = {timings['vector_index']:.2f}s", flush=True)
        return res

    job._copy_table = _timed_copy_table  # type: ignore[method-assign]
    job._verify_table = _timed_verify_table  # type: ignore[method-assign]
    job._cleanup_table = _timed_cleanup_table  # type: ignore[method-assign]
    prom_mod.sync_table_constraints_and_indexes = _timed_sync_idx
    prom_mod.ensure_shard_vector_index = _timed_vec_idx

    stop_writers = asyncio.Event()
    unrelated_latencies_ms: list[float] = []
    expected_live: dict[str, str] = {}
    deleted_ids: set[str] = set()
    whale_counters = {"inserts": 0, "updates": 0, "deletes": 0, "cascades": 0}
    sample_vec = _random_unit_vector(random.Random(99), dim)

    conn = await asyncpg.connect(db_url, statement_cache_size=0)
    try:
        job.tables = await catalog(conn, job.schema, job.prefix)
        await conn.execute(
            f"""UPDATE {ROUTES_TABLE}
                SET migration_state='preparing', promotion_prefix=$1, attempt_id=$2,
                    capture_ready=false, progress='{{}}', updated_at=clock_timestamp()
                WHERE tenant_schema='public' AND bank_id='whale_bank'""",
            job.prefix,
            job.attempt,
        )

        u_task = asyncio.create_task(_unrelated_mixed_writer(db_url, stop_writers, sample_vec, unrelated_latencies_ms))
        w_task = asyncio.create_task(
            _whale_mixed_writer(db_url, stop_writers, sample_vec, whale_docs, expected_live, deleted_ids, whale_counters)
        )
        total_start = time.monotonic()

        t = time.monotonic()
        await job.prepare(conn)
        timings["prepare"] = time.monotonic() - t
        print(f"[PHASE] prepare = {timings['prepare']:.2f}s", flush=True)

        t = time.monotonic()
        await job.copy_and_verify(conn)
        timings["copy_and_verify_total"] = time.monotonic() - t
        print(
            f"[PHASE] copy={timings['copy']:.2f}s, secondary_indexes={timings['secondary_indexes']:.2f}s, "
            f"vector_index={timings['vector_index']:.2f}s, verify={timings['verify']:.2f}s",
            flush=True,
        )

        w_task.cancel()
        await asyncio.gather(w_task, return_exceptions=True)

        t = time.monotonic()
        await job.cutover(conn)
        timings["cutover"] = time.monotonic() - t
        print(f"[PHASE] cutover = {timings['cutover']:.2f}s", flush=True)

        t = time.monotonic()
        await job.cleanup(conn)
        timings["cleanup"] = time.monotonic() - t
        print(f"[PHASE] cleanup = {timings['cleanup']:.2f}s", flush=True)

        timings["total"] = time.monotonic() - total_start
        stop_writers.set()
        await u_task

        await _verify_live_mutations(conn, job.prefix, expected_live, deleted_ids)
        src_left = await conn.fetchval("SELECT count(*) FROM memory_units WHERE bank_id = 'whale_bank'")
        dst_rows = await conn.fetchval(f'SELECT count(*) FROM "{job.prefix}_memory_units"')
        dst_ue = await conn.fetchval(f'SELECT count(*) FROM "{job.prefix}_unit_entities"')
        dst_links = await conn.fetchval(f'SELECT count(*) FROM "{job.prefix}_memory_links"')
        unrelated_deltas = await conn.fetchval(f"SELECT count(*) FROM {LEDGER} WHERE bank_id = 'unrelated'")
        triggers_left = await conn.fetchval("SELECT count(*) FROM pg_trigger WHERE tgname = 'omh_promotion_capture'")
        whale_internal_id = await conn.fetchval("SELECT internal_id FROM banks WHERE bank_id = 'whale_bank'")
        partial_names = [_bank_index_name(ft, str(whale_internal_id)) for ft in _BANK_INDEX_FACT_TYPES]
        partial_left = await conn.fetchval(
            "SELECT count(*) FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid "
            "WHERE x.indrelid = 'public.memory_units'::regclass AND i.relname = ANY($1::text[])",
            partial_names,
        )
        assert partial_left == 0, f"Expected all whale_bank native partial HNSW indexes dropped, got {partial_left}"
        state = await conn.fetchrow(f"SELECT backend, migration_state FROM {ROUTES_TABLE} WHERE bank_id = 'whale_bank'")

        p50 = statistics.median(unrelated_latencies_ms) if unrelated_latencies_ms else 0.0
        p99 = sorted(unrelated_latencies_ms)[int(len(unrelated_latencies_ms) * 0.99)] if unrelated_latencies_ms else 0.0

        print("\n==================== BENCHMARK SUMMARY ====================", flush=True)
        print(f"Total elapsed           : {timings['total']:.2f}s", flush=True)
        print(f"  1. prepare            : {timings['prepare']:.2f}s", flush=True)
        print(f"  2. copy (8 tables)    : {timings['copy']:.2f}s", flush=True)
        print(f"  3. secondary indexes  : {timings['secondary_indexes']:.2f}s", flush=True)
        print(f"  4. vector_index (HNSW): {timings['vector_index']:.2f}s", flush=True)
        print(f"  5. verify (read-only) : {timings['verify']:.2f}s", flush=True)
        print(f"  6. cutover            : {timings['cutover']:.2f}s", flush=True)
        print(f"  7. cleanup (ctid AIMD): {timings['cleanup']:.2f}s", flush=True)
        print(f"Whale live DML          : {whale_counters} (all live/deleted mutations verified)", flush=True)
        print(f"Unrelated mixed DML     : {len(unrelated_latencies_ms)} (p50={p50:.2f}ms, p99={p99:.2f}ms, ledger={unrelated_deltas})", flush=True)
        print(f"Post-state              : backend={state['backend']}, migration_state={state['migration_state']}", flush=True)
        print(
            f"Row counts              : src_left={src_left}, dst_units={dst_rows:,}, dst_ue={dst_ue:,}, "
            f"dst_links={dst_links:,}, triggers={triggers_left}, partial_hnsw_left={partial_left}",
            flush=True,
        )
        print("===========================================================\n", flush=True)
    finally:
        prom_mod.sync_table_constraints_and_indexes = orig_sync_idx
        prom_mod.ensure_shard_vector_index = orig_vec_idx
        await conn.close()
        await pool.close()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Manual PG 18 online promotion microbenchmark.")
    parser.add_argument(
        "--db-url",
        default=os.environ.get("BENCH_DB_URL", "postgresql://postgres:postgres@127.0.0.1:55432/hindsight"),
    )
    parser.add_argument("--dim", type=int, default=384, help="Embedding dimension (default: 384).")
    parser.add_argument("--whale-units", type=int, default=500_000, help="memory_units rows in promoted whale bank.")
    parser.add_argument("--bg-banks", type=int, default=9, help="Number of background shared banks.")
    parser.add_argument("--bg-units-per-bank", type=int, default=500_000, help="memory_units rows per background bank.")
    parser.add_argument("--skip-seed", action="store_true", help="Reuse already seeded tables.")
    return parser.parse_args()


async def _amain() -> None:
    args = _parse_args()
    os.environ["HINDSIGHT_API_DATABASE_URL"] = args.db_url
    os.environ["EXT_PG_BANK_SHARDING_MODE"] = "none"
    os.environ["EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS"] = "0"
    os.environ["HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS"] = "0"
    clear_config_cache()

    await _wait_pg_ready(args.db_url)
    if not args.skip_seed:
        await _migrate(args.db_url, args.dim)
        conn = await asyncpg.connect(args.db_url)
        try:
            await _seed(
                conn,
                dim=args.dim,
                whale_units=args.whale_units,
                bg_banks=args.bg_banks,
                bg_units_per_bank=args.bg_units_per_bank,
            )
        finally:
            await conn.close()

    whale_docs = min(1000, max(10, args.whale_units // 500))
    await _run_promotion(args.db_url, dim=args.dim, whale_docs=whale_docs)


if __name__ == "__main__":
    asyncio.run(_amain())
