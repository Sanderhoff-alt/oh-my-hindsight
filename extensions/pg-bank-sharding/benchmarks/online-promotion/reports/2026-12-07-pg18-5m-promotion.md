# Benchmark Report: PG 18.7 5M-Row Shared Table / 500k-Row Whale Bank Promotion (2026-12-07)

[简体中文](2026-12-07-pg18-5m-promotion.zh-CN.md)

## Environment & PostgreSQL Limits

| Parameter | Default | Benchmark Value |
|---|---|---|
| Host / Container | `--shm-size=64MB` (Docker) | macOS Docker Desktop, 8 vCPU, 11.7 GB RAM, `--shm-size=4g`, local NVMe SSD |
| PostgreSQL | — | `pgvector/pgvector:pg18` (`PostgreSQL 18.7`) |
| `shared_buffers` | `128MB` | `2GB` (smaller than the 11 GB shared `memory_units` table, exercising disk I/O) |
| `maintenance_work_mem` | `64MB` | `2GB` |
| `autovacuum_work_mem` | `-1` (inherits `maintenance_work_mem`) | `64MB` |
| `work_mem` | `4MB` | `64MB` |
| `max_wal_size` | `1GB` (`checkpoint_completion_target = 0.9`) | `8GB` (`checkpoint_completion_target = 0.9`) |
| `max_parallel_maintenance_workers` | `2` | `4` |
| `synchronous_commit` | `on` | `off` during initial seeding, `on` during promotion (`SET LOCAL synchronous_commit = off` inside idempotent shadow-copy blocks only) |
| Dataset | — | `5,000,100` shared `memory_units` (`11 GB` incl. 3 native partial HNSW indexes on `whale_bank`, 384-dim vectors); promoted `whale_bank` = `500,000` `memory_units` + `500,000` `unit_entities` + `100,000` `memory_links` + `5,000` `entities` + `1,000` `documents` (`1,106,000` rows total) |
| Concurrent load | — | `whale_bank` live mixed DML (`INSERT`, `UPDATE`, `DELETE`, `ON DELETE CASCADE` on `memory_units` / `unit_entities`) + `unrelated` shared bank mixed DML (`5,176` ops) throughout promotion |

## End-to-End Phase Timings

| Phase | Elapsed | Notes |
|---|---|---|
| 1. `prepare()` | **`0.39s`** | Automatically canceled blocking regular `autovacuum` (`pid=122`) on `public.memory_units` |
| 2. `copy` (8 tables, `1,106,000` rows) | **`47.26s`** | Direct 32 MB `ctid` block `INSERT ... SELECT ... ON CONFLICT DO NOTHING` + nullable FK target-parent `EXISTS` guard + `relfilenode` rewrite guard + `SET LOCAL synchronous_commit = off` (zero JSON PK round-trips, zero `FOR SHARE` source locks) |
| 3. Secondary indexes (18 non-unique / GIN) | **`2.77s`** | Deferred bulk creation after shadow copy |
| 4. `vector_index` (500k 384-dim HNSW) | **`12.71s`** | 4-worker parallel non-concurrent `CREATE INDEX` on private shadow table inside `2GB` `maintenance_work_mem`, followed by `ANALYZE (SKIP_LOCKED)` on all 8 shadow tables |
| 5. `verify` (8 tables) | **`31.53s`** | Phase 1 PK-only phantom check + Phase 2 32 MB sequential `ctid` full-column `EXCEPT` scan + `relfilenode` rewrite guard + post-verify delta drain |
| 6. `cutover()` | **`0.05s`** | Atomic route switch under `FENCE` lock |
| 7. `cleanup()` (8 tables, `ctid` AIMD) | **`42.44s`** | Automatically yielded `autovacuum` (`pid=130`) on `detach()`, dropped all 3 native partial HNSW indexes via non-transactional `ddl()` (`partial_hnsw_left = 0`), then deleted `memory_units` in **`20.72s`**, `unit_entities` in **`8.79s`**, `memory_links` in **`0.71s`**, `entities` in **`0.65s`**, `documents` in **`1.18s`** (`src_left = 0`, bank-predicate-guarded `ctid` deletes) |
| **Total End-to-End** | **`138.11s`** (~2.3 min) | Final state: `backend = sharded`, `migration_state = idle`, `triggers = 0`, `partial_hnsw_left = 0` |

## Correctness & Concurrent Workload Summary

- **`whale_bank` live DML**: `616` `INSERT`s, `307` `UPDATE`s, `305` `DELETE`s, and `309` `ON DELETE CASCADE` operations during promotion. Post-cutover verification confirmed exact row counts (`dst_units = 500,311`, `dst_ue = 500,000`, `dst_links = 100,000`, `src_left = 0`), every live insert/update present in target, every deleted/cascaded row absent from target, and all 3 native partial HNSW indexes removed from `public.memory_units`.
- **`unrelated` shared bank impact**: `5,176` concurrent mixed DML operations completed with **`p50 = 1.83ms`**, **`p99 = 72.07ms`**, and **`0`** rows written to `promotion_deltas` (inlined active-bank trigger short-circuit).
