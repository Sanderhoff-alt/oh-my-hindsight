# Per-Bank Partial Vector Index Scaling: Root Cause Analysis & Pooled Rollover Sizing

[简体中文](2026-12-09-pg17-pg18-partial-index-cliff.zh-CN.md) · **Date**: 2026-12-09 · **Related**: [oh-my-hindsight#67](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/67), [oh-my-hindsight#72](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/72), [vectorize-io/hindsight#3485](https://github.com/vectorize-io/hindsight/issues/3485)

> [!IMPORTANT]
> **TL;DR**: Multi-bank recall degradation on shared `memory_units` is strictly a **query-planning** bottleneck (not vector execution). Splitting shared banks into bounded pools of **`<= 200` live banks** (while reusing `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS > 0` and orthogonal `500k`-row elephant promotion) keeps every table safely below PostgreSQL's VFD file-descriptor inflection and lock-table outage ceiling on **both PG 17 and PG 18** with default kernel settings—eliminating the need for row-based rollover (`5M`) and cross-pool rebalancing (`#72`).

### Summary of Decisions

| Dimension | Decision | Core Evidence |
| :--- | :--- | :--- |
| **Width cap (`#67`)** | `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS = 200` (live banks/pool), drop `5M`-row cap | Caps worst-case partial indexes at `<= 600` (below Linux default `max_files_per_process = 1000` after ~150–250 fixed FDs); 4-vCPU real `recall_unified` stays **`~14 ms`**; `10,000` banks = only `50` pools (`400` tables). |
| **Small-bank tier** | Reuse `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS > 0` on all pools | Keeps small banks index-free in the common case while the `200`-bank cap prevents cohort-growth cliffs if all 200 banks later grow past the threshold. |
| **Depth cap (elephants)** | Keep `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS = 500000` | Orthogonal to pool width: isolates shared GIN/B-tree/`autovacuum` noisy neighbors, `pg_stats`/BM25 skew, instant `DROP TABLE` reclamation, and tractable online HNSW build times (~5–6 GB at 1536-dim). |
| **Cross-pool rebalance (`#72`)** | **Closed (`not planned`)** | Sealed `<= 200`-bank pools cannot hit the VFD or lock-table ceilings on PG 17 or PG 18; individual whales promote directly to dedicated `bank_<hex>_*` shards. |
| **PG 17 vs PG 18** | **Both work out of the box** at `<= 200` banks/pool | Identical default throughput on 4 vCPU (~660 QPS, 0 errors); PG 18 adds an optional escape hatch (`max_locks_per_transaction = 1024`) to zero out `LWLock:LockManager` at extreme many-core QPS. |

---

## 1. Background & The Three Scaling Ceilings

In [vectorize-io/hindsight#3485](https://github.com/vectorize-io/hindsight/issues/3485), two prior tests documented severe recall degradation as per-bank partial HNSW indexes (`3 × bank_count`) accumulated on a single shared `memory_units` table:

| Banks | `memory_units` Indexes | External PG 17.10 Warm Recall p50 | Controlled `pg0` PG 18.1 (421 rows/bank) Warm Recall p50 | Control: 3 Global Fact-Type HNSW (PG 18.1) |
|---:|---:|---:|---:|---:|
| 10 | 48–51 | 154 ms | ~23 ms | ~23 ms |
| 100 | 318–321 | 184 ms | ~27 ms | ~22 ms |
| **500** | **1,518–1,521** | **2.3 s** *(15×)* | **~390 ms** *(14–17×)* | ~22 ms |
| 2,000 | 6,018–6,021 | ~11 s *(71×)* | ~1,500 ms *(65×)* | ~23 ms |
| 10,000 | 30,021 | Outage (`out of shared memory`) | — | — |

Viewed from first principles, a single PostgreSQL instance faces **three distinct ceilings** across shared vs 1-to-1 sharded layouts:

| Layout & Ceiling | Scope | Practical Trigger (Linux Defaults) | Root Cause & Failure Mode |
| :--- | :--- | :--- | :--- |
| **1. Single shared table — Planning / VFD inflection** | Per backend | ~250–350 indexed banks (~750–1,050 indexes) | `max_files_per_process = 1000` VFD LRU thrashing + `O(N_indexes)` planning across ~22–25 table references per recall (slowdown, no crash). |
| **2. Single shared table — Lock-table outage** | Cluster-wide lock pool | ~2,100+ indexed banks (> 6,400 indexes) | Single query (and `DELETE bank` DML before index drop) overflows `max_locks_per_transaction × max_connections ≈ 6,400`, causing `out of shared memory` and blocking API recovery. |
| **3. 1-to-1 per-bank sharding (`all_new`) — Catalog & `relcache` bloat** | DB + instance | ~750–800 (`pg_dump`), ~1,000–2,000 (linear app loops), ~2,000–5,000 (`relcache` OOM / checkpoint) | Each sharded bank creates ~45–50 `pg_class` entries (~80–120 OS files, ~150–300 KB/bank per backend in `relcache`). |

Pooled rollover (`#67`) sits cleanly between Ceilings 1–2 and Ceiling 3: e.g., **10,000 banks** at `200 banks/pool` require only **50 pools (400 tables)** instead of 80,000 tables (`all_new`) or 30,000 indexes on one table.

---

## 2. Unified Experimental Design

All three core benchmark suites were executed consecutively with [bench_partial_index_scaling.py](../bench_partial_index_scaling.py) (`--suite all --cpus 4 --memory 8g`) under identical Docker limits:

| Parameter | Unified Setting |
| :--- | :--- |
| Container & Resources | macOS Docker Desktop (Linux VM), `--cpus=4`, `--memory=8g`, `--ulimit nofile=65536:65536` (except Suite 1 Case A: `256`) |
| PostgreSQL Images | `pgvector/pgvector:pg17` (`PostgreSQL 17.12`), `pgvector/pgvector:pg18` (`PostgreSQL 18.7`) |
| Schema & Seed | `memory_units` with **15 fixed indexes** (PK + 14 B-tree/GIN/partial indexes approximating Hindsight's ~18 fixed indexes) + `3 × banks` partial HNSW indexes (`world`, `experience`, `observation`); 30 rows (`exec ≈ 0.04–0.07 ms`) to deterministically isolate planning & locking |
| Connection Pool | `asyncpg`, `statement_cache_size = 0` (matching Hindsight's production pool) |
| Benchmark Queries | **`simple`**: 1-RTE `SELECT id FROM memory_units WHERE bank_id = $1 LIMIT 1` (minimum single-table-reference planning unit).<br/>**`6-arm`**: 6-RTE `UNION ALL` (3 fact types × 2 vector arms, modeling Stage 1 `search()`'s 6 `memory_units` references). |

---

## 3. Root Cause of Slowdown: Planning & VFD LRU Thrashing (Suite 1)

### 3.1 Controlled Variable Sweep on Linux Docker (`4 vCPU / 8 GB`, PG 18.7)

Median `Planning Time` over 5 warmed runs (`simple` / `6-arm`) and backend `/proc/<pid>/fd` count:

| Case (`nofile`, `mfp`, `mlpt`) | 70 banks (225 idx) | 80 banks (255 idx) | 100 banks (315 idx) | 200 banks (615 idx) | 300 banks (915 idx) | 350 banks (1,065 idx) | 500 banks (1,515 idx) | Max `fds` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **A. `256`, `1000`, `64`** | 0.16 / 1.49 ms | **0.30 / 2.36 ms** *(step)* | 0.39 / 2.99 ms | 0.75 / 6.11 ms | 1.15 / 9.33 ms | 1.38 / 11.05 ms | 2.02 / 15.96 ms | `245` |
| **B. `65536`, `1000`, `64`** *(Linux default)* | 0.17 / 1.52 ms | 0.19 / 1.69 ms | 0.23 / 2.08 ms | 0.44 / 4.40 ms | **0.71 / 6.71 ms** | **1.42 / 11.06 ms** *(2.0× / 1.65×)* | 2.07 / 16.01 ms | `993` |
| **C. `65536`, `4096`, `64`** *(raise `mfp`)* | 0.18 / 1.60 ms | 0.18 / 1.70 ms | 0.25 / 2.18 ms | 0.49 / 4.50 ms | 0.71 / 6.74 ms | **0.84 / 8.03 ms** *(step gone)* | **1.31 / 12.11 ms** | `1546` |
| **D. `65536`, `4096`, `256`** *(raise `mlpt`)* | 0.17 / 1.51 ms | 0.19 / 1.76 ms | 0.23 / 2.10 ms | 0.46 / 4.41 ms | 0.69 / 6.87 ms | 0.87 / 8.22 ms | **1.29 / 12.18 ms** *(~0% delta)* | `1546` |

*`exec` stayed constant at `0.04–0.07 ms` across every row.*

```mermaid
flowchart LR
    Plan["Planner: get_relation_info()<br/>Sequential scan of ALL indexes on memory_units<br/>(~22–25 RTEs per default recall)"] --> Blocks["RelationGetNumberOfBlocks()<br/>needs OS fd for lseek(SEEK_END)"]
    Blocks --> Cap{"Open files <=<br/>min(RLIMIT_NOFILE, max_files_per_process)?"}
    Cap -->|"Yes (<= 200 banks on Linux default 1000)"| Hit["VFD LRU 100% hit<br/>In-memory fd + lseek only<br/>(Linux Docker 200 banks: 4.4 ms for 6-arm)"]
    Cap -->|"No (>= 250–350 banks)"| Miss["Sequential scan thrashes LRU -> 0% hit<br/>close() + openat() + lseek() per index<br/>(Warm Linux VFS: ~2x step;<br/>macOS APFS / slower VFS: ~14–15x cliff)"]
```

**Three causal facts proven by Suite 1:**
1. Crossing `min(RLIMIT_NOFILE, max_files_per_process)` (`245` FDs in Case A; `993` FDs in Case B) immediately flips the VFD LRU cache from 100% hit to 0% hit, creating a sharp **2.0×** jump on `simple` (`0.71 -> 1.42 ms`).
2. Raising only `max_files_per_process = 4096` (Case C) removes the step completely (`0.84 ms` / `8.03 ms`), matching Tomas Vondra's Linux `perf` trace on `pgsql-hackers` ([`510b887e-c0ce-4a0c-a17a-2c6abb8d9a5c@enterprisedb.com`](https://postgr.es/m/510b887e-c0ce-4a0c-a17a-2c6abb8d9a5c@enterprisedb.com)) where VFD thrashing consumed **53% CPU** in `do_syscall_64 -> __x64_sys_openat`.
3. Raising `max_locks_per_transaction` (`64 -> 256`, Case D) has **no effect** on single-query planning (`12.11` vs `12.18 ms`).

### 3.2 Why the Same Inflection Jumps ~2× on Warm Linux VFS vs ~14–15× on Slower `openat()` Filesystems

The step multiplier depends on `openat() + close()` cost relative to PostgreSQL's ~0.8 µs/index in-memory planning work. Direct same-host controls (warm Linux Docker VFS vs native macOS APFS):

**Raw syscall microbenchmark (1,200 × 8 KB files, warm cache):**

| Environment | Cache Hit: `lseek(SEEK_END)` | Cache Miss: `open + lseek + close` | Miss / Hit Ratio |
|---|---:|---:|---:|
| **Linux Docker (Linux VFS)** | `0.17 µs` | **`1.46 µs`** *(lockless `RCU-walk`)* | 8.6× |
| **macOS Native (XNU + APFS)** | `0.30 µs` | **`12.20 µs`** *(**8.4×** slower: vnode lock + `MACF`/EndpointSecurity hooks + APFS normalization)* | **40.5×** |

Adding `+1.3 µs/index` (Linux) vs `+12 µs/index` (macOS) onto ~0.8 µs/index predicts ~2× on Linux vs ~16× on macOS — confirmed by a native macOS `pg0` PG 18.7 control sweep (minimal 2-fixed-index schema, median `6-arm` Planning Time):

| Native macOS `pg0` PG 18.7 Case (`nofile`, `mfp`, `mlpt`) | 70 banks (212 idx) | 80 banks (242 idx) | 100 banks (302 idx) | 300 banks (902 idx) | 350 banks (1,052 idx) | 500 banks (1,502 idx) | `fds` (`lsof`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`nofile=256`, `mfp=1000`, `mlpt=64`** *(macOS default)* | 1.50 ms | **21.27 ms** *(14.2× cliff)* | 26.88 ms | 84.88 ms | 99.16 ms | 148.87 ms | `261` |
| **`nofile=8192`, `mfp=1000`, `mlpt=64`** | 1.61 ms | 1.77 ms | 2.25 ms | **6.83 ms** | **100.70 ms** *(14.7× cliff)* | 150.30 ms | `1008` |
| **`nofile=8192`, `mfp=4096`, `mlpt=64`** *(raise `mfp`)* | 1.51 ms | 1.83 ms | 2.26 ms | 7.02 ms | **8.13 ms** *(cliff gone)* | **12.89 ms** *(11.7× faster)* | `1554` |
| **`nofile=8192`, `mfp=4096`, `mlpt=256`** *(raise `mlpt`)* | 1.52 ms | 1.84 ms | 2.27 ms | 7.00 ms | 8.18 ms | **11.96 ms** *(~7% delta)* | `1554` |

---

## 4. From Single Query to Real Recall: Reconciling `#3485`

A single default Hindsight recall (`world` / `experience` / `observation`) executes **Stage 1** (`search()`: 6 `memory_units` RTEs) serially before **Stage 2** (3 concurrent `LinkExpansionRetriever` connections: 5–6 RTEs each) — roughly **~22–25 total RTEs (~12–13 on the critical path)**, all planned from scratch (`statement_cache_size = 0`, literal partial predicates).

To measure real SQL-layer recall scaling and check how far it explains `#3485`, we ran the actual Hindsight `v1.3.1` `PostgresMemories.recall_unified()` pipeline (with `min_semantic = 0.0` so all 3 fact types execute Stage 2) on both **4-vCPU** and **1-vCPU** Docker containers (`mfp=1000`, `mlpt=64`):

| Banks | `memory_units` Indexes | 4-vCPU 1-RTE `simple_plan` | 4-vCPU `recall_unified` p50 (PG 17.12 / PG 18.7) | 1-vCPU PG 17.12 `recall_unified` (warm / cold) |
|---:|---:|---:|---:|---:|
| 10 | 49 | 0.18 ms | 3.87 / 4.75 ms | — |
| 100 | 319 | 0.42–0.48 ms | 9.04 / 8.18 ms | 8.8 / 33.5 ms |
| **200** | **619** | **0.70–1.14 ms** | **14.82 / 13.77 ms** | — |
| 300 | 919 | 1.09–1.48 ms | 22.14 / 23.24 ms | — |
| **500** | **1,519** | **2.71–2.73 ms** | **41.26 / 43.21 ms** | **84.2 / 138.8 ms** |
| 1,000 | 3,019 | 5.84–6.62 ms | 89.30 / 87.20 ms | — |
| **1,500** | **4,519** | **10.75–13.14 ms** | **144.98 / 146.40 ms** | **295.9 / 536.3 ms** |
| **2,000** | **6,019** | — | — | **409.1 / 649.6 ms** *(**2 concurrent recalls -> `out of shared memory`**)* |

**Cold-connection `relcache` penalty** (4-vCPU Docker, single RTE): a freshly opened connection (or one invalidated by concurrent index DDL via `sinval`) must load and deserialize every partial index predicate into its private `relcache` — **`17.4–19.7 ms`** vs `2.5 ms` warm at 500 banks (**~7×**) and **`49.9–58.5 ms`** vs `10.8 ms` at 1,500 banks (**~5×**).

### Reconciling All Four Datasets

| Dataset | 500 banks (1-RTE / Recall) | 2,000 banks (1-RTE / Recall) | Recall / 1-RTE Ratio | Explanation |
|---|---:|---:|---:| :--- |
| **Warm 4-vCPU Linux Docker** | 2.7 ms / 43 ms | ~17 ms / ~195 ms *(1.5k: 146 ms)* | **~14–16×** | Normal multi-RTE planning under warm Linux VFS. |
| **1-vCPU Linux Docker (PG 17)** | ~5 ms / 84 ms *(cold 139 ms)* | ~25 ms / 409 ms *(cold 650 ms)* | **~16–17×** | Stage 2 serializes on 1 core; **2 concurrent recalls at 2,000 banks immediately hit `out of shared memory`**. |
| **`#3485` Controlled `pg0` PG 18.1** | ~24 ms *(est.)* / **390 ms** | **111–171 ms** / **1,500 ms** | **~9–14×** | Normal RTE multiplier × slower `openat()` filesystem (matches Section 3.2 APFS control). |
| **`#3485` External PG 17.10** | **11 ms** / **2,300 ms** | **51 ms** / **11,000 ms** | **~210×** *(outlier)* | **~13× above** the normal single-request RTE ratio. Because the upstream report omitted concurrency, pooler/proxy topology, and retry logs, the extra multiplier cannot be uniquely attributed; likely drivers include concurrent request queuing / `out of shared memory` retry backoffs, managed-pooler cold `relcache` churn (5–7×), or extra `v0.9.0` HTTP/temporal queries. |

---

## 5. Concurrency & Locking: PG 17 vs PG 18 (Suites 2 & 3)

### 5.1 Suite 2 — Default-Config Concurrency Matrix (`4 vCPU / 8 GB`, `mfp=1000`, `mlpt=64`)

6-arm `UNION ALL` across `100 / 200 / 250 / 300` banks and `1 / 4 / 8 / 16 / 32` concurrent workers:

| Banks (Idx / `fds`) | Conc. | PG 17.12 QPS | PG 17 p50 / p95 | PG 17 `LockMgr` | PG 18.7 QPS | PG 18 p50 / p95 | PG 18 `LockMgr` | Errors |
|---|---:|---:|---|---:|---:|---|---:|---:|
| 100 (315 / 347) | 1 | 306.0 | 3.2 / 3.7 ms | 0.0% | 281.2 | 3.5 / 3.9 ms | 0.0% | 0 |
| 100 (315 / 347) | 4 | 985.6 | 3.7 / 6.0 ms | 0.0% | 954.8 | 3.8 / 6.1 ms | 0.0% | 0 |
| 100 (315 / 347) | 8 | **1,225.2** | **6.1 / 9.4 ms** | 1.0% | 1,191.6 | 6.5 / 10.0 ms | 0.8% | 0 |
| 100 (315 / 347) | 16 | 1,113.6 | 11.0 / 37.7 ms | 6.8% | **1,217.2** | **11.5 / 28.3 ms** | 2.9% | 0 |
| 100 (315 / 347) | 32 | 973.6 | 21.5 / 68.7 ms | 27.0% | 946.8 | 23.7 / 72.8 ms | 17.7% | 0 |
| **200 (615 / 646)** | 1 | 182.4 | 5.5 / 5.7 ms | 0.0% | 168.0 | 5.8 / 6.9 ms | 0.0% | 0 |
| **200 (615 / 646)** | 4 | 610.8 | 6.1 / 9.4 ms | 0.0% | 600.0 | 6.3 / 8.8 ms | 0.0% | 0 |
| **200 (615 / 646)** | 8 | **662.4** | **10.1 / 28.8 ms** | 1.5% | **658.4** | **10.7 / 25.3 ms** | 1.4% | 0 |
| **200 (615 / 646)** | 16 | 526.8 | 20.7 / 66.0 ms | 8.9% | 512.4 | 21.7 / 65.7 ms | 9.4% | 0 |
| **200 (615 / 646)** | 32 | 473.6 | 70.3 / 113.5 ms | 38.5% | 474.8 | 70.6 / 114.3 ms | 35.4% | 0 |
| 250 (765 / 796) | 8 | 518.8 | 12.1 / 37.6 ms | 4.6% | 498.0 | 12.6 / 39.1 ms | 3.4% | 0 |
| 250 (765 / 796) | 32 | 372.4 | 84.5 / 160.6 ms | 37.4% | 375.6 | 83.2 / 161.5 ms | 34.1% | 0 |
| 300 (915 / 946) | 4 | 434.4 | 8.9 / 12.1 ms | 0.0% | 421.6 | 9.0 / 12.2 ms | 0.3% | 0 |
| 300 (915 / 946) | 32 | 290.0 | 92.8 / 222.8 ms | 47.5% | 302.0 | 93.9 / 192.1 ms | 44.0% | 0 |

**Key takeaways:**
- **PG 17.12 and PG 18.7 perform within ~1–2% of each other at defaults** across every cell (`662.4` vs `658.4` QPS at 200 banks / `conc=8`, 0 errors).
- **Peak microbenchmark QPS is strictly CPU-bound by planning**: `indexes × peak_QPS ≈ 390k–405k index-plans/sec` on 4 vCPU. Because real Hindsight recalls also run HNSW/BM25/graph execution, `200` banks adds only ~2.5 ms per 6-arm query (~7 ms across a full recall) over `100` banks while cutting pool table count in half.

### 5.2 Suite 3 — `pg_locks` Fast-Path Slots & `LWLock:LockManager` (`4 vCPU / 8 GB`, 200 Banks)

PostgreSQL 18 commit [`c4d5cb71d2`](https://github.com/postgres/postgres/commit/c4d5cb71d2) replaced the fixed 16-slot fast-path lock array with a 16-way set-associative cache sized by `max_locks_per_transaction` (`default 64 -> 64 slots`, up to `16,384` slots). Direct inspection at **200 banks (617 relation locks)**:

| Version & `mlpt` | `pg_locks` (`fastpath=true` / `false`) | `conc=8` QPS / `LockMgr` | `conc=16` QPS / `LockMgr` | `conc=32` QPS / p95 / `LockMgr` |
|---|---|---|---|---|
| PG 17.12 (`mlpt = 64`) | **`16`** / `601` | 666.8 / 2.9% | 539.2 / 8.4% | 475.6 / 111.8 ms / **37.0%** |
| PG 17.12 (`mlpt = 1024`) | **`16`** / `601` *(fixed at 16)* | 641.2 / 3.6% | 553.6 / 9.1% | 499.6 / 109.5 ms / **39.9%** |
| PG 18.7 (`mlpt = 64`) | **`64`** / `553` | 664.0 / 3.3% | 538.0 / 7.6% | 472.8 / 109.5 ms / **30.9%** |
| **PG 18.7 (`mlpt = 1024`)** | **`617` / `0`** *(100% fast-path)* | **696.4 / 0.0%** | **565.2 / 0.0%** | **466.8 / 119.0 ms / 0.1%** |

**Why `LWLock:LockManager` is secondary for typical Hindsight workloads:**
- On 4 vCPU, clearing `LWLock:LockManager` completely (`30.9% -> 0.1%` on PG 18 `mlpt=1024`) moved QPS by only ~5% (`664 -> 696` at `conc=8`) and stayed flat at `conc=32` (`473 -> 467`), showing that the 30–40% reading at `conc=32` was mostly lock-holder preemption under 8× CPU oversubscription.
- Community multi-core data confirms the same threshold: Tomas Vondra's 96-core AMD EPYC benchmark ([`pgsql-hackers`](https://postgr.es/m/510b887e-c0ce-4a0c-a17a-2c6abb8d9a5c@enterprisedb.com)) saw only `1.1–1.2×` speedup at `<= 16` concurrent RAM-only clients (even at ~250k TPS), with collapse starting at `>= 32–64` active backends (`2.0× -> 8.8×`). Production incidents hit `LockManager` only at extreme query rates: GitLab at **60,000 QPS/replica** ([GitLab #2301](https://gitlab.com/gitlab-com/gl-infra/scalability/-/issues/2301), [pganalyze E91](https://pganalyze.com/blog/5mins-postgres-lwlock-lock-manager-contention)) and Midjourney at **8,000–10,000 QPS** ([ArdentPerf](https://ardentperf.com/2024/03/03/postgres-indexes-partitioning-and-lwlocklockmanager-scalability/)).
- **Multi-tenant `LOCK` vs `PROCLOCK` additive verification (PG 17.12, default `mlpt=64`, `max_connections=100`)**: Because PostgreSQL's shared `LOCK` hash table tracks *distinct relation OIDs* (~12k entries at defaults) while `PROCLOCK` tracks *(backend × OID)* (~31k entries), concurrent transactions hitting **different tenant schemas** (or distinct pools) accumulate unique OIDs linearly and hit `out of shared memory` ~2.6× earlier than single-tenant concurrency:

| Concurrent Uncommitted Transactions (PG 17, `mlpt=64`) | Succeeded | Main `PROCLOCK`s | Unique `LOCK` OIDs | Outcome |
|---|---:|---:|---:| :--- |
| Single-tenant (`1 × 500` indexed banks) | 21 | 31,206 | 1,486 *(shared)* | OOM at tx `#22` (`PROCLOCK` full) |
| **Multi-tenant (`N × 500` indexed banks)** | **8** | 11,888 | **11,888** *(additive)* | **OOM at tx `#9`** (`LOCK` table full) |
| Single-tenant (`1 × 200` indexed banks) | 40+ | 23,440 | 586 *(shared)* | All 40 concurrent txs OK |
| **Multi-tenant (`N × 200` indexed banks)** | **21** | 12,306 | **12,306** *(additive)* | OOM at tx `#22` (**2.6×** headroom vs `500`) |

- **Both PG 17 and PG 18 escape the `#3485` lock outage under `<= 200` banks/pool**: each single-pool query or `DELETE bank` uses ~615 locks (<1/10 of default lock-table capacity). Two rules keep multi-tenant deployments airtight:
  1. **Cross-pool queries** (`list_banks`, `bank_fact_counts`, consolidation scans) must run as **autocommit per-pool (or small-batch) statements**, never one single-transaction `UNION ALL` spanning dozens of full pools.
  2. **Multi-tenant lock-table headroom**: raising `max_locks_per_transaction` (e.g., `64 -> 256`, costing only ~10–50 MB RAM) linearly expands the shared `LOCK`/`PROCLOCK` tables on **both** PG 17 and PG 18 (and on PG 18 simultaneously expands fast-path slots).

---

## 6. Methodology Scope & Limitations

Seeding only 30 rows (`exec ≈ 0.04–0.07 ms`) **deterministically eliminates execution variance** so the suites measure pure planning and locking behavior. Combined with upstream `#3485`'s populated control (421 real 384-dim rows/bank up to 842k total rows remaining flat at ~22–23 ms without per-bank partial indexes), this conclusively establishes that recall scaling is bounded by **query plan generation**.

Five explicit boundaries apply when translating these numbers to production:

| Boundary | What Was Not Measured | Effect & Mitigation |
| :--- | :--- | :--- |
| **1. SQL layer only** | HTTP/FastAPI, auth, config lookup, query embedding, RRF, reranker/decision model, optional `temporal_search` and hydration (`entities`/`chunks`/`source_facts`). | Non-SQL steps are bank-count-invariant baseline overhead; `temporal_search` / `source_facts` add extra `memory_units` RTEs when active. |
| **2. Single-table FD floor** | Hindsight's other 28 tables, TOAST/FSM/VM, and multi-segment (>1 GB) index files (~150–250 extra FDs/backend). | Pulls the minimal-schema `~300`-bank VFD inflection back to `~250` → default cap conservatively set to **`200`**. |
| **3. Single-pool VFD locality** | Long-lived connections rotating across many `pool_*` tables at 200 banks/pool (~600 FDs > half of `1000`). | Pool switching evicts the prior pool's FDs (~0.9 ms to reopen 600 files on warm Linux VFS, amortized over the recall's ~20+ RTEs); set **`100`** if multi-pool VFD residency is desired. |
| **4. Read-path focus** | Write-path `INSERT` predicate evaluation (`ExecInsertIndexTuples` checks all partial index predicates per inserted row). | Negligible relative to LLM/embedding retain latency; lower to `100` for extreme pure-DB write workloads. |
| **5. Amplified `LockManager` share** | Real HNSW/BM25/graph execution time between lock acquisitions. | `exec ≈ 0.05 ms` drives far higher lock churn than production; the observed `30%–40%` share is a conservative upper bound. |

---

## 7. Architectural Decisions & Operational Playbook

1. **Simplified Pooled Rollover ([#67](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/67)) & Retiring [#72](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/72)**:
   - **Remove `pool_rollover_rows = 5M`** and **close `#72`** (cross-pool rebalancing).
   - **Enforce `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS = 200`** (live banks per active pool) while **reusing `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS > 0`** on every pool. Capping by *bank count* (not current partial-index count) prevents thousands of empty banks from landing in `pool 0` and later triggering a cohort-growth VFD/lock cliff, while also isolating `sinval` DDL invalidations from sealed pools.
2. **Retain Orthogonal Elephant Promotion (`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS = 500000`)**:
   - At 500k `memory_units` (~1.2–1.5 GB at 384-dim, ~5–6 GB at 1536-dim), promoting early isolates noisy-neighbor GIN/B-tree/`autovacuum` and `pg_stats`/BM25 skew, restores instant `DROP TABLE` reclamation, and keeps online HNSW construction comfortably within `maintenance_work_mem` and the 15-minute DDL timeout.
3. **Reference Production Profile (`64-vCPU` Managed PG 17, `~1,000` Tenant Schemas, `<= 1024`-dim Embeddings)**:
   - **Workload shape**: ~1,000 tenant schemas (mostly idle with `<= 10` banks), a minority of large tenants with hundreds to ~1,000 medium banks (`10k–400k` rows) requiring partial vector indexes, and a small fraction of elephant banks (`>= 500k` rows), with physical snapshots/PITR managed by cloud PG and `public.schemas_with_pending_work()` installed.
   - **Why a single 64-vCPU PG 17 instance fits comfortably (~30k base tables, mostly cold)**: Cold schemas consume zero `relcache` or `shared_buffers` unless scanned; `pg_dump` limits do not apply under physical backups; and `<= 1024`-dim medium banks keep individual partial HNSW indexes under the 1 GB multi-segment boundary.
   - **Why both `#67` (`pool_max_banks = 200`) and existing `auto` Promotion (`500k`) are justified**:
     - Keeping `<= 10`-bank tenants untouched on `pool 0` adds **zero** tables for ~95%+ of tenants, while splitting each 1,000-bank large tenant into 5 pools adds only `40` tables (~1–3% total table growth) and cuts per-table indexes 5× (preventing PG 17 `LWLock:LockManager` contention and `#3485` lock-table risk).
     - Existing `auto` elephant promotion remains orthogonal to isolate the few massive banks from shared GIN/B-tree/`autovacuum` and `pg_stats`/BM25 skew.
   - **Recommended companion settings & follow-ups**:
     - **App / extension**: `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000`, `EXT_PG_BANK_SHARDING_MODE=auto`, `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS=500000`, `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS=200` (once `#67` ships), plus [#76](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/76) so `PromotionWorker` serializes scans cluster-wide and pre-filters cold tenant schemas via `pg_stat_user_tables`.
     - **Managed PG 17 parameter group** (and operational caveats):

| Parameter / Item | PG Default | Recommended Value | Rationale |
| :--- | :--- | :--- | :--- |
| `max_locks_per_transaction` | `64` | **`256`** *(upgrade check: `mlpt × max_connections >> total_tables`)* | Static parameter (requires restart). Expands shared `LOCK`/`PROCLOCK` hash tables 4× for multi-tenant concurrency at negligible RAM cost (~10–50 MB). Also prevents `pg_upgrade` (`pg_dump --schema-only` locking all ~30k tables in one transaction) from failing with `out of shared memory`. *(Note: the multi-minute maintenance window during major upgrades is driven by linear metadata replay of ~120k `pg_class` objects, independent of `max_locks_per_transaction`.)* |
| `maintenance_work_mem` | `64MB` | **`2GB–4GB`** | `pgvector` builds HNSW graphs in `maintenance_work_mem` and spills to disk with a 10–50× slowdown if exceeded. A 500k-row 1024-dim bank needs ~2.5–3.0 GB (`2.0 GB` raw vectors + HNSW graph); `4GB` keeps online promotion builds in RAM well inside the 15-minute DDL timeout. |
| `autovacuum_work_mem` | `-1` *(inherits `maintenance_work_mem`)* | **`128MB–256MB`** | **Must be paired with raising `maintenance_work_mem`**: leaving `-1` lets every concurrent autovacuum worker inherit `4GB` (up to `32 GB` peak across 8 workers). Explicitly capping it bounds background memory safely. |
| `autovacuum_max_workers` | `3` | **`6–8`** | Prevents 2–3 long vacuums on large `memory_units` tables (e.g., after promotion `cleanup()` or bulk deletes) from occupying all default slots and starving hot control/queue tables (`async_operations`, `graph_maintenance_queue`, `banks`) across 30k+ tables. |
| `max_files_per_process` | `1000` | **`2048`** *(if editable; `1000` still safe at `pool_max_banks=200`)* | Adds VFD cache headroom for connections traversing multiple active tenant schemas without tripping the VFD LRU inflection. |
| Monitoring / exporter | Per-table stats on | **Disable per-table scraping** | Avoids periodic full scans over 30k+ `pg_stat_user_tables` / 100k+ `pg_stat_user_indexes` rows and Prometheus metric cardinality blowup. |

     - **Scale-out threshold**: Plan Tenant-Cell horizontal sharding once total schemas grow past ~2,000–3,000 per instance (catalog/migration window overhead) or active vector working sets approach instance RAM/IOPS limits.
4. **General Tuning & Local Benchmarking Notes**:
   - **When to adjust `pool_max_banks`**: lower to **`100`** for high-dim (`1536/3072`) medium banks exceeding 1 GB per partial index or extreme pure-DB write workloads; raising toward **`500`** is viable for tenants dominated by tiny index-free banks (`50k–100k` banks) if paired with `max_locks_per_transaction >= 256`.
   - **macOS local benchmarking**: always set `ulimit -n 8192` or run inside Docker (`--ulimit nofile=65536:65536`) to avoid macOS's `nofile = 256` (~75-bank) VFD cliff and 8.4× APFS `open()` amplification.
   - **Implementation sequencing**: Prioritize [#76](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/76) for immediate multi-tenant scan efficiency, then schedule `#67` ahead of large tenants approaching >200–500 indexed medium banks (ideally after upstream exposes table-aware `vector_index_health` hooks in [vectorize-io/hindsight#7072](https://github.com/vectorize-io/hindsight/issues/7072)).
