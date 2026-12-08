# Per-Bank 局部向量索引扩展性：根因分析与共享池上限标定报告

[English](2026-12-09-pg17-pg18-partial-index-cliff.md) · **日期**：2026-12-09 · **关联 Issue**：[oh-my-hindsight#67](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/67)、[oh-my-hindsight#72](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/72)、[vectorize-io/hindsight#3485](https://github.com/vectorize-io/hindsight/issues/3485)

> [!IMPORTANT]
> **核心结论（TL;DR）**：共享 `memory_units` 表随 bank 增多导致的 recall 劣化，**瓶颈严格在执行计划生成（Planning）阶段，而非向量执行**。将共享表按 **`<= 200` 个存活 bank / 池** 做单向滚动分池（全池复用 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS > 0` 并保留正交的 `50 万行` 大象独立迁移），即可在 **PG 17 与 PG 18 默认内核参数下**同时守住 VFD 文件句柄拐点与全局锁表宕机红线——无需 500 万行滚动水位，也彻底无需 `#72` 跨池均衡。

### 架构决策一览

| 维度 | 最终决策 | 核心实测依据 |
| :--- | :--- | :--- |
| **横向宽度（`#67`）** | `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS = 200`（按存活 bank 计数），**移除 500 万行水位** | 锁死最坏局部索引数 `<= 600`（扣除 ~150–250 固定 FD 后稳居 Linux 默认 `max_files_per_process = 1000` 之下）；4 核真实 `recall_unified` 仅 **`~14 ms`**；10,000 banks 仅 50 池（400 张表）。 |
| **小 bank 分层** | 所有共享池统一复用 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS > 0` | 常态下小 bank 零索引保持极轻负载；`200` 硬上限同时免疫“200 个小 bank 同期长大”后的索引悬崖。 |
| **纵向深度（大象隔离）** | 保留正交的 `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS = 500000` | 隔离共享 GIN/B-tree/`autovacuum` 吵闹邻居与 `pg_stats`/BM25 统计污染，恢复 `DROP TABLE` 秒级回收空间，确保在线 HNSW 重建可控（1536 维 50 万行已达 ~5–6 GB）。 |
| **跨池均衡（`#72`）** | **正式关闭（`not planned`）** | 封顶 200 banks 的已封池在 PG 17/18 上均不会撞 VFD 或锁表红线；大象直接 promote 至独立 `bank_<hex>_*` 分片即可。 |
| **PG 17 vs PG 18** | `<= 200` banks/池下**两版默认参数开箱即用** | 4 核默认参数吞吐几乎一致（~660 QPS，0 报错）；PG 18 在极端多核超高 QPS 下额外提供 `max_locks_per_transaction = 1024` 一键清零 `LWLock:LockManager` 的底牌。 |

---

## 1. 问题背景与三道扩展天花板

上游 [vectorize-io/hindsight#3485](https://github.com/vectorize-io/hindsight/issues/3485) 中的两组实测揭示了单张共享 `memory_units` 累积 per-bank 局部 HNSW 索引（每 bank 3 个）后的严重劣化：

| Banks | `memory_units` 总索引数 | 外部 PG 17.10 Warm Recall p50 | 受控复现 `pg0` PG 18.1（421 行/bank）Warm Recall p50 | 对照组：3 个全局 fact-type HNSW（PG 18.1） |
|---:|---:|---:|---:|---:|
| 10 | 48–51 | 154 ms | ~23 ms | ~23 ms |
| 100 | 318–321 | 184 ms | ~27 ms | ~22 ms |
| **500** | **1,518–1,521** | **2.3 s** *(15×)* | **~390 ms** *(14–17×)* | ~22 ms |
| 2,000 | 6,018–6,021 | ~11 s *(71×)* | ~1,500 ms *(65×)* | ~23 ms |
| 10,000 | 30,021 | 宕机（`out of shared memory`） | — | — |

从第一性原理出发，单台 PostgreSQL 实例在“单共享表”与“1-to-1 拆表”两端各面临三道不同天花板：

| 布局与天花板 | 影响范围 | 实用触发线（Linux 默认配置） | 根因与失效模式 |
| :--- | :--- | :--- | :--- |
| **1. 单共享表 — 规划 / VFD 拐点** | 单连接后端 | ~250–350 个带索引 bank（~750–1,050 索引） | `max_files_per_process = 1000` 触发 VFD LRU 击穿 + 单次 recall ~22–25 次表引用的 $O(N_{\text{indexes}})$ 线性规划（变慢但不崩溃）。 |
| **2. 单共享表 — 锁表硬宕机** | 全实例锁池 | ~2,100+ 个带索引 bank（> 6,400 索引） | 单查询（及删索引前的 `DELETE bank` DML）击穿 `max_locks_per_transaction × max_connections ≈ 6,400`，报 `out of shared memory` 且卡死 API 自救路径。 |
| **3. 1-to-1 拆表（`all_new`）— Catalog 与 `relcache` 膨胀** | DB + 实例混合 | ~750–800（`pg_dump`）、~1,000–2,000（应用层遍历）、~2,000–5,000（`relcache` OOM / checkpoint） | 每 sharded bank 产生 ~45–50 个 `pg_class` 对象（~80–120 个文件，每连接私有 `relcache` 约占 ~150–300 KB/bank）。 |

滚动分池（`#67`）精准卡在天花板 1–2 与天花板 3 之间的甜蜜点：例如 **10,000 个 bank** 按 `200 banks / 池` 仅需 **50 个池（400 张表）**，既避免了 `all_new` 的 80,000 张表，又避免了单表 30,000 个局部索引。

---

## 2. 统一实验设计

以下 3 组核心实验均通过 [bench_partial_index_scaling.py](../bench_partial_index_scaling.py)（`--suite all --cpus 4 --memory 8g`）在完全一致的 Docker 资源限额下连续执行：

| 参数 | 统一配置 |
| :--- | :--- |
| 容器与资源配额 | macOS Docker Desktop（Linux VM），统一 `--cpus=4 --memory=8g --ulimit nofile=65536:65536`（实验一 A 组设为 `256`） |
| PostgreSQL 镜像 | `pgvector/pgvector:pg17`（`PostgreSQL 17.12`）、`pgvector/pgvector:pg18`（`PostgreSQL 18.7`） |
| 表结构与数据 | `memory_units` 含 **15 个固定索引**（PK + 14 个 B-tree/GIN/部分索引，逼近 Hindsight ~18 个固定索引）+ `3 × banks` 局部 HNSW 索引（`world`/`experience`/`observation`）；灌入 30 行（`exec ≈ 0.04–0.07 ms`）以确定性隔离规划与锁开销 |
| 连接池配置 | `asyncpg`，`statement_cache_size = 0`（与 Hindsight 生产配置一致） |
| 基准测试 SQL | **`simple`**：1 次表引用 `SELECT id FROM memory_units WHERE bank_id = $1 LIMIT 1`（最小单位表规划开销）。<br/>**`6-arm`**：6 路 `UNION ALL`（3 种 fact_type × 2 路向量查询，模拟阶段一 `search()` 的 6 次 `memory_units` 表引用）。 |

---

## 3. 变慢根因：规划期与 VFD LRU 击穿（实验一）

### 3.1 统一 Linux Docker 控制变量扫描（`4 vCPU / 8 GB`，PG 18.7）

记录预热后 5 次运行的 `Planning Time` 中位数（`simple` / `6-arm`）与后端进程 `/proc/<pid>/fd` 打开文件数：

| 实验组（`nofile`, `mfp`, `mlpt`） | 70 banks (225 idx) | 80 banks (255 idx) | 100 banks (315 idx) | 200 banks (615 idx) | 300 banks (915 idx) | 350 banks (1,065 idx) | 500 banks (1,515 idx) | 最大 `fds` |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **A. `256`, `1000`, `64`** | 0.16 / 1.49 ms | **0.30 / 2.36 ms** *(阶跃)* | 0.39 / 2.99 ms | 0.75 / 6.11 ms | 1.15 / 9.33 ms | 1.38 / 11.05 ms | 2.02 / 15.96 ms | `245` |
| **B. `65536`, `1000`, `64`** *(Linux 默认)* | 0.17 / 1.52 ms | 0.19 / 1.69 ms | 0.23 / 2.08 ms | 0.44 / 4.40 ms | **0.71 / 6.71 ms** | **1.42 / 11.06 ms** *(2.0× / 1.65×)* | 2.07 / 16.01 ms | `993` |
| **C. `65536`, `4096`, `64`** *(调大 `mfp`)* | 0.18 / 1.60 ms | 0.18 / 1.70 ms | 0.25 / 2.18 ms | 0.49 / 4.50 ms | 0.71 / 6.74 ms | **0.84 / 8.03 ms** *(阶跃消失)* | **1.31 / 12.11 ms** | `1546` |
| **D. `65536`, `4096`, `256`** *(调大 `mlpt`)* | 0.17 / 1.51 ms | 0.19 / 1.76 ms | 0.23 / 2.10 ms | 0.46 / 4.41 ms | 0.69 / 6.87 ms | 0.87 / 8.22 ms | **1.29 / 12.18 ms** *(~0% 差异)* | `1546` |

*所有点的执行时间 `exec` 均稳定在 `0.04–0.07 ms`。*

```mermaid
flowchart LR
    Plan["规划器：get_relation_info()<br/>顺序扫描 memory_units 上全部索引<br/>（单次默认 recall 含 ~22–25 次表引用）"] --> Blocks["RelationGetNumberOfBlocks()<br/>需通过 OS fd 执行 lseek(SEEK_END)"]
    Blocks --> Cap{"进程打开文件数 <=<br/>min(RLIMIT_NOFILE, max_files_per_process)？"}
    Cap -->|"是（Linux 默认 1000 下 <= 200 banks）"| Hit["VFD LRU 100% 命中<br/>仅内存查表 + lseek<br/>（Linux Docker 200 banks：6-arm 约 4.4 ms）"]
    Cap -->|"否（>= 250–350 banks）"| Miss["顺序扫描击穿 LRU -> 命中率跌至 0%<br/>每索引触发 close() + openat() + lseek()<br/>（热 Linux VFS：~2x 阶跃；<br/>macOS APFS / 慢 VFS：~14–15x 断崖）"]
```

**实验一确定的 3 条因果事实：**
1. 一旦跨过 `min(RLIMIT_NOFILE, max_files_per_process)`（A 组 `245` FD、B 组 `993` FD），顺序扫描瞬间把 VFD LRU 命中率从 100% 打成 0%，`simple` 规划耗时立刻阶跃 **2.0×**（`0.71 -> 1.42 ms`）。
2. 仅调大 `max_files_per_process = 4096`（C 组）阶跃便完全消失（`0.84 ms` / `8.03 ms`），与 Tomas Vondra 在 `pgsql-hackers`（[`510b887e-c0ce-4a0c-a17a-2c6abb8d9a5c@enterprisedb.com`](https://postgr.es/m/510b887e-c0ce-4a0c-a17a-2c6abb8d9a5c@enterprisedb.com)）中给出的 Linux `perf` 剖析一致（越过 `mfp` 后 **53% CPU** 消耗在 `do_syscall_64 -> __x64_sys_openat`）。
3. 再调大 `max_locks_per_transaction`（`64 -> 256`，D 组）对单查询规划**几乎零影响**（`12.11` vs `12.18 ms`）。

### 3.2 为何同一拐点在热 Linux VFS 仅跳 ~2×，而在慢 `openat()` 文件系统跳 ~14–15×？

VFD 击穿的放大倍数，直接取决于单次 `openat() + close()` 相对于 PostgreSQL 内存级索引扫描（~0.8 µs/索引）的耗时比。同宿主机裸系统调用对照（1,200 个 8 KB 文件，热缓存）：

| 环境 | 缓存命中：纯 `lseek(SEEK_END)` | 缓存击穿：`open + lseek + close` | 击穿 / 命中倍数 |
|---|---:|---:|---:|
| **Linux Docker（Linux VFS）** | `0.17 µs` | **`1.46 µs`** *(无锁 `RCU-walk`)* | 8.6× |
| **macOS 原生（XNU + APFS）** | `0.30 µs` | **`12.20 µs`** *(慢 **8.4×**：vnode 锁 + `MACF`/EndpointSecurity 钩子 + APFS 大小写正规化)* | **40.5×** |

将 `+1.3 µs/索引`（Linux）与 `+12 µs/索引`（macOS）叠加到 ~0.8 µs/索引的内存开销上，理论跳变恰好是 ~2×（Linux）vs ~16×（macOS）——本机 macOS 原生 `pg0` PG 18.7 对照实测（2 固定索引，中位数 `6-arm` 规划时间）完美印证了这一点：

| macOS 原生 `pg0` PG 18.7 对照（`nofile`, `mfp`, `mlpt`） | 70 banks (212 idx) | 80 banks (242 idx) | 100 banks (302 idx) | 300 banks (902 idx) | 350 banks (1,052 idx) | 500 banks (1,502 idx) | `fds` (`lsof`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **`nofile=256`, `mfp=1000`, `mlpt=64`** *(macOS 默认)* | 1.50 ms | **21.27 ms** *(14.2× 断崖)* | 26.88 ms | 84.88 ms | 99.16 ms | 148.87 ms | `261` |
| **`nofile=8192`, `mfp=1000`, `mlpt=64`** | 1.61 ms | 1.77 ms | 2.25 ms | **6.83 ms** | **100.70 ms** *(14.7× 断崖)* | 150.30 ms | `1008` |
| **`nofile=8192`, `mfp=4096`, `mlpt=64`** *(调大 `mfp`)* | 1.51 ms | 1.83 ms | 2.26 ms | 7.02 ms | **8.13 ms** *(断崖消失)* | **12.89 ms** *(提速 11.7×)* | `1554` |
| **`nofile=8192`, `mfp=4096`, `mlpt=256`** *(调大 `mlpt`)* | 1.52 ms | 1.84 ms | 2.27 ms | 7.00 ms | 8.18 ms | **11.96 ms** *(~7% 差异)* | `1554` |

---

## 4. 从单条 SQL 到真实 Recall：与 `#3485` 全量对账

一次默认 Hindsight `recall`（`world` / `experience` / `observation`）按两阶段执行：**阶段一** `search()`（6 次 `memory_units` 表引用）完成后，再进入**阶段二**并发起 3 条 `LinkExpansionRetriever` 连接（每条 5–6 次表引用）——总计 **~22–25 次表引用（关键路径 ~12–13 次）**，且 `statement_cache_size = 0`、per-bank 字面量部分索引强制每次重跑 custom plan。

为核验真实 SQL 检索层耗时并检查其能在多大程度上解释 `#3485`，我们在 **4 核** 与 **1 核** Docker（`mfp=1000`, `mlpt=64`）上直接跑了真实 Hindsight `v1.3.1` 的 `PostgresMemories.recall_unified()`（设 `min_semantic = 0.0` 确保 3 种 fact_type 全部执行阶段二）：

| Banks | `memory_units` 索引数 | 4 核单表 `simple_plan` | 4 核 `recall_unified` p50（PG 17.12 / PG 18.7） | 1 核 PG 17.12 `recall_unified`（温 / 冷） |
|---:|---:|---:|---:|---:|
| 10 | 49 | 0.18 ms | 3.87 / 4.75 ms | — |
| 100 | 319 | 0.42–0.48 ms | 9.04 / 8.18 ms | 8.8 / 33.5 ms |
| **200** | **619** | **0.70–1.14 ms** | **14.82 / 13.77 ms** | — |
| 300 | 919 | 1.09–1.48 ms | 22.14 / 23.24 ms | — |
| **500** | **1,519** | **2.71–2.73 ms** | **41.26 / 43.21 ms** | **84.2 / 138.8 ms** |
| 1,000 | 3,019 | 5.84–6.62 ms | 89.30 / 87.20 ms | — |
| **1,500** | **4,519** | **10.75–13.14 ms** | **144.98 / 146.40 ms** | **295.9 / 536.3 ms** |
| **2,000** | **6,019** | — | — | **409.1 / 649.6 ms** *(**仅 2 个并发 recall 即报 `out of shared memory`**)* |

**冷连接 `relcache` 加载惩罚**（4 核 Docker，单表查询）：新建连接（或因并发建/删索引收到 `sinval` 失效通知的连接）首查必须将全表局部索引谓词反序列化进私有 `relcache` —— 500 banks 下 **`17.4–19.7 ms`** vs 温连接 `2.5 ms`（**~7×**），1,500 banks 下 **`49.9–58.5 ms`** vs `10.8 ms`（**~5×**）。

### 四组数据横向对账

| 数据集 | 500 banks（单表 / Recall） | 2,000 banks（单表 / Recall） | Recall / 单表倍数 | 归因说明 |
|---|---:|---:|---:| :--- |
| **热 4 核 Linux Docker** | 2.7 ms / 43 ms | ~17 ms / ~195 ms *(1.5k: 146 ms)* | **~14–16×** | 热 Linux VFS 下正常的多表引用（RTE）放大倍率。 |
| **1 核 Linux Docker（PG 17）** | ~5 ms / 84 ms *(冷 139 ms)* | ~25 ms / 409 ms *(冷 650 ms)* | **~16–17×** | 1 核下阶段二被迫串行；**2,000 banks 仅 2 并发即触发 `out of shared memory`**。 |
| **`#3485` 受控 `pg0` PG 18.1** | ~24 ms *(估算)* / **390 ms** | **111–171 ms** / **1,500 ms** | **~9–14×** | 正常表引用倍率 × 高 `openat()` 成本文件系统（与 3.2 节 APFS 对照完全一致）。 |
| **`#3485` 外部 PG 17.10** | **11 ms** / **2,300 ms** | **51 ms** / **11,000 ms** | **~210×** *(异常偏高)* | 比正常单请求 ~15–17× 倍率高出 **~13 倍**。原帖未披露并发度、连接池/代理拓扑及重试日志，单靠 Linux 单请求规划无法解释 `2.3 s / 11 s`；合理成因包括并发排队或触发 `out of shared memory` 重试退避、托管代理引发的冷 `relcache` 惩罚（5–7×），或 `v0.9.0` 完整 HTTP/时间检索路径的额外查询。 |

---

## 5. 并发吞吐与锁行为：PG 17 vs PG 18（实验二、三）

### 5.1 实验二 — 默认参数并发矩阵（`4 vCPU / 8 GB`，`mfp=1000`, `mlpt=64`）

6-arm `UNION ALL` 在 `100 / 200 / 250 / 300` banks × `1 / 4 / 8 / 16 / 32` 并发下的实测：

| Banks（索引 / `fds`） | 并发 | PG 17.12 QPS | PG 17 p50 / p95 | PG 17 `LockMgr` | PG 18.7 QPS | PG 18 p50 / p95 | PG 18 `LockMgr` | 报错 |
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

**关键结论：**
- **默认配置下 PG 17.12 与 PG 18.7 全矩阵差距在 1–2% 以内**（200 banks / `conc=8`：`662.4` vs `658.4` QPS，0 报错）。
- **微基准峰值吞吐严格受规划 CPU 约束**：4 核下 `索引数 × 峰值 QPS ≈ 39万–40.5万 次索引规划/秒`。在真实带 HNSW/BM25/图检索执行的 Hindsight 业务里，200 banks 比 100 banks 单条 6-arm 仅多 ~2.5 ms（整次 recall 多 ~7 ms），但全库表数量直接减半。

### 5.2 实验三 — `pg_locks` Fast-Path 槽数与 `LWLock:LockManager`（`4 vCPU / 8 GB`，200 Banks）

PostgreSQL 18 提交 [`c4d5cb71d2`](https://github.com/postgres/postgres/commit/c4d5cb71d2) 将写死的 16 槽 Fast-Path 数组改为按 `max_locks_per_transaction` 动态分桶的 16 路组相联缓存（默认 `64` → **64 槽**，最高 `16,384` 槽）。在 **200 banks（617 个关系锁）**下直接查 `pg_locks` 与 `pg_stat_activity`：

| 版本与 `mlpt` | `pg_locks`（`fastpath=true` / `false`） | `conc=8` QPS / `LockMgr` | `conc=16` QPS / `LockMgr` | `conc=32` QPS / p95 / `LockMgr` |
|---|---|---|---|---|
| PG 17.12 (`mlpt = 64`) | **`16`** / `601` | 666.8 / 2.9% | 539.2 / 8.4% | 475.6 / 111.8 ms / **37.0%** |
| PG 17.12 (`mlpt = 1024`) | **`16`** / `601` *(写死 16 槽)* | 641.2 / 3.6% | 553.6 / 9.1% | 499.6 / 109.5 ms / **39.9%** |
| PG 18.7 (`mlpt = 64`) | **`64`** / `553` | 664.0 / 3.3% | 538.0 / 7.6% | 472.8 / 109.5 ms / **30.9%** |
| **PG 18.7 (`mlpt = 1024`)** | **`617` / `0`** *(100% Fast-Path)* | **696.4 / 0.0%** | **565.2 / 0.0%** | **466.8 / 119.0 ms / 0.1%** |

**为何常规 Hindsight 负载下 `LWLock:LockManager` 为次要因素：**
- 4 核下彻底清零 `LWLock:LockManager`（PG 18 `mlpt=1024`: `30.9% -> 0.1%`）后，吞吐仅变化 ~5%（`conc=8`: `664 -> 696`），`conc=32` 甚至持平（`473 -> 467`），说明 30–40% 的等待读数主要是 32 进程抢 4 核时的持锁者被 OS 抢占。
- 社区多核实测一致印证：Tomas Vondra 在 96 核 AMD EPYC 上测试纯内存查询（[`pgsql-hackers`](https://postgr.es/m/510b887e-c0ce-4a0c-a17a-2c6abb8d9a5c@enterprisedb.com)），`<= 16` 并发客户端仅提升 `1.1–1.2×`（即便达 ~25 万 TPS），严重倒挂发生在 `>= 32–64` 并发活跃连接（`2.0× -> 8.8×`）；生产故障也集中在超高 QPS 场景（GitLab **60,000 QPS/副本** [GitLab #2301](https://gitlab.com/gitlab-com/gl-infra/scalability/-/issues/2301)、[pganalyze E91](https://pganalyze.com/blog/5mins-postgres-lwlock-lock-manager-contention)；Midjourney **8,000–10,000 QPS** [ArdentPerf](https://ardentperf.com/2024/03/03/postgres-indexes-partitioning-and-lwlocklockmanager-scalability/)）。
- **多租户并发 `LOCK` vs `PROCLOCK` 累加实测（PG 17.12，默认 `mlpt=64`、`max_connections=100`）**：PostgreSQL 共享内存中的 `LOCK` 表按**不同对象 OID** 计数（默认约 ~1.2 万条上限），而 `PROCLOCK` 表按**（连接 × 对象）**计数（默认约 ~3.1 万条上限）。当多个并发事务访问**不同租户 Schema**（或不同池）时，索引 OID 互不重合导致 `LOCK` 表线性累加，比单租户并发提前约 **2.6×** 触发 `out of shared memory`：

| 并发未提交事务场景（PG 17，`mlpt=64`） | 成功并发数 | 主锁表 `PROCLOCK` 数 | 不同对象 `LOCK` OID 数 | 结果 |
|---|---:|---:|---:| :--- |
| 单租户（`1 × 500` 已建索引 bank） | 21 | 31,206 | 1,486 *(共享)* | 第 22 个事务 OOM（打爆 `PROCLOCK`） |
| **多租户（`N × 500` 已建索引 bank）** | **8** | 11,888 | **11,888** *(累加)* | **第 9 个事务即 OOM**（打爆 `LOCK` 表） |
| 单租户（`1 × 200` 已建索引 bank） | 40+ | 23,440 | 586 *(共享)* | 40 并发全部通过 |
| **多租户（`N × 200` 已建索引 bank）** | **21** | 12,306 | **12,306** *(累加)* | 第 22 个事务才 OOM（安全余量是 `500` 的 **2.6×**） |

- **分池（`<= 200` banks/池）在 PG 17 与 PG 18 上均能根治 `#3485` 锁表宕机**：单池查询与 `DELETE bank` 仅持 ~615 把锁（不到默认锁表上限的 1/10），只需配合两条工程守则：
  1. **跨池查询守则**：`list_banks`、`bank_fact_counts`、consolidation 巡检必须按池（或极小批次）以 **autocommit 独立短语句**执行，禁止将数十个满载池拼入同一事务的大 `UNION ALL`。
  2. **多租户主锁表扩容**：调大 `max_locks_per_transaction`（如 `64 -> 256`，仅多占 ~10–50 MB 内存）在 **PG 17 与 PG 18 上均能线性扩容共享 `LOCK`/`PROCLOCK` 表**（PG 18 同时顺带扩容 Fast-Path 槽）。

---

## 6. 方法学边界与局限性

仅灌入 30 行（`exec ≈ 0.04–0.07 ms`）**确定性地排除了执行阶段波动**，使上述实验纯粹反映规划与锁机制；结合上游 `#3485` 的有数据对照组（421 行/bank 至 84.2 万行，去除局部索引后 warm recall 全程稳定在 ~22–23 ms），完整证明了 recall 扩展瓶颈就在**执行计划生成**。

将本报告数字外推至生产时需明确以下 5 条边界：

| 边界项 | 未覆盖内容 | 影响与应对策略 |
| :--- | :--- | :--- |
| **1. 仅测 SQL 检索层** | HTTP/FastAPI 路由、鉴权、配置解析、query embedding、RRF、reranker/decision-model、按需触发的 `temporal_search` 与后置 hydration（`entities`/`chunks`/`source_facts`）。 | 非 SQL 环节属不随 bank 数变化的常量底噪；触发 `temporal_search` / `source_facts` 时会额外增加 `memory_units` 表引用。 |
| **2. 单表 FD 基线** | Hindsight 其余 28 张表、TOAST/FSM/VM 及单索引超 1 GB 产生的多段文件（每连接多占 ~150–250 FD）。 | 已将极简模型 ~300 banks 的 VFD 拐点保守回撤至 ~250，并将生产默认值定为 **`200`**。 |
| **3. 单池 VFD 局部性** | 长连接在多个 200-bank 满载池之间切换（每池 ~600 FD > `1000` 的一半）。 | 跨池切换会驱逐旧池 FD（热 Linux VFS 重开 600 文件仅 ~0.9 ms，并由单次 recall 的 ~20+ RTE 分摊）；若追求单连接常驻 2–3 个热池可设为 **`100`**。 |
| **4. 仅覆盖读路径** | 写路径 `INSERT` 的 `ExecInsertIndexTuples`（每插入一行需遍历求值当前池所有局部索引谓词）。 | 相对 LLM/embedding 写入延迟极小；若存在极高频纯 DB 写入可降至 `100`。 |
| **5. `LockManager` 占比偏保守** | 真实 HNSW/BM25/图扩展执行间隔。 | `exec ≈ 0.05 ms` 的打锁频率远超真实生产，实测 `30%–40%` 属保守上界。 |

---

## 7. 架构决策与运维手册

1. **简化分池设计（[#67](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/67)）并废弃 [#72](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/72)**：
   - **移除 500 万行滚动水位**，**关闭 `#72`**（跨池自动均衡）。
   - **只保留单一横向阈值 `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS = 200`**（按活跃池存活 bank 数封池），并**全共享池复用 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS > 0`**。按 *bank 数* 而非当前局部索引数封池，既防止大量空 bank 挤入 `pool 0` 后同期长大击穿 VFD/锁表红线，又把新建 bank 引发的 `sinval` 缓存失效隔离在活跃池内，不打冷历史已封池。
2. **保留正交的大象独立 Promote（`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS = 500000`）**：
   - 50 万行 `memory_units`（384 维 ~1.2–1.5 GB、1536 维 ~5–6 GB）及早拎出独立分片，可隔离共享 GIN/B-tree/`autovacuum` 吵闹邻居与 `pg_stats`/BM25 统计污染，恢复 `DROP TABLE` 秒级回收空间，并保证在线 HNSW 重建稳在 `maintenance_work_mem` 与 15 分钟超时内完成。
3. **参考生产画像落地建议（`64 核` 云 PG 17、`~1,000` 租户 Schema、`<= 1024` 维向量）**：
   - **业务形态**：约 1,000 个租户 Schema（绝大部分休眠且 `<= 10` 个 bank），少数大租户拥有几百至 ~1,000 个需要建局部向量索引的中等 bank（`10k–400k` 行）以及极少数巨型 bank（`>= 500k` 行）；云数据库自带物理快照 / PITR，并已安装 `public.schemas_with_pending_work()`。
   - **为何单台 64 核云 PG 17 可稳健承载（~3 万张基础表，大多为冷表）**：未访问的冷 Schema 不占 `relcache` 和 `shared_buffers`；云物理备份绕开了 `pg_dump` 表锁上限；向量维度 `<= 1024` 使 400k 行的中等 bank 单局部 HNSW 索引保持在 1 GB 以内，不触发多段 `.1/.2` 文件膨胀。
   - **为何 `#67`（`pool_max_banks = 200`）与现有 `auto` Promotion（`500k`）应当并存**：
     - 95%+ 的小租户（`<= 10` bank）停留在原生 `pool 0`，**新增 0 张表**；每个 1,000-bank 大租户拆为 5 个池仅多 40 张表（相对 3 万张基础表仅增 ~1–3%），即可将单表局部索引压低 5 倍，避开 64 核 PG 17 下的高并发 `LWLock:LockManager` 风险与 `#3485` 锁表红线。
     - 现有的 `500k` 大象在线 Promotion 保持正交，继续负责隔离极少数巨型 bank 对共享 GIN/B-tree/`autovacuum` 和 `pg_stats`/BM25 统计的吵闹邻居干扰。
   - **配套配置与演进清单**：
     - **应用与扩展侧**：`HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000`、`EXT_PG_BANK_SHARDING_MODE=auto`、`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS=500000`、`EXT_PG_BANK_SHARDING_POOL_MAX_BANKS=200`（`#67` 落地后），并优先落实 [#76](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/76) 为 `PromotionWorker` 增加集群选主锁与 `pg_stat_user_tables` 粗筛，避免多副本每分钟唤醒冷租户 `relcache`。
     - **云 PG 17 参数组建议值与原理解析**：

| 参数 / 运维项 | PG 默认值 | 建议值 | 配置原因与底层机制 |
| :--- | :--- | :--- | :--- |
| `max_locks_per_transaction` | `64` | **`256`** *(大版本升级前核对 `mlpt × max_connections >> 总表数`)* | 静态参数（需重启生效）。以极低内存代价（约 10–50 MB）将共享 `LOCK`/`PROCLOCK` 表扩容 4 倍，应对多租户并发；同时防止原地大版本升级（`pg_upgrade` 内部执行 `pg_dump --schema-only` 单事务锁全库 ~3 万张表）报 `out of shared memory`。*（注：3 万表 / 12 万 `pg_class` 对象升级需要几到十几分钟维护窗口，是元数据重放本身的线性耗时，与 `max_locks_per_transaction` 无关。）* |
| `maintenance_work_mem` | `64MB` | **`2GB–4GB`** | `pgvector` 构建 HNSW 索引依赖该内存，超限溢写磁盘会导致建索引暴慢 10–50 倍。50 万行 1024 维仅原始向量就占 ~2.0 GB，加图边约需 **2.5–3.0 GB**；设为 `4GB` 可确保在线 Promote 建 HNSW 全程在内存中完成，不触发 15 分钟超时。 |
| `autovacuum_work_mem` | `-1` *(继承 `maintenance_work_mem`)* | **`128MB–256MB`** | **必须与 `maintenance_work_mem` 成对配置**：默认 `-1` 会让每个后台 autovacuum 进程继承 `4GB` 上限（8 个 worker 峰值可达 32 GB），显式封顶可防止后台并发清理突发吃干内存。 |
| `autovacuum_max_workers` | `3` | **`6–8`** | 3 万张表规模下，避免 2–3 张大 `memory_units` 表做长耗时清理（如 Promote `cleanup()` 或大批量删除后）占满默认 3 个槽位，导致高频更新的队列表（`async_operations`、`graph_maintenance_queue`、`banks`）被饿死膨胀。 |
| `max_files_per_process` | `1000` | **`2048`** *(若云参数组允许；默认 `1000` 在 `pool_max_banks=200` 下亦安全)* | 为单连接跨多个活跃租户 Schema 访问提供额外 VFD 缓存余量，避免触发 VFD LRU 击穿。 |
| 监控 / exporter | 开启单表采集 | **关闭单表级采集** | 避免每 15–60 秒全量扫描 3 万+ `pg_stat_user_tables` / 10 万+ `pg_stat_user_indexes` 引发采集超时与 Prometheus 时序基数爆炸。 |

     - **横向分库线**：当单实例总租户 Schema 逼近 ~2,000–3,000（系统目录与发版迁移窗口变重）或活跃向量热工作集接近单机 RAM/IOPS 时，再按 Tenant-Cell 水平拆库。
4. **通用调优与本地压测注意事项**：
   - **`pool_max_banks` 弹性调整**：若未来引入 1536/3072 维大向量导致单个中等 bank 局部 HNSW 超 1 GB，或出现极高频纯 DB 写入，可下调至 **`100`**；若大租户由数万个不建索引的小 bank 组成，可配合 `max_locks_per_transaction >= 256` 放宽至 **`500`** 以压低 `8 × 池数` 的表数量。
   - **macOS 本地压测**：务必先执行 `ulimit -n 8192` 或使用 Docker（`--ulimit nofile=65536:65536`），避免提前撞上 macOS 默认 `nofile = 256`（~75 banks）断崖与 8.4× APFS `open()` 放大效应。
   - **实施顺序**：先落地改动小、收益立竿见影的 [#76](https://github.com/Sanderhoff-alt/oh-my-hindsight/issues/76)，再在大租户中等 bank 规模逼近 >200–500 前推进 `#67`（优先配合上游 [vectorize-io/hindsight#7072](https://github.com/vectorize-io/hindsight/issues/7072) 的表名感知 `vector_index_health` 钩子）。
