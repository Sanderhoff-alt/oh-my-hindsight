# 基准测试报告：PG 18.7 500 万行共享表 / 50 万行大 bank 在线迁移（2026-12-07）

[English](2026-12-07-pg18-5m-promotion.md)

## 环境与 PostgreSQL 关键限制

| 参数 | 内核默认值 | 压测配置值 |
|---|---|---|
| 宿主机 / 容器规格 | `--shm-size=64MB`（Docker 默认） | macOS Docker Desktop，8 vCPU，11.7 GB 内存，`--shm-size=4g`，本地 NVMe SSD |
| PostgreSQL 版本 | — | `pgvector/pgvector:pg18`（`PostgreSQL 18.7`） |
| `shared_buffers` | `128MB` | `2GB`（小于 11 GB 共享 `memory_units` 表，真实覆盖磁盘 I/O 场景） |
| `maintenance_work_mem` | `64MB` | `2GB` |
| `autovacuum_work_mem` | `-1`（继承 `maintenance_work_mem`） | `64MB` |
| `work_mem` | `4MB` | `64MB` |
| `max_wal_size` | `1GB`（`checkpoint_completion_target = 0.9`） | `8GB`（`checkpoint_completion_target = 0.9`） |
| `max_parallel_maintenance_workers` | `2` | `4` |
| `synchronous_commit` | `on` | 初始灌数期间为 `off`，正式迁移期间为 `on`（仅在幂等影子表直拷块内使用 `SET LOCAL synchronous_commit = off`） |
| 数据集规模 | — | 共享表 `memory_units` 共 `5,000,100` 行（含 `whale_bank` 3 个原生局部 HNSW 索引共 `11 GB`，384 维向量）；迁出 `whale_bank` 含 `500,000` 行 `memory_units` + `500,000` 行 `unit_entities` + `100,000` 行 `memory_links` + `5,000` 行 `entities` + `1,000` 行 `documents`（合计 `1,106,000` 行） |
| 并发写入负载 | — | 迁移全程持续运行目标 `whale_bank` 混合读写（`INSERT` / `UPDATE` / `DELETE` / `ON DELETE CASCADE`）+ 无关共享 bank `unrelated` 混合读写（共 `5,176` 次操作） |

## 端到端各阶段实测耗时

| 阶段 | 实测耗时 | 关键观察 |
|---|---|---|
| 1. `prepare()` | **`0.39s`** | 现场自动取消阻塞 `public.memory_units` 的普通 `autovacuum`（`pid=122`） |
| 2. `copy`（8 表共 `1,106,000` 行） | **`47.26s`** | 32 MB `ctid` 块级单条 SQL 直拷（`INSERT ... SELECT ... ON CONFLICT DO NOTHING`）+ 可空外键目标父表存在性过滤 + `relfilenode` 重写保护 + `SET LOCAL synchronous_commit = off`（零 PK JSON 往返、零源表 `FOR SHARE` 锁） |
| 3. 非向量二级索引（18 个普通 / GIN 索引） | **`2.77s`** | 影子表数据拷贝完成后一次性批量构建 |
| 4. `vector_index`（50 万行 384 维 HNSW） | **`12.71s`** | 4 核并行非并发 `CREATE INDEX`（独占影子表），完整落入 `2GB` `maintenance_work_mem` 内存构建，随后对 8 张影子表执行 `ANALYZE (SKIP_LOCKED)` |
| 5. `verify`（8 表一致性复核） | **`31.53s`** | Phase 1 目标主键索引查幽灵行 + Phase 2 32 MB 源表 `ctid` 顺序全列 `EXCEPT` 复核 + `relfilenode` 重写保护 + 复核后增量追平 |
| 6. `cutover()` | **`0.05s`** | `FENCE` 锁内 50 毫秒完成原子切流 |
| 7. `cleanup()`（8 表 `ctid` AIMD 清理） | **`42.44s`** | `detach()` 现场自动取消阻塞 `autovacuum`（`pid=130`），通过非事务 `ddl()` 无阻塞删完 3 个原生局部 HNSW 索引（`partial_hnsw_left = 0`），带租户谓词保护的 `ctid` 删除清理 `memory_units` **`20.72s`**、`unit_entities` **`8.79s`**、`memory_links` **`0.71s`**、`entities` **`0.65s`**、`documents` **`1.18s`**（`src_left = 0`） |
| **端到端总耗时** | **`138.11s`**（约 2.3 分钟） | 最终状态：`backend = sharded`，`migration_state = idle`，`triggers = 0`，`partial_hnsw_left = 0` |

## 正确性与并发负载验证

- **`whale_bank` 实时混合写入**：迁移期间并发执行 `616` 次 `INSERT`、`307` 次 `UPDATE`、`305` 次 `DELETE` 与 `309` 次 `ON DELETE CASCADE`。切流后全量核验通过：行数精确匹配（`dst_units = 500,311`、`dst_ue = 500,000`、`dst_links = 100,000`、`src_left = 0`），所有新增/更新均落盘目标分片，所有删除与级联删除在目标分片均无残留，且共享表上的 3 个原生局部 HNSW 索引全部清理完毕。
- **无关共享 bank `unrelated` 影响**：全程完成 `5,176` 次混合 DML，延迟 **`p50 = 1.83ms`**、**`p99 = 72.07ms`**，`promotion_deltas` 账本记录数为 **`0`**（触发器内联 `bank_id` 短路生效）。
