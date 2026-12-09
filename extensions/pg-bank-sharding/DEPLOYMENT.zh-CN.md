# `pg-bank-sharding` 部署与运维指南

[English](DEPLOYMENT.md) | [设计文档](DESIGN.zh-CN.md) | [使用指南](USAGE.zh-CN.md)

面向服务部署与 SRE/DBA 运维人员的操作手册，覆盖 `pg-bank-sharding` 在 **oh-my-hindsight** 中的启用配置、进程编排、数据库迁移与维护 CLI、备份恢复规范，以及安全下线流程。

## 1. 部署前提与存储影响边界

- **数据库要求**：仅支持启用了 `pgvector`（或 Hindsight 支持的 PostgreSQL 向量/全文检索扩展，如 `vchord`、`pgvectorscale`、`scann` / AlloyDB ScaNN）的 PostgreSQL，**不支持** Oracle。
- **不侵入上游代码**：扩展通过 `omh-bootstrap` 将 `MemoriesExtension` 绑定为 `pg_bank_sharding:ShardedPostgresMemories`（`id = "pg_bank_sharding"`），`upstream/hindsight/` 保持零修改。
- **租户 Schema 内的分表范围**：
  - 仅 8 张高频数据面表（`STORE_TABLES`：`documents`、`chunks`、`memory_units`、`invalidated_memory_units`、`entities`、`unit_entities`、`entity_cooccurrences`、`memory_links`）可位于原生 `pool 0`（`memory_units` 等）、滚动共享池（`pool_NNNN_*`，每池上限 `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS` 个 live Bank）或专属独立分片（`bank_<8_hex>_*`）。
  - 其余 21 张控制面、事务队列、知识库与附件表（`banks`、`bank_aliases`、`bank_stats_cache`、`directives`、`webhooks`、`mental_models`、`mental_model_history`、`knowledge_pages`、`observation_history`、`attachments`、`async_operations`、`graph_maintenance_queue`、`entity_maintenance_queue`、`audit_log`、`llm_requests`、`kb_*`、`file_storage`）继续留在原租户 Schema 共享。
  - 路由与共享池元数据集中存放在 `_omh_pg_bank_sharding.bank_storage_routes` 与 `_omh_pg_bank_sharding.storage_buckets`（迁移版本记录在 `_omh_pg_bank_sharding.alembic_version_ext_pg_bank_sharding`）。
- **自定义 `TenantExtension` 注意事项**：若同时使用自定义多租户扩展，务必把 `_omh_*`（含 `_omh_pg_bank_sharding`）视为与 `public`、`pg_*` 同级的保留 Schema 前缀，避免 `list_tenants()` 或全库巡检对扩展元数据库跑核心迁移。

## 2. 环境变量与部署配置

通过 `omh-bootstrap` 激活扩展（`memories` 属于互斥单槽位，不能与其他 `MemoriesExtension` 同时开启；但可与 `voice_memory` 等非互斥扩展并存）：

```bash
OMH_ENABLED_EXTENSIONS=pg_bank_sharding
# 与其他非互斥扩展同时开启：
# OMH_ENABLED_EXTENSIONS=pg_bank_sharding,voice_memory
```

> 不要同时配置 `OMH_ENABLED_EXTENSIONS` 和手动 `HINDSIGHT_API_MEMORIES_EXTENSION`（包括 `.env` 文件中），`omh-bootstrap` 会直接报错拦截冲突覆盖。

### 扩展自有变量

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `auto` | `auto` 采用三层存储模型：原生共享池（`pool 0`）、零拷贝滚动共享池（`pool_NNNN`）与在线提升的专属分片（`bank_<hex>`）；显式 `all_new`、`none`、`allowlist` 保留原有新建 Bank 分流行为，已持久化路由始终优先。 |
| `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS` | `200` | `auto` 模式下单个活跃共享池的 live Bank 上限，达上限后不可逆封口并开辟 `pool_NNNN`。设为 `0` 关闭滚动池化（滚动升级期间保持 `0`，待全部副本升级重启后再启用）。 |
| `EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST` | `""` | `allowlist` 模式下逗号分隔的租户 PostgreSQL Schema 列表（例如 `tenant_acme,tenant_beta`）。 |
| `EXT_PG_BANK_SHARDING_DATABASE_URL` | 未配置（复用主库） | 可选：将 `_omh_pg_bank_sharding.bank_storage_routes` 放到单独指定的 PostgreSQL 实例/库中（仅静态分流；在线提升与滚动池化须同库）。 |
| `EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL` | 未配置 | 可选：执行 `_omh_pg_bank_sharding` 迁移时的高权限/直连 PostgreSQL URL（取值顺序：`EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL` → `EXT_PG_BANK_SHARDING_DATABASE_URL` → `HINDSIGHT_API_MIGRATION_DATABASE_URL` → `HINDSIGHT_API_DATABASE_URL`）。 |

### 推荐配套的 Hindsight 原生参数

- **`HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS`**：建议保持正数阈值（例如 `1000`–`10000`），避免仍留在共享 `memory_units` 上的存量小 Bank 创建大量空局部向量索引。
- **对象存储（`HINDSIGHT_API_FILE_STORAGE_TYPE`）**：若业务伴随较大附件上传，建议配成 S3/GCS/Azure，防止 `file_storage` 的 `BYTEA` 挤占主库空间。
- **跳过扩展启动迁移（`OMH_SKIP_MIGRATIONS=true`）**：发版前若已通过 CI/CD 或独立 Job 执行过 `hindsight-admin run-db-migration`，可设置 `OMH_SKIP_MIGRATIONS=true` 跳过副本启动时的扩展迁移与分表模板同步（如需连同核心 Alembic 启动检查一并跳过，需同时设置 `HINDSIGHT_API_RUN_MIGRATIONS_ON_STARTUP=false`）。

## 3. 进程拓扑与启动顺序

1. **入口包装器（Docker 与裸机）**：
   - Docker 镜像内的 `/app/omh-bin/hindsight-api`、`hindsight-worker`、`hindsight-admin` 已自动接入 `omh-bootstrap`。
   - 裸机部署请通过 `omh-bootstrap hindsight-api` / `omh-bootstrap omh-worker` 启动，确保 `OMH_ENABLED_EXTENSIONS` 生效。
2. **迁移执行顺序（API 与 Worker）**：
   - API 进程内的 `OmhLifecycleBridgeHttpExtension` 会在 `MemoryEngine.initialize()` 阶段执行 `pg_bank_sharding.upgrade:run_migrations_and_sync`（建路由表、校准非默认 `384` 维的空模板 `memory_units` 与 `mental_models` 索引，并对已有 `<prefix>_*` 分表做 `pg_catalog` 模板差分同步）。
   - 独立 `hindsight-worker` 不加载 `HttpExtension`。生产建议先跑预迁移 Job 或先于 Worker 启动 API；若 Worker 在建表前先启动，`RouteStore` 会通过事务安全的 `to_regclass` 探针检测并优雅按 `'shared'` 处理，不会中断事务或崩溃。
3. **多副本路由一致性说明**：
   - 路由始终直接在当前异步连接上查询（单次连接检出内去重），**不存在跨副本缓存滞后窗口**，删除后的 `'shared'` 或 `'sharded'` `bank_id` 均可按当前分片策略立即重建复用。

## 4. 升级、备份与运维 CLI（`hindsight-admin` / `pg-bank-sharding-admin`）

**重要**：所有涉及扩展感知的运维命令**必须**启用 `OMH_ENABLED_EXTENSIONS=pg_bank_sharding` 并经由 `/app/omh-bin/hindsight-admin`（或 `omh-bootstrap hindsight-admin` / `pg-bank-sharding-admin`）执行；直接跑未经过 bootstrap 的原生 `hindsight-admin` 会退回 `PostgresMemories`，导致 `export-bank` 导出空归档、`repair-bank` 在共享表建多余局部索引等错误。

| 运维场景 | 使用命令 | 行为说明 |
| --- | --- | --- |
| **数据库迁移与全部分片/滚动池模板同步** | `hindsight-admin run-db-migration` *（等价于 `pg-bank-sharding-admin migrate [--schema <schema>] [--embedding-dimension <dim>] [--skip-extension-reconcile]`）* | 先跑核心 Alembic，再迁移 `_omh_pg_bank_sharding`，校准向量维度与 `mental_models` 索引，最后用模板差分把新增列（含生成列）、检查约束与非单 Bank 索引（`CONCURRENTLY`）同步到所有独立 `<prefix>_*` 分片以及每个 `active`/`sealed` `pool_NNNN` 池（按池去重，绝不为池建整表向量索引）。 |
| **重命名共享、池化或分表 Bank** | `hindsight-admin rename-bank --from <old> --to <new> [--schema <schema>] [--dry-run]` | 同步更新核心表、`<prefix>_*` 分表/池表行内 `bank_id`、`_omh_pg_bank_sharding.bank_storage_routes` 及局部向量索引（针对 `shared` 与 `pooled`），支持 `--dry-run` 预演。 |
| **在线切换 Embedding 模型（`reembed`）** | `hindsight-admin reembed --schema <schema> \| --all-schemas [--finish] [--batch-size 256] [--concurrency 4] [--sleep 0.0]` | 对核心表、每张 `active`/`sealed` `pool_NNNN_memory_units`（按池成员重建局部向量索引）及每张独立 `bank_*_memory_units` 执行 `embedding_next` 回填、建索引与加锁切换；确认所有 API/Worker 实例切换完毕后再带 `--finish` 收尾。 |
| **主动封口活跃池** | `pg-bank-sharding-admin seal-pool --schema <schema>` | 在 `BUCKET(schema, 'allocator')` 锁下主动封口当前活跃共享池并立即开辟下一个 `pool_NNNN` 桶。 |
| **补建延迟触发的分表向量索引** | `pg-bank-sharding-admin repair-vector-indexes [--schema <schema>]` | 用 `CONCURRENTLY` 为缺失或刚跨越延迟建索引阈值（如 AlloyDB ScaNN `>= 10k` 行）的分表补建向量索引。 |
| **单 Bank 迁移导出/导入** | `hindsight-admin export-bank ...` / `import-bank ...` | 只要通过 `/app/omh-bin/hindsight-admin` 或 `omh-bootstrap` 运行即可正常支持分表与池化 Bank。 |
| **全库备份与恢复** | **使用 PostgreSQL 原生 `pg_dump` / 物理快照 / PITR** | 在存在分片/池化路由或非 dropped `pool_*` 桶的 Schema 上，包装脚本会**主动拦截原生 `hindsight-admin backup` / `restore`**（因为上游仅扫描静态 `BACKUP_TABLES`，会漏掉 `<prefix>_*` 表和路由元数据导致数据缺失）。 |

### Hindsight 上游版本升级检查清单

每次升级 `upstream/hindsight` 基线版本时：
1. 检查核心新增的 `alembic/versions/` 是否对 8 张 `STORE_TABLES` 做了破坏性列改名或历史数据回填（纯新增列/默认值/普通索引会自动由 `pg-bank-sharding-admin migrate` 完成模板差分同步）；
2. 发版前执行 `OMH_ENABLED_EXTENSIONS=pg_bank_sharding hindsight-admin run-db-migration`。

## 5. 安全停用与下线注意事项

与 `voice-memory` 不同，**`pg-bank-sharding` 直接掌管了分表 Bank 记忆数据的物理存放表名（`<prefix>_*`）**，因此**不能**直接把 `pg_bank_sharding` 从 `OMH_ENABLED_EXTENSIONS` 删掉了事：

- 若直接停用扩展，原生 `PostgresMemories` 只会去读写核心共享表（`memory_units` 等）：已分表 Bank 的历史数据会留在 `<prefix>_*` 表里查不到；而且停用期间若继续对这些 Bank 写入，日后重新启用 `pg_bank_sharding` 切回分表路由时还会引发**数据脑裂**。
- **临时暂停分表（日后可能重新恢复）**：请**保持 `pg_bank_sharding` 处于启用状态**，仅将 `EXT_PG_BANK_SHARDING_MODE` 设为 `none`（存量分表继续正常路由，新建 Bank 落共享表），之后随时改回 `all_new` 或 `allowlist` 即可零脑裂恢复。
- **彻底无损停用/回退步骤**：
  1. 在 `SELECT tenant_schema, bank_id, table_prefix FROM _omh_pg_bank_sharding.bank_storage_routes WHERE backend = 'sharded';` 列出所有已分表 Bank；
  2. 在扩展仍开启状态下，逐个执行 `hindsight-admin export-bank --bank <bank_id> --output <path>` 导出归档，随后删除这些分表 Bank（自动 `DROP TABLE` 清理 `<prefix>_*`）；
  3. 从 `OMH_ENABLED_EXTENSIONS` 移除 `pg_bank_sharding` 并重启服务；
  4. 通过 `hindsight-admin import-bank` 将归档重新导回核心共享表；
  5. 确认不再存在任何 `<prefix>_*` 分表后，再清理路由元数据（`DROP SCHEMA _omh_pg_bank_sharding CASCADE;`）。

## 在线提升与故障恢复

默认 `auto` 通过宽度上限（`EXT_PG_BANK_SHARDING_POOL_MAX_BANKS`，默认 `200`，满后封口当前共享池并零拷贝开辟 `pool_NNNN_*`）与深度上限（`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS`，默认 `500000`，将 `pool 0` 或 `pool_NNNN` 中的大 Bank 在线提升至专属 `bank_<hex>_*`）协同治理高 Bank 数与大 Bank。设置 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` 后，活跃 `memory_units` 小于 1 万行使用 B-tree 过滤和精确 top-N 距离排序，1 万至 50 万行在所属池表上使用局部 HNSW，达到 50 万行后提升至专属表和整表 HNSW。

| 配置 | 默认值 | 行为 |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `auto` | 三层滚动池化 + 在线提升；保留显式 `none`、`allowlist`、`all_new` |
| `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS` | `200` | 单个活跃共享池的 live Bank 上限，达上限封口并开辟 `pool_NNNN`；`0` 关闭滚动池化 |
| `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS` | `500000` | 至少间隔 10 分钟的两次限额活跃行采样（覆盖 `pool 0` 与 `pool_NNNN`）；`0` 关闭阈值准入 |
| `EXT_PG_BANK_SHARDING_MAX_CONCURRENT_MIGRATIONS` | `1` | 集群会话 advisory 槽位覆盖手动、自动及恢复的全部重工作 |
| `EXT_PG_BANK_SHARDING_MAX_SHARDED_BANKS` | `2000` | 统一容量上限，计入已发布独立分片 + 预留提升 + 活跃/封口滚动池；手动提升/`seal-pool` 告警后可超限，自动滚动池满时回退准入当前活跃池 |

```sh
pg-bank-sharding-admin promote-bank customer-a --schema public --dry-run
pg-bank-sharding-admin promote-bank customer-a --schema public
pg-bank-sharding-admin sharding-status --schema public
pg-bank-sharding-admin seal-pool --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_shared --schema public
pg-bank-sharding-admin set-bank-policy customer-a auto --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_sharded --schema public
```

Dry-run 展示全部 8 张表的行数和源池关系空间估计，不创建任务或影子表。`pinned_shared` 将 `'shared'` 或 `'pooled'` Bank 固定在当前共享池、阻止自动提升，手动操作前需显式变更策略；`pinned_sharded` 是持久化提升意图，即使阈值为 0 或模式为 `none` 也生效。已发布独立分片不能设置 `pinned_shared`：只支持单向提升，不提供在线降级。退役直接删除分片；确有降级需求时使用离线导出、删除、导入。

持久化状态为 `preparing → backfilling → catching_up → cutting_over → cleaning_up → idle`；`failed` 保留错误、退避及未完成清理。调度器由存储 initialize/shutdown 生命周期驱动，API 与独立 Worker 都等待已解析 PostgreSQL 和迁移元数据后运行，所有模式都执行恢复，并周期清扫已清空的 `sealed`/`dropping` 滚动池完成崩溃可恢复 GC。发布前中断按源池权威保守回滚，初始失败退避 900 秒；发布后只能继续正向清理。`sharding-status` 展示 `routes`、`buckets`（live Bank 数、局部向量索引数、状态、版本）、`capacity_used`、`capacity_breakdown`、`auto_capacity` 与 `pool_max_banks`。临时 CLI 存储不启动阈值扫描，各副本必须使用相同的容量配置。

### 协调与部署契约

启用滚动池化（`EXT_PG_BANK_SHARDING_POOL_MAX_BANKS=200`）或开始提升前，必须先将**全部 API 和 Worker 节点**升级并重启到支持 `'pooled'` 与保护机制的版本（滚动升级期间保持 `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS=0`）；仅靠直查路由无法阻止旧版本进程或防止旧节点将 `'pooled'` 行误路由至原生 `memory_units`。数据、路由、迁移 URL 必须解析为同一普通 PostgreSQL 端点和数据库；保守接受等价普通 DSN，独立路由库仍支持静态分流但不支持在线提升或滚动池化。会话租约要求直连或具有会话亲和性的 PostgreSQL；仅事务池及模糊代理/别名发现不属于此部署契约。

逻辑操作在选路前持有共享 Bank 租约，覆盖全部连接、事务、已 join 的并行分支和 最终缓冲统计刷新。直接调用存储且处于事务时，另取得真实事务级共享 advisory 锁， 直到最外层 commit/rollback 才释放。新操作取得保护后直接读取已提交路由，不信任检出连接 memo。流迭代器在耗尽、关闭或取消前持有租约，只在迭代步骤 内安装 ContextVar；直接实体缓冲在 flush/discard 前保留租约。拒绝已经打开的 REPEATABLE READ/SERIALIZABLE 快照选路，使用原生 READ COMMITTED 并在新事务重试。

删除、重命名按 ownership、排序后的排他 Bank fence、核心行锁的顺序执行。 完整删除先清除迁移产物再允许重建，重命名要求两个名字均无未完成迁移。 普通分片维护使用同一 ownership 命名空间。长请求或读者会延后切换，不会被强杀； 排他锁获取和发布事务各有 5 秒预算，仅影响该 Bank。

### 在线提升的 PostgreSQL 调优

大 Bank（如 `>= 500,000` 行 `memory_units`）完成数据拷贝后，在线提升会在 `15min` 的 `statement_timeout` 内构建专属表的全表向量索引。与 B-tree 外排不同，`pgvector` HNSW 会在内存中构建随机图，受 PostgreSQL 的 `maintenance_work_mem`（默认 `64MB`）约束；一旦图超过上限落盘，随机磁盘 I/O 会导致建索引速度下降一个数量级甚至触发超时。

建议运维/DBA 在启用在线提升的生产 PostgreSQL 实例上核查并配置以下参数：

| PostgreSQL 参数 | 内核默认值 | 建议值 | 原因 |
| --- | --- | --- | --- |
| `maintenance_work_mem` | `64MB` | `1GB`–`4GB`（按实例内存规格调整） | 让 50 万行及以上规模的 HNSW 图全程在内存中构建，避免 15 分钟超时 |
| `autovacuum_work_mem` | `-1`（继承 `maintenance_work_mem`） | `64MB`–`256MB`（显式设置） | 防止 `autovacuum_max_workers` 继承数 GB 的 `maintenance_work_mem` 导致并发内存飙升 |
| 容器 `/dev/shm`（`--shm-size`） | `64MB`（Docker 默认） | `>= 2g`–`4g`（Docker / K8s） | 并行建索引（`max_parallel_maintenance_workers`）需要共享内存段；`64MB` 会报 `No space left on device` |
| `max_parallel_maintenance_workers` | `2` | `2`–`4`（约总核数 1/4–1/2，且 `<= max_parallel_workers`） | 加速 CPU 密集型的并行 HNSW / B-tree 建索引，同时为线上查询留出 CPU 余量 |
| `max_wal_size` | `1GB` | `4GB`–`16GB` | 降低大批量拷贝、建索引和清理删除期间的频繁 Checkpoint 与全页写（FPW）写放大 |
| `work_mem` | `4MB` | `16MB`–`64MB` | 让每批 5,000 行的 `EXCEPT` / 哈希连接 / 排序留在内存中，同时避免高并发连接内存放大失控 |
| `shared_buffers` | `128MB` | 约实例物理内存的 25% | 缓存热数据页，同时将剩余内存留给操作系统 Page Cache 与各连接私有内存 |

提升大 Bank 前可通过以下 SQL 核查当前生效值：

```sql
SHOW maintenance_work_mem;
SHOW autovacuum_work_mem;
SHOW max_parallel_maintenance_workers;
SHOW max_wal_size;
SHOW work_mem;
SHOW shared_buffers;
```

当 `maintenance_work_mem <= 64MB` 时，`Promotion.preflight()` 会打印告警日志提醒调优（不阻断迁移，也不擅自修改数据库内存参数）。

CDC 待处理键、原子切换及可恢复清理的完整协议见 [设计文档](DESIGN.zh-CN.md#在线提升与故障恢复)。
