# `pg-bank-sharding` 部署与运维指南

[English](DEPLOYMENT.md) | [设计文档](DESIGN.zh-CN.md) | [使用指南](USAGE.zh-CN.md)

面向服务部署与 SRE/DBA 运维人员的操作手册，覆盖 `pg-bank-sharding` 在 **oh-my-hindsight** 中的启用配置、进程编排、数据库迁移与维护 CLI、备份恢复规范，以及安全下线流程。

## 1. 部署前提与存储影响边界

- **数据库要求**：仅支持启用了 `pgvector`（或 Hindsight 支持的 PostgreSQL 向量/全文检索扩展，如 `vchord`、`pgvectorscale`、`scann` / AlloyDB ScaNN）的 PostgreSQL，**不支持** Oracle。
- **不侵入上游代码**：扩展通过 `omh-bootstrap` 将 `MemoriesExtension` 绑定为 `pg_bank_sharding:ShardedPostgresMemories`（`id = "pg_bank_sharding"`），`upstream/hindsight/` 保持零修改。
- **租户 Schema 内的分表范围**：
  - 仅 8 张高频数据面表（`STORE_TABLES`：`documents`、`chunks`、`memory_units`、`invalidated_memory_units`、`entities`、`unit_entities`、`entity_cooccurrences`、`memory_links`）会在新建分片 Bank 时按 `<table_prefix>_*`（`bank_<8_hex>_*`）拆成每 Bank 独立表。
  - 其余 21 张控制面、事务队列、知识库与附件表（`banks`、`bank_aliases`、`bank_stats_cache`、`directives`、`webhooks`、`mental_models`、`mental_model_history`、`knowledge_pages`、`observation_history`、`attachments`、`async_operations`、`graph_maintenance_queue`、`entity_maintenance_queue`、`audit_log`、`llm_requests`、`kb_*`、`file_storage`）继续留在原租户 Schema 共享。
  - 路由元数据集中存放在 `_omh_pg_bank_sharding.bank_storage_routes`（迁移版本记录在 `_omh_pg_bank_sharding.alembic_version_ext_pg_bank_sharding`）。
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
| `EXT_PG_BANK_SHARDING_MODE` | `all_new` | 仅控制**新建** Bank 的分流策略：`all_new`（所有新建 Bank 全部分表）、`none`（新建也留在共享表）、`allowlist`（仅白名单租户的新建 Bank 分表）。修改该配置**不会**迁移存量 Bank。 |
| `EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST` | `""` | `allowlist` 模式下逗号分隔的租户 PostgreSQL Schema 列表（例如 `tenant_acme,tenant_beta`）。 |
| `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS` | `0.0` | 可选进程内 `(tenant_schema, bank_id)` 路由缓存 TTL（秒）；默认 `0.0` 关闭跨请求缓存，直接复用活跃异步连接点查并在单次连接检出周期内去重（仅跨地域高 RTT 链路按需设为 `> 0`）。 |
| `EXT_PG_BANK_SHARDING_DATABASE_URL` | 未配置（复用主库） | 可选：将 `_omh_pg_bank_sharding.bank_storage_routes` 放到单独指定的 PostgreSQL 实例/库中。 |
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
   - 默认 `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS=0.0` 下，路由直接在当前异步连接上查询（单次连接检出内去重），**不存在跨副本缓存滞后窗口**，删除后的 `'shared'` 或 `'sharded'` `bank_id` 均可按当前分片策略立即重建复用。
   - 若因高 RTT 链路显式开启了 `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS > 0`：已提交的 `'shared'` Bank 删除重建仍会保持 `'shared'`（防脑裂），且删除 `'sharded'` Bank 后如需复用原 `bank_id` 建议等待超过 TTL 窗口。

## 4. 升级、备份与运维 CLI（`hindsight-admin` / `pg-bank-sharding-admin`）

**重要**：所有涉及扩展感知的运维命令**必须**启用 `OMH_ENABLED_EXTENSIONS=pg_bank_sharding` 并经由 `/app/omh-bin/hindsight-admin`（或 `omh-bootstrap hindsight-admin` / `pg-bank-sharding-admin`）执行；直接跑未经过 bootstrap 的原生 `hindsight-admin` 会退回 `PostgresMemories`，导致 `export-bank` 导出空归档、`repair-bank` 在共享表建多余局部索引等错误。

| 运维场景 | 使用命令 | 行为说明 |
| --- | --- | --- |
| **数据库迁移与全部分表结构增量同步** | `hindsight-admin run-db-migration` *（等价于 `pg-bank-sharding-admin migrate [--schema <schema>] [--embedding-dimension <dim>] [--skip-extension-reconcile]`）* | 先跑核心 Alembic，再迁移 `_omh_pg_bank_sharding`，校准向量维度与 `mental_models` 索引，最后用模板差分把新增列（含生成列）、检查约束与非单 Bank 索引（`CONCURRENTLY`）补齐到所有 `<prefix>_*` 分表。 |
| **重命名共享或分表 Bank** | `hindsight-admin rename-bank --from <old> --to <new> [--schema <schema>] [--dry-run]` | 同步更新核心表、`<prefix>_*` 分表行内 `bank_id` 以及 `_omh_pg_bank_sharding.bank_storage_routes`，支持 `--dry-run` 预演。 |
| **在线切换 Embedding 模型（`reembed`）** | `hindsight-admin reembed --schema <schema> \| --all-schemas [--finish] [--batch-size 256] [--concurrency 4] [--sleep 0.0]` | 对核心表及每张 `<prefix>_memory_units` 分表并发执行 `embedding_next` 回填、建索引、加锁切换；确认所有 API/Worker 实例都切换完毕后再带 `--finish` 执行收尾。 |
| **补建延迟触发的分表向量索引** | `pg-bank-sharding-admin repair-vector-indexes [--schema <schema>]` | 用 `CONCURRENTLY` 为缺失或刚跨越延迟建索引阈值（如 AlloyDB ScaNN `>= 10k` 行）的分表补建向量索引。 |
| **单 Bank 迁移导出/导入** | `hindsight-admin export-bank ...` / `import-bank ...` | 只要通过 `/app/omh-bin/hindsight-admin` 或 `omh-bootstrap` 运行即可正常支持分表 Bank。 |
| **全库备份与恢复** | **使用 PostgreSQL 原生 `pg_dump` / 物理快照 / PITR** | 在存在分表路由的 Schema 上，包装脚本会**主动拦截原生 `hindsight-admin backup` / `restore`**（因为上游仅扫描静态 `BACKUP_TABLES`，会漏掉 `<prefix>_*` 分表和路由表导致数据缺失）。 |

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
