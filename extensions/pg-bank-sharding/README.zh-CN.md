# `pg-bank-sharding`

[English](README.md)

面向 **oh-my-hindsight** 的 PostgreSQL 按 Bank 分表扩展。该扩展在同一租户 Schema 内按 Bank 拆分 8 张核心数据面表（`STORE_TABLES`），默认 `auto` 模式让 Bank 从共享表起步，并通过 `MemoriesExtension` 将增长中的大 Bank 在线提升到专属表；仍保留显式静态分流模式。

> **当前状态**：已实现（基于 `PostgresMemories` 子类的按 Bank 分表路由 + `_seams.py` + 运维 CLI + Docker wrapper）。

## 使用方式

通过 `omh-bootstrap` 启用扩展：

```sh
OMH_ENABLED_EXTENSIONS=pg_bank_sharding
EXT_PG_BANK_SHARDING_MODE=auto      # auto | none | all_new | allowlist
```

主要环境变量：
- `EXT_PG_BANK_SHARDING_MODE`：`auto`（默认）、`none`、`all_new` 或 `allowlist`
- `EXT_PG_BANK_SHARDING_TENANT_ALLOWLIST`：`allowlist` 模式下逗号分隔的租户 Schema 列表
- `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS`：可选进程内路由缓存 TTL（秒，默认 `0.0`，即直接复用当前异步连接查库；仅跨地域高 RTT 链路按需设为 `> 0`）
- `EXT_PG_BANK_SHARDING_DATABASE_URL`：可选独立路由元数据数据库 URL

运维 CLI（启用 `pg_bank_sharding` 时 `docker/omh-bin/hindsight-admin` 会自动桥接以下子命令）：
- `pg-bank-sharding-admin migrate`：执行核心迁移、扩展迁移及分表模板增量同步
- `pg-bank-sharding-admin rename-bank --from <old> --to <new>`：重命名共享或分表 Bank 并同步路由表
- `pg-bank-sharding-admin reembed --schema <schema>`：对核心表与各 `<prefix>_memory_units` 分表执行在线 `embedding_next` 重嵌入
- `pg-bank-sharding-admin repair-vector-indexes [--schema <schema>]`：以 `CONCURRENTLY` 补建缺失或刚达阈值的分表向量索引

## 文档

- [部署与运维指南（简体中文）](DEPLOYMENT.zh-CN.md) | [Deployment & Operations Guide (English)](DEPLOYMENT.md)
- [用户与接入使用指南（简体中文）](USAGE.zh-CN.md) | [User & Integration Guide (English)](USAGE.md)
- [设计文档（简体中文）](DESIGN.zh-CN.md) | [Design Document (English)](DESIGN.md)

## 在线提升与故障恢复

默认 `auto` 让小 Bank 从共享表起步。设置原生 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` 后，活跃 `memory_units` 小于 1 万行 时使用 B-tree 过滤和精确 top-N 距离排序，1 万至 50 万行可使用原生局部 HNSW， 达到 50 万行后提升至专属表和整表 HNSW。阈值不计算归档事实或子表边。

| 配置 | 默认值 | 行为 |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `auto` | 共享 Bank 增长后在线提升；保留显式 `none`、`allowlist`、`all_new` |
| `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS` | `500000` | 至少间隔 60 秒的两次限额活跃行采样；`0` 关闭阈值准入 |
| `EXT_PG_BANK_SHARDING_MAX_CONCURRENT_MIGRATIONS` | `1` | 集群会话 advisory 槽位覆盖手动、自动及恢复的全部重工作 |
| `EXT_PG_BANK_SHARDING_MAX_SHARDED_BANKS` | `2000` | 自动熔断统计已发布分片和暂存预留；手动提升可警告后超出 |
| `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS` | `0` | 非零 TTL 在创建任何迁移产物前被拒绝 |

```sh
pg-bank-sharding-admin promote-bank customer-a --schema public --dry-run
pg-bank-sharding-admin promote-bank customer-a --schema public
pg-bank-sharding-admin sharding-status --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_shared --schema public
pg-bank-sharding-admin set-bank-policy customer-a auto --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_sharded --schema public
```

Dry-run 展示全部 8 张表的行数和共享关系空间估计，不创建任务或影子表。 `pinned_shared` 阻止提升，手动操作前需显式变更策略；`pinned_sharded` 是持久化提升 意图，即使阈值为 0 或模式为 `none` 也生效。已发布分片不能设置 `pinned_shared`： 只支持单向提升，不提供在线降级。退役直接删除分片；确有降级需求时使用离线导出、 删除、导入。

持久化状态为 `preparing → backfilling → catching_up → cutting_over → cleaning_up → idle`；`failed` 保留错误、退避及未完成清理。调度器由存储 initialize/shutdown 生命周期驱动，API 与独立 Worker 都等待已解析 PostgreSQL 和迁移元数据后运行， 所有模式都执行恢复。发布前中断按共享表权威保守回滚，初始失败退避 900 秒；发布后 只能继续正向清理。状态命令展示策略、待执行意图、阶段、错误、退避及预留容量。 临时 CLI 存储不启动阈值扫描，各副本必须使用相同的容量配置。

### 协调与部署契约

开始提升前必须升级并重启**全部 API 和 Worker 节点**；TTL 0 无法阻止旧版本进程。 数据、路由、迁移 URL 必须解析为同一普通 PostgreSQL 端点和数据库；保守接受等价 普通 DSN，独立路由库仍支持静态分流但不支持在线提升。会话租约要求直连或具有 会话亲和性的 PostgreSQL；仅事务池及模糊代理/别名发现不属于此部署契约。

详见 [部署契约](DEPLOYMENT.zh-CN.md) 和 [协调/CDC 设计](DESIGN.zh-CN.md)。
