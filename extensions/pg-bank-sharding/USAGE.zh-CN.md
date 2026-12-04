# `pg-bank-sharding` 用户与接入使用指南

[English](USAGE.md) | [部署与运维指南](DEPLOYMENT.zh-CN.md) | [设计文档](DESIGN.zh-CN.md)

面向应用接入方、SDK 使用者及 Control Plane Web UI 用户的说明文档，说明后端启用 `pg-bank-sharding` 后对 API 调用、行为语义与网页端使用的实际影响。

## 1. 核心结论

- **对 API、SDK 和网页端完全透明**：`pg-bank-sharding` 工作在后端存储路由层（`has_ui = False`），**不新增任何 HTTP 接口**，**不需要改任何客户端代码或 SDK**，也**不增加任何前端配置步骤**。
- **存量 Bank 零影响**：开启扩展前已经存在的 Bank 会保持留在共享表（`backend = 'shared'`），无需迁移也不停服。
- **新建 Bank 自动物理隔离**：在显式 `all_new`（或 `allowlist` 命中的租户）策略下，新创建的 Bank 会自动获得专属的 `<prefix>_*` PostgreSQL 表和独立整表向量索引。

## 2. 后端 HTTP API 与 SDK 使用表现

所有原生 `/v1/default/banks/{bank_id}/*` 接口（创建/删除 Bank、`retain`、`recall`、`reflect`、文档管理、`mental-models`、`operations`、`webhooks`、`export`/`import` 以及 MCP 工具）的请求格式和响应完全不变：

- **同一租户内混查（`GET /v1/default/banks`）**：共享表 Bank 与分表 Bank 会正常合并在同一份列表里，统计数与写入时间均准确无误。
- **删除分表 Bank 即刻回收空间**：删除一个分表 Bank 会直接 `DROP TABLE` 销毁它的 8 张独立表，立刻释放磁盘空间，也不会像共享表删数据那样在公用表里留下大量死元组影响其他 Bank。
- **Bank 别名（`bank_aliases`）与关联知识库（`reflect`）**：由于控制面表与 `kb_*` 表依然在租户 Schema 内统一保存，全部功能照常使用。
- **监控标签差异**：启用后，分表 Bank 产生的指标带有 `memories_backend="pg_bank_sharding:sharded"` 标签，存量共享 Bank 则带有 `memories_backend="postgres"` 标签。

### 使用时需要注意的 2 个边界

1. **删除 Bank 后用同名 `bank_id` 重建**：
   - 在默认的 `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS=0.0` 下，各副本直接在活跃 PostgreSQL 连接上查询最新路由，无跨副本缓存滞后窗口；删除任意 Bank（无论原为 `'shared'` 还是 `'sharded'`）后立即用同一 `bank_id` 重建，均会严格按当前分流策略分配。
   - 仅当运维显式开启 `EXT_PG_BANK_SHARDING_ROUTE_CACHE_TTL_SECONDS > 0`（高 RTT 链路可选缓存）时，已删 `'shared'` Bank 同名重建会保留 `'shared'`（防脑裂），已删 `'sharded'` Bank 建议等待超过 TTL 窗口或更换新 `bank_id`。
2. **禁止直接用原生 SQL 改 `bank_id`**：
   - 如有改名需求，必须由运维执行分表感知的重命名命令（`hindsight-admin rename-bank --from <old> --to <new>`），确保路由表和分表行数据同步变更。

## 3. Control Plane Web UI 使用表现

- **无前端功能差异、无额外配置项**：扩展未注入额外 UI 页面或按钮（`has_ui = False`）。
- 网页端的 **Bank 切换、文档上传与列表（Documents）、记忆视图（Memories）、检索（Recall / Reflect）、任务进度（Operations）与统计（Stats）** 在共享与分表 Bank 上表现完全一致。
- 若需命令行备份/迁移（见 [DEPLOYMENT.zh-CN.md](DEPLOYMENT.zh-CN.md#4-升级备份与运维-clihindsight-admin--pg-bank-sharding-admin)），请务必通过包装过的 `hindsight-admin` 运行 `export-bank` / `import-bank`（全库备份请由运维使用 `pg_dump` 或物理快照）。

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

逻辑操作在选路前持有共享 Bank 租约，覆盖全部连接、事务、已 join 的并行分支和 最终缓冲统计刷新。直接调用存储且处于事务时，另取得真实事务级共享 advisory 锁， 直到最外层 commit/rollback 才释放。新操作取得保护后直接读取已提交路由，不信任 检出连接 memo 或进程缓存。流迭代器在耗尽、关闭或取消前持有租约，只在迭代步骤 内安装 ContextVar；直接实体缓冲在 flush/discard 前保留租约。拒绝已经打开的 REPEATABLE READ/SERIALIZABLE 快照选路，使用原生 READ COMMITTED 并在新事务重试。

删除、重命名按 ownership、排序后的排他 Bank fence、核心行锁的顺序执行。 完整删除先清除迁移产物再允许重建，重命名要求两个名字均无未完成迁移。 普通分片维护使用同一 ownership 命名空间。长请求或读者会延后切换，不会被强杀； 排他锁获取和发布事务各有 5 秒预算，仅影响该 Bank。

CDC 待处理键、原子切换及可恢复清理的完整协议见 [设计文档](DESIGN.zh-CN.md#在线提升与故障恢复)。
