# `pg-bank-sharding` 用户与接入使用指南

[English](USAGE.md) | [部署与运维指南](DEPLOYMENT.zh-CN.md) | [设计文档](DESIGN.zh-CN.md)

面向应用接入方、SDK 使用者及 Control Plane Web UI 用户的说明文档，说明后端启用 `pg-bank-sharding` 后对 API 调用、行为语义与网页端使用的实际影响。

## 1. 核心结论

- **对 API、SDK 和网页端完全透明**：`pg-bank-sharding` 工作在后端存储路由层（`has_ui = False`），**不新增任何 HTTP 接口**，**不需要改任何客户端代码或 SDK**，也**不增加任何前端配置步骤**。
- **存量 Bank 零影响**：开启扩展前已经存在的 Bank 会保持留在共享表（`backend = 'shared'`），无需迁移也不停服。
- **新建 Bank 自动物理隔离**：在显式 `all_new`（或 `allowlist` 命中的租户）策略下，新创建的 Bank 会自动获得专属的 `<prefix>_*` PostgreSQL 表和独立整表向量索引。

## 2. 后端 HTTP API 与 SDK 使用表现

所有原生 `/v1/default/banks/{bank_id}/*` 接口（创建/删除 Bank、`retain`、`recall`、`reflect`、文档管理、`mental-models`、`operations`、`webhooks`、`export`/`import` 以及 MCP 工具）的请求格式和响应完全不变：

- **同一租户内混查（`GET /v1/default/banks`）**：原生共享池（`pool 0`）、滚动共享池（`pool_NNNN`）与独立分片（`bank_<hex>`）Bank 会无缝合并在同一份列表里，统计数与写入时间均准确无误。
- **删除 Bank 清理行为**：删除 `sharded` Bank 会直接 `DROP TABLE ... CASCADE` 销毁 8 张独立表；删除 `pooled` Bank 仅删除该 Bank 自身行与局部向量索引、不影响同池其他 Bank，并在已封口池清空最后一个 live/清理中 Bank 后自动回收该池表（原生 `pool 0` 永不删除）。
- **Bank 别名（`bank_aliases`）与关联知识库（`reflect`）**：由于控制面表与 `kb_*` 表依然在租户 Schema 内统一保存，全部功能照常使用。
- **监控标签差异**：启用后，独立分片 Bank 指标带有 `memories_backend="pg_bank_sharding:sharded"`，滚动共享池 Bank 带有 `memories_backend="pg_bank_sharding:pooled"`，原生共享 Bank 带有 `memories_backend="postgres"`。

### 使用时需要注意的 2 个边界

1. **删除 Bank 后用同名 `bank_id` 重建**：
   - 各副本直接在活跃 PostgreSQL 连接上查询最新路由，无跨副本缓存滞后窗口；删除任意 Bank（无论原为 `'shared'` 还是 `'sharded'`）后立即用同一 `bank_id` 重建，均会严格按当前分流策略分配。
2. **禁止直接用原生 SQL 改 `bank_id`**：
   - 如有改名需求，必须由运维执行分表感知的重命名命令（`hindsight-admin rename-bank --from <old> --to <new>`），确保路由表和分表行数据同步变更。

## 3. Control Plane Web UI 使用表现

- **无前端功能差异、无额外配置项**：扩展未注入额外 UI 页面或按钮（`has_ui = False`）。
- 网页端的 **Bank 切换、文档上传与列表（Documents）、记忆视图（Memories）、检索（Recall / Reflect）、任务进度（Operations）与统计（Stats）** 在共享与分表 Bank 上表现完全一致。
- 若需命令行备份/迁移（见 [DEPLOYMENT.zh-CN.md](DEPLOYMENT.zh-CN.md#4-升级备份与运维-clihindsight-admin--pg-bank-sharding-admin)），请务必通过包装过的 `hindsight-admin` 运行 `export-bank` / `import-bank`（全库备份请由运维使用 `pg_dump` 或物理快照）。

## 在线提升与故障恢复

默认 `auto` 通过两个正交上限支撑高 Bank 数租户：**宽度上限**（`EXT_PG_BANK_SHARDING_POOL_MAX_BANKS`，默认 `200`，满后封口当前共享池并零拷贝开辟 `pool_NNNN_*`）与**深度上限**（`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS`，默认 `500000`，将 `pool 0` 或 `pool_NNNN` 中的大 Bank 在线提升至专属 `bank_<hex>_*` 分片）。设置 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` 后，活跃 `memory_units` 小于 1 万行使用 B-tree 过滤和精确 top-N 距离排序，1 万至 50 万行在所属池表（`memory_units` 或 `pool_NNNN_memory_units`）上使用局部 HNSW，达到 50 万行后提升至专属表和整表 HNSW。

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

持久化状态为 `preparing → backfilling → catching_up → cutting_over → cleaning_up → idle`；`failed` 保留错误、退避及未完成清理。调度器由存储 initialize/shutdown 生命周期驱动，API 与独立 Worker 都等待已解析 PostgreSQL 和迁移元数据后运行， 所有模式都执行恢复。发布前中断按共享表权威保守回滚，初始失败退避 900 秒；发布后 只能继续正向清理。状态命令展示策略、待执行意图、阶段、错误、退避及预留容量。 临时 CLI 存储不启动阈值扫描，各副本必须使用相同的容量配置。

### 协调与部署契约

开始提升前必须升级并重启**全部 API 和 Worker 节点**；仅靠直查路由无法阻止旧版本进程。 数据、路由、迁移 URL 必须解析为同一普通 PostgreSQL 端点和数据库；保守接受等价 普通 DSN，独立路由库仍支持静态分流但不支持在线提升。会话租约要求直连或具有 会话亲和性的 PostgreSQL；仅事务池及模糊代理/别名发现不属于此部署契约。

逻辑操作在选路前持有共享 Bank 租约，覆盖全部连接、事务、已 join 的并行分支和 最终缓冲统计刷新。直接调用存储且处于事务时，另取得真实事务级共享 advisory 锁， 直到最外层 commit/rollback 才释放。新操作取得保护后直接读取已提交路由，不信任检出连接 memo。流迭代器在耗尽、关闭或取消前持有租约，只在迭代步骤 内安装 ContextVar；直接实体缓冲在 flush/discard 前保留租约。拒绝已经打开的 REPEATABLE READ/SERIALIZABLE 快照选路，使用原生 READ COMMITTED 并在新事务重试。

删除、重命名按 ownership、排序后的排他 Bank fence、核心行锁的顺序执行。 完整删除先清除迁移产物再允许重建，重命名要求两个名字均无未完成迁移。 普通分片维护使用同一 ownership 命名空间。长请求或读者会延后切换，不会被强杀； 排他锁获取和发布事务各有 5 秒预算，仅影响该 Bank。

CDC 待处理键、原子切换及可恢复清理的完整协议见 [设计文档](DESIGN.zh-CN.md#在线提升与故障恢复)。
