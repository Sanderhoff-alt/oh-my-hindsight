# `pg-bank-sharding` 设计文档

[English](DESIGN.md)

## 1. 背景与动机

在 Hindsight 默认的 PostgreSQL 架构中，多租户通过 **PostgreSQL Schema**（`TenantContext(schema_name=...)`）隔离不同租户，而同一个租户 Schema 下的所有 Bank 共用同一套 **29 张持久化业务/缓存表**，表内靠 `bank_id` 字段做逻辑隔离（另有 Schema 级的 `alembic_version` 用于记录迁移版本，本身即属于租户 Schema 粒度而非 Bank 粒度）。

### 1.1 同租户多 Bank 共享表清单（29 张表）

核心持久化表清单由 `hindsight_api/admin/cli.py` 的 `BACKUP_TABLES` 与 `bank_stats_cache` 共同构成：

| 分类 | 表名清单 | 数量 | Bank 隔离方式 |
| :--- | :--- | :---: | :--- |
| **核心记忆、文档与知识图谱（`STORE_TABLES`）** | `documents`、`chunks`、`memory_units`、`invalidated_memory_units`、`entities`、`unit_entities`、`entity_cooccurrences`、`memory_links` | 8 | 直接带 `bank_id` 列（其中 `unit_entities`、`entity_cooccurrences` 通过 `memory_units` / `entities` 外键级联归属） |
| **知识库专用（Knowledge Banks）** | `kb_documents`、`kb_passages`、`kb_passage_vectors`、`kb_staged_passages`、`kb_staged_passage_vectors` | 5 | `bank_id` 联合主键 |
| **二进制文件存储** | `file_storage` | 1 | `storage_key` 主键 + `data BYTEA`（启用 S3/GCS/Azure `FileStorage` 后为空表） |
| **Bank 控制面与路由配置** | `banks`、`bank_aliases`、`bank_stats_cache`、`directives`、`webhooks` | 5 | `bank_id` 列（`webhooks.bank_id` 可空，空值表示租户/全局级） |
| **精炼汇总与附件元数据** | `mental_models`、`mental_model_history`、`knowledge_pages`、`observation_history`、`attachments` | 5 | `bank_id` 列 |
| **强事务队列与运行日志** | `async_operations`、`graph_maintenance_queue`、`entity_maintenance_queue`、`audit_log`、`llm_requests` | 5 | `bank_id` 列（`audit_log` / `llm_requests` 的 `bank_id` 可空） |

### 1.2 为什么 `MemoriesExtension` 只接管 8 张表、其余 21 张表的归属与原因

Hindsight 没有把 29 张表打包交给单一扩展点，而是按照 **“重检索数据面卸载，控制面与事务状态留库”** 的原则拆成了 3 条正交存储线：

1. **8 张 `STORE_TABLES` → `MemoriesExtension`**：这 8 张表承载了随记忆数量线性/超线性膨胀的绝大部分数据，并直接支撑语义向量、BM25、图扩展、时序 4 路召回计算。`MemoriesExtension`（`hindsight_api/engine/memories/base.py`）将它们从原始 SQL 背后抽离出来，允许在不改动上层引擎的前提下替换存储布局或引擎。
2. **5 张 `kb_*` 表 → `KnowledgeStore`（`HINDSIGHT_API_KB_STORE_EXTENSION`）**：知识库类型 Bank 有独立的文档/段落/多向量写入与检索生命周期，由单独的 `KnowledgeStore`（`hindsight_api/knowledge/store.py`）接管。
3. **1 张 `file_storage` 表 → `FileStorage`**：原始附件二进制由独立的 `FileStorage` 抽象接管（支持 PG / S3 / GCS / Azure）。
4. **其余 15 张表 → 留在 PostgreSQL**：
   - **控制面锚点（`banks`、`bank_aliases`、`bank_stats_cache`、`directives`、`webhooks`）**：`banks` 是鉴权校验、异步任务、审计与删除级联的权威锚点表，且单 Bank 数据量极小；
   - **精炼状态与元数据（`mental_models`、`mental_model_history`、`knowledge_pages`、`observation_history`、`attachments`）**：属于归纳摘要或元数据指针，体量远小于底层 `memory_units` 与 `memory_links`；
   - **强事务队列与可过期日志（`async_operations`、`graph_maintenance_queue`、`entity_maintenance_queue`、`audit_log`、`llm_requests`）**：Worker 任务抢占高度依赖 PG 行锁与事务队列语义，而审计/请求日志受保留期清理策略控制。

如果强行让 `MemoriesExtension` 接管这 15 张表，任何分表或外部存储扩展都必须重新实现任务调度队列、配置路由、Webhook 与审计事务，既违背职责单一原则，也大幅抬高扩展复杂度。

### 1.3 同租户共享表的扩展性瓶颈

当单租户内 `Bank 数量 × 每 Bank 记忆数` 增长到一定规模时，所有 Bank 挤在同一套 8 张 `STORE_TABLES` 中会遇到 PostgreSQL 的结构性性能瓶颈（部分问题在上游已有明确记录）：
- **局部向量索引与查询规划开销**：每个 Bank 会在共享 `memory_units` 上建 3 个局部向量索引（`world` / `experience` / `observation`），数千个 Bank 时会迅速消耗锁表资源并拖慢查询规划（`#3485`、`#4615`）。
- **`HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` 的价值与局限（及推荐保留的原因）**：内核提供了 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` 阈值，让行数较少的小 Bank 不建局部向量索引，退化走 `(bank_id, fact_type)` B-tree + 排序。这对**留在共享表里的存量长尾小 Bank** 非常有价值，能够显著压低锁表和查询规划开销——因此**即使启用了 `pg-bank-sharding`，生产环境仍强烈建议保持开启正数阈值的 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS`，以保障存量 Bank 的性能**（新分表 Bank 通过 `plan_bank_vector_indexes` 与 `create_bank_vector_indexes` 钩子自动跳过共享表局部向量索引，不受影响）。但它本身无法彻底解决扩展包要处理的问题：
  - 当超过阈值的大 Bank 本身达到数千个时，共享 `memory_units` 表上依然会堆积成千上万个局部向量索引；
  - 它无法缓解共享 B-tree / GIN（全文 `search_vector`、实体三元组）索引膨胀、冷热 Bank 挤占 Page Cache、整表级 `VACUUM` / `ANALYZE` 代价以及删除大 Bank 产生大量死元组的问题。
- **共享索引膨胀与 Vacuum 粒度过粗**：B-tree / GIN 索引与 `autovacuum` 均作用于整张共享大表（`memory_units`、`memory_links`、`entities`、`documents`、`chunks`），冷热 Bank 互相挤占缓存，删除大 Bank 会产生大量死元组。
- **为什么不能直接用 `TenantExtension` 按 Bank 拆 Schema**：按 Bank 拆独立租户 Schema 会破坏同租户下的跨 Bank 能力（`list_banks`、`bank_aliases`、`reflect` 联动 `knowledge_banks`），还会导致 29 张表的 Alembic 迁移倍增，并在数千 Schema 时触发后台轮询性能退化（`#5407`）。

`pg-bank-sharding` 的目标是在**保持 `upstream/hindsight/` 只读不改、且不引入第二套外部向量/图数据库**的前提下，在同租户 Schema 内按 Bank 拆分核心数据面表。

## 2. 目标与非目标

### 目标
1. **PG 同 Schema 内按 Bank 拆分数据面**：将 8 张核心记忆与图谱表（`STORE_TABLES`：`documents`、`chunks`、`memory_units`、`invalidated_memory_units`、`entities`、`unit_entities`、`entity_cooccurrences`、`memory_links`）按 Bank 拆分为独立的 `<prefix>_*` 分表，且仍位于该租户对应的 Schema 中。
2. **控制面表保持统一不动**：其余 21 张表（`banks`、`bank_aliases`、`bank_stats_cache`、`directives`、`webhooks`、`mental_models`、`mental_model_history`、`knowledge_pages`、`observation_history`、`attachments`、`async_operations`、`graph_maintenance_queue`、`entity_maintenance_queue`、`audit_log`、`llm_requests`、`kb_*`、`file_storage`）继续留在原租户 Schema 的共享表中，保证 `list_banks`、`reflect`、Worker 队列与内核迁移无缝运行。
3. **存量不动、增量分流**：存量 Bank 继续留在原共享表（`backend = 'shared'`），不做在线搬迁；仅对新创建的 Bank 或新接入客户分流到独立分表（`backend = 'sharded'`）。
4. **严格遵守非侵入原则**：不修改 `upstream/hindsight/` 任何源码，完全通过 `oh-my-hindsight` 扩展包与 `MemoriesExtension` 契约实现。

### 非目标
- v1 不包含针对存量大 Bank 的在线不停服搬迁与热切流（Backfill + Cutover）。
- 不接管 `kb_*`（`KnowledgeStore`）与 `file_storage`（`FileStorage`），这两部分沿用各自独立的扩展抽象。
- v1 不做跨库或跨节点分库，分表均位于租户所在的 PostgreSQL Schema 内。

## 3. 总体架构

`pg-bank-sharding` 通过 `ExtensionPackageManifest`（`id = "pg_bank_sharding"`）注册继承自上游 `PostgresMemories` 的混合路由实现 `ShardedPostgresMemories`。

```mermaid
flowchart TD
    Req["API / Worker SQL 操作 (tenant_schema, bank_id, conn)"] --> Store["ShardedPostgresMemories(PostgresMemories)"]
    Store --> RouteDB[("_omh_pg_bank_sharding.bank_storage_routes")]
    RouteDB -->|"backend = 'shared' (存量 Bank)"| Shared["shard_prefix_scope(None) -> {tenant_schema}.memory_units 等原表"]
    RouteDB -->|"backend = 'sharded' (新分流 Bank)"| Sharded["shard_prefix_scope(prefix) -> {tenant_schema}.{prefix}_* 分表"]
    Req --> Control["控制面读写 -> {tenant_schema}.banks / async_operations / mental_models"]
```

### 混合路由的关键契约
- **直接继承 `PostgresMemories`（`store_owned = False`，`store_owned_for(bank_id) -> False`）**：
  - 由于 `isinstance(get_memories(), PostgresMemories)` 为 `True`，`sql_memories()` 直接返回同一个 `ShardedPostgresMemories` 实例，Hindsight 全程复用原生 PostgreSQL SQL 链路（含 `orchestrator.py` 流式与增量 `delta retain`、多模态附件、Mental Models 与 Knowledge Pages、4 路召回、合并、治理及导入导出），并保留 `mental_models` 的全文与向量索引。
- **集中隔离运行时接缝模块（`_seams.py`）**：
  - 通过 `ContextVar`（`shard_prefix_scope` / `shard_route_scope`）在当前协程调用内动态将 `STORE_TABLES` 解析为 `{schema}.<table>`（共享）或 `{schema}."<prefix>_<table>"`（分表），控制面 21 张表原样不变。
  - 在 `create_bank_vector_indexes` 与 `plan_bank_vector_indexes` 中自动跳过 `'sharded'` Bank 在共享 `memory_units` 上的局部向量索引，同时保留 `'shared'` Bank 对 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS` 的遵循。

### 架构选型探讨：应用层扩展分表 vs 外挂分库分表 DB Proxy
从第一性原理出发，在 PostgreSQL 前外套一层通用 SQL 改写式分库分表 Proxy 并不适合 Hindsight 的负载特征与 `oh-my-hindsight` 的非侵入原则：
1. **双向耦合困境**：使用 Proxy 时，要么 Proxy 必须深度耦合 Hindsight 专属语义（`LIKE` 动态建表、组内级联外键、`pg_catalog` 模板增量同步、`embedding_next` 在线重嵌入与触发器守卫），沦为用另一套中间件重写的半个引擎；要么就必须反过来修改 Hindsight 的建表 DDL 与查询去适配 Proxy 的固定分桶语法——不仅直接违背“不修改 `upstream/hindsight/` 内核”的约束，也丧失了 `DROP TABLE` 物理回收与存量免迁移平滑共存的能力。
2. **对 PG 原生扩展与复杂 SQL 脆弱**：四路召回和运维大量依赖 `pgvector`/`vchord`/`pg_search`/`pgroonga` 专有操作符、`tsvector` 生成列、`unnest(...)` CTE 批量写、`SET LOCAL` 会话参数、`CONCURRENTLY`、`xmin` 乐观锁以及 `pg_catalog` 自省查询，通用 L7 SQL Proxy 极易在此类语法上解析失败或散射广播退化。
3. **跨节点演进无需引入 SQL 改写 Proxy**：在单机算力上限内，应用层分表实现了零额外网络跳数与零解析损耗的物理隔离；未来真正突破单台 PG 上限时，只需做**租户级 PG Cell 拆分**，或在 `bank_storage_routes` 增加 `node_id`/`shard_dsn` 由扩展维护**应用层直连多池映射**，即可在不引入 SQL Proxy 的前提下水平扩展。

## 4. 路由元信息与防脑裂设计

### 4.1 独立 Schema 管理路由表
遵守 `oh-my-hindsight` 的数据库迁移隔离规范，路由表放在扩展专属 Schema `_omh_pg_bank_sharding` 下，由扩展自管的 Alembic 配置（`version_table="alembic_version_ext_pg_bank_sharding"`）自动创建升级，**禁止建立指向内核 `banks` 表的物理外键**：

```sql
CREATE SCHEMA IF NOT EXISTS _omh_pg_bank_sharding;

CREATE TABLE IF NOT EXISTS _omh_pg_bank_sharding.bank_storage_routes (
    tenant_schema         TEXT NOT NULL,
    bank_id               TEXT NOT NULL,
    backend               TEXT NOT NULL CHECK (backend IN ('shared', 'sharded', 'deleted')),
    table_prefix          TEXT,
    synced_core_revision  TEXT,
    shard_schema_version  INTEGER NOT NULL DEFAULT 0,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_schema, bank_id),
    UNIQUE (tenant_schema, table_prefix)
);
```

*（注：PostgreSQL 的 `UNIQUE` 约束允许存在多个 `NULL` 值，因此 `'shared'` 行的 `table_prefix` 留空互不影响，而同一 `tenant_schema` 下的 `'sharded'` 行则严格保证前缀唯一。Schema 采用下划线系统保留风格 `_omh_` 开头可大幅降低与普通租户 Schema 撞名的风险；若业务允许用户自定义无前缀租户 Schema 名，建议在 `TenantExtension` 中同步将 `_omh_*` 列为保留前缀。）*

### 4.2 持久化归属与协调提升（防脑裂机制）
1. **使用 `(get_current_schema(), bank_id)` 复合键**：Router 通过 `hindsight_api.schema_context.get_current_schema()`（或管理接口显式传入的 `schema`）获取当前租户 Schema，彻底隔离不同租户下的同名 `bank_id`（例如 `default`）。
2. **存量 Bank 兜底规则**：
   - 上线前已存在于 `"<tenant_schema>".banks` 的 Bank，一律视作 `'shared'`（可上线时预登记，也可在运行时查无路由记录但 `banks` 表已存在时现场补记为 `'shared'`）。
   - 显式静态模式决定新建 Bank 归属；默认 `auto` 与持久化 Bank 策略也控制存量共享 Bank 的在线提升，只有协调切换才能发布新路由。
3. **建表先于建 Bank 行与无冲突前缀分配**：
   - Hindsight 在 `create_bank` 和首次 `retain` 懒创建时，都会在写入 `banks` 行**之前**调用 `ensure_bank_storage(bank_id)`。
   - 对 `'sharded'` Bank，`ensure_bank_storage(bank_id)` 在内部小循环中完成前缀分配，**不需要上层重试 `create_bank`**：
     1. 随机生成 `candidate = f"bank_{secrets.token_hex(4)}"`，执行 `INSERT INTO ... VALUES (...) ON CONFLICT DO NOTHING RETURNING table_prefix`；
     2. 若返回 `candidate`，则分配成功，继续建表；
     3. 若返回 `None`，立即查询 `SELECT table_prefix FROM ... WHERE tenant_schema = $1 AND bank_id = $2`：若查到行，说明另一并发请求刚刚为同一个 Bank 写入了路由（直接复用该前缀）；若没查到行，说明是 `UNIQUE (tenant_schema, table_prefix)` 发生随机碰撞，原地 `continue` 换新 `secrets.token_hex(4)` 重插即可。
4. **跨进程路由一致性（API + Worker）**：
   - 见 [第 4.3 节](#43-复用活跃连接异步直查路由与可选高-rtt-缓存) 中默认 `TTL = 0.0` 同连接直查设计。

### 4.3 复用活跃连接异步直查路由

由于 `ShardedPostgresMemories` 直接继承 `PostgresMemories` 且 `store_owned_for(bank_id)` 恒为 `False`，同步入口无需查库：

1. **零跨进程路由缓存**：
   - 彻底消除跨进程缓存滞后窗口、在线提升切流脑裂风险、`psycopg2` 同步查库线程池以及已删 `'shared'` Bank 的同名复用限制。
   - 删除 `'sharded'` Bank 时写入 `backend = 'deleted'` 墓碑（防止并发 Worker 将重建 Bank 误判为历史存量 `'shared'` Bank）；删除 `'shared'` Bank 时同步移除其 `'shared'` 路由行，使后续同名重建直接遵循当前分流策略。
2. **复用活跃 `conn`、单次检出去重与 `to_regclass` 事务安全探针**：
   - 每次异步 `PostgresMemories` 调用直接复用调用方传入的活跃 `DatabaseConnection` 执行主键点查（不额外占用连接池连接），并在该连接检出周期与嵌套同 Bank 调用（`shard_route_scope`）内 $O(1)$ 复用结果（`list_bank_rows` / `bank_page_rows` / `bank_fact_counts` 采用 `ANY($2)` 批量查询）。
   - 在 `_omh_pg_bank_sharding.bank_storage_routes` 尚未确认建好前（例如独立 Worker 早于 API 迁移启动），`RouteStore` 先执行 `SELECT to_regclass('_omh_pg_bank_sharding.bank_storage_routes') IS NOT NULL`，避免在外层未提交事务内触发 `UndefinedTableError` 污染事务。

## 5. 单 Bank 8 张分表的生命周期（`<prefix>_*`）

### 5.1 表名命名规范与 Bank 关联方式

PostgreSQL 标识符（表名、索引名、约束名）上限为 **63 字节**，且用户传入的 `bank_id` 可能较长、包含特殊字符，甚至后续被 `hindsight-admin rename-bank` 改名。

1. **前缀生成规则（`table_prefix`）**：
   - 当新建 Bank 被分配为 `'sharded'` 时，通过 `f"bank_{secrets.token_hex(4)}"` 生成不可变的 **13 字符** 前缀 `bank_<8_hex>`（如 `bank_3f8a9c12`），并依靠 `UNIQUE (tenant_schema, table_prefix)` 保证同 Schema 绝对唯一。
   - 该 Bank 的 8 张表统一使用这个前缀：
     - `bank_<8_hex>_documents`（23 字符）
     - `bank_<8_hex>_chunks`（20 字符）
     - `bank_<8_hex>_memory_units`（26 字符）
     - `bank_<8_hex>_invalidated_memory_units`（38 字符，最长表名）
     - `bank_<8_hex>_entities`（22 字符）
     - `bank_<8_hex>_unit_entities`（27 字符）
     - `bank_<8_hex>_entity_cooccurrences`（34 字符）
     - `bank_<8_hex>_memory_links`（26 字符）
   - 内核 `STORE_TABLES` 中目前最长的索引/外键名是 44 字符（`fk_entity_cooccurrences_entity_id_1_entities`），直接拼接 `<prefix>_` 后为 `13 + 1 + 44 = 58 <= 63` 字节。**因此所有派生索引与外键名都可直接原样加 `<prefix>_` 前缀，无需额外维护缩写映射表，也不会触发 PG 截断。**

2. **这 8 张表如何与具体的 Bank 关联**：
   - **路由表映射（运行时寻址）**：`_omh_pg_bank_sharding.bank_storage_routes` 中持久化记录 `(tenant_schema, bank_id) -> table_prefix`。运行时 `resolve_table(schema, bank_id, logical_table)` 根据路由记录拿到 `table_prefix`，把逻辑表名解析为 `"<schema>"."<table_prefix>_<logical_table>"`。
   - **行内保留 `bank_id` 列（数据与运维层面）**：8 张分表通过 `LIKE` 克隆原表，因此表内依然保留原生的 `bank_id` 列及主键结构。上层 SQL 中的 `WHERE bank_id = $1` 过滤条件无需修改即可直接命中，同时 DBA 在数据库里直接查看任意一张 `bank_*` 表时，也能从数据行中直接看到它所属的 `bank_id`。

### 5.2 建表与索引（`ensure_bank_storage`）
对 `backend = 'sharded'` 的 Bank，在当前 `"<tenant_schema>"` 下幂等执行：
1. **克隆同 Schema 模板表结构**：利用内核 Alembic 在同一 Schema 下维护的 8 张原版空表作为模板，通过 PostgreSQL `CREATE TABLE IF NOT EXISTS ... (LIKE ...)` 克隆：
   - `documents`、`chunks`、`memory_units`、`invalidated_memory_units`、`entities`、`unit_entities`、`entity_cooccurrences`、`memory_links`。
   - 复制默认值、检查约束、普通索引与生成列（`INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES INCLUDING GENERATED`），将派生索引/约束名全部加上 `<prefix>_` 前缀以防同 Schema 冲突，并过滤掉模板表上可能存在的局部向量索引。
   - **建表并发防重入**：同一新建 `bank_id` 若并发到达两次首次 `retain`，会同时进入 `ensure_bank_storage(bank_id)`；PG 中并发执行相同表名的 `CREATE TABLE IF NOT EXISTS` 可能触发 `pg_type_typname_nsp_index` 主键冲突，因此需按 `(tenant_schema, bank_id)` 加 PG Advisory Lock（如 `pg_advisory_xact_lock`）串行化建表。
2. **补建组内 `ON DELETE CASCADE` 外键**：
   - PG 的 `LIKE` 不会复制外键约束。
   - **禁止建指向 `"<tenant_schema>".banks` 的外键**（否则 `hindsight-admin restore` 执行 `TRUNCATE banks CASCADE` 时会级联清空分表，且 `scripts/check_extension_hygiene.py` 也明令禁止 SQL `REFERENCES` 指向内核表）。
   - **必须补建同组 8 张表之间的级联外键**，确保单删文档/单删记忆与内核行为一致：
     - `<prefix>_chunks` → `<prefix>_documents`
     - `<prefix>_memory_units` → `<prefix>_documents`
     - `<prefix>_unit_entities` → `<prefix>_memory_units` & `<prefix>_entities`
     - `<prefix>_entity_cooccurrences` → `<prefix>_entities`
     - `<prefix>_memory_links` → `<prefix>_memory_units`（`DEFERRABLE INITIALLY DEFERRED`，与内核一致）& `<prefix>_entities`
3. **建立整表级向量索引**：
   - 通过 `hindsight_api._vector_index.configured_vector_extension()` 与 `index_using_clause(...)` 匹配部署配置的 `HINDSIGHT_API_VECTOR_EXTENSION`（`pgvector` / `pgvectorscale` / `vchord`）。由于 `ensure_bank_storage` 时分表还是空表，在建表事务内直接执行 `CREATE INDEX IF NOT EXISTS` 即可瞬时完成（无需 `CONCURRENTLY`；若后端为 `scann`，可按最小行数策略延后建立），且不再需要 `WHERE bank_id = ...` 局部索引谓词。

### 5.3 删表回收（`drop_bank_storage`）
删除 `'sharded'` Bank 时：
1. 按依赖逆序执行 `DROP TABLE IF EXISTS "<schema>"."<prefix>_<table>" CASCADE`，物理空间秒级回收，无死元组和 `VACUUM` 残留压力。
2. 将 `_omh_pg_bank_sharding.bank_storage_routes` 对应记录标记为 `backend = 'deleted'`（置空 `table_prefix` 与 `synced_core_revision`）并清理本地可观测状态。

## 6. SQL 执行层与集中式运行时接缝（`_seams.py`）

内核 `PostgresMemories`（`hindsight_api/engine/memories/postgres.py`）与 `engine/memories/pg/` 统一经由 `hindsight_api.engine.schema.fq_store_table` / `fq_store_table_explicit` 解析 8 张 `STORE_TABLES`：
- `postgres.py` 与 4 个 `pg/` 模块（`recall.py`、`links.py`、`link_expansion.py`、`entity_resolver.py`）在模块顶层导入 `fq_store_table`；
- `DataAccessOps._get_mu_table()`（`engine/db/ops.py`）与 `PostgreSQLOps.bulk_insert_links()`（`engine/db/ops_postgresql.py`）在调用时动态 `from ..schema import fq_store_table`。

在保持 `upstream/hindsight/` 零修改、且不复制任何上游 SQL 代码的前提下，扩展采用 **`PostgresMemories` 子类 + `_seams.py` 集中接缝层** 架构，并在启动时执行 `verify_seam_contracts()` 快速失败契约校验：

1. **`ContextVar` 作用域表名解析（`_seams.py`）**：
   - 当 `_active_shard_prefix` 非空且 `table_name in STORE_TABLES` 时，解析为 `"<schema>"."<prefix>_<table>"`；21 张控制面表原样保持不变。
   - 通过 `pkgutil.iter_modules` 自动遍历并重绑 `postgres` 与全部 `pg.*` 子模块。
2. **`PostgresMemories` 方法自动包装与增量覆写（`memories.py`）**：
   - 自动包装父类带 `bank_id` 的协程方法与异步生成器方法（异步生成器在每次 `__anext__()` 步进周围独立进入/退出 `shard_route_scope`，杜绝跨 `yield` 泄漏）。
   - 提供 `ShardedEntityResolver(EntityResolver)`，按 `(task_id, schema, bank_id, lease_id)` 分桶隔离 `_pending_stats` 与 `_pending_cooccurrences`。
   - 精准覆写 `list_bank_rows`、`bank_page_rows`、`bank_fact_counts`、`count_consolidation_backlog`、`count_consolidation_failed`、`create_bank_vector_indexes`、`capped_memory_counts` 及 `bank_id=None` 跨分表定位方法。
3. **非表名生命周期接缝（`_seams.py`）**：
   - `bm25_term_selection`：将分表查询词频统计表名重定向至 `<prefix>_memory_units`；
   - `vector_index_health.plan_bank_vector_indexes`：对分表 Bank 返回空 `BankIndexPlan`，防止写入巡检与 `repair-bank` 在共享 `memory_units` 上建空局部索引；
   - `MemoryEngine.delete_bank`：在整库删除提交后触发 `drop_bank_storage(bank_id)` 物理 `DROP TABLE` 清理 8 张分表；
   - `MaintenanceLoop._run_reconcile`：为存在未合并记忆的分表 Bank 触发后台异步合并。
4. **上游 [#7072](https://github.com/vectorize-io/hindsight/issues/7072) 合入后的收敛**：
   - 待上游原生开放表名解析与生命周期钩子后，直接移除 `_seams.py` 即可，路由表、分表 DDL 与演进逻辑无需任何改动。

## 7. 表结构滚动升级方案（三段式演进与模板自动 Diff）

扩展自身的元数据表（`_omh_pg_bank_sharding.bank_storage_routes`）与按 Bank 动态生成的 `<prefix>_*` 分表遵循严格的三段式升级顺序（**内核 Alembic → 扩展 Alembic → 分表演进**），并在服务启动钩子（`run_migrations_and_sync`）和运维 CLI（`pg-bank-sharding-admin migrate` / `hindsight-admin run-db-migration`）中保持完全一致：

1. **阶段 1 — 内核 Alembic（`"<tenant_schema>".alembic_version`）**：先将各租户 Schema 下的 8 张共享模板表升级到最新上游 head。`_get_core_alembic_revision()` 按 `ORDER BY version_num` 读取并拼接全部行（单行时值不变，多行时保持确定性），避免混入外部原生分支时锚点抖动。
2. **阶段 2 — 扩展自管 Alembic（`_omh_pg_bank_sharding.alembic_version_ext_pg_bank_sharding`）**：在 `MANIFEST.migration_hook`（`pg_bank_sharding.upgrade:run_migrations_and_sync`，与 `migration_versions` 互斥）中首先调用 `await run_extension_migrations(...)`，复用共享 `_alembic_env` 与 `(0x4F4D48, objid)` Advisory Lock，对主库中的 `_omh_pg_bank_sharding`（或同库高权限 `EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL`）执行迁移，确保路由表新增追踪列（如 `0002_add_shard_schema_version`）在阶段 3 之前就绪。
3. **阶段 3 — 按 Bank 分表演进（线性 `ShardStep` + 模板 Diff）**：
   - 按需对齐空模板表 `memory_units` 的非默认向量维度并保留 `mental_models` 向量索引；
   - 在 `data_conn` 上对每个已建表的 `'sharded'` 路由按固定顺序执行：
     1. **线性定向步骤（`shard_steps.py`）**：严格按 `1..N` 顺序执行 `step.version > route.shard_schema_version` 的 `ShardStep`，每完一步立刻落盘 `shard_schema_version`，支持按 Bank + 按 Step 精确断点续跑；新建（及墓碑复活重建）的 Bank 在分配路由时直接打上 `latest_shard_schema_version()`，永不误跑历史步骤；
     2. **模板元数据 Diff 收口**：若 `steps_applied == 0`、`synced_core_revision == core_revision` 且向量维度一致，直接 $O(1)$ 跳过；否则对比模板表与分表的 `pg_attribute`、`pg_attrdef`、`pg_constraint`、`pg_index`，幂等补齐新增列（含默认值与 `GENERATED` 列）、安全的 `varchar(N) -> text` 拓宽、缺失约束与非向量索引（在 autocommit 连接上执行 `CREATE INDEX CONCURRENTLY IF NOT EXISTS`，跳过 `idx_mu_emb_*`），完成后更新 `synced_core_revision`。
4. **模板 Diff 的明确能力边界（何时必须补 `ShardStep` 或 CLI 迁移）**：
   模板 Diff 本质上是**只增不减的 DDL 结构补齐器**，不覆盖以下 5 类场景：
   - **存量数据回填与列重命名**（`UPDATE` 历史行、`RENAME COLUMN`）；
   - **删列、非 `varchar -> text` 的列类型变更、已有列属性调整**（`DROP COLUMN`、`int -> bigint`、修改已有列 `DEFAULT` / `NOT NULL` / `GENERATED` 表达式；新增「`NOT NULL` 且无 `DEFAULT`」的列会省略 `NOT NULL` 以保护存量分表）；
   - **约束/索引删除或同名修改，以及非内部 Trigger**（或存量数据违背新增 `UNIQUE`/`CHECK` 约束）；
   - **超出固定 8 张 `STORE_TABLES` 的表级变更**（上游新增/重命名第 9 张核心存储表需同步更新 `SHARD_TABLE_ORDER` 与 SQL 适配层）；
   - **带数据分表的 Embedding 维度或全文检索后端切换**（须走在线 `pg-bank-sharding-admin reembed` 或重建流程）。
5. **三道 CI 演进门禁**：
   - **上游审计基线门禁（`test_shard_evolution_and_parity.py`）**：钉死 `VERIFIED_UPSTREAM_ALEMBIC_HEADS` 并校验 `set(SHARD_TABLE_ORDER) == set(STORE_TABLES)`；上游一旦新增迁移文件或漂移 `STORE_TABLES`，CI 立即红灯并列出新增迁移文件倒逼审查。
   - **真实 PG 全量 `pg_catalog` 对账与混合演进测试（`test_shard_evolution_and_parity.py`）**：在真实 PG 上跑完上游全部迁移后，对 8 张分表与模板表做双向全量目录对账（列、约束、普通索引、向量索引、非内部 Trigger），并覆盖仅升插件（`0001 → 0002` 与仅插件 `ShardStep`）、双线叠加跳升、新建 Bank 跳过历史步骤、中途失败按 Step 断点续跑及墓碑删后重建场景。
   - **扩展 Alembic 静态合规门禁（`scripts/check_extension_hygiene.py --migration-hygiene`）**：强校验独立 `alembic_version_ext_*`、零核心表外键、无环单 head 图结构，以及滚动发布安全的 Expand-and-Contract `upgrade()`。

## 8. 配套钩子与运维注意事项

1. **必须补齐的 `PostgresMemories` 覆写与聚合钩子**：
   - 直接继承 `hindsight_api.engine.memories.postgres.PostgresMemories`（`store_owned = False`，`store_owned_for(bank_id) == False`）。
   - 覆写 `list_bank_rows`、`bank_page_rows`、`bank_fact_counts`，支持管理台 `list_banks` 混排展示存量 Bank 与分表 Bank。
   - 覆写 `count_consolidation_backlog` / `count_consolidation_failed` 与 `reconcile_sharded_consolidation`，供 `engine/maintenance.py` 扫描并调度分表 Bank 中的待合并记忆。
   - 实现 `backend_name_for(bank_id)`（分表返回 `"pg_bank_sharding:sharded"`、共享表返回 `"postgres"`），便于指标监控区分。
2. **备份、恢复与 `hindsight-admin` 命令兼容性**：
   - **`backup` / `restore`**：两者均只认静态 `BACKUP_TABLES`（与 `bank_stats_cache`）；`backup` 会漏掉 `<prefix>_*` 分表与 `_omh_pg_bank_sharding.bank_storage_routes`，`restore` 会导致分表 Schema 撕裂。全库备份统一使用 PG 原生 `pg_dump` 或物理快照（Snapshot + PITR），单 Bank 导入导出使用基于 `MemoriesExtension` 的 `export-bank` / `import-bank`（`bank_transfer`）。
   - **`hindsight-admin reembed`**：`admin/reembed.py` 硬编码只处理静态表 `("memory_units", "mental_models")`，不会重嵌任何 `<prefix>_memory_units` 分表。分表部署在线更换 Embedding 模型/维度时，应使用扩展自带的分表重嵌子命令（沿用同样 `embedding_next` + `CONCURRENTLY` 思路逐分表执行）。
   - **`hindsight-admin rename-bank`**：会扫描 `<tenant_schema>` 内所有带 `bank_id` 列的表（会改写 `<prefix>_*` 行内 `bank_id`），但**不会**更新位于 `_omh_pg_bank_sharding` 的 `bank_storage_routes`。应对分表 Bank 禁止原生改名，或通过扩展侧同步更新路由表。
   - **`hindsight-admin run-db-migration`**：只运行内核 Alembic 迁移，不触发 `OmhLifecycleBridgeHttpExtension` 的 `migration_hook`。若 API 开启自动迁移（`run_migrations=True`）启动无影响；若生产关闭在线迁移（`HINDSIGHT_API_RUN_MIGRATIONS_ON_STARTUP=false` / `OMH_SKIP_MIGRATIONS=true`）并由独立预迁移 Job 发布，则须同步执行扩展迁移命令。
   - **扩展加载前提与双层 CLI 包装方案（扩展子命令 + `/app/omh-bin/hindsight-admin`）**：`export-bank`、`import-bank`、`repair-bank`、`run-db-migration` 等命令会调用 `get_memories()` 读取环境变量中的扩展配置，因此必须经 `omh-bootstrap` 启动（裸跑原生 `hindsight-admin` 会回退为默认 `PostgresMemories`，导致 `export-bank` 导出空包、`repair-bank` 在共享 `memory_units` 上误建大量空局部向量索引）。具体按两层互补落地：在 `pg_bank_sharding` 内实现分表感知的运维子命令（`cli.py` / `[project.scripts]`），同时在容器 `/app/omh-bin/` 补齐薄包装 `hindsight-admin`（与 `hindsight-api` / `hindsight-worker` 并列）：兼容命令经 `omh-bootstrap` 透传原版，启用 `pg_bank_sharding` 时对 `run-db-migration` / `rename-bank` / `reembed` 路由到扩展处理，并对启用分表的 Schema 拦截 `backup` / `restore`，全程不改动 `upstream/hindsight/`。
   - **独立 `hindsight-worker` 启动顺序兜底**：`OmhLifecycleBridgeHttpExtension` 只挂在 HTTP API 进程中运行 `migration_hook`，独立的 `hindsight-worker` 进程不经过 HTTP lifespan。`router.py` 在查询 `_omh_pg_bank_sharding.bank_storage_routes` 时若遇表尚未建好（`UndefinedTableError`），应降级视作 `'shared'` 避免 Worker 启动崩溃；生产编排亦应确保先完成迁移/API 启动。
3. **存量共享表的配套调优**：
   - 建议同时配置 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS`，抑制留在共享表的长尾小 Bank 产生过量局部向量索引，并结合对象存储 `FileStorage`（S3/GCS/Azure）剥离大文件二进制。
4. **配置方式**：
   - 通过 `OMH_ENABLED_EXTENSIONS=pg_bank_sharding` 启用（占用互斥的 `memories` 扩展点）。
   - 规划环境变量：
     - `EXT_PG_BANK_SHARDING_MODE`：`none`（默认）| `auto`（`auto` 启用滚动池化与在线提升）
     - `EXT_PG_BANK_SHARDING_MIGRATION_DATABASE_URL`：可选同库高权限迁移连接地址（默认回退至 Hindsight 主库连接）

## 9. `oh-my-hindsight` 工程目录与合规约束

### 9.1 目录结构
```text
extensions/pg-bank-sharding/
├── README.md / README.zh-CN.md
├── DEPLOYMENT.md / DEPLOYMENT.zh-CN.md
├── USAGE.md / USAGE.zh-CN.md
├── DESIGN.md / DESIGN.zh-CN.md
├── pyproject.toml
├── src/pg_bank_sharding/
│   ├── __init__.py          # 导出 MANIFEST 与 ShardedPostgresMemories
│   ├── manifest.py          # ExtensionPackageManifest(id="pg_bank_sharding", ...)
│   ├── _seams.py            # 集中隔离的 #7072 前运行时接缝与启动契约校验
│   ├── router.py            # RouteStore、同连接异步直查、存量兜底识别
│   ├── ddl.py               # LIKE 模板建表、组内外键补建、整表向量索引、删表
│   ├── upgrade.py           # synced_core_revision 检查、分表定向步骤、维度对齐与 pg_catalog 模板 Diff
│   ├── shard_steps.py       # 线性版本化 ShardStep 注册表与 VERIFIED_UPSTREAM_ALEMBIC_HEADS 审计基线
│   ├── cli.py               # 扩展运维 CLI（migrate、rename-bank、分表 reembed、repair-vector-indexes）
│   ├── memories.py          # ShardedPostgresMemories(PostgresMemories) 与 ShardedEntityResolver
│   └── migrations/
│       └── versions/        # 创建与演进 _omh_pg_bank_sharding.bank_storage_routes 的 Alembic 迁移
└── tests/
```

### 9.2 Manifest 与 CI 门禁要求
- **`pyproject.toml`**：在 `[tool.uv.sources]` 中以 editable 方式依赖 `hindsight-api-slim`（`../../upstream/hindsight/hindsight-api-slim`）与 `hindsight-ext-composite`，并注册 entry point（`docker/Dockerfile` 会自动安装 `extensions/*/` 下所有扩展包）：
  ```toml
  [project.entry-points."oh_my_hindsight.extensions"]
  pg_bank_sharding = "pg_bank_sharding:MANIFEST"
  ```
- **`ExtensionPackageManifest`**：声明 `id="pg_bank_sharding"`、`extensions={"memories": "pg_bank_sharding:ShardedPostgresMemories"}`、`migration_schema="_omh_pg_bank_sharding"`、`migration_hook="pg_bank_sharding.upgrade:run_migrations_and_sync"`、`has_ui=False`；**不要填写 `migration_versions` 或 `migration_script_location`**（`ExtensionPackageManifest` 中这两个字段与 `migration_hook` 互斥），改为在 `run_migrations_and_sync` 内显式将 `version_locations` 传给 `run_extension_migrations(...)`。
- **复用共享基础设施 `hindsight-ext-composite`**：`hindsight-ext-composite` 是所有扩展包共享的基础设施包（`scripts/check_extension_hygiene.py` 明确放行对 `hindsight_ext_composite` 的导入）。本扩展**不要**另写自定义 `env.py`、`alembic.ini` 或 Advisory Lock 封装，直接复用 `ExtensionPackageManifest`、`omh-bootstrap`、`OmhLifecycleBridgeHttpExtension` 与 `run_extension_migrations()`。
- **遵守 `scripts/check_extension_hygiene.py` 与 `scripts/check-extension-manifests.py` 门禁**：
  1. `ShardedPostgresMemories.alembic_version_locations()` **必须返回 `[]`**（路由表迁移统一交由 `OmhLifecycleBridgeHttpExtension` 使用独立版本表 `alembic_version_ext_pg_bank_sharding` 执行）。
  2. `migrations/versions/` 下每个迁移文件必须同时包含顶层同步函数 `upgrade()` 和 `downgrade()`，严禁 `execute('COMMIT')`，所有含 `CONCURRENTLY` 的 DDL 必须写在 `with op.get_context().autocommit_block():` 内。
  3. 任何扩展代码中的 SQL 均严禁出现指向内核表（`banks`、`documents`、`memory_units` 等）的 `REFERENCES`。
  4. 严禁跨 `extensions/*` 业务扩展包直接互相 `import`（仅允许引用共享基础设施 `hindsight_ext_composite`）。

## 10. 验收标准与测试矩阵

`extensions/pg-bank-sharding/tests/` 基于真实 PostgreSQL（`pg0-embedded` 或 `OMH_TEST_POSTGRES_URL`），结合上游内置的确定性 `mock` LLM（`memory_llm_provider="mock"`）与确定性 `FakeEmbeddings` / `FakeCrossEncoder`（slim CI 无需真实 API Key 或大模型下载），覆盖以下集成测试：
1. **存量保护**：扩展启用前已在共享表创建的 Bank，在 `EXT_PG_BANK_SHARDING_MODE=auto` 下仍保持 `backend = 'shared'` 并正常读写共享表。
2. **分表创建与并发安全**：针对同一新建 `bank_id` 并发调用 `ensure_bank_storage`，能无报错建出 8 张 `<prefix>_*` 表、组内 `ON DELETE CASCADE` 外键与整表向量索引，且不建指向 `banks` 的外键、不在共享 `memory_units` 上残留空局部索引。
3. **端到端完整生命周期**：分表 Bank 完成原生 SQL `retain` / 增量 `delta retain` → 4 路 `recall_unified`（语义 / BM25 / 图 / 时序）→ `count_consolidation_backlog` 与合并 → 原生 PostgreSQL `mental_models` 与 `reflect` → `apply_edit`、`invalidate_memory`、`restore_memory` → 删单条记忆与未引用附件回收 → `bank_transfer`（`stream_export_bank` / `import_bank_async`）→ 删 Bank（`drop_bank_storage` 物理删除 8 张分表并写 `'deleted'` 墓碑）。
4. **非默认 Embedding 维度验证**：在 `store_owned = False` 下配合非默认维度（如 `FakeEmbeddings(dimension=768)`）执行初始化与 `migration_hook`，验证空模板表 `memory_units` 与 `<prefix>_memory_units` 均对齐到 `vector(768)`、`mental_models` 向量索引保留，且带数据分表维度不匹配时返回 `StoreWriteUnavailable`（HTTP 503）。
5. **混排、多租户、双实例跨进程与 ASGI 生命周期**：同租户 Schema 内混排 `shared` 与 `sharded` Bank 时 `list_banks` 的 `fact_count` / `last_write_at` / `last_document_at` 准确；不同租户 Schema 下同名 `bank_id` 互不串表；通过两个独立 `ShardedPostgresMemories` / `RouteStore` 实例验证跨进程直查、迁移前打开事务内 `to_regclass` 安全降级、`pg0://` 并发懒初始化连接池与 ASGI HTTP 生命周期迁移（`OmhLifecycleBridgeHttpExtension` / `migration_hook`）。
6. **滚动升级验证**：给模板表新增列/索引并推进 `alembic_version`，验证同步任务能自动更新 `<prefix>_*` 结构，且版本一致时直接跳过。
7. **仓库 CI 门禁全部通过**：
   - `extensions/pg-bank-sharding` 下的 `uv run pytest`
   - `python3 scripts/check-extension-manifests.py`
   - `python3 scripts/check_extension_hygiene.py`
   - `bash ci/audit-non-invasive.sh`

## 11. 代码体量与上游 [#7072](https://github.com/vectorize-io/hindsight/issues/7072) 收敛路线

- **零上游 SQL 拷贝**：通过直接继承 `PostgresMemories` + `_seams.py` 集中接缝设计，在不修改 `upstream/hindsight/` 任何一行的前提下，彻底清零了 `_pg_sharded/` 副本、`ShardedRetainSession`、`store_owned` 文档/页面桥接以及 `psycopg2` 同步路由线程池。
- **上游 `#7072` 合入后**：待上游在 `PostgresMemories` 原生开放表名解析与共享表钩子后，直接移除 `_seams.py`（约 200 行）即可无缝收敛，路由元数据、分表 DDL 与版本演进逻辑保持零变动。


## 在线提升与故障恢复

启用 `EXT_PG_BANK_SHARDING_MODE=auto` 后，小 Bank 从共享表起步。设置原生 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS=10000` 后，活跃 `memory_units` 小于 1 万行 时使用 B-tree 过滤和精确 top-N 距离排序，1 万至 50 万行可使用原生局部 HNSW， 达到 50 万行后提升至专属表和整表 HNSW。阈值不计算归档事实或子表边。

| 配置 | 默认值 | 行为 |
| --- | --- | --- |
| `EXT_PG_BANK_SHARDING_MODE` | `none` | 默认 `none` 关闭自动滚动切池与自动在线提升，同时遵守既有路由与当前活跃共享池（原生 `pool 0` 或已开辟的 `pool_NNNN`）；设为 `auto` 启用自动滚动池化与在线提升 |
| `EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS` | `500000` | 至少间隔 10 分钟的两次限额活跃行采样；`0` 关闭阈值准入 |
| `EXT_PG_BANK_SHARDING_MAX_CONCURRENT_MIGRATIONS` | `1` | 集群会话 advisory 槽位覆盖手动、自动及恢复的全部重工作 |
| `EXT_PG_BANK_SHARDING_MAX_TABLE_GROUPS` | `2000` | 统一表组容量上限（每组 8 张 `STORE_TABLES`），计入已发布独立分片 + 预留提升 + 活跃/封口滚动池；手动提升/`seal-pool` 可警告后超出 |

```sh
pg-bank-sharding-admin promote-bank customer-a --schema public --dry-run
pg-bank-sharding-admin promote-bank customer-a --schema public
pg-bank-sharding-admin sharding-status --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_shared --schema public
pg-bank-sharding-admin set-bank-policy customer-a inherit --schema public
pg-bank-sharding-admin set-bank-policy customer-a pinned_sharded --schema public
```

Dry-run 展示全部 8 张表的行数和共享关系空间估计，不创建任务或影子表。`inherit`（默认）表示跟随全局 `EXT_PG_BANK_SHARDING_MODE`；`pinned_shared` 阻止提升，手动操作前需显式变更策略；`pinned_sharded` 是持久化提升意图，即使阈值为 0 或模式为 `none` 也生效。已发布分片不能设置 `pinned_shared`：只支持单向提升，不提供在线降级。退役直接删除分片；确有降级需求时使用离线导出、删除、导入。

持久化状态为 `preparing → backfilling → catching_up → cutting_over → cleaning_up → idle`；`failed` 保留错误、退避及未完成清理。调度器由存储 initialize/shutdown 生命周期驱动，API 与独立 Worker 都等待已解析 PostgreSQL 和迁移元数据后运行， 所有模式都执行恢复。发布前中断按共享表权威保守回滚，初始失败退避 900 秒；发布后 只能继续正向清理。状态命令展示策略、待执行意图、阶段、错误、退避及预留容量。 临时 CLI 存储不启动阈值扫描，各副本必须使用相同的容量配置。

### 协调与部署契约

开始提升前必须升级并重启**全部 API 和 Worker 节点**；仅靠直查路由无法阻止旧版本进程。 数据与迁移 URL 必须解析为同一普通 PostgreSQL 端点和数据库（路由元数据固定存放在同一数据库的 `_omh_pg_bank_sharding` Schema 下）。会话租约要求直连或具有会话亲和性的 PostgreSQL；仅事务池及模糊代理/别名发现不属于此部署契约。

逻辑操作在选路前持有共享 Bank 租约，覆盖全部连接、事务、已 join 的并行分支和 最终缓冲统计刷新。直接调用存储且处于事务时，另取得真实事务级共享 advisory 锁， 直到最外层 commit/rollback 才释放。新操作取得保护后直接读取已提交路由，不信任检出连接 memo。流迭代器在耗尽、关闭或取消前持有租约，只在迭代步骤 内安装 ContextVar；直接实体缓冲在 flush/discard 前保留租约。拒绝已经打开的 REPEATABLE READ/SERIALIZABLE 快照选路，使用原生 READ COMMITTED 并在新事务重试。

删除、重命名按 ownership、排序后的排他 Bank fence、核心行锁的顺序执行。 完整删除先清除迁移产物再允许重建，重命名要求两个名字均无未完成迁移。 普通分片维护使用同一 ownership 命名空间。长请求或读者会延后切换，不会被强杀； 排他锁获取和发布事务各有 5 秒预算，仅影响该 Bank。

### 在线提升全流程与分阶段协议

```mermaid
flowchart TD
    S0["1. preflight() 与准入\n校验拓扑/跨 Bank 外键，低 maintenance_work_mem 告警；\n获取 OWNER + 并发槽位 + ADMISSION，预留 promotion_prefix"]
    S1["2. prepare() [preparing]\n建 8 张影子表（仅 PK/UNIQUE/CHECK/FK）；\n安装内联 bank_id 白名单的 BEFORE 捕获触发器；短暂 FENCE 排空"]
    S2["3. 历史直拷 [backfilling]\n32 MB 源表顺序 ctid TID Range Scan 单条 SQL 直拷\n（可空外键目标父表 EXISTS + relfilenode 保护 + synchronous_commit=off）"]
    S3["4. 建索引与统计 [backfilling -> catching_up]\n批量补建 18 个非唯一/GIN 索引 + 独占影子表非并发 HNSW（15min 超时）；\n对 8 张目标影子表执行 ANALYZE (SKIP_LOCKED)"]
    S4["5. 复核与追平 [catching_up]\n排空增量 -> 阶段 1 目标主键查幽灵行 ->\n阶段 2 源表 32 MB ctid 顺序全列 EXCEPT（relfilenode 保护）-> 再次排空增量"]
    S5["6. cutover() [cutting_over -> cleaning_up]\n获取排他 FENCE（5s 预算），ACCESS SHARE NOWAIT 锁定表结构，\n协调最终小尾部并原子发布 backend='sharded'"]
    S6["7. cleanup() [cleaning_up -> idle]\n短暂稳定期 -> 卸载/收缩触发器 -> 清本轮账本 ->\n非事务 ddl() DROP INDEX CONCURRENTLY 删原生局部 HNSW -> 32 MB ctid AIMD 清理 -> ANALYZE 源表"]
    DEF["CutoverDeferred\n保留触发器与相等证明；\n60s 后重试切流"]
    FAIL["发布前保守回滚 [failed]\n摘触发器、清账本、\nDROP 影子表，退避 60s/900s"]

    S0 --> S1 --> S2 --> S3 --> S4 --> S5 --> S6
    S5 -->|"尾部过大或锁预算超时"| DEF
    DEF --> S4
    S1 -.->|"切流前任意异常"| FAIL
    S2 -.->|"切流前任意异常"| FAIL
    S3 -.->|"切流前任意异常"| FAIL
    S4 -.->|"切流前任意异常"| FAIL
```

| 阶段（`migration_state`） | 核心操作 | 并发与锁边界 | 故障与恢复语义 |
| --- | --- | --- | --- |
| **1. 预检与准入**（`preparing`） | 校验同库拓扑、无跨 Bank 外键，`maintenance_work_mem <= 64MB` 打只读告警；预留唯一 `promotion_prefix` 与 `attempt_id` | 仅持会话 advisory 锁（`OWNER` / `SLOTS` / `ADMISSION`），零表锁 | 失败时未产生任何影子表或触发器，直接返回 |
| **2. 准备**（`preparing`） | 克隆 8 张影子表（仅建主键/唯一/检查/组内外键，延后非唯一/GIN 与向量索引）；安装/刷新内联活跃白名单的 BEFORE 捕获触发器 | `ddl()` 采用 `50ms` 锁超时 + 5s 随机退避重试 + 尽力取消阻塞的普通 `autovacuum`（绝不动防回卷）；短暂 `FENCE` 排空在途写 | 切流前异常保守回滚，共享表保持权威（DDL 锁超时退避 `60s`，其余 `900s`） |
| **3. 历史直拷**（`backfilling`） | 按 32 MB `ctid` 块直接执行 `INSERT ... SELECT ... ON CONFLICT DO NOTHING`（`_copy_block`），附可空外键目标父表 `EXISTS` 过滤、`SET LOCAL synchronous_commit = off` 与 `relfilenode` 校验；同步自增序列 | 源表零 `FOR SHARE` 行锁；业务正常并发写入，变更主键写入 `promotion_deltas` | 按 `(table, block, relfilenode)` 落盘检查点；遇表重写自动从 block 0 重扫；切流前异常回滚 |
| **4. 建索引与统计**（`backfilling → catching_up`） | 在 `15min` `statement_timeout` 内批量补建非唯一/GIN 二级索引并构建整表向量索引（非并发），随后对 8 张目标影子表执行 `ANALYZE (SKIP_LOCKED)` | 仅操作未切流的独占影子表，对共享源表零锁影响 | 超时或异常直接回滚并删除影子表，共享表保持权威 |
| **5. 复核与追平**（`catching_up`） | 排空增量；阶段 1 遍历目标主键分页并用源表主键 `NOT EXISTS` 查幽灵行；阶段 2 按 32 MB 源表 `ctid` 顺序扫并做全列 `EXCEPT`（带 `relfilenode` 保护）；再次排空增量 | 只读快路径：行完全一致时跳过 `reconcile()` 零写入；并发写继续进 `promotion_deltas` | 按阶段/游标/块号落盘；遇 `relfilenode` 变更自动重扫阶段 2 |
| **6. 原子切流**（`cutting_over → cleaning_up`） | 取得排他 `FENCE`（5s 预算），`ACCESS SHARE NOWAIT` 校验表结构签名与索引就绪，协调最终有界脏尾并原子切换 `backend='sharded'` 与 `table_prefix=promotion_prefix` | 仅短暂阻塞目标 Bank（实测 ~50ms），绝不强杀长读者；超时抛出 `CutoverDeferred` 60s 后重试 | 单事务原子提交：要么进入 `cleaning_up`（不可逆发布点），要么共享表保持权威 |
| **7. 清理回收**（`cleaning_up → idle`） | 短暂稳定期；卸载/收缩触发器；清本轮账本；经非事务 `ddl()` `DROP INDEX CONCURRENTLY` 删除原生局部 HNSW 索引；32 MB `ctid` 扫描 + AIMD `DELETE WHERE ctid = ANY(...)` 删源表旧行（带 `relfilenode` 保护）；对源表 `ANALYZE (SKIP_LOCKED)` | `50ms` 锁超时 + `5s` 语句超时，遇超时自动批量减半、快速成功则温和爬坡，保护无关共享业务延迟 | 发布后仅正向断点续跑，绝不回滚；异常由后台 Worker 自动续清直至 `idle` |

### CDC 正确性、`ctid` 扫描与清理

准入提升前，`preflight()` 会拒绝跨 Bank 外键边，并在 `maintenance_work_mem <= 64MB` 时打印只读告警（不阻断迁移，也不修改数据库内存参数）。按需在全部 8 张共享表安装 BEFORE 捕获触发器，触发器函数内联当前活跃迁移的 `bank_id` 白名单，使无关共享 Bank 的写入立即短路返回、不产生任何账本开销。每次触发器 DDL 使用 `50ms` 锁超时、5 秒预算内的有界随机退避重试，并在遇锁冲突时尽力取消阻塞的普通 `autovacuum`（绝不取消 `to prevent wraparound` 防回卷清理，无 `pg_signal_backend` 权限时优雅降级）。全部触发器覆盖后短暂取得 Bank fence，排空跨越安装阶段的操作，再开始历史复制。父行 BEFORE 触发器在 OLD 父行尚存在时记录子行键及 Bank，覆盖无 `bank_id` 的 `unit_entities`、`entity_cooccurrences` 和真实 FK cascade。

`prepare()` 阶段创建影子表时仅建主键、唯一、检查和组内外键约束，将非唯一/GIN 二级索引与整表向量索引延后到数据拷完后一次性构建。历史复制（`_copy_table`）按 32 MB 块通过源表顺序 `ctid` `TID Range Scan` 执行单条 SQL 直拷（`_copy_block`：`INSERT ... SELECT ... ON CONFLICT DO NOTHING`），批次内使用 `SET LOCAL synchronous_commit = off` 并附加可空外键的目标父表 `EXISTS` 过滤（消除 PK JSON 往返、源表 `FOR SHARE` 行锁与外键冲突回退；并发新插入的父子行由 `promotion_deltas` 追平）。8 张表复制完毕后，在 `15min` `statement_timeout` 内批量补建非唯一/GIN 二级索引并在独占影子表上非并发构建整表向量索引，随后对全部 8 张目标影子表执行 `ANALYZE (SKIP_LOCKED)`，使后续复核与切流后的首波查询立刻命中最新统计信息。

CDC 账本保存**待处理脏键**，不回放行镜像，也不使用序列水位。每批选择当前可见的待处理 ID，不依赖 ID 大小证明提交顺序；在同一个 REPEATABLE READ 源快照中查询当前行、补齐目标尚缺失的 FK 父行（通过 `NOT EXISTS` 跳过已存在的父行）、协调活跃/归档移动，反向 FK 删除目标缺失行，再按父子顺序 upsert。源缺失父行使用目标原生 cascade 和显式子行脏事件，无需遍历热门实体的整个图。目标写入与精确删除所选 ID 在同一事务提交，晚提交的小 ID、回滚序列间隙不会遗漏，回放/确认崩溃一起回滚。生成列不参与写入，主键及普通/表达式唯一键由 PostgreSQL 目录推导。

一致性复核（`_verify_table`）在再次排空增量前分两阶段验证全部 8 张表：
1. **阶段 1（目标幽灵行检查）**：通过 `LATERAL` 游标下推遍历较小的目标表主键分页，仅对源表主键执行 `NOT EXISTS` 索引检查（不回读大源表堆页），仅发现源表已删的幽灵行时才调用 `reconcile()` 删除。
2. **阶段 2（源表顺序 `ctid` 全列 `EXCEPT` 扫描）**：按 32 MB 块顺序扫描源表，单趟同时检查目标缺失行与全列内容差异，仅存在差异时才调用 `reconcile()` 修复（完全一致时零写入）。

三处 `ctid` 块级顺序扫描（`_copy_table`、`_verify_source_blocks`、`_cleanup_table`）在开始前记录 `pg_class.relfilenode`，并在断点续跑及单趟扫完时复核；若中途发生 `VACUUM FULL` / `CLUSTER` 等物理表重写导致 `relfilenode` 变更，会自动重置为 `block = 0` 重扫，杜绝静默行因物理重排被跳过。该相等证明配合持续捕获，使排他 fence 内只需验证有界小尾部。取得 fence 后开启新事务，协调并确认尾部、原子发布路由与 `cleaning_up`，提交后才解锁。尾部过大或预算不足时保持共享表权威并重试。正常预算让步保留捕获和已完成证明，以同一前缀继续；没有这个安全检查点的发布前进程中断仍保守回滚。

清理可重复执行并恢复：短暂稳定检查，仅在无其他捕获任务时移除或收缩触发器白名单，只清本次 attempt 的账本，经非事务 `ddl()`（`DROP INDEX CONCURRENTLY`，`50ms` 锁超时、`5s` 语句超时、有界重试与普通 `autovacuum` 取消）删除已验证的原生 Bank 局部向量索引，按反向 FK 顺序通过 32 MB `ctid` 块扫描与 AIMD 自适应 `DELETE WHERE ctid = ANY(...)` 批量删除共享行（带空表 `EXISTS` 快路径与 `relfilenode` 重写保护），最后对源表执行 `ANALYZE (SKIP_LOCKED)`。不 TRUNCATE 共享账本，不自动 VACUUM FULL、VACUUM 或 REINDEX；控制面表仍留在租户 Schema 内。

## `auto` 模式下的单向池化滚动扩容（Forward-Only Pooled Rollover，Issue #67）

> **当前状态**：已实现。通过隔离的运行时接缝（`_vector_indexes.py` + `_seams.py`）在 `extensions/pg-bank-sharding` 内非侵入落地，待上游开放表感知的 `vector_index_health` 原生钩子（[#7072](https://github.com/vectorize-io/hindsight/issues/7072)）后直接清理对应接缝，无需迁移元数据或表结构。

### 1. 问题本质与最小不变量

PostgreSQL 17.12 与 18.7 对照压测（详见 [partial-index 扩展性报告](benchmarks/partial-index-scaling/reports/2026-12-09-pg17-pg18-partial-index-cliff.zh-CN.md)）证实，多 Bank 共享 `memory_units` 时的性能退化与故障根因是**单表索引数量**，而非数据行数：

1. **规划期 VFD LRU 抖动**：PostgreSQL planner 在 `get_relation_info()` 中会为 SQL 语句里的每一个表引用（RTE）独立遍历全表索引并调用 `RelationGetNumberOfBlocks()`（`lseek(SEEK_END)`）。Hindsight 默认 4-arm recall 包含约 22–25 个 `memory_units` RTE 且关闭 statement cache；当打开文件数突破 `min(RLIMIT_NOFILE, max_files_per_process)`（Linux 默认 `1000`，扣除固定表/索引/目录约 150–250 个 FD 后对应约 **~250 个已建索引 Bank**）时，VFD LRU 命中率从 100% 骤降至 0%，触发 Linux VFS **2.0×** 阶跃（macOS APFS **14–15×**）。
2. **锁表耗尽（`#3485`）**：每次查询须为 `memory_units` 的全部索引加 `AccessShareLock`，超过 ~2,100 个已建索引 Bank（`> 6,400` 锁槽）即撞默认锁表上限，导致查询与 `DELETE bank` 同时失效。
3. **1-to-1 独立拆表的反向物理上限**：给每个中小 Bank 单独拆 8 张表会新增约 45–50 个 `pg_class` 对象，受 `pg_upgrade`/`pg_dump` 元数据锁、`relcache` 内存和线性维护开销限制，单 PG 实例有效上限约 1,000–2,000 个独立分片。

因此，`auto` 模式通过**两个严格正交、零耦合的维度**覆盖高 Bank 数租户：

- **宽度上限（`EXT_PG_BANK_SHARDING_POOL_MAX_BANKS`，默认 `200`；`0` 关闭）**：限制单个活跃共享池准入的 live Bank 上限；达到上限后不可逆封口并开辟下一个 `pool_NNNN_*` 池（`O(1)` 零拷贝 rollover）。所有共享池统一复用 `HINDSIGHT_API_VECTOR_INDEX_MIN_ROWS > 0` 使小 Bank 保持零索引，同时把最坏单表局部向量索引数在数学上封顶为 `≤ 600`（免疫群体同时增长）。
- **深度上限（`EXT_PG_BANK_SHARDING_PROMOTE_MIN_ROWS`，默认 `500000`；`0` 关闭）**：无论是原生 `pool 0` 还是 `pool_NNNN` 中的单个大 Bank，跨过阈值后单跳在线 Promote 为独立 `bank_<hex>_*`（单张整表向量索引）。

**奥卡姆剃刀显式裁剪项**：
- 不新增 `mode = pooled`（直接内化为 `auto` 的宽度维度，`pool_max_banks = 0` 即可独立关闭）。
- 不引入池级行数上限（如 500 万行 rollover）及反倒置检查；`200 × 500k` 已自然界定池体积上界。
- 不支持跨池自动搬迁（`pool_A -> pool_B`，#72 已按 not planned 关闭）及 `dedicated -> pool` 降级。
- 不引入后台预创建（standby pre-provisioning）状态机：克隆 8 张空表（无 HNSW）仅需 ~20–40ms，且每 200 个新建 Bank 才触发一次。
- `storage_buckets` **只跟踪共享池**（`pool 0` + `pool_NNNN`），不冗余存储已在 `bank_storage_routes` 中 1:1 映射的独立 `bank_<hex>` 分片。

### 2. 三层存储模型与无环生命周期 DAG

| 层级 | 表命名 | `bank_storage_routes.backend` | 是否入 `storage_buckets` | 向量索引策略 | 生命周期 |
| :--- | :--- | :--- | :---: | :--- | :--- |
| **原生共享池（`pool 0`）** | `memory_units`, …（`table_prefix IS NULL`） | `'shared'` | 是（`table_prefix = ''`） | Per-bank partial（`VECTOR_INDEX_MIN_ROWS`） | 默认初始活跃池；满后封口，**永不 DROP** |
| **滚动共享池（`pool_1..N`）** | `pool_NNNN_memory_units`, … | `'pooled'` | 是（`table_prefix = 'pool_NNNN'`） | Per-bank partial（`VECTOR_INDEX_MIN_ROWS`） | 自动开辟（`≤ pool_max_banks` live Bank）；封口且清空后安全 GC |
| **独立大象分片** | `bank_<8_hex>_memory_units`, … | `'sharded'` | 否（`bank_storage_routes` 1:1 记录） | 单张全表向量索引 | 终态隔离；删 Bank 时立即 `DROP TABLE CASCADE` |

```mermaid
flowchart LR
    subgraph Admission["Shared Pools（O(1) 零拷贝 Rollover）"]
        direction LR
        P0["pool 0（原生共享表）<br/>backend = 'shared'"]
        P1["pool_0001（已封口）<br/>backend = 'pooled'"]
        PN["pool_N（当前活跃）<br/>backend = 'pooled'"]
        P0 -.->|"live banks >= pool_max_banks<br/>封口 P0 + 开辟 P1（0 拷贝）"| P1
        P1 -.->|"live banks >= pool_max_banks<br/>封口 P1 + 开辟 PN（0 拷贝）"| PN
    end

    subgraph Terminal["Terminal States（无出边数据迁移）"]
        direction TB
        Ded["独立大象分片<br/>bank_hex_* (backend = 'sharded')"]
        GC["回收空封口池<br/>（仅 sealed pool_1..N；永不 DROP pool 0）"]
    end

    P0 ==>|"Online Promote<br/>单 Bank >= promote_min_rows"| Ded
    P1 ==>|"Online Promote<br/>单 Bank >= promote_min_rows"| Ded
    PN ==>|"Online Promote<br/>单 Bank >= promote_min_rows"| Ded
    P1 -.->|"sealed 且无 live/cleaning_up Bank"| GC
```

### 3. 元数据 Schema（`0004_pooled_rollover.py`）与 `BankRoute` 语义拆分

#### 3.1 `storage_buckets` 与 `bank_storage_routes` 扩展

```sql
CREATE TABLE IF NOT EXISTS _omh_pg_bank_sharding.storage_buckets (
    tenant_schema         TEXT NOT NULL,
    table_prefix          TEXT NOT NULL,  -- '' 表示原生 pool 0；'pool_0001'.. 表示滚动共享池
    state                 TEXT NOT NULL CHECK (state IN ('active', 'sealed', 'dropping', 'dropped')),
    synced_core_revision  TEXT,
    shard_schema_version  INTEGER NOT NULL DEFAULT 0,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    sealed_at             TIMESTAMPTZ,
    dropped_at            TIMESTAMPTZ,
    PRIMARY KEY (tenant_schema, table_prefix)
);

-- 数据库层强制不变量：每个租户 Schema 同一时刻至多只有 1 个 active 共享池
CREATE UNIQUE INDEX storage_buckets_one_active_per_tenant
    ON _omh_pg_bank_sharding.storage_buckets (tenant_schema)
    WHERE state = 'active';
```

对 `_omh_pg_bank_sharding.bank_storage_routes` 的向后兼容扩展（Expand-and-Contract）：
1. 放宽 `backend` 检查约束至 `IN ('shared', 'pooled', 'sharded', 'deleted')`（使用独立枚举 `'pooled'` 避免与独立分片 `'sharded'` 的整表删除语义混淆）。
2. 将全局 `UNIQUE (tenant_schema, table_prefix)` 替换为仅作用于独立分片的部分唯一索引（`WHERE backend = 'sharded' AND table_prefix IS NOT NULL`），允许同一 `pool_NNNN` 下存在多个 `'pooled'` 行。
3. 更新 `bank_storage_reserved_prefix` 表达式为 `COALESCE(CASE WHEN backend = 'sharded' THEN table_prefix END, promotion_prefix)`，保证 `promotion_prefix` 既不与独立分片冲突也不与并发提升冲突，同时不与共享池前缀互相踩踏。
4. 新增 `promotion_source_prefix TEXT`（准入提升时写入 `COALESCE(table_prefix, '')`，`cleanup()` 或 `abort()` 完成后清为 `NULL`）：既让 `cleaning_up` 崩溃恢复明确知道源池表名，又阻止空池 GC 误删仍有在途清理任务的源池。
5. 新增辅助索引 `bank_storage_routes_pool_members_idx (tenant_schema, table_prefix, bank_id) WHERE backend IN ('shared', 'pooled')`，加速按池计数与按桶分组聚合。

池前缀采用严格单调递增的 `pool_0001`、`pool_0002`、…（即使超过 `pool_999999` 也仅 11 字节，所有 `<prefix>_<core_name>` 标识符仍严格满足 `≤ 58 ≤ 63` 字节限制）。`dropped` 行保留在 `storage_buckets` 中，历史池前缀永不复用。

#### 3.2 正交的 `BankRoute` 属性

将原先语义重载的 `BankRoute.is_sharded` 拆分为显式正交属性：
- `has_prefix`：`backend in ('pooled', 'sharded') and bool(table_prefix)` —— 控制 SQL 表名重写（`_scoped_bank_route`、`fq_store_table`、`ShardedEntityResolver`）。
- `is_dedicated`：`backend == 'sharded' and bool(table_prefix)` —— 独占 8 张表 + 单张全表向量索引；删 Bank 时 `DROP TABLE CASCADE`；跳过局部向量索引。
- `is_pooled`：`backend == 'pooled' and bool(table_prefix)` —— 共享 `pool_NNNN_*` 表；删 Bank 时仅删行和局部向量索引，并尝试回收空封口池。
- `uses_partial_vector_indexes`：`backend in ('shared', 'pooled')` —— 局部向量索引规划、修复与重命名均路由至 `memory_units` 或 `pool_NNNN_memory_units`。
- `backend_name_for(bank_id)` 分别返回 `"postgres"`（`shared`）、`"pg_bank_sharding:pooled"`（`pooled`）与 `"pg_bank_sharding:sharded"`（`sharded`）。

### 4. 锁层次、准入扩容、容量熔断与空池 GC

#### 4.1 全局锁层次（`coordination.py`）

新增 advisory lock 命名空间 `BUCKET = 0x4F4D4842`（`'OMHB'`），全局强制统一加锁顺序以杜绝死锁：

```text
OWNER(schema, bank_id)  -->  FENCE(schema, bank_id)  -->  SLOTS(slot)  -->  BUCKET(schema, key)  -->  ADMISSION(0)
```

任何 `BUCKET` 持锁方严禁再获取 `OWNER`、`FENCE` 或 `SLOTS`。

- **常规单 Bank 读写**：继续只拿共享 `FENCE(schema, bank_id)`，热路径零 `BUCKET` 锁开销（只要池内还剩至少 1 个 live Bank 或活跃 `promotion_source_prefix`，池绝不会进入 `dropping`，而删掉最后一个 Bank 必先拿 `OWNER` + 排他 `FENCE`）。
- **非自动切池准入**（`mode=none` 或 `mode=auto` 且 `pool_max_banks = 0` 新建 Bank 时）同样先获取 `BUCKET(schema, 'allocator')` 并只读查询 `get_active_bucket(conn, schema)`（不会向 `storage_buckets` 写入种子行）：若已存在由 `auto` 或手动 `seal-pool` 开出的活跃 `pool_NNNN`，则直接准入该 `'pooled'` 池；否则落入原生 `'shared'`（`pool 0`），绝不自动触发切池。
- **Rollover 准入**（`auto` 且 `pool_max_banks > 0` 新建 Bank 时）获取 `BUCKET(schema, 'allocator')`：
  1. 确保 `storage_buckets` 中存在 1 条 `state = 'active'` 记录（首次初始化时插入 `table_prefix = ''` 代表原生 `pool 0`）。
  2. 统计当前活跃池中的 `kind = 'memory'` 活跃 Bank 数（对 `pool 0` 合并统计 `banks WHERE kind = 'memory'` 中未建路由的存量老 Bank 与 `'shared'` 路由行；对 `pool_NNNN` 直接查 `bank_storage_routes WHERE backend = 'pooled' AND table_prefix = $2`）。
  3. 若 `live_count < pool_max_banks`，直接准入当前活跃池（`''` 写 `'shared'`，`pool_NNNN` 写 `'pooled'`）。
  4. 若 `live_count >= pool_max_banks`，校验总容量（`dedicated_shards + reserved_promotions + live_pools < max_table_groups`）：
     - **触发容量上限时**：打印高优告警并回退准入当前活跃池，优先保障业务新建 Bank 可用性、同时保护实例 `pg_class` 总对象数上限。
     - **未触顶时**：分配下一个单调 `pool_NNNN`，调用 `provision_pool_tables()` 克隆 8 张空 `STORE_TABLES` + 组内外键 + 非向量索引（**不建整表向量索引**），将旧活跃池置为 `'sealed'`，插入 `(schema, next_prefix, 'active')` 并原子写入新 Bank 的 `'pooled'` 路由。

#### 4.2 删除 `'pooled'` Bank 与空封口池 GC

- 删除 `'pooled'` Bank 时，上游 `purge_bank_rows`（已 scope 至 `pool_NNNN_*`）删行，`drop_bank_vector_indexes` 执行 `DROP INDEX CONCURRENTLY IF EXISTS {schema}.idx_mu_emb_*`（索引名按 `banks.internal_id` 在 Schema 内全局唯一，自动命中池表上的局部索引），随后写 `'deleted'` 墓碑（`table_prefix = NULL`）防止并发重建裂脑，并在释放 Bank 事务锁后触发尽力而为的 `try_gc_empty_sealed_pool(schema, pool_prefix)`。
- **空池 GC 协议**（同时由 `PromotionWorker._recover_pending()` 周期补扫实现崩溃恢复）：
  1. 获取排他 `BUCKET(schema, pool_prefix)` 锁；
  2. 单事务校验 `state = 'sealed'`、`table_prefix <> ''`（永不删原生 `pool 0`），且不存在任何 `(backend = 'pooled' AND table_prefix = pool_prefix) OR promotion_source_prefix = pool_prefix` 的路由行；
  3. 更新 `storage_buckets.state = 'dropping'` 并提交；
  4. 调用 `drop_bank_tables(conn, schema, pool_prefix)` 逆序幂等删除 8 张池表；
  5. 更新 `state = 'dropped', dropped_at = clock_timestamp()`。

### 5. 非侵入局部向量索引路由（`_vector_indexes.py` + `_seams.py`）

由于原生局部向量索引名 `idx_mu_emb_{suffix}_{uid}` 基于 `banks.internal_id`（UUID 前缀）生成，在租户 Schema 内天然全局唯一，因此 `pool_NNNN_memory_units` **无需自定义局部索引命名规则**。

在上游 `#7072` 落地表感知钩子之前，本扩展将全部局部向量索引接缝集中收敛在 `_vector_indexes.py` 中并通过 `_seams.py` 注册（保持 `upstream/hindsight/` 零改动）：
1. `ShardedPostgresMemories.create_bank_vector_indexes`：仅对 `route.is_dedicated` 跳过；对 `'pooled'` Bank 在 `shard_route_scope` 内放行，使 eager 建索引自动落到 `pool_NNNN_memory_units`。
2. `ShardedPostgresMemories.capped_memory_counts`：仅对 `route.is_dedicated` 返回 `{}`；对 `'shared'` / `'pooled'` 查询 `make_table_resolver(schema, route.table_prefix)("memory_units")`。
3. `vector_index_health.plan_bank_vector_indexes`：对 `is_dedicated` 返回空计划；对 `'pooled'` Bank 以 `t.relname = '{pool_prefix}_memory_units'` 检查健康度，并返回携带 `table_name = '{pool_prefix}_memory_units'` 的 `_RoutedBankIndexPlan(BankIndexPlan)`。
4. `vector_index_health.apply_bank_index_plan`：识别 `_RoutedBankIndexPlan` 的自定义 `table_name` 并在对应 `pool_NNNN_memory_units` 上执行 `CREATE INDEX CONCURRENTLY IF NOT EXISTS`，其余直接委托原函数。
5. `vector_index_health.drop_orphaned_bank_indexes`：先运行原生 `memory_units` 清理，再对所有 `active`/`sealed` 的 `pool_*_memory_units` 执行等价目录扫描与孤儿索引清理。
6. **上游 `#7072` 合入后**：整体删除 `_vector_indexes.py` 及对应 `_seams.py` 绑定，零数据结构迁移即可收敛。

### 6. 在线提升泛化、按桶聚合查询、Schema 演进与运维 CLI

1. **泛化 `Promotion`（`pool 0` 或 `pool_NNNN` $\to$ 全新 `bank_<hex>`）**：
   - 在 `Table`、`catalog()`、间接表谓词（`unit_entities` / `entity_cooccurrences`）、`preflight()` 重嵌入检测、`cleanup()` 删局部 HNSW 与 `PromotionWorker._evaluate_candidate()` 中全面参数化 `source_prefix: str | None`。
   - 将 `trigger_registry` 锁（`_advisory_key(schema, f'trigger_registry:{source_prefix or ""}')`）、捕获触发器函数名与 `_active_promotion_banks`（按 `promotion_source_prefix = $2` 过滤）按源桶隔离，使不同池的在线提升可并发互不干扰。
   - 准入时记录 `promotion_source_prefix`，仅在 `cleanup()` 完成后清零（并对非空 `source_prefix` 触发空池 GC），或在切流前 `abort()`/`cancel_deleted()` 时清零（保留原 `table_prefix` 不变）。
2. **锁安全的按桶分组跨 Bank 查询（`memories.py`）**：
   - **严禁把多个 `pool_*` 池表拼入同一条 `UNION ALL`**（50 个满载池 × 615 索引 = 30,750 把锁会直接击穿默认 6,400 锁表上限）。
   - `list_bank_rows`、`bank_page_rows`、`bank_fact_counts`、`count_consolidation_backlog`、`count_consolidation_failed` 与 `reconcile_sharded_consolidation` 均将 `'pooled'` Bank 按 `table_prefix` 分组，**每个池在 autocommit 下独立发 1 条 `GROUP BY bank_id` 查询**（仅对每张只有 ~16 个索引的独立 `bank_<hex>` 保留 50 分片 `UNION ALL` 批处理）。
   - `_first_across_shards`（`bank_id=None` 时的 `locate_memory` / `get_chunk_row`）按不重复物理表（`pool 0`、各 `active`/`sealed` `pool_*`、各独立 `bank_*`）逐表探测，避免按万级 `banks` 行逐个循环。
3. **按桶去重的 Schema 演进（`upgrade.py`）**：
   - 在 `BUCKET(schema, pool_prefix)` 锁下对每个 `active`/`sealed` `pool_NNNN` 桶仅同步一次 `ShardStep`、template-diff、FTS 与空表维度，并更新 `storage_buckets.{synced_core_revision, shard_schema_version}`；绝不为 `pool_NNNN_memory_units` 创建全表向量索引。
4. **运维 CLI（`cli.py`）**：
   - `reembed`：在 `core_reembed_only_scope()` 内执行内核 `reembed_schema`（避免将 `pool_*` 成员的局部索引建回原生 `memory_units`），仅对正在迁移的 Bank 及逐个独立分片紧作用域持有 `OWNER` 锁，并在 `BUCKET` 锁下对每个 `pool_NNNN` 桶调用 `reconcile_table_bank_vector_indexes`（切列前在 `embedding_next`、切列后及断点续跑时在 `embedding` 上对齐各成员局部向量索引），而非建全表 HNSW。
   - `rename-bank`：只要 `route.uses_partial_vector_indexes`（`shared` 与 `pooled`）即重建目标池表上的局部向量索引（因局部索引谓词内联了 `bank_id`）。
   - `check-backup`：只要存在 `backend IN ('sharded', 'pooled')` 或非 dropped `pool_*` 桶即拦截不安全的原生 `backup`/`restore`。
   - `set-bank-policy`：允许对 `'pooled'` Bank 设置 `inherit` / `pinned_shared` / `pinned_sharded`（`'pooled'` 下的 `pinned_shared` 表示留在当前共享池、不自动提升为独立分片）。
   - `sharding-status`：输出新增 `buckets` 明细（`table_prefix`、`state`、`live_banks`、`partial_vector_indexes`、版本、`sealed_at`）及 `capacity_used` 分项统计（`dedicated_shards`、`reserved_promotions`、`active_and_sealed_pools`）。
   - `seal-pool --schema <schema>`：在 `BUCKET(schema, 'allocator')` 锁下主动封口当前活跃池并立即开启下一个 `pool_NNNN`。

### 7. 滚动升级契约与交付说明

- **发布顺序**：必须先将**全部 API 与 Worker 节点**升级重启到支持 `'pooled'` 的版本（期间保持 `EXT_PG_BANK_SHARDING_POOL_MAX_BANKS=0`），待全集群无旧节点后再调大至 `200` 启用 rollover，防止旧节点将 `'pooled'` 行误路由至原生 `memory_units`。
- **交付说明**：以单一完整实现交付 `0004_pooled_rollover.py`、`ShardingConfig.pool_max_banks`、正交 `BankRoute` 属性、`BUCKET` 锁层次、`storage_buckets` 准入/封口与空池 GC、`_vector_indexes.py` + `_seams.py` 局部向量索引路由、泛化 `Promotion`（`source_prefix`）与 `PromotionWorker` 恢复、锁安全的按桶分组跨 Bank 查询、按桶去重 `upgrade.py` 及运维 CLI（`reembed`、`rename-bank`、`check-backup`、`set-bank-policy`、`sharding-status`、`seal-pool`）。

## 多租户后台扫描收敛与共享 Fence 多路复用

为消除高并发下连接池耗尽风险及百~千租户多副本场景下的 `O(R × S)` 后台查询风暴：

1. **共享 `FENCE` 会话锁多路复用（`coordination.SharedFenceMux`）**：
   - 进程内所有共享 `FENCE` 租约通过按 32 位锁键引用计数复用到 **1 条专用 PostgreSQL 连接**（仅在 `0 -> 1` 时调用 `pg_try_advisory_lock_shared`，`1 -> 0` 时调用 `pg_advisory_unlock_shared`，并将共享连接 RPC 与单调用方的取消/超时隔离，避免单个超时调用断开连接影响其他在飞租约）。
   - 长耗时请求（LLM 抽取、Embedding、Reranker、Reflect 循环）不再每并发占 1 条 `_coord_pool` 连接，解除 32 连接上限，同时与 `_coord_pool`（缩容至 `max_size=8`）上的排他 `FENCE` 锁保持完全一致的 PostgreSQL 会话级互斥语义。
2. **`PromotionWorker` 集群串行化与 $O(1)$ 冷租户预过滤（`promotion.py`、`0005_active_routes_partial_idx.py`）**：
   - `PromotionWorker.tick()` 使用短生命周期独立连接（彻底不碰 `_coord_pool`，杜绝冷租户 `relcache` 污染），仅在快速发现/采样阶段持有非阻塞集群锁 `SCANNER(0)`，并在执行耗时 `Promotion.run()` 前立即释放并关闭连接，确保多副本 `max_concurrent_migrations > 1` 并发与崩溃恢复不受阻塞。
   - 探测 `banks`/`memory_units` 前，`_prefilter_active_schemas()` 仅执行 1 条无表锁的目录/统计 + 路由元数据查询，同时覆盖原生 `memory_units` 与滚桶 `pool_NNNN_memory_units`（综合 `pg_stat_get_live_tuples`、`reltuples`、`pg_stat_get_tuples_inserted - pg_stat_get_tuples_deleted` 及无锁 `c.relpages` 页数下限），并联合 `policy = 'pinned_sharded' OR migration_state <> 'idle'` 路由行（由 `0005_active_routes_partial_idx.py` 新增局部索引 `bank_storage_routes_active_work_idx` 支撑）。
   - `_evaluate_candidate()` 先只读检查，对低于阈值且 `threshold_samples == 0` 的小 Bank 仅在有界 `OrderedDict`（上限 4,096 条）中内存冷却 `AUTO_SAMPLE_INTERVAL`，避免为小 Bank 创建路由行或持续更新 `sampled_at` 造成写放大。
3. **后台任务、列表聚合与启动同步的元数据优先剪枝（`memories.py`、`upgrade.py`）**：
   - `reconcile_sharded_consolidation()` 先全局查一次分片与滚桶元数据，仅扫描真正存在分片/滚桶的租户（并加 `SET LOCAL enable_seqscan = off` 防止 observation 占比高时退化为全表扫描）。
   - `count_consolidation_backlog` / `count_consolidation_failed` 对纯 `shared` 租户直接走上游 `super()` 快路径，并为专属分片补齐 `SET LOCAL enable_seqscan = off`。
   - `list_bank_rows` 在无迁移进行时走单次执行快路径（读后复核无并发晋升），`_overlay_prefixed_watermarks` 改为关联单行索引探测 `MAX(updated_at)`，启动期 `upgrade.py` 将 `table_exists`/分片/滚桶查询合并为全局批量查询。
