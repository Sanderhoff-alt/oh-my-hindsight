# 多扩展包自由组合与打包规范

[English](extension-composition.md)

基线版本：Hindsight `v1.4.0`（`hindsight_api/extensions/loader.py`、`hindsight_api/migrations.py`）。

## 1. 核心问题

Hindsight 每个扩展点环境变量（`HINDSIGHT_API_<TYPE>_EXTENSION`）仅支持配置单个 `module.path:ClassName`（且入口会调用 `load_dotenv(..., override=True)`）。当一个扩展包同时包含多个后端钩子与前端页面时，若由人工分别手填类名与前端开关，极易出现“后端开了部分钩子、或前端与后端状态不一致”的半残配置。

## 2. 扩展包 Manifest 与原子化总开关（`OMH_ENABLED_EXTENSIONS`）

部署时统一以**扩展包粒度**配置单一总开关，不再人工手填底层类名清单：

```bash
OMH_ENABLED_EXTENSIONS=auth,billing,audit
```

- **声明式 Manifest**：每个 Python 扩展包通过 `entry_points`（`"oh_my_hindsight.extensions"`）暴露 `ExtensionPackageManifest`，声明包 `id`、包含的全部后端扩展类（`http`、`operation_validator`、`llm_request`、`model_call` 等）、可选 `file_parsers` 工厂/类、可选迁移元数据（`migration_versions`、`migration_script_location`、`migration_schema`、`migration_hook`）、`has_ui`、`requires`（包间前置依赖）与 `required_envs`。
- **启动前引导校验（`omh-bootstrap`）**：在容器 `exec hindsight-api` / `exec omh-worker`（经由 `docker/omh-bin/hindsight-worker`）前执行：
  1. 加载 `.env`（`load_dotenv_for_entrypoint()`）并读取 `OMH_ENABLED_EXTENSIONS`。
  2. Fail-fast 校验：包是否已安装、前置依赖（`requires`）与必填环境变量是否齐备、是否存在多个包同时声明互斥点（`TenantExtension` / `MemoriesExtension`），以及是否与 `.env` 中手工填写的 `HINDSIGHT_API_*_EXTENSION` 冲突（防止后续 `override=True` 覆盖）。
  3. 自动展开各扩展点为 Hindsight 识别的 `HINDSIGHT_API_<TYPE>_EXTENSION`（单包直连，多包挂 `Composite*` + `HINDSIGHT_API_<TYPE>_TARGETS`）；当任一激活包声明了迁移、`file_parsers` 或使用了 `operation_validator` / `memory_defense` 时，自动向 `http` 注入 `OmhLifecycleBridgeHttpExtension`，并通过 `os.execvpe` 移交进程启动。
- **前后端单一真相源**：Control Plane 共享同一 `OMH_ENABLED_EXTENSIONS`（或从后端暴露的已启用包接口读取），保证某个包的后端钩子、数据库迁移与前端页面原子性同时生效或退场。

## 3. 后端组合器规范（`hindsight-ext-composite`）

- **内部装配机制**：由 `omh-bootstrap` 自动完成（单包命中时直连该包类；$\ge 2$ 个包共用同一可扩展点时自动挂载 `Composite*` + `HINDSIGHT_API_<TYPE>_TARGETS`）。

### 各扩展点组合语义

1. **互斥扩展点（`TenantExtension`、`MemoriesExtension`）**：严禁多包并存；`omh-bootstrap` 一旦发现多个选中包声明同一互斥点，立即 fail-fast 报错。
2. **注册型扩展点（`HttpExtension`、`MCPExtension`）**：依次调用所有子扩展的路由/工具注册方法（各包自行保证路由前缀与工具名不冲突）。
3. **`OperationValidatorExtension`**：
   - `precheck` / `validate_*`：任一子扩展返回 `allowed=False` 即短路拦截；若返回 `ValidationResult.accept_with(...)` 改写 `contents`/`tags` 等参数，将更新后的上下文传递给下一个子扩展。
   - `on_*_complete`：广播调用所有子扩展。
   - `filter_*`：管道式收窄（上一个的输出作为下一个的输入）。
4. **`MemoryDefenseExtension`**：管道串联 `screen()`，遇 `block` 立即阻断，遇 `redact` 将脱敏后文本传入下一级。
5. **`LLMRequestExtension`**：按顺序合并各子扩展返回的 `llm`、`api_key` 与 `headers` 覆盖配置（`CompositeLLMRequestExtension`）。
6. **`ModelCallExtension`**：将 `record()` 与 `record_operation()` 广播转发给所有子扩展。
7. **上下文、生命周期与 `file_parsers`**：`set_context()`、`on_startup()`、`on_shutdown()` 依次透传给所有子扩展。`OmhLifecycleBridgeHttpExtension` 会包装 `MemoryEngine.initialize()`（`on_startup()` 保留幂等兜底），在核心初始化及内嵌 `pg0` 启动后、后台轮询器启动前按拓扑序执行各包迁移并向 `memory._parser_registry` 注册 `file_parsers`，在 API 进程中将 `on_startup()`/`on_shutdown()` 桥接至 `OperationValidatorExtension` 与 `MemoryDefenseExtension`，并在关闭时释放已注册的 `file_parsers`；独立 Worker 通过 `omh-worker`（`docker/omh-bin/hindsight-worker`）完成 `file_parsers` 扩展迁移与注册/关闭。组合器自身保持 `alembic_version_locations()` 返回 `[]`。
8. **配置隔离**：子扩展优先读取各自独立的自定义前缀环境变量（如 `EXT_BILLING_*`），或由组合器按子前缀切片分发，避免键名冲突。
9. **严禁跨扩展直接 `import`（即便统一打包）**：后端扩展包（`extensions/<pkg>/`）与前端扩展目录（`extensions/<pkg>/ui/`、`control-plane/overlay/src/extensions/<pkg>/`）均禁止直接 `import` 其他扩展（如 `hindsight_ext_<other>` 或 `@/extensions/<other>`）。虽然统一镜像会打入所有扩展源码，但部署时可能仅开启 `OMH_ENABLED_EXTENSIONS=B` 而不开启 `A`（若源码直接跨包引入会绕过 `omh-bootstrap` 的开关、`requires`、环境变量与迁移检查，并破坏将来按客户裁剪或拆包分发的能力）。跨扩展协作应通过 `manifest.requires` 声明前置依赖，借助扩展点管道、公共基础库或 HTTP/数据契约完成，禁止直接耦合源码内部。
10. **执行顺序确定性与副作用卫生**：由于管道式扩展点（`validate_*`、`filter_*`、`screen()`）通常顺序敏感，`omh-bootstrap` 先按 `manifest.requires` 拓扑排序、同级再按 `OMH_ENABLED_EXTENSIONS` 声明顺序固定执行顺序。`precheck` / `validate_*` 应只做鉴权校验、配额检查与上下文改写，不可逆副作用（如扣费入账、正式审计落库）统一后置到 `on_*_complete`，避免前一个扩展写入状态后被后续扩展拒绝导致脏数据。

## 4. 数据库选型与自动升级规范

### 4.1 控制面数据库 vs 数据面存储

- **控制/治理类扩展**（计费、RBAC、配额、审计、路由等）：**明确仅支持 PostgreSQL（含 `pg0`）**，不兼容 Oracle 等非 PG 方言。支持可选环境变量 `EXT_<PKG>_DATABASE_URL`（及可选 `EXT_<PKG>_MIGRATION_DATABASE_URL`），未配置时自动回退至 Hindsight 控制面 `HINDSIGHT_API_MIGRATION_DATABASE_URL` / `HINDSIGHT_API_DATABASE_URL`——同一套代码无缝兼容“与内核合库”“多扩展共享专库”与“每扩展独立专库”。
- **存储检索类扩展（`MemoriesExtension`）**：直连数据面目标存储（向量库/图库/搜索引擎或外部数据库），通过 `initialize()`（启动期全局 Schema/集合/索引幂等升级）与 `ensure_bank_storage(bank_id)`（按 Bank 懒初始化）实现自动升级。

### 4.2 独立版本表自管 Alembic 迁移（支持任意增删包）

若多个扩展共享内核 `alembic_version` 表，当部署组合从 `A+B` 切换为 `B+C` 时，库中遗留的 `ext_a_*` 记录会触发内核 `migrations.py` 的 `ResolutionError` 并导致内核、B 与 C 的迁移全部被静默跳过。因此，所有关系型建表扩展必须遵守：

1. 启动校验 Fail-fast：若解析到的目标数据库不是 PostgreSQL（`dialect.name != "postgresql"`），直接明确报错拒绝启动。
2. 在 `ExtensionPackageManifest` 上声明 `migration_versions` / `migration_script_location`（或 `migration_hook`），由 `OmhLifecycleBridgeHttpExtension` 在 `pg0`/数据库就绪后通过 `asyncio.to_thread` 对各包解析出的 `db_url` 运行独立 Alembic 实例，使用专属版本表 `version_table="alembic_version_ext_<pkg>"`（首个迁移 `down_revision = None`）。禁止在 `LLMRequestExtension` 或 `ModelCallExtension` 的 `on_startup()` 中直接跑库迁移（其运行早于 `pg0` 启动）。
3. 在目标 PostgreSQL 库上获取双参数 Advisory Lock `pg_try_advisory_lock(0x4F4D48, objid)`（以 `classid=0x4F4D48` 与内核的 `0` 物理隔离）。
4. 严禁跨库建立指向内核表（如 `banks`、`documents`）的物理 SQL `FOREIGN KEY`，统一改用逻辑关联字段（如 `tenant_schema` + `bank_id` 加索引）。
5. 每个迁移文件顶层都必须同时定义 `def upgrade()` 与 `def downgrade()`（即便运行时只触发升级，也需保留以便人工/灰度回滚）；禁止写 `op.execute("COMMIT")`，凡含 `CONCURRENTLY` 的 DDL 必须放在 `with op.get_context().autocommit_block():` 块内。
6. 每个扩展包的 `versions/` 目录必须无环且收拢为**单 head**（并行 PR 产生分叉时需在线性化或补 Alembic merge revision 后再合入 `main`），并遵守滚动发布 **Expand-and-Contract** 规范：`upgrade()` 中禁止出现会破坏存活旧副本的破坏性 DDL（`DROP TABLE`、`DROP COLUMN`、`RENAME COLUMN`、`RENAME TO` 或 `op.alter_column(..., new_column_name=...)`），仅在旧副本全部下线后的收缩阶段允许通过 `# omh-allow-destructive-upgrade: <reason>` 显式豁免。以上规则均由 `scripts/check_extension_hygiene.py --migration-hygiene` 在 CI 中静态强校验。

### 4.3 三轨表结构演进模型与双线交叉升级

整个仓库的 PostgreSQL Schema 演进拆分为彼此隔离、按固定顺序执行（**内核 → 扩展 → 动态数据面**）的三条轨道：

| 演进轨道 | 管理对象 | 版本追踪位置 | 并发锁与滚动发布容错 |
| :--- | :--- | :--- | :--- |
| **1. 内核 Alembic** | 上游 Hindsight 核心表（单租户位于 `public`，多租户按租户隔离于 `"<tenant_schema>"`） | `"<tenant_schema>".alembic_version`（多租户下每租户一张） | 单参数 PG Advisory Lock（`classid=0, objsubid=1`）；旧副本遇到更新版本时捕获 `ResolutionError` 跳过 |
| **2. 扩展自管 Alembic** | 各扩展包自有的静态控制面/元数据表（如 `_omh_pg_bank_sharding.bank_storage_routes`、`_omh_voice_memory.asr_usage`），支持通过 `EXT_<PKG>_DATABASE_URL` 独立分库 | `_omh_<pkg>.alembic_version_ext_<pkg>` | 双参数 PG Advisory Lock `(0x4F4D48, objid)`（`objsubid=2`）；同样捕获 `ResolutionError` 兼容滚动发布 |
| **3. 动态数据面演进** | 运行期按 Bank 动态生成表名的存储表（如 `pg-bank-sharding` 的 `<prefix>_*` 8 张分表，不能为每个 Bank 建一张 `alembic_version`） | 扩展路由表行级状态（`synced_core_revision` + 单调递增 `shard_schema_version`） | 在 `data_conn` 上通过双参数 PG Advisory Lock `(0x4F4D4853, bank_key)` 按 Bank 串行化，并在同库 `_omh_pg_bank_sharding` 中单调落盘进度 |

**为何支持双线交叉升级与跨版本跳升**：
- **仅升插件**（内核 `C1` 不变，插件连续推进 `E1 → E2 → E3`）：轨道 1 直接 $O(1)$ 跳过；轨道 2 推进 `alembic_version_ext_<pkg>`；轨道 3 在无新增 `ShardStep` 时直接 $O(1)$ 跳过，对业务分表零扰动。
- **仅升内核**（内核 `C1 → C2`，插件不变）：轨道 1 先升级租户模板表并推进 `"<schema>".alembic_version`；轨道 2 跳过；轨道 3 检测到 `synced_core_revision != core_rev` 后自动对齐全部存量分表。
- **双线同时升或跨多版本跳升**（如 `(C1, E1) → (C3, E4)`）：轨道 1 先将内核模板表升至 `C3`，轨道 2 将扩展路由表升至 `E4`（保证新状态列已就绪），轨道 3 再按单调版本号线性补跑缺失的 `ShardStep` 并由模板 Diff 统一收口。
- **停用裁剪后过段时间再重新启用**：控制面/旁路型扩展（如 `voice_memory`）随时可从 `OMH_ENABLED_EXTENSIONS` 裁掉，隔多个版本后再重新启用，其独立的 `alembic_version_ext_<pkg>` 会自动追平迁移；但对于已建过 `<prefix>_*` 分表的数据面存储扩展 `pg_bank_sharding`，**不可**通过从 `OMH_ENABLED_EXTENSIONS` 临时摘除来暂停分表（停用期间对既有分表 Bank 的写入会落进共享表，重新启用后引发脑裂），若需临时暂停并保留日后恢复能力，应保持扩展启用并把 `EXT_PG_BANK_SHARDING_MODE` 设为 `none`。
- **正式发版兼容性边界**：上述跨版本平滑升级（如 `v0.1.0 → v0.2.0` 或直接跳升 `v0.1.0 → v1.0.0`）仅针对**正式稳定版（Stable Release）**做出承诺——每次发版通过 Submodule 同时锁定内核与全部扩展版本；不保证未发版（`main` / nightly）及预发布/候选版（`alpha`/`beta`/`rc`）的升级兼容性，以便在正式稳定版切出前保留修正未发布迁移的余地。
- **CI 门禁保障**：`scripts/check_extension_hygiene.py --migration-hygiene` 守住轨道 2（独立版本表、零核心表外键、单 head、滚动发布安全 `upgrade()`）；`pg-bank-sharding` 测试守住轨道 1↔3 对齐（钉死已审计基线 `VERIFIED_UPSTREAM_ALEMBIC_HEADS`、`STORE_TABLES` 一致性校验与真实 PG 全量 `pg_catalog` 对账）。

## 5. 前端组合与运行时按需启用

- **默认单镜像 + 运行时开关**：构建期通过静态 `src/extensions/registry.ts` 将各独立扩展 UI 一并编译进 Control Plane 镜像；运行时根据 `OMH_ENABLED_EXTENSIONS`（结合 `extensionId` 与 `isVisible`）控制导航、路由与 `/api/ext/*` 可达性，与后端启用包保持一致——从 `A+B` 切换至 `B+C` 只需改配置重启，无需重新编译镜像。
- **物理目录隔离（保留未来按需裁剪能力）**：每个扩展包的前端 UI 放在各自独立目录，**严禁包间交叉引用**，以便未来真需要按客户裁剪构建时再按目录拆分而无需重构业务代码。

## 6. 统一打包与部署检查清单

1. 构建统一的 API 镜像（安装各独立 Python 扩展包与包含 `omh-bootstrap`、`omh-worker` 的 `hindsight-ext-composite`）。
2. 组装统一的 Control Plane 镜像（`apply-overlay.sh` $\rightarrow$ `npm run build`）。
3. 部署时只需配置单一总开关 `OMH_ENABLED_EXTENSIONS`，由 `omh-bootstrap` 与前端开关原子化联动生效。
