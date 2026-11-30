# 多扩展包自由组合与打包规范

[English](extension-composition.md)

基线版本：Hindsight `v1.3.0`（`hindsight_api/extensions/loader.py`、`hindsight_api/migrations.py`）。

## 1. 核心问题

Hindsight 每个扩展点环境变量（`HINDSIGHT_API_<TYPE>_EXTENSION`）仅支持配置单个 `module.path:ClassName`。当维护多个独立扩展包并支持按需**单选或任意多选打包**时，不同扩展包可能同时使用同一扩展点（如 `HttpExtension`、`OperationValidatorExtension`）。

## 2. 后端组合器规范（`hindsight-ext-composite`）

- **单选场景**：直接将 `HINDSIGHT_API_<TYPE>_EXTENSION` 指向该扩展包的类。
- **多选撞车场景**：将槽位指向轻量组合器（如 `hindsight_ext_composite:CompositeHttpExtension`），并通过 `HINDSIGHT_API_<TYPE>_TARGETS=pkg_a:ClassA,pkg_b:ClassB` 列出本次启用的子扩展。

### 各扩展点组合语义

1. **互斥扩展点（`TenantExtension`、`MemoriesExtension`）**：严禁多包并存；打包校验脚本一旦发现多个选中包声明同一互斥点，立即 fail-fast 报错。
2. **注册型扩展点（`HttpExtension`、`MCPExtension`）**：依次调用所有子扩展的路由/工具注册方法（各包自行保证路由前缀与工具名不冲突）。
3. **`OperationValidatorExtension`**：
   - `precheck` / `validate_*`：任一子扩展返回 `allowed=False` 即短路拦截；若返回 `ValidationResult.accept_with(...)` 改写 `contents`/`tags` 等参数，将更新后的上下文传递给下一个子扩展。
   - `on_*_complete`：广播调用所有子扩展。
   - `filter_*`：管道式收窄（上一个的输出作为下一个的输入）。
4. **`MemoryDefenseExtension`**：管道串联 `screen()`，遇 `block` 立即阻断，遇 `redact` 将脱敏后文本传入下一级。
5. **`ModelCallExtension`**：将 `record()` 与 `record_operation()` 广播转发给所有子扩展。
6. **上下文与生命周期**：`set_context()`、`on_startup()`、`on_shutdown()` 依次透传给所有子扩展。
7. **迁移目录聚合**：`@classmethod alembic_version_locations(cls)` 在内核收集迁移目录时不经 `__init__`，组合器必须直接读取 `os.getenv("HINDSIGHT_API_<TYPE>_TARGETS")`，合并去重所有子扩展的目录列表。
8. **配置隔离**：子扩展优先读取各自独立的自定义前缀环境变量（如 `EXT_BILLING_*`），或由组合器按子前缀切片分发，避免键名冲突。

## 3. 数据库迁移多分支规范

每个需要独立建表的扩展包必须遵守：

1. 首个迁移设 `down_revision = None`，并声明全局唯一 `branch_labels = ("ext_<pkg>",)`。
2. `revision` ID 带包前缀（如 `ext_billing_0001`），防止多包合并时撞车。
3. 外键依赖内核表时显式声明 `depends_on = "<core_revision>"`。

Hindsight 在服务启动及 `context.run_migration(schema)` 时会执行 `command.upgrade(alembic_cfg, "heads")`，自动在 `alembic_version` 表为每个扩展分支单独记录一行并随内核一起升级。

## 4. 前端组合规范（`gen-registry.mjs`）

- 每个扩展包的前端 UI 放在各自独立目录，**严禁多个包直接修改同一个 `registry.ts`**。
- 构建时由 `scripts/gen-registry.mjs` 读取 `ENABLED_EXTENSIONS` 环境变量，自动生成只 `import` 本次选中包的 `src/extensions/registry.ts`，确保任意单选/多选都能顺利通过 `pnpm build`。

## 5. 统一打包流水线检查清单

1. 校验互斥扩展点（`TenantExtension`、`MemoriesExtension`）无冲突。
2. `pip install` 选中的 Python 扩展包（若存在可叠加扩展点被 $\ge 2$ 个包使用，一并安装 `hindsight-ext-composite`）。
3. 组装 `build/hindsight-control-plane` $\rightarrow$ `git apply patches/*.patch` $\rightarrow$ 拷贝选中扩展 UI $\rightarrow$ 运行 `gen-registry.mjs` $\rightarrow$ `pnpm build`。
