# Hindsight 扩展点与集成规范

[English](extension-points.md)

本文档约定 `oh-my-hindsight` 与上游 `v1.3.0` Hindsight 基线（`upstream/hindsight/`）之间的集成边界与扩展规范。

## 1. 非侵入边界

- `upstream/hindsight/` 必须始终保持纯净（`git status --porcelain` 为空）。
- 后端扩展基于 Hindsight 官方 `Extension` 接口开发，以独立 Python 包形式交付与安装。
- 前端扩展在构建期将 `control-plane/patches/` 与 `control-plane/overlay/` 组装到隔离的 `build/` 工作区编译。

## 2. 后端扩展点（`EXTENSION_KINDS`）

Hindsight `v1.3.0` 在 `hindsight_api.extensions.loader.EXTENSION_KINDS` 中暴露了 8 个官方扩展点：

| 扩展点 | 环境变量 | 多包组合策略 |
| :--- | :--- | :--- |
| `TenantExtension` | `HINDSIGHT_API_TENANT_EXTENSION` | 互斥（单一身份与 Schema 真相源） |
| `MemoriesExtension` | `HINDSIGHT_API_MEMORIES_EXTENSION` | 互斥（单一存储与检索真相源） |
| `HttpExtension` | `HINDSIGHT_API_HTTP_EXTENSION` | 可叠加（组合器依次注册不同前缀路由） |
| `MCPExtension` | `HINDSIGHT_API_MCP_EXTENSION` | 可叠加（组合器依次注册不重名工具） |
| `OperationValidatorExtension` | `HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION` | 可叠加（链式校验，任一拒绝即短路） |
| `MemoryDefenseExtension` | `HINDSIGHT_API_MEMORY_DEFENSE_EXTENSION` | 可叠加（管道串联，block 短路 / redact 传递） |
| `LLMRequestExtension` | `HINDSIGHT_API_LLM_REQUEST_EXTENSION` | 可叠加（按序匹配或合并覆写） |
| `ModelCallExtension` | `HINDSIGHT_API_MODEL_CALL_EXTENSION` | 可叠加（广播分发至所有子扩展） |

### 数据库迁移规范（`alembic_version_locations`）

- 需要独立建表的扩展包必须实现 `@classmethod def alembic_version_locations(cls) -> list[str]`。
- 每个扩展包的迁移目录必须是独立的 Alembic 分支树：`down_revision = None`、唯一 `branch_labels`、带包前缀的 `revision` ID；若外键引用内核表则显式声明 `depends_on`。

## 3. Control Plane 前端扩展切口

由于 `hindsight-control-plane` 上游暂不提供原生前端扩展接口，`oh-my-hindsight` 约定以下 5 个最小编译期切口：

1. **按请求透传凭证**：在 `hindsight-client.ts` 中通过异步 `fetch` 包装动态注入用户/租户 `Authorization`（替代全局单一 Key）。
2. **通用扩展代理路由**：纯新增 `src/app/api/ext/[...path]/route.ts` 转发至后端 `HttpExtension`。
3. **Bank 扩展 Tab 槽位**：通过 `sidebar.tsx` 与 `banks/[bankId]/page.tsx` 的最小补丁挂载 `src/extensions/registry.ts` 中的 `BANK_EXTENSION_TABS`（`ext-*`）。
4. **多租户会话拦截（可选）**：在 `src/middleware.ts` 接入自定义会话校验（若由外层网关鉴权则可省略）。
5. **全局扩展页面槽位**：在 `bank-selector.tsx` 顶栏挂载 `GLOBAL_EXTENSION_PAGES`，配合纯新增路由 `src/app/[locale]/ext/[...slug]/page.tsx`。
