# Control Plane 前端切口与 Overlay 规范

[English](control-plane-seams.md)

基线版本：Hindsight `v1.3.1`（`upstream/hindsight/hindsight-control-plane`）。

## 1. 为什么采用编译期切口 + Overlay

`hindsight-control-plane`（Next.js App Router，`output: 'standalone'`）没有原生前端插件注册表，且在 `src/lib/hindsight-client.ts` 中写死了全局单例 `HINDSIGHT_CP_DATAPLANE_API_KEY`。在上游暂不引入前端扩展切口的约束下，`oh-my-hindsight` 通过以下分离避免完整 Fork：

- `control-plane/patches/*.patch`：3～5 个极小 `git apply` 补丁（每处 5～15 行），在构建期打入 `build/hindsight-control-plane`。
- `control-plane/overlay/`：纯新增文件，升级上游时零冲突。

## 2. 五大核心切口

### 切口 1：按请求透传租户 / 用户凭证（`src/lib/hindsight-client.ts`）

- **目标**：在不改动官方 19 个 `/api/*` Route 文件的前提下，让现有页面与扩展页面均以当前用户凭证访问后端。
- **Next.js 16 异步陷阱**：Next.js 16 中 `headers()` 与 `cookies()` 均为 **`async`**。由于原生 `getDataplaneHeaders()` 是同步函数，补丁必须为 `lowLevelClient` 与 `hindsightClient` 注入**异步 `fetch` 包装**，并将少数直接调用 `getDataplaneHeaders()` + `fetch()` 的路由迁移为异步 `dataplaneFetch()`。
- **约束**：严禁在模块级缓存用户凭证，仅在每次请求作用域内解析，无用户凭证时才回退 `HINDSIGHT_CP_DATAPLANE_API_KEY`。优先由切口 4 中间件在请求头注入 `x-omh-dataplane-authorization`；若需在无中间件时于 Node 侧解析凭证，可在 `src/extensions/token-resolvers.ts` 注册受 `OMH_ENABLED_EXTENSIONS` 控制的解析器。

### 切口 2：通用 `HttpExtension` 转发代理（`control-plane/overlay/src/app/api/ext/[...path]/route.ts`）

- **目标**：纯新增转发路由，将 `/api/ext/<subpath>` 透传至 `${DATAPLANE_URL}/ext/<subpath>`，复用切口 1 凭证并支持 SSE 流式响应。
- **安全边界**：在代理入口强制校验路径前缀白名单，防止开放转发引发 SSRF。

### 切口 3：Bank 扩展 Tab 槽位（`src/components/sidebar.tsx` + `src/app/[locale]/banks/[bankId]/page.tsx`）

- **目标**：在不侵入官方核心 Tab 组件的前提下，挂载 `ext-*` 扩展视图。
- **接口契约**（`src/extensions/registry.ts`，静态注册清单，运行时受 `OMH_ENABLED_EXTENSIONS` 控制显隐）：

```ts
export interface BankExtensionTab {
  id: `ext-${string}`;
  /** 对应 OMH_ENABLED_EXTENSIONS 中的包 id，实现前后端原子开关 */
  extensionId: string;
  label: string | Record<string, string>;
  icon: LucideIcon;
  component: ComponentType<{ bankId: string }>;
  isVisible?: (ctx: { bankId: string }) => boolean;
}
```

### 切口 4：多租户会话拦截（`src/middleware.ts`，可选）

- **目标**：当登录态由 `control-plane` 自身承担（而非外层反向代理网关）时，在 `middleware.ts` 接入自定义会话校验与 `/login` 放行。
- **Edge 安全注册入口**：将校验处理器注册在纯逻辑的 `src/extensions/middleware-registry.ts`（严禁引入 React/UI 依赖，运行时受 `OMH_ENABLED_EXTENSIONS` 门控）。入口会自动剥离客户端伪造的 `x-omh-dataplane-authorization` 请求头。

### 切口 5：跨 Bank 全局扩展页面槽位（`src/components/bank-selector.tsx` + `src/app/[locale]/ext/[...slug]/page.tsx`）

- **目标**：在顶栏挂载 `GLOBAL_EXTENSION_PAGES`，配合纯新增 `/ext/[...slug]` 路由承载全局用量账单、租户配额、API Key 管理等平台级页面。

## 3. 范围边界约定

- **推荐做**：新增独立 `ext-*` Bank Tab、`/ext/*` 全局页面、品牌主题定制与切口 1～5 鉴权/代理集成。
- **不建议做**：修改官方大型业务组件（如 `bank-config-view.tsx`、`documents-view.tsx`）内部结构或隐藏细粒度按钮；按钮权限统一由后端 `OperationValidatorExtension` 返回 `403` 兜底（可在切口 1 统一美化提示）。

## 4. 构建与升级工作流

1. 拷贝 `upstream/hindsight/hindsight-control-plane` 至 `build/hindsight-control-plane`。
2. 执行 `git apply --check control-plane/patches/*.patch && git apply control-plane/patches/*.patch`。
3. 拷贝 `control-plane/overlay/*` 与各独立扩展前端目录至 `build/hindsight-control-plane`。
4. 执行 `scripts/apply-overlay.sh --test --build`（或 `npm ci --ignore-scripts --workspace=hindsight-clients/typescript --workspace=hindsight-control-plane && npm run build --workspace=hindsight-control-plane`）。
