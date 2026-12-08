# Control Plane Seams & Overlay Rules

[简体中文](control-plane-seams.zh-CN.md)

Baseline: Hindsight `v1.3.1` (`upstream/hindsight/hindsight-control-plane`).

## 1. Why Build-Time Seams + Overlay

`hindsight-control-plane` (Next.js App Router, `output: 'standalone'`) has no native frontend plugin registry and hardcodes global `HINDSIGHT_CP_DATAPLANE_API_KEY` singletons in `src/lib/hindsight-client.ts`. Because upstream does not accept frontend extension seams, `oh-my-hindsight` avoids a full fork by separating:

- `control-plane/patches/*.patch`: 3–5 minimal `git apply` patches (5–15 lines each) applied to `build/hindsight-control-plane` at build time.
- `control-plane/overlay/`: Purely additive files (zero merge conflicts on upstream upgrades).

## 2. The 5 Core Seams

### Seam 1: Per-Request Auth Pass-Through (`src/lib/hindsight-client.ts`)

- **Goal**: Forward per-user/per-tenant `Authorization` headers to the dataplane across all 19 built-in `/api/*` routes without editing each route file.
- **Next.js 16 async pitfall**: In Next.js 16, `headers()` and `cookies()` from `next/headers` are **`async`**. Because `getDataplaneHeaders()` in `hindsight-client.ts` is synchronous, the patch must inject an **async `fetch` wrapper** into `lowLevelClient` and `hindsightClient`, and migrate any direct `getDataplaneHeaders()` + `fetch()` callers to an async `dataplaneFetch()` helper.
- **Rule**: Never cache user tokens at module scope; resolve per request and fall back to `HINDSIGHT_CP_DATAPLANE_API_KEY` only when no user credential is present. Prefer passing `x-omh-dataplane-authorization` from Seam 4 middleware; for Node-side custom resolution without middleware, register runtime-gated resolvers in `src/extensions/token-resolvers.ts`.

### Seam 2: Generic `HttpExtension` Proxy (`control-plane/overlay/src/app/api/ext/[...path]/route.ts`)

- **Goal**: Purely additive pass-through route forwarding `/api/ext/<subpath>` to `${DATAPLANE_URL}/ext/<subpath>` (or configured prefixes) with Seam 1 auth headers and SSE streaming support.
- **Security**: Enforce an explicit path prefix allowlist to prevent open SSRF.

### Seam 3: Bank Extension Tab Slot (`src/components/sidebar.tsx` + `src/app/[locale]/banks/[bankId]/page.tsx`)

- **Goal**: Mount bank-scoped extension views (`?view=ext-*`) without modifying core tab components.
- **Contract** (`src/extensions/registry.ts`, static registry gated at runtime by `OMH_ENABLED_EXTENSIONS`):

```ts
export interface BankExtensionTab {
  id: `ext-${string}`;
  /** Matches the package id in OMH_ENABLED_EXTENSIONS for atomic gating. */
  extensionId: string;
  label: string | Record<string, string>;
  icon: LucideIcon;
  component: ComponentType<{ bankId: string }>;
  isVisible?: (ctx: { bankId: string }) => boolean;
}
```

### Seam 4: Multi-Tenant Session Middleware (`src/middleware.ts`, optional)

- **Goal**: Allow custom OIDC/JWT/session cookie verification and `/login` bypass when auth is handled inside `control-plane` rather than an external reverse-proxy gateway.
- **Edge-safe registration**: Register handlers in `src/extensions/middleware-registry.ts` (kept free of React/UI imports and gated at runtime by `OMH_ENABLED_EXTENSIONS`). Inbound `x-omh-dataplane-authorization` headers are stripped before Seam 4 runs so clients cannot spoof dataplane credentials.

### Seam 5: Global Extension Page Slot (`src/components/bank-selector.tsx` + `src/app/[locale]/ext/[...slug]/page.tsx`)

- **Goal**: Mount cross-bank platform pages (global billing, tenant quotas, API key management) in the top header via `GLOBAL_EXTENSION_PAGES` and a purely additive `/ext/[...slug]` route.

## 3. Scope Boundaries

- **Do**: Add independent `ext-*` bank tabs, `/ext/*` global pages, custom themes/logos, and Seam 1–5 auth/proxy integration.
- **Do not**: Patch inside large upstream views (`bank-config-view.tsx`, `documents-view.tsx`, etc.) for custom fields or fine-grained button hiding. Let `OperationValidatorExtension` enforce permissions and return `403` (optionally formatted cleanly in Seam 1).

## 4. Build & Upgrade Workflow

1. Copy `upstream/hindsight/hindsight-control-plane` -> `build/hindsight-control-plane`.
2. Run `git apply --check control-plane/patches/*.patch && git apply control-plane/patches/*.patch`.
3. Copy `control-plane/overlay/*` and isolated extension UI folders into `build/hindsight-control-plane`.
4. Run `scripts/apply-overlay.sh --test --build` (or `npm ci --ignore-scripts --workspace=hindsight-clients/typescript --workspace=hindsight-control-plane && npm run build --workspace=hindsight-control-plane`).
