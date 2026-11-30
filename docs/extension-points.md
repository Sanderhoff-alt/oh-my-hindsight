# Hindsight Extension Points & Integration Rules

[简体中文](extension-points.zh-CN.md)

This document defines the shared integration rules between `oh-my-hindsight` and the upstream `v1.3.0` Hindsight baseline (`upstream/hindsight`).

## 1. Non-Invasive Boundary

- `upstream/hindsight/` must remain completely clean (`git status --porcelain` is empty).
- Backend extensions implement Hindsight's official `Extension` interfaces and install as independent Python packages.
- Frontend enhancements assemble into `build/` at image build time using minimal patches (`control-plane/patches/`) and purely additive files (`control-plane/overlay/`).

## 2. Backend Extension Points (`EXTENSION_KINDS`)

Hindsight `v1.3.0` exposes 8 official extension points in `hindsight_api.extensions.loader.EXTENSION_KINDS`:

| Extension Point | Env Prefix | Multi-Package Composition |
| :--- | :--- | :--- |
| `TenantExtension` | `HINDSIGHT_API_TENANT_EXTENSION` | Exclusive (single source of truth) |
| `MemoriesExtension` | `HINDSIGHT_API_MEMORIES_EXTENSION` | Exclusive (single source of truth) |
| `HttpExtension` | `HINDSIGHT_API_HTTP_EXTENSION` | Composable via composite wrapper |
| `MCPExtension` | `HINDSIGHT_API_MCP_EXTENSION` | Composable via composite wrapper |
| `OperationValidatorExtension` | `HINDSIGHT_API_OPERATION_VALIDATOR_EXTENSION` | Composable (chain / short-circuit reject) |
| `MemoryDefenseExtension` | `HINDSIGHT_API_MEMORY_DEFENSE_EXTENSION` | Composable (pipeline / block short-circuit) |
| `LLMRequestExtension` | `HINDSIGHT_API_LLM_REQUEST_EXTENSION` | Composable (first-match / ordered chain) |
| `ModelCallExtension` | `HINDSIGHT_API_MODEL_CALL_EXTENSION` | Composable (fan-out broadcast) |

### Database Migrations (`alembic_version_locations`)

- Extensions owning database tables must expose `@classmethod def alembic_version_locations(cls) -> list[str]`.
- Each extension migration tree must be an independent Alembic branch (`down_revision = None`, unique `branch_labels`, package-prefixed `revision` IDs, and `depends_on` when referencing core tables).

## 3. Control Plane Extension Seams

`hindsight-control-plane` provides no native frontend plugin registry. `oh-my-hindsight` defines 5 minimal build-time seams:

1. **Per-request auth pass-through**: Async `fetch` wrapper in `hindsight-client.ts` (injecting per-request user/tenant credentials).
2. **Generic `HttpExtension` proxy**: Purely additive `src/app/api/ext/[...path]/route.ts`.
3. **Bank extension tab slot**: `src/extensions/registry.ts` (`BANK_EXTENSION_TABS`) mounted via minimal patches in `sidebar.tsx` and `banks/[bankId]/page.tsx`.
4. **Multi-tenant session middleware (optional)**: Minimal auth hook in `src/middleware.ts` when not delegated to an external gateway.
5. **Global extension page slot**: `GLOBAL_EXTENSION_PAGES` in `bank-selector.tsx` paired with `src/app/[locale]/ext/[...slug]/page.tsx`.
