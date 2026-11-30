# Multi-Package Extension Composition & Packaging

[简体中文](extension-composition.zh-CN.md)

Baseline: Hindsight `v1.3.0` (`hindsight_api/extensions/loader.py`, `hindsight_api/migrations.py`).

## 1. Problem

Hindsight binds a single `module.path:ClassName` per `HINDSIGHT_API_<TYPE>_EXTENSION` env var. When multiple independent extension packages are built and selected in arbitrary combinations (single package or any subset of N packages), two packages may target the same extension point (e.g., `HttpExtension` or `OperationValidatorExtension`).

## 2. Backend Composition (`hindsight-ext-composite`)

- **Single package selected**: Point `HINDSIGHT_API_<TYPE>_EXTENSION` directly to that package's class.
- **Multiple packages sharing a composable extension point**: Point `HINDSIGHT_API_<TYPE>_EXTENSION` to a lightweight composite wrapper (e.g., `hindsight_ext_composite:CompositeHttpExtension`) and list targets in `HINDSIGHT_API_<TYPE>_TARGETS=pkg_a:ClassA,pkg_b:ClassB`.

### Composition Rules

1. **Exclusive points (`TenantExtension`, `MemoriesExtension`)**: Never composed; build validation must fail-fast if >1 enabled package claims either point.
2. **Registration points (`HttpExtension`, `MCPExtension`)**: Invoke `get_router` / `register_routes` / `register_tools` sequentially on all children (keep route prefixes & tool names disjoint).
3. **`OperationValidatorExtension`**:
   - `precheck` / `validate_*`: Short-circuit on first `ValidationResult` with `allowed=False`; if `accept_with(...)` enriches fields (`contents`, `tags`, `tags_match`, `tag_groups`), propagate enriched context to subsequent children.
   - `on_*_complete`: Broadcast to all children.
   - `filter_*`: Pipeline output of each child into the next.
4. **`MemoryDefenseExtension`**: Pipeline `screen()`; short-circuit on `block`, pass redacted `content` to the next child on `redact`.
5. **`ModelCallExtension`**: Fan-out `record()` and `record_operation()` to all children.
6. **Context & Lifecycle**: `set_context()`, `on_startup()`, and `on_shutdown()` forward to every child.
7. **Migrations**: `@classmethod alembic_version_locations(cls)` is called without instantiation, so the composite class must read `os.getenv("HINDSIGHT_API_<TYPE>_TARGETS")` directly and return the deduplicated union of children's locations.
8. **Config isolation**: Each sub-extension should read its own custom env prefix (e.g., `EXT_BILLING_*`) or a dedicated sub-prefix stripped by the composite.

## 3. Database Migration Rules

Every extension owning tables must follow:

1. `down_revision = None` and a unique `branch_labels = ("ext_<pkg>",)`.
2. Globally unique, package-prefixed `revision` IDs (e.g., `ext_billing_0001`).
3. Explicit `depends_on = "<core_revision>"` when foreign-keying core Hindsight tables.

Hindsight runs `command.upgrade(alembic_cfg, "heads")` across core + all extension branches on startup and schema provisioning, tracking each branch independently in `alembic_version`.

## 4. Frontend Composition (`gen-registry.mjs`)

- Each extension package places its UI under an isolated folder (`extensions/<pkg>/ui/` or `control-plane/overlay/src/extensions/<pkg>/`) and **never edits a shared `registry.ts`**.
- At build time, `scripts/gen-registry.mjs` reads `ENABLED_EXTENSIONS` and generates `src/extensions/registry.ts` importing **only** the selected packages, guaranteeing `pnpm build` succeeds for any subset of packages.

## 5. Unified Packaging Checklist

1. Validate mutual exclusion (`TenantExtension`, `MemoriesExtension`).
2. `pip install` enabled Python extension packages (plus `hindsight-ext-composite` if any composable point has $\ge 2$ targets).
3. Assemble `build/hindsight-control-plane`, apply `control-plane/patches/*.patch`, copy enabled frontend extensions, run `gen-registry.mjs`, and run `pnpm build`.
