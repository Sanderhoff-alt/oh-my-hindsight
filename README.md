<a id="top"></a>

<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.svg">
  <img alt="oh-my-hindsight — Non-invasive, composable extension platform for Hindsight" src="docs/assets/hero-light.svg" width="100%">
</picture>

<p>
  <a href="https://github.com/Sanderhoff-alt/oh-my-hindsight/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/Sanderhoff-alt/oh-my-hindsight/ci.yml?branch=main&style=flat-square&label=CI&labelColor=21262d&color=059669"></a>&nbsp;
  <a href="https://github.com/vectorize-io/hindsight/releases/tag/v1.4.0"><img alt="Hindsight Baseline" src="https://img.shields.io/badge/Hindsight-v1.4.0-2563eb?style=flat-square&labelColor=21262d"></a>&nbsp;
  <a href="#engineering-principles"><img alt="Upstream Edits" src="https://img.shields.io/badge/upstream%20edits-0-059669?style=flat-square&labelColor=21262d"></a>&nbsp;
  <a href="docker/Dockerfile"><img alt="Docker" src="https://img.shields.io/badge/docker-multi--stage-0284c7?style=flat-square&labelColor=21262d"></a>&nbsp;
  <a href="LICENSE"><img alt="License: MITNC-1.0" src="https://img.shields.io/badge/License-MITNC--1.0-dc2626?style=flat-square&labelColor=21262d"></a>
</p>

<p>
  <strong>English</strong> &nbsp;·&nbsp; <a href="README.zh-CN.md">简体中文</a>
</p>

<p>
  <a href="#architecture">Architecture</a> &nbsp;·&nbsp;
  <a href="#current-status">Status</a> &nbsp;·&nbsp;
  <a href="#quick-start">Quick Start</a> &nbsp;·&nbsp;
  <a href="#documentation">Docs</a> &nbsp;·&nbsp;
  <a href="#engineering-principles">Principles</a> &nbsp;·&nbsp;
  <a href="#contributing">Contributing</a>
</p>

</div>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/bento-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/bento-light.svg">
    <img alt="oh-my-hindsight Key Capabilities" src="docs/assets/bento-light.svg" width="100%">
  </picture>
</p>

## Architecture

Layered non-invasive wiring from Control Plane and clients through `omh-bootstrap` and `hindsight-ext-composite` into isolated `_omh_*` PostgreSQL schemas and external services.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
    <img alt="oh-my-hindsight System Architecture" src="docs/assets/architecture-light.svg" width="100%">
  </picture>
</p>

## Current Status

> [!NOTE]
> **Upstream Baseline**: Hindsight [`v1.4.0`](https://github.com/vectorize-io/hindsight/releases/tag/v1.4.0).
>
> **Upgrade Compatibility**: Guaranteed across stable releases (e.g., `v0.1.0 → v0.2.0` or directly `v0.1.0 → v1.0.0`, where each release pins both the core Hindsight submodule and all extensions); unreleased `main`, nightly, and pre-release / RC tags (`alpha`/`beta`/`rc`) do not carry upgrade-compatibility guarantees.

| Component | Status | Capabilities | Docs |
| :--- | :---: | :--- | :--- |
| [**hindsight-ext-composite**](extensions/hindsight-ext-composite/README.md) | ![Ready](https://img.shields.io/badge/Ready-059669?style=flat-square) | `omh-bootstrap` & `omh-worker`, 6 composites, manifest `file_parsers`, lifecycle bridge, PG migrations | [README](extensions/hindsight-ext-composite/README.md)&nbsp;·&nbsp;[Spec](docs/extension-composition.md) |
| [**pg-bank-sharding**](extensions/pg-bank-sharding/README.md) | ![Phase 1](https://img.shields.io/badge/Phase%201-2563eb?style=flat-square) | Per-bank PG shard router (`MemoriesExtension`), template-diff sync, sharding-aware admin CLI | [README](extensions/pg-bank-sharding/README.md)&nbsp;·&nbsp;[Deploy](extensions/pg-bank-sharding/DEPLOYMENT.md)&nbsp;·&nbsp;[Usage](extensions/pg-bank-sharding/USAGE.md) |
| [**voice-memory**](extensions/voice-memory/README.md) | ![Phase 1](https://img.shields.io/badge/Phase%201-2563eb?style=flat-square) | Qianfan `topspeed` ASR `FileParser` (`wav`/`mp3`/`m4a`), `asr_usage` ledger, `/ext/voice` APIs, Grafana | [README](extensions/voice-memory/README.md)&nbsp;·&nbsp;[Deploy](extensions/voice-memory/DEPLOYMENT.md)&nbsp;·&nbsp;[Usage](extensions/voice-memory/USAGE.md) |

## Quick Start

### 1. Clone & Initialize Submodule

```sh
git clone https://github.com/Sanderhoff-alt/oh-my-hindsight.git
cd oh-my-hindsight
git submodule update --init
```

### 2. Build & Run Unified Standalone Image

```sh
# Build slim standalone image (API + all extensions + patched Control Plane)
docker build -f docker/Dockerfile --target standalone \
  --build-arg INCLUDE_LOCAL_MODELS=false \
  --build-arg PRELOAD_ML_MODELS=false \
  -t omh-standalone:local .

# Run on embedded pg0 with active extensions toggled via OMH_ENABLED_EXTENSIONS
docker run --rm -p 8888:8888 -p 9999:9999 \
  -e OMH_ENABLED_EXTENSIONS="pg_bank_sharding,voice_memory" \
  -e HINDSIGHT_API_FILE_PARSER="qianfan_asr,markitdown" \
  -e EXT_VOICE_MEMORY_QIANFAN_API_KEY="<your-qianfan-token>" \
  -e HINDSIGHT_API_LLM_PROVIDER=openai \
  -e HINDSIGHT_API_LLM_API_KEY="<your-llm-key>" \
  omh-standalone:local
```

> [!TIP]
> **Endpoints**: API `http://localhost:8888` · Control Plane `http://localhost:9999` · ASR Usage `/ext/voice/v1/banks/{bank_id}/asr-usage`
>
> For production PostgreSQL, distributed `omh-worker` clusters, and Grafana setup, see the [pg-bank-sharding](extensions/pg-bank-sharding/DEPLOYMENT.md) and [voice-memory](extensions/voice-memory/DEPLOYMENT.md) deployment guides.

### 3. Run Local Audits & Extension Tests

```sh
# Non-invasive submodule, Control Plane patch, and cross-extension import audit
bash ci/audit-non-invasive.sh

# Backend extension test suites
uv --directory extensions/hindsight-ext-composite run pytest
uv --directory extensions/pg-bank-sharding run pytest
uv --directory extensions/voice-memory run pytest
```

## Documentation

| Category | Document | English | 简体中文 |
| :--- | :--- | :--- | :--- |
| **Architecture** | Hindsight Extension Points & Integration Rules | [extension-points.md](docs/extension-points.md) | [extension-points.zh-CN.md](docs/extension-points.zh-CN.md) |
| **Architecture** | Control Plane Seams & Overlay Rules | [control-plane-seams.md](docs/control-plane-seams.md) | [control-plane-seams.zh-CN.md](docs/control-plane-seams.zh-CN.md) |
| **Architecture** | Multi-Package Composition & Packaging | [extension-composition.md](docs/extension-composition.md) | [extension-composition.zh-CN.md](docs/extension-composition.zh-CN.md) |
| **Extension** | `hindsight-ext-composite` | [README](extensions/hindsight-ext-composite/README.md) | [README](extensions/hindsight-ext-composite/README.zh-CN.md) |
| **Extension** | `pg-bank-sharding` | [README](extensions/pg-bank-sharding/README.md) · [Deploy](extensions/pg-bank-sharding/DEPLOYMENT.md) · [Usage](extensions/pg-bank-sharding/USAGE.md) · [Design](extensions/pg-bank-sharding/DESIGN.md) | [README](extensions/pg-bank-sharding/README.zh-CN.md) · [部署](extensions/pg-bank-sharding/DEPLOYMENT.zh-CN.md) · [使用](extensions/pg-bank-sharding/USAGE.zh-CN.md) · [设计](extensions/pg-bank-sharding/DESIGN.zh-CN.md) |
| **Extension** | `voice-memory` | [README](extensions/voice-memory/README.md) · [Deploy](extensions/voice-memory/DEPLOYMENT.md) · [Usage](extensions/voice-memory/USAGE.md) · [Design](extensions/voice-memory/DESIGN.md) | [README](extensions/voice-memory/README.zh-CN.md) · [部署](extensions/voice-memory/DEPLOYMENT.zh-CN.md) · [使用](extensions/voice-memory/USAGE.zh-CN.md) · [设计](extensions/voice-memory/DESIGN.zh-CN.md) |

## Directory Structure

```text
extensions/              Independent backend/frontend extension packages
control-plane/
  patches/               Minimal build-time patches for upstream control-plane seams
  overlay/               Purely additive control-plane files (proxies, registry, UI)
docs/                    Shared architecture conventions and vector diagram assets
docker/                  Unified multi-stage Dockerfile, bake config, and /app/omh-bin wrappers
ci/                      CI scripts, compliance checks, and test helpers
scripts/                 Workspace assembly, hygiene gates, and packaging scripts
upstream/hindsight/      Read-only official Hindsight submodule pinned to v1.4.0
build/                   Generated build workspace (git-ignored)
```

## Engineering Principles

| Principle | Rule |
| :--- | :--- |
| **Keep upstream untouched** | Prefer Hindsight's official `Extension` interfaces, minimal build-time patches + overlays for `hindsight-control-plane`, public APIs, and standalone services. |
| **Evaluate mature OSS first** | Before building major features, evaluate widely adopted, actively maintained open-source projects as core building blocks (fit, license, maintenance cost, pinned-version compatibility). |
| **Stay focused** | Keep extension scope tight; handle unrelated upstream issues separately. |
| **Review feedback critically** | Evaluate review feedback against the code, objective, and scope. Respectfully challenge feedback with evidence; fix valid in-scope issues and track valid out-of-scope items separately. |
| **Bilingual root docs** | Keep top-level project docs in both English and Simplified Chinese; keep extension-specific docs inside each extension directory. |

## Contributing

Write issue titles, pull request titles/descriptions, and git commit messages in English.

### Git Commit Convention

- Use a concise Conventional Commits subject line (`type(scope): summary`, or `type: summary` for repo-wide changes), followed by a blank line.
- Provide a detailed body explaining the background/problem and key changes; substantive changes should not be subject-only.
- Keep every line (subject and body) at most **80 characters** wide (except long URLs or raw commands/logs where wrapping would break integrity).

### Pull Request Convention

- Follow [the pull request template](.github/pull_request_template.md) in the style of a concise design document.
- Prefer Mermaid diagrams, tables, and structured formulas over walls of prose, and verify GitHub rendering before requesting review.

### CI Principles

- **Non-invasive compliance audit:** Verify in CI that `upstream/hindsight/` remains pristine (`git status --porcelain` is empty) and all `control-plane/patches/*.patch` apply cleanly.
- **Explicit coverage boundaries:** Test jobs may be split to fit runner resource limits; unavailable or skipped checks must be reported explicitly, not counted as passing.
- **Isolation from upstream exclusions:** If upstream tests exclude known failures, extension tests must run in dedicated steps with zero exclusions and never share that list.
- **Behavioral test expectations:** Substantive backend and frontend changes should add or update behavioral tests in the same PR—covering user-facing behavior, state transitions, access/safety boundaries, API contracts, and bug regressions—rather than fragile snapshots, styling assertions, or trivial static declarations.

## License

This repository is licensed under the [MIT + NO CLAUDE License (`MITNC-1.0`)](LICENSE) (`LicenseRef-MITNC-1.0`). The upstream submodule under `upstream/hindsight/` retains its original upstream license.

---

<p align="center">
  Built non-invasively on Hindsight v1.4.0 &nbsp;·&nbsp; <a href="#top">Back to top ↑</a>
</p>
