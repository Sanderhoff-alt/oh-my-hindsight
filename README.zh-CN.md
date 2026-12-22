<a id="top"></a>

<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.svg">
  <img alt="oh-my-hindsight — 面向 Hindsight 的非侵入式、可自由组合扩展平台" src="docs/assets/hero-light.svg" width="100%">
</picture>

<p>
  <a href="https://github.com/Sanderhoff-alt/oh-my-hindsight/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/Sanderhoff-alt/oh-my-hindsight/ci.yml?branch=main&style=flat-square&label=CI&labelColor=21262d&color=059669"></a>&nbsp;
  <a href="https://github.com/vectorize-io/hindsight/releases/tag/v1.4.0"><img alt="Hindsight 基线" src="https://img.shields.io/badge/Hindsight-v1.4.0-2563eb?style=flat-square&labelColor=21262d"></a>&nbsp;
  <a href="#工程原则"><img alt="上游改动" src="https://img.shields.io/badge/%E4%B8%8A%E6%B8%B8%E6%94%B9%E5%8A%A8-0-059669?style=flat-square&labelColor=21262d"></a>&nbsp;
  <a href="docker/Dockerfile"><img alt="Docker" src="https://img.shields.io/badge/docker-multi--stage-0284c7?style=flat-square&labelColor=21262d"></a>&nbsp;
  <a href="LICENSE"><img alt="License: MITNC-1.0" src="https://img.shields.io/badge/License-MITNC--1.0-dc2626?style=flat-square&labelColor=21262d"></a>
</p>

<p>
  <a href="README.md">English</a> &nbsp;·&nbsp; <strong>简体中文</strong>
</p>

<p>
  <a href="#整体架构">整体架构</a> &nbsp;·&nbsp;
  <a href="#当前状态">当前状态</a> &nbsp;·&nbsp;
  <a href="#快速开始">快速开始</a> &nbsp;·&nbsp;
  <a href="#文档导航">文档导航</a> &nbsp;·&nbsp;
  <a href="#工程原则">工程原则</a> &nbsp;·&nbsp;
  <a href="#贡献指南">贡献指南</a>
</p>

</div>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/bento-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/bento-light.svg">
    <img alt="oh-my-hindsight 核心能力矩阵" src="docs/assets/bento-light.svg" width="100%">
  </picture>
</p>

## 整体架构

从客户端与 Control Plane 覆盖层出发，经由 `omh-bootstrap` 与 `hindsight-ext-composite` 透明接入零修改 Hindsight 内核、独立 `_omh_*` PostgreSQL Schema 及外部服务。

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
    <img alt="oh-my-hindsight 整体系统架构" src="docs/assets/architecture-light.svg" width="100%">
  </picture>
</p>

## 当前状态

> [!NOTE]
> **适配基线**：Hindsight [`v1.4.0`](https://github.com/vectorize-io/hindsight/releases/tag/v1.4.0)。
>
> **升级兼容性**：承诺正式稳定版（Stable Release）之间的平滑升级（如 `v0.1.0 → v0.2.0` 或直接跳升 `v0.1.0 → v1.0.0`，每次发版通过 Submodule 同时锁定内核与全部扩展版本）；不保证未发版（`main` / nightly）及预发布/候选版（`alpha`/`beta`/`rc`）的升级兼容性。

| 模块 | 状态 | 核心能力 | 文档 |
| :--- | :---: | :--- | :--- |
| [**hindsight-ext-composite**](extensions/hindsight-ext-composite/README.zh-CN.md) | ![已实现](https://img.shields.io/badge/%E5%B7%B2%E5%AE%9E%E7%8E%B0-059669?style=flat-square) | `omh-bootstrap` 与 `omh-worker`、6 类组合器、`file_parsers` 注册、生命周期桥与 PG 迁移 | [README](extensions/hindsight-ext-composite/README.zh-CN.md)&nbsp;·&nbsp;[规范](docs/extension-composition.zh-CN.md) |
| [**pg-bank-sharding**](extensions/pg-bank-sharding/README.zh-CN.md) | ![Phase 1](https://img.shields.io/badge/Phase%201-2563eb?style=flat-square) | PostgreSQL 按 Bank 分表路由（`MemoriesExtension`）、模板差分同步与分表运维 CLI | [README](extensions/pg-bank-sharding/README.zh-CN.md)&nbsp;·&nbsp;[部署](extensions/pg-bank-sharding/DEPLOYMENT.zh-CN.md)&nbsp;·&nbsp;[使用](extensions/pg-bank-sharding/USAGE.zh-CN.md) |
| [**voice-memory**](extensions/voice-memory/README.zh-CN.md) | ![Phase 1](https://img.shields.io/badge/Phase%201-2563eb?style=flat-square) | 千帆极速版 ASR `FileParser`（`wav`/`mp3`/`m4a`）、`asr_usage` 台账、`/ext/voice` 接口与看板 | [README](extensions/voice-memory/README.zh-CN.md)&nbsp;·&nbsp;[部署](extensions/voice-memory/DEPLOYMENT.zh-CN.md)&nbsp;·&nbsp;[使用](extensions/voice-memory/USAGE.zh-CN.md) |

## 快速开始

### 1. 克隆仓库并初始化上游 Submodule

```sh
git clone https://github.com/Sanderhoff-alt/oh-my-hindsight.git
cd oh-my-hindsight
git submodule update --init
```

### 2. 构建并启动统一 Standalone 镜像

```sh
# 构建精简版 standalone 镜像（API + 全部扩展 + 补丁版 Control Plane）
docker build -f docker/Dockerfile --target standalone \
  --build-arg INCLUDE_LOCAL_MODELS=false \
  --build-arg PRELOAD_ML_MODELS=false \
  -t omh-standalone:local .

# 基于内嵌 pg0 启动，并通过 OMH_ENABLED_EXTENSIONS 按需开启扩展
docker run --rm -p 8888:8888 -p 9999:9999 \
  -e OMH_ENABLED_EXTENSIONS="pg_bank_sharding,voice_memory" \
  -e HINDSIGHT_API_FILE_PARSER="qianfan_asr,markitdown" \
  -e EXT_VOICE_MEMORY_QIANFAN_API_KEY="<your-qianfan-token>" \
  -e HINDSIGHT_API_LLM_PROVIDER=openai \
  -e HINDSIGHT_API_LLM_API_KEY="<your-llm-key>" \
  omh-standalone:local
```

> [!TIP]
> **可用端点**：API `http://localhost:8888` · Control Plane `http://localhost:9999` · 语音用量 `/ext/voice/v1/banks/{bank_id}/asr-usage`
>
> 生产级外部 PostgreSQL、独立 `omh-worker` 集群与 Grafana 监控配置，请参阅 [pg-bank-sharding](extensions/pg-bank-sharding/DEPLOYMENT.zh-CN.md) 与 [voice-memory](extensions/voice-memory/DEPLOYMENT.zh-CN.md) 部署指南。

### 3. 本地运行合规审计与扩展测试

```sh
# 校验上游零改动、Control Plane 补丁兼容性与跨扩展导入隔离
bash ci/audit-non-invasive.sh

# 运行各后端扩展包测试套件
uv --directory extensions/hindsight-ext-composite run pytest
uv --directory extensions/pg-bank-sharding run pytest
uv --directory extensions/voice-memory run pytest
```

## 文档导航

| 分类 | 文档 | 简体中文 | English |
| :--- | :--- | :--- | :--- |
| **架构规范** | Hindsight 扩展点与集成规范 | [extension-points.zh-CN.md](docs/extension-points.zh-CN.md) | [extension-points.md](docs/extension-points.md) |
| **架构规范** | Control Plane 前端切口与 Overlay 规范 | [control-plane-seams.zh-CN.md](docs/control-plane-seams.zh-CN.md) | [control-plane-seams.md](docs/control-plane-seams.md) |
| **架构规范** | 多扩展包自由组合与打包规范 | [extension-composition.zh-CN.md](docs/extension-composition.zh-CN.md) | [extension-composition.md](docs/extension-composition.md) |
| **扩展包** | `hindsight-ext-composite` | [README](extensions/hindsight-ext-composite/README.zh-CN.md) | [README](extensions/hindsight-ext-composite/README.md) |
| **扩展包** | `pg-bank-sharding` | [README](extensions/pg-bank-sharding/README.zh-CN.md) · [部署](extensions/pg-bank-sharding/DEPLOYMENT.zh-CN.md) · [使用](extensions/pg-bank-sharding/USAGE.zh-CN.md) · [设计](extensions/pg-bank-sharding/DESIGN.zh-CN.md) | [README](extensions/pg-bank-sharding/README.md) · [Deploy](extensions/pg-bank-sharding/DEPLOYMENT.md) · [Usage](extensions/pg-bank-sharding/USAGE.md) · [Design](extensions/pg-bank-sharding/DESIGN.md) |
| **扩展包** | `voice-memory` | [README](extensions/voice-memory/README.zh-CN.md) · [部署](extensions/voice-memory/DEPLOYMENT.zh-CN.md) · [使用](extensions/voice-memory/USAGE.zh-CN.md) · [设计](extensions/voice-memory/DESIGN.zh-CN.md) | [README](extensions/voice-memory/README.md) · [Deploy](extensions/voice-memory/DEPLOYMENT.md) · [Usage](extensions/voice-memory/USAGE.md) · [Design](extensions/voice-memory/DESIGN.md) |

## 目录结构

```text
extensions/              独立的后端与前端扩展包
control-plane/
  patches/               针对上游 control-plane 的最小编译期切口补丁
  overlay/               纯新增的前端覆盖文件（通用代理、注册表、扩展页面）
docs/                    共享架构规范与矢量图资源
docker/                  统一多阶段 Dockerfile、Bake 配置与 /app/omh-bin 入口包装器
ci/                      CI 脚本、非侵入合规审计与测试辅助工具
scripts/                 构建工作区组装、卫生门禁与多扩展包打包脚本
upstream/hindsight/      指向固定版本的官方 Hindsight 只读 submodule
build/                   构建时生成的隔离工作区（Git 忽略）
```

## 工程原则

| 原则 | 约束 |
| :--- | :--- |
| **不修改上游内核** | 优先使用官方 `Extension` 扩展点、`hindsight-control-plane` 编译期最小 Patch + Overlay 覆盖层、公开 API 和独立服务。 |
| **优先评估成熟开源方案** | 实现重大功能前，优先评估广泛使用且持续维护的开源项目能否作为核心支撑（综合功能适配、许可证、维护成本和固定版本兼容性）。 |
| **保持扩展范围聚焦** | 聚焦当前扩展边界；无关的上游问题单独处理。 |
| **审慎评估评审意见** | 根据代码、变更目标和既定范围审慎评估评审意见，鼓励基于证据质疑；修复当前变更引入的有效问题，将有效但超出范围的问题单独跟进。 |
| **双语文档** | 仓库级核心文档保持英文和简体中文双语；各扩展专属内容放在对应扩展目录中。 |

## 贡献指南

请使用英文撰写 Issue 标题、Pull Request 标题与描述以及 Git 提交信息。

### Git 提交信息规范

- 使用简洁的 Conventional Commits 标题行（`type(scope): summary`，全仓库范围变更可使用 `type: summary`），并与正文之间保留一个空行。
- 正文须内容详细，说明问题或背景以及关键变更；实质性变更不应只有标题行。
- 每行（含标题行与正文）长度不超过 **80 个字符**（仅长 URL 或原始命令/日志等换行会破坏完整性的场景可豁免）。

### Pull Request 描述规范

- 参照 [Pull Request 模板](.github/pull_request_template.md)按设计文档风格撰写：讲清楚背景与问题、设计思路、关键决策与取舍以及验证方式。
- 优先使用 Mermaid 图表、对比表格与必要公式，提交评审前确认在 GitHub 页面渲染正常。

### CI 原则

- **非侵入合规审计**：CI 中强校验 `upstream/hindsight/` 保持纯净（`git status --porcelain` 为空），且所有 `control-plane/patches/*.patch` 均可通过 `git apply --check`。
- **诚实披露覆盖边界**：可以拆分任务以适应 runner 资源限制；无法运行或被跳过的检查必须显式报告，不能计为通过。
- **扩展测试与上游排除相互隔离**：若上游测试存在已知失败排除清单，扩展测试必须在独立步骤中零排除运行，绝不共用该清单。
- **行为测试要求**：实质性的前后端变更应在同一 PR 中同步新增或更新行为测试，覆盖用户可见行为、状态流转、权限与安全边界、API 契约及缺陷回归，避免脆弱的快照、样式断言或无意义的静态声明测试。

## 许可证

本仓库采用 [MIT + NO CLAUDE License（`MITNC-1.0`）](LICENSE)（SPDX：`LicenseRef-MITNC-1.0`）。`upstream/hindsight/` 目录下的上游子模块保留其原有上游许可证。

---

<p align="center">
  基于 Hindsight v1.4.0 非侵入式构建 &nbsp;·&nbsp; <a href="#top">返回顶部 ↑</a>
</p>
