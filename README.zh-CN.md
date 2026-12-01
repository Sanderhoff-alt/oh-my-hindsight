# oh-my-hindsight

[English](README.md) | 简体中文

一个独立的 Hindsight 扩展项目，在保持上游内核不变的前提下，为 Hindsight 增加能力。

## 当前状态

当前已完成共享基础设施层及首个业务扩展建设——包括 [`hindsight-ext-composite`](extensions/hindsight-ext-composite/README.zh-CN.md)（`omh-bootstrap`、6 类组合包装器、后置 `pg0` 生命周期桥与独立 PG 迁移底座）、[`pg-bank-sharding`](extensions/pg-bank-sharding/README.zh-CN.md)（Phase 1 PostgreSQL 按 Bank 分表路由、模板增量同步及运维 CLI）、Control Plane 前端切口与 `/api/ext` 代理 Overlay、统一 Docker 打包、上游同步检查及 CI 卫生门禁。项目仍处于演进期，暂不承诺向后兼容性。

## 适配基线

- Hindsight：[`v1.3.0`](https://github.com/vectorize-io/hindsight/releases/tag/v1.3.0)，提交 `937886199e0e3443f41f4d8180a16b12cc95c547`。
- 此基线以官方上游 Git submodule 的形式记录在 `upstream/hindsight/`，并保持原样。

克隆本项目后，初始化 submodule：

```sh
git submodule update --init
```

## 原则

- **不修改上游内核**：优先使用官方 `Extension` 扩展点、`hindsight-control-plane` 编译期最小 Patch + Overlay 覆盖层、公开 API 和独立服务。
- **优先评估成熟开源方案**：实现重大功能前，评估广泛使用且持续维护的开源项目能否作为核心支撑（综合功能适配、许可证、维护成本和固定版本兼容性），无合适方案时再自行实现。
- **保持扩展范围聚焦**：无关的上游问题单独处理。
- **审慎评估评审意见**：根据代码、变更目标和既定范围审慎评估评审意见。鼓励贡献者基于证据、以尊重的方式质疑评审意见，而不是不加判断地接受。修复当前变更引入的有效问题；避免为了回应每条建议而引入无关功能或扩大 PR，将有效但超出范围的问题记录下来，单独跟进。
- **双语文档**：仓库级核心文档保持英文和简体中文双语；各扩展专属内容放在对应扩展目录中。

共同的集成规范与架构约束见以下文档：

- [Hindsight 扩展点与集成规范](docs/extension-points.zh-CN.md)
- [Control Plane 前端切口与 Overlay 规范](docs/control-plane-seams.zh-CN.md)
- [多扩展包自由组合与打包规范](docs/extension-composition.zh-CN.md)

## 贡献

请使用英文撰写 Issue 标题、Pull Request 标题与描述以及 Git 提交信息。

### Git 提交信息规范

- 使用简洁的 Conventional Commits 标题行（`type(scope): summary`，全仓库范围变更可使用 `type: summary`），并与正文之间保留一个空行。
- 正文须内容详细，说明问题或背景以及关键变更；实质性变更不应只有标题行。
- 每行（含标题行与正文）长度不超过 **80 个字符**（仅长 URL 或原始命令/日志等换行会破坏完整性的场景可豁免）。

### Pull Request 描述规范

- 参照 [`.github/pull_request_template.md`](.github/pull_request_template.md) 按设计文档风格撰写：讲清楚背景与问题、设计思路、关键决策与取舍以及验证方式。
- 优先使用 Mermaid 图表、对比表格与必要公式，提交评审前确认在 GitHub 页面渲染正常。

## CI 原则

- **非侵入合规审计**：CI 中强校验 `upstream/hindsight/` 保持纯净（`git status --porcelain` 为空），且所有 `control-plane/patches/*.patch` 均可通过 `git apply --check`。
- **诚实披露覆盖边界**：可以拆分任务以适应 runner 资源限制；无法运行或被跳过的检查必须显式报告，不能计为通过。
- **扩展测试与上游排除相互隔离**：若上游测试存在已知失败排除清单，扩展测试必须在独立步骤中零排除运行，绝不共用该清单。
- **行为测试要求**：实质性的前后端变更应在同一 PR 中同步新增或更新行为测试，覆盖用户可见行为、状态流转、权限与安全边界、API 契约及缺陷回归，避免脆弱的快照、样式断言或无意义的静态声明测试。

## 目录结构

```text
extensions/              独立的后端与前端扩展包
control-plane/
  patches/               针对上游 control-plane 的最小编译期切口补丁
  overlay/               纯新增的前端覆盖文件（通用代理、注册表、扩展页面）
docs/                    共享的扩展点与集成规范文档
ci/                      CI 脚本、非侵入合规审计与测试辅助工具
scripts/                 构建工作区组装与多扩展包打包脚本
upstream/hindsight/      指向固定版本的官方 Hindsight 只读 submodule
build/                   构建时生成的隔离工作区（Git 忽略）
```
