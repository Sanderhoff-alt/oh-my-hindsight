# oh-my-hindsight

English | [简体中文](README.zh-CN.md)

An independent extension project for Hindsight that adds capabilities on top of Hindsight without modifying the upstream core.

## Current Status

The repository is currently scaffolded with its baseline structure and documentation; no extension packages or overlay glue code have been implemented yet. The project is under active design and may undergo breaking structural changes without backward compatibility guarantees.

## Upstream Baseline

- Hindsight: [`v1.3.0`](https://github.com/vectorize-io/hindsight/releases/tag/v1.3.0), commit `937886199e0e3443f41f4d8180a16b12cc95c547`.
- Recorded as an untouched official Git submodule under `upstream/hindsight/`.

Initialize the submodule after cloning:

```sh
git submodule update --init
```

## Principles

- **Keep upstream untouched.** Prefer Hindsight's official `Extension` interfaces, minimal build-time patches + overlays for `hindsight-control-plane`, public APIs, and standalone services.
- **Evaluate mature OSS first.** Before building major features, check whether widely adopted, actively maintained open-source projects can serve as the core building block (evaluating fit, license, maintenance cost, and compatibility against pinned versions).
- **Stay focused.** Keep extension scope tight; handle unrelated upstream issues separately.
- **Review feedback critically.** Evaluate review comments against code, goals, and scope; question feedback with evidence where appropriate, and defer valid out-of-scope items rather than bloating PRs.
- **Bilingual root docs.** Keep top-level project docs in both English and Simplified Chinese; keep extension-specific docs inside each extension directory.

Shared integration contracts and architecture rules:

- [Hindsight Extension Points & Integration Rules](docs/extension-points.md)
- [Control Plane Seams & Overlay Rules](docs/control-plane-seams.md)
- [Multi-Package Extension Composition & Packaging](docs/extension-composition.md)

## Contributing

Write issue titles, pull request titles/descriptions, and git commit messages in English.

### Git Commit Convention

- Use a concise Conventional Commits subject line (`type(scope): summary`, or `type: summary` for repo-wide changes), followed by a blank line.
- Provide a detailed body explaining the background/problem and key changes; substantive changes should not be subject-only.
- Keep every line (subject and body) at most **80 characters** wide (except long URLs or raw commands/logs where wrapping would break integrity).

### Pull Request Convention

- Follow [`.github/pull_request_template.md`](.github/pull_request_template.md) in the style of a concise design document.
- Prefer Mermaid diagrams, tables, and structured formulas over walls of prose, and verify GitHub rendering before requesting review.

## Directory Structure

```text
extensions/              Independent backend/frontend extension packages
control-plane/
  patches/               Minimal build-time patches for upstream control-plane seams
  overlay/               Purely additive control-plane files (proxies, registry, UI)
docs/                    Shared extension points and integration conventions
ci/                      CI scripts, compliance checks, and test helpers
scripts/                 Workspace assembly and packaging scripts
upstream/hindsight/      Read-only official Hindsight submodule pinned to v1.3.0
build/                   Generated build workspace (git-ignored)
```
