<!-- Write this PR description in English in the style of a concise design document. Prefer Mermaid diagrams, tables, and structured formulas over walls of prose, and verify that all diagrams, tables, and math expressions render cleanly on GitHub before requesting review. -->

<!-- Related issue: Closes # / Refs # -->

## 1. Background & Problem Statement

<!-- Explain the context, motivation, and root problem being solved. Use a sequence/flow diagram or table if it clarifies the failure mode or gap. -->

## 2. Design Overview

<!-- Describe the target architecture, data/control flow, or state machine. Prefer Mermaid diagrams, comparison tables, or formulas where they clarify behavior. -->

```mermaid
flowchart LR
    A["Before / Input"] --> B["Design / Mechanism"] --> C["Outcome"]
```

## 3. Key Decisions & Trade-offs

<!-- Explain why the chosen approach is the best fit relative to the alternatives considered, including the key trade-offs accepted. -->

## 4. Verification

<!-- List commands run, test coverage added/updated, and manual checks. -->

- [ ] Tests / linters / compliance checks passed
- [ ] Upstream submodule `upstream/hindsight` remains untouched (`git status --porcelain` is empty)
- [ ] Verified all Markdown, Mermaid diagrams, tables, and math render cleanly on GitHub
