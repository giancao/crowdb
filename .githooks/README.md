<!-- Copyright 2026-present Gian <crow.db@outlook.com> -->
<!-- Licensed under the Apache License, Version 2.0. -->

# Git Hooks

This directory contains git hooks that are version-controlled with the project.

## Setup

After cloning the repository, run:

```bash
git config core.hooksPath .githooks
```

This configures git to use the hooks in this directory instead of `.git/hooks/`.

## Available Hooks

- `pre-commit` blocks the commit when a check fails. It never rewrites a file.
  - Staged content: Rust and C++ formatting, tracker references in added lines (`pixi run check-tracker-refs --staged`), and changes under `doc/design/`, which need `CROWDB_PUBLIC_DOC=1`.
  - Working tree: `pixi run rs-lint` (inventory and ratchet checks, then clippy) inside a memory-capped scope when the commit stages Rust build inputs, otherwise only the inventory and ratchet checks, and `pixi run tree-lint --staged` for staged C++ files, with warnings as errors outside `tools/cpp-checks/tree-lint-debt.txt`. The hook prints a note when the working tree differs from the staged content.
- `commit-msg` accepts a single subject line without tracker identifiers. Merge, revert and autosquash messages pass unchanged.

The hooks do not run tests; run the affected Pixi test tasks before committing.
