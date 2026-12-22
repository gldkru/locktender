# Locktender Agent Guide

Self-hosted Rust merge queue and warm-slot test runner for many parallel coding agents. Human contributors: see [CONTRIBUTING.md](CONTRIBUTING.md).

## Workflow

1. **Stay in one crate** when possible (`locktender-core`, `-flaky`, `-resources`, `-git`, `-runner`, `-forge`, `-tui`, `-cli`). Cross-crate trait changes need a note in the PR description.
2. **Verify:** `cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace` green; for queue behavior also `cargo run -p locktender-cli -- sim`.
3. **User-visible change:** update `CHANGELOG.md`, and `locktender.example.toml` for new options.

## Core Invariants

- **Pure reducer (`crates/locktender-core`):** synchronous and I/O-free, `step(&mut QueueState, Event, &QueueConfig) -> Vec<Effect>`. Every side effect is an `Effect` variant covered by deterministic unit and fuzz tests.
- **True `--no-ff` ancestry (`crates/locktender-git`):** batch commits are built in `bare.git` with `git merge-tree --write-tree` + `git commit-tree -p <prev> -p <pr_head_sha>`; keeping each PR's exact head as second parent lets one fast-forward push close every batched PR/MR on GitHub and GitLab.
- **Fast compile budget:** incremental `cargo test` stays in seconds. Slim typed `serde` structs and thin HTTP/process adapters; no heavy SDK/codegen crates.
- **Process-group hygiene (`crates/locktender-runner`):** every slot command runs in its own POSIX process group with `LOCKTENDER_SLOT_ID` set and is cancelled by group signal, leaving no orphans.
- **Slot supervisors (`local_runner`):** local runs live in `locktender slot-supervisor` processes and survive the daemon. Liveness is the lock on the request file, never a bare pid; files in `runs/` are read by the next daemon version, so a changed layout needs a new `FORMAT`.
- **Vendor neutrality:** core crates never name forges, CI products or agent tools (enforced by `core_crates_enforce_strict_vendor_neutral_boundaries`).
- **Plugin packaging:** each plugin lives in `plugins/<name>/` with a `README.md` (entrypoint, events, config snippet, env vars, `locktender plugins test`); enforced by `plugins_follow_per_plugin_directory_and_readme_convention`. Prefer TypeScript + Bun via `sdk/ts/locktender-plugin.ts`.

## Context Pointers

- Queue state machine, priorities and aging, flaky retry, bisection, Smart Main Update: [RFC 0002](docs/rfc/0002-queue-state-machine.md).
- `bare.git` plumbing, warm worktree slots, `locktender sim`: [RFC 0003](docs/rfc/0003-git-engine-and-warm-slots.md).
- Resource admission (`[runner.resources]`), `locktender top` / `status --json`: [RFC 0004](docs/rfc/0004-resource-scaling-and-live-telemetry.md).
- Flaky audit, Run-But-Defang quarantine (`LOCKTENDER_QUARANTINED_TESTS`), no-op pruning: [RFC 0005](docs/rfc/0005-flaky-audit-quarantine-and-orca.md).
- JUnit ingestion (`LOCKTENDER_JUNIT_PATH`), Docker sidecars, remote SSH slots, merge strategies: [RFC 0006](docs/rfc/0006-polyglot-runners-and-merge-strategies.md).
- Monorepo scopes (`[scopes.<name>]`), `locktender explain-scope`: [RFC 0007](docs/rfc/0007-disjoint-path-queues.md).
- Plugin bus, `pre_land` gates, `external_ci`, GitLab/external forges, webhooks, language packs, `defang-check`: [RFC 0008](docs/rfc/0008-plugin-and-extension-architecture.md).
- Slot supervisors, upgrades without a pause, crash recovery: [RFC 0009](docs/rfc/0009-slot-supervisors.md).
- System topology, crate seams, `locktender.toml` schema: [RFC 0001](docs/rfc/0001-spike-architecture.md).
- Deployment, systemd, in-place upgrades: [docs/OPERATIONS.md](docs/OPERATIONS.md); recipes and support tiers: [docs/FAQ_AND_RECIPES.md](docs/FAQ_AND_RECIPES.md); plans: [docs/ROADMAP.md](docs/ROADMAP.md).
