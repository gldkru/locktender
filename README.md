<p align="center">
  <img src="docs/assets/locktender.png" alt="Locktender logo: a canal lock with two wooden gates" width="180">
</p>

<h1 align="center">Locktender</h1>

<p align="center">
  <b>A self-hosted merge queue and warm-slot test runner for teams where many coding agents open pull requests at once.</b>
</p>

<p align="center">
  <a href="https://github.com/gldkru/locktender/actions/workflows/ci.yml"><img src="https://github.com/gldkru/locktender/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/gldkru/locktender/releases"><img src="https://img.shields.io/github/v/release/gldkru/locktender?include_prereleases&sort=semver" alt="Release"></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue" alt="License: MIT OR Apache-2.0"></a>
  <img src="https://img.shields.io/badge/status-alpha-orange" alt="Status: alpha">
</p>

Locktender is a single Rust daemon that runs next to your test machine. It takes ready branches or PRs, tests them together in batches on warm worktrees, and fast-forwards your target branch only with combinations that passed. When a batch fails, it bisects to the culprit and keeps the rest moving. State lives in SQLite; there is no SaaS and no external CI service to pay for.

> **Status: alpha.** Locktender runs one production monorepo and is exercised by a built-in simulator, but it is young. Read [Support tiers](#support-tiers) before pointing it at anything important.

## Why

With 10–100 agents pushing branches, a classic "test each PR against main, then merge" flow either serializes everything or lets untested combinations into `main`. Locktender treats the queue like a canal lock: it gathers a batch, tests the exact tree that will land, and lets the whole batch through at once.

## Features

- **Priority queue:** `P0..P3` plus `fast` track, with aging; `P0` preempts a running batch.
- **Batching and bisection:** several PRs per run; on failure, parallel bisection finds the culprit and rejects only it.
- **True `--no-ff` landing:** batch commits keep each PR's exact head as a parent, so one fast-forward push closes every PR in the batch on GitHub and GitLab. `squash` and `rebase` strategies are also available.
- **Smart main updates:** when `main` moves under a running batch, Locktender re-stitches, re-verifies quickly, or restarts, depending on what changed.
- **Warm slots:** persistent worktrees keep build caches (`target/`, `node_modules/`, …) between runs; every slot command runs in its own process group and is cancelled as a group.
- **Resource-aware admission:** starts slots based on CPU, RAM and pressure, calibrated from past runs; `locktender advise` suggests settings.
- **Flaky tests:** automatic retry, Run-But-Defang quarantine that lets known flakes through without hiding real failures, detection of flakes already on `main`.
- **Monorepo scopes:** independent queues per path scope; shared files escalate a PR to the global lane.
- **Conflict resolvers:** auto-resolve lockfiles and generated code (`regenerate`, `ours`, `theirs`, `union`).
- **Forges:** plain git branches, GitHub, GitLab, or any forge through command hooks.
- **Plugins:** notify humans or agents about conflicts and landings, gate landings with a `pre_land` policy, receive signed webhooks.
- **Observability:** `locktender top` live dashboard, `locktender status --json`.
- **In-place upgrades:** install a new binary and the daemon drains, then restarts itself without killing the running batch.

## How it works

```mermaid
flowchart LR
  A[agents / humans] -->|enqueue or label| Q[(queue<br/>SQLite)]
  Q --> B[assemble batch<br/>merge-tree in bare.git]
  B --> S[warm slot<br/>run your tests]
  S -->|pass| L[fast-forward push<br/>to main]
  S -->|fail| X[bisect, reject culprit,<br/>requeue the rest]
  X --> Q
```

The core is a pure, synchronous state machine (`crates/locktender-core`) that turns events into effects; everything with I/O (git, forges, runners, SQLite) sits in thin adapters around it. The design is documented in [`docs/rfc`](docs/rfc).

## Quick start

Requirements: Linux or macOS, `git` ≥ 2.38 (for `merge-tree --write-tree`), a Rust toolchain to build from source. Linux with `systemd --user` is the primary deployment target.

```bash
cargo build --release -p locktender-cli
./target/release/locktender sim          # simulated queue: 40 PRs, conflicts, flakes, P0 preemption
```

Prebuilt binaries for Linux and macOS are attached to [GitHub Releases](https://github.com/gldkru/locktender/releases).

### Queue plain git branches

A minimal `locktender.toml` for a repository reachable over ssh or a local path:

```toml
[repo]
forge = "git"
owner = "acme"
name = "app"
target_branch = "main"
remote_url = "git@git.example.com:acme/app.git"
poll_interval_secs = 10
gate_context = "locktender/gate"

[storage]
root_dir = "/srv/locktender/app"   # bare.git, slots/, logs/, state.db

[queue]
max_batch_size = 6
batch_wait_secs = 20
aging_points_per_min = 2
monster_diff_files_threshold = 40
max_flaky_retries = 1
main_update_policy = "smart"
merge_strategy = "no_ff"
global_trigger_paths = ["Cargo.lock", "package-lock.json"]
fast_track_paths = ["docs/**"]

[labels]
p0 = "mq:p0"
p1 = "mq:p1"
ready = "mq:ready"
low = "mq:low"
fast = "mq:fast"
rejected = "mq:rejected"

[runner]
backend = "local_slots"
batch_slots = [0]
full_cmd = "./scripts/ci.sh"
fast_cmd = "./scripts/ci.sh"
timeout_mins = 60
preserve_caches = ["target", "node_modules"]
```

```bash
locktender check-config --config locktender.toml
locktender daemon --config locktender.toml &
locktender enqueue --config locktender.toml --branch feature/login --priority p1
locktender status --config locktender.toml
```

Your test command runs inside the slot worktree with `LOCKTENDER_SLOT_ID`, `LOCKTENDER_BATCH_ID`, `LOCKTENDER_BASE_SHA`, `LOCKTENDER_COMMIT_SHA` and related variables set; write JUnit XML to `$LOCKTENDER_JUNIT_PATH` for precise flaky-test handling.

### GitHub or GitLab

Set `forge = "github"` (token in `GITHUB_TOKEN`) or `forge = "gitlab"` (token in `GITLAB_TOKEN`). Adding the `mq:ready` label enqueues a PR; `mq:p0` / `mq:p1` / `mq:low` / `mq:fast` set its priority; Locktender reports the `locktender/gate` commit status and labels rejected PRs `mq:rejected`.

The fully commented [`locktender.example.toml`](locktender.example.toml) covers every option: resources, scopes, flaky handling, plugins, webhooks, several repositories per daemon.

## Support tiers

| Tier | Setup | Expectation |
|---|---|---|
| **1 — supported** | Private repository, PRs only from trusted authors or agents (no forks), `backend = "local_slots"`, `forge = "git"` or GitHub/GitLab without forks | Bugs here are fixed first |
| **2 — experimental** | Forks or public repositories, `docker_slots`, `remote_slots`, `external_ci` (e.g. Jenkins), several repositories sharing one forge token | Works in tests; expect rough edges |

Code from forks is untrusted: Locktender separates caches and disables auto-regeneration for it, but **running fork PRs safely needs container isolation** (`docker_slots` on an isolated network). See [SECURITY.md](SECURITY.md) and [docs/FAQ_AND_RECIPES.md](docs/FAQ_AND_RECIPES.md#support-tiers).

## Documentation

- [Operations](docs/OPERATIONS.md): install, systemd unit, resource isolation, in-place upgrades.
- [FAQ and recipes](docs/FAQ_AND_RECIPES.md): Go, Python, Playwright, Docker, multi-repo servers.
- [RFCs](docs/rfc): architecture, queue state machine, git engine, resources, flaky tests, runners, scopes, plugins.
- [Roadmap](docs/ROADMAP.md).
- [Plugins](plugins/README.md) and the TypeScript [plugin SDK](sdk/ts/locktender-plugin.ts).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Security issues: [SECURITY.md](SECURITY.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this project by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
