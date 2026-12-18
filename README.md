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

<p align="center">
  <img src="docs/assets/how-it-works.gif" alt="Animation: four agents enqueue branches A–D; Locktender tests the merged batch, the batch fails, bisection finds that D broke the build, D goes back to its agent, and A, B and C land on main in one fast-forward push" width="640">
</p>

Locktender is a single Rust daemon that runs next to your test machine. It takes ready branches or PRs, tests them together in batches on warm worktrees, and fast-forwards your target branch only with combinations that passed. When a batch fails, it bisects to the culprit and keeps the rest moving. State lives in SQLite; there is no SaaS and no external CI service to pay for.

> **Status: alpha.** Locktender runs one production monorepo and is exercised by a built-in simulator, but it is young. Read [Support tiers](#support-tiers) before pointing it at anything important.

## Choose your path

<table>
<tr>
<td width="50%" valign="top">

### 🧑‍💻 Solo developer
A few agents on one machine, a local repo, no CI service.

Agents finish branches in worktrees; Locktender tests them together and fast-forwards your local `main`.

**→ [Solo guide](docs/guides/solo.md)**

</td>
<td width="50%" valign="top">

### 👥 Team on GitHub or GitLab
Pull requests, labels, branch protection.

Label a PR `mq:ready`; Locktender batches it, reports the `locktender/gate` status and merges.

**→ [GitHub & GitLab guide](docs/guides/forge.md)**

</td>
</tr>
<tr>
<td valign="top">

### 🏭 Agent factory or monorepo
10–100 agents, a dedicated Linux CI box.

Path scopes, resource-aware slots, flaky-test quarantine, systemd, in-place upgrades.

**→ [CI server guide](docs/guides/ci-server.md)**

</td>
<td valign="top">

### 🔌 Integrating with your stack
Jenkins, other forges, chat or agent notifications.

Plugins, `pre_land` gates, webhooks, external CI. *Experimental.*

**→ [Integrations guide](docs/guides/integrations.md)**

</td>
</tr>
</table>

Just looking? `locktender sim` runs a simulated queue of 40 PRs with conflicts, flaky tests, bisection and `P0` preemption in a few seconds:

```bash
cargo build --release -p locktender-cli    # or grab a binary from Releases
./target/release/locktender sim
```

Prebuilt binaries on [GitHub Releases](https://github.com/gldkru/locktender/releases/latest):

| Platform | Archive suffix |
|---|---|
| Linux x86_64, any distro (static) | `x86_64-unknown-linux-musl` |
| Linux ARM64 / aarch64 (Graviton, Ampere, 64-bit Raspberry Pi OS), any distro (static) | `aarch64-unknown-linux-musl` |
| macOS Apple Silicon | `aarch64-apple-darwin` |
| macOS Intel | `x86_64-apple-darwin` |

Building from source needs a Rust toolchain; running needs `git` ≥ 2.38 (for `merge-tree --write-tree`).

## Features

- **Batching and bisection:** several branches per run; on failure, parallel bisection finds the culprit and rejects only it.
- **Exact-tree testing:** the commit that lands is the commit that was tested.
- **True `--no-ff` landing:** one fast-forward push closes every PR in the batch on GitHub and GitLab; `squash` and `rebase` are also available.
- **Priority queue:** `P0..P3` plus a `fast` track, with aging; `P0` preempts a running batch.
- **Warm slots:** persistent worktrees keep build caches between runs; cancelled runs leave no orphan processes.
- **Smart main updates:** when `main` moves under a running batch, Locktender re-stitches, re-verifies quickly, or restarts.
- **Resource-aware admission:** starts slots based on CPU, RAM and pressure; `locktender advise` suggests settings.
- **Flaky tests:** automatic retry and a quarantine that lets known flakes through without hiding real failures.
- **Monorepo scopes:** independent queues per path scope; shared files escalate to a global lane.
- **Conflict resolvers:** auto-resolve lockfiles and generated code.
- **Forges and plugins:** plain git, GitHub, GitLab or command hooks; notify humans or agents, gate landings, receive signed webhooks.
- **Observability and upgrades:** `locktender top`, `status --json`; a new binary drains and restarts the daemon without killing the running batch.

## Support tiers

| Tier | Setup | Expectation |
|---|---|---|
| **1 — supported** | Private repository, PRs only from trusted authors or agents (no forks), `backend = "local_slots"`, `forge = "git"` or GitHub/GitLab without forks | Bugs here are fixed first |
| **2 — experimental** | Forks or public repositories, `docker_slots`, `remote_slots`, `external_ci` (e.g. Jenkins), several repositories sharing one forge token | Works in tests; expect rough edges |

Code from forks is untrusted: Locktender separates caches and disables auto-regeneration for it, but **running fork PRs safely needs container isolation** (`docker_slots` on an isolated network). See [SECURITY.md](SECURITY.md) and [docs/FAQ_AND_RECIPES.md](docs/FAQ_AND_RECIPES.md#support-tiers).

## Documentation

- Guides: [solo](docs/guides/solo.md), [GitHub & GitLab](docs/guides/forge.md), [CI server](docs/guides/ci-server.md), [integrations](docs/guides/integrations.md).
- Fully commented config: [`locktender.example.toml`](locktender.example.toml).
- [Operations](docs/OPERATIONS.md): install, systemd unit, resource isolation, in-place upgrades.
- [FAQ and recipes](docs/FAQ_AND_RECIPES.md): Go, Python, Playwright, Docker, multi-repo servers.
- [RFCs](docs/rfc): architecture, queue state machine, git engine, resources, flaky tests, runners, scopes, plugins. The core is a pure state machine (`crates/locktender-core`); git, forges, runners and SQLite are thin adapters around it.
- [Roadmap](docs/ROADMAP.md).
- [Plugins](plugins/README.md) and the TypeScript [plugin SDK](sdk/ts/locktender-plugin.ts).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Security issues: [SECURITY.md](SECURITY.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this project by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
