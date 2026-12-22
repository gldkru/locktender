# Operations Guide

How to build, install, run, and upgrade a Locktender daemon on a CI host. For recipes (Docker CI, multi-repo hosts, Go/Python/Playwright, SSH worker slots) and the supported configuration profile, see [`FAQ_AND_RECIPES.md`](FAQ_AND_RECIPES.md) and its [Support tiers](FAQ_AND_RECIPES.md#support-tiers).

> Locktender is **alpha**. The supported (Tier 1) setup is a private repository whose PRs come only from trusted authors/agents (no forks), `backend = "local_slots"`, and `forge = "git"` or GitHub/GitLab without fork PRs.

---

## 1. Prerequisites

- **Git >= 2.38** (required for `git merge-tree --write-tree`; 2.40+ recommended).
- Your project's build toolchain (Rust / Node / Python / Docker — whatever your test suite uses).
- For GitHub: an SSH deploy key or fine-grained PAT (`GITHUB_TOKEN`) for a dedicated bot account (e.g. `your-org-locktender-bot`) with `Contents: Read & Write`, `Pull requests: Read & Write`, `Commit statuses: Read & Write`.

## 2. Branch Protection (GitHub, once)

In **Settings -> Rules -> Rulesets** for `main`:
1. **Restrict updates:** allow pushes **only** from the Locktender bot, so nothing lands on `main` past the queue.
2. **Require status checks:** require only `locktender/gate`.
3. Leave *"Require branches to be up to date before merging"* **off** — Locktender enforces ancestry itself when it fast-forwards `main`.

## 3. Submitting Work

With a GitHub/GitLab forge, label PRs:

| Label | Meaning |
|---|---|
| `mq:ready` | Normal priority (P2) |
| `mq:p1` | High priority, jumps the normal queue |
| `mq:p0` | Emergency hotfix, may preempt the active batch |
| `mq:fast` | Fast-track: runs `fast_cmd` instead of the full suite |

With `forge = "git"` (plain branches, no PRs):

```bash
locktender enqueue --config ~/.config/locktender/locktender.toml --branch feature/my-slice --priority ready
locktender enqueue --config ~/.config/locktender/locktender.toml --branch fix/hotfix --priority p0
locktender dequeue --config ~/.config/locktender/locktender.toml --branch feature/obsolete
```

**Rejections:** when a PR is ejected (merge conflict or a test failure isolated by bisection), Locktender replaces `mq:*` with `mq:rejected` and posts a comment tagged `<!-- locktender:rejection ... -->` with the conflicting paths or the failing log tail. Fix, push, remove `mq:rejected`, re-add `mq:ready`.

## 4. Observability

```bash
locktender top    --config ~/.config/locktender/locktender.toml          # live terminal dashboard
locktender status --config ~/.config/locktender/locktender.toml          # human summary
locktender status --config ~/.config/locktender/locktender.toml --json   # machine-readable, for status bars / dashboards
locktender flaky list --config ~/.config/locktender/locktender.toml
locktender flaky quarantine --config ~/.config/locktender/locktender.toml --test "crate::mod::race_test" --reason "investigating" --notify-plugins
locktender flaky resolve --config ~/.config/locktender/locktender.toml --test "crate::mod::race_test"
locktender advise --config ~/.config/locktender/locktender.toml           # resource config advisor
locktender plugins list --config ~/.config/locktender/locktender.toml
locktender plugins ping --config ~/.config/locktender/locktender.toml
```

**Caller endpoint over SSH:** agents or developers on another machine don't need a local install; run the same commands remotely, e.g. `ssh ci-host locktender status --config ~/.config/locktender/locktender.toml --json`, or `ssh ci-host locktender enqueue ...` with `forge = "git"`. A status bar or dashboard script can poll the JSON this way.

## 5. Slot Isolation in Your CI Script

Several slots run concurrently. Make your test wrapper consume `LOCKTENDER_SLOT_ID` so slots never collide on ports, databases, or CPU:

```bash
#!/usr/bin/env bash
set -euo pipefail

SLOT="${LOCKTENDER_SLOT_ID:-0}"

# Per-slot CPU quota injected by Locktender (RFC 0004), with static fallback.
# Locktender also exports LOCKTENDER_SLOT_WARMTH, LOCKTENDER_SLOT_RAM_MB, LOCKTENDER_CGROUP_ENFORCED,
# LOCKTENDER_BASE_SHA, LOCKTENDER_COMMIT_SHA, LOCKTENDER_ATTEMPT, LOCKTENDER_QUARANTINED_TESTS.
if [[ -n "${LOCKTENDER_SLOT_CORES:-}" ]]; then
  export CARGO_BUILD_JOBS="${LOCKTENDER_SLOT_CORES}"
  export RAYON_NUM_THREADS="${LOCKTENDER_SLOT_CORES}"
  export PLAYWRIGHT_WORKERS="$(( (LOCKTENDER_SLOT_CORES + 1) / 2 ))"
elif [[ "${LOCKTENDER_PROFILE:-full}" == "fast" ]]; then
  export CARGO_BUILD_JOBS=3
else
  export CARGO_BUILD_JOBS=6
fi

export DATABASE_URL="postgres://postgres:postgres@127.0.0.1:5432/app_test_slot_${SLOT}"
export REDIS_DB="${SLOT}"
export TEST_HTTP_PORT="$((18080 + SLOT * 100))"
export COMPOSE_PROJECT_NAME="ci_slot_${SLOT}"

make build && make test
```

## 6. Install & Start

```bash
sudo mkdir -p /srv/locktender/app /etc/locktender
sudo chown -R "$USER":"$USER" /srv/locktender

cargo build --release -p locktender-cli
sudo cp target/release/locktender /usr/local/bin/

cp locktender.example.toml /etc/locktender/locktender.toml   # then edit
locktender check-config --config /etc/locktender/locktender.toml

# Optional: dry-run the built-in simulator (also verifies the git version)
locktender sim --prs 40 --batch-size 6

GITHUB_TOKEN="ghp_..." locktender daemon --config /etc/locktender/locktender.toml
```

Prebuilt binaries are also attached to GitHub Releases.

## 7. systemd Unit

`/etc/systemd/system/locktender.service`:

```ini
[Unit]
Description=Locktender merge queue
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ci
EnvironmentFile=/etc/locktender/env
ExecStart=/usr/local/bin/locktender daemon --config /etc/locktender/locktender.toml
Restart=always
RestartSec=3
KillMode=mixed
TimeoutStopSec=15
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

`systemctl stop` (SIGTERM) cancels the running slots and exits; interrupted batches are requeued at the next start. Keep `TimeoutStopSec` at 15 or more so the daemon can finish a landing in progress.

With `backend = "local_slots"` running tests also survive a crash of the daemon if the unit sets `KillMode=process`: the restarted daemon continues them. With `KillMode=mixed` systemd kills them and their batches are requeued. A run left without a daemon ends itself after 10 minutes ([RFC 0009](rfc/0009-slot-supervisors.md)).

### Disk usage

Once an hour each project deletes old run logs (`[storage] log_retention_days`, `max_logs_gb`) and telemetry rows in `state.db` (`telemetry_retention_days`). Set a limit to `0` to keep that data. `bare.git` and warm slot caches are not touched.

### Resource isolation (`systemd --user` + cgroup v2)

On a host shared with other services, run Locktender as a lingering user unit (`loginctl enable-linger <user>` + `~/.config/systemd/user/locktender.service`) and set hard ceilings:

```toml
[runner.resources]
enabled = true
max_cores = 8
max_ram_gb = 12.0
enforce_cgroup = true
```

With `enforce_cgroup = true`, `LocalSlotRunner` wraps each slot in `systemd-run --user --scope` (`CPUQuota`, `MemoryHigh`, `MemoryMax`), reads `memory.current` / `memory.peak`, and kills detached children (e.g. Playwright/Chromium) via `cgroup.kill`. If you run several separate daemons on one host, give them disjoint `batch_slots` IDs (e.g. `[0, 1]` and `[10, 11]`) so slot-derived ports and databases never collide.

### Several projects on one host

One daemon runs any number of projects. Start it with a **host config**: a file without `[repo]` that lists project files.

```toml
# /etc/locktender/locktender.toml
include_configs = [
  "/srv/app/.locktender/locktender.toml",   # a project file
  "/etc/locktender/projects.d",             # or a directory: every *.toml in it, by name
]

[webhooks]   # optional, host-wide
enabled = false
```

- Each project file is a complete config (`[repo]`, `[storage]`, `[queue]`, `[runner]`, ...) with its own `root_dir` and disjoint slot IDs (`[0, 1]` + `2`, `[10, 11]` + `12`, ...). `include_configs` and `[webhooks]` belong to the host config only. A project file may live in the project's own repository, so queue settings change through the queue.
- A host with no projects is valid: the daemon starts and waits.
- The project set is live, no restart needed:
  - **added file**: the project comes online on the next tick;
  - **removed file**: the project drains (its running batch still lands), then is released. Its `root_dir` keeps the queue and `state.db`, so adding it back resumes;
  - **changed file**: queue, flaky, resource, telemetry and plugin settings apply at once; a change to `[repo]`, `[storage]` or `[runner]` (other than `[runner.resources]` tuning) drains that project and rebuilds it.
- A project waits while another one, running or draining, still holds its `root_dir` or slot IDs.
- Errors stay per project: a broken or colliding file is logged and skipped, a running project keeps its last valid config, the other projects are unaffected. `check-config` lists every error and exits non-zero, so an in-place upgrade also waits until the file is fixed.
- When projects collide on `root_dir` or slot IDs, the running one wins, whatever the file names. At daemon start nothing runs yet, so the earlier file wins: fix collisions before a restart. CLI commands resolve collisions by file order too.
- `[webhooks] bind` and `enabled` take effect on restart; `debounce_ms` applies live.
- CPU and RAM are shared: admission of each project counts the slots the others are running, an idle project's capacity is borrowed by busy ones, waiting queues are served P0 first, then round-robin.

CLI commands take the host config plus `--repo` (`owner/name`, or a unique `name`; optional when the host runs one project):

```bash
locktender enqueue --config /etc/locktender/locktender.toml --repo acme/app --branch feature/x
locktender status  --config /etc/locktender/locktender.toml --repo acme/app --json
locktender top     --config /etc/locktender/locktender.toml   # all projects
```

For hard per-project quotas instead of sharing, run one daemon per project (FAQ 1).

## 8. In-Place Upgrades

From a source checkout on your workstation:

```bash
LOCKTENDER_HOST=ci-host scripts/deploy.sh [--wait]
```

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `LOCKTENDER_HOST` | yes | — | SSH host running the daemon |
| `LOCKTENDER_SRC` | no | `locktender-src` | Source dir on the host (relative to `$HOME`) |
| `LOCKTENDER_BIN_DIR` | no | `.local/bin` | Install dir on the host (relative to `$HOME`) |
| `LOCKTENDER_CONFIG` | no | `.config/locktender/locktender.toml` | Config used for the pre-install check |
| `LOCKTENDER_BUILD_JOBS` | no | `3` | Cargo build jobs |

The script rsyncs the checkout to the host and starts `scripts/upgrade-host.sh` there as a transient `locktender-upgrade` user unit (`Nice=15`, `CPUWeight=20`, survives a dropped SSH session). The unit builds with `LOCKTENDER_BUILD_COMMIT=<sha>`, runs `check-config` with the new binary, and installs it by atomic rename. It never restarts the service itself.

The daemon watches its own executable. A new binary that stays unchanged for 5 s is checked with `<new binary> check-config --config <cfg>`; a failing binary is logged and ignored until replaced again. After a passing check no new batch or bisect shard starts until the new binary has taken over:

- `backend = "local_slots"`: running tests continue, and the daemon replaces itself with the new binary within seconds, under the same pid ([RFC 0009](rfc/0009-slot-supervisors.md)).
- Docker, SSH and external CI runs are waited for (**drain**): the batch finishes and lands first. After 60 min the daemon switches anyway and requeues the interrupted batch.

The environment is kept across an upgrade; to apply a changed `EnvironmentFile=`, use `systemctl restart`. If the daemon cannot replace itself, it exits with status `75` for systemd to restart it, which requires `Restart=on-failure` or `Restart=always`.

Verify: `locktender --version` (`<version> (<sha>)`) and `journalctl --user -u locktender -g 'upgrading|switching|daemon online'`.
