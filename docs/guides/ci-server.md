# Agent factory or monorepo on a CI server

## Who this is for

You run 10–100 coding agents (or a busy team) against one repository, often a monorepo, and you have a dedicated Linux box for the queue, for example 16 cores and 32 GB RAM. You want several warm test slots running in parallel without overcommitting the machine, path-scoped lanes so a web-only change does not wait for the Go suite, flaky tests that don't block everyone, and a daemon you can upgrade without killing a running batch. Locktender is alpha; this setup (private repo, trusted authors, `local_slots`, `forge = "git"` or GitHub/GitLab without forks) is Tier 1. Remote slots, Docker slots and several repos per forge token are Tier 2, see [Support Tiers](../FAQ_AND_RECIPES.md#0-support-tiers--accepted-risks).

## What you get

- Two batch slots plus a dedicated fast slot, scaled up or down at runtime from CPU, RAM, pressure and disk telemetry (`[runner.resources]`, [RFC 0004](../rfc/0004-resource-scaling-and-live-telemetry.md)).
- Warm worktrees that keep `target/`, `node_modules/` and similar caches between batches.
- Disjoint path lanes for a monorepo (`[scopes.<name>]`, [RFC 0007](../rfc/0007-disjoint-path-queues.md)).
- Flaky-test retry, audit and temporary quarantine driven by JUnit XML ([RFC 0005](../rfc/0005-flaky-audit-quarantine-and-orca.md)).
- A `systemd --user` service that upgrades itself in place without interrupting running tests.

## Setup

1. **Build or download the binary** onto the CI host (Linux with `systemd --user` is the primary platform; macOS works without the cgroup/systemd features). Install it to `~/.local/bin/locktender`. See [Install & Start](../OPERATIONS.md#6-install--start).

2. **Write the config** to `~/.config/locktender/locktender.toml`. This one is sized for 16 cores / 32 GB with one monorepo scope:

   ```toml
   [repo]
   forge = "git"
   owner = "acme"
   name = "monorepo"
   target_branch = "main"
   remote_url = "git@git.example.com:acme/monorepo.git"
   poll_interval_secs = 10
   gate_context = "locktender/gate"

   [storage]
   root_dir = "/srv/locktender/monorepo"

   [queue]
   max_batch_size = 6
   batch_wait_secs = 20
   aging_points_per_min = 2
   monster_diff_files_threshold = 40
   max_flaky_retries = 1
   main_update_policy = "smart"
   merge_strategy = "no_ff"
   global_trigger_paths = ["Cargo.lock", "pnpm-lock.yaml", "migrations/**"]
   fast_track_paths = ["docs/**", "*.md"]

   [labels]
   p0 = "mq:p0"
   p1 = "mq:p1"
   ready = "mq:ready"
   low = "mq:low"
   fast = "mq:fast"
   rejected = "mq:rejected"

   [runner]
   backend = "local_slots"
   batch_slots = [0, 1]
   fast_slot = 2
   full_cmd = "./scripts/ci-full.sh"
   fast_cmd = "./scripts/ci-fast.sh"
   timeout_mins = 35
   preserve_caches = ["target", "node_modules", ".turbo", ".cache"]

   [runner.resources]
   enabled = true
   max_batch_slots = 2
   min_batch_slots = 1
   max_concurrent_cold_slots = 1
   reserve_cores = 0
   reserve_ram_gb = 4.0
   enforce_cgroup = false
   max_cpu_pressure_pct = 30.0
   max_mem_pressure_pct = 15.0
   max_load_per_core = 1.15
   min_free_disk_gb = 35.0

   [runner.resources.full]
   min_cores = 6
   min_ram_gb = 9.0

   [runner.resources.fast]
   min_cores = 2
   min_ram_gb = 2.0

   [scopes.web]
   paths = ["apps/web/**", "e2e/**"]
   cmd = "./scripts/ci-web.sh"
   min_cores = 4
   min_ram_gb = 3.0

   [flaky]
   enabled = true
   quarantine_threshold = 2
   window_hours = 24
   quarantine_ttl_hours = 72
   auto_resolve_passes = 15
   ```

   Sizing notes:
   - `batch_slots` lists slot IDs the daemon may use for batches; `fast_slot` is a separate slot for `fast_cmd` (labels `mq:fast` / `--priority fast`, or PRs touching only `fast_track_paths`).
   - With `[runner.resources] enabled = true` the daemon only starts a slot when the host has room for its profile: `[runner.resources.full]` / `.fast` set `min_cores` and `min_ram_gb` per slot, `reserve_ram_gb` / `reserve_cores` are kept for the OS, and new slots are held back while CPU/memory pressure (PSI), load per core or free disk cross `max_cpu_pressure_pct`, `max_mem_pressure_pct`, `max_load_per_core`, `min_free_disk_gb`. `max_batch_slots` caps concurrency. Here: 2 × (6c/9 GB) + 2c/2 GB fast + 4 GB reserve fits in 16c/32 GB.
   - A cold slot (first run, empty caches) costs more than a warm one; `max_concurrent_cold_slots = 1` stops several cold builds from starting at once. Expect the first batch in each slot to be slow; later batches reuse `preserve_caches`. Cache tiering advice: [FAQ 8.4](../FAQ_AND_RECIPES.md#84-cache-tiering-preserve_caches-vs-shared-host-caches).
   - One unthrottled slot beats two starved ones: [FAQ 8.3](../FAQ_AND_RECIPES.md#83-cpu--ram-calibration-one-unthrottled-slot-beats-two-starved-slots).
   - Every option is commented in [`locktender.example.toml`](../../locktender.example.toml).

3. **Validate it**, and dry-run scope routing:

   ```bash
   locktender check-config --config ~/.config/locktender/locktender.toml
   locktender explain-scope --config ~/.config/locktender/locktender.toml --files apps/web/a.tsx,e2e/login.spec.ts
   # lane=web cmd="./scripts/ci-web.sh" quota=4c/3.0 GiB
   locktender explain-scope --config ~/.config/locktender/locktender.toml --files apps/web/a.tsx,services/api/main.go
   # lane=global ... reason: unscoped shared path `services/api/main.go` matched no `[scopes.*]`
   ```

   A change routes to a scope lane only if all its code files match that scope's `paths`. Touching two scopes, any unscoped path, or a `global_trigger_paths` entry (lockfiles, migrations) escalates to the `global` lane running `full_cmd`.

4. **Make the CI script slot-safe and emit JUnit.** Slot commands run inside the slot worktree with `LOCKTENDER_SLOT_ID`, `LOCKTENDER_BATCH_ID`, `LOCKTENDER_PROFILE`, `LOCKTENDER_SCOPE`, `LOCKTENDER_BASE_SHA`, `LOCKTENDER_COMMIT_SHA`, `LOCKTENDER_ATTEMPT`, `LOCKTENDER_JUNIT_PATH`, `LOCKTENDER_QUARANTINED_TESTS` and related variables. Derive ports, database names and container names from `LOCKTENDER_SLOT_ID` so parallel slots never collide, and write JUnit XML to `$LOCKTENDER_JUNIT_PATH` (`pytest --junitxml`, `gotestsum --junitfile`, `cargo nextest`, Playwright `junit` reporter). Template: [Slot Isolation in Your CI Script](../OPERATIONS.md#5-slot-isolation-in-your-ci-script); language recipes: [FAQ 3](../FAQ_AND_RECIPES.md#3-ready-to-use-polyglot-recipes-go-python-pytest-playwright).

5. **Run it as a lingering user service** so it survives logout and can be upgraded in place:

   ```bash
   sudo loginctl enable-linger "$USER"
   mkdir -p ~/.config/systemd/user
   cat > ~/.config/systemd/user/locktender.service <<'UNIT'
   [Unit]
   Description=Locktender merge queue
   After=network-online.target

   [Service]
   ExecStart=%h/.local/bin/locktender daemon --config %h/.config/locktender/locktender.toml
   Restart=on-failure
   RestartSec=3
   KillMode=mixed
   TimeoutStopSec=15

   [Install]
   WantedBy=default.target
   UNIT
   systemctl --user daemon-reload
   systemctl --user enable --now locktender
   journalctl --user -u locktender -f
   ```

   Keep `Restart=on-failure` (or `always`): it restarts the daemon after a crash, or with exit code 75 if an upgrade could not replace the process. With `KillMode=process` running tests also survive a crash of the daemon. Put forge tokens (`GITHUB_TOKEN`, `GITLAB_TOKEN`) in an `EnvironmentFile=` if you use a forge.

6. **Optional: hard resource isolation.** On a host shared with other services, set `max_cores` / `max_ram_gb` and `enforce_cgroup = true` so each slot runs in a `systemd-run --user --scope` with CPU and memory limits and detached children are killed with the slot. Details and caveats: [Resource isolation](../OPERATIONS.md#resource-isolation-systemd---user--cgroup-v2) and [FAQ 2](../FAQ_AND_RECIPES.md#2-how-do-i-limit-locktender-on-a-shared-server-that-isnt-100-dedicated-to-ci).

## Day to day

**Enqueue.** With GitHub/GitLab, agents add labels (`mq:ready`, `mq:p1`, `mq:p0`, `mq:fast`). With `forge = "git"`, they enqueue branches:

```bash
locktender enqueue --config ~/.config/locktender/locktender.toml --branch agent/slice-42 --priority p1 --author agent-7
locktender dequeue --config ~/.config/locktender/locktender.toml --branch agent/obsolete
```

`--head <full sha>` pins the ticket to a reviewed commit: if someone pushes to the branch before it lands, the ticket is rejected with `head_moved` instead of landing the new commits.

`--author` feeds human-vs-agent conflict routing (see [integrations](integrations.md#routing-conflicts-to-humans-or-agents)).

**Agents on other machines.** No local install is needed; call the CI host over ssh. Non-interactive ssh does not load your login profile, so `~/.local/bin` is usually not on `PATH`; use the absolute binary path:

```bash
ssh ci-host /home/ci/.local/bin/locktender enqueue \
  --config /home/ci/.config/locktender/locktender.toml --branch agent/slice-42 --priority p1
ssh ci-host /home/ci/.local/bin/locktender status \
  --config /home/ci/.config/locktender/locktender.toml --json
```

**Watch.**

```bash
locktender top --config ~/.config/locktender/locktender.toml            # live dashboard: host gauges, slots, stages, queues
locktender top --config ~/.config/locktender/locktender.toml --once     # one frame, for scripts
locktender status --config ~/.config/locktender/locktender.toml         # queue, active slots, recent tickets, totals
locktender status --config ~/.config/locktender/locktender.toml --json  # for status bars and dashboards
locktender advise --config ~/.config/locktender/locktender.toml         # resource recommendations from real runs
```

Run `locktender advise` after a few days of traffic: it compares observed slot CPU/RAM (cold and warm) with your `[runner.resources]` profile and suggests new `min_cores` / `min_ram_gb` / `max_batch_slots`. `--notify-plugins` sends the advice as a `config.advice` event. Stage progress bars in `top` need `[telemetry]` markers in your CI output (see the example config).

**On failure.** A failing batch is bisected so only the culprit is ejected; the rest land. A merge conflict is detected before any CI runs. If a test fails and then passes on retry (`max_flaky_retries`), the batch lands and the test is recorded as flaky. After `quarantine_threshold` flakes within `window_hours`, the test is quarantined for `quarantine_ttl_hours`: it still runs, but its failure no longer fails unrelated batches; a PR that edits the test's own file is held to the strict rule. Use `locktender defang-check` in your CI script to apply quarantine to the exit code, see [FAQ 9.2](../FAQ_AND_RECIPES.md#92-adding-any-test-language-crateslocktender-flakylanguagestoml-locktender-languages--1-line-locktender-defang-check). Manage it by hand with:

```bash
locktender flaky list --config ~/.config/locktender/locktender.toml
locktender flaky quarantine --config ~/.config/locktender/locktender.toml --test "pkg::race_test" --reason "investigating"
locktender flaky resolve --config ~/.config/locktender/locktender.toml --test "pkg::race_test"
```

**Why was it rejected?** With `forge = "git"`, `locktender status` lists `recent_branch_tickets` with their status and the first line of the rejection detail (conflicting paths or failing test); full logs are under `[storage] root_dir`/`logs/`. With GitHub/GitLab, the PR gets `mq:rejected` and a comment with conflicting paths or the failing log tail. Fix, push, and re-enqueue. To push these reports to agents automatically, see [integrations](integrations.md).

**Upgrades.** From a source checkout on your workstation:

```bash
LOCKTENDER_HOST=ci-host scripts/deploy.sh --wait
```

The script builds on the host, validates the new binary with `check-config`, and installs it atomically. The running daemon notices the new binary and replaces itself with it within seconds; local tests keep running, Docker and SSH runs are waited for. Variables and verification: [In-Place Upgrades](../OPERATIONS.md#8-in-place-upgrades).

**Config changes.** Edit the TOML, run `check-config`, then `systemctl --user restart locktender`. See [FAQ 8.9](../FAQ_AND_RECIPES.md#89-zero-downtime-config-tuning).

## Several repositories on one host

- **One daemon, several repos** (a host config with `include_configs`): idle CPU/RAM is shared elastically across repos with P0-aware round-robin, and repos are added or removed without a restart. Give every repo its own `root_dir` and disjoint slot IDs (`[0, 1]`, `[10, 11]`, ...). See [Operations](../OPERATIONS.md#several-projects-on-one-host).
- **One daemon per repo with fixed quotas** (`locktender@<repo>.service` template + `enforce_cgroup`): hard isolation, restarting one repo never touches another. See [FAQ 1](../FAQ_AND_RECIPES.md#1-can-i-run-multiple-copies-of-locktender-on-one-server-for-different-repositories-with-fixed-resource-quotas).

Several repos behind one forge token is Tier 2 (experimental).

## Limits and gotchas

- Alpha software. Back up `[storage] root_dir`/`state.db` before upgrades you can't roll back.
- `gate_context` and `[labels]` are required even with `forge = "git"`.
- Slot IDs drive ports and database names in your scripts; keep them unique across every daemon on the host.
- The first run per slot is cold and can take several times longer than a warm run; don't tune `timeout_mins` on it.
- `enforce_cgroup` and PSI-based pressure limits need Linux with cgroup v2 and `systemd --user`; on macOS they are unavailable.
- Without JUnit XML at `$LOCKTENDER_JUNIT_PATH`, flaky handling falls back to coarse stage-level or log-parsed results.
- Quarantine is temporary by design (TTL); fix the test, then `locktender flaky resolve`.
- An upgrade waits at most 60 minutes for Docker, SSH and external CI runs; after that it requeues the interrupted batch.
- Remote slots (`[[runner.remote_slots]]`, [FAQ 6](../FAQ_AND_RECIPES.md#6-how-do-i-scale-one-locktender-queue-across-a-second-ci-server-over-ssh)) and Docker slots are Tier 2.

## Next steps

- [Operations Guide](../OPERATIONS.md): systemd, observability, slot isolation, upgrades.
- [FAQ and recipes](../FAQ_AND_RECIPES.md): quotas, polyglot recipes, Docker pipelines, best practices.
- RFCs: [0003 warm slots](../rfc/0003-git-engine-and-warm-slots.md), [0004 resource scaling](../rfc/0004-resource-scaling-and-live-telemetry.md), [0005 flaky quarantine](../rfc/0005-flaky-audit-quarantine-and-orca.md), [0007 path queues](../rfc/0007-disjoint-path-queues.md).
- Other guides: [Solo developer](solo.md), [Forge (GitHub/GitLab)](forge.md), [Integrating with your stack](integrations.md).
