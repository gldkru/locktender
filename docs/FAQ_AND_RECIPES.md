# Locktender Best Practices, FAQ & Practical Setup Recipes

Answers to common architecture questions, polyglot setup recipes, and production best practices when running Locktender across **shared servers**, **multiple repositories**, **Docker CI containers**, **Playwright**, **Go**, **Python**, and **Rust**.

---

<a id="support-tiers"></a>
## 0. Support Tiers & Accepted Risks

**Tier 1 (supported production profile)** — the profile Locktender is developed and run against: a private repository whose PRs come only from your own agents/people (no fork PRs), `backend = "local_slots"`, `forge = "git"` (or GitHub/GitLab without fork PRs), `enforce_cgroup = false`, `regenerate` conflict resolvers on the host. Defects reachable in this profile block releases.

**Tier 2 (experimental)** — fork/public repositories, `docker_slots`, `remote_slots`, `external_ci` (Jenkins), `[open_prs]` with auto conflict resolvers on GitHub/GitLab/external forges, several projects sharing one forge token. Hardening exists but is not release-gated; `locktender check-config` prints an `experimental (Tier 2)` warning when any of these is enabled.

Known limitations accepted for now:
- **Untrusted forks:** no guarantee against a hostile fork PR. Host-mode `regenerate` and `local_slots` CI run as the daemon's uid; Docker log/JUnit handoff, remote worker file writes and reaping of stray regen containers are hardened best-effort only.
- **Rate limits:** each project keeps its own limiter even when sharing a token; a limited call may wait up to 5s inline, delaying other projects.
- **Remote push refusals:** classification of unknown GitHub rulesets (GH013) is heuristic. A content refusal rejects a PR only after another push was accepted in between; otherwise the PR is held and retried (at most every 10 min).
- **Outage benches:** a bench may hold the queue up to 600s longer than strictly needed when other scopes are blocked by `pre_land` holds.
- **Resources:** sidecar RAM accounting is approximate when two slot runs overlap; `peak_load1` in the advisor is host-wide.
- **Retries on the same SHA** restore files from the index (`git checkout -- .`), not from a fresh checkout.

## 1. Can I run multiple copies of `locktender` on one server for different repositories with fixed resource quotas?

**Yes — out of the box.** `locktender daemon` binds **zero TCP ports** and stores all state (`bare.git`, `state.db`, `logs/`, `slots/`) inside its configured `[storage] root_dir`.

When you want **strict fixed quotas per repository** (e.g., **Repo 1 = 2 cores / 2 GiB RAM**, **Repo 2 = 4 cores / 8 GiB RAM** on a shared 16-core / 32 GiB server), running one `locktender daemon` per repository via a `systemd --user` template unit (`locktender@<repo>.service`) with `enforce_cgroup = true` gives hard kernel-level isolation: restarting or reconfiguring Repo 1 never interrupts an active batch in Repo 2.

### Step 1: Create per-repo configs (`~/.config/locktender/repo1.toml` & `repo2.toml`)

**Important rule:** Assign **disjoint `batch_slots` / `fast_slot` IDs** across configs (e.g., `0..1` for Repo 1 and `10..11` for Repo 2) so `LOCKTENDER_SLOT_ID`-derived ports (`18080 + SLOT * 100`), Docker Compose project names (`locktender_slot_0` vs `locktender_slot_10`), and shared Postgres test databases never collide.

```toml
# ~/.config/locktender/repo1.toml (Strictly capped to 2 cores & 2 GiB RAM)
[storage]
root_dir = "/srv/locktender/repo1"

[runner]
backend = "local_slots"
batch_slots = [0]
fast_slot = 1
full_cmd = "./scripts/ci-full.sh"
fast_cmd = "./scripts/ci-fast.sh"
timeout_mins = 20
preserve_caches = [".venv", ".pytest_cache"]

[runner.resources]
enabled = true
max_batch_slots = 1
max_cores = 2              # Linux cgroup v2 CPUQuota=200%
max_ram_gb = 2.0           # Linux cgroup v2 MemoryMax=2048M
enforce_cgroup = true

[runner.resources.full]
min_cores = 2
min_ram_gb = 2.0
```

```toml
# ~/.config/locktender/repo2.toml (Strictly capped to 4 cores & 8 GiB RAM)
[storage]
root_dir = "/srv/locktender/repo2"

[runner]
backend = "local_slots"
batch_slots = [10]         # Disjoint slot IDs (10, 11) prevent port/DB collisions with repo1!
fast_slot = 11
full_cmd = "./scripts/ci-full.sh"
fast_cmd = "./scripts/ci-fast.sh"
timeout_mins = 30
preserve_caches = ["target", "node_modules"]

[runner.resources]
enabled = true
max_batch_slots = 1
max_cores = 4              # Linux cgroup v2 CPUQuota=400%
max_ram_gb = 8.0           # Linux cgroup v2 MemoryMax=8192M
enforce_cgroup = true

[runner.resources.full]
min_cores = 4
min_ram_gb = 8.0
```

### Step 2: Launch via a single `systemd --user` template (`~/.config/systemd/user/locktender@.service`)

```ini
[Unit]
Description=Locktender Merge Queue (%i)
After=network-online.target

[Service]
Type=simple
ExecStart=%h/.local/bin/locktender daemon --config %h/.config/locktender/%i.toml
Nice=5
CPUWeight=50
Restart=always
RestartSec=3

[Install]
WantedBy=default.target
```

```bash
loginctl enable-linger "$USER"
systemctl --user daemon-reload
systemctl --user enable --now locktender@repo1 locktender@repo2
```

> **Note:** Editing `repo1.toml` or `repo2.toml` (`min_cores`, `max_cores`, `[flaky]`, `[[plugins]]`, `[queue]`) **hot-reloads automatically** within one `poll_interval_secs` tick via `mtime` detection—no `systemctl restart` required.

---

## 2. How do I limit `locktender` on a shared server that isn't 100% dedicated to CI?

Use `[runner.resources]` in two complementary ways:
1. **Hard ceiling on Locktender itself:** `max_cores = 8`, `max_ram_gb = 12.0`, `enforce_cgroup = true`. Even if `full.min_cores` is higher (e.g., `12`), the guaranteed forward-progress slot (`min_batch_slots = 1`) will **never deadlock**—`locktender` clamps its quota down to `LOCKTENDER_SLOT_CORES = 8` (`CPUQuota=800%`).
2. **Protective cushion for neighbor workloads:** `reserve_cores = 4`, `reserve_ram_gb = 8.0`, `max_load_per_core = 0.85`, `max_cpu_pressure_pct = 25.0`. `locktender` reads live `/proc/meminfo` (`MemAvailable`) and Linux PSI every second, automatically holding back extra speculative slots whenever neighbor services spike RAM or CPU.

---

## 3. Ready-to-Use Polyglot Recipes (Go, Python `pytest`, Playwright)

Every slot receives:
- `LOCKTENDER_SLOT_ID` (`0`, `1`, `10`, ...)
- `LOCKTENDER_SLOT_CORES` & `LOCKTENDER_SLOT_RAM_MB`
- `LOCKTENDER_SLOT_WARMTH` (`cold` | `warm`)
- `LOCKTENDER_BASE_SHA` & `LOCKTENDER_COMMIT_SHA`
- `LOCKTENDER_JUNIT_PATH` (automatic JUnit XML ingestion path for exact flaky test tracking)
- `LOCKTENDER_QUARANTINED_TESTS` (newline-separated test IDs currently under Run-But-Defang quarantine)
- `LOCKTENDER_DOCKER_PROJECT` (`locktender_slot_<id>`)

### 3.1 Go (`go test` / `gotestsum`)
- **Warm caches:** Put `preserve_caches = [".locktender-gocache"]` in `locktender.toml` (or keep `GOMODCACHE` shared across slots at `$HOME/go/pkg/mod` and per-slot build cache in `$PWD/.locktender-gocache`).
- **`scripts/ci-full.sh`:**
  ```bash
  #!/usr/bin/env bash
  set -euo pipefail
  export GOCACHE="$PWD/.locktender-gocache"
  export GOMAXPROCS="${LOCKTENDER_SLOT_CORES:-4}"
  export COMPOSE_PROJECT_NAME="${LOCKTENDER_DOCKER_PROJECT:-locktender_slot_${LOCKTENDER_SLOT_ID:-0}}"

  echo "=== STAGE: Go Vet & Build ==="
  go vet ./...

  echo "=== STAGE: Go Integration Tests ==="
  if command -v gotestsum >/dev/null 2>&1; then
    gotestsum --junitfile="${LOCKTENDER_JUNIT_PATH}" -- -p "${GOMAXPROCS}" -race ./...
  else
    go test -v -p "${GOMAXPROCS}" -race ./...
  fi
  ```

### 3.2 Python (`uv` / `pytest`)
- **Warm caches:** `preserve_caches = [".venv", ".pytest_cache", ".ruff_cache"]`.
- **`scripts/ci-full.sh`:**
  ```bash
  #!/usr/bin/env bash
  set -euo pipefail
  WORKERS="${LOCKTENDER_SLOT_CORES:-4}"
  export COMPOSE_PROJECT_NAME="${LOCKTENDER_DOCKER_PROJECT:-locktender_slot_${LOCKTENDER_SLOT_ID:-0}}"

  echo "=== STAGE: Sync Venv & Lint ==="
  uv sync --frozen
  uv run ruff check .

  echo "=== STAGE: Pytest Suite ==="
  uv run pytest -n "${WORKERS}" --junitxml="${LOCKTENDER_JUNIT_PATH}"
  ```

### 3.3 Playwright / Chromium E2E
- **Enable `enforce_cgroup = true`** on Linux so detached (`setsid`) Chromium browser processes are accurately counted in `memory.peak` and killed atomically via `cgroup.kill` on preemption.
- **Cap Playwright workers to `LOCKTENDER_SLOT_CORES / 2`** (otherwise Playwright inspects host `os.cpus()` = 16, spawns 8–16 browsers inside a 4-core cgroup, and causes self-inflicted UI timeouts).
- **Share browser binaries outside slots:** `export PLAYWRIGHT_BROWSERS_PATH="$HOME/.cache/ms-playwright"`.
- **`scripts/ci-full.sh`:**
  ```bash
  #!/usr/bin/env bash
  set -euo pipefail
  SLOT="${LOCKTENDER_SLOT_ID:-0}"
  PW_WORKERS="$(( (${LOCKTENDER_SLOT_CORES:-4} + 1) / 2 ))"
  export APP_PORT="$((3100 + SLOT * 100))"
  export PLAYWRIGHT_BROWSERS_PATH="$HOME/.cache/ms-playwright"
  export PLAYWRIGHT_JUNIT_OUTPUT_NAME="${LOCKTENDER_JUNIT_PATH}"

  echo "=== STAGE: Playwright E2E ==="
  npx playwright test --workers="${PW_WORKERS}" --reporter=list,junit
  ```

---

## 4. What if my Go/Python tests spin up `docker compose` (`postgres`, `redis`, `kafka`)?

Rootful `dockerd` runs containers in `system.slice` outside your user cgroup, so a `pytest` process may show only `0.2 GiB` RSS while its Docker containers consume `3.0 GiB`.
- Set `sidecar_ram_gb = 3.0` under `[runner.resources.full]`: Locktender will reserve `min_ram_gb + sidecar_ram_gb` on the host before admitting a second slot, while keeping cgroup `MemoryMax` scoped cleanly to the test runner processes. The sidecar reservation of a running slot shrinks only by the RAM the host probe shows was taken since the slot started beyond all slots' process RSS, so a booting sidecar stays reserved while a running one is not counted twice.
- If you forget to set `sidecar_ram_gb`, `locktender advise` (and `[locktender:advisor]` in Orca) automatically compares host RAM deltas during single-slot runs against process-group RSS and recommends the exact `sidecar_ram_gb` value.

---

## 5. Which `[queue] merge_strategy` should I pick (`"no_ff"` vs `"squash"` vs `"rebase"`)?

- **`"no_ff"` (Recommended default for GitHub & GitLab):** Preserves each PR's `head_sha` as second parent (`git commit-tree -p <prev> -p <pr_head>`). One atomic fast-forward push to `main` closes all 4–6 batched PRs/MRs with native purple **Merged** status on both GitHub and GitLab.
- **`"squash"`:** Creates 1 clean linear commit per PR (`<title> (#<pr>)`), assembled in `bare.git` memory. On `forge = "git"` it fast-forwards `main` directly; on `forge = "github"` Locktender pushes the verified linear chain atomically to `main` and closes each PR via REST with a link to the landed commit SHA.
- **`"rebase"`:** Replays every individual commit of each PR linearly onto `main` in `bare.git` memory (`git merge-tree --merge-base=<parent>`), ejecting conflicting PRs in `<20 ms` without a worktree.

---

## 6. How do I scale one `locktender` queue across a second CI server over SSH?

Add `[[runner.remote_slots]]` in `locktender.toml` (requires passwordless SSH key access and Git >= 2.38 on the worker):
```toml
[runner]
backend = "local_slots"
batch_slots = [0, 10]      # slot 0 runs locally; slot 10 runs on ci-worker-2 over SSH!
fast_slot = 2

[[runner.remote_slots]]
slot = 10
ssh_host = "ci-worker-2"
remote_root = "/srv/locktender-worker/my-repo"
```
Locktender pushes only the missing Git delta pack directly from coordinator `bare.git` to `ci-worker-2:/.../bare.git` (`refs/locktender/slot-10`) without touching GitHub/GitLab, maintains warm caches in `ci-worker-2:/.../slots/slot-10`, streams logs & JUnit XML back, and stops remote transient systemd/process-group units cleanly on preemption.

---

## 7. My entire CI pipeline and caches already live inside a Docker image — does `locktender` fit without rewriting pipelines?

**Yes — Locktender includes a native `backend = "docker_slots"` runner (`[runner.docker]`) so existing CI container images run out of the box with zero wrapper scripts.**

### Native `[runner.docker]` Mode (Recommended)
```toml
[runner]
backend = "docker_slots"
batch_slots = [0, 1]
fast_slot = 2
full_cmd = "./ci-pipeline.sh"
fast_cmd = "./ci-lint.sh"
timeout_mins = 35

[runner.docker]
image = "ghcr.io/your-org/ci-runner:latest"
docker_bin = "docker"          # or "podman"
workdir = "/workspace"         # bind-mounts `slots/slot-<id>`
cache_mount = "/cache"         # mounts per-slot volume `locktender_cache_<repo>_<trusted|untrusted>_slot_<id>:/cache`
shm_size = "2g"                # avoids Playwright/Chromium `/dev/shm` 64MB crashes
map_host_user = true           # passes `--user <uid>:<gid>` so host `git clean -ffdx` stays clean
```

Under `backend = "docker_slots"`, Locktender automatically:
1. Enforces kernel cgroup limits directly on the container via `--cpus=<LOCKTENDER_SLOT_CORES>` and `--memory=<LOCKTENDER_SLOT_RAM_MB>m`.
2. Mounts a dedicated warm Docker named volume per slot (`LOCKTENDER_CACHE_DIR="/cache"`) and tracks Cold $\to$ Warm volume transitions across daemon restarts.
3. Mounts a fresh private per-run directory (never `logs/` itself) at `/locktender-logs` for `LOCKTENDER_JUNIT_PATH`; after the run the daemon copies the report into `logs/` only if it is a regular file of at most 64 MiB, and deletes the per-run directory. Other files written to `/locktender-logs` are discarded.
4. Samples true container RSS inside `dockerd` (`docker stats --no-stream`) so Cold/Warm SQLite `P95` calibration reflects actual container memory rather than the 25 MiB `docker` CLI client.
5. Executes `docker rm -f locktender_<repo>_slot_<id>` on `P0` preemption or timeout so zero detached containers leak CPU in `dockerd`.

### Manual Shell Wrapper Alternative (When Mixing Host Steps + `docker run` inside `backend = "local_slots"`)
```bash
#!/usr/bin/env bash
set -euo pipefail
SLOT="${LOCKTENDER_SLOT_ID:-0}"
CONTAINER="locktender_ci_slot_${SLOT}"

# Clean any leftover container from a prior hard kill, and ensure clean stop on SIGTERM/SIGINT:
docker rm -f "${CONTAINER}" >/dev/null 2>&1 || true
trap 'docker rm -f "${CONTAINER}" >/dev/null 2>&1 || true' TERM INT EXIT

docker run --rm --init \
  --name "${CONTAINER}" \
  --user "$(id -u):$(id -g)" \
  --cpus="${LOCKTENDER_SLOT_CORES:-4}" \
  --memory="${LOCKTENDER_SLOT_RAM_MB:-4096}m" \
  -e LOCKTENDER_SLOT_ID="${SLOT}" \
  -e LOCKTENDER_BASE_SHA="${LOCKTENDER_BASE_SHA:-}" \
  -e LOCKTENDER_QUARANTINED_TESTS="${LOCKTENDER_QUARANTINED_TESTS:-}" \
  -e LOCKTENDER_JUNIT_PATH="/workspace/.locktender-junit.xml" \
  -v "$PWD:/workspace" \
  -v "locktender_cache_slot_${SLOT}:/cache" \
  -w /workspace \
  my-ci-runner:latest ./ci-pipeline.sh

if [[ -f "$PWD/.locktender-junit.xml" && -n "${LOCKTENDER_JUNIT_PATH:-}" ]]; then
  mv "$PWD/.locktender-junit.xml" "${LOCKTENDER_JUNIT_PATH}"
fi
```

### Three rules for containerized pipelines
1. **Pass `--user "$(id -u):$(id -g)"` and store build caches in a per-slot named volume (`locktender_cache_slot_${SLOT}:/cache`):** Prevents `root`-owned build artifacts inside `$PWD` from breaking host-side `git clean -ffdx`, and keeps host `git checkout` instant.
2. **Account for `dockerd` RAM via `sidecar_ram_gb`:** Because the `docker` CLI process uses only ~25 MiB while container compilation happens inside `dockerd` (`system.slice`), set `sidecar_ram_gb` (or follow `locktender advise`) so `AdmissionController` reserves the container's true host RAM footprint.
3. **Name the container (`locktender_ci_slot_${SLOT}`) with a `TERM`/`EXIT` `docker rm -f` trap:** Ensures `P0` preemption kills the container inside `dockerd` immediately rather than leaving a detached container burning CPU.

---

## 8. Production Recommendations & Best Practices

### 8.1 Two-Tier Verification Split (Fast Worker Sanity $\to$ Batched Warm Gate)
- **In agent worktrees (agent machines):** Run only fast local feedback (`cargo check`, linter, unit test of the touched package — **1–2 minutes max**). Never run the full 20-minute integration/E2E suite per agent branch.
- **In Locktender (CI host):** Run the heavy full suite **once per 4–6 PR batch** in warm slots. This cuts total CI compute by 4–8x and eliminates agent rebase loops.

### 8.2 Right-Sizing `max_batch_size` & `monster_diff_files_threshold`
- **Sweet spot (`max_batch_size = 4..6`):** With a 5–10% branch defect rate, batches of 4–6 PRs maximize throughput while keeping binary bisection to at most 2–3 steps ($\lceil \log_2 4 \rceil = 2$). Overly huge batches (15–20 PRs) increase the odds that *two* broken PRs land in the same batch, multiplying bisection runs.
- **Isolate huge refactors (`monster_diff_files_threshold = 40`):** Keep monster PRs in solo batches so a 90-file refactor never blocks or triggers bisection for three 2-file `P1` fixes.
- **Short batching window (`batch_wait_secs = 15..25`):** Gives parallel agents finishing around the same minute time to coalesce into one batch without adding noticeable latency when the queue is quiet.

### 8.3 CPU & RAM Calibration: One Unthrottled Slot Beats Two Starved Slots
- **Avoid CPU oversubscription:** If your test harness already parallelizes internally (e.g., spawning `rustc` + `clippy` + headless UI tests across 12 threads), forcing 2 concurrent `Full` slots onto 16 cores drives `load1 > 28` and manufactures artificial timeout flakes.
- **Trust Cold vs. Warm empirical calibration:** Start with conservative `[runner.resources.full]` floors, run 4–5 real batches, and check `locktender advise` (or automatic `[locktender:advisor]` messages in Orca). Keep `max_concurrent_cold_slots = 1` so two brand-new cold slots never trigger simultaneous full-workspace link storms.

### 8.4 Cache Tiering (`preserve_caches` vs. Shared Host Caches)
- **Keep project-incremental dirs per slot (`preserve_caches`):** `target`, `node_modules`, `.venv`, `.locktender-gocache`, `.pytest_cache`.
- **Move immutable/shared caches out to the host (`$HOME/.cache`):** `RUSTC_WRAPPER=sccache`, `GOMODCACHE`, `~/.cargo/registry`, `PLAYWRIGHT_BROWSERS_PATH`. Sharing these across all slots saves tens of gigabytes of SSD space and turns a new slot's first "cold" compile into a warm `sccache` hit storm.

### 8.5 Zero Hardcoded Ports, Containers, or DB Names
- Derive **every** ephemeral port, database name, tmpdir, and Docker Compose project from `LOCKTENDER_SLOT_ID` (`PORT=$((18080 + LOCKTENDER_SLOT_ID * 100))`, `COMPOSE_PROJECT_NAME="${LOCKTENDER_DOCKER_PROJECT}"`).
- When running **multiple `locktender` daemons on one server**, assign non-overlapping slot ID ranges (`batch_slots = [0, 1]` for Repo A, `batch_slots = [10, 11]` for Repo B) and set `enforce_cgroup = true` with `max_cores` / `max_ram_gb`.

### 8.6 Priority & Fast-Track Discipline
- **`P0` (`mq:p0`):** Reserve strictly for production hotfixes / broken-build emergencies (`P0` preempts running batches).
- **`P1` (`mq:p1`):** Infrastructure unblockers, shared trait/schema prerequisites, harness upgrades.
- **`P2` (`mq:ready`):** Default lane for 90% of agent feature/bugfix work (`aging_points_per_min = 2` guarantees old `P2` branches naturally overtake fresh `P1`s and never starve).
- **`P3` (`mq:low`):** Sweeping background cleanups or non-urgent refactors.
- **`fast_track_paths` & `global_trigger_paths`:** Put `docs/**`, `*.md`, `.agents/**` in `fast_track_paths` (7-second verification instead of 10+ minutes), and put lockfiles/migrations (`Cargo.lock`, `pnpm-lock.yaml`, `migrations/**`) in `global_trigger_paths` so mid-flight `main` updates to lockfiles always force a clean re-verify.

### 8.7 Flaky Test Hygiene (`LOCKTENDER_JUNIT_PATH` + TTL Quarantine)
- Always wire `LOCKTENDER_JUNIT_PATH` (`pytest --junitxml`, `gotestsum --junitfile`, `playwright --reporter=junit`, `cargo-nextest`) so proven flakes are quarantined at the **individual test ID** level rather than falling back to coarse `stage:*` observation.
- Keep `quarantine_ttl_hours = 72` enabled: Run-But-Defang quarantine is a temporary shock absorber that stops 1 flaky test from taxing unrelated batches by 20 minutes each while an agent fixes the underlying race from `[locktender:quarantine]`.

### 8.8 Branch Protection (`Single Gate`) & Merge Strategy
- On GitHub/GitLab, restrict direct pushes on `main` to `locktender-bot`, require only the `locktender/gate` status check, and **turn off** platform *"Require branches to be up to date before merging"* (Locktender enforces exact ancestry atomically via CAS fast-forward pushes without platform rebase storms).
- Prefer `merge_strategy = "no_ff"` on GitHub/GitLab whenever possible so batched PRs/MRs transition to native **Merged** status in a single push; use `"squash"` or `"rebase"` when repository policy mandates strictly linear `git log` history.

### 8.9 Zero-Downtime Config Tuning
- Run `locktender check-config --config locktender.toml` before saving edits.
- `locktender daemon` watches `locktender.toml` `mtime` and hot-reloads `[runner.resources]`, `[queue]`, `[flaky]`, `[scopes.*]`, and `[[plugins]]` live on the next reconcile tick—never `kill -9` an active daemon mid-batch just to adjust `min_cores` or quarantine thresholds.

---

## 9. Universal Plugins, New Test Languages, Jenkins CI & External Forges (`RFC 0008`)

### 9.1 Event-Bus & Policy-Gate Plugins (`[[plugins]]`: Orca, `agy`, Claude Code, Codex, Webhooks)

Locktender keeps external agent harnesses and policy hooks out of the core merge-queue state machine via `[[plugins]]` (`JSON-over-stdin` subprocesses or `webhook_url` HTTP endpoints):

```toml
# 1. Zero-code declarative webhook (pure Rust — 0 subprocesses, 0 extra runtimes!):
[[plugins]]
name = "team-chat"
events = ["pr.conflict", "batch.land_rejected", "flaky.main_flake"]
webhook_url = "${CHAT_WEBHOOK_URL}"
headers = { Authorization = "Bearer ${CHAT_TOKEN}" }
body_template = '{"text":"{{subject}}\n\n{{markdown_body}}"}'
required_env = ["CHAT_WEBHOOK_URL", "CHAT_TOKEN"]

# 2. Orca Orchestrator as a typed TypeScript + Bun plugin (`plugins/orca/index.ts`):
[[plugins]]
name = "orca"
events = ["batch.landed", "pr.rejected", "flaky.quarantined", "config.advice", "plugin.ping"]
cmd = "./plugins/orca/index.ts"
required_env = ["LOCKTENDER_ORCA_TO"]
env = { LOCKTENDER_ORCA_TO = "run:run_00108690816d", LOCKTENDER_ORCA_SSH_HOST = "build-host" }
timeout_secs = 10
on_error = "warn" # plugin crashes/timeouts never stall `main` merges

# 3. Wake Antigravity (`agy`), Claude Code, or Codex on CI rejection / flaky quarantine:
[[plugins]]
name = "agent-fixer"
events = ["pr.rejected", "flaky.quarantined"]
cmd = "./plugins/agent-cli/index.ts"
env = { LOCKTENDER_AGENT_DRIVER = "agy", LOCKTENDER_AGENT_WORKDIR = "/srv/worktrees/autofix" }

# 4. Synchronous `pre_land` deploy-freeze gate (holds verified batches without re-running 20m CI!):
[[plugins]]
name = "deploy-freeze"
mode = "policy_gate"
events = ["pre_land"]
cmd = "./plugins/deploy-freeze/index.ts" # prints `{"allow": false, "reason": "prod freeze"}` or `{"allow": true}`
on_error = "deny"
```

Scaffold, inspect, and dry-run plugins locally (without triggering a real CI wave):
```bash
locktender plugins schema
locktender plugins init deploy-freeze --mode policy-gate # creates plugins/deploy-freeze/{index.ts,README.md}
locktender plugins list --config locktender.toml
locktender plugins test --config locktender.toml --name orca --event batch.landed
locktender plugins ping --config locktender.toml
# Optional: compile a TS plugin into a single native binary for zero-runtime headless nodes:
bun build --compile ./plugins/orca/index.ts --outfile /usr/local/bin/locktender-plugin-orca
```

#### 9.1.1 Zero-Code Webhook Recipes: Slack, Telegram, Discord, Mattermost & Linear

All five services below run **purely in Rust inside `PluginHost`** (`0` subprocesses, `0` Bun/Node/Python runtimes) using `webhook_url`, `headers`, `required_env`, and JSON-escaped `body_template`.

> **Placeholder Reference:**
> - `${ENV_VAR}` (expanded from `[plugins.env]` or host environment **before** event substitution — untrusted PR subjects containing `${SECRET}` are never expanded) works in `webhook_url`, `headers`, and `body_template`.
> - `{{event}}`, `{{repo}}`, `{{target_branch}}`, `{{priority}}`, `{{subject}}`, `{{markdown_body}}`, `{{timestamp}}`, and `{{payload}}` (raw JSON object) are JSON-escaped automatically in `body_template`.

##### 1. Slack (Incoming Webhook)

Create an Incoming Webhook in your Slack App (`Incoming Webhooks -> Add New Webhook to Workspace`) and export `SLACK_WEBHOOK_URL`:

```toml
[[plugins]]
name = "slack"
events = ["batch.landed", "pr.conflict", "pr.ci_failed", "batch.land_rejected", "flaky.main_flake"]
webhook_url = "${SLACK_WEBHOOK_URL}"
body_template = '{"text":"*{{subject}}*\n{{markdown_body}}"}'
required_env = ["SLACK_WEBHOOK_URL"]
timeout_secs = 10
on_error = "warn"
```

```bash
export SLACK_WEBHOOK_URL="https://hooks.slack.com/services/T000/B000/XXXX"
locktender plugins test --config locktender.toml --name slack --event batch.landed
```

##### 2. Telegram (Bot API `sendMessage`)

Create a bot via `@BotFather`, add it to your group/channel, and export `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` (for supergroups/channels this is a negative ID like `-1001234567890`). For a specific forum topic, add `"message_thread_id":${TELEGRAM_THREAD_ID}` inside `body_template`:

```toml
[[plugins]]
name = "telegram"
events = ["pr.conflict", "batch.land_rejected", "flaky.main_flake", "flaky.quarantined"]
webhook_url = "https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage"
body_template = '{"chat_id":"${TELEGRAM_CHAT_ID}","disable_web_page_preview":true,"text":"{{subject}}\n\n{{markdown_body}}"}'
required_env = ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"]
timeout_secs = 10
on_error = "warn"
```

```bash
export TELEGRAM_BOT_TOKEN="123456:ABC-DEF..."
export TELEGRAM_CHAT_ID="-1001234567890"
locktender plugins test --config locktender.toml --name telegram --event pr.conflict
```

##### 3. Discord (Channel Webhook)

Open **Channel Settings $\to$ Integrations $\to$ Webhooks $\to$ New Webhook**, copy the URL, and export `DISCORD_WEBHOOK_URL`. Using an `embed` avoids Discord's 2,000-character `content` limit (embed descriptions allow up to 4,096 characters):

```toml
[[plugins]]
name = "discord"
events = ["batch.landed", "pr.conflict", "flaky.main_flake", "flaky.quarantined"]
webhook_url = "${DISCORD_WEBHOOK_URL}"
body_template = '{"username":"Locktender","embeds":[{"title":"{{subject}}","description":"{{markdown_body}}","footer":{"text":"{{repo}} @ {{target_branch}} ({{event}})"}}]}'
required_env = ["DISCORD_WEBHOOK_URL"]
timeout_secs = 10
on_error = "warn"
```

```bash
export DISCORD_WEBHOOK_URL="https://discord.com/api/webhooks/123456789/abcdef..."
locktender plugins test --config locktender.toml --name discord --event batch.landed
```

##### 4. Mattermost (Incoming Webhook)

Create an Incoming Webhook in **Integrations $\to$ Incoming Webhooks** and export `MATTERMOST_WEBHOOK_URL` (optionally overriding `MATTERMOST_CHANNEL` if your webhook allows channel override):

```toml
[[plugins]]
name = "mattermost"
events = ["batch.landed", "pr.conflict", "pr.ci_failed", "flaky.main_flake"]
webhook_url = "${MATTERMOST_WEBHOOK_URL}"
body_template = '{"username":"Locktender","channel":"${MATTERMOST_CHANNEL}","text":"#### {{subject}}\n\n{{markdown_body}}"}'
required_env = ["MATTERMOST_WEBHOOK_URL", "MATTERMOST_CHANNEL"]
timeout_secs = 10
on_error = "warn"
```

```bash
export MATTERMOST_WEBHOOK_URL="https://mattermost.corp.local/hooks/xxxxxxxxxxxx"
export MATTERMOST_CHANNEL="ci-merge-queue"
locktender plugins test --config locktender.toml --name mattermost --event pr.conflict
```

##### 5. Linear (GraphQL API — Auto-Create Issues on `main-flake` / Quarantine)

Generate a Personal API Key in **Linear Settings $\to$ Security & access $\to$ Personal API keys** (Linear expects the raw key in `Authorization`, **without** a `Bearer ` prefix!) and grab your `teamId` UUID (from Linear GraphQL `{ teams { nodes { id key name } } }` or `linear team list`):

```toml
[[plugins]]
name = "linear-flaky-issues"
events = ["flaky.main_flake", "flaky.quarantined"]
webhook_url = "https://api.linear.app/graphql"
headers = { Authorization = "${LINEAR_API_KEY}" }
body_template = '{"query":"mutation($input:IssueCreateInput!){issueCreate(input:$input){success issue{identifier url}}}","variables":{"input":{"teamId":"${LINEAR_TEAM_ID}","title":"{{subject}}","description":"{{markdown_body}}\n\nRepo: `{{repo}}` (`{{target_branch}}`), event: `{{event}}`"}}}'
required_env = ["LINEAR_API_KEY", "LINEAR_TEAM_ID"]
timeout_secs = 10
on_error = "warn"
```

```bash
export LINEAR_API_KEY="lin_api_xxxxxxxxxxxxxxxx"
export LINEAR_TEAM_ID="00000000-0000-0000-0000-000000000000"
locktender plugins test --config locktender.toml --name linear-flaky-issues --event flaky.main_flake
```

> **Tip for Advanced Linear Workflows (Ticket Commenting & Deduplication):**
> The zero-code GraphQL webhook above creates a fresh Linear issue per alert (ideal for rare, high-signal `flaky.main_flake` / `flaky.quarantined` events). If you instead want to **comment on an existing `ENG-123` ticket** extracted from the PR branch/title or **auto-close/deduplicate** flaky issues on `flaky.main_flake_resolved`, scaffold a 25-line TypeScript + Bun plugin via `locktender plugins init linear-sync` (uses [`sdk/ts/locktender-plugin.ts`](../sdk/ts/locktender-plugin.ts) with full typed access to `envelope.payload`).

### 9.2 Adding Any Test Language (`crates/locktender-flaky/languages/*.toml`, `locktender languages` & 1-Line `locktender defang-check`)

No Rust core edits are required to add a new language:
1. **Via JUnit XML (`$LOCKTENDER_JUNIT_PATH`):** Works automatically for **any** language/framework out-of-the-box.
2. **Via Visual Per-Language TOML Packs ([`crates/locktender-flaky/languages/`](../crates/locktender-flaky/languages/)):** Out-of-the-box stdout packs are compiled directly into `locktender-flaky` one file per ecosystem (`rust.toml`, `go.toml`, `python.toml`, `ruby.toml`, `javascript.toml`, `jvm.toml`, `dotnet.toml`, `php.toml`, `elixir.toml`). To add a custom language (see [`plugins/custom-language-zig/zig.toml`](../plugins/custom-language-zig/zig.toml)) without recompiling `locktender`, drop a `.toml` file into `[flaky] languages_dir = "/etc/locktender/languages"` and verify it with:
   ```bash
   locktender languages list --config locktender.toml
   locktender languages parse --log /tmp/sample-ci.log --config locktender.toml
   ```

To enable **Run-But-Defang** quarantine (including the **Strict Fix Rule**, which refuses quarantine exemption whenever the PR itself touched the failing test's file/stem) in **any** language without writing custom quarantine wrapper scripts, add one line after your test runner:

```bash
#!/usr/bin/env bash
set -uo pipefail
echo "=== STAGE: Ruby RSpec Suite ==="

bundle exec rspec \
  --format progress \
  --format RspecJunitFormatter --out "${LOCKTENDER_JUNIT_PATH}"
RSPEC_RC=$?

# Exits 0 if RSPEC_RC == 0, OR if every failed spec is an active untouched entry in
# $LOCKTENDER_QUARANTINED_TESTS (printing `⚠ [locktender:quarantine-hit] <id>` for audit):
locktender defang-check --exit-code "${RSPEC_RC}" --junit "${LOCKTENDER_JUNIT_PATH}"
```

### 9.3 Plugging into Jenkins, TeamCity, Buildkite, or GitLab CI (`backend = "external_ci"`)

When corporate policy requires builds to run on an existing CI farm instead of local or Docker warm slots, Locktender still handles batch `--no-ff` assembly, priority aging, speculative stacking, `Smart Main Update`, and binary bisection while delegating execution via 3 hooks (`plugins/external-ci-jenkins/`):

```toml
[runner]
backend = "external_ci"
batch_slots = [0, 1] # logical concurrent pipeline lanes

[runner.external]
push_staging_ref    = "refs/heads/locktender-ci/slot-{slot}" # auto-pushed before `start_cmd`, deleted on finish
cleanup_staging_ref = true
poll_interval_secs  = 15
start_cmd  = "./plugins/external-ci-jenkins/start.ts"  # prints external build/queue URL on line 1
poll_cmd   = "./plugins/external-ci-jenkins/poll.ts"   # exit 0 = pass, exit 10 = running, other = fail
cancel_cmd = "./plugins/external-ci-jenkins/cancel.ts"
env = { JENKINS_URL = "https://jenkins.corp.local", JENKINS_JOB = "monorepo-gate" }
```

### 9.4 Plugging into GitLab Self-Hosted, Gitea, or Bitbucket (`forge = "external"`)

Connect any code-review platform via JSON-over-stdio hooks (`plugins/external-forge-gitlab/`):

```toml
[repo]
forge = "external"
owner = "corp"
name = "monorepo"
target_branch = "main"
remote_url = "git@gitlab.corp.local:corp/monorepo.git"

[repo.external_forge]
fetch_refspecs  = ["+refs/merge-requests/*/head:refs/remotes/origin/mr/*"]
list_prs_cmd    = "./plugins/external-forge-gitlab/list-mrs.ts"
set_status_cmd  = "./plugins/external-forge-gitlab/set-status.ts"
reject_pr_cmd   = "./plugins/external-forge-gitlab/reject-mr.ts"
finalize_pr_cmd = "./plugins/external-forge-gitlab/finalize-mr.ts" # closes linear `squash`/`rebase` MRs
env = { GITLAB_API_URL = "https://gitlab.corp.local/api/v4", GITLAB_PROJECT_ID = "42" }
```

---

## 10. Mixed Human + Agent Conflict Routing, Native GitLab, Webhooks, Multi-Repo Broker & `locktender top`

### 10.1 Who Resolves Merge Conflicts? (Mixed Human + Agent Teams)

When `git merge-tree` detects a merge conflict while assembling a batch (in ~10 ms, before burning any CI CPU):
1. **On GitHub (`forge = "github"`) or Native GitLab (`forge = "gitlab"`):** Locktender removes the `mq:*` queue label, adds `mq:rejected`, and posts a structured Markdown comment on the PR/MR listing the exact `conflicting_files`—triggering native GitHub/GitLab notifications for human developers.
2. **On the Plugin Bus (`pr.conflict` + `author`):** Locktender extracts `author` automatically (GitHub `user.login`, GitLab `author.username`, or `git log -1 --format=%ae` / `locktender enqueue --author` for `forge = "git"`) and emits **`pr.conflict`** (aliased with `pr.rejected`).
3. **Separating Agents from Humans ([`plugins/conflict-router/`](../plugins/conflict-router/README.md)):**
   ```toml
   [[plugins]]
   name = "conflict-router"
   events = ["pr.conflict"]
   cmd = "./plugins/conflict-router/index.ts"
   env = {
     LOCKTENDER_AGENT_PATTERNS = "agent/*,bot,*-bot,orca*,claude*,codex*,agy*",
     LOCKTENDER_AGENT_CONFLICT_CMD = "./plugins/agent-cli/index.ts",
     LOCKTENDER_HUMAN_WEBHOOK_URL = "https://hooks.slack.com/services/T00/B00/XXX"
   }
   ```
   - **Agent branch/author:** Wakes the coding agent (`orca` / `claude` / `codex` / `agy`) to rebase onto `main` and re-enqueue automatically.
   - **Human branch/author:** **Never** force-pushes or touches the human's branch; sends an `@author` alert to Slack/Telegram/Mattermost with the exact conflicting file list and one-line `git fetch origin main && git merge origin/main`.

### 10.2 Native GitLab REST API v4 (`forge = "gitlab"`) & `<10 ms` Webhooks (`[webhooks]`)

For corporate GitLab Self-Hosted or GitLab.com without spawning shell hooks:
```toml
[repo]
forge = "gitlab" # requires `GITLAB_TOKEN` environment variable
owner = "corp"
name = "monorepo"
target_branch = "main"
remote_url = "git@gitlab.corp.local:corp/monorepo.git"
gitlab_api_base = "https://gitlab.corp.local/api/v4"
gitlab_project_id = "corp/monorepo" # or numeric project ID "42"

[webhooks]
enabled = true
bind = "0.0.0.0:9876"
secret_env = "LOCKTENDER_WEBHOOK_SECRET" # mandatory on non-loopback binds unless `allow_unsigned = true`
debounce_ms = 1500                      # coalesces burst webhook POSTs per repo to protect Forge API quotas
```
Point GitHub (`POST http://<runner>:9876/webhooks/github`, `X-Hub-Signature-256` HMAC-SHA256) or GitLab (`POST http://<runner>:9876/webhooks/gitlab`, `X-Gitlab-Token`) at the daemon to wake the reconciler in `<10 ms` instead of waiting for `poll_interval_secs`.

### 10.3 One Daemon, Many Projects (Host Config) & `locktender top`

Instead of static per-repo systemd hard caps that strand idle CPU cores, one `locktender daemon` can manage multiple repositories with **live cross-repo CPU/RAM reservation accounting** and `P0`-aware fair round-robin scheduling (an active repo elastically borrows 100% of an idle neighbor's capacity). Start it with a host config, a file without `[repo]`:
```toml
include_configs = ["/etc/locktender/repo-go.toml", "/etc/locktender/projects.d"]
```
Projects are added, drained and released, or rebuilt as their files change, without restarting the daemon; see [Operations: several projects on one host](OPERATIONS.md#several-projects-on-one-host).
Monitor all managed repositories, host CPU/RAM/PSI gauges, active warm slots, stage progress bars, and queues in real time from any SSH session with:
```bash
locktender top --config /etc/locktender/locktender.toml
```

### 10.4 Auto-Healing Generated & Lockfile Conflicts (`[[queue.conflict_resolvers]]`)

When 10–100 parallel agents add dependencies or update schemas, `Cargo.lock`, `bun.lock`, `pnpm-lock.yaml`, `go.sum`, and `*.gen.go` collide constantly even when hand-written code (`Cargo.toml`, `package.json`, `*.proto`) merges cleanly.

Configure `[[queue.conflict_resolvers]]` so Locktender resolves **generated-only** conflicts directly inside the queue's 2-parent merge commit (`git commit-tree <healed_tree> -p <prev_tip> -p <pr_head_sha>`) — **without force-pushing to the author's branch** and while preserving atomic `--no-ff` PR closure:

```toml
[[queue.conflict_resolvers]]
name = "rust-lockfile"
paths = ["Cargo.lock"]
strategy = "regenerate"          # "regenerate" | "ours" | "theirs" | "union"
cmd = "cargo update --workspace --offline || cargo update --workspace"
timeout_secs = 60

[[queue.conflict_resolvers]]
name = "bun-lockfile"
paths = ["bun.lock", "bun.lockb"]
strategy = "regenerate"
cmd = "bun install"
timeout_secs = 60

[[queue.conflict_resolvers]]
name = "go-codegen"
paths = ["go.sum", "**/*.gen.go", "**/mock_*.go"]
strategy = "regenerate"
cmd = "go mod tidy && go generate ./..."
timeout_secs = 90
```

Safety invariants & threat model:
1. **100% Rule:** Auto-resolution triggers **only** when every conflicting file in the PR matches a resolver rule (any conflict in normal source code rejects immediately in 15 ms).
2. **Strict Output Whitelist:** After `cmd` runs in the warm slot, `locktender-git` stages only dirty files matching `paths`, then diffs the healed tree against the pre-regenerate (stage-A) tree with `git diff-tree`; any changed path outside `paths` rolls back and rejects safely — including changes a generator hides from `git status` by running `git commit`/`git add` itself. A failing, timed-out, or whitelist-violating `cmd` is logged and audited (`regenerate_failed` / `open_pr_regenerate_failed`) with its exit status and the last 4 KiB of its combined stdout/stderr.
3. **Fork & Whole-Tree Trust Boundary:** External fork PRs (including deleted forks where GitHub returns `head.repo: null`, or GitLab MRs with missing/different `source_project_id`) fail closed as `is_fork = true`. Because `regenerate` *executes* the tree it heals (`npm install`, `go generate`, `build.rs`), it runs only when **every** commit in that tree is trusted: the base is landed `target_branch` history (or a speculative parent tip whose PRs are all non-fork, recursively), and no fork PR has been folded into the batch before the conflicting PR. Once a fork PR enters a batch chain (`AssembleBatch`, `RestitchAndLand`, speculative children), every later PR in that chain gets only the in-memory `ours`/`theirs`/`union` resolvers; `InspectMainDrift` never executes `regenerate`; `[open_prs]` never regenerates fork branches. Unknown provenance fails closed. `regenerate` runs in a dedicated `slots/regen-<slot>` worktree (and, under `docker_slots`, a dedicated `locktender_regen_cache_<ns>_slot_<slot>` volume) that CI never uses, so `node_modules` / `target/` / package caches written by fork CI are never executed by a trusted `regenerate`.
4. **Host-Mode `regenerate` Is Not a Sandbox:** Under `local_slots` / `remote_slots` (no container), `regenerate` runs on the daemon host **as the daemon's uid**. Locktender clears the environment to a short allowlist (no `SSH_AUTH_SOCK`, forge tokens, `XDG_CONFIG_HOME`, or credential-bearing `SCCACHE_*` vars), points `HOME` at a fresh empty directory, sets `GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`, `GIT_TERMINAL_PROMPT=0`, clears `credential.helper`, and redirects `origin` pushes to an unusable URL. This only stops tools from picking up credentials **automatically**: a same-uid process can still read the daemon's `/proc/$PPID/environ` (Linux; e.g. `GITHUB_TOKEN`), `~/.ssh`, `~/.git-credentials`, `locktender.toml`, and `bare.git/config` by absolute path. Never embed tokens in `remote_url`. Repositories that accept untrusted contributors require `backend = "docker_slots"` (the container only sees the slot worktree, never `bare.git`, the daemon's `/proc`, or host credentials); fork and public repos are Tier 2 (experimental), see [Support Tiers](#support-tiers).
5. **CI Cache Namespaces for Fork PRs:** A CI run is *trusted* only when every commit in its tested tree is trusted (the same whole-tree notion as `regenerate`: no fork PR in the batch or any speculative ancestor; unknown provenance is untrusted). Untrusted runs never share warm caches with trusted ones: on `local_slots`/`docker_slots`/remote workers, switching a slot between namespaces parks the in-tree `preserve_caches` dirs under `slots/.locktender-cache-ns/slot-<id>/<trusted|untrusted>/tree/`, runs `git clean -ffdx` (including ignored files) through the hardened host git, and moves the other namespace's caches back in, so a build-script artifact planted by fork CI is never executed by a later trusted run. Each run also gets `LOCKTENDER_TRUSTED=1|0`, `LOCKTENDER_CACHE_NAMESPACE`, and a namespaced `LOCKTENDER_CACHE_DIR` (`docker_slots`: volume `locktender_cache_<repo>_<trusted|untrusted>_slot_<id>`); untrusted runs inherit only a non-secret env allowlist (`CI`, `TERM`, `LANG`, `LANGUAGE`, `TZ`, `NO_COLOR`, `LC_*`; on `local_slots` also `PATH`, `HOME`, `USER`, `LOGNAME`, `SHELL`, `TMPDIR`, `XDG_RUNTIME_DIR`, `DBUS_SESSION_BUS_ADDRESS` and toolchain locations `CARGO_HOME`, `RUSTUP_HOME`, `GOROOT`, `GOPATH`, `JAVA_HOME`, `PNPM_HOME`, `BUN_INSTALL`; on `docker_slots` only those `env_passthrough` names), so tokens such as `NPM_TOKEN`, `AWS_*`, `SCCACHE_*` or a shared `CARGO_TARGET_DIR` never reach fork CI, and get empty `RUSTC_WRAPPER`/`RUSTC_WORKSPACE_WRAPPER` (overriding a repo's `build.rustc-wrapper`). `external_ci` hooks receive `LOCKTENDER_TRUSTED` and must pick a separate cache themselves. After upgrading, each slot's first run discards its existing in-tree caches once (their provenance is unknown), and old `locktender_cache_<repo>_slot_<id>` volumes can be removed. Host mode limits only *cooperating* builds: fork code running as the daemon's uid can still write anywhere that uid can (including `slots/.locktender-cache-ns/`) or reach a host-local sccache server; isolating adversarial fork CI requires `docker_slots` with a network that cannot reach shared cache servers.
6. **Slot Worktree Git Hardening:** CI containers and `regenerate` can write anything inside a slot worktree, including replacing `<slot>/.git` with a directory carrying `core.fsmonitor`, `core.hooksPath`, or `core.sshCommand`. Every host-side git command on a slot (`checkout`, `clean`, `status`, `add`, `write-tree`; also on `remote_slots` workers) therefore runs with the host-owned admin dir `bare.git/worktrees/<name>` as explicit `--git-dir` plus `--work-tree`, `-c core.fsmonitor=false -c core.hooksPath=/dev/null -c protocol.allow=never`, and `<slot>/.git` is rewritten to its exact `gitdir:` pointer before each reuse. Keep `bare.git` out of any container mount (`[runner.docker] extra_args`).
7. **Full CI Gate:** The regenerated tree runs through the normal slot test suite (`full_cmd`) before `main` ever fast-forwards; `locktender status` and `locktender top` report `auto_healed_conflicts`.

### 10.5 Proactive Open-PR/MR Drift & GitLab CE `Push Hook` Auto-Updater (`[open_prs]`)

> **Why GitLab CE / GitHub Webhooks Don't Emit a Dedicated "MR Just Conflicted" Event:**
> When `main` advances, GitLab Community Edition (and GitHub) recalculates open MR/PR mergeability lazily in background workers and does **not** emit a dedicated "conflict appeared" webhook for untouched MRs—and GitLab Merge Trains require Enterprise Premium/Ultimate.
> Instead, **every advance of `main` emits a standard `Push Hook`** (or is observed on the next `poll_interval_secs` tick). Locktender leverages that `main` advance directly in `bare.git` across **any** `Forge` (`gitlab`, `github`, `external`, or `git`) with zero vendor lock-in!

Enable `[open_prs]` alongside `[[queue.conflict_resolvers]]` (and optional `[webhooks]` for instant `Push Hook` wakeup):

```toml
[open_prs]
enabled = true
auto_resolve_generated = true   # auto-merge `target_branch` & regenerate when 100% of conflicts match `[[queue.conflict_resolvers]]`
notify_on_code_conflict = true  # post deduplicated PR/MR conflict note + emit `pr.conflict` on `[[plugins]]`
push_ci_skip = false            # set `true` on GitLab CE to pass `-o ci.skip` (automatically suppressed on GitHub)
commit_message = "chore(locktender): merge {target_branch} and regenerate files"
```

**How it works whenever `target_branch` (`main`) advances:**
1. **In-Memory `git merge-tree` Sweep (`~5–15 ms` per open non-draft PR/MR):** Locktender inspects all open non-draft PRs/MRs targeting `target_branch` (skipping any PR already queued or in flight inside the merge queue, and capping per-tick regenerates by count + wall-clock budget so `MultiRepoBroker` stays responsive):
   - **Clean or already up-to-date:** Untouched — **zero** unnecessary "Merge branch 'main'" commit spam on clean MRs.
   - **100% Generated/Lockfile Conflict (matching `[[queue.conflict_resolvers]]`, same-repo branches only):** Runs the matching resolver (`regenerate` in an idle warm slot / Docker sandbox with strict path-whitelist enforcement, or worktree-free `ours`/`theirs`/`union`), builds a genuine 2-parent merge commit (`-p <pr_head_sha> -p <target_sha>`), pushes it to the same-repo PR/MR branch via **forward-only CAS** (`--force-with-lease=refs/heads/<branch>:<pr_head_sha>` — if a developer pushed concurrently, CAS aborts safely without overwriting a single commit), and emits `open_pr.auto_updated` on `[[plugins]]`. Fork PRs never execute `regenerate`.
   - **Hand-Written Source Code Conflict:** Never modifies the branch; posts a **deduplicated** conflict comment on the PR/MR (recorded only after forge delivery succeeds, at most once per `(pr, head_sha, conflicting_files)`) and emits `pr.conflict` on `[[plugins]]` (so [`plugins/conflict-router/`](../plugins/conflict-router/README.md) automatically wakes coding agents on agent branches and notifies humans on Slack/Telegram/Mattermost).

**GitLab CE Setup Checklist (3 Steps):**
1. Grant the `locktender-bot` account `Developer` (or `Maintainer`) push permission on feature branches + `GITLAB_TOKEN` (`api` scope).
2. In GitLab **Settings $\to$ Webhooks**, point `http://<runner>:9876/webhooks/gitlab` with Secret Token `LOCKTENDER_WEBHOOK_SECRET` and enable **Push events** (`main`) + **Merge request events**.
3. Enable `[open_prs]` + `[[queue.conflict_resolvers]]` in `locktender.toml` and verify with `locktender check-config`.





