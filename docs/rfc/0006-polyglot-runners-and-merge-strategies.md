# RFC 0006: Polyglot Test Ingestion, Sidecar Memory Attribution, Remote SSH Slots & Merge Strategies

- **Status:** Active (Implemented v1)
- **Scope:** `crates/locktender-core`, `crates/locktender-flaky`, `crates/locktender-git`, `crates/locktender-runner`, `crates/locktender-forge`, `crates/locktender-tui`, `crates/locktender-cli`

---

## 1. Motivation

Battle-testing Locktender on a live 16-core Rust monorepo surfaced four structural boundaries that determine whether the spike generalizes cleanly across **Go**, **Python (`pytest`)**, **TypeScript / Playwright**, multi-host CI fleets, and repositories requiring linear Git history:

1. **Test & Stage Parsing Coupling:** Stdout regexes tuned for Rust `libtest` (`test ... FAILED`) miss Go (`--- FAIL:`), Python (`FAILED path::test`), and Playwright/Vitest failures unless standardized via **JUnit XML** + polyglot fallback parsers.
2. **External Daemon Memory Blindness (Docker / System DBs):** In Go and Python integration suites, the test runner process itself often consumes `< 250 MiB` inside the slot's `pgid`/cgroup while `docker compose` (`postgres`, `redis`, `kafka`) allocates `2–4 GiB` inside `system.slice/docker-*.scope`.
3. **Single-Host Execution Ceiling (`LocalSlotRunner`):** Scaling past one CI server requires running warm worktree slots on remote SSH worker nodes without pushing temporary unverified branches to GitHub/GitLab or leaking orphan remote processes on SSH disconnects.
4. **Merge Strategy Constraint (`no_ff` vs `squash` vs `rebase`):** Not all repositories permit `--no-ff` merge commits; linear-history repos require `squash` or multi-commit `rebase` chains assembled in `bare.git` without worktree checkouts.

This RFC specifies thespike-grade solutions and documents the **exact OS, Git, and Forge trade-offs** discovered in each area.

---

## 2. Polyglot Test & Stage Telemetry (`LOCKTENDER_JUNIT_PATH` + Stdout Fallbacks)

### 2.1 Primary Contract: Dependency-Free JUnit XML Ingestion
`LocalSlotRunner` (and `RemoteSlotRunner`) exports:
```text
LOCKTENDER_JUNIT_PATH=<logs_dir>/batch-<id>-slot-<slot>-try-<attempt>.junit.xml
```
Before spawning a slot, any stale file at `LOCKTENDER_JUNIT_PATH` is removed. Every major language ecosystem emits JUnit XML natively with zero custom plugins:
- **Python (`pytest`):** `pytest --junitxml="$LOCKTENDER_JUNIT_PATH"`
- **Go (`gotestsum` / `go-junit-report`):** `gotestsum --junitfile="$LOCKTENDER_JUNIT_PATH" ./...`
- **Playwright:** `PLAYWRIGHT_JUNIT_OUTPUT_NAME="$LOCKTENDER_JUNIT_PATH" npx playwright test --reporter=list,junit`
- **Vitest / Jest:** `vitest run --reporter=default --reporter=junit --outputFile.junit="$LOCKTENDER_JUNIT_PATH"`
- **Rust (`cargo-nextest`):** `cargo nextest run --profile ci` (writes JUnit XML to `$LOCKTENDER_JUNIT_PATH`)

When a slot finishes, `FlakyExtractor` inspects `LOCKTENDER_JUNIT_PATH` first:
- `<testcase classname="C" name="N">` containing `<failure` or `<error` is recorded as canonical `C::N` (or `N` when `classname` is empty or equal to `N`).
- `<testcase>` containing `<skipped` whose `message` or `type` contains `locktender:quarantine` is recorded as a `quarantine_hit` (saving a 20-minute retry while maintaining audit visibility).

### 2.2 Zero-Config Polyglot Stdout Fallback
When `LOCKTENDER_JUNIT_PATH` is absent (zero flags added to the user's test command), `FlakyExtractor` falls back to native stdout failure signatures across 4 ecosystems:
- **Rust (`cargo test`):** `test <module::case> ... FAILED` and `✗ slow test <id>:`
- **Go (`go test`):** `--- FAIL: TestName (0.04s)` (including subtests `--- FAIL: TestSuite/Subcase`)
- **Python (`pytest`):** short-summary `FAILED tests/test_api.py::test_login - AssertionError...` and `ERROR tests/test_db.py::test_fixture`
- **Playwright / Vitest:** `FAIL src/foo.test.ts > Suite > Case` and Playwright numbered failure lines `1) [chromium] › auth.spec.ts:14:5 › Suite › Case`

### 2.3 Universal Stage Progress Markers (`locktender status` & status bar / dashboard scripts)
`parse_slot_stage_from_log` recognizes:
1. `[locktender:stage]` markers (`▶ / ✓ / ✗ [locktender:stage] <Stage>`, configurable via `[telemetry]`),
2. GitHub Actions / CI log groups (`::group::<Stage>` ... `::endgroup::`),
3. Universal shell banners (`=== STAGE: <Stage> ===` or `==> <Stage>`).

---

## 3. External Stateful Service Accounting (Docker & System Databases)

### 3.1 Discovered Linux Cgroup v2 Constraint
Rootful `dockerd` runs under `/sys/fs/cgroup/system.slice/docker.service` (owned by `root`), whereas rootless `locktender.service` runs under `/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service`. Linux cgroup v2 forbids an unprivileged user process from moving rootful `dockerd` containers into its `user@1000` cgroup (`--cgroup-parent` fails unless using **rootless Docker** or **rootless Podman**).

Consequently:
- `host.avail_ram_mb` (`/proc/meminfo` `MemAvailable`), `load1`, and `/proc/pressure/{cpu,memory}` **do** reflect 100% of Docker and system PostgreSQL load in real time (protecting live admission).
- However, `peak_pgid_rss_mb` (and the slot's user `.scope` `memory.peak`) only measures processes inside the slot tree, missing rootful `dockerd` container RSS.

### 3.2 Dual Mitigation in Locktender
1. **Per-Slot Compose Isolation:** Every slot automatically receives `LOCKTENDER_DOCKER_PROJECT="locktender_slot_<slot>"` (which scripts can map to `COMPOSE_PROJECT_NAME`) so concurrent slots never collide on Docker container, network, or volume names.
2. **Explicit `sidecar_ram_gb` + Automatic `ConfigAdvisor` Detection:**
   - `[runner.resources.full]` and `[runner.resources.fast]` accept `sidecar_ram_gb = <float>` (default `0.0`).
   - `AdmissionController` reserves `slot_process_ram + sidecar_ram_gb` against the host RAM budget (for running slots, the not-yet-visible part of the sidecars: pooled `sidecar_ram_gb` minus `max(start_avail_ram) - avail_ram - Σ slot RSS`), while `LocalSlotRunner` applies `MemoryMax = slot_process_ram` only to the user `.scope` (so `MemoryMax` is never wasted on memory that actually lives in `system.slice`).
   - **Automatic Sidecar Leak/Under-Accounting Advisor (`external_sidecar_unaccounted`):** Every `resource_samples` row already stores both `peak_rss_mb` (slot process tree) and `host_delta_ram_mb = peak_host_used_ram_mb - baseline_host_used_ram_mb`. When single-slot runs consistently exhibit `P95(host_delta_ram_mb) > P95(peak_rss_mb) + sidecar_ram_mb + 1536 MiB`, `ConfigAdvisor` emits an actionable `[locktender:advisor]` warning recommending the exact `sidecar_ram_gb` value!

### 3.3 First-Class Containerized Pipeline Backend (`backend = "docker_slots"`)
When an organization's entire CI toolchain and caches already live inside a Docker/Podman image (`[runner.docker] image = "..."`), `DockerSlotRunner` (`crates/locktender-runner/src/docker_runner.rs`) manages the container lifecycle natively:
- Passes `--cpus=<cores>`, `--memory=<ram>m`, `--shm-size=2g`, `--init`, `--user <uid>:<gid>`, and `-e <VAR>` (inheriting `env_passthrough` values via process environment rather than argv so secrets never appear in `ps`; untrusted runs get only the non-secret `CI`/`TERM`/`LANG`/`LANGUAGE`/`TZ`/`NO_COLOR`/`LC_*` names) directly to `docker run`.
- Bind-mounts `slots/slot-<id>` at `workdir` (`/workspace`), a fresh `0700` per-run dir `logs/run-slot-<id>-r<run>/` at `/locktender-logs` (`LOCKTENDER_JUNIT_PATH`; the daemon copies a regular-file report of at most 64 MiB into `logs/` with `O_NOFOLLOW`, so the container never writes where daemon logs live), and a persistent per-slot named volume `locktender_cache_<repo>_<trusted|untrusted>_slot_<id>` (by the run's whole-tree trust) at `cache_mount` (`/cache`, exported as `LOCKTENDER_CACHE_DIR`).
- Samples real container memory inside `dockerd` via `docker stats --no-stream` so Cold/Warm SQLite `P95` calibration sees the container's true RSS, and executes `docker rm -f` on cancellation/timeout so zero detached containers survive preemption.

---

## 4. Distributed Multi-Host Warm Slots (`ClusterSlotRunner` & `[[runner.remote_slots]]`)

### 4.1 Discovered Constraints in Multi-Host Merge Queues
1. **Unpushed Batch Commits:** Assembled merge/squash chains (`batch.tip_sha`) exist only in the coordinator's `bare.git` until verified; pushing temporary branches (`locktender-tmp/batch-42`) to GitHub/GitLab triggers unwanted platform Actions/webhooks and rate limits.
2. **Orphan Remote Processes on SSH Drop:** Killing a local `ssh` client PID does **not** send `SIGTERM` to remote `cargo test` / `pytest` / `docker` trees when TCP drops without a PTY (and allocating an SSH PTY corrupts binary stdout/stderr or hangs on stdin).

### 4.2 Architecture (`crates/locktender-runner/src/remote_runner.rs`)
`ClusterSlotRunner` wraps `LocalSlotRunner` alongside zero or more remote slot workers configured via `[[runner.remote_slots]]`:
```toml
[[runner.remote_slots]]
slot = 10
ssh_host = "ci-worker-2"
remote_root = "/srv/locktender-worker/my-repo"
```
For any slot mapped to a remote node:
1. **Direct Git Push (`coordinator bare.git -> worker bare.git`):**
   - Ensures `<remote_root>/bare.git` exists on the worker via `git init --bare` if absent (so the worker needs zero GitHub/GitLab SSH deploy keys).
   - Pushes `+<commit_sha>:refs/locktender/slot-<slot>` (and `+<base_sha>:refs/locktender/base-<slot>`) directly over SSH from the coordinator's `bare.git` to `<ssh_host>:<remote_root>/bare.git`. The initial bootstrap push transfers the base repository pack once; all subsequent slot runs transfer only incremental delta objects without touching GitHub/GitLab.
2. **Warm Remote Worktree Checkout:**
   - Prepares `<remote_root>/slots/slot-<slot>` via `git worktree add --detach` / `git checkout --detach -f <commit_sha>` + `git clean -fd -e <preserve_caches...>`, preserving remote `target/`, `.venv/`, `node_modules/`, and Go build caches across batches.
   - Detects `Cold` vs `Warm` directly on the remote filesystem before running.
3. **Orphan-Proof Remote Execution & Cleanup:**
   - Wraps the remote command in a deterministic unit name `locktender-rslot-<slot>-b<batch>-t<try>` (using `systemd-run --user --quiet --scope --collect --unit=...` when available on Linux, with POSIX process-group PID file fallback `<remote_root>/slot-<slot>.pgid`).
   - Streams remote stdout/stderr back over SSH directly into the local 8 KB `LiveLogSink` + `logs/batch-<id>-slot-<slot>-try-<try>.log`, and fetches remote `$LOCKTENDER_JUNIT_PATH` if generated.
   - On `cancel_slot` or timeout, kills the local `ssh` stream **and** executes an explicit remote stop (`systemctl --user stop <unit>.scope` + `kill -TERM/-KILL -<pgid>`), guaranteeing zero remote orphans even across network drops.

---

## 5. Additional Merge Strategies (`no_ff` | `squash` | `rebase`)

### 5.1 Worktree-Free Assembly in `locktender-git`
`[queue] merge_strategy` supports three modes, all assembled **100% in `bare.git` memory via `git merge-tree --write-tree` with zero worktree checkout**:

| Strategy | Commit Graph on `main` | How `locktender-git` Constructs Batch Chain |
|---|---|---|
| `"no_ff"` *(default)* | 2-parent merge commit per PR (`-p <prev> -p <pr_head>`) | `git merge-tree --write-tree <prev> <pr_head>` $\to$ `git commit-tree <tree> -p <prev> -p <pr_head>` |
| `"squash"` | 1 linear single-parent commit per PR (`-p <prev>`) | `git merge-tree --write-tree <prev> <pr_head>` $\to$ `git commit-tree <tree> -p <prev> -m "<title> (#<pr>)"` |
| `"rebase"` | Linear replay of each commit in `<base>..<pr_head>` (`-p <prev>`) | Enumerates `git rev-list --reverse --first-parent <merge_base>..<pr_head>`; replays each commit $c_k$ via `git merge-tree --write-tree --merge-base=<parent(c_k)> <curr> <c_k>` $\to$ `git commit-tree` preserving original commit message & author metadata. Rolls back cleanly to `<prev>` if any commit in the PR conflicts! |

### 5.2 Critical Forge Trade-Off (`no_ff` vs Linear Strategies)
- **`forge = "git"` (Direct SSH branch mode):** All three strategies (`no_ff`, `squash`, `rebase`) push atomically to `main` via a single `fast_forward_remote` CAS push with zero platform caveats.
- **`forge = "github"` / `"gitlab"` (PR/MR mode):**
  - With **`no_ff`**, `pr_head_sha` is reachable in `main`'s parent ancestry, so a single `git push origin <tip>:main` automatically transitions all 4–6 batched PRs/MRs to **Merged** (purple badge) simultaneously.
  - With **`squash`** or **`rebase`**, the landed commits have **new SHAs** (`S_1 .. S_k != pr_head_sha`). Pushing `S_k` directly to `main` lands the verified linear commits atomically in one push (bypassing GitHub's single-PR-at-a-time `/merge` REST bottleneck), **but** GitHub does not automatically recognize `S_i` as `pr_head_sha`. Therefore, after `fast_forward_remote` succeeds under `squash` or `rebase`, `Forge::finalize_linear_landed_prs` posts a confirmation comment (`Landed on main in <tip_sha> via Locktender (<strategy>)`), removes `mq:*` labels, and closes each landed PR cleanly via REST (`state = "closed"`). Operators who require GitHub's native purple `Merged` badge on multi-PR batches should stick with `merge_strategy = "no_ff"`.
