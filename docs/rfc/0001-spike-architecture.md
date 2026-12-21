# RFC 0001: Locktender (`locktender`) Spike Architecture, Seams & Configuration

- **Status:** Accepted & Live-Deployed (`M1–M5`)
- **Target:** Unblock 10–100 parallel coding agents (e.g. orchestrated from Orca) on self-hosted hardware without SaaS lock-in.
- **Companion RFCs:** [`0002` Queue State Machine](0002-queue-state-machine.md), [`0003` Git Engine & Warm Slots](0003-git-engine-and-warm-slots.md), [`0004` Cold/Warm Resource Scaling, Shared-Host Cgroups & Live Telemetry](0004-resource-scaling-and-live-telemetry.md), [`0005` Flaky Audit, Run-But-Defang Quarantine & Orca Bridge](0005-flaky-audit-quarantine-and-orca.md).

## 1. Problem & Throughput Goal

Sequential 20-minute pre-merge test runs cap landing throughput at **3 PR/hour** (`60 / 20`) while causing $O(N^2)$ rebase storms, flaky retry loops, and idle cores on dedicated test hardware.

**Locktender** (`locktender`) moves pre-merge verification off individual PR pushes and into a **self-hosted Rust merge queue daemon** running directly on the test server (e.g. a 16-core / 32 GB host). Its design goal is raising throughput above one-PR-at-a-time sequential merging (actual gains depend on suite duration, batch size, and failure rate and are not benchmarked beyond the built-in simulator and one production monorepo) while cutting total CI runs via multi-PR batching and speculative warm slots. *(Note: `locktender sim` verifies state-machine correctness and relative CI-run reduction using `FakeForge` and fast synthetic commands; measure real wall-clock PR/hour on target hardware via `locktender status` / `locktender top`.)*

## 2. Topology

```text
[Agent machines]                             [Git Hosting]
  Agent orchestrators + workers     ------>  GitHub (Spike) / GitLab Self-Hosted (v2)
  - Review diff & fast local check             - Branch protection: bot-push + `locktender/gate`
  - Add label `mq:ready` / `mq:p0` / `mq:p1`   - PRs closed atomically via `--no-ff` ancestry
         ^                                            |
         | (optional rejection webhook / comment)     | poll (10s tick) + git fetch/push
         +--------------------------------------------+
                                                      v
                                    [CI host: Test & Queue Node (e.g. 16c / 32GB)]
                                      `locktender daemon` (~20 MB RAM) + SQLite WAL
                                      +-- bare.git (in-memory `git merge-tree` + `commit-tree`)
                                      +-- slot-0: Warm Worktree (Primary Batch Lane)
                                      +-- slot-1: Warm Worktree (Speculative Batch #2 / Bisect)
                                      +-- slot-2: Warm Worktree (P0 Emergency / Fast-Track Lane)
```

## 3. Single Gate Branch Protection Pattern

Rigid platform branch-protection rules block hotfixes and config tweaks behind 20-minute full suites. Locktender replaces static platform checkboxes with a **Single Gate**:

1. `main` allows pushes **only** from the `locktender-bot` credentials.
2. `main` requires a **single commit status check**: `locktender/gate` (set by `locktender` right before pushing verified tips).
3. Policy (`P0` preemption, `Fast-Track` path rules, batch size, `Smart Main Update`) lives in `locktender.toml`.

## 4. Workspace Crate DAG & Trait Seams

Strict crate seams maximize parallel compilation (`~1.8s` incremental workspace checks) and enable parallel agent development with zero cross-crate file collisions:

- **`crates/locktender-core`** *(zero I/O, zero `async`, deterministic)*
  Pure state machine (`step(&mut QueueState, Event, &QueueConfig) -> Vec<Effect>`): priority scoring (`P0..P3` + aging), batch packing, 1x anti-flaky retry, parallel binary bisection, `Smart Main Update`, pure glob matching (`glob`), and the 3-rule Monorepo Disjoint Path Queues router (`scopes`).
- **`crates/locktender-flaky`** *(zero I/O/network/DB, synchronous)*
  Dependency-free JUnit XML `<testcase>` parser, declarative TOML `LanguageRegistry` (`crates/locktender-flaky/languages/*.toml` + runtime `languages_dir`), and pure Run-But-Defang `evaluate_defang_check` enforcing the Strict Fix Rule.
- **`crates/locktender-resources`** *(synchronous OS probes + pure admission math)*
  `host_probe` (Linux `/proc/meminfo` & `/proc/pressure/*`, macOS `vm_stat` & `ps`, `getloadavg`, `statvfs`, `pgid`/cgroup v2 RSS sensors), `ResourcesConfig`, Cold/Warm dual-gate `AdmissionController`, and `ConfigAdvisor`.
- **`crates/locktender-git`** *(local filesystem & `git` plumbing)*
  Manages `bare.git` (`fetch_origin_for_branch`, OID-validated `merge-tree` + `commit-tree` chains for `no_ff`/`squash`/`rebase`, `[[queue.conflict_resolvers]]` & `[open_prs]` branch sync merges, `diff --name-only`, `--force-with-lease` + `is_ancestor` CAS fast-forward `push`) and prepares warm `git worktree` slots.
- **`crates/locktender-runner`** *(`trait CiBackend` execution seam — zero HTTP/TLS dependencies)*
  `LocalSlotRunner` (POSIX `-pgid` group cleanup + bounded output-pump drain, Linux `cgroup v2` transient scopes, 8 KB ring-buffer log sink), `DockerSlotRunner` (`backend = "docker_slots"`, warm named volumes + `docker stats` RSS + argv-safe `-e VAR` env passthrough), `ClusterSlotRunner` (`[[runner.remote_slots]]` distributed SSH workers), and `ExternalCiBackend` (`backend = "external_ci"` generic `start_cmd`/`poll_cmd`/`cancel_cmd` subprocess hooks for Jenkins/TeamCity/Buildkite).
- **`crates/locktender-forge`** *(`trait Forge` seam + incoming HTTP `[webhooks]` + vendor-neutral `PluginHost` bus)*
  `GitHubForge` (`forge = "github"` with `base` filter, pagination & `429` `Retry-After`), native `GitLabForge` (`forge = "gitlab"`), `ExternalForge` (`forge = "external"` JSON-over-stdio hooks), `FakeForge`, pure-Rust HMAC-SHA256 / `X-Gitlab-Token` debounced HTTP `[webhooks]` listener, and `PluginHost` (`[[plugins]]` non-blocking background `AsyncEvent` tasks + fail-closed `pre_land` `PolicyGate` — zero agent-vendor logic in Rust core).
- **`crates/locktender-tui`** *(zero `tokio`/`reqwest`/`rusqlite`/`clap` dependencies — pure presentation & telemetry schemas)*
  `StatusJsonPayload` (`locktender status --json` schema + `[N/M]` live stage log parser), `BranchTicket` & `AuditCounters` DTOs, and the ANSI terminal dashboard renderer (`render_dashboard_snapshot`) powering `locktender top`.
- **`crates/locktender-cli`** *(`locktender` and short alias `locktender` binaries)*
  Configuration loader, SQLite WAL state/telemetry/flaky store, `GitBranchForge` (`forge = "git"`), `Orchestrator`, single-daemon `MultiRepoBroker` (host config `include_configs`, live project set), operator/agent CLI (`locktender daemon`, `locktender top`, `locktender enqueue`, `locktender dequeue`, `locktender status [--json]`, `locktender flaky`, `locktender defang-check`, `locktender languages`, `locktender plugins`, `locktender explain-scope`, `locktender advise`), and local battle simulators (`locktender sim [--scopes]`).

## 5. Configuration Schema (`locktender.toml`)

```toml
[repo]
forge = "github"                          # "github" | "gitlab" | "git" | "external"
owner = "your-org"
name = "your-repo"
target_branch = "main"
remote_url = "git@github.com:your-org/your-repo.git"
poll_interval_secs = 10
gate_context = "locktender/gate"

[storage]
root_dir = "/srv/locktender/your-repo"     # holds bare.git, state.db, logs/, slots/

[queue]
max_batch_size = 6
batch_wait_secs = 20                      # brief window to pack bursts from parallel agents
aging_points_per_min = 2                  # prevents P2/P3 starvation
monster_diff_files_threshold = 40         # isolates huge diffs from small P1 fixes
max_flaky_retries = 1                     # retry failed batch once before bisecting
main_update_policy = "smart"              # "smart" | "fast_reverify" | "strict"
global_trigger_paths = [
  "Cargo.lock",
  "package-lock.json",
  "pnpm-lock.yaml",
  "migrations/**",
]
fast_track_paths = [
  "docs/**",
  "*.md",
  ".agents/**",
]

[labels]
p0 = "mq:p0"
p1 = "mq:p1"
ready = "mq:ready"                        # default P2
low = "mq:low"                            # background P3
fast = "mq:fast"                          # explicit fast-profile request (requires approval)
rejected = "mq:rejected"

[runner]
backend = "local_slots"
batch_slots = [0, 1]                      # slot-0 primary, slot-1 speculative/bisect
fast_slot = 2                             # slot-2 reserved for P0 and Fast-Track
full_cmd = "./scripts/ci-full.sh"         # ~20m build + integration/E2E tests
fast_cmd = "./scripts/ci-fast.sh"         # ~1-2m compile + lint + targeted smoke
timeout_mins = 35
preserve_caches = ["target", "node_modules", ".turbo", ".cache"]
```
