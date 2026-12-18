# RFC 0004: Cold/Warm Resource-Aware Slot Scaling & Live Wave Telemetry

- **Status:** Active (Implemented v1)
- **Scope:** `crates/locktender-resources`, `crates/locktender-runner`, `crates/locktender-tui`, `crates/locktender-cli`, status bar / dashboard integration

---

## 1. Motivation

Static slot counts (`batch_slots = [0, 1]`) force an artificial trade-off on self-hosted CI hardware:
- **Under-provisioning (`[0]`):** Leaves idle cores and RAM unused once warm build caches (`target/`, `sccache`, `node_modules/`) reduce steady-state compile cost, and requires manual tuning whenever hardware scales (e.g., 16c/32GB $\to$ 32c/64GB).
- **Over-provisioning (`[0, 1, 2]`):** Causes CPU oversubscription (`load > 25` on 16 cores), PostgreSQL/timed-race flakes, or Linux OOM kills—especially during **Cold Starts** or when external workloads contend for the host.

Furthermore, operators running agent IDEs (e.g. Orca) need a zero-overhead live TUI indicator showing active parallel slots, current pipeline stage progress, cold/warm state, queue depth, and host pressure.

---

## 2. Cold Start vs. Warm Start Separation (`SlotWarmth`)

### 2.1 Why Cold and Warm Starts Must Never Share One Telemetry Bucket

In compiled workspaces (especially Rust + Wasm + native C/C++ crates), a **Cold Start** and a **Warm Start** behave like two completely different workloads:

| Property | Cold Start (`SlotWarmth::Cold`) | Warm Start (`SlotWarmth::Warm`) |
|---|---|---|
| Disk state | Brand-new `slots/slot-<id>` or empty `target/` | Populated `target/` (`debug`/`clippy`/`wasm32`) + `node_modules/` |
| Work executed | Proc-macros, `build.rs`, native C/C++, full test-binary link storm | Incremental workspace delta + `sccache` hits + test execution |
| Typical footprint (a 16-core Rust monorepo) | ~12–16 GiB peak RAM, 10–14 cores, 15–25 min | ~7–10 GiB peak RAM, 5–8 cores, 5–12 min |

Mixing Cold and Warm runs into a single benchmark distribution creates two failure modes:
1. **Permanent under-utilization:** One 16 GiB cold run inflates the steady-state `P95` RAM estimate and blocks a 2nd speculative warm slot on a 31 GiB server forever.
2. **Dual cold-start OOM storm:** Using a 8 GiB warm estimate to launch two brand-new cold slots simultaneously triggers two concurrent linker storms (`2 × 15 GiB + OS > 31 GiB`).

### 2.2 Objective Disk Criterion for `SlotWarmth`

`locktender` classifies `slot-<id>` **before** every run by inspecting the physical slot worktree on disk (never by an in-memory boolean that forgets daemon restarts or gets fooled by docs-only `Fast` runs):

- If `preserve_caches` is configured (e.g., `["target", "node_modules"]`):
  - `slot-<id>` is **`Warm`** iff `slots/slot-<id>/.git` exists **and** the primary compiled artifact cache (`preserve_caches[0]`, e.g., `slots/slot-<id>/target`) exists and contains compiled subdirectories/entries.
  - Note: A docs-only `Fast` run on a fresh slot leaves `target/` absent/empty, so the slot remains objectively **`Cold`** for `Full` admission until a real Rust build populates `target/`.
- If `preserve_caches` is empty: `slot-<id>` is **`Warm`** iff `slots/slot-<id>/.git` exists.

### 2.3 Separate Empirical Calibration (`resource_samples` in SQLite)

`LocalSlotRunner` samples each active slot's POSIX process group (`pgid`) every second alongside host-wide RAM (Linux `/proc/meminfo` `MemAvailable`, or macOS `vm_stat` free+inactive+purgeable+speculative pages + `ps -axo pgid=,rss=`), 1-minute load average, and Linux PSI (`/proc/pressure/{cpu,memory}`). When a non-cancelled run finishes, `SqliteStore` records a row in `resource_samples` partitioned by `(profile, warmth)`:

- **Cold bucket `(Full, Cold)`:** Calibrates future cold slot launches (`slot-1`, `slot-2` first materialization). Before `calibration_min_samples` exist, `locktender` applies `min_ram_gb * cold_ram_multiplier` (default `1.35x`) and `min_cores * cold_cores_multiplier` (default `1.25x`), and enforces `max_concurrent_cold_slots = 1` so two cold full builds never run side-by-side.
- **Warm bucket `(Full, Warm)`:** Calibrates steady-state speculative and bisection concurrency from completed green warm runs (`P95 * 1.10` safety margin, bounded below by `0.75 * min_ram_gb`).

---

## 3. Dual-Gate Elastic Slot Admission Control

### 3.1 Defeating Startup Illusion Without Double-Counting RAM

During the first 20–40 seconds of a pipeline run, fast preflight linters (`oxfmt`, `oxlint`, `openspec`) consume `< 0.5 GiB` RAM and `< 1` core. Naive free-RAM polling sees `28 GiB` free and over-admits 3–4 slots that collide 2 minutes later during `rustc` + PostgreSQL execution.

`ResourceController` eliminates Startup Illusion and noisy-neighbor blindness simultaneously via an **unspent-reservation adjusted available-RAM invariant**:

$$\text{effective\_avail\_ram} = \text{host.avail\_ram} - \sum_{i \in \text{active}} \max\left(0,\; \text{reserved\_ram}_i - \text{live\_pgid\_rss}_i\right)$$

1. **At $t = 5\text{s}$ (`live_pgid_rss` $\approx 0.2\text{ GiB}$, `reserved` $= 9.0\text{ GiB}$):** The remaining $8.8\text{ GiB}$ unspent reservation is held back immediately, preventing premature admission of excess slots.
2. **At $t = 300\text{s}$ (`live_pgid_rss` $= 8.5\text{ GiB}$):** `host.avail_ram` already reflects the $8.5\text{ GiB}$ allocation, so only the remaining $0.5\text{ GiB}$ headroom is subtracted—zero double-counting.
3. **External noisy neighbor consumes $12\text{ GiB}$:** `host.avail_ram` drops immediately by $12\text{ GiB}$, holding back secondary slots until memory frees.

### 3.2 Admission Checklist Per Reconcile Tick

1. **Keep active slots intact:** All currently running/assembling slots stay in `admitted_batch_slots`.
2. **Progress guarantee (`min_batch_slots = 1`):** If zero batch slots are active, `slot-0` is always admitted (unless `avail_ram < 2.0 GiB` hard OOM floor) so the queue never deadlocks on smaller hosts.
3. **Additional idle slots (`slot-1 .. max_batch_slots - 1`)** are admitted while **all** hold:
   - **Disk guard:** Existing worktree `.git` is present, OR `host.free_disk_gb >= min_free_disk_gb` (protects SSD against $N \times 15\text{ GiB}$ `target/` growth).
   - **Cold serialization guard:** If `warmth(slot) == Cold`, `active_cold_full_slots < max_concurrent_cold_slots`.
   - **Core & Total RAM reservation:** `reserved_cores + req_cores <= budget_cores` and `reserved_ram + req_ram <= budget_ram`, where `budget_cores = min(total_cores - reserve_cores, max_cores)` and `budget_ram = min(total_ram - reserve_ram, max_ram_gb)`.
   - **Live OS health:** `effective_avail_ram >= req_ram + reserve_ram`, `cpu_psi_avg10 <= max_cpu_pressure_pct`, `mem_psi_avg10 <= max_mem_pressure_pct`, and `load1 <= total_cores * max_load_per_core`.
4. **Pure Reducer Preserved:** `ResourceController` runs in `locktender-cli` and feeds the computed `QueueConfig` (`batch_slots` subset of length $1..K$) into pure `locktender_core::step`, which chains speculative batches up to depth $K = \text{batch\_slots.len()}$.
5. **Quota Env Injection & Hard Shared-Host Isolation (`enforce_cgroup`):**
   - Every spawned slot receives `LOCKTENDER_SLOT_WARMTH` (`cold`|`warm`), `LOCKTENDER_SLOT_CORES`, `LOCKTENDER_SLOT_RAM_MB`, and `LOCKTENDER_CGROUP_ENFORCED` (`0`|`1`). When `max_cores` or `max_ram_gb` caps the host budget below `full.min_cores` / `full.min_ram_gb`, the guaranteed forward-progress slot (`min_batch_slots = 1`) never deadlocks—its quota is clamped down to `(budget_cores, budget_ram)`.
   - When `enforce_cgroup = true` on Linux (`systemd-run --user --scope`), each slot executes inside a dedicated rootless cgroup v2 transient scope (`CPUQuota=<cores*100>%`, `MemoryHigh=<90%>`, `MemoryMax=<ram>`). `LocalSlotRunner` reads cgroup `memory.current` and kernel-exact `memory.peak` (capturing sub-second spikes and detached `setsid()` browser processes such as Playwright/Chromium), and writes `"1"` to `cgroup.kill` on preemption/timeout so zero detached browser daemons escape cleanup.
6. **Automatic Telemetry Config Advisor (`[locktender:advisor]` $\to$ Orca):** After collecting $\ge 3$ `Full` slot samples, `ConfigAdvisor` compares empirical `P95` RAM, `load1`, Linux CPU PSI, and high-load `try-0` flake/failure counts against `[runner.resources]` (respecting explicit `max_cores` / `reserve_cores` caps). When it detects CPU oversubscription (`cpu_oversubscription`), OOM risk (`ram_under_reserved`), or stranded idle capacity (`ram_over_reserved`, `cores_over_reserved`), `locktender` automatically emits a deduplicated (`advisor_cooldown_hours`) `[locktender:advisor]` `--type question` message to Orca containing the measured metrics and exact suggested `locktender.toml` snippet (also inspectable on demand via `locktender advise`).

---

## 4. Live Wave & Stage Telemetry (`locktender status --json` & status bar / dashboard scripts)

`locktender status --json` enriches SQLite queue state with:
- **`host`:** `total_cores`, `load1`, `cpu_psi_pct`, `mem_psi_pct`, `total_ram_mb`, `avail_ram_mb`, `free_disk_gb`, `admitted_batch_slots`, `configured_max_batch_slots`.
- **`calibration`:** Per-`(profile, warmth)` sample counts, `P95` peak RAM, `P95` duration, and effective admission thresholds.
- **`active_slots_detail`:** Joins `active_batches` with branch names, `SlotWarmth`, `elapsed_secs`, calibrated `expected_secs` (ETA), live `pgid` RSS if available, and real-time stage progress parsed from `logs/batch-<id>-slot-<slot>.log` (`▶ / ✓ / ✗ [locktender:stage] <Stage>` or custom `[telemetry]` prefixes).

This allows a lightweight status bar / dashboard script to render live multi-slot progress bars in an editor or terminal over SSH in `< 15 ms` with zero TypeScript helper scripts on the CI server.
