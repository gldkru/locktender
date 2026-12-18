# RFC 0005: Flaky Test Audit, Run-But-Defang Quarantine, No-Op Merge Pruning & Orca Bridge

- **Status:** Active (Implemented v1)
- **Scope:** `crates/locktender-core`, `crates/locktender-flaky`, `crates/locktender-git`, `crates/locktender-forge`, `crates/locktender-cli`, external `[[plugins]]`

---

## 1. Problem Statement

With 10–100 parallel coding agents pushing slices into `main`, even a single non-deterministic test with a $10\%$ failure probability fails $\approx 34\%$ of 4-PR batches ($1 - 0.9^4$). While `max_flaky_retries = 1` (`RFC 0002`) saves the batch from wrongful ejection, **unquarantined recurring flakes still burn an entire 15–20 minute retry slot** on every third batch and starve the merge queue unless:
1. Flaky tests are **objectively separated** from real deterministic bugs and audited with host load context (`load1`, `warmth`).
2. Chronic flakes are **quarantined** so unrelated batches stop paying the 20-minute retry tax, **without** blinding the team or letting fixes land untested.
3. **Orca orchestrators** receive immediate event-driven notifications (`[locktender:quarantine]`, `[locktender:rejected]`, `[locktender:landed]`) to dispatch a flake-fix worker, bounce rejected branches, or push/clean landed worktrees without polling timers.
4. Already-absorbed branches (`merged_tree == base_tree`) are pruned in `bare.git` before wasting a CI slot with an empty `changed = []` diff.

---

## 2. Objective Flake Proof & Per-Attempt Forensics

### 2.1 Per-Attempt Log Preservation
`LocalSlotRunner` writes every execution to `logs/batch-<id>-slot-<slot>-try-<attempt>.log` (`attempt = 0, 1, ...`) and atomically points `logs/batch-<id>-slot-<slot>.log` at the active attempt for live TUI stage tracking. Attempt `0`'s failure log is never overwritten by an anti-flaky retry.

### 2.2 Mathematical Proof of Non-Determinism
A failure is recorded as a **proven flake** if and only if, on the **exact same `commit_sha`** (identical tree and parent ancestry):
- `attempt 0` **FAILED** (extracting one or more failed test IDs or stage timeout markers), **and**
- `attempt >= 1` **PASSED** cleanly.

Deterministic regressions fail both `attempt 0` and `attempt 1`, proceeding to binary bisection without polluting `flaky_tests`.

### 2.3 Extracted Signatures & Load Correlation
`FlakyExtractor` parses:
- Rust `libtest`: `test <module::test_name> ... FAILED` (qualified by preceding binary/lane header when present).
- Slow-test threshold flakes: `✗ slow test <crate::binary::test_name>:`.
- Active quarantine intercepts: `⚠ [locktender:quarantine-hit] <test_id>`.
- Stage-level infra/compile/suite-abort markers: `stage:<Stage Name>` from `✗ [locktender:stage] <Stage Name>` (or `[telemetry]` `stage_fail_prefixes`), plus unquarantinable `stage:build_or_suite_abort` / `stage:junit_suite_error` on compiler failures (`[build failed]`, `could not compile`), test-runner crashes (`Test suite failed to run`, `ERROR collecting`), or JUnit `<testsuite errors=...>` count mismatches.

Every event in SQLite `flaky_events` records `(ts, test_id, stage, batch_id, slot_id, commit_sha, branches_json, warmth, host_load1, log_path)` so operators immediately distinguish **load-induced timing flakes** (e.g., `load1 = 36` on 16 cores) from **intrinsic race conditions** (`load1 = 4`).

---

## 3. Run-But-Defang Quarantine Lifecycle

### 3.1 State Machine (`observed` $\to$ `quarantined` $\to$ `resolved`)
1. **`observed`:** `1 .. quarantine_threshold - 1` proven flakes within `window_hours` (default: threshold `2` within `24h`). Audited in `locktender flaky list`, still blocking on persistent failure.
2. **`quarantined`:** Entered automatically once proven flakes in `window_hours >= quarantine_threshold`, or manually via `locktender flaky quarantine --test <id> --reason "..."`.
   - Carries a mandatory expiry **`expires_at = now + quarantine_ttl_hours * 3600`** (default `72h`) so quarantined tests never hide regressions indefinitely.
3. **`resolved` (Auto-Graduation or Manual):**
   - Automatically graduates back to `resolved` once `consecutive_clean_batches >= auto_resolve_passes` (default `15` green batches with zero quarantine hits) or when TTL expires.
   - Manually resolved via `locktender flaky resolve --test <id>` when a `fix/*` branch lands.

### 3.2 Run-But-Defang Execution (`LOCKTENDER_QUARANTINED_TESTS`)
Instead of skipping quarantined tests with `--skip` (which blinds telemetry and hides whether the test healed), `LocalSlotRunner` injects:
- `LOCKTENDER_QUARANTINED_TESTS` (newline-separated active quarantined test patterns)
- `LOCKTENDER_BASE_SHA` (exact batch base commit, accurate even for speculative `slot-1` batches stacked on `slot-0`)
- `LOCKTENDER_ATTEMPT` (`0`, `1`, ...)

In the repository test harness (`scripts/run-tests.ts`, `scripts/gate-postgres.ts`):
- All tests **still execute normally**.
- **Strict Fix Rule:** If `git diff --name-only $LOCKTENDER_BASE_SHA..HEAD` modifies a test file matching the failing test, **quarantine exemption is disabled**—a branch editing that test must pass strictly.
- **Unrelated Batch Defang:** Quarantine pattern matching requires **exact** test ID equality (or an explicit trailing `*` prefix wildcard—never loose substring matching), and **refuses** to defang whenever any `stage:*` compiler, suite-load, or unexplained runner abort marker is present alongside test failures. Only when 100% of failures in a non-zero run are explained by active quarantined test IDs untouched by `$LOCKTENDER_BASE_SHA..HEAD` does the harness/CLI (`locktender defang-check`) print `⚠ [locktender:quarantine-hit] <test_id>` and exit `0`. `locktender` parses the marker on completion, increments `quarantine_hits` & `saved_retries` (resetting `consecutive_clean_batches = 0`), and lands the batch without wasting a 20-minute retry!

### 3.3 Cross-Batch `Main-Flake` Detection & Non-Bisecting Queue Protection
Intra-SHA retry (`try-0 FAIL -> try-1 PASS`) catches low-probability flakes ($p \le 0.3$), whereas a defect or high-probability race already on `main` ($p \in [0.5, 1.0]$) fails both `try-0` and `try-1`. Locktender protects queued branches from trunk defects via pairwise-disjoint cross-batch analysis:
1. **Detection (`main_flake_enabled = true`):** Whenever a batch fails on `test_id` and its diff (`base_sha..tip_sha`) does **not** touch files or module directories associated with `test_id` (`pr_touches_failing_test == false`), `SqliteStore` records an `'untouched_batch_fail'` event and computes a conservative greedy smallest-first pairwise-disjoint subset of failed branch sets within `main_flake_window_hours` (default `3h`). Once `>= main_flake_batch_threshold` (default `2`) pairwise-disjoint unrelated batches fail on `test_id`, it is classified as an active `main-flake` (a single broken PR failing across retries or bisection shards yields disjoint count `1` and never false-triggers).
2. **Distinct Coordinator Notification (`[locktender:main-flake]`):** Emits `flaky.main_flake` (aliased to `flaky.quarantined`) with affected batch IDs, branches, and panic/error log excerpt once on first detection and again **only** when the disjoint batch count grows (`distinct_batches > last_notified_count`).
3. **No Bisection & No Rejection:** When every extracted failure in a batch is a known untouched `main-flake`, `locktender-core` (`Event::SlotFinished { main_flake_only: true }`) skips `bisect_queue` and skips `Effect::RejectPr`, keeping all branches queued in `waiting_queue` (with a `main_flake_retry_cooldown_secs` hold bypassed immediately as soon as `main` advances or any new fix candidate arrives).
4. **Opt-In Temporary Quarantine (`main_flake_auto_quarantine = false|true`):** When enabled in `[flaky]`, `test_id` is temporarily injected into `LOCKTENDER_QUARANTINED_TESTS` for `main_flake_quarantine_ttl_hours` (default `12h`) **or** until a batch lands whose diff touches that test's files/module (`resolve_main_flakes_touched_by_diff`), emitting explicit start (`[locktender:main-flake]`) and end (`[locktender:main-flake-resolved]`) notices—never silent.
5. **Visibility:** Active `main-flakes` and counts appear in `locktender status` (`--json` `flaky.active_main_flakes`), `locktender top`, and `locktender flaky list`.

---

## 4. No-Op Merge Pruning (`merged_tree == base_tree`) in `locktender-git`

When `build_no_ff_chain_up_to` merges candidate PR `P` onto `current_tip`:
- Before creating a 2-parent `--no-ff` merge commit, `locktender-git` resolves `current_tree = git rev-parse <current_tip>^{tree}`.
- If `merge_tree_oid == current_tree` (i.e., `P`'s changes are already byte-for-byte present in `base_sha` / `main`), `locktender-git` classifies `P` in `noop_prs: Vec<PrNumber>` without advancing `current_tip`.
- `locktender-core` immediately settles `noop_prs` (`Effect::SettleNoopPrs`) so no empty merge commit is pushed and no CI slot runs with an empty `changed = []` diff.

---

## 5. Event-Driven Orca Orchestration Plugin (`[[plugins]]` -> `plugins/orca/index.ts`)

> **Vendor-Neutral Core Boundary (`RFC 0008`):** All Orca-specific CLI glue lives outside the Rust core in [`plugins/orca/index.ts`](../../plugins/orca/README.md) (built on [`sdk/ts/locktender-plugin.ts`](../../sdk/ts/locktender-plugin.ts)), connected via `[[plugins]]` on the universal JSON-over-stdin event bus (`locktender plugins list|ping|test`).

`plugins/orca/index.ts` consumes `PluginEventEnvelope` JSON on `stdin` and invokes `orca orchestration send` (directly or over SSH via `LOCKTENDER_ORCA_SSH_HOST`) with an explicit `--from <LOCKTENDER_ORCA_FROM>` sender identity (default `term_locktender_ci`, allowing headless `systemd` services outside an Orca PTY to authenticate cleanly) and passes the markdown report via `--body-file -` (`stdin`, eliminating all shell-quoting hazards) with `--type question` so sleeping event-driven coordinators wake immediately on:
1. **`[locktender:quarantine]` (`flaky.quarantined`, `--priority high`):** Fired once when a test transitions into `quarantined` (deduplicated via `plugin_notified_at`), instructing the coordinator to schedule a `fix/<test>` task while confirming the queue remains unblocked for `TTL` hours.
2. **`[locktender:rejected]` (`--priority normal`):** Fired when a branch is rejected by `git merge-tree` conflict or bisected CI failure, carrying conflicting paths or failing log tail.
3. **`[locktender:landed]` (`--priority normal`):** Fired when a batch fast-forwards `main`, listing merged branches, `new_main_sha`, and any `quarantine-hit` intercepts so the coordinator immediately pushes `origin/main`, cleans merged worktrees, and dispatches unblocked specs.
4. **`[locktender:advisor]` (`--priority normal`):** Fired automatically (deduplicated by advice fingerprint + `advisor_cooldown_hours`) when `ConfigAdvisor` (`RFC 0004`) detects CPU oversubscription, RAM under/over-reservation, or stranded CPU capacity from empirical SQLite telemetry.
