# RFC 0007: Monorepo Disjoint Path Queues (`[scopes.<name>]`) & Fault-Isolated Parallel Lanes

- **Status:** Active (Implemented v1)
- **Scope:** `crates/locktender-core`, `crates/locktender-git`, `crates/locktender-forge`, `crates/locktender-cli`

---

## 1. Motivation

In a polyglot monorepo (e.g., `apps/web` TypeScript/Playwright + `services/go-api` Go + `services/py-worker` Python + `shared/` schemas), running a single serialized speculative chain across all modules has three structural bottlenecks at 20–100 parallel agents:

1. **Cross-Module Fault Coupling:** In a single speculative chain (`slot-1` stacked on `slot-0`), a broken PR in `apps/web` cancels speculative `slot-1` batches for `services/go-api` and stalls unrelated backend landings during frontend binary bisection.
2. **Monolithic Test Tax:** A 2-line Go handler change pays for a 15-minute monolithic test suite unless routed to a dedicated `ci-go.sh` command.
3. **Coarse Resource Packing:** A monolith run needing `12c / 6 GiB` leaves only 1 active slot on a 16-core machine, whereas three scoped lanes (`4c / 3 GiB`, `4c / 2 GiB`, `4c / 2 GiB`) pack 3 independent batches concurrently (`12 <= 16` cores).

At the same time, monorepo queue configuration in tools like Mergify often forces operators to maintain fragile boolean YAML rules (`and` / `not` negative globs), risking **silent under-testing** when an agent submits a cross-scope PR.

---

## 2. Zero-Footgun Configuration DX (`[scopes.<name>]`)

Scopes are 100% opt-in. Repositories without `[scopes.*]` behave identically to a single global queue.

```toml
[scopes.web]
paths = ["apps/web/**", "e2e/**"]
cmd = "./scripts/ci-web.sh"       # optional (defaults to runner.full_cmd)
min_cores = 4                     # optional (defaults to runner.resources.full.min_cores)
min_ram_gb = 3.0                  # optional (defaults to runner.resources.full.min_ram_gb)

[scopes.go_api]
paths = ["services/go-api/**"]
cmd = "./scripts/ci-go.sh"
min_cores = 4
min_ram_gb = 2.0

[scopes.py_worker]
paths = ["services/py-worker/**"]
cmd = "./scripts/ci-py.sh"
min_cores = 4
min_ram_gb = 2.0
```

### 2.1 Deterministic 3-Rule Router (`classify_pr_scope`)
Given a PR's changed file set $F$ (`git diff --name-only target...pr_head`):
1. **Fast-Track Precedence:** If $F \neq \emptyset$ and every $f \in F$ matches `queue.fast_track_paths` (e.g. `docs/**`, `*.md`), the PR runs `fast_cmd` on `fast_slot` as `FastTrack`.
2. **Automatic `global` Barrier Escalation (Zero Manual Negations):** The PR is routed to **`scope = "global"`** (`None`, running `runner.full_cmd`) if **any** of the following holds:
   - $F = \emptyset$, or any $f \in F$ matches `queue.global_trigger_paths` (`Cargo.lock`, `migrations/**`);
   - Any $f \in F$ matches **zero** `[scopes.*]` rules (e.g., `shared/proto.rs` or root `Makefile`);
   - Any $f \in F$ matches **2+** `[scopes.*]` rules, or files across $F$ touch **2+ distinct scopes** (e.g., `apps/web/a.ts` + `services/go-api/b.go`).
3. **Single-Scope Lane (`scope = "<name>"`):** Otherwise, every file in $F$ belongs exclusively to one scope $S$, routing the PR to lane $S$ with its targeted `cmd` and `(min_cores, min_ram_gb)` quota.

### 2.2 Operator Self-Check CLI (`locktender check-config` & `locktender explain-scope`)
- `locktender check-config` validates full recursive glob syntax (`**` anywhere, `*`, `?`, `[abc]`/`[!a-z]` character classes, and `.gitignore`-style `*.ext` basename patterns; rejecting malformed `[...` or unsupported `{a,b}` braces) across `[scopes.*]`, `global_trigger_paths`, `fast_track_paths`, and `[[queue.conflict_resolvers]]`, rejects reserved scope name `"global"` and empty `paths = []`, warns on overlapping globs across scopes, and prints a scope routing summary.
- `locktender explain-scope --config locktender.toml --files <csv>` dry-runs `classify_pr_scope` and prints the resolved scope, command, resource quota, and exact escalation reason.

---

## 3. Pure State Machine & Cross-Scope Trunk Safety (`locktender-core` + `locktender-git`)

### 3.1 Independent Roots Across Disjoint Scopes vs. Same-Scope Speculation
In `locktender-core::schedule_slots`:
- **Never mix scopes inside one batch:** A batch for scope $S$ packs only waiting candidates with `candidate.scope == S`.
- **Independent roots for distinct scopes (`S_1 != S_2`):** When `slot-0` is running `scope = Some("web")` (built on `main_sha = M0`) and `slot-1` schedules `scope = Some("go_api")`:
  - `slot-1` builds **directly on `main_sha` (`M0`) with `speculative_parent = None`** (not stacked on `slot-0`!).
  - **Fault Isolation Guarantee:** If `slot-0` (`web`) fails and enters binary bisection, `cancel_speculative_children` does **not** touch `slot-1` (`go_api`). `go_api` finishes `ci-go.sh` and fast-forwards `main: M0 -> M1` uninterrupted.
- **Speculative stacking within the *same* scope (`S_1 == S_2`) or behind `global`:**
  - A second batch of the *same* scope `Some("web")` (or any batch scheduled while a `global` barrier batch is active) stacks speculatively on that active batch's `tip_sha` (`speculative_parent = Some(parent_id)`).

### 3.2 Atomic CAS Restitch & Semantic Shared-Code Drift Guard
Because Git `main` is a single branch pointer:
1. **Disjoint Scope Landed First (`go_api` advances `main: M0 -> M1` while `web` is running on `M0`):**
   - `handle_main_update` triggers `InspectMainDrift` on `web`.
   - `main_diff (M0..M1)` touches only `services/go-api/**` (which belongs to disjoint scope `go_api`, has zero git conflict with `web`, zero path overlap with `web`, and touches zero unscoped/shared or `global_trigger_paths`).
   - `Smart Main Update` classifies this as `ContinueAndLand` $\to$ when `web` finishes `ci-web.sh`, `RestitchAndLand` folds `web`'s commits onto `M1` in `<25 ms` inside `bare.git` and fast-forwards `main: M1 -> M2` **with zero re-test**.
2. **Global / Shared Change Landed First (`shared/auth.rs` advances `main: M0 -> M1` while `web` is running on `M0`):**
   - Even if `shared/auth.rs` has no textual Git conflict with `apps/web/login.tsx`, `shared/auth.rs` is **outside disjoint scopes** (shared upstream code that `ci-web.sh` has not yet tested against!).
   - `analyze_main_drift` treats any unscoped/shared path in `main_diff` as a `touched_global_trigger = true` event for in-flight **scoped** batches, forcing `web` to rebuild/re-verify against `M1` so semantic cross-module breakage can never reach `main`.

---

## 4. Production Demo & Battle Verification (`locktender sim --scopes`)

`locktender sim --scopes` synthesizes a real bare-git + warm-worktree polyglot monorepo (`apps/web`, `services/go-api`, `services/py-worker`, `shared/`, `docs/`) across 3 concurrent warm slots (`slot-0..2`) with per-scope test scripts (`ci-web.sh`, `ci-go.sh`, `ci-py.sh`, `ci-full.sh`), injecting:
- Broken commits inside `apps/web` (verifying `web` bisection isolates the culprit while `go_api` and `py-worker` suffer **zero** cross-scope cancellations),
- Physical Git merge conflicts inside `services/go-api`,
- Transient flaky test runs inside `services/py-worker`,
- Cross-scope (`apps/web` + `services/go-api`) and `shared/` PRs (verifying automatic escalation to `global` `ci-full.sh`),
- Mid-flight `P0` emergency hotfixes,
and asserts 100% green `main` ancestry and exact scoped-script execution counts.
