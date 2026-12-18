# RFC 0002: Queue State Machine, Priorities, Bisection & `Smart Main Update`

- **Status:** Accepted (Spike v1 — `crates/locktender-core`)
- **Design Rule:** `locktender-core` is a pure synchronous state reducer: `step(&mut QueueState, Event, &QueueConfig) -> Vec<Effect>`.

## 1. Priority Tiers & Anti-Starvation Scoring

Every queued PR maps to one of five priority classes via labels or `locktender enqueue`:

| Tier | Label | Base Weight | Batching Rule | Execution Slot |
|---|---|---|---|---|
| **`P0` (Emergency)** | `mq:p0` | `10_000` | Solo (or `P0`-only) | Runs immediately on `fast_slot` (Slot 2); if all compute is saturated, **preempts** running regular batch without penalizing preempted PRs |
| **`FastTrack`** | `mq:fast` or all changed files match `fast_track_paths` | `5_000` | Up to `max_batch_size` of fast PRs | Runs `fast_cmd` (1–2 min) on `fast_slot` (Slot 2) |
| **`P1` (High)** | `mq:p1` | `1_000` | Batched; isolated from monster PRs (`changed_files >= monster_diff_files_threshold`) | `batch_slots` (Slot 0 / Slot 1) |
| **`P2` (Normal)** | `mq:ready` | `500` | Standard batch up to `max_batch_size` | `batch_slots` (Slot 0 / Slot 1) |
| **`P3` (Low)** | `mq:low` | `100` | Standard batch; yields to `P1/P2` until aged | `batch_slots` (Slot 1 / idle Slot 0) |

### Aging Formula
To prevent continuous `P1` traffic from starving `P2/P3` tasks:

```text
effective_score(pr, now) = pr.priority.base_weight() + (wait_minutes(pr, now) * config.aging_points_per_min)
```

Candidates sort descending by `(is_p0, effective_score, -pr.number)` for deterministic ordering.

## 2. Batch Assembly & Speculative Slot 1

1. **Candidate Pre-filter (`locktender-git` -> `locktender-core`):**
   Starting from `base_sha` (`main` for Slot 0, or `batch_0.tip_sha` for speculative Slot 1), candidates are folded sequentially via `git merge-tree --write-tree`:
   - Clean merge -> candidate joins the batch; accumulator commit advances to the new `--no-ff` merge commit.
   - Conflict -> candidate is **immediately ejected** (`Effect::RejectPr { reason: MergeConflict { files } }`) without consuming a single second of test runner CPU; folding continues with the next candidate using the pre-conflict accumulator.
2. **Speculative Depth = 2 (on 2 Batch Slots):**
   - When `slot-0` is running `Batch A` (built on `main@M0`) and `slot-1` is free with queued PRs waiting (and no active bisection), `locktender` builds `Batch B` stacked on `Batch A.tip_sha` and starts `slot-1`.
   - If `Batch A` passes **and** finishes landing (`BatchLanded`) -> `main` fast-forwards to `Batch A.tip_sha`; `Batch B` is now already running against the exact new `main` tip! While `Batch A` is still in `assembling`, `active_batches`, `landing_batches`, or `policy_held_lands` (`pre_land` gate hold), `Batch B` parks (`pending_land = true`) and never lands ahead of its parent.
   - If `Batch A` fails CI, fails non-fast-forward push, or errors during landing -> `slot-1` cascade-cancels `Batch B` (returning its PRs to `Queued`) so `Batch B` never pushes an untested tree without `Batch A`'s commits.

## 3. Failure Handling: Anti-Flaky Retry & Parallel Bisection

When a batch `[PR_1 .. PR_k]` fails `full_cmd`:

1. **Step 1 — Anti-Flaky Retry (`retries_used < config.max_flaky_retries`):**
   Re-run once on the same tree for top-level batches (absorbs transient flakes without shattering a healthy 6-PR batch) and for 1-PR bisection leaves (prevents false rejection of innocent PRs), while skipping redundant retries on intermediate multi-PR bisection shards (`is_bisect_shard && k > 1`).
2. **Step 2 — Single-PR Base Case (`k == 1`):**
   `PR_1` is proven guilty -> emit `Effect::RejectPr { pr: PR_1, reason: CiFailed { log_tail } }`.
3. **Step 3 — Parallel Binary Bisection (`k >= 2`):**
   Split into `Left = [PR_1 .. PR_{k/2}]` (dispatched to `slot-0`) and `Right = [PR_{k/2+1} .. PR_k]` (dispatched to `slot-1`, built on `main` independently so both halves test concurrently!):
   - If `Left` passes -> land `Left` into `main` immediately! `Right` either rebases/continues bisecting on new `main`.
   - In $\lceil \log_2 k \rceil$ parallel waves (at most 3 waves for 8 PRs), every broken PR is isolated and every healthy PR lands.

### Setup failures and remote push refusals are not PR verdicts

- **Infra outage:** transient batch assembly/run-start failures that hit 3 pairwise-disjoint PR sets since the last healthy signal (a run started, a batch landed, or `main` advanced) are an infra-wide outage, not 3 bad PRs. The affected lanes get ONE shared backoff (30s doubling, capped at 5 min) instead of per-PR parks; failing solo probes are benched so the next probe tries another PR. Benches end together 10 min after the latest failed probe, or as soon as nothing else could be scheduled (everything else parked, held at `pre_land`, in a `main-flake` cooldown, or backed off), so a bench never starves a `P0`. The first healthy signal ends the outage, lifts every outage-induced park immediately, and forgets the outage PRs' setup failures, so a later outage over the same PRs is recognised again. Audit kinds: `infra_outage_declared`, `infra_outage_cleared`. A PR that keeps failing on its own while others succeed is still parked as before; when its park ends it retries as a solo shard instead of rejoining a batch.
- **Remote refusal classification:** only server text is inspected (`remote:` lines and the `(reason)` of `! [remote rejected]` lines; URLs and ref names are ignored). Explicit push-protection / secret-scanning / large-file signals (`GH001`, `GH009`, "Push cannot contain secrets", "secret scanning", "Large files detected", "exceeds … file size limit") are content; a bare `GH013` ruleset violation is content unless it lists ref-level rules (pull request, reviews, code owners, status checks, signatures, …). Everything else is Policy.
- **Policy refusal backoff:** a lane backs off 60s → 180s → 600s per consecutive Policy refusal; `P0` honors its lane's backoff too (it does not re-run CI or preempt batches only to be refused again). A landing lifts the backoff of its own lane; other lanes keep theirs (a refusal hitting only one lane while others land is not repo-wide). An external `main` advance resets all lanes.
- **Content-looking remote refusal:** a PR is rejected for its content only after its solo push was refused twice AND another push landed after its previous refusal (proof the remote accepts pushes without it). A repo-wide hook that refuses everything with a content-looking message (e.g. `secret scanning service unavailable: push protection blocked this push`) only holds the PR with an escalating backoff (60s doubling, capped at 10 min) and emits the `remote_content_rejection_unattributed` audit for operators.

## 4. `Smart Main Update` (Handling `main` Drift Mid-Run)

When `remote_main_sha` changes from `A` to `B` while `Batch` (base `A`, tip `T`) is running in a slot (e.g., because `P0` or `FastTrack` landed on Slot 2, or an admin pushed an emergency commit):

### Step 1: Instant Physical Conflict Check (`~10 ms`)
Evaluate `git merge-tree --write-tree B T`:
- **Conflict detected:** Running CI is doomed. Immediately emit `Effect::CancelSlotRun`, locate which PR(s) in `Batch` conflict with `B`, eject only the conflicting PR(s), and rebuild the survivors onto `B`.

### Step 2: Path Overlap & Global Trigger Check
Compare `main_changed = diff_names(A..B)` against `batch_changed = diff_names(A..T)`:
- Let `touched_global = main_changed.any_matches(config.global_trigger_paths)`.
- Let `paths_overlap = !(main_changed ∩ batch_changed).is_empty()`.

### Step 3: Policy Action
1. **Disjoint & No Global Trigger (`!touched_global && !paths_overlap`):**
   **Keep the running CI alive!** Once `T` passes CI, rebuild the `--no-ff` merge chain onto `B` (guaranteed conflict-free from Step 1):
   - Under `main_update_policy = "smart"`: run `fast_cmd` (1–2 min compile/smoke) if `A..B` touched code files, or fast-forward immediately if `A..B` touched only `fast_track_paths` (docs/markdown).
2. **Overlapping or Global Trigger (`touched_global || paths_overlap`):**
   - Under `"strict"` (or if current run elapsed < 25% of expected duration): `CancelSlotRun` immediately and restart cleanly on `B`.
   - Under `"fast_reverify"` (when elapsed >= 25%): let the 20-minute run finish to validate internal batch health, then rebuild onto `B` and run `fast_cmd` (compile + unit check) before landing.

## 5. External PR Mutation & Transactional Rollback Invariants

If an agent or human pushes a new commit to an enqueued PR (`pr.head_sha` changes) or removes its `mq:*` label:
- If `Queued` in `waiting_queue`: update `head_sha` or remove in place.
- If in `assembling`, `active_batches`, or `policy_held_lands`: immediately invalidate/cancel the affected batch (plus any speculative children) and rebuild from the updated candidate pool so stale trees never land.
- If `LandBatch` is already in flight when `head_sha` mutates: `BatchLanded` records only the exact tested `merged_shas[pr]` in `settled_prs`, keeping the newly pushed `head_sha` queued for fresh verification.
- If an external I/O effect fails (`BatchAssemblyFailed`, `SlotStartFailed`, `BatchLandErrored`) or exceeds the 600s transition watchdog: the reducer rolls back `assembling` / `landing_batches` cleanly without wedging slots or dropping innocent PRs.
