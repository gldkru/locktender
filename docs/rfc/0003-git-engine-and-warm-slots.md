# RFC 0003: In-Memory `--no-ff` Git Engine, Warm Slots & Simulator

- **Status:** Accepted (Spike v1 — `crates/locktender-git`, `crates/locktender-forge`, `crates/locktender-cli`)

## 1. Zero-Checkout `--no-ff` Merge Chains (`locktender-git`)

Because both target environments (personal GitHub + corporate GitLab Self-Hosted) enforce **merge commits only (`--no-ff`)**, Locktender constructs real multi-parent merge chains directly in `bare.git` object storage without touching a working tree:

Given `base_sha = M0` (current `refs/heads/main`) and ordered candidates `[(PR_1, S_1), (PR_2, S_2), ..., (PR_k, S_k)]`:

1. Fetch latest refs into `bare.git` (mirroring `refs/remotes/origin/<target_branch>` to `refs/heads/<target_branch>`):
   ```bash
   git --git-dir=bare.git fetch --prune origin +refs/heads/*:refs/remotes/origin/* +refs/pull/*/head:refs/remotes/origin/pr/*
   ```
   *(For GitLab: `+refs/merge-requests/*/head:refs/remotes/origin/mr/*`)*
2. Initialize `acc_commit = M0`.
3. For each `(PR_i, S_i)`:
   ```bash
   git --git-dir=bare.git merge-tree --write-tree --name-only --no-messages <acc_commit> <S_i>
   ```
   - **Exit `0` (with valid 40/64-hex `<tree_oid>`):** First line of stdout is `<tree_oid>`. Create a genuine 2-parent merge commit:
     ```bash
     git --git-dir=bare.git commit-tree <tree_oid> \
       -p <acc_commit> -p <S_i> \
       -m "Merge PR #<num>: <title> [locktender batch <batch_id>]"
     ```
     Set `acc_commit = <new_commit_oid>`.
   - **Exit `1` with valid `<tree_oid>` + non-empty `conflicting_files`:** Genuine merge conflict. Record `(PR_i, conflicting_files)` (unless 100% covered by `[[queue.conflict_resolvers]]`) for instant rejection and keep `acc_commit` unchanged for `PR_{i+1}`.
   - **Exit `1` (or `128`) without a valid `<tree_oid>` (e.g. unfetched/unknown SHA during a push race):** Treated as a transient `GitError::CommandFailed` (`BatchAssemblyFailed` rollback), **never** misclassified as a merge conflict.

### Why This Guarantees Atomic Multi-PR Closure
- `acc_commit` has `M0` along its `--first-parent` spine and every `S_i` as a second parent in its ancestry.
- Landing the batch verifies forward ancestry locally (`git merge-base --is-ancestor <M0> <acc_commit>`) and performs **one** server-side Compare-And-Swap ref update:
  ```bash
  git --git-dir=bare.git push --force-with-lease=refs/heads/<target_branch>:<M0> origin <acc_commit>:refs/heads/<target_branch>
  ```
- Combining local `is_ancestor` (forward-only, never rewinds) with `--force-with-lease=...:<M0>` guarantees true CAS safety: if `origin/<target_branch>` moved away from `M0` (either forward **or** rolled back to an older ancestor), the push is rejected cleanly with zero corruption, triggering `Smart Main Update`.
- Upon fast-forward, **both GitHub and GitLab automatically mark all `k` PRs/MRs as `Merged` simultaneously**.

## 2. Warm Worktree Slot Runner (`LocalSlotRunner`)

The CI host (e.g. 16 cores, 32 GB RAM) runs persistent worktrees linked to `bare.git`:

```text
/srv/locktender/<repo>/
  bare.git/
  state.db
  slots/
    slot-0/   # persistent target/, node_modules/, .cache/
    slot-1/
    slot-2/
```

### Slot Execution Lifecycle
1. **Prepare (`~50–200 ms`):**
   - If `slots/slot-<id>` does not exist: `git --git-dir=bare.git worktree add --detach --force slots/slot-<id> <commit_oid>`.
   - Otherwise: `git -C slots/slot-<id> checkout --detach --force <commit_oid>` + `git -C slots/slot-<id> clean -ffdx -e <cache>...` (preserving warm cache directories listed in `preserve_caches = ["target", "node_modules", ".turbo"]` while wiping untracked pollution).
2. **Spawn in Isolated Process Group:**
   - Launch command (`/bin/sh -c <full_cmd|fast_cmd>`) in its own POSIX process group (`process_group(0)`).
   - Inject environment variables:
     - `LOCKTENDER_SLOT_ID` (`0`, `1`, `2`)
     - `LOCKTENDER_BATCH_ID`
     - `LOCKTENDER_PROFILE` (`full` | `fast`)
     - `LOCKTENDER_COMMIT_SHA`
3. **Instant Preemption / Cancellation:**
   - When `CancelSlotRun` fires (`P0` preemption or `Smart Main Update` conflict), send `SIGTERM` to `-pgid` (the entire process group, including child compilers, test binaries, and docker-compose wrappers), wait briefly, then `SIGKILL` `-pgid`. Zero zombie test processes eating RAM.

## 3. Local Battle Simulator (`locktender sim` / `locktender sim`)

Before connecting to a live repository, `locktender sim` exercises end-to-end Git + orchestrator correctness locally in ~5–15 seconds using real `bare.git` repositories, `FakeForge`, and fast synthetic shell commands *(note: `locktender sim` is a deterministic correctness and relative CI-run-count harness, not a wall-clock compiler throughput benchmark)*:

- Creates an ephemeral `origin.git` bare repo and simulated CI-host workspace in `/tmp`.
- Spawns `N` synthetic agent branches (default `40`):
  - Physical merge conflicts (~10%): modifies overlapping hotspot lines.
  - Broken commits (~10%): embeds a deterministic `.poison` failure marker.
  - Transient flaky batches: fails first attempt, passes on retry.
  - `p0_count` (default `2`): arrives mid-batch to exercise `slot-2` fast-lane / preemption + `Smart Main Update`.
- Asserts at end of run:
  1. **Trunk Green Invariant:** 0 `.poison` markers exist on `origin/main`.
  2. **Completeness:** Every non-conflicting, non-broken PR is reachable from `origin/main` (`git merge-base --is-ancestor`).
  3. **Efficiency Report:** Prints total wall-clock time, total CI runs executed vs sequential / $O(N^2)$ rebase storms, and rejection breakdown.
