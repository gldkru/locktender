# Solo developer: local repo, no CI

## Who this is for

You work alone on one machine (macOS or Linux), usually with a few coding agents in parallel. The repository lives on your disk, there is no GitHub Actions or other CI service, and tests run locally. You want finished branches to land on `main` one verified batch at a time, so two agents never break `main` with changes that passed separately but fail together.

## What you get

- A queue for finished branches: agents enqueue with one command and move on.
- Each batch is merged and tested on top of the current `main` in a separate slot worktree, never in your checkout.
- Only a passing combination reaches `main`, as a fast-forward push into your local repository.
- A branch that conflicts or fails is rejected with a reason you (or the agent) can read from `locktender status`.
- No server, no tokens, no forge: `forge = "git"` talks to a local path.

## How it fits

Agents work on branches in their own git worktrees. When a branch is done, the agent (or you) runs `locktender enqueue --branch <name>`. The daemon fetches from `remote_url` (your repository) into its own `bare.git` under `root_dir`, builds the batch there, runs your test command in a slot worktree, and pushes the passing result to `main` in your repository.

```mermaid
flowchart LR
  A[agent worktree<br/>feature branch] -->|commit| R[(your repo)]
  A -->|locktender enqueue| Q[queue]
  Q --> D[daemon]
  R -->|fetch| D
  D -->|merge batch in bare.git,<br/>run full_cmd in slot| S[slot worktree]
  S -->|pass| P[fast-forward push to main]
  P --> R
  S -->|fail / conflict| X[ticket rejected<br/>reason in status]
```

## Setup

1. Build or install `locktender` (see [Operations, Install & Start](../OPERATIONS.md#6-install--start)). Git 2.38 or newer is required.

2. Allow pushes into the checked-out `main` of your repository. This is **required**: without it git refuses every push to the branch that is checked out.

   ```bash
   git -C /home/me/src/app config receive.denyCurrentBranch updateInstead
   ```

   With `updateInstead`, a push to `main` also updates the files in the `main` working tree. If that working tree has uncommitted changes, git refuses the push; Locktender keeps the batch and retries with backoff, and it lands once the tree is clean. Rule: **never edit `main` by hand.** Agents (and you) work in their own worktrees and branches; the `main` checkout only receives pushes.

3. Write a config outside the repository, for example `~/.config/locktender/app.toml`. `remote_url` is the absolute path of your non-bare repository with `main` checked out; `root_dir` must be outside it.

   ```toml
   [repo]
   forge = "git"
   owner = "local"                 # free-form for forge = "git"
   name = "app"
   target_branch = "main"
   remote_url = "/home/me/src/app" # absolute path, non-bare, main checked out
   poll_interval_secs = 5          # local fetches are cheap
   gate_context = "locktender/gate" # required, unused without a forge

   [storage]
   root_dir = "/home/me/.locktender/app" # bare.git, slots/, logs/, state.db

   [queue]
   max_batch_size = 4
   batch_wait_secs = 10
   aging_points_per_min = 2
   monster_diff_files_threshold = 40
   max_flaky_retries = 1
   main_update_policy = "smart"
   merge_strategy = "no_ff"
   global_trigger_paths = ["Cargo.lock", "package-lock.json"]
   fast_track_paths = ["docs/**"]

   [labels] # required by the config schema, unused with forge = "git"
   p0 = "mq:p0"
   p1 = "mq:p1"
   ready = "mq:ready"
   low = "mq:low"
   fast = "mq:fast"
   rejected = "mq:rejected"

   [runner]
   backend = "local_slots"
   batch_slots = [0]
   full_cmd = "cargo test --workspace" # your local test command
   fast_cmd = "cargo test --workspace"
   timeout_mins = 30
   preserve_caches = ["target", "node_modules"]
   ```

   Paths in the config are not shell-expanded: write `/home/me/...` or `/Users/me/...`, not `~`.

4. Validate it:

   ```bash
   locktender check-config --config ~/.config/locktender/app.toml
   ```

   It prints `Config OK: forge=git ...` on success.

5. Start the daemon. The simplest way is a terminal or tmux pane:

   ```bash
   locktender daemon --config ~/.config/locktender/app.toml
   ```

   To keep it running in the background:

   - **Linux, `systemd --user`:** `~/.config/systemd/user/locktender-app.service`

     ```ini
     [Unit]
     Description=Locktender (app)

     [Service]
     ExecStart=%h/.local/bin/locktender daemon --config %h/.config/locktender/app.toml
     Restart=always

     [Install]
     WantedBy=default.target
     ```

     `systemctl --user enable --now locktender-app`. `Restart=always` is also what makes in-place upgrades work. Resource limits and upgrades: [Operations, systemd Unit](../OPERATIONS.md#7-systemd-unit) and [In-Place Upgrades](../OPERATIONS.md#8-in-place-upgrades).

   - **macOS, launchd:** `~/Library/LaunchAgents/dev.locktender.app.plist`

     ```xml
     <?xml version="1.0" encoding="UTF-8"?>
     <!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
     <plist version="1.0">
     <dict>
       <key>Label</key><string>dev.locktender.app</string>
       <key>ProgramArguments</key>
       <array>
         <string>/usr/local/bin/locktender</string>
         <string>daemon</string>
         <string>--config</string>
         <string>/Users/me/.config/locktender/app.toml</string>
       </array>
       <key>EnvironmentVariables</key>
       <dict><key>PATH</key><string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin</string></dict>
       <key>KeepAlive</key><true/>
       <key>StandardOutPath</key><string>/Users/me/.locktender/app/daemon.log</string>
       <key>StandardErrorPath</key><string>/Users/me/.locktender/app/daemon.log</string>
     </dict>
     </plist>
     ```

     `launchctl load ~/Library/LaunchAgents/dev.locktender.app.plist`. launchd starts jobs with a minimal `PATH`; add whatever your test command needs (cargo, node, ...).

6. Tell your agents how to use it. Paste into the project's `AGENTS.md` / `CLAUDE.md`:

   ```markdown
   ## Landing changes (Locktender merge queue)

   - Never commit to `main` and never edit files in the `main` checkout. Work on your own branch in your own worktree.
   - When the branch is finished and everything is committed, enqueue it:
     `locktender enqueue --config /home/me/.config/locktender/app.toml --branch "$(git branch --show-current)"`
   - Check the queue: `locktender status --config /home/me/.config/locktender/app.toml`
     (`--json` for machine-readable output; look at `branch_tickets[]` with your `branch`).
   - Ticket `merged`: done. Ticket `rejected`: read `rejection_detail` (conflicting paths or the failing log tail), fix on the same branch, commit, and enqueue again.
   - To withdraw a branch: `locktender dequeue --config /home/me/.config/locktender/app.toml --branch "$(git branch --show-current)"`
   ```

## Day to day

- **Enqueue:** `locktender enqueue --config <cfg> --branch feature/x`. Optional `--priority p0|p1|p2|p3|fast` (default `p2`); `fast` runs `fast_cmd` instead of `full_cmd`. Enqueueing an already queued branch changes its priority.
- **Withdraw:** `locktender dequeue --config <cfg> --branch feature/x`.
- **Status:** `locktender status --config <cfg>` shows active slots, the waiting queue and recent branch tickets:

  ```text
  waiting_queue (1):
    #3     prio=P2 score=500    files=1   ref=feat/c
  recent_branch_tickets (3):
    #3     queued     prio=P2 branch=feat/c
    #2     merged     prio=P2 branch=feat/b
    #1     merged     prio=P2 branch=feat/a
  ```

  A rejected ticket shows the first line of its reason in parentheses. `--json` prints the full `rejection_detail` in `branch_tickets[]`.
- **Live view:** `locktender top --config <cfg>`.
- **On failure:** a merge conflict rejects the conflicting branch before any test runs. A failing test run in a multi-branch batch is bisected to find the culprit; only that branch is rejected, the rest land. Fix the branch, commit, enqueue again.
- **Why was it rejected?** `locktender status --config <cfg> --json` → `branch_tickets[].rejection_detail` (conflicting paths or the failing log tail). Full test logs are under `<root_dir>/logs/`.
- **What lands:** with `merge_strategy = "no_ff"` every branch becomes a merge commit on `main` (`Merge PR #1: feat/a [locktender batch 1]`), keeping the branch commits as second parent.
- **Push refused:** if `main` has uncommitted changes, the daemon log shows `! [remote rejected] ... (Working directory has unstaged changes)` and the ticket stays `queued`. Clean the `main` checkout (`git -C <repo> status`); the batch lands on the next retry.

## Limits and gotchas

- **`receive.denyCurrentBranch updateInstead` is mandatory.** Without it the daemon log shows `refusing to update checked out branch: refs/heads/main` and tickets stay `queued` forever.
- **Disk:** each slot is a full extra worktree under `root_dir/slots/` with its own build caches (`preserve_caches` keeps `target/`, `node_modules/` warm between runs). Budget one full checkout plus build output per slot.
- **One slot, one batch at a time.** `batch_slots = [0]` runs batches sequentially. Add slots only if the machine has spare cores and RAM alongside your agents.
- **macOS:** no cgroup limits and no systemd; slot commands share CPU and RAM with everything else. Linux with `systemd --user` is the primary platform.
- **Small benefit for small setups:** with a single agent and rare merges a queue adds little over running tests and merging by hand. It pays off once several agents finish branches concurrently.
- **Tests must be self-contained:** slot commands run from the slot worktree and must not depend on your shell state, fixed ports or shared databases. Use `LOCKTENDER_SLOT_ID` to make ports and names unique (see [Operations, Slot Isolation](../OPERATIONS.md#5-slot-isolation-in-your-ci-script)).
- **Alpha software.** This setup (`forge = "git"`, `local_slots`, trusted authors) is Tier 1 — see [Support tiers](../FAQ_AND_RECIPES.md#support-tiers).

## Next steps

- [Operations](../OPERATIONS.md): environment variables for slot commands, systemd, upgrades.
- [FAQ and recipes](../FAQ_AND_RECIPES.md): Go, Python, Playwright, Docker-based tests, flaky test handling.
- RFCs: [queue state machine](../rfc/0002-queue-state-machine.md), [git engine and warm slots](../rfc/0003-git-engine-and-warm-slots.md), [merge strategies](../rfc/0006-polyglot-runners-and-merge-strategies.md).
- Moving to a hosted repository with PRs: [Team on GitHub or GitLab](forge.md).
- Other paths: [CI server](ci-server.md), [Integrations](integrations.md).
