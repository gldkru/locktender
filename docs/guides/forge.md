# Team on GitHub or GitLab

## Who this is for

Your team (people, agents, or both) works through pull requests on GitHub or merge requests on GitLab, and you want a merge queue that you host yourself: PRs are batched, tested together on top of `main` on your own machine, and landed in one push. Locktender replaces the platform's merge button for `main`; your existing CI can keep running on PRs as before.

## What you get

- Label-driven queue: adding `mq:ready` to a PR enqueues it; `mq:p0` / `mq:p1` / `mq:low` / `mq:fast` set its priority.
- A single required status check, `locktender/gate`, reported on the tested commit.
- True merge history with `merge_strategy = "no_ff"`: one fast-forward push lands a whole batch and GitHub/GitLab mark every PR in it as **Merged**.
- Rejections explained on the PR itself: the `mq:*` labels are replaced with `mq:rejected` and a comment lists the conflicting paths or the failing log tail.
- Optional webhooks so the queue reacts within milliseconds instead of on the next poll.

## Setup

1. **Install the daemon** on the machine that will run the tests (see [Operations, Install & Start](../OPERATIONS.md#6-install--start)). Git 2.38+ is required.

2. **Create a bot identity and a token.** Use a dedicated bot account (for example `acme-locktender-bot`) so branch protection can allow only it to push to `main`.

   The token is used only for the forge REST API. Locktender calls:

   | What | GitHub REST | GitLab REST v4 |
   |---|---|---|
   | List open PRs/MRs against `target_branch`, read labels, head SHA | `GET /repos/{o}/{r}/pulls`, `GET /repos/{o}/{r}/git/ref/heads/{b}` | `GET /projects/{id}/merge_requests`, `GET /projects/{id}/repository/branches/{b}` |
   | Report the `locktender/gate` status | `POST /repos/{o}/{r}/statuses/{sha}` | `POST /projects/{id}/statuses/{sha}` |
   | Add/remove `mq:*` labels, post rejection and landing comments | `POST`/`DELETE /repos/{o}/{r}/issues/{n}/labels`, `POST /repos/{o}/{r}/issues/{n}/comments` | `PUT /projects/{id}/merge_requests/{n}`, `POST /projects/{id}/merge_requests/{n}/notes` |
   | Close PRs landed by `squash` / `rebase` | `PATCH /repos/{o}/{r}/pulls/{n}` | `PUT /projects/{id}/merge_requests/{n}` (`state_event=close`) |

   Minimal scopes:

   - **GitHub (recommended: fine-grained personal access token or GitHub App token, limited to this one repository):** *Contents: Read and write*, *Pull requests: Read and write* (covers labels and comments on PRs), *Commit statuses: Read and write*. *Metadata: Read* is added automatically. A classic PAT needs `repo`.
   - **GitLab (project access token or bot user token):** scope `api` (labels, notes and statuses are writes; `read_api` is not enough), role Developer or higher, plus permission to push to `main` under your protected-branch rule.

   Export it in the daemon's environment: `GITHUB_TOKEN` for `forge = "github"`, `GITLAB_TOKEN` for `forge = "gitlab"`. The daemon refuses to start without it; `check-config` does not need it.

   **Git push uses `remote_url`, not the token.** Fetches and pushes go through plain git, so `remote_url` must be pushable by the bot: an SSH URL with a deploy key (write access) or the bot's SSH key is the simplest option.

3. **Create the labels** in the repository: `mq:ready`, `mq:p0`, `mq:p1`, `mq:low`, `mq:fast`, `mq:rejected` (names are configurable in `[labels]`).

4. **Protect `main`** (GitHub: Settings → Rules → Rulesets; GitLab: Settings → Repository → Protected branches):
   - allow pushes to `main` **only** from the bot;
   - require only the `locktender/gate` status check;
   - turn **off** "Require branches to be up to date before merging": Locktender guarantees ancestry itself by fast-forwarding `main`.

   Details: [Operations, Branch Protection](../OPERATIONS.md#2-branch-protection-github-once).

5. **Write the config**, for example `/etc/locktender/app.toml`:

   ```toml
   [repo]
   forge = "github"                # or "gitlab"
   owner = "acme"
   name = "app"
   target_branch = "main"
   remote_url = "git@github.com:acme/app.git" # pushable by the bot (deploy key)
   poll_interval_secs = 30         # lower with webhooks off, raise with webhooks on
   gate_context = "locktender/gate"
   # GitLab only (self-managed instance and/or numeric project id):
   # gitlab_api_base = "https://gitlab.example.com/api/v4"
   # gitlab_project_id = "acme/app"  # or "42"

   [storage]
   root_dir = "/srv/locktender/app" # bare.git, slots/, logs/, state.db

   [queue]
   max_batch_size = 6
   batch_wait_secs = 20
   aging_points_per_min = 2
   monster_diff_files_threshold = 40
   max_flaky_retries = 1
   main_update_policy = "smart"
   merge_strategy = "no_ff"        # "no_ff" | "squash" | "rebase"
   global_trigger_paths = ["Cargo.lock", "package-lock.json"]
   fast_track_paths = ["docs/**"]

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
   full_cmd = "./scripts/ci.sh"
   fast_cmd = "./scripts/ci-fast.sh"
   timeout_mins = 60
   preserve_caches = ["target", "node_modules"]

   # Optional: react to forge events immediately instead of waiting for the next poll.
   [webhooks]
   enabled = true
   bind = "0.0.0.0:9876"
   secret_env = "LOCKTENDER_WEBHOOK_SECRET"
   debounce_ms = 1500
   ```

   For GitLab set `forge = "gitlab"`. `gitlab_api_base` defaults to gitlab.com; `gitlab_project_id` defaults to `owner/name` and accepts a numeric ID. Every option is documented in [`locktender.example.toml`](../../locktender.example.toml).

6. **Validate**:

   ```bash
   locktender check-config --config /etc/locktender/app.toml
   ```

7. **Webhooks (optional).** With `[webhooks] enabled = true`, the daemon listens on `bind` and any delivery wakes the reconcile loop (debounced by `debounce_ms`), so label changes and pushes are picked up at once; polling still runs as a fallback.
   - GitHub: Settings → Webhooks → payload URL `http://<host>:9876/webhooks/github`, content type `application/json`, secret = value of `LOCKTENDER_WEBHOOK_SECRET`, events: *Pull requests*, *Pushes*. Signatures are checked via `X-Hub-Signature-256`.
   - GitLab: Settings → Webhooks → URL `http://<host>:9876/webhooks/gitlab`, secret token = the same secret (`X-Gitlab-Token`), triggers: *Push events*, *Merge request events*.
   - `GET /healthz` answers for load balancers. A non-loopback `bind` requires a secret unless you set `allow_unsigned = true`.

   Background: [RFC 0001](../rfc/0001-spike-architecture.md) (forge seam and `[webhooks]` listener); outgoing notifications (Slack, agents) are plugins, see [RFC 0008](../rfc/0008-plugin-and-extension-architecture.md) and [Integrations](integrations.md).

8. **Run it** under systemd with the token in the environment (for example `EnvironmentFile=/etc/locktender/env` containing `GITHUB_TOKEN=...`): [Operations, systemd Unit](../OPERATIONS.md#7-systemd-unit). For a dedicated CI host, see [CI server](ci-server.md).

## Day to day

- **Enqueue:** add `mq:ready` to an open, non-draft PR targeting `main`. Priority labels: `mq:p1` (jumps the normal queue), `mq:p0` (emergency, may preempt the running batch), `mq:low`, `mq:fast` (runs `fast_cmd` instead of the full suite). From the CLI: `locktender enqueue --config <cfg> --pr 123 --priority p1`.
- **Withdraw:** remove the `mq:*` label, or `locktender dequeue --config <cfg> --pr 123`.
- **Status:** `locktender status --config <cfg>` (add `--json` for scripts), or the live dashboard `locktender top --config <cfg>`. On the PR, the `locktender/gate` status shows pending/success/failure for the tested commit.
- **How landing works (`no_ff`):** for each batch Locktender builds, in its own `bare.git`, one merge commit per PR whose second parent is the PR head (`git commit-tree -p <prev> -p <pr_head>`), tests the result, then fast-forwards `main` with a single push. Because every PR head is now an ancestor of `main`, GitHub and GitLab mark all PRs in the batch **Merged** natively; Locktender also posts a short "Landed" comment.
  - `squash`: one linear commit per PR (`<title> (#<pr>)`); the PRs are closed via the API with a link to the landed commit.
  - `rebase`: each PR's commits are replayed linearly onto `main`; PRs are closed the same way.
  - Pick `no_ff` unless your policy requires linear history: [FAQ, merge strategy](../FAQ_AND_RECIPES.md#5-which-queue-merge_strategy-should-i-pick-no_ff-vs-squash-vs-rebase).
- **On failure:** a merge conflict rejects only the conflicting PR, before tests run. A failing batch is bisected; only the culprit is rejected, the others land. Flaky tests are retried up to `max_flaky_retries` (write JUnit to `$LOCKTENDER_JUNIT_PATH` for precise detection).
- **Why was my PR rejected?** Look at the PR: label `mq:rejected` plus a comment (tagged `<!-- locktender:rejection ... -->`) with the conflicting paths or the failing log tail. Full logs are under `<root_dir>/logs/` on the daemon host. To retry: push a fix, remove `mq:rejected`, add `mq:ready`.

## Limits and gotchas

- **Forks are Tier 2 (experimental).** Fork PRs run untrusted code on your host; Locktender separates their caches but safe execution needs container isolation (`docker_slots` on an isolated network). Tier 1 is a private repository with PRs from trusted authors/agents only. See [Support tiers](../FAQ_AND_RECIPES.md#support-tiers) and [SECURITY.md](../../SECURITY.md).
- **Several repositories sharing one token** is also Tier 2; API rate limits are shared.
- **Nobody else may push to `main`.** A push that bypasses the queue makes the in-flight batch stale: its fast-forward push can no longer succeed and the tested result is wasted.
- **Push credentials and the token are separate.** A valid `GITHUB_TOKEN` with a read-only deploy key still fails at push time.
- **Drafts and PRs targeting other branches are ignored**; only open PRs against `target_branch` are considered.
- **Webhook endpoint exposure:** the listener speaks plain HTTP; put it behind a reverse proxy with TLS if it is reachable from the internet, and always set the secret.
- **Alpha software:** expect rough edges; upgrades in place are covered in [Operations, In-Place Upgrades](../OPERATIONS.md#8-in-place-upgrades).

## Next steps

- [Operations](../OPERATIONS.md): branch protection, slot isolation, systemd, upgrades.
- [FAQ and recipes](../FAQ_AND_RECIPES.md): merge strategies, Go/Python/Playwright, Docker-based CI, multi-repo hosts.
- RFCs: [queue state machine](../rfc/0002-queue-state-machine.md), [git engine and warm slots](../rfc/0003-git-engine-and-warm-slots.md), [merge strategies](../rfc/0006-polyglot-runners-and-merge-strategies.md), [plugins](../rfc/0008-plugin-and-extension-architecture.md).
- Other paths: [Solo developer](solo.md), [CI server](ci-server.md), [Integrations](integrations.md).
