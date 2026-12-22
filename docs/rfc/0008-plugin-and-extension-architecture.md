# RFC 0008: Universal Plugin Bus, Pluggable `Forge` & `CiBackend` Engines, and Polyglot `locktender defang-check`

- **Status:** Active (Implemented v1)
- **Scope:** `crates/locktender-git`, `crates/locktender-forge`, `crates/locktender-cli`, `plugins/`

---

## 1. Motivation

To evolve Locktender from a single-stack spike into an extensible self-hosted merge-queue platform without sacrificing `< 3s` incremental Rust compile times or crashing on third-party integration bugs:

1. **Agent & Ecosystem Decoupling (`orca`, `agy`, `claude`, `codex`, `Linear`, `Slack`):** Core queue orchestration (`crates/locktender-cli/src/engine/`) must not embed tool-specific notification logic. `orca` belongs on a generic, fault-isolated plugin bus where new agent harnesses (`agy`, `claude code`, `codex`) plug in as 25-line scripts without recompiling `locktender`.
2. **Pluggable CI Orchestrators (`backend = "external_ci"`):** Enterprise environments with existing **Jenkins**, **TeamCity**, **Buildkite**, or **GitLab CI** clusters need `locktender` to drive remote builds via simple lifecycle hooks (`start_cmd`, `poll_cmd`, `cancel_cmd`) + automatic Git staging-ref pushes.
3. **Pluggable Git Hosting (`forge = "external"`):** Corporate **GitLab Self-Hosted**, **Gitea**, **Bitbucket Server**, or **Gerrit** instances need drop-in `trait Forge` script adapters (`list_prs_cmd`, `set_status_cmd`, `reject_pr_cmd`, `finalize_pr_cmd`) + custom fetch refspecs (`+refs/merge-requests/*/head:refs/remotes/origin/mr/*`).
4. **Zero-Code Polyglot Quarantine (`locktender defang-check` + Ruby/Custom Parsers):** Any test language (including **Ruby `RSpec`/`Minitest`**, Java, C#, Go, Python) should gain Run-But-Defang quarantine via a single `locktender defang-check` CLI line in `ci.sh` rather than maintaining bespoke quarantine scripts per repo.

---

## 2. Event & Policy Plugin Bus (`[[plugins]]`)

### 2.1 Why Subprocess JSON-over-stdio + HTTP Webhooks (Not `.so`/`.dylib`)
Rust has no stable ABI across compiler versions, and panics/segfaults inside a `dlopen` dynamic library crash the entire merge queue daemon. Subprocess JSON-over-stdin/stdout (used by Git hooks, Terraform providers, Claude Code hooks, and Antigravity hooks) provides:
- **Language freedom:** Plugins can be written in Bash, Python, TypeScript/Bun, Go, Ruby, or Rust.
- **Fault & timeout isolation:** `AsyncEvent` plugins are spawned asynchronously in background tasks (`PluginHost::spawn_event`) inside isolated POSIX process groups (`-pgid` `SIGTERM`/`SIGKILL` on `timeout_secs` + `kill_on_drop`), so slow or hung notification plugins never block the daemon reconcile loop across repositories. Synchronous `PolicyGate` (`pre_land`) plugins enforce `timeout_secs` with `on_error = "warn" | "deny"` (failing closed when `on_error = "deny"`, including on empty or malformed JSON stdout).

### 2.2 JSON v1 Event Envelope (`PluginEventEnvelope`)
Delivered on `stdin` to `cmd` plugins (with `env` overrides applied) or `POST`ed to `webhook_url`:

```json
{
  "schema_version": 1,
  "event": "batch.landed",
  "timestamp": 1765942000,
  "repo": "acme/app",
  "target_branch": "main",
  "priority": "normal",
  "subject": "[locktender:landed] batch #15 -> main c61b85b9 (2 branch(es))",
  "markdown_body": "Locktender landed batch #15 onto `main`...",
  "payload": {
    "batch_id": 15,
    "new_main_sha": "c61b85b9...",
    "branches": ["feature/a", "feature/b"],
    "quarantine_hits": []
  }
}
```

Supported lifecycle events:
- **Async Notification Events (non-blocking background `spawn_event`):** `batch.started`, `batch.landed`, `batch.land_rejected`, `pr.conflict`, `pr.ci_failed` (both also deliver to `pr.rejected` subscribers), `open_pr.auto_updated`, `flaky.quarantined`, `flaky.main_flake`, `flaky.main_flake_resolved`, `config.advice`, `plugin.ping`.
- **Synchronous Policy Gate (`pre_land`, `mode = "policy_gate"`):** Invoked right before `fast_forward_remote`. Reads `{"allow": true|false, "reason": "..."}` from `stdout`. When `allow == false`, `Event::BatchHeldByPolicy` persists the hold in SQLite `QueueState::policy_held_lands` (blocking speculative children from jumping ahead until `pre_land` allows landing or `main` advances).

### 2.3 Hard Vendor-Neutral Boundary (`orca` Strictly Outside Core)
- `Orchestrator` (`crates/locktender-cli/src/engine/`) talks **exclusively** to `PluginHost` (`crates/locktender-forge/src/plugins/host.rs`). Zero Orca/Claude/Codex/Agy runtime code lives inside `crates/*`.
- Reference plugins live in per-plugin directories [`plugins/<name>/`](../../plugins/README.md) (each with its own `README.md`, enforced by `plugins_follow_per_plugin_directory_and_readme_convention`) as typed TypeScript + Bun executables built on the zero-dependency [`sdk/ts/locktender-plugin.ts`](../../sdk/ts/locktender-plugin.ts) SDK:
  - [`plugins/orca/index.ts`](../../plugins/orca/README.md) — delivers events to `orca orchestration send --body-file -` locally or over SSH (`LOCKTENDER_ORCA_SSH_HOST`) with zero shell `eval`.
  - [`plugins/agent-cli/index.ts`](../../plugins/agent-cli/README.md) — dispatches `agy` / `claude` / `codex` follow-ups.
  - [`plugins/conflict-router/index.ts`](../../plugins/conflict-router/README.md) — routes `pr.conflict` between agent auto-rebase hooks and human `@author` notifications.

### 2.4 Three-Tier Plugin DX, Headless Footprint & CLI Tooling
To combine **zero-runtime headless operation** with **ergonomic typed authoring**:
1. **Tier 1 — Zero-Code Declarative Webhooks (`webhook_url` + `headers` + `body_template`):**
   - Pure Rust inside `PluginHost` (**0 subprocesses, 0 extra runtimes**).
   - `webhook_url`, `headers`, and `body_template` expand `${ENV_VAR}` placeholders from `env` or host environment (inside `body_template`, `${ENV_VAR}` is JSON-escaped and expanded strictly on the static template *before* substituting untrusted `{{...}}` fields so PR titles containing `${SECRET}` can never leak env vars).
   - `body_template` substitutes JSON-escaped `{{event}}`, `{{repo}}`, `{{target_branch}}`, `{{priority}}`, `{{subject}}`, `{{markdown_body}}`, `{{timestamp}}`, and `{{payload}}` so Slack, Telegram, Discord, Mattermost, or Linear webhooks need **zero** custom scripts (see copy-paste recipes in [`docs/FAQ_AND_RECIPES.md`](../FAQ_AND_RECIPES.md#911-zero-code-webhook-recipes-slack-telegram-discord-mattermost--linear)).
2. **Tier 2 — Zero-Dependency TypeScript + Bun SDK (`sdk/ts/locktender-plugin.ts`) & Flat `LOCKTENDER_*` Env Vars:**
   - Plugins are **ephemeral, event-driven one-shot processes** (only spawned on discrete queue events, ~15–30 ms startup, `0 MiB` idle RAM / `0%` idle CPU — comparable to or faster than `bash + python3`).
   - During development/spike, `#!/usr/bin/env bun` executes `.ts` directly with full TypeScript types (`runEventPlugin`, `runPolicyGate`).
   - For **ultra-headless nodes without `bun`/`node`/`python` installed**, compile any TS plugin into a standalone native binary via `bun build --compile ./plugins/<name>/index.ts --outfile locktender-plugin-<name>` (or use Tier 1 webhooks / `locktender plugins init --lang sh`, which reads flat `$LOCKTENDER_EVENT`, `$LOCKTENDER_REPO`, `$LOCKTENDER_TARGET_BRANCH`, `$LOCKTENDER_PRIORITY`, `$LOCKTENDER_SUBJECT` env vars without `jq` or `python3`).
3. **Tier 3 — Contract & Startup Tooling (`locktender plugins ...` + `required_env`):**
   - `required_env = ["..."]` on `[[plugins]]` fails fast in `locktender check-config` / daemon startup if a required token/handle is unset.
   - `locktender plugins schema` prints the Draft 2020-12 JSON Schema for `PluginEventEnvelope` and `PolicyGateVerdict`.
   - `locktender plugins init <name> [--lang ts|sh] [--mode event|policy-gate]` scaffolds `plugins/<name>/{index.ts,README.md}` and prints the matching TOML snippet.
   - `locktender plugins test --config <toml> --name <plugin> [--event pr.conflict|batch.landed|pre_land] [--payload file.json]` dry-runs a plugin against realistic fixtures, reporting latency, stdout, and `PolicyGateVerdict` contract validity.

---

## 3. Pluggable CI Engine (`backend = "external_ci"`)

`ExternalCiBackend` (`crates/locktender-runner/src/external_ci.rs`) implements `trait CiBackend` over 3 generic user-provided subprocess hooks (no CI-vendor SDK is linked into Rust; [`plugins/external-ci-jenkins/`](../../plugins/external-ci-jenkins/README.md) provides reference TypeScript + Bun adapters for Jenkins):

```toml
[runner]
backend = "external_ci"

[runner.external]
push_staging_ref = "refs/heads/locktender-ci/slot-{slot}" # optional: pushes assembled batch SHA to `origin`
cleanup_staging_ref = true
poll_interval_secs = 5
start_cmd  = "./plugins/external-ci-jenkins/start.ts"
poll_cmd   = "./plugins/external-ci-jenkins/poll.ts"
cancel_cmd = "./plugins/external-ci-jenkins/cancel.ts"
```

1. **`start_slot`:** Optionally pushes `+<commit_sha>:refs/heads/locktender-ci/slot-<slot>` to `origin`, pipes `SlotRunSpec` JSON to `start_cmd` `stdin` (with `LOCKTENDER_*` env vars), and captures `external_run_id` from the first non-empty `stdout` line.
2. **`poll_slot`:** Runs `poll_cmd` with `LOCKTENDER_EXTERNAL_RUN_ID` and `LOCKTENDER_JUNIT_PATH`:
   - Exit `10` (or `75`): still running (`SlotPollOutcome::Running`).
   - Exit `0`: build passed (`SlotPollOutcome::Finished { passed: true }`).
   - Any other exit code (or wall-clock timeout): build failed (`SlotPollOutcome::Finished { passed: false }`, capturing `stdout`/`stderr` as `log_tail` and ingesting `$LOCKTENDER_JUNIT_PATH` if written).
3. **`cancel_slot`:** Runs `cancel_cmd` with `LOCKTENDER_EXTERNAL_RUN_ID` and deletes the staging ref when `cleanup_staging_ref = true`.

---

## 4. Pluggable Forge Engine (`forge = "external"`)

`ExternalForge` (`crates/locktender-forge/src/external_forge.rs`) implements `trait Forge` for GitLab Self-Hosted, Gitea, Bitbucket Server, or custom internal review systems:

```toml
[repo]
forge = "external"
owner = "corp"
name = "monorepo"
target_branch = "main"
remote_url = "git@gitlab.corp.local:corp/monorepo.git"

[repo.external_forge]
fetch_refspecs    = ["+refs/merge-requests/*/head:refs/remotes/origin/mr/*"]
list_prs_cmd      = "./plugins/external-forge-gitlab/list-mrs.ts"
list_open_prs_cmd = "./plugins/external-forge-gitlab/list-open-mrs.ts" # optional (`[open_prs]` drift watch)
set_status_cmd    = "./plugins/external-forge-gitlab/set-status.ts"
reject_pr_cmd     = "./plugins/external-forge-gitlab/reject-mr.ts"
comment_pr_cmd    = "./plugins/external-forge-gitlab/comment-mr.ts"    # optional (`[open_prs]` conflict note)
finalize_pr_cmd   = "./plugins/external-forge-gitlab/finalize-mr.ts"
```

- `GitEngine::fetch_origin_for_branch` fetches `target_branch` + `fetch_refspecs` into `bare.git` on every sync tick.
- `list_prs_cmd` outputs a JSON array of queued MRs/PRs (accepting either explicit `"priority": "p1"` or `"labels": ["mq:p1"]` classified through `[labels]`).
- `set_status_cmd`, `reject_pr_cmd`, and `finalize_pr_cmd` receive structured JSON payloads on `stdin` (including pre-formatted `markdown_comment` for rejections).

---

## 5. Universal Polyglot Test Language Support (`crates/locktender-flaky/languages/*.toml` & `locktender defang-check`)

1. **Dedicated Self-Contained `locktender-flaky` Crate + Per-Language Declarative TOML Packs (`crates/locktender-flaky/languages/*.toml`):**
   - Test parsing, JUnit XML ingestion, and Run-But-Defang quarantine evaluation live in the standalone synchronous [`crates/locktender-flaky`](../../crates/locktender-flaky/src/lib.rs) crate (`<0.5s` incremental builds, zero network/DB deps).
   - Every built-in language is defined visually inside the crate under [`crates/locktender-flaky/languages/`](../../crates/locktender-flaky/languages/) (`rust.toml`, `go.toml`, `python.toml`, `ruby.toml`, `javascript.toml`, `jvm.toml`, `dotnet.toml`, `php.toml`, `elixir.toml`) — embedded into the `locktender` binary for zero-dependency deploys, **and** dynamically extendable/overridable at runtime via `[flaky] languages_dir = "/etc/locktender/languages"` (see [`plugins/custom-language-zig/`](../../plugins/custom-language-zig/README.md), plus `[flaky] custom_failure_prefixes`) with **zero Rust changes or recompilation**.
   - Operators inspect active packs and test custom `.toml` rules via `locktender languages list` and `locktender languages parse --log <file>`.
2. **`locktender defang-check` CLI Subcommand (Zero-Code Run-But-Defang for Any Language):**
   ```bash
   set +e
   bundle exec rspec --format progress --format RspecJunitFormatter --out "$LOCKTENDER_JUNIT_PATH"
   locktender defang-check --exit-code $? --junit "$LOCKTENDER_JUNIT_PATH"
   ```
   - Exits `0` immediately if `--exit-code == 0`.
   - Parses failed test IDs from `--junit` and/or `--log` (detecting compiler/suite-load aborts as unquarantinable `stage:*` markers), inspects `LOCKTENDER_QUARANTINED_TESTS` using exact ID or explicit trailing `*` prefix matching, enforces the **Strict Fix Rule** against `git diff --name-only $LOCKTENDER_BASE_SHA..HEAD`, prints `⚠ [locktender:quarantine-hit] <test_id>` for audited defang hits, and exits `0` iff 100% of failures are explained by untouched quarantined flakes.

---

## 6. Execution Trust Boundary for `regenerate`, Plugins & Slot Worktrees

1. **Whole-Tree Trust for `strategy = "regenerate"`:** a `regenerate` resolver executes the tree it heals (`npm install`, `go generate`, `build.rs`), so it runs only when every commit in that tree is trusted — the base is landed `target_branch` history (or a speculative parent tip whose PRs are all non-fork, recursively), and no fork PR (`is_fork = true`, including deleted forks / missing `source_project_id`) has been folded into the batch chain before the conflicting PR. After a fork PR enters a chain, the rest of that `AssembleBatch` / `RestitchAndLand` chain only gets in-memory `ours` / `theirs` / `union` resolvers; `[open_prs]` never regenerates fork branches. Unknown provenance fails closed (`ConflictResolveContext::trusted_base` defaults to `false`). `regenerate` uses its own `slots/regen-<slot>` worktree and `locktender_regen_cache_*` volume, never the CI slot's caches that fork code may have written.
2. **Host Mode Is Not a Sandbox:** without `backend = "docker_slots"`, `regenerate` (and `local_slots` CI) run as the daemon's uid. The scrubbed environment (allowlist, fresh empty `HOME`, `GIT_CONFIG_NOSYSTEM=1`, `GIT_CONFIG_GLOBAL=/dev/null`, `GIT_TERMINAL_PROMPT=0`, no `SSH_AUTH_SOCK`, cleared `credential.helper`, unusable `origin` push URL) only prevents *automatic* credential pickup. A same-uid process can still read `/proc/$PPID/environ` (Linux: e.g. `GITHUB_TOKEN`), `~/.ssh`, `~/.git-credentials`, and `bare.git/config` directly. Untrusted contributors require `docker_slots` (only the slot worktree is mounted); fork and public repos are Tier 2 (experimental). `locktender check-config` warns when `regenerate` would run as the daemon's own uid and fails only when `[open_prs] auto_resolve_generated` is enabled; daemon startup and hot reload never reject it.
   `regenerate` only borrows the `regen-<slot>` worktree of a real idle local slot; with none free, `RestitchAndLand` rolls back (`BatchLandErrored`: PRs stay queued, never rejected) and `[open_prs]` defers to a later tick. Regenerate containers are labelled `locktender.slot=regen-<slot>`, so CI orphan reaping (`locktender.slot=<slot>`) never kills them.
   **CI caches follow the same trust notion:** a CI run is trusted only if its whole tested tree is (`SlotRunSpec::trusted`); untrusted runs use a separate cache namespace (parked `preserve_caches`, `git clean -ffdx` on every namespace switch, separate `LOCKTENDER_CACHE_DIR` / docker volume, shared sccache/`CARGO_TARGET_DIR` env dropped), so trusted runs never read artifacts fork CI wrote.
3. **Slot Worktrees Are Untrusted Input:** CI containers and `regenerate` may rewrite anything under `slots/slot-<id>/`, including its `.git` entry (e.g. a planted directory with `core.fsmonitor` / `core.hooksPath`). Host git therefore never discovers the repository through the worktree: every slot command passes the host-owned admin dir `bare.git/worktrees/<name>` as `--git-dir` plus `--work-tree` and `-c core.fsmonitor=false -c core.hooksPath=/dev/null -c protocol.allow=never`, and `<slot>/.git` is restored to its exact `gitdir:` pointer before reuse. `bare.git` must never be mounted into a container (`[runner.docker] extra_args`).
