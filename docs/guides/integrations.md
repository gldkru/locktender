# Integrating with your stack

> **Experimental (Tier 2).** Plugins, inbound webhooks, `backend = "external_ci"`, `forge = "external"` and custom language packs work but are less battle-tested than the Tier 1 core (private repo, `local_slots`, `forge = "git"`/GitHub/GitLab without forks). Interfaces may change while Locktender is alpha. See [Support Tiers](../FAQ_AND_RECIPES.md#0-support-tiers--accepted-risks).

## Who this is for

You already run Locktender (see [solo](solo.md), [forge](forge.md) or [CI server](ci-server.md)) and want it to talk to the rest of your tooling: tell agents or chat when a branch is rejected, route merge conflicts to the right owner, block landing during a deploy freeze, run tests on an existing Jenkins farm, use a forge without native support, or parse failures from a test framework Locktender doesn't know.

## What you get

- An event bus (`[[plugins]]`): executable plugins get a JSON envelope on stdin; zero-code plugins POST a templated body to a URL.
- Synchronous `pre_land` policy gates that can hold a verified batch without re-running CI.
- Inbound forge webhooks (`[webhooks]`) that wake the queue immediately instead of waiting for polling.
- Pluggable CI (`backend = "external_ci"`) and forge (`forge = "external"`) via command hooks.
- Custom test-failure language packs and a universal quarantine exit-code wrapper (`locktender defang-check`).

Design: [RFC 0008](../rfc/0008-plugin-and-extension-architecture.md).

## Setup

1. **Add plugins to your config.** Fragment: append these blocks to an existing valid `locktender.toml` (the combination was checked with `check-config`):

   ```toml
   [webhooks]
   enabled = true
   bind = "0.0.0.0:9876"
   secret_env = "LOCKTENDER_WEBHOOK_SECRET"
   debounce_ms = 1500

   # Zero-code webhook: no subprocess, no runtime.
   [[plugins]]
   name = "team-webhook"
   events = ["pr.conflict", "batch.land_rejected", "flaky.main_flake"]
   webhook_url = "${CHAT_WEBHOOK_URL}"
   body_template = '{"text":"{{subject}}\n\n{{markdown_body}}"}'
   required_env = ["CHAT_WEBHOOK_URL"]

   # Executable plugin: agent branches get an auto-rebase, humans get a chat ping.
   [[plugins]]
   name = "conflict-router"
   events = ["pr.conflict"]
   cmd = "./plugins/conflict-router/index.ts"
   env = { LOCKTENDER_AGENT_PATTERNS = "agent/*,claude*,codex*", LOCKTENDER_AGENT_CONFLICT_CMD = "./plugins/agent-cli/index.ts", LOCKTENDER_HUMAN_WEBHOOK_URL = "https://hooks.slack.com/services/T00/B00/XXX" }

   # Policy gate: runs before each verified batch lands.
   [[plugins]]
   name = "deploy-freeze"
   mode = "policy_gate"
   events = ["pre_land"]
   cmd = "./plugins/deploy-freeze/index.ts"
   on_error = "deny"
   ```

   Executable plugins written in TypeScript use [`sdk/ts/locktender-plugin.ts`](../../sdk/ts/locktender-plugin.ts) and need [Bun](https://bun.sh) on the host (or compile them with `bun build --compile`). Optional keys: `timeout_secs` (default 10), `on_error` (`"warn"` for events, `"deny"` recommended for gates), `env`, `headers` (webhooks).

2. **Validate.** `check-config` refuses to pass while a `required_env` variable is missing, so run it in the same environment as the daemon:

   ```bash
   export CHAT_WEBHOOK_URL=https://hooks.slack.com/services/... LOCKTENDER_WEBHOOK_SECRET=...
   locktender check-config --config locktender.toml
   locktender plugins list --config locktender.toml
   ```

3. **Dry-run each plugin** against a realistic fixture before it sees real traffic:

   ```bash
   locktender plugins test --config locktender.toml --name conflict-router --event pr.conflict
   locktender plugins test --config locktender.toml --name deploy-freeze --event pre_land
   locktender plugins ping --config locktender.toml      # send plugin.ping to all async plugins
   locktender plugins schema                             # JSON Schema for the envelope and gate verdict
   ```

4. **Point your forge at the webhook listener** (if `[webhooks] enabled`): GitHub `POST http://<host>:9876/webhooks/github` with the secret (verified as `X-Hub-Signature-256` HMAC-SHA256), GitLab `POST http://<host>:9876/webhooks/gitlab` with the secret as `X-Gitlab-Token`. `/healthz` answers health checks. A non-loopback `bind` requires `secret_env` unless you set `allow_unsigned = true`. Details: [FAQ 10.2](../FAQ_AND_RECIPES.md#102-native-gitlab-rest-api-v4-forge--gitlab--10-ms-webhooks-webhooks).

## Plugin bus

### Events

| Event | When |
|---|---|
| `batch.started` | A batch starts in a slot |
| `batch.landed` | A batch merged to the target branch |
| `batch.land_rejected` | The remote refused the landing push (e.g. branch protection) |
| `pr.conflict` | A PR/branch was rejected for a merge conflict (includes `author`) |
| `pr.ci_failed` | A PR/branch was rejected because bisection isolated it as the CI failure |
| `pr.rejected` | Alias subscription for both rejection events above |
| `open_pr.auto_updated` | `[open_prs]` regenerated and pushed an open PR branch |
| `flaky.quarantined` | A test entered quarantine |
| `flaky.main_flake` / `flaky.main_flake_resolved` | A test fails across unrelated batches (trunk defect) / recovered |
| `config.advice` | `locktender advise --notify-plugins` produced recommendations |
| `pre_land` | Synchronous policy gate before landing |
| `plugin.ping` | Test event from `locktender plugins ping` |

The authoritative list and payload types live in [`sdk/ts/locktender-plugin.ts`](../../sdk/ts/locktender-plugin.ts); envelope format in [RFC 0008 §2.2](../rfc/0008-plugin-and-extension-architecture.md#22-json-v1-event-envelope-plugineventenvelope). Executable plugins also get flat `LOCKTENDER_*` environment variables, so a POSIX shell plugin needs no JSON parser.

### Writing your own

```bash
locktender plugins init linear-sync                         # TypeScript + Bun starter in plugins/, prints its [[plugins]] snippet
locktender plugins init deploy-freeze --mode policy-gate    # pre_land gate starter
locktender plugins init notify --lang sh                    # zero-runtime shell starter
locktender plugins test --config locktender.toml --name linear-sync --event batch.landed
locktender plugins test --config locktender.toml --name linear-sync --payload ./my-event.json --json
```

### Zero-code webhook plugins

Set `webhook_url` and `body_template` instead of `cmd`. `${VAR}` expands from the environment; `{{subject}}`, `{{markdown_body}}` and other envelope fields are substituted JSON-safely; `headers` adds auth. Ready recipes for Slack, Telegram, Discord, Mattermost and Linear: [FAQ 9.1.1](../FAQ_AND_RECIPES.md#911-zero-code-webhook-recipes-slack-telegram-discord-mattermost--linear).

### `pre_land` policy gates

A `mode = "policy_gate"` plugin subscribed to `pre_land` runs after a batch passed CI and before it lands. It prints `{"allow": true}` or `{"allow": false, "reason": "..."}` on stdout. A denied batch is held with its verified result (the gate commit status shows `pending` with the reason) and the gate is re-asked on later reconcile loops; once it allows, the batch lands without re-running CI. Use `on_error = "deny"` so a crashing or timed-out gate fails closed. Example: [FAQ 9.1](../FAQ_AND_RECIPES.md#91-event-bus--policy-gate-plugins-plugins-orca-agy-claude-code-codex-webhooks).

### Routing conflicts to humans or agents

Conflicts are detected before CI runs. With GitHub/GitLab the PR gets `mq:rejected` and a comment listing the conflicting files. On the bus, `pr.conflict` carries the `author` (GitHub login, GitLab username, `git log` email, or `locktender enqueue --author` with `forge = "git"`). The [conflict-router](../../plugins/conflict-router/README.md) plugin matches branch/author against `LOCKTENDER_AGENT_PATTERNS`: agents are woken to rebase and re-enqueue; humans get an `@author` chat message and their branch is never touched. See [FAQ 10.1](../FAQ_AND_RECIPES.md#101-who-resolves-merge-conflicts-mixed-human--agent-teams). Lockfile and generated-file conflicts can be healed automatically with `[[queue.conflict_resolvers]]` ([FAQ 10.4](../FAQ_AND_RECIPES.md#104-auto-healing-generated--lockfile-conflicts-queueconflict_resolvers)).

### Shipped plugins

See [`plugins/README.md`](../../plugins/README.md).

- [agent-cli](../../plugins/agent-cli/README.md): runs a `claude`, `codex` or `agy` prompt when a branch is rejected or a test is quarantined.
- [conflict-router](../../plugins/conflict-router/README.md): splits `pr.conflict` between agent auto-rebase and human notifications.
- [custom-language-zig](../../plugins/custom-language-zig/README.md): example declarative language pack for `[flaky] languages_dir`.
- [external-ci-jenkins](../../plugins/external-ci-jenkins/README.md): start/poll/cancel hooks for `backend = "external_ci"` on Jenkins.
- [external-forge-gitlab](../../plugins/external-forge-gitlab/README.md): reference `forge = "external"` hooks over the GitLab REST API.
- [orca](../../plugins/orca/README.md): delivers queue events to Orca coordinators.

## External CI: `backend = "external_ci"`

Locktender still assembles batches, orders the queue, bisects and lands; it pushes each batch to a staging ref and delegates the build to three commands. Fragment (replaces your `[runner]` section):

```toml
[runner]
backend = "external_ci"
batch_slots = [0, 1]          # concurrent pipeline lanes
full_cmd = "./scripts/ci.sh"
fast_cmd = "./scripts/ci.sh"
timeout_mins = 60
preserve_caches = []

[runner.external]
push_staging_ref    = "refs/heads/locktender-ci/slot-{slot}"
cleanup_staging_ref = true
poll_interval_secs  = 15
start_cmd  = "./plugins/external-ci-jenkins/start.ts"   # prints the build URL on line 1
poll_cmd   = "./plugins/external-ci-jenkins/poll.ts"    # exit 0 = pass, 10 = running, other = fail
cancel_cmd = "./plugins/external-ci-jenkins/cancel.ts"
env = { JENKINS_URL = "https://jenkins.corp.local", JENKINS_JOB = "monorepo-gate" }
```

Hooks get `LOCKTENDER_STAGING_REF` and `LOCKTENDER_EXTERNAL_RUN_ID` besides the usual slot variables. See [FAQ 9.3](../FAQ_AND_RECIPES.md#93-plugging-into-jenkins-teamcity-buildkite-or-gitlab-ci-backend--external_ci) and the [Jenkins plugin README](../../plugins/external-ci-jenkins/README.md).

## External forge: `forge = "external"`

For Gitea, Bitbucket or a GitLab you'd rather drive with your own scripts, replace the forge API with JSON-over-stdio commands. Fragment (inside `[repo]`):

```toml
[repo.external_forge]
fetch_refspecs  = ["+refs/merge-requests/*/head:refs/remotes/origin/mr/*"]
list_prs_cmd    = "./plugins/external-forge-gitlab/list-mrs.ts"
set_status_cmd  = "./plugins/external-forge-gitlab/set-status.ts"
reject_pr_cmd   = "./plugins/external-forge-gitlab/reject-mr.ts"
finalize_pr_cmd = "./plugins/external-forge-gitlab/finalize-mr.ts"
env = { GITLAB_API_URL = "https://gitlab.corp.local/api/v4", GITLAB_PROJECT_ID = "42" }
```

For GitLab specifically, native `forge = "gitlab"` is simpler and Tier 1. See [FAQ 9.4](../FAQ_AND_RECIPES.md#94-plugging-into-gitlab-self-hosted-gitea-or-bitbucket-forge--external) and [RFC 0008 §4](../rfc/0008-plugin-and-extension-architecture.md#4-pluggable-forge-engine-forge--external).

## Custom test languages and `defang-check`

JUnit XML at `$LOCKTENDER_JUNIT_PATH` works for any language. For log-only runners, Locktender ships stdout packs (Rust, Go, Python, Ruby, JavaScript, JVM, .NET, PHP, Elixir); add your own without recompiling by dropping a `<lang>.toml` into `[flaky] languages_dir` (model: [`zig.toml`](../../plugins/custom-language-zig/zig.toml)) and checking it:

```bash
locktender languages list --config locktender.toml
locktender languages parse --config locktender.toml --log /tmp/sample-ci.log
```

To apply quarantine in any test runner, pass its exit code through `defang-check`. It exits 0 if the run passed or every failure is an active quarantined test the PR didn't touch:

```bash
bundle exec rspec --format RspecJunitFormatter --out "$LOCKTENDER_JUNIT_PATH"
locktender defang-check --exit-code $? --junit "$LOCKTENDER_JUNIT_PATH"
```

See [FAQ 9.2](../FAQ_AND_RECIPES.md#92-adding-any-test-language-crateslocktender-flakylanguagestoml-locktender-languages--1-line-locktender-defang-check).

## Day to day

- Enqueue, status and `top` work as in the other guides; plugins don't change them. `locktender plugins list` shows what is subscribed to what.
- When something is rejected, the subscribed plugins fire: `pr.conflict` / `pr.ci_failed` for branches, `batch.land_rejected` when the remote refuses the push. Batches held by a `pre_land` gate show a pending gate status with the gate's reason. The reason is also in `locktender status` (recent tickets) and on the PR for forges.
- A plugin failing with `on_error = "warn"` is logged in the daemon journal and does not affect the queue. Reproduce it with `locktender plugins test --name <plugin> --event <event>`.
- After changing a plugin or hook config, run `check-config` and restart the daemon.

## Limits and gotchas

- Plugins, hooks, conflict resolvers and slot commands run with the daemon user's permissions. Only configure code you trust; see [RFC 0008 §6](../rfc/0008-plugin-and-extension-architecture.md#6-execution-trust-boundary-for-regenerate-plugins--slot-worktrees). Forks and public repos are Tier 2.
- `required_env` is checked by `check-config`; a missing variable makes it fail.
- Async plugins have a timeout (`timeout_secs`, default 10). Keep them fast; hand long work off to a background process.
- A `pre_land` gate sits on the landing path of every batch: a slow gate slows the queue, and `on_error = "deny"` with a broken gate stops landing entirely.
- Exposing `[webhooks]` on a public interface without `secret_env` is refused unless you opt in with `allow_unsigned = true`; don't.
- TypeScript plugins need Bun on the host unless compiled.

## Next steps

- [RFC 0008: plugin and extension architecture](../rfc/0008-plugin-and-extension-architecture.md)
- [FAQ sections 9–10](../FAQ_AND_RECIPES.md#9-universal-plugins-new-test-languages-jenkins-ci--external-forges-rfc-0008): recipes for plugins, webhooks, Jenkins, external forges, multi-repo.
- [Operations Guide](../OPERATIONS.md)
- [`locktender.example.toml`](../../locktender.example.toml): every option, commented.
- Other guides: [Solo developer](solo.md), [Forge (GitHub/GitLab)](forge.md), [CI server](ci-server.md).
