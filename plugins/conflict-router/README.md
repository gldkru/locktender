# Locktender Plugin: `conflict-router`

Routes `pr.conflict` events cleanly in mixed human + AI-agent teams:
- **Agent branches/authors** (matching `LOCKTENDER_AGENT_PATTERNS`): dispatches an automated rebase/resolution command (`LOCKTENDER_AGENT_CONFLICT_CMD`).
- **Human branches/authors:** **never** touches or force-pushes the human branch; sends a targeted `@author` message with exact conflicting files and local `git merge` commands to `LOCKTENDER_HUMAN_WEBHOOK_URL` and/or `LOCKTENDER_HUMAN_NOTIFY_CMD`.

## Entrypoint & Runtime

- **File:** `plugins/conflict-router/index.ts` (uses [`sdk/ts/locktender-plugin.ts`](../../sdk/ts/locktender-plugin.ts))
- **Runtime:** Bun (`#!/usr/bin/env bun`), compilable via `bun build --compile`

## Environment Variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `LOCKTENDER_AGENT_PATTERNS` | No | `agent/*,bot,*-bot,orca*,claude*,codex*,agy*` | Comma-separated wildcard patterns identifying agent branches/authors |
| `LOCKTENDER_AGENT_CONFLICT_CMD` | No | `""` | Command triggered for agent conflicts (receives full JSON on `stdin` + `LOCKTENDER_PR`, `LOCKTENDER_BRANCH`, `LOCKTENDER_AUTHOR`, `LOCKTENDER_CONFLICT_FILES`) |
| `LOCKTENDER_HUMAN_WEBHOOK_URL` | No | `""` | Incoming chat webhook accepting `{"text": "..."}` |
| `LOCKTENDER_HUMAN_NOTIFY_CMD` | No | `""` | Optional shell hook receiving human notification text on `stdin` |

## Configuration (`locktender.toml`)

```toml
[[plugins]]
name = "conflict-router"
events = ["pr.conflict"]
cmd = "./plugins/conflict-router/index.ts"
timeout_secs = 10
on_error = "warn"
env = {
  LOCKTENDER_AGENT_PATTERNS = "agent/*,bot,*-bot,orca*,claude*,codex*,agy*",
  LOCKTENDER_AGENT_CONFLICT_CMD = "./plugins/agent-cli/index.ts",
  LOCKTENDER_HUMAN_WEBHOOK_URL = "https://hooks.example.test/services/..."
}
```

## Local Dry-Run Test

```bash
locktender plugins test --config locktender.toml --name conflict-router --event pr.conflict
```
