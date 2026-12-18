# Locktender Plugin: `agent-cli`

Dispatches Locktender lifecycle notifications (`pr.rejected`, `pr.conflict`, `flaky.quarantined`) directly into standalone coding-agent CLIs (`claude`, `codex`, or `agy`).

## Entrypoint & Runtime

- **File:** `plugins/agent-cli/index.ts` (uses [`sdk/ts/locktender-plugin.ts`](../../sdk/ts/locktender-plugin.ts))
- **Runtime:** Bun (`#!/usr/bin/env bun`), compilable via `bun build --compile`

## Environment Variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `LOCKTENDER_AGENT_DRIVER` | No | `log_only` | Target CLI driver: `claude`, `codex`, `agy`, or `log_only` |
| `LOCKTENDER_AGENT_WORKDIR` | No | `.` | Working directory where the agent CLI will be invoked |

## Configuration (`locktender.toml`)

```toml
[[plugins]]
name = "agent-cli"
events = ["pr.rejected", "flaky.quarantined"]
cmd = "./plugins/agent-cli/index.ts"
timeout_secs = 30
on_error = "warn"
env = { LOCKTENDER_AGENT_DRIVER = "claude", LOCKTENDER_AGENT_WORKDIR = "/srv/worktrees/autofix" }
```

## Local Dry-Run Test

```bash
locktender plugins test --config locktender.toml --name agent-cli --event flaky.quarantined
```
