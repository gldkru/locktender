# Locktender Plugin: `orca`

Event-driven `[[plugins]]` adapter that delivers Locktender lifecycle alerts to an Orca coordinator run or terminal via `orca orchestration send --body-file -` (either locally or over SSH when `locktender` runs on a dedicated CI server).

## Entrypoint & Runtime

- **File:** `plugins/orca/index.ts` (uses [`sdk/ts/locktender-plugin.ts`](../../sdk/ts/locktender-plugin.ts))
- **Runtime:** Bun (`#!/usr/bin/env bun`), ephemeral one-shot process (`0 MiB` idle)
- **Optional zero-runtime binary:**
  ```bash
  bun build --compile plugins/orca/index.ts --outfile /usr/local/bin/locktender-plugin-orca
  ```

## Environment Variables

| Variable | Required | Default | Description |
|---|---|---|---|
| `LOCKTENDER_ORCA_TO` | Yes | — | Target Orca handle (e.g. `run:run_00108690816d` or `term_...`) |
| `LOCKTENDER_ORCA_FROM` | No | `term_locktender_ci` | Sender handle used by headless `systemd` daemons |
| `LOCKTENDER_ORCA_BIN` | No | `orca` | Path to `orca` CLI binary on local host or SSH target |
| `LOCKTENDER_ORCA_SSH_HOST` | No | `""` | Optional SSH host alias (e.g. `build-host`) for remote delivery |
| `LOCKTENDER_ORCA_MSG_TYPE` | No | `question` | Orca message type (`question` wakes sleeping coordinators) |

## Configuration (`locktender.toml`)

```toml
[[plugins]]
name = "orca"
events = [
  "batch.landed",
  "batch.land_rejected",
  "pr.rejected",
  "flaky.quarantined",
  "flaky.main_flake",
  "flaky.main_flake_resolved",
  "config.advice",
  "plugin.ping",
]
cmd = "./plugins/orca/index.ts"
required_env = ["LOCKTENDER_ORCA_TO"]
timeout_secs = 10
on_error = "warn"
env = { LOCKTENDER_ORCA_TO = "run:run_example", LOCKTENDER_ORCA_FROM = "term_locktender_ci" }
```

## Local Dry-Run Test

```bash
locktender plugins test --config locktender.toml --name orca --event batch.landed
```
