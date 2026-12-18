# Locktender External CI Plugin: `external-ci-jenkins`

Reference TypeScript + Bun hook scripts for driving a remote **Jenkins** build server through Locktender's `backend = "external_ci"` engine (`RFC 0008` Section 3).

## Scripts (`#!/usr/bin/env bun`, zero external packages)

- `start.ts` — triggers a parameterized Jenkins job for `$LOCKTENDER_COMMIT_SHA` and prints the run/queue URL to `stdout`.
- `poll.ts` — polls Jenkins job state (`exit 10` while running, `exit 75` on transient network/5xx/timeout errors, `exit 0` on green, `exit 1` on failure); the resolved build URL is cached in `$LOCKTENDER_JUNIT_PATH.jenkins-build-url` so builds outliving the Jenkins queue item keep polling (written atomically via tmp + rename). Response body read errors/timeouts also exit `75`. Prints the console tail (best effort). Queue/build URLs whose origin differs from `JENKINS_URL` are refused with `exit 1` so credentials are never sent elsewhere.
- `cancel.ts` — stops an active Jenkins build (or cancels the still-queued item) when Locktender preempts or cancels a slot.

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `JENKINS_URL` | Yes | Base Jenkins URL (e.g. `https://jenkins.corp.local`) |
| `JENKINS_JOB` | Yes | Parameterized job path/name |
| `JENKINS_USER_TOKEN` | Yes | Basic auth credentials in `user:apitoken` format |

## Configuration (`locktender.toml`)

```toml
[runner]
backend = "external_ci"

[runner.external]
push_staging_ref = "refs/heads/locktender-ci/slot-{slot}"
cleanup_staging_ref = true
poll_interval_secs = 5
start_cmd  = "./plugins/external-ci-jenkins/start.ts"
poll_cmd   = "./plugins/external-ci-jenkins/poll.ts"
cancel_cmd = "./plugins/external-ci-jenkins/cancel.ts"
```
