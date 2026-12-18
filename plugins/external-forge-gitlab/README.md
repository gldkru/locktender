# Locktender External Forge Plugin: `external-forge-gitlab`

Reference TypeScript + Bun hook scripts for integrating **GitLab Self-Hosted / GitLab CE** through Locktender's `forge = "external"` adapter (`RFC 0008` Section 4). (For most setups, native `forge = "gitlab"` is also available out of the box.)

## Scripts (`#!/usr/bin/env bun`, zero external packages)

- `list-mrs.ts` — paginated open non-draft MR lister targeting `$LOCKTENDER_TARGET_BRANCH` (fail-closed `is_fork` when `source_project_id` is missing or differs).
- `list-open-mrs.ts` — paginated open-MR lister for `[open_prs]` drift watch (sets `source_branch = null` for cross-project forks so Locktender stays strictly read-only on untrusted fork code).
- `set-status.ts` — posts `locktender/gate` commit statuses to GitLab.
- `reject-mr.ts` — removes queue labels, applies `mq:rejected`, and posts a Markdown failure/conflict note.
- `comment-mr.ts` — posts deduplicated `[open_prs]` conflict advisory notes.
- `finalize-mr.ts` — marks MRs closed with a landed note when linear `squash` or `rebase` strategies are used.

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `GITLAB_API_URL` | Yes | GitLab REST API v4 base URL (e.g. `https://gitlab.corp.local/api/v4`) |
| `GITLAB_PROJECT_ID` | Yes | Numeric project ID or `group/project` path |
| `GITLAB_TOKEN` | Yes | Personal/Project access token with `api` scope |

## Configuration (`locktender.toml`)

```toml
[repo]
forge = "external"
target_branch = "main"

[repo.external_forge]
fetch_refspecs    = ["+refs/merge-requests/*/head:refs/remotes/origin/mr/*"]
list_prs_cmd      = "./plugins/external-forge-gitlab/list-mrs.ts"
list_open_prs_cmd = "./plugins/external-forge-gitlab/list-open-mrs.ts"
set_status_cmd    = "./plugins/external-forge-gitlab/set-status.ts"
reject_pr_cmd     = "./plugins/external-forge-gitlab/reject-mr.ts"
comment_pr_cmd    = "./plugins/external-forge-gitlab/comment-mr.ts"
finalize_pr_cmd   = "./plugins/external-forge-gitlab/finalize-mr.ts"
```
