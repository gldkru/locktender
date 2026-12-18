# Security Policy

## Reporting a vulnerability

Please do not open a public issue. Use GitHub's private vulnerability reporting: **Security → Report a vulnerability** on [gldkru/locktender](https://github.com/gldkru/locktender/security/advisories/new). You should get a reply within a week. Locktender is alpha and maintained by one person; fixes land on `main` and in the next release, there are no backported branches.

## Threat model

Locktender runs **your repository's code** (test commands, conflict-resolver commands) on the machine where the daemon lives, with the daemon's user, network and filesystem access. Treat it like a CI runner.

**Trusted input (Tier 1, supported).** Every branch or PR comes from people or agents you trust, with no forks. In this setup slot commands run directly on the host (`local_slots`); isolation between slots exists for reliability (process groups, separate worktrees and caches), not as a security boundary.

**Untrusted input (Tier 2, experimental).** Fork PRs or public repositories. Locktender applies these defenses:

- Fork code is never used by `regenerate` conflict resolvers, including when a fork PR shares a batch tree with trusted PRs.
- Trusted and untrusted runs use separate cache namespaces per slot; switching namespaces wipes the worktree, and symlinked caches are never carried across.
- Host-side git commands ignore system and global git config, hooks and fsmonitor, so a planted `.git` or config in a worktree cannot run code as the daemon.
- `docker_slots` gives untrusted runs a per-run log directory, an environment allowlist, and no host credentials.

These reduce risk but **do not make it safe to run hostile code with `local_slots`**: a process running as the daemon's user can still read that user's files and the daemon's environment. For fork PRs use `docker_slots` on an isolated network, a dedicated low-privilege user, and forge tokens scoped to the single repository.

## Secrets

- Forge tokens come from `GITHUB_TOKEN` / `GITLAB_TOKEN`; the webhook secret from the variable named by `[webhooks] secret_env`. Do not put tokens in `locktender.toml`.
- Slot commands inherit the daemon environment in `local_slots` mode. Start the daemon with only the variables your tests need.
- Plugins receive event payloads on stdin and selected environment variables; review third-party plugins like any other code you run.
