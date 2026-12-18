# Changelog

All notable changes are documented here. The project follows [Semantic Versioning](https://semver.org/); before 1.0, minor versions may break configuration.

## [0.1.0] - Unreleased

First public release.

- Merge queue daemon with `P0..P3`/fast priorities, batching, parallel bisection and true `--no-ff` landing (`squash` and `rebase` also available).
- Warm worktree slots with resource-aware admission, process-group cancellation and trusted/untrusted cache namespaces.
- Flaky-test retry, Run-But-Defang quarantine and main-flake detection; JUnit ingestion and declarative language packs.
- Monorepo path scopes with automatic global escalation.
- Forges: plain git, GitHub, GitLab, external command hooks. Runners: local slots, Docker (experimental), SSH remote slots (experimental), external CI (experimental).
- Plugin bus with TypeScript SDK, `pre_land` policy gates, signed webhooks.
- `locktender top`, `status --json`, `advise`, `sim`.
- In-place daemon upgrades: a new binary is validated, the queue drains, the daemon restarts itself.
