# Changelog

All notable changes are documented here. The project follows [Semantic Versioning](https://semver.org/); before 1.0, minor versions may break configuration.

## [0.1.1] - 2026-12-18

- Linux release binaries are statically linked (musl) for x86_64 and ARM64 and run on any distribution; 0.1.0 Linux binaries required glibc 2.39.
- 0.1.1 is a regular release, so `releases/latest` resolves to it.
- Documentation: persona guides in `docs/guides/` (solo, GitHub/GitLab, CI server, integrations) and a "how it works" animation in the README.

## [0.1.0] - 2026-12-18

First public release.

- Merge queue daemon with `P0..P3`/fast priorities, batching, parallel bisection and true `--no-ff` landing (`squash` and `rebase` also available).
- Warm worktree slots with resource-aware admission, process-group cancellation and trusted/untrusted cache namespaces.
- Flaky-test retry, Run-But-Defang quarantine and main-flake detection; JUnit ingestion and declarative language packs.
- Monorepo path scopes with automatic global escalation.
- Forges: plain git, GitHub, GitLab, external command hooks. Runners: local slots, Docker (experimental), SSH remote slots (experimental), external CI (experimental).
- Plugin bus with TypeScript SDK, `pre_land` policy gates, signed webhooks.
- `locktender top`, `status --json`, `advise`, `sim`.
- In-place daemon upgrades: a new binary is validated, the queue drains, the daemon restarts itself.
