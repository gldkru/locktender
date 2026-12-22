# Changelog

All notable changes are documented here. The project follows [Semantic Versioning](https://semver.org/); before 1.0, minor versions may break configuration.

## [Unreleased]

## [0.4.0] - 2026-12-22

- **Upgrades without a pause:** with `backend = "local_slots"` a new binary takes over within seconds while tests keep running. Before, the whole daemon waited for the running batches and started nothing new. Docker, SSH and external CI runs are still waited for.
- **Crashes:** a restarted daemon continues local runs that are still alive and uses results of those that finished meanwhile. Under systemd this requires `KillMode=process` ([RFC 0009](docs/rfc/0009-slot-supervisors.md)).
- An upgrade keeps the daemon's pid and environment; a changed `EnvironmentFile=` needs `systemctl restart`.
- A second daemon on the same `root_dir` refuses to run the project.

## [0.3.1] - 2026-12-22

- **Host config:** a new or edited project file whose `root_dir` or slots collide with a running project no longer takes that project offline when its file name sorts first ([#4](https://github.com/gldkru/locktender/issues/4)).

## [0.3.0] - 2026-12-22

Before upgrading: old run logs and telemetry are now deleted by default, see **Retention**.

- **`enqueue --head <sha>`** (`forge = "git"`): land exactly the reviewed commit. If the branch points to another commit before landing, the ticket is rejected with `head_moved: …` instead of merging unreviewed work. `status --json` reports the pin as `expected_head`. Without the option a ticket still follows the branch.
- **Retention:** the daemon now deletes run logs older than 30 days or beyond 20 GB in total, and telemetry rows older than 90 days. Configure with `[storage] log_retention_days`, `max_logs_gb` and `telemetry_retention_days`; `0` keeps everything. Lifetime counters in `status` are unaffected.
- **Clean stop on SIGTERM:** `systemctl stop` cancels running slots like Ctrl-C does. Before, slots started with `enforce_cgroup = true` kept running after the daemon was gone.
- **Hanging remotes:** `git fetch` and `git push` are killed after `[repo] git_timeout_secs` (default 300). A slow fetch or first clone of one project no longer stalls the other projects of the daemon, and an interrupted first clone is started over.
- **`squash` / `rebase` on GitHub and GitLab:** closing a landed PR is retried until it succeeds, also after a daemon restart. Before, one failed API call left the PR open forever.
- **Scopes:** if the diff of a moved target branch cannot be computed, the batch is re-verified instead of landing as unaffected.
- **Flaky detection** reads at most 64 MiB of a run log (its beginning and end) and no longer ignores logs containing invalid UTF-8.
- Release archives carry a build provenance attestation (`gh attestation verify <file> --repo gldkru/locktender`) and are published only after CI passed on the tag.

## [0.2.0] - 2026-12-21

Breaking: multi-repository setups move to a host config.

- **Host config:** a root config without `[repo]` lists project files (or directories of them) in `include_configs` and holds the host-wide `[webhooks]`. It may list no projects at all.
- **Live project set:** adding, removing or editing a project file no longer needs a daemon restart. A removed project drains (its running batch lands) before it is released; a change to `[repo]`, `[storage]` or `[runner]` drains and rebuilds just that project; other projects are not interrupted.
- **Per-project errors:** a broken or colliding project file is reported and skipped, a running project keeps its last valid config, and the daemon keeps running the rest. `check-config` reports every project.
- **CLI:** `enqueue`, `dequeue`, `status`, `flaky`, `plugins`, `advise`, `explain-scope`, `defang-check` and `languages` accept a host config with `--repo <owner/name>`.
- **Removed:** inline `[[repos]]`, and `include_configs` inside a project config. Migration: move the root's `[repo]` config into its own file, then create a host config with `include_configs` listing it and the former includes; move `[webhooks]` to the host config.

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
