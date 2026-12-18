# Roadmap

Locktender is **alpha**. Behavior has been verified in the built-in simulator (`locktender sim`) and in one production monorepo. See [Support tiers](FAQ_AND_RECIPES.md#support-tiers) for what is supported today.

## Supported today (Tier 1)

- Private repository, PRs/branches only from trusted authors or agents (no forks).
- `backend = "local_slots"` with warm slots and optional cgroup v2 limits.
- `forge = "git"`, or GitHub/GitLab without fork PRs.
- Batching, priorities (`P0`–`P3`) with aging, fast-track, bisection, speculative stacking, disjoint path scopes ([RFC 0002](rfc/0002-queue-state-machine.md), [RFC 0007](rfc/0007-disjoint-path-queues.md)).
- Bare-git merge engine with `no_ff` / `squash` / `rebase` strategies and conflict resolvers ([RFC 0003](rfc/0003-git-engine-and-warm-slots.md), [RFC 0006](rfc/0006-polyglot-runners-and-merge-strategies.md)).
- Flaky audit and quarantine ([RFC 0005](rfc/0005-flaky-audit-quarantine-and-orca.md)), resource telemetry and `locktender advise` ([RFC 0004](rfc/0004-resource-scaling-and-live-telemetry.md)).

## Experimental (Tier 2) — hardening planned

- Public repositories and fork PRs (untrusted code, cache namespaces, regenerate trust boundary).
- `docker_slots` runner.
- `remote_slots` (SSH worker fleet).
- `external_ci` backends (e.g. the Jenkins plugin).
- Several `[[repos]]` sharing one forge token (shared rate limiting).
- `[open_prs]` auto-sync with conflict resolvers on hosted forges.

## Planned

- Prebuilt release binaries for more platforms.
- Stabilized plugin SDK ([RFC 0008](rfc/0008-plugin-and-extension-architecture.md)) and config schema.
- Broader production validation across languages and repository sizes.
