# Locktender Official & Reference Plugins

Every plugin in this directory **MUST** live in its own dedicated subdirectory `plugins/<plugin-name>/` with a `README.md` documenting its purpose, subscribed events, configuration (`[[plugins]]` / `[runner.external]` / `[repo.external_forge]` / `[flaky]`), required environment variables, and local test command.

This convention is enforced automatically by `cargo test --workspace` (`plugins_follow_per_plugin_directory_and_readme_convention`).

## Directory Index

| Directory | Kind | Runtime | Purpose |
|---|---|---|---|
| [`orca/`](orca/README.md) | Event Bus (`[[plugins]]`) | TypeScript + Bun (`sdk/ts/locktender-plugin.ts`) | Deliver queue alerts to Orca coordinators (`orca orchestration send`) locally or over SSH |
| [`conflict-router/`](conflict-router/README.md) | Event Bus (`[[plugins]]`) | TypeScript + Bun (`sdk/ts/locktender-plugin.ts`) | Split `pr.conflict` routing between agent auto-rebase hooks and human `@author` notifications |
| [`agent-cli/`](agent-cli/README.md) | Event Bus (`[[plugins]]`) | TypeScript + Bun (`sdk/ts/locktender-plugin.ts`) | Dispatch `claude`, `codex`, or `agy` CLI prompts on CI rejection or quarantine |
| [`external-ci-jenkins/`](external-ci-jenkins/README.md) | CI Backend (`backend = "external_ci"`) | TypeScript + Bun (`sdk/ts/locktender-plugin.ts`) | Trigger, poll, and cancel external Jenkins builds |
| [`external-forge-gitlab/`](external-forge-gitlab/README.md) | Forge Adapter (`forge = "external"`) | TypeScript + Bun (`sdk/ts/locktender-plugin.ts`) | Reference GitLab REST API v4 hooks for `list`, `open-mr watch`, `status`, `reject`, `comment`, `finalize` |
| [`custom-language-zig/`](custom-language-zig/README.md) | Language Pack (`[flaky] languages_dir`) | Declarative TOML | Example zero-recompile test failure pack for `[flaky] languages_dir` |

## Scaffolding a New Plugin

```bash
locktender plugins init my-plugin                     # creates plugins/my-plugin/{index.ts,README.md}
locktender plugins init deploy-freeze --mode policy-gate
locktender plugins test --config locktender.toml --name my-plugin --event batch.landed
```
