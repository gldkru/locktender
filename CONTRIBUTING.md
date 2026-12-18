# Contributing

Thanks for helping. Locktender is alpha; issues with a reproduction (config excerpt, `locktender status --json`, daemon log lines) are the most valuable contribution.

## Development

```bash
cargo check --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p locktender-cli -- sim            # end-to-end queue simulation
cargo run -p locktender-cli -- sim --scopes   # monorepo scopes demo
```

Tests shell out to `git` and to [Bun](https://bun.sh) (some engine tests run the bundled TypeScript plugins); set `git config --global user.name/user.email` if they are missing. Check a plugin with `bun build --target bun plugins/<name>/<file>.ts --outdir /tmp/out`.

## Ground rules

- **`locktender-core` stays pure:** `step(&mut QueueState, Event, &QueueConfig) -> Vec<Effect>`, no I/O, no clock, no async. New behavior is a new `Event`/`Effect` plus deterministic tests; the fuzz tests in `crates/locktender-core` must keep passing.
- **Keep the build fast:** small typed `serde` structs and thin HTTP/process adapters instead of large SDK or codegen crates.
- **Every slot command runs in its own process group** and is cancelled as a group; do not spawn untracked children.
- **Vendor neutrality:** core crates must not name forges, CI products or agent tools; integrations live in `locktender-forge`, `locktender-runner` and `plugins/`. A test enforces this.
- **Tests for bugs:** a fix comes with a test that fails without it.
- Update `CHANGELOG.md` for user-visible changes and `locktender.example.toml` for new options.

## Pull requests

Keep PRs focused, describe the behavior change and how you verified it. CI runs check, clippy, tests on Linux and macOS, plugin builds and `cargo deny`.

By contributing you agree that your contribution is dual-licensed under MIT OR Apache-2.0, as described in the README.
