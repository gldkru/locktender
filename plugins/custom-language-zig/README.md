# Locktender Language Pack Example: `custom-language-zig`

Example declarative test-failure parser pack for `[flaky] languages_dir` (`RFC 0008` Section 5). Built-in ecosystems (`rust`, `go`, `python`, `ruby`, `javascript`, `jvm`, `dotnet`, `php`, `elixir`) are already embedded in `crates/locktender-flaky/languages/*.toml`; drop additional `<lang>.toml` packs like `zig.toml` into `languages_dir` to add or override languages without recompiling `locktender`.

## Usage

```toml
[flaky]
enabled = true
languages_dir = "./plugins/custom-language-zig"
```

## Verify Locally

```bash
locktender languages list --config locktender.toml
locktender languages parse --config locktender.toml --log zig-test.log
```
