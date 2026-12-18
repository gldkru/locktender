//! Compile-time embedded copies of `crates/locktender-flaky/languages/*.toml` so single-binary `locktender`
//! deployments work out-of-the-box with zero external files while keeping `locktender-flaky` 100%
//! self-contained within its own crate root.

pub const BUILTIN_LANGUAGE_TOMLS: &[(&str, &str)] = &[
    (
        "crates/locktender-flaky/languages/rust.toml",
        include_str!("../languages/rust.toml"),
    ),
    (
        "crates/locktender-flaky/languages/go.toml",
        include_str!("../languages/go.toml"),
    ),
    (
        "crates/locktender-flaky/languages/python.toml",
        include_str!("../languages/python.toml"),
    ),
    (
        "crates/locktender-flaky/languages/ruby.toml",
        include_str!("../languages/ruby.toml"),
    ),
    (
        "crates/locktender-flaky/languages/javascript.toml",
        include_str!("../languages/javascript.toml"),
    ),
    (
        "crates/locktender-flaky/languages/jvm.toml",
        include_str!("../languages/jvm.toml"),
    ),
    (
        "crates/locktender-flaky/languages/dotnet.toml",
        include_str!("../languages/dotnet.toml"),
    ),
    (
        "crates/locktender-flaky/languages/php.toml",
        include_str!("../languages/php.toml"),
    ),
    (
        "crates/locktender-flaky/languages/elixir.toml",
        include_str!("../languages/elixir.toml"),
    ),
];
