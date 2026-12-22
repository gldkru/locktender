//! Command-line definitions: the clap parser, its subcommands, and their value enums.

use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use locktender_core::Priority;

/// `enqueue --head`: an abbreviated SHA could not be compared with the branch head.
fn parse_full_sha(raw: &str) -> Result<locktender_core::CommitSha, String> {
    if raw.len() == 40 && raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        Ok(locktender_core::CommitSha(raw.to_owned()))
    } else {
        Err("expected a full 40-character lowercase commit SHA".into())
    }
}

#[derive(Debug, Parser)]
#[command(
    version = crate::upgrade::build_version(),
    about = "Locktender: self-hosted merge queue and warm-slot test runner for parallel coding agents"
)]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Commands {
    /// Validate configuration file and print active slot, resource, and monorepo scope parameters.
    CheckConfig {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
    },
    /// Dry-run monorepo `[scopes.<name>]` routing for a comma-separated list of changed file paths (`RFC 0007`).
    ExplainScope {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        /// Comma-separated relative file paths (e.g. `apps/web/a.tsx,e2e/login.spec.ts`).
        #[arg(long)]
        files: String,
    },
    /// Run the merge queue reconcile daemon and warm-slot orchestrator.
    Daemon {
        #[arg(short, long)]
        config: PathBuf,
        /// Optional GitHub API base override (for GitHub Enterprise or testing).
        #[arg(long, default_value = "https://api.github.com")]
        github_api_base: String,
    },
    /// Execute one slot run for the daemon that started this process.
    #[cfg(unix)]
    #[command(hide = true)]
    SlotSupervisor { runs_dir: PathBuf },
    /// Enqueue or reprioritize a branch (`--branch`, for `forge = "git"`) or PR (`--pr`, for `forge = "github"`/`"gitlab"`).
    Enqueue {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        branch: Option<String>,
        #[arg(long)]
        pr: Option<u64>,
        /// Land only this commit (full SHA, with `--branch`): if the branch points elsewhere
        /// before it lands, the ticket is rejected with `head_moved`.
        #[arg(long, value_parser = parse_full_sha, conflicts_with = "pr")]
        head: Option<locktender_core::CommitSha>,
        #[arg(long, value_enum, default_value_t = CliPriority::P2)]
        priority: CliPriority,
        /// Optional branch author handle/email for human vs. agent conflict routing (`pr.conflict`).
        #[arg(long)]
        author: Option<String>,
    },
    /// Withdraw a branch ticket from the `forge = "git"` queue.
    Dequeue {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        branch: String,
    },
    /// Show live queue order, active warm slots, branch tickets, and CI savings counters.
    Status {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Live ANSI terminal dashboard across single-repo or multi-repo broker deployments.
    Top {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        #[arg(long, default_value_t = 1000)]
        interval_ms: u64,
        /// Print one dashboard frame and exit immediately.
        #[arg(long, default_value_t = false)]
        once: bool,
    },
    /// Inspect audited flaky tests, quarantine chronic flakes, or graduate fixed tests (`RFC 0005`).
    Flaky {
        #[command(subcommand)]
        action: FlakyCommands,
    },
    /// Universal Run-But-Defang exit-code wrapper for any test language (`RFC 0008` Section 5.2).
    DefangCheck {
        /// Exit code of the preceding test runner command (`$?`).
        #[arg(long, allow_hyphen_values = true)]
        exit_code: i32,
        /// Optional JUnit XML report path (defaults to `$LOCKTENDER_JUNIT_PATH` when set).
        #[arg(long)]
        junit: Option<PathBuf>,
        /// Optional captured stdout/stderr log file path.
        #[arg(long)]
        log: Option<PathBuf>,
        /// Optional base SHA override for Strict Fix Rule diffing (defaults to `$LOCKTENDER_BASE_SHA`).
        #[arg(long)]
        base_sha: Option<String>,
        /// Optional `locktender.toml` path to load `[flaky] custom_failure_prefixes`.
        #[arg(short, long)]
        config: Option<PathBuf>,
        /// Project of a host `--config` (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
    },
    /// Inspect or ping configured `[[plugins]]` (`RFC 0008`).
    Plugins {
        #[command(subcommand)]
        action: PluginCommands,
    },
    /// List supported test language packs (`crates/locktender-flaky/languages/*.toml` + custom `languages_dir`) or dry-run log parsing.
    Languages {
        #[command(subcommand)]
        action: LanguageCommands,
    },
    /// Inspect empirical telemetry recommendations for `[runner.resources]` and optionally emit `config.advice` to plugins.
    Advise {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        #[arg(long, default_value_t = false)]
        json: bool,
        #[arg(long, default_value_t = false)]
        notify_plugins: bool,
    },
    /// Run a local bare-git battle simulation with N virtual agents, conflicts, flakes, and P0 preemption.
    Sim {
        #[arg(long, default_value_t = 40)]
        prs: usize,
        #[arg(long, default_value_t = 6)]
        batch_size: usize,
        #[arg(long, default_value_t = 40)]
        slot_ms: u64,
        #[arg(long, default_value_t = 2)]
        p0_count: usize,
        #[arg(long, default_value_t = 18)]
        broken_every: usize,
        #[arg(long, default_value_t = 13)]
        conflict_every: usize,
        #[arg(long, default_value_t = false)]
        no_flaky: bool,
        /// Run the polyglot Disjoint Path Queues monorepo demo (`web` + `go_api` + `py_worker` + `shared/`, `RFC 0007`).
        #[arg(long, default_value_t = false)]
        scopes: bool,
        /// Inject an infra outage (burst of runner start failures) and a repo-wide content-looking
        /// remote refusal (broken `pre-receive` "secret scanner" hook) mid-run; asserts neither
        /// rejects, parks, or strands any PR.
        #[arg(long, default_value_t = false)]
        infra_faults: bool,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum FlakyCommands {
    /// List observed, quarantined, and recently resolved flaky tests.
    List {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Quarantine a flaky test pattern for `--ttl-hours` (defanged on unrelated batches, strict on edits).
    Quarantine {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        test: String,
        #[arg(long)]
        ttl_hours: Option<u64>,
        #[arg(long, default_value = "manual quarantine")]
        reason: String,
        #[arg(long, default_value_t = false)]
        notify_plugins: bool,
    },
    /// Graduate / unquarantine a flaky test once its fix lands on `main`.
    Resolve {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        test: String,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum PluginInitLang {
    /// Executable TypeScript + Bun plugin using `sdk/ts/locktender-plugin.ts` (zero npm deps; compilable via `bun build --compile`).
    Ts,
    /// Zero-runtime POSIX shell plugin using flat `$LOCKTENDER_*` environment variables.
    Sh,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum PluginInitMode {
    Event,
    PolicyGate,
}

#[derive(Debug, Subcommand)]
pub(crate) enum PluginCommands {
    /// List active `[[plugins]]` and their subscribed events.
    List {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
    },
    /// Emit a test `plugin.ping` event envelope to all subscribed async plugins.
    Ping {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        #[arg(long, default_value = "[locktender:ping] Locktender plugin bus online")]
        subject: String,
        #[arg(long, default_value = "Locktender plugin bus health check succeeded.")]
        body: String,
    },
    /// Print the JSON Schema (Draft 2020-12) for `PluginEventEnvelope` and `PolicyGateVerdict`.
    Schema,
    /// Dry-run a configured plugin against a realistic event fixture or custom JSON payload file.
    Test {
        #[arg(short, long, default_value = "locktender.example.toml")]
        config: PathBuf,
        /// Project of a host config (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        /// Configured `[[plugins]] name` to invoke.
        #[arg(long)]
        name: String,
        /// Event fixture name (e.g. `batch.landed`, `pr.conflict`, `pre_land`, `flaky.main_flake`, `plugin.ping`).
        #[arg(long, default_value = "plugin.ping")]
        event: String,
        /// Optional custom `PluginEventEnvelope` JSON file path (overrides `--event` fixture).
        #[arg(long)]
        payload: Option<PathBuf>,
        /// Emit machine-readable JSON report.
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Scaffold a new executable plugin starter (TypeScript + Bun by default) and print its `[[plugins]]` TOML snippet.
    Init {
        /// Plugin identifier (e.g. `deploy-freeze`, `linear-sync`).
        name: String,
        /// Starter language (`ts` uses TypeScript + Bun SDK; `sh` uses zero-runtime POSIX shell).
        #[arg(long, value_enum, default_value_t = PluginInitLang::Ts)]
        lang: PluginInitLang,
        /// Plugin mode (`event` for async notifications, `policy-gate` for synchronous `pre_land` gates).
        #[arg(long, value_enum, default_value_t = PluginInitMode::Event)]
        mode: PluginInitMode,
        /// Directory where the generated plugin file will be placed.
        #[arg(long, default_value = "plugins")]
        dir: PathBuf,
        /// Overwrite existing plugin file if present.
        #[arg(long, default_value_t = false)]
        force: bool,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum LanguageCommands {
    /// List all loaded test language packs (built-in `crates/locktender-flaky/languages/*.toml` + custom `languages_dir`).
    List {
        #[arg(short, long)]
        config: Option<PathBuf>,
        /// Project of a host `--config` (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Dry-run test failure extraction against a log file (and optional JUnit XML) to verify custom `<lang>.toml` rules.
    Parse {
        #[arg(long)]
        log: PathBuf,
        #[arg(long)]
        junit: Option<PathBuf>,
        #[arg(short, long)]
        config: Option<PathBuf>,
        /// Project of a host `--config` (`owner/name`); optional when the host runs one project.
        #[arg(long)]
        repo: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum CliPriority {
    P0,
    Fast,
    P1,
    P2,
    P3,
}

impl From<CliPriority> for Priority {
    fn from(value: CliPriority) -> Self {
        match value {
            CliPriority::P0 => Self::P0,
            CliPriority::Fast => Self::FastTrack,
            CliPriority::P1 => Self::P1,
            CliPriority::P2 => Self::P2,
            CliPriority::P3 => Self::P3,
        }
    }
}
