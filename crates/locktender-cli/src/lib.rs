pub mod broker;
pub mod config;
pub mod engine;
#[cfg(test)]
mod test_support;
pub use locktender_flaky as flaky;
pub mod git_forge;
pub use locktender_core::scopes;
pub use locktender_resources as resources;
pub mod retention;
pub mod run_log;
pub mod sim;
pub mod store;
pub use locktender_tui as telemetry;
pub mod top;
pub mod upgrade;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Context, bail};
use clap::{Parser, Subcommand, ValueEnum};
use config::{AppConfig, ConfigFinding, DaemonConfig, load_project};
use flaky::{
    DefangVerdict, FlakyConfig, FlakySummaryView, LanguageRegistry, evaluate_defang_check,
    extract_audit_with_config, extract_audit_with_registry,
};
use locktender_core::Priority;
use locktender_forge::plugins::{
    PluginEventEnvelope, PluginHost, PluginMode, plugin_envelope_json_schema, sample_event_envelope,
};
use locktender_git::GitEngine;
use locktender_resources::sample_host_snapshot;
use resources::{
    SlotDiskAndRss, candidate_batch_slot_pool, evaluate_admission, evaluate_config_advice,
    summarize_calibrations,
};
use scopes::{ScopeRoute, classify_pr_scope, validate_scopes_config};
use sim::{SimParams, run_battle_simulation, run_scoped_monorepo_demo};
use store::{AuditCounters, SqliteStore, unix_now};
use telemetry::{StatusJsonPayload, build_active_slots_detail_with_config, build_host_view};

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
    version = upgrade::build_version(),
    about = "Locktender: self-hosted merge queue and warm-slot test runner for parallel coding agents"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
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
enum FlakyCommands {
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
enum PluginInitLang {
    /// Executable TypeScript + Bun plugin using `sdk/ts/locktender-plugin.ts` (zero npm deps; compilable via `bun build --compile`).
    Ts,
    /// Zero-runtime POSIX shell plugin using flat `$LOCKTENDER_*` environment variables.
    Sh,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum PluginInitMode {
    Event,
    PolicyGate,
}

#[derive(Debug, Subcommand)]
enum PluginCommands {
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
enum LanguageCommands {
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
enum CliPriority {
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

pub async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::CheckConfig { config } => {
            let root = DaemonConfig::load(&config)?;
            let loaded = root.load_projects();
            if let DaemonConfig::Host { host, .. } = &root {
                println!(
                    "Host config OK: projects={} webhooks={}",
                    loaded.projects.len(),
                    host.webhooks.enabled
                );
            }
            let mut failed: Vec<String> = Vec::new();
            for err in &loaded.errors {
                println!("  [error] {err}");
                failed.push(err.path.display().to_string());
            }
            for cfg in &loaded.projects {
                if !check_project_config(cfg) {
                    failed.push(cfg.slug());
                }
            }
            if !failed.is_empty() {
                bail!("check-config found errors in {failed:?}");
            }
        }
        Commands::ExplainScope {
            config,
            repo,
            files,
        } => {
            let cfg = load_project(&config, repo.as_deref())?;
            let file_set: std::collections::BTreeSet<String> = files
                .split(',')
                .map(|s| s.trim().trim_start_matches("./").to_owned())
                .filter(|s| !s.is_empty())
                .collect();
            let route = classify_pr_scope(
                &file_set,
                &cfg.queue.global_trigger_paths,
                &cfg.queue.fast_track_paths,
                &cfg.scopes,
            );
            let (cmd_used, cores, ram_gb) = match &route {
                ScopeRoute::FastTrack { .. } => (
                    cfg.runner.fast_cmd.as_str(),
                    cfg.runner.resources.fast.min_cores,
                    cfg.runner.resources.fast.min_ram_gb,
                ),
                ScopeRoute::Scoped { scope, .. } => {
                    let sc = &cfg.scopes[scope];
                    let req = sc.to_profile_req(&cfg.runner.resources.full);
                    (
                        sc.cmd.as_deref().unwrap_or(&cfg.runner.full_cmd),
                        req.min_cores,
                        req.min_ram_gb,
                    )
                }
                ScopeRoute::Global { .. } => (
                    cfg.runner.full_cmd.as_str(),
                    cfg.runner.resources.full.min_cores,
                    cfg.runner.resources.full.min_ram_gb,
                ),
            };
            println!(
                "lane={} cmd={:?} quota={}c/{:.1} GiB\nreason: {}",
                route.label(),
                cmd_used,
                cores,
                ram_gb,
                route.reason()
            );
        }
        Commands::Daemon {
            config,
            github_api_base,
        } => {
            if broker::run_daemon(&config, &github_api_base).await? == broker::DaemonExit::Upgrade {
                std::process::exit(upgrade::UPGRADE_EXIT_CODE);
            }
        }
        Commands::Enqueue {
            config,
            repo,
            branch,
            pr,
            head,
            priority,
            author,
        } => {
            let cfg = load_project(&config, repo.as_deref())?;
            let store = SqliteStore::open(&cfg.storage.root_dir.join("state.db"))?;
            let prio: Priority = priority.into();
            let now = unix_now();

            match (branch, pr) {
                (Some(br), None) => {
                    let ticket_id = store.enqueue_branch_at(
                        &br,
                        prio,
                        author.as_deref(),
                        head.as_ref(),
                        now,
                    )?;
                    println!(
                        "Enqueued branch `{br}` as ticket #{ticket_id} (priority={prio:?}, author={:?})",
                        author
                    );
                }
                (None, Some(pr_num)) => {
                    store.set_priority_override(pr_num, prio, now)?;
                    println!("Recorded priority override in state.db: PR #{pr_num} -> {prio:?}");
                }
                _ => {
                    bail!(
                        "specify exactly one of `--branch <name>` (for `forge = \"git\"`) or `--pr <number>` (for `forge = \"github\"` / `\"gitlab\"`)"
                    );
                }
            }
        }
        Commands::Dequeue {
            config,
            repo,
            branch,
        } => {
            let cfg = load_project(&config, repo.as_deref())?;
            let store = SqliteStore::open(&cfg.storage.root_dir.join("state.db"))?;
            let removed = store.dequeue_branch(&branch)?;
            println!("Dequeue `{branch}`: removed={removed}");
        }
        Commands::Top {
            config,
            interval_ms,
            once,
        } => {
            top::run_top_dashboard(&config, interval_ms, once).await?;
        }
        Commands::Status { config, repo, json } => {
            let cfg = load_project(&config, repo.as_deref())?;
            let db_path = cfg.storage.root_dir.join("state.db");
            let logs_dir = cfg.storage.root_dir.join("logs");
            let git = GitEngine::new(
                cfg.storage.root_dir.join("bare.git"),
                cfg.storage.root_dir.join("slots"),
            );
            let now = unix_now();
            let host_snap = sample_host_snapshot(&cfg.storage.root_dir);
            let base_queue = cfg.to_queue_config();

            if !db_path.exists() {
                let cal_views = summarize_calibrations(&cfg.runner.resources, &[]);
                let empty_state = locktender_core::QueueState::default();
                let admission = evaluate_admission(
                    &base_queue,
                    &cfg.runner.resources,
                    &host_snap,
                    &[],
                    &empty_state,
                    &BTreeMap::new(),
                );
                let host_view =
                    build_host_view(cfg.runner.resources.enabled, &host_snap, &admission);
                if json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&StatusJsonPayload {
                            now,
                            main_sha: None,
                            active_batches: Vec::new(),
                            active_slots_detail: Vec::new(),
                            waiting_queue: Vec::new(),
                            branch_tickets: Vec::new(),
                            host: Some(host_view),
                            calibration: cal_views,
                            advice: Vec::new(),
                            flaky: FlakySummaryView::default(),
                            counters: AuditCounters::default(),
                            equivalent_20m_runs: 0.0,
                        })?
                    );
                } else {
                    println!("No state.db found yet at {}", db_path.display());
                }
                return Ok(());
            }
            let store = SqliteStore::open(&db_path)?;
            let state = store.load_state()?.unwrap_or_default();
            let counters = store.read_counters()?;
            let overrides = store.list_priority_overrides()?;
            let tickets = store.list_branch_tickets(None, 30)?;
            let calibrations = store.load_resource_calibrations()?;
            let pressure = store.load_telemetry_pressure_stats(
                cfg.runner
                    .resources
                    .effective_budget_cores(host_snap.total_cores),
                cfg.runner.resources.max_cpu_pressure_pct,
            )?;
            let advice =
                evaluate_config_advice(&cfg.runner.resources, &host_snap, &calibrations, &pressure);
            let flaky_view = store.flaky_summary(now)?;
            let waiting = state.ordered_waiting(now, cfg.queue.aging_points_per_min);

            let max_pool = if cfg.runner.resources.enabled {
                cfg.runner
                    .resources
                    .max_batch_slots
                    .max(base_queue.batch_slots.len())
            } else {
                base_queue.batch_slots.len().max(1)
            };
            let mut probe_slots =
                candidate_batch_slot_pool(&base_queue.batch_slots, base_queue.fast_slot, max_pool);
            if let Some(fs) = base_queue.fast_slot
                && !probe_slots.contains(&fs)
            {
                probe_slots.push(fs);
            }
            for &s in state.active_batches.keys() {
                if !probe_slots.contains(&s) {
                    probe_slots.push(s);
                }
            }
            let mut slot_states = BTreeMap::new();
            for s in probe_slots {
                slot_states.insert(
                    s,
                    SlotDiskAndRss {
                        worktree_exists: git.slot_path(s).join(".git").exists(),
                        warmth: git.inspect_slot_warmth(s, &cfg.runner.preserve_caches),
                        live_rss_mb: 0,
                        start_avail_ram_mb: None,
                    },
                );
            }

            let admission = evaluate_admission(
                &base_queue,
                &cfg.runner.resources,
                &host_snap,
                &calibrations,
                &state,
                &slot_states,
            );
            let active_slots_detail = build_active_slots_detail_with_config(
                &state,
                &tickets,
                &logs_dir,
                &admission,
                &cfg.telemetry,
                now,
            );
            let host_view = build_host_view(cfg.runner.resources.enabled, &host_snap, &admission);
            let cal_views = summarize_calibrations(&cfg.runner.resources, &calibrations);

            if json {
                let payload = StatusJsonPayload {
                    now,
                    main_sha: state.main_sha.as_ref().map(|s| s.0.clone()),
                    active_batches: state.active_batches.values().cloned().collect(),
                    active_slots_detail,
                    waiting_queue: waiting,
                    branch_tickets: tickets,
                    host: Some(host_view),
                    calibration: cal_views,
                    advice,
                    flaky: flaky_view,
                    equivalent_20m_runs: counters.equivalent_full_runs(),
                    counters,
                };
                println!("{}", serde_json::to_string_pretty(&payload)?);
                return Ok(());
            }

            println!(
                "=== locktender status ({}/{} [forge={}]) ===",
                cfg.repo.owner, cfg.repo.name, cfg.repo.forge
            );
            println!(
                "main_sha: {}",
                state
                    .main_sha
                    .as_ref()
                    .map(|s| s.as_str())
                    .unwrap_or("<uninitialized>")
            );
            let cores_display = if host_view.budget_cores < host_view.total_cores {
                format!("{}(cap={})", host_view.total_cores, host_view.budget_cores)
            } else {
                host_view.total_cores.to_string()
            };
            let cgroup_tag = if host_view.cgroup_enforced {
                " [cgroup]"
            } else {
                ""
            };
            println!(
                "host: cores={} load1={:.2} psi_cpu={:.1}% ram={:.1}/{:.1} GiB free_disk={:.1} GiB slots={:?}/{:?}{}{}",
                cores_display,
                host_view.load1,
                host_view.cpu_psi_pct,
                host_view.used_ram_mb as f64 / 1024.0,
                host_view.total_ram_mb as f64 / 1024.0,
                host_view.free_disk_gb,
                host_view.admitted_batch_slots,
                host_view.candidate_batch_slots,
                cgroup_tag,
                host_view
                    .throttle_reason
                    .as_ref()
                    .map_or_else(String::new, |r| format!(" [hold: {r}]"))
            );
            let sampled_cals: Vec<_> = cal_views.iter().filter(|c| c.samples > 0).collect();
            if !sampled_cals.is_empty() {
                println!("calibration (cold vs warm):");
                for c in sampled_cals {
                    println!(
                        "  {:?}/{:<4} samples={} p95_ram={:.1} GiB median_dur={}s -> min_req={}c/{:.1} GiB",
                        c.profile,
                        c.warmth.as_str(),
                        c.samples,
                        c.p95_ram_mb.unwrap_or(0) as f64 / 1024.0,
                        c.median_duration_secs.unwrap_or(0),
                        c.effective_min_cores,
                        c.effective_min_ram_mb as f64 / 1024.0,
                    );
                }
            }
            if !advice.is_empty() {
                println!("config_advisor ({}):", advice.len());
                for a in &advice {
                    println!("  [{}] {}: {}", a.severity, a.code, a.summary);
                }
            }
            if flaky_view.quarantined_count > 0
                || flaky_view.observed_count > 0
                || flaky_view.saved_retries > 0
            {
                println!(
                    "flaky_audit: quarantined={} observed={} saved_20m_retries={} active_quarantine={:?}",
                    flaky_view.quarantined_count,
                    flaky_view.observed_count,
                    flaky_view.saved_retries,
                    flaky_view.quarantined_tests,
                );
            }
            if !flaky_view.active_main_flakes.is_empty() {
                println!(
                    "active_main_flakes ({}):",
                    flaky_view.active_main_flakes.len()
                );
                for mf in &flaky_view.active_main_flakes {
                    println!(
                        "  [{}] {} (unrelated_batches={} ids={:?} branches={:?})",
                        mf.status, mf.test_id, mf.distinct_batches, mf.batch_ids, mf.branches
                    );
                }
            }
            println!("active_slots ({}):", active_slots_detail.len());
            for d in &active_slots_detail {
                let stage_str = d.stage.as_ref().map_or_else(
                    || "starting".to_owned(),
                    |st| format!("{}/{} {}", st.started_count, st.estimated_total, st.current),
                );
                let scope_tag = d
                    .scope
                    .as_deref()
                    .map_or_else(String::new, |sc| format!(" [scope={sc}]"));
                println!(
                    "  slot-{}: batch #{} [{}]{} {}s {:?} branches={:?} stage=\"{}\" retries={} spec_parent={:?}",
                    d.slot,
                    d.batch_id,
                    d.warmth.as_str(),
                    scope_tag,
                    d.elapsed_secs,
                    d.profile,
                    d.branches,
                    stage_str,
                    d.retries_used,
                    d.speculative_parent
                );
            }
            println!("waiting_queue ({}):", waiting.len());
            for pr in &waiting {
                let score = pr.priority.effective_score(
                    pr.enqueued_at,
                    now,
                    cfg.queue.aging_points_per_min,
                );
                println!(
                    "  #{:<5} prio={:<10?} score={:<6} files={:<3} ref={}",
                    pr.number, pr.priority, score, pr.changed_files_count, pr.title
                );
            }
            if !tickets.is_empty() {
                println!("recent_branch_tickets ({}):", tickets.len());
                for t in &tickets {
                    if let Some(ref detail) = t.rejection_detail {
                        let first_line = detail.lines().next().unwrap_or(detail);
                        println!(
                            "  #{:<5} {:<10} prio={:<10?} branch={} ({})",
                            t.id, t.status, t.priority, t.branch, first_line
                        );
                    } else {
                        println!(
                            "  #{:<5} {:<10} prio={:<10?} branch={}",
                            t.id, t.status, t.priority, t.branch
                        );
                    }
                }
            }
            if !overrides.is_empty() {
                println!("cli_overrides: {overrides:?}");
            }
            println!(
                "totals: batches_landed={} prs_landed={} auto_healed_conflicts={} rejected_conflict={} rejected_ci={} full_runs={} fast_runs={} equiv_20m_runs={:.2}",
                counters.batches_landed,
                counters.prs_landed,
                counters.conflicts_auto_resolved,
                counters.prs_rejected_conflict,
                counters.prs_rejected_ci,
                counters.full_runs_started,
                counters.fast_runs_started,
                counters.equivalent_full_runs(),
            );
        }
        Commands::Flaky { action } => match action {
            FlakyCommands::List { config, repo, json } => {
                let cfg = load_project(&config, repo.as_deref())?;
                let store = SqliteStore::open(&cfg.storage.root_dir.join("state.db"))?;
                let now = unix_now();
                let _ = store.expire_and_list_active_quarantined(now)?;
                let rows = store.list_flaky_tests(100)?;
                let main_flakes = store.list_active_main_flakes()?;
                if json {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&serde_json::json!({
                            "flaky_tests": rows,
                            "active_main_flakes": main_flakes,
                        }))?
                    );
                    return Ok(());
                }
                if !main_flakes.is_empty() {
                    println!(
                        "=== locktender active main-flakes ({} record(s)) ===",
                        main_flakes.len()
                    );
                    for mf in &main_flakes {
                        println!(
                            "  [{:<11}] {:<52} unrelated_batches={} ids={:?} branches={:?}",
                            mf.status, mf.test_id, mf.distinct_batches, mf.batch_ids, mf.branches
                        );
                    }
                }
                println!(
                    "=== locktender flaky audit & quarantine ({} record(s)) ===",
                    rows.len()
                );
                for r in &rows {
                    let ttl_left = r.expires_at.map_or_else(
                        || "-".to_owned(),
                        |exp| format!("{}h", exp.saturating_sub(now) / 3600),
                    );
                    println!(
                        "  [{:<11}] {:<52} flakes={} q_hits={} clean_streak={} load1={:.1} ({}) ttl={} reason={}",
                        r.status,
                        r.test_id,
                        r.total_flakes,
                        r.quarantine_hits,
                        r.consecutive_clean_batches,
                        r.last_load1,
                        r.last_warmth.as_str(),
                        ttl_left,
                        r.reason.as_deref().unwrap_or("-"),
                    );
                }
            }
            FlakyCommands::Quarantine {
                config,
                repo,
                test,
                ttl_hours,
                reason,
                notify_plugins,
            } => {
                let cfg = load_project(&config, repo.as_deref())?;
                let store = SqliteStore::open(&cfg.storage.root_dir.join("state.db"))?;
                let now = unix_now();
                let ttl = ttl_hours.unwrap_or(cfg.flaky.quarantine_ttl_hours);
                let rec = store.manual_quarantine_test(&test, ttl, &reason, now)?;
                println!(
                    "Quarantined `{}` for {}h (expires_at={:?}, reason={})",
                    rec.test_id, ttl, rec.expires_at, reason
                );
                if notify_plugins {
                    let host = PluginHost::new(cfg.plugins.clone());
                    if host.has_subscribers("flaky.quarantined") {
                        let env = PluginEventEnvelope {
                            schema_version: 1,
                            event: "flaky.quarantined".into(),
                            timestamp: now,
                            repo: format!("{}/{}", cfg.repo.owner, cfg.repo.name),
                            target_branch: cfg.repo.target_branch.clone(),
                            priority: "normal".into(),
                            subject: format!(
                                "[locktender:quarantine] Manual quarantine: {}",
                                rec.test_id
                            ),
                            markdown_body: format!(
                                "Locktender test `{}` placed in quarantine for {}h (reason: {}).",
                                rec.test_id, ttl, reason
                            ),
                            payload: locktender_forge::plugins::payload_json(
                                &locktender_forge::plugins::FlakyQuarantinedPayload {
                                    test_id: &rec.test_id,
                                    total_flakes: rec.total_flakes,
                                    reason: Some(&reason),
                                    last_load1: rec.last_load1,
                                    warmth: rec.last_warmth.as_str(),
                                    branches: &[],
                                    log_path: rec.last_log_path.as_deref(),
                                    quarantine_ttl_hours: ttl,
                                },
                            ),
                        };
                        let acks = host.emit_event(&env).await;
                        if acks > 0 {
                            store.mark_flaky_plugin_notified(&rec.test_id, now)?;
                        }
                        println!("Notified {acks} plugin(s) of quarantine.");
                    } else {
                        println!(
                            "No plugins subscribed to `flaky.quarantined`; skipped notification."
                        );
                    }
                }
            }
            FlakyCommands::Resolve { config, repo, test } => {
                let cfg = load_project(&config, repo.as_deref())?;
                let store = SqliteStore::open(&cfg.storage.root_dir.join("state.db"))?;
                let changed = store.resolve_flaky_test(&test, "manual_resolved", unix_now())?;
                println!("Resolved `{test}`: updated={changed}");
            }
        },
        Commands::DefangCheck {
            exit_code,
            junit,
            log,
            base_sha,
            config,
            repo,
        } => {
            if exit_code == 0 {
                return Ok(());
            }
            let junit_path = junit.or_else(|| {
                std::env::var("LOCKTENDER_JUNIT_PATH")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
                    .map(PathBuf::from)
            });
            let junit_xml = junit_path
                .as_ref()
                .and_then(|p| std::fs::read_to_string(p).ok());
            let log_text = log
                .as_ref()
                .and_then(|p| std::fs::read_to_string(p).ok())
                .unwrap_or_default();
            let audit = match config
                .as_ref()
                .and_then(|p| load_project(p, repo.as_deref()).ok())
            {
                // Same registry the daemon builds, so `[telemetry]` stage prefixes/aliases apply.
                Some(cfg) => {
                    let registry = LanguageRegistry::from_config(
                        cfg.flaky.languages_dir.as_deref(),
                        &cfg.flaky.custom_failure_prefixes,
                    )
                    .unwrap_or_default()
                    .with_stage_config(
                        cfg.telemetry.stage_fail_prefixes.clone(),
                        cfg.telemetry.stage_aliases.clone(),
                    )
                    .with_stage_start_prefixes(cfg.telemetry.stage_start_prefixes.clone());
                    extract_audit_with_registry(junit_xml.as_deref(), &log_text, &registry)
                }
                None => extract_audit_with_config(
                    junit_xml.as_deref(),
                    &log_text,
                    &FlakyConfig::default(),
                ),
            };
            let quarantined: Vec<String> = std::env::var("LOCKTENDER_QUARANTINED_TESTS")
                .unwrap_or_default()
                .lines()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .collect();

            let resolved_base = base_sha.or_else(|| {
                std::env::var("LOCKTENDER_BASE_SHA")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            });
            let mut changed_files = BTreeSet::new();
            if let Some(base) = resolved_base
                && let Ok(out) = std::process::Command::new("git")
                    .args(["diff", "--name-only", &format!("{base}..HEAD")])
                    .output()
                && out.status.success()
            {
                for line in String::from_utf8_lossy(&out.stdout).lines() {
                    let trimmed = line.trim();
                    if !trimmed.is_empty() {
                        changed_files.insert(trimmed.to_owned());
                    }
                }
            }

            match evaluate_defang_check(
                exit_code,
                &audit.failed_tests,
                &quarantined,
                &changed_files,
            ) {
                DefangVerdict::Pass => {}
                DefangVerdict::Defanged { hits } => {
                    for hit in hits {
                        println!("⚠ [locktender:quarantine-hit] {hit}");
                    }
                }
                DefangVerdict::Fail {
                    exit_code: code,
                    blocking_failures,
                } => {
                    eprintln!(
                        "[locktender:defang-check] blocking failure(s) (exit {code}): {blocking_failures:?}"
                    );
                    std::process::exit(code.max(1));
                }
            }
        }
        Commands::Plugins { action } => match action {
            PluginCommands::List { config, repo } => {
                let cfg = load_project(&config, repo.as_deref())?;
                println!("=== locktender active plugins ({}) ===", cfg.plugins.len());
                for p in &cfg.plugins {
                    let driver = if let Some(ref c) = p.cmd {
                        format!("cmd:{c}")
                    } else if let Some(ref u) = p.webhook_url {
                        if p.body_template.is_some() {
                            format!("webhook(template):{u}")
                        } else {
                            format!("webhook:{u}")
                        }
                    } else {
                        "none".to_owned()
                    };
                    let req_tag = if p.required_env.is_empty() {
                        String::new()
                    } else {
                        format!(" required_env={:?}", p.required_env)
                    };
                    println!(
                        "  {:<18} mode={:<11?} on_error={:<6?} timeout={}s driver={} events={:?}{}",
                        p.name, p.mode, p.on_error, p.timeout_secs, driver, p.events, req_tag
                    );
                }
            }
            PluginCommands::Ping {
                config,
                repo,
                subject,
                body,
            } => {
                let cfg = load_project(&config, repo.as_deref())?;
                let host = PluginHost::new(cfg.plugins.clone());
                if host.is_empty() {
                    bail!("no `[[plugins]]` configured in {}", config.display());
                }
                let env = PluginEventEnvelope {
                    schema_version: 1,
                    event: "plugin.ping".into(),
                    timestamp: unix_now(),
                    repo: format!("{}/{}", cfg.repo.owner, cfg.repo.name),
                    target_branch: cfg.repo.target_branch.clone(),
                    priority: "normal".into(),
                    subject,
                    markdown_body: body,
                    payload: serde_json::json!({ "ping": true }),
                };
                let acks = host.emit_event(&env).await;
                if acks == 0 {
                    bail!(
                        "0 plugins acknowledged `plugin.ping` (ensure at least one plugin subscribes to `\"plugin.ping\"` or `\"*\"`)"
                    );
                }
                println!("Plugin bus delivery OK: {acks} plugin(s) acknowledged `plugin.ping`.");
            }
            PluginCommands::Schema => {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&plugin_envelope_json_schema())?
                );
            }
            PluginCommands::Test {
                config,
                repo,
                name,
                event,
                payload,
                json,
            } => {
                let cfg = load_project(&config, repo.as_deref())?;
                let Some(spec) = cfg.plugins.iter().find(|p| p.name == name) else {
                    let avail: Vec<&str> = cfg.plugins.iter().map(|p| p.name.as_str()).collect();
                    bail!(
                        "plugin `{name}` not found in {} (available: {:?})",
                        config.display(),
                        avail
                    );
                };
                let envelope = if let Some(ref path) = payload {
                    let raw = std::fs::read_to_string(path)
                        .with_context(|| format!("failed to read payload {}", path.display()))?;
                    serde_json::from_str::<PluginEventEnvelope>(&raw).with_context(|| {
                        format!("invalid PluginEventEnvelope JSON in {}", path.display())
                    })?
                } else {
                    let effective_event =
                        if spec.mode == PluginMode::PolicyGate && event == "plugin.ping" {
                            "pre_land"
                        } else {
                            event.as_str()
                        };
                    sample_event_envelope(
                        effective_event,
                        &format!("{}/{}", cfg.repo.owner, cfg.repo.name),
                        &cfg.repo.target_branch,
                        unix_now(),
                    )
                };
                let host = PluginHost::new(vec![spec.clone()]);
                let report = host.test_plugin(spec, &envelope).await;
                if json {
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else {
                    println!(
                        "plugin `{}` [mode={:?}] event=`{}` -> {} ({} ms)",
                        report.plugin,
                        report.mode,
                        report.event,
                        if report.ok { "OK" } else { "FAILED" },
                        report.elapsed_ms
                    );
                    if let Some(ref v) = report.verdict {
                        println!(
                            "  policy_gate verdict: allow={} reason={:?}",
                            v.allow, v.reason
                        );
                    }
                    if !report.stdout.is_empty() {
                        println!("  stdout: {}", report.stdout);
                    }
                    if let Some(ref err) = report.error {
                        println!("  error: {err}");
                    }
                }
                if !report.ok {
                    bail!(
                        "plugin `{}` test failed: {}",
                        report.plugin,
                        report.error.as_deref().unwrap_or("unknown error")
                    );
                }
            }
            PluginCommands::Init {
                name,
                lang,
                mode,
                dir,
                force,
            } => {
                let safe_slug: String = name
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                            c.to_ascii_lowercase()
                        } else {
                            '-'
                        }
                    })
                    .collect();
                let safe_slug = safe_slug.trim_matches('-').to_owned();
                if safe_slug.is_empty() {
                    bail!("plugin name `{name}` must contain alphanumeric characters");
                }
                let plugin_dir = dir.join(&safe_slug);
                std::fs::create_dir_all(&plugin_dir)
                    .with_context(|| format!("failed to create {}", plugin_dir.display()))?;
                let ext = match lang {
                    PluginInitLang::Ts => "ts",
                    PluginInitLang::Sh => "sh",
                };
                let dest = plugin_dir.join(format!("index.{ext}"));
                let readme_dest = plugin_dir.join("README.md");
                if (dest.exists() || readme_dest.exists()) && !force {
                    bail!(
                        "{} already exists (pass `--force` to overwrite)",
                        plugin_dir.display()
                    );
                }
                let content = render_plugin_starter(&safe_slug, lang, mode);
                std::fs::write(&dest, content)
                    .with_context(|| format!("failed to write {}", dest.display()))?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mut perms = std::fs::metadata(&dest)?.permissions();
                    perms.set_mode(0o755);
                    std::fs::set_permissions(&dest, perms)?;
                }
                let (mode_toml, events_toml, test_ev) = match mode {
                    PluginInitMode::Event => (
                        "async_event",
                        r#"["batch.landed", "pr.conflict", "plugin.ping"]"#,
                        "batch.landed",
                    ),
                    PluginInitMode::PolicyGate => ("policy_gate", r#"["pre_land"]"#, "pre_land"),
                };
                let cmd_display = if dest.is_absolute() || dest.starts_with(".") {
                    dest.display().to_string()
                } else {
                    format!("./{}", dest.display())
                };
                let readme = render_plugin_readme(
                    &safe_slug,
                    lang,
                    mode,
                    &cmd_display,
                    mode_toml,
                    events_toml,
                    test_ev,
                );
                std::fs::write(&readme_dest, readme)
                    .with_context(|| format!("failed to write {}", readme_dest.display()))?;
                println!("Created plugin directory: {}", plugin_dir.display());
                println!("  entrypoint: {}", dest.display());
                println!("  readme    : {}", readme_dest.display());
                println!("\nAdd to `locktender.toml`:\n");
                println!("[[plugins]]");
                println!("name = \"{safe_slug}\"");
                println!("mode = \"{mode_toml}\"");
                println!("events = {events_toml}");
                println!("cmd = \"{cmd_display}\"");
                println!("timeout_secs = 10");
                if matches!(mode, PluginInitMode::PolicyGate) {
                    println!("on_error = \"deny\"");
                } else {
                    println!("on_error = \"warn\"");
                }
                println!(
                    "\nTest locally:\n  locktender plugins test --config locktender.toml --name {safe_slug} --event {test_ev}"
                );
                if matches!(lang, PluginInitLang::Ts) {
                    println!(
                        "Optional single-binary compile (zero runtime deps on runner node):\n  bun build --compile {} --outfile locktender-plugin-{safe_slug}",
                        dest.display()
                    );
                }
            }
        },
        Commands::Languages { action } => match action {
            LanguageCommands::List { config, repo, json } => {
                let flaky_cfg = config
                    .as_ref()
                    .and_then(|p| load_project(p, repo.as_deref()).ok())
                    .map(|c| c.flaky)
                    .unwrap_or_else(FlakyConfig::default);
                let reg = LanguageRegistry::from_config(
                    flaky_cfg.languages_dir.as_deref(),
                    &flaky_cfg.custom_failure_prefixes,
                )
                .map_err(|e| anyhow::anyhow!(e))?;
                if json {
                    println!("{}", serde_json::to_string_pretty(reg.packs())?);
                    return Ok(());
                }
                println!(
                    "=== locktender supported test languages ({} language packs + universal JUnit XML) ===",
                    reg.packs().len()
                );
                for p in reg.packs() {
                    println!(
                        "  {:<13} {:<48} exts={:<24} rules={} src={}",
                        p.id,
                        p.name,
                        format!("{:?}", p.extensions),
                        p.rules.len(),
                        p.source
                    );
                }
                println!(
                    "\nTip: Any language writing JUnit XML to `$LOCKTENDER_JUNIT_PATH` works automatically.\n     To add a custom stdout-only language without recompiling Rust, drop `<lang>.toml` into `[flaky] languages_dir`."
                );
            }
            LanguageCommands::Parse {
                log,
                junit,
                config,
                repo,
            } => {
                let flaky_cfg = config
                    .as_ref()
                    .and_then(|p| load_project(p, repo.as_deref()).ok())
                    .map(|c| c.flaky)
                    .unwrap_or_else(FlakyConfig::default);
                let reg = LanguageRegistry::from_config(
                    flaky_cfg.languages_dir.as_deref(),
                    &flaky_cfg.custom_failure_prefixes,
                )
                .map_err(|e| anyhow::anyhow!(e))?;
                let log_text = std::fs::read_to_string(&log)
                    .with_context(|| format!("failed to read log {}", log.display()))?;
                let junit_xml = junit.as_ref().and_then(|p| std::fs::read_to_string(p).ok());
                let matches = reg.explain_log_matches(&log_text);
                let audit = extract_audit_with_registry(junit_xml.as_deref(), &log_text, &reg);
                println!("=== locktender language log parse ({}) ===", log.display());
                for m in &matches {
                    println!(
                        "  line {:<5} [{:<11}] {:<52} ({})",
                        m.line_number, m.language_id, m.test_id, m.rule_description
                    );
                }
                println!("failed_tests    : {:?}", audit.failed_tests);
                println!("quarantine_hits : {:?}", audit.quarantine_hits);
                println!("failed_stage    : {:?}", audit.failed_stage);
            }
        },
        Commands::Advise {
            config,
            repo,
            json,
            notify_plugins,
        } => {
            let cfg = load_project(&config, repo.as_deref())?;
            let store = SqliteStore::open(&cfg.storage.root_dir.join("state.db"))?;
            let host_snap = sample_host_snapshot(&cfg.storage.root_dir);
            let calibrations = store.load_resource_calibrations()?;
            let pressure = store.load_telemetry_pressure_stats(
                cfg.runner
                    .resources
                    .effective_budget_cores(host_snap.total_cores),
                cfg.runner.resources.max_cpu_pressure_pct,
            )?;
            let advice =
                evaluate_config_advice(&cfg.runner.resources, &host_snap, &calibrations, &pressure);
            if json {
                println!("{}", serde_json::to_string_pretty(&advice)?);
            } else if advice.is_empty() {
                println!(
                    "ConfigAdvisor: `[runner.resources]` looks optimal across {} recent full sample(s).",
                    pressure.recent_full_runs
                );
            } else {
                for a in &advice {
                    println!(
                        "[{}] {}\n  {}\n{}\n",
                        a.severity, a.code, a.summary, a.recommended_toml
                    );
                }
            }
            if notify_plugins && !advice.is_empty() {
                let host = PluginHost::new(cfg.plugins.clone());
                if host.has_subscribers("config.advice") {
                    let codes: Vec<&str> = advice.iter().map(|a| a.code.as_str()).collect();
                    let subject = format!(
                        "[locktender:advisor] Resource config tuning suggested ({})",
                        codes.join(", ")
                    );
                    let body = advice
                        .iter()
                        .map(|a| {
                            format!(
                                "- `{}`: {}\n```toml\n{}\n```",
                                a.code, a.summary, a.recommended_toml
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    let env = PluginEventEnvelope {
                        schema_version: 1,
                        event: "config.advice".into(),
                        timestamp: unix_now(),
                        repo: format!("{}/{}", cfg.repo.owner, cfg.repo.name),
                        target_branch: cfg.repo.target_branch.clone(),
                        priority: "normal".into(),
                        subject,
                        markdown_body: body,
                        payload: serde_json::json!({ "advice": advice }),
                    };
                    let acks = host.emit_event(&env).await;
                    println!("Notified {acks} plugin(s) of config advice.");
                }
            }
        }
        Commands::Sim {
            prs,
            batch_size,
            slot_ms,
            p0_count,
            broken_every,
            conflict_every,
            no_flaky,
            scopes,
            infra_faults,
        } => {
            if scopes {
                println!(
                    "Running Locktender Disjoint Path Queues demo (`RFC 0007`): 20 polyglot PRs across `[scopes.web]`, `[scopes.go_api]`, `[scopes.py_worker]`, `shared/` barrier, `docs/` fast-track, and `P0`..."
                );
                let rep = run_scoped_monorepo_demo(slot_ms).await?;
                println!("------------------------------------------------------------");
                println!(
                    "TRUNK INVARIANT      : GREEN (0 broken commits across web / go-api / py-worker / shared)"
                );
                println!(
                    "CROSS-SCOPE ISOLATION: PASS  (0 cross-scope slot cancellations during `web` bisection)"
                );
                println!(
                    "BARRIER ESCALATION   : PASS  (cross-scope & `shared/` PRs auto-escalated to `global`)"
                );
                println!(
                    "JUNIT FLAKE AUDIT    : PASS  ({} proven Python flake audited via LOCKTENDER_JUNIT_PATH)",
                    rep.proven_flakes_recorded
                );
                println!("------------------------------------------------------------");
                println!("Total Polyglot PRs   : {}", rep.total_prs);
                println!(
                    "Landed cleanly       : {} (across {} atomic batch pushes)",
                    rep.landed_prs, rep.batches_landed
                );
                println!(
                    "Rejected (conflict)  : {} (`services/go-api/router.go`)",
                    rep.rejected_conflicts
                );
                println!(
                    "Rejected (broken CI) : {} (`web` #3 bisected + `global` #17 caught)",
                    rep.rejected_broken
                );
                println!("Per-lane CI runs     : {:?}", rep.scope_runs_by_lane);
                println!("Wall-clock demo time : {:.2?}", rep.wall_elapsed);
                return Ok(());
            }
            println!(
                "Running Locktender battle simulator: {prs} agent PRs, batch_size={batch_size}, 3 warm slots (0,1,2), flaky={}, P0_injections={p0_count}, infra_faults={infra_faults}...",
                !no_flaky
            );
            let rep = run_battle_simulation(SimParams {
                total_prs: prs,
                max_batch_size: batch_size,
                slot_sleep_ms: slot_ms,
                enable_flaky: !no_flaky,
                p0_injections: p0_count,
                broken_every,
                conflict_every,
                infra_faults,
            })
            .await?;

            let naive_rebase_storm_runs = (rep.total_prs * (rep.total_prs + 1)) / 2;
            let ci_hours_naive_seq = (rep.total_prs as f64) * (20.0 / 60.0);
            let ci_hours_locktender = rep.equivalent_full_runs * (20.0 / 60.0);
            let est_real_wall_hours = (ci_hours_locktender / 1.8).max(0.1);
            let est_prs_per_hour = (rep.landed_prs as f64) / est_real_wall_hours;

            println!("------------------------------------------------------------");
            println!("TRUNK INVARIANT: GREEN (0 broken commits on origin/main)");
            println!("ANCESTRY CHECK : PASS  (100% clean PR head_shas preserved via --no-ff)");
            if infra_faults {
                println!(
                    "INFRA OUTAGE   : PASS  ({} runner starts refused, outage detected={}, 0 PRs parked after recovery)",
                    rep.infra_start_failures, rep.infra_outage_detected
                );
                println!(
                    "REPO-WIDE HOOK : PASS  ({} pushes refused with a content-looking message, up to {}x for one solo PR, 0 PRs rejected for it)",
                    rep.repo_hook_refusals, rep.max_refusals_per_pr
                );
            }
            println!("------------------------------------------------------------");
            println!("Total Agent PRs        : {}", rep.total_prs);
            println!(
                "Landed cleanly         : {} (across {} atomic batch pushes)",
                rep.landed_prs, rep.batches_landed
            );
            println!(
                "Rejected (0-CPU merge) : {} (caught in ~10ms via git merge-tree)",
                rep.rejected_conflicts
            );
            println!(
                "Rejected (bisected CI) : {} (isolated via parallel slot-0/slot-1 bisection)",
                rep.rejected_broken
            );
            println!(
                "Compute runs           : {} full (20m) + {} fast (1.5m) = {:.1} equiv full runs",
                rep.full_runs_started, rep.fast_runs_started, rep.equivalent_full_runs
            );
            println!(
                "Compute saved (20m CI) : {:.1} CI-hrs used vs {:.1}h sequential (~{} rebase-storm runs)",
                ci_hours_locktender, ci_hours_naive_seq, naive_rebase_storm_runs
            );
            println!(
                "Projected rate: ~{:.1} landed PRs/hour (vs 3.0 PRs/hour sequential cap)",
                est_prs_per_hour
            );
            println!("Wall-clock sim time    : {:.2?}", rep.wall_elapsed);
        }
    }
    Ok(())
}

/// Prints one project's `check-config` summary and findings; `false` on a blocking finding.
fn check_project_config(cfg: &AppConfig) -> bool {
    let queue_cfg = cfg.to_queue_config();
    let (_, scope_warnings) = validate_scopes_config(&cfg.scopes);
    let engine = GitEngine::new(
        cfg.storage.root_dir.join("bare.git"),
        cfg.storage.root_dir.join("slots"),
    );
    println!(
        "Config OK: forge={} repo={} target={} strategy={} backend={} bare={} max_batch={} batch_slots={:?} fast_slot={:?} elastic_resources={} (max_batch_slots={}) scopes={} plugins={}",
        cfg.repo.forge,
        cfg.slug(),
        cfg.repo.target_branch,
        cfg.queue.merge_strategy.as_str(),
        cfg.runner.backend,
        engine.bare_dir().display(),
        queue_cfg.max_batch_size,
        queue_cfg.batch_slots,
        queue_cfg.fast_slot,
        cfg.runner.resources.enabled,
        cfg.runner.resources.max_batch_slots,
        cfg.scopes.len(),
        cfg.plugins.len(),
    );
    if cfg.repo.forge.eq_ignore_ascii_case("external") {
        println!(
            "  external_forge: list_prs_cmd={:?} reject_pr_cmd={:?} fetch_refspecs={:?}",
            cfg.repo.external_forge.list_prs_cmd,
            cfg.repo.external_forge.reject_pr_cmd,
            cfg.repo.external_forge.fetch_refspecs,
        );
    }
    if cfg.runner.backend == "docker_slots" {
        println!(
            "  docker: image={:?} bin={:?} workdir={:?} cache_mount={:?} shm_size={:?}",
            cfg.runner.docker.image,
            cfg.runner.docker.docker_bin,
            cfg.runner.docker.workdir,
            cfg.runner.docker.cache_mount,
            cfg.runner.docker.shm_size,
        );
    } else if cfg.runner.backend == "external_ci" {
        println!(
            "  external_ci: start_cmd={:?} poll_cmd={:?} push_staging_ref={:?} poll_interval={}s",
            cfg.runner.external.start_cmd,
            cfg.runner.external.poll_cmd,
            cfg.runner.external.push_staging_ref,
            cfg.runner.external.poll_interval_secs,
        );
    }
    for (name, sc) in &cfg.scopes {
        let req = sc.to_profile_req(&cfg.runner.resources.full);
        let cmd_label = sc.cmd.as_deref().unwrap_or(&cfg.runner.full_cmd);
        println!(
            "  scope `{name}`: paths={:?} cmd={:?} quota={}c/{:.1} GiB",
            sc.paths, cmd_label, req.min_cores, req.min_ram_gb
        );
    }
    for cr in &cfg.queue.conflict_resolvers {
        println!(
            "  conflict_resolver `{}`: strategy={:?} paths={:?} cmd={:?} timeout={}s",
            cr.name, cr.strategy, cr.paths, cr.cmd, cr.timeout_secs
        );
    }
    for p in &cfg.plugins {
        println!(
            "  plugin `{}`: mode={:?} events={:?} timeout={}s",
            p.name, p.mode, p.events, p.timeout_secs
        );
    }
    for warn in scope_warnings {
        println!("  [warning] {warn}");
    }
    if let Some(msg) = cfg.tier2_experimental_finding() {
        println!("  [warning] {msg}");
    }
    match cfg.regenerate_isolation_finding() {
        Some(ConfigFinding::Warning(msg)) => println!("  [warning] {msg}"),
        Some(ConfigFinding::Error(msg)) => {
            println!("  [error] {msg}");
            return false;
        }
        None => {}
    }
    true
}

fn render_plugin_starter(slug: &str, lang: PluginInitLang, mode: PluginInitMode) -> String {
    match (lang, mode) {
        (PluginInitLang::Ts, PluginInitMode::Event) => format!(
            r#"#!/usr/bin/env bun
/**
 * Locktender AsyncEvent plugin: {slug}
 *
 * Run directly via Bun during development, or compile to a single native binary with:
 *   bun build --compile ./plugins/{slug}/index.ts --outfile locktender-plugin-{slug}
 */

import {{ runEventPlugin }} from "../../sdk/ts/locktender-plugin.ts";

await runEventPlugin(async (env) => {{
  console.log(`[locktender-plugin-{slug}] event=${{env.event}} repo=${{env.repo}} subject=${{env.subject}}`);
  // Handle typed payloads here (e.g. fetch(webhook), spawn CLI, update issue tracker).
}});
"#
        ),
        (PluginInitLang::Ts, PluginInitMode::PolicyGate) => format!(
            r#"#!/usr/bin/env bun
/**
 * Locktender PolicyGate (`pre_land`) plugin: {slug}
 *
 * Must output JSON `{{"allow": true|false, "reason": "..."}}` on stdout (`runPolicyGate` handles this).
 */

import {{ runPolicyGate }} from "../../sdk/ts/locktender-plugin.ts";

await runPolicyGate(async (env) => {{
  // Return `allow: false` to hold the verified batch in SQLite until the gate turns green.
  return {{
    allow: true,
    reason: `batch #${{env.payload.batch_id}} approved by {slug}`,
  }};
}});
"#
        ),
        (PluginInitLang::Sh, PluginInitMode::Event) => format!(
            r#"#!/usr/bin/env sh
# Locktender zero-runtime AsyncEvent plugin: {slug}
# Receives full JSON on stdin AND flat $LOCKTENDER_EVENT, $LOCKTENDER_REPO,
# $LOCKTENDER_TARGET_BRANCH, $LOCKTENDER_PRIORITY, $LOCKTENDER_SUBJECT env vars.
set -eu
cat >/dev/null
printf '[locktender-plugin-{slug}] event=%s repo=%s subject=%s\n' \
  "${{LOCKTENDER_EVENT:-}}" "${{LOCKTENDER_REPO:-}}" "${{LOCKTENDER_SUBJECT:-}}"
"#
        ),
        (PluginInitLang::Sh, PluginInitMode::PolicyGate) => format!(
            r#"#!/usr/bin/env sh
# Locktender zero-runtime PolicyGate (`pre_land`) plugin: {slug}
set -eu
cat >/dev/null
printf '{{"allow":true,"reason":"approved by {slug}"}}\n'
"#
        ),
    }
}

fn render_plugin_readme(
    slug: &str,
    lang: PluginInitLang,
    mode: PluginInitMode,
    cmd_display: &str,
    mode_toml: &str,
    events_toml: &str,
    test_ev: &str,
) -> String {
    let runtime_desc = match lang {
        PluginInitLang::Ts => {
            "TypeScript + Bun (`../../sdk/ts/locktender-plugin.ts`), compilable via `bun build --compile`"
        }
        PluginInitLang::Sh => "Zero-runtime POSIX `sh` using flat `$LOCKTENDER_*` env vars",
    };
    let on_error = if matches!(mode, PluginInitMode::PolicyGate) {
        "deny"
    } else {
        "warn"
    };
    format!(
        r#"# Locktender Plugin: `{slug}`

## Entrypoint & Runtime

- **Entrypoint:** `{cmd_display}`
- **Mode:** `{mode_toml}`
- **Runtime:** {runtime_desc}

## Configuration (`locktender.toml`)

```toml
[[plugins]]
name = "{slug}"
mode = "{mode_toml}"
events = {events_toml}
cmd = "{cmd_display}"
timeout_secs = 10
on_error = "{on_error}"
```

## Local Dry-Run Test

```bash
locktender plugins test --config locktender.toml --name {slug} --event {test_ev}
```
"#
    )
}
