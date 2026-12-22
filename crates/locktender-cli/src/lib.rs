pub mod broker;
mod cli;
mod commands;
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

use anyhow::Context;
use clap::Parser;
use cli::{Cli, Commands};
use sim::SimParams;

/// Longest wait for background work (cancelled fetches, retention) before the process is replaced.
const RUNTIME_SHUTDOWN: std::time::Duration = std::time::Duration::from_secs(10);

pub fn run() -> anyhow::Result<()> {
    match Cli::parse().command {
        #[cfg(unix)]
        Commands::SlotSupervisor { runs_dir } => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(locktender_runner::local_runner::run_slot_supervisor(
                &runs_dir,
            ))
            .context("slot supervisor failed"),
        Commands::Daemon {
            config,
            github_api_base,
        } => {
            upgrade::reap_inherited_children();
            let runtime = tokio::runtime::Runtime::new()?;
            let exit = runtime.block_on(broker::run_daemon(&config, &github_api_base))?;
            runtime.shutdown_timeout(RUNTIME_SHUTDOWN);
            match exit {
                broker::DaemonExit::Shutdown => Ok(()),
                broker::DaemonExit::Upgrade(exe) => upgrade::replace_process(&exe),
            }
        }
        command => tokio::runtime::Runtime::new()?.block_on(run_command(command)),
    }
}

async fn run_command(command: Commands) -> anyhow::Result<()> {
    match command {
        #[cfg(unix)]
        Commands::SlotSupervisor { .. } => unreachable!("handled in `run`"),
        Commands::CheckConfig { config } => commands::check::check_config(config),
        Commands::ExplainScope {
            config,
            repo,
            files,
        } => commands::check::explain_scope(config, repo, files),
        Commands::Daemon { .. } => unreachable!("handled in `run`"),
        Commands::Enqueue {
            config,
            repo,
            branch,
            pr,
            head,
            priority,
            author,
        } => commands::queue::enqueue(config, repo, branch, pr, head, priority, author),
        Commands::Dequeue {
            config,
            repo,
            branch,
        } => commands::queue::dequeue(config, repo, branch),
        Commands::Top {
            config,
            interval_ms,
            once,
        } => top::run_top_dashboard(&config, interval_ms, once).await,
        Commands::Status { config, repo, json } => commands::queue::status(config, repo, json),
        Commands::Flaky { action } => commands::flaky::run(action).await,
        Commands::DefangCheck {
            exit_code,
            junit,
            log,
            base_sha,
            config,
            repo,
        } => commands::flaky::defang_check(exit_code, junit, log, base_sha, config, repo),
        Commands::Plugins { action } => commands::plugins::run(action).await,
        Commands::Languages { action } => commands::languages::run(action),
        Commands::Advise {
            config,
            repo,
            json,
            notify_plugins,
        } => commands::check::advise(config, repo, json, notify_plugins).await,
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
                commands::sim::scoped_demo(slot_ms).await
            } else {
                commands::sim::battle(SimParams {
                    total_prs: prs,
                    max_batch_size: batch_size,
                    slot_sleep_ms: slot_ms,
                    enable_flaky: !no_flaky,
                    p0_injections: p0_count,
                    broken_every,
                    conflict_every,
                    infra_faults,
                })
                .await
            }
        }
    }
}
