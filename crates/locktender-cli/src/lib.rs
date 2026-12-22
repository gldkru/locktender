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

use clap::Parser;
use cli::{Cli, Commands};
use sim::SimParams;

pub async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::CheckConfig { config } => commands::check::check_config(config),
        Commands::ExplainScope {
            config,
            repo,
            files,
        } => commands::check::explain_scope(config, repo, files),
        Commands::Daemon {
            config,
            github_api_base,
        } => {
            if broker::run_daemon(&config, &github_api_base).await? == broker::DaemonExit::Upgrade {
                std::process::exit(upgrade::UPGRADE_EXIT_CODE);
            }
            Ok(())
        }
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
