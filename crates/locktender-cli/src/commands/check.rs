//! Configuration commands: `check-config`, `explain-scope`, and `advise`.

use std::path::PathBuf;

use anyhow::bail;
use locktender_forge::plugins::{PluginEventEnvelope, PluginHost};
use locktender_git::GitEngine;
use locktender_resources::sample_host_snapshot;

use crate::config::{AppConfig, ConfigFinding, DaemonConfig, load_project};
use crate::resources::evaluate_config_advice;
use crate::scopes::{ScopeRoute, classify_pr_scope, validate_scopes_config};
use crate::store::{SqliteStore, unix_now};

pub(crate) fn check_config(config: PathBuf) -> anyhow::Result<()> {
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

pub(crate) fn explain_scope(
    config: PathBuf,
    repo: Option<String>,
    files: String,
) -> anyhow::Result<()> {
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
    Ok(())
}

pub(crate) async fn advise(
    config: PathBuf,
    repo: Option<String>,
    json: bool,
    notify_plugins: bool,
) -> anyhow::Result<()> {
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
    Ok(())
}
