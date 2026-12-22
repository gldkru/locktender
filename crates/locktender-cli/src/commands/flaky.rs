//! Flaky-test commands: `flaky list|quarantine|resolve` and `defang-check`.

use std::collections::BTreeSet;
use std::path::PathBuf;

use locktender_forge::plugins::{PluginEventEnvelope, PluginHost};

use crate::cli::FlakyCommands;
use crate::config::load_project;
use crate::flaky::{
    DefangVerdict, FlakyConfig, LanguageRegistry, evaluate_defang_check, extract_audit_with_config,
    extract_audit_with_registry,
};
use crate::store::{SqliteStore, unix_now};

pub(crate) async fn run(action: FlakyCommands) -> anyhow::Result<()> {
    match action {
        FlakyCommands::List { config, repo, json } => list(config, repo, json),
        FlakyCommands::Quarantine {
            config,
            repo,
            test,
            ttl_hours,
            reason,
            notify_plugins,
        } => quarantine(config, repo, test, ttl_hours, reason, notify_plugins).await,
        FlakyCommands::Resolve { config, repo, test } => resolve(config, repo, test),
    }
}

fn list(config: PathBuf, repo: Option<String>, json: bool) -> anyhow::Result<()> {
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
    Ok(())
}

async fn quarantine(
    config: PathBuf,
    repo: Option<String>,
    test: String,
    ttl_hours: Option<u64>,
    reason: String,
    notify_plugins: bool,
) -> anyhow::Result<()> {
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
                subject: format!("[locktender:quarantine] Manual quarantine: {}", rec.test_id),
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
            println!("No plugins subscribed to `flaky.quarantined`; skipped notification.");
        }
    }
    Ok(())
}

fn resolve(config: PathBuf, repo: Option<String>, test: String) -> anyhow::Result<()> {
    let cfg = load_project(&config, repo.as_deref())?;
    let store = SqliteStore::open(&cfg.storage.root_dir.join("state.db"))?;
    let changed = store.resolve_flaky_test(&test, "manual_resolved", unix_now())?;
    println!("Resolved `{test}`: updated={changed}");
    Ok(())
}

pub(crate) fn defang_check(
    exit_code: i32,
    junit: Option<PathBuf>,
    log: Option<PathBuf>,
    base_sha: Option<String>,
    config: Option<PathBuf>,
    repo: Option<String>,
) -> anyhow::Result<()> {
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
        None => extract_audit_with_config(junit_xml.as_deref(), &log_text, &FlakyConfig::default()),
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

    match evaluate_defang_check(exit_code, &audit.failed_tests, &quarantined, &changed_files) {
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
    Ok(())
}
