//! Language pack commands: `languages list|parse`.

use std::path::PathBuf;

use anyhow::Context;

use crate::cli::LanguageCommands;
use crate::config::load_project;
use crate::flaky::{LanguageRegistry, extract_audit_with_registry};

pub(crate) fn run(action: LanguageCommands) -> anyhow::Result<()> {
    match action {
        LanguageCommands::List { config, repo, json } => list(config, repo, json),
        LanguageCommands::Parse {
            log,
            junit,
            config,
            repo,
        } => parse(log, junit, config, repo),
    }
}

fn list(config: Option<PathBuf>, repo: Option<String>, json: bool) -> anyhow::Result<()> {
    let flaky_cfg = config
        .as_ref()
        .and_then(|p| load_project(p, repo.as_deref()).ok())
        .map(|c| c.flaky)
        .unwrap_or_default();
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
    Ok(())
}

fn parse(
    log: PathBuf,
    junit: Option<PathBuf>,
    config: Option<PathBuf>,
    repo: Option<String>,
) -> anyhow::Result<()> {
    let flaky_cfg = config
        .as_ref()
        .and_then(|p| load_project(p, repo.as_deref()).ok())
        .map(|c| c.flaky)
        .unwrap_or_default();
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
    Ok(())
}
