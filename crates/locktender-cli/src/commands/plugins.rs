//! Plugin commands: `plugins list|ping|schema|test|init` and the starter templates.

use std::path::PathBuf;

use anyhow::{Context, bail};
use locktender_forge::plugins::{
    PluginEventEnvelope, PluginHost, PluginMode, plugin_envelope_json_schema, sample_event_envelope,
};

use crate::cli::{PluginCommands, PluginInitLang, PluginInitMode};
use crate::config::load_project;
use crate::store::unix_now;

pub(crate) async fn run(action: PluginCommands) -> anyhow::Result<()> {
    match action {
        PluginCommands::List { config, repo } => list(config, repo),
        PluginCommands::Ping {
            config,
            repo,
            subject,
            body,
        } => ping(config, repo, subject, body).await,
        PluginCommands::Schema => {
            println!(
                "{}",
                serde_json::to_string_pretty(&plugin_envelope_json_schema())?
            );
            Ok(())
        }
        PluginCommands::Test {
            config,
            repo,
            name,
            event,
            payload,
            json,
        } => test(config, repo, name, event, payload, json).await,
        PluginCommands::Init {
            name,
            lang,
            mode,
            dir,
            force,
        } => init(name, lang, mode, dir, force),
    }
}

fn list(config: PathBuf, repo: Option<String>) -> anyhow::Result<()> {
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
    Ok(())
}

async fn ping(
    config: PathBuf,
    repo: Option<String>,
    subject: String,
    body: String,
) -> anyhow::Result<()> {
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
    Ok(())
}

async fn test(
    config: PathBuf,
    repo: Option<String>,
    name: String,
    event: String,
    payload: Option<PathBuf>,
    json: bool,
) -> anyhow::Result<()> {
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
        serde_json::from_str::<PluginEventEnvelope>(&raw)
            .with_context(|| format!("invalid PluginEventEnvelope JSON in {}", path.display()))?
    } else {
        let effective_event = if spec.mode == PluginMode::PolicyGate && event == "plugin.ping" {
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
    Ok(())
}

fn init(
    name: String,
    lang: PluginInitLang,
    mode: PluginInitMode,
    dir: PathBuf,
    force: bool,
) -> anyhow::Result<()> {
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
    Ok(())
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
