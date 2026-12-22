//! Universal Subprocess (`JSON-over-stdin`) & HTTP Webhook Plugin Host (`RFC 0008` Section 2).
//!
//! Decouples the core merge-queue orchestrator from external agent harnesses (`orca`, `agy`,
//! `claude`, `codex`), issue trackers (`Linear`, `Jira`), chat systems, and deploy-freeze policy
//! gates. Faults or timeouts in `on_error = "warn"` plugins are isolated and never stall merges.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::Semaphore;

use locktender_core::{BatchId, PrNumber, RejectionReason, RunProfile, SlotId, UnixSecs};

use crate::AdapterError;

static INIT_PLUGIN_TLS: Once = Once::new();

#[allow(deprecated)]
fn ensure_tls_provider() {
    INIT_PLUGIN_TLS.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginMode {
    #[default]
    AsyncEvent,
    PolicyGate,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginErrorPolicy {
    #[default]
    Warn,
    Deny,
}

fn default_timeout_secs() -> u64 {
    10
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginSpec {
    pub name: String,
    pub events: Vec<String>,
    #[serde(default)]
    pub mode: PluginMode,
    #[serde(default)]
    pub cmd: Option<String>,
    #[serde(default)]
    pub webhook_url: Option<String>,
    /// Optional HTTP headers for `webhook_url` delivery; values support `${ENV_VAR}` expansion.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Optional JSON-safe body template for `webhook_url` delivery (`{{subject}}`, `{{markdown_body}}`,
    /// `{{event}}`, `{{repo}}`, `{{target_branch}}`, `{{priority}}`, `{{timestamp}}`, `{{payload}}`).
    #[serde(default)]
    pub body_template: Option<String>,
    /// Environment variables required to exist in either `env` or host process environment (`locktender check-config`).
    #[serde(default)]
    pub required_env: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default)]
    pub on_error: PluginErrorPolicy,
}

impl PluginSpec {
    pub fn subscribes_to(&self, event_name: &str, mode: PluginMode) -> bool {
        self.mode == mode
            && self
                .events
                .iter()
                .any(|e| e == "*" || e.eq_ignore_ascii_case(event_name))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginEventEnvelope {
    pub schema_version: u32,
    pub event: String,
    pub timestamp: u64,
    pub repo: String,
    pub target_branch: String,
    pub priority: String,
    pub subject: String,
    pub markdown_body: String,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyGateVerdict {
    pub allow: bool,
    #[serde(default)]
    pub reason: Option<String>,
}

impl Default for PolicyGateVerdict {
    fn default() -> Self {
        Self {
            allow: true,
            reason: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginTestReport {
    pub plugin: String,
    pub event: String,
    pub mode: PluginMode,
    pub ok: bool,
    pub elapsed_ms: u64,
    pub stdout: String,
    pub verdict: Option<PolicyGateVerdict>,
    pub error: Option<String>,
}

/// Returns a Draft 2020-12 JSON Schema for Locktender plugin `stdin` envelopes and `policy_gate` verdicts.
pub fn plugin_envelope_json_schema() -> serde_json::Value {
    serde_json::json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://locktender.local/schemas/plugin-v1.schema.json",
        "title": "Locktender Plugin Protocol v1",
        "type": "object",
        "required": [
            "schema_version",
            "event",
            "timestamp",
            "repo",
            "target_branch",
            "priority",
            "subject",
            "markdown_body",
            "payload"
        ],
        "properties": {
            "schema_version": { "const": 1 },
            "event": {
                "type": "string",
                "enum": [
                    "batch.started",
                    "batch.landed",
                    "batch.land_rejected",
                    "pr.conflict",
                    "pr.ci_failed",
                    "pr.rejected",
                    "open_pr.auto_updated",
                    "flaky.quarantined",
                    "flaky.main_flake",
                    "flaky.main_flake_resolved",
                    "config.advice",
                    "pre_land",
                    "plugin.ping"
                ]
            },
            "timestamp": { "type": "integer", "minimum": 0 },
            "repo": { "type": "string" },
            "target_branch": { "type": "string" },
            "priority": { "type": "string", "enum": ["low", "normal", "high", "urgent"] },
            "subject": { "type": "string" },
            "markdown_body": { "type": "string" },
            "payload": { "type": "object" }
        },
        "$defs": {
            "PolicyGateVerdict": {
                "title": "Locktender PolicyGate stdout response",
                "type": "object",
                "required": ["allow"],
                "properties": {
                    "allow": { "type": "boolean" },
                    "reason": { "type": ["string", "null"] }
                },
                "additionalProperties": false
            }
        }
    })
}

/// Typed event payloads shared by the engine, CLI and `locktender plugins test` fixtures so every
/// emitter produces the exact field set documented in `sdk/ts/locktender-plugin.ts`.
pub fn payload_json<T: Serialize>(payload: &T) -> serde_json::Value {
    serde_json::to_value(payload).expect("plugin payload structs always serialize")
}

#[derive(Debug, Serialize)]
pub struct BatchStartedPayload<'a> {
    pub batch_id: BatchId,
    pub slot: SlotId,
    pub scope: &'a str,
    pub profile: RunProfile,
    pub warmth: &'a str,
    pub attempt: u32,
    pub commit_sha: &'a str,
}

#[derive(Debug, Serialize)]
pub struct BatchLandedPayload<'a> {
    pub batch_id: BatchId,
    pub new_main_sha: &'a str,
    pub prs: &'a [PrNumber],
    pub branches: &'a [String],
    pub quarantine_hits: &'a [String],
}

#[derive(Debug, Serialize)]
pub struct BatchLandRejectedPayload<'a> {
    pub batch_id: BatchId,
    pub target_branch: &'a str,
    pub prs: &'a [PrNumber],
    pub branches: &'a [String],
    pub detail: &'a str,
}

/// `pr.conflict` / `pr.ci_failed` (alias `pr.rejected`) emitted when a PR is ejected.
#[derive(Debug, Serialize)]
pub struct PrRejectedPayload<'a> {
    pub pr: PrNumber,
    pub branch: &'a str,
    pub author: Option<&'a str>,
    pub kind: &'static str,
    pub conflicting_files: Option<&'a [String]>,
    pub reason: &'a RejectionReason,
}

impl<'a> PrRejectedPayload<'a> {
    pub fn new(
        pr: PrNumber,
        branch: &'a str,
        author: Option<&'a str>,
        reason: &'a RejectionReason,
    ) -> Self {
        let (kind, conflicting_files) = match reason {
            RejectionReason::MergeConflict { conflicting_files } => {
                ("conflict", Some(conflicting_files.as_slice()))
            }
            RejectionReason::CiFailed { .. } => ("gate_failed", None),
        };
        Self {
            pr,
            branch,
            author,
            kind,
            conflicting_files,
            reason,
        }
    }

    /// Event name the engine emits for this rejection (`pr.rejected` is delivered as an alias).
    pub fn event(&self) -> &'static str {
        match self.reason {
            RejectionReason::MergeConflict { .. } => "pr.conflict",
            RejectionReason::CiFailed { .. } => "pr.ci_failed",
        }
    }
}

/// `pr.conflict` for an open (not queued) PR/MR detected by the `[open_prs]` watcher.
#[derive(Debug, Serialize)]
pub struct OpenPrConflictPayload<'a> {
    pub pr: PrNumber,
    pub branch: &'a str,
    pub author: Option<&'a str>,
    pub kind: &'static str,
    pub conflicting_files: &'a [String],
}

impl<'a> OpenPrConflictPayload<'a> {
    pub fn new(
        pr: PrNumber,
        branch: &'a str,
        author: Option<&'a str>,
        conflicting_files: &'a [String],
    ) -> Self {
        Self {
            pr,
            branch,
            author,
            kind: "open_pr_conflict",
            conflicting_files,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct OpenPrAutoUpdatedPayload<'a> {
    pub pr: PrNumber,
    pub branch: &'a str,
    pub author: Option<&'a str>,
    pub old_head_sha: &'a str,
    pub new_head_sha: &'a str,
    pub healed_files: &'a [String],
    pub resolvers: &'a [String],
}

#[derive(Debug, Serialize)]
pub struct FlakyQuarantinedPayload<'a> {
    pub test_id: &'a str,
    pub total_flakes: u64,
    pub reason: Option<&'a str>,
    pub last_load1: f64,
    pub warmth: &'a str,
    pub branches: &'a [String],
    pub log_path: Option<&'a str>,
    pub quarantine_ttl_hours: u64,
}

#[derive(Debug, Serialize)]
pub struct MainFlakePayload<'a> {
    pub test_id: &'a str,
    pub status: &'a str,
    pub distinct_batches: usize,
    pub batch_ids: &'a [BatchId],
    pub branches: &'a [String],
    pub quarantined_until: Option<UnixSecs>,
    pub last_log_excerpt: Option<&'a str>,
    pub last_log_path: Option<&'a str>,
}

#[derive(Debug, Serialize)]
pub struct MainFlakeResolvedPayload<'a> {
    pub test_id: &'a str,
    pub distinct_batches: usize,
    pub quarantine_ended: bool,
    pub reason: &'a str,
}

#[derive(Debug, Serialize)]
pub struct ConfigAdviceItem<'a> {
    pub code: &'a str,
    pub severity: &'a str,
    pub summary: &'a str,
    pub recommended_toml: &'a str,
}

#[derive(Debug, Serialize)]
pub struct ConfigAdvicePayload<'a> {
    pub advice: &'a [ConfigAdviceItem<'a>],
}

#[derive(Debug, Serialize)]
pub struct PreLandPayload<'a> {
    pub batch_id: BatchId,
    pub expected_base: &'a str,
    pub new_tip: &'a str,
    pub prs: &'a [PrNumber],
    pub branches: &'a [String],
}

/// Builds a realistic sample `PluginEventEnvelope` fixture for `locktender plugins test --event <name>`.
pub fn sample_event_envelope(
    event: &str,
    repo: &str,
    target_branch: &str,
    now: u64,
) -> PluginEventEnvelope {
    let (priority, subject, markdown_body, payload) = match event {
        "batch.landed" => (
            "normal",
            format!("[locktender:landed] batch #42 -> {target_branch} a1b2c3d4 (2 branch(es))"),
            format!(
                "Locktender landed batch #42 onto `{target_branch}` (`a1b2c3d4`).\n\nBranches:\n- `feat/api-cache`\n- `fix/retry-backoff`"
            ),
            payload_json(&BatchLandedPayload {
                batch_id: 42,
                new_main_sha: "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2",
                prs: &[101, 102],
                branches: &["feat/api-cache".into(), "fix/retry-backoff".into()],
                quarantine_hits: &[],
            }),
        ),
        "batch.started" => (
            "low",
            "[locktender:started] batch #43 on slot-0 [scope=global]".to_owned(),
            "Locktender started batch #43 on `slot-0` (`global`, `warm`, try 0).".to_owned(),
            payload_json(&BatchStartedPayload {
                batch_id: 43,
                slot: 0,
                scope: "global",
                profile: RunProfile::Full,
                warmth: "warm",
                attempt: 0,
                commit_sha: "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
            }),
        ),
        "batch.land_rejected" => (
            "high",
            format!("[locktender:land-rejected] batch #43 refused by remote policy on `{target_branch}`"),
            format!(
                "Remote refused fast-forward push of batch #43 (`feat/api-cache`) to `{target_branch}`:\n! [remote rejected] {target_branch} -> {target_branch} (protected branch hook declined)"
            ),
            payload_json(&BatchLandRejectedPayload {
                batch_id: 43,
                target_branch,
                prs: &[101],
                branches: &["feat/api-cache".into()],
                detail: "! [remote rejected] protected branch hook declined",
            }),
        ),
        "pr.conflict" => (
            "high",
            "[locktender:conflict] #107 feat/billing-refactor".to_owned(),
            format!(
                "Merge conflict against `{target_branch}` on #107 (`feat/billing-refactor`, author: `alice`).\nConflicting files:\n- `src/billing/invoice.rs`"
            ),
            payload_json(&PrRejectedPayload::new(
                107,
                "feat/billing-refactor",
                Some("alice"),
                &RejectionReason::MergeConflict {
                    conflicting_files: vec!["src/billing/invoice.rs".into()],
                },
            )),
        ),
        "pr.ci_failed" | "pr.rejected" => (
            "high",
            "[locktender:rejected] #108 fix/session-timeout".to_owned(),
            "PR #108 (`fix/session-timeout`) failed CI verification and was isolated from the batch."
                .to_owned(),
            payload_json(&PrRejectedPayload::new(
                108,
                "fix/session-timeout",
                Some("agent-07"),
                &RejectionReason::CiFailed {
                    log_tail: "test auth::session_timeout ... FAILED".into(),
                },
            )),
        ),
        "open_pr.auto_updated" => (
            "normal",
            "[locktender:open-pr-synced] #109: feat/add-metrics -> b2c3d4e5".to_owned(),
            format!(
                "Locktender merged `{target_branch}` into `feat/add-metrics` (#109) and regenerated: Cargo.lock"
            ),
            payload_json(&OpenPrAutoUpdatedPayload {
                pr: 109,
                branch: "feat/add-metrics",
                author: Some("agent-03"),
                old_head_sha: "1111111111111111111111111111111111111111",
                new_head_sha: "b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3",
                healed_files: &["Cargo.lock".into()],
                resolvers: &["rust-lockfile".into()],
            }),
        ),
        "flaky.quarantined" => (
            "normal",
            "[locktender:quarantine] e2e::checkout::race_timeout".to_owned(),
            "Test `e2e::checkout::race_timeout` flaked twice on identical SHAs and entered Run-But-Defang quarantine."
                .to_owned(),
            payload_json(&FlakyQuarantinedPayload {
                test_id: "e2e::checkout::race_timeout",
                total_flakes: 2,
                reason: Some("threshold_reached"),
                last_load1: 3.5,
                warmth: "warm",
                branches: &["feat/checkout-v2".into()],
                log_path: Some("logs/batch-41-slot-0-try-0.log"),
                quarantine_ttl_hours: 72,
            }),
        ),
        "flaky.main_flake" => (
            "urgent",
            "[locktender:main-flake] db::pool::concurrent_seed (2 unrelated batches)".to_owned(),
            "Untouched test `db::pool::concurrent_seed` failed across 2 disjoint batches on trunk."
                .to_owned(),
            payload_json(&MainFlakePayload {
                test_id: "db::pool::concurrent_seed",
                status: "main_flake",
                distinct_batches: 2,
                batch_ids: &[40, 41],
                branches: &["feat/a".into(), "feat/b".into()],
                quarantined_until: None,
                last_log_excerpt: Some("thread 'db::pool::concurrent_seed' panicked"),
                last_log_path: Some("logs/batch-41-slot-1-try-0.log"),
            }),
        ),
        "flaky.main_flake_resolved" => (
            "normal",
            "[locktender:main-flake-resolved] db::pool::concurrent_seed".to_owned(),
            "Main-flake `db::pool::concurrent_seed` resolved after fix landed.".to_owned(),
            payload_json(&MainFlakeResolvedPayload {
                test_id: "db::pool::concurrent_seed",
                distinct_batches: 2,
                quarantine_ended: true,
                reason: "fix touching failing test path landed",
            }),
        ),
        "config.advice" => (
            "normal",
            "[locktender:advisor] non-optimal [runner.resources] config detected".to_owned(),
            "Live telemetry suggests adjusting `full.min_cores` based on observed P95 CPU load."
                .to_owned(),
            payload_json(&ConfigAdvicePayload {
                advice: &[ConfigAdviceItem {
                    code: "stranded_cpu_capacity",
                    severity: "warn",
                    summary: "Host CPU is underutilized; consider increasing max_batch_slots.",
                    recommended_toml: "[runner.resources]\nmax_batch_slots = 3",
                }],
            }),
        ),
        "pre_land" => (
            "normal",
            format!("[locktender:pre_land] batch #44 -> {target_branch}"),
            "Evaluating `pre_land` policy gate for batch #44: feat/payments-v2".to_owned(),
            payload_json(&PreLandPayload {
                batch_id: 44,
                expected_base: "1111111111111111111111111111111111111111",
                new_tip: "2222222222222222222222222222222222222222",
                prs: &[110],
                branches: &["feat/payments-v2".into()],
            }),
        ),
        _ => (
            "normal",
            format!("[locktender:{event}] test delivery"),
            format!("Locktender plugin test event `{event}` for `{repo}` (`{target_branch}`)."),
            serde_json::json!({ "ping": true, "test": true }),
        ),
    };

    PluginEventEnvelope {
        schema_version: 1,
        event: event.to_owned(),
        timestamp: now,
        repo: repo.to_owned(),
        target_branch: target_branch.to_owned(),
        priority: priority.to_owned(),
        subject,
        markdown_body,
        payload,
    }
}

fn expand_env_placeholders_inner(
    input: &str,
    plugin_env: &BTreeMap<String, String>,
    json_escape: bool,
) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            out.push_str(&rest[start..]);
            return out;
        };
        let key = after[..end].trim();
        let valid_key =
            !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        if valid_key {
            if let Some(val) = plugin_env
                .get(key)
                .cloned()
                .or_else(|| std::env::var(key).ok())
            {
                if json_escape {
                    out.push_str(&json_escape_inner(&val));
                } else {
                    out.push_str(&val);
                }
            }
        } else {
            out.push_str("${");
            out.push_str(&after[..=end]);
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    out
}

fn expand_env_placeholders(input: &str, plugin_env: &BTreeMap<String, String>) -> String {
    expand_env_placeholders_inner(input, plugin_env, false)
}

fn json_escape_inner(raw: &str) -> String {
    let encoded = serde_json::to_string(raw).unwrap_or_else(|_| "\"\"".to_owned());
    encoded
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(&encoded)
        .to_owned()
}

fn render_webhook_body(
    template: Option<&str>,
    plugin_env: &BTreeMap<String, String>,
    envelope: &PluginEventEnvelope,
    raw_json: &[u8],
) -> Vec<u8> {
    let Some(tpl) = template.map(str::trim).filter(|s| !s.is_empty()) else {
        return raw_json.to_vec();
    };
    // Expand `${ENV_VAR}` strictly on the trusted static template BEFORE substituting untrusted
    // event fields (`{{subject}}`, `{{markdown_body}}`, `{{payload}}`) so PR titles containing
    // literal `${SECRET}` can never exfiltrate host environment variables.
    let env_expanded = expand_env_placeholders_inner(tpl, plugin_env, true);
    // Single left-to-right pass: each `{{name}}` in the template is substituted exactly once and
    // substituted (PR-controlled) text is never rescanned for further placeholders.
    let mut out = String::with_capacity(env_expanded.len());
    let mut rest = env_expanded.as_str();
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find("}}") else {
            rest = &rest[start..];
            break;
        };
        let value = match &after[..end] {
            "event" => json_escape_inner(&envelope.event),
            "repo" => json_escape_inner(&envelope.repo),
            "target_branch" => json_escape_inner(&envelope.target_branch),
            "priority" => json_escape_inner(&envelope.priority),
            "subject" => json_escape_inner(&envelope.subject),
            "markdown_body" => json_escape_inner(&envelope.markdown_body),
            "timestamp" => envelope.timestamp.to_string(),
            "payload" => serde_json::to_string(&envelope.payload).unwrap_or_else(|_| "{}".into()),
            _ => {
                // Unknown placeholder: keep the literal `{{` and continue scanning after it.
                out.push_str("{{");
                rest = after;
                continue;
            }
        };
        out.push_str(&value);
        rest = &after[end + 2..];
    }
    out.push_str(rest);
    out.into_bytes()
}

#[derive(Clone)]
pub struct PluginHost {
    specs: Vec<PluginSpec>,
    http: Option<reqwest::Client>,
    bg_semaphore: Arc<Semaphore>,
    in_flight: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

impl Default for PluginHost {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl PluginHost {
    pub fn new(specs: Vec<PluginSpec>) -> Self {
        let needs_http = specs.iter().any(|s| s.webhook_url.is_some());
        let http = if needs_http {
            ensure_tls_provider();
            reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(5))
                .build()
                .ok()
        } else {
            None
        };
        Self {
            specs,
            http,
            bg_semaphore: Arc::new(Semaphore::new(16)),
            in_flight: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.specs.is_empty()
    }

    pub fn specs(&self) -> &[PluginSpec] {
        &self.specs
    }

    pub fn has_subscribers(&self, event_name: &str) -> bool {
        self.specs
            .iter()
            .any(|s| s.subscribes_to(event_name, PluginMode::AsyncEvent))
    }

    pub fn has_any_subscribers(&self, event_names: &[&str]) -> bool {
        self.specs.iter().any(|s| {
            event_names
                .iter()
                .any(|ev| s.subscribes_to(ev, PluginMode::AsyncEvent))
        })
    }

    /// Non-blocking background dispatch for `AsyncEvent` notifications during live daemon ticks,
    /// isolating slow/hung external webhooks or scripts from the multi-repo reconcile loop.
    pub fn spawn_event(&self, envelope: PluginEventEnvelope) {
        self.spawn_event_with_aliases(envelope, &[]);
    }

    /// Non-blocking background dispatch for `AsyncEvent` notifications with optional alias events.
    pub fn spawn_event_with_aliases(&self, envelope: PluginEventEnvelope, alias_events: &[&str]) {
        let has_match = self.specs.iter().any(|s| {
            s.subscribes_to(&envelope.event, PluginMode::AsyncEvent)
                || alias_events
                    .iter()
                    .any(|alias| s.subscribes_to(alias, PluginMode::AsyncEvent))
        });
        if !has_match {
            return;
        }
        let host = self.clone();
        let aliases: Vec<String> = alias_events.iter().map(|s| (*s).to_owned()).collect();
        let sem = Arc::clone(&self.bg_semaphore);
        let handle = tokio::spawn(async move {
            let _permit = sem.acquire_owned().await;
            let alias_refs: Vec<&str> = aliases.iter().map(String::as_str).collect();
            let _ = host.emit_event_with_aliases(&envelope, &alias_refs).await;
        });
        if let Ok(mut guard) = self.in_flight.lock() {
            guard.retain(|h| !h.is_finished());
            guard.push(handle);
        }
    }

    /// Waits for all spawned background `AsyncEvent` deliveries to finish (used on graceful shutdown and tests).
    pub async fn flush(&self) {
        let handles = self
            .in_flight
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default();
        for h in handles {
            let _ = h.await;
        }
    }

    /// Dispatches an async lifecycle event (`batch.landed`, `pr.rejected`, `flaky.quarantined`,
    /// `config.advice`, `batch.started`, `plugin.ping`) to all subscribed plugins.
    /// Returns the number of plugins that acknowledged delivery cleanly.
    pub async fn emit_event(&self, envelope: &PluginEventEnvelope) -> usize {
        self.emit_event_with_aliases(envelope, &[]).await
    }

    /// Dispatches `envelope` once per plugin that subscribes to `envelope.event` OR any `alias_events`
    /// (for example, `envelope.event = "pr.conflict"` with alias `"pr.rejected"` so dedicated conflict
    /// routers and general rejection subscribers each fire once without duplicates).
    pub async fn emit_event_with_aliases(
        &self,
        envelope: &PluginEventEnvelope,
        alias_events: &[&str],
    ) -> usize {
        let matching: Vec<&PluginSpec> = self
            .specs
            .iter()
            .filter(|s| {
                s.subscribes_to(&envelope.event, PluginMode::AsyncEvent)
                    || alias_events
                        .iter()
                        .any(|alias| s.subscribes_to(alias, PluginMode::AsyncEvent))
            })
            .collect();
        if matching.is_empty() {
            return 0;
        }
        let Ok(json_bytes) = serde_json::to_vec(envelope) else {
            return 0;
        };

        let mut delivered = 0usize;
        for spec in matching {
            match self.deliver_one(spec, envelope, &json_bytes).await {
                Ok(_) => delivered += 1,
                Err(err) => {
                    eprintln!(
                        "[locktender] plugin `{}` on event `{}` failed: {err}",
                        spec.name, envelope.event
                    );
                }
            }
        }
        delivered
    }

    /// Evaluates all synchronous `mode = "policy_gate"` plugins subscribed to `event_name` (e.g. `pre_land`).
    pub async fn evaluate_policy_gate(&self, envelope: &PluginEventEnvelope) -> PolicyGateVerdict {
        let gates: Vec<&PluginSpec> = self
            .specs
            .iter()
            .filter(|s| s.subscribes_to(&envelope.event, PluginMode::PolicyGate))
            .collect();
        if gates.is_empty() {
            return PolicyGateVerdict::default();
        }
        let Ok(json_bytes) = serde_json::to_vec(envelope) else {
            return PolicyGateVerdict::default();
        };

        for spec in gates {
            match self.deliver_one(spec, envelope, &json_bytes).await {
                Ok(stdout) => {
                    let trimmed = stdout.trim();
                    match serde_json::from_str::<PolicyGateVerdict>(trimmed) {
                        Ok(verdict) => {
                            if !verdict.allow {
                                return verdict;
                            }
                        }
                        Err(parse_err) => {
                            let detail = if trimmed.is_empty() {
                                "empty stdout (expected JSON `{\"allow\":true|false}`)".to_owned()
                            } else {
                                format!("invalid JSON stdout: {parse_err}")
                            };
                            eprintln!(
                                "[locktender] policy_gate `{}` on `{}` protocol error: {detail}",
                                spec.name, envelope.event
                            );
                            if spec.on_error == PluginErrorPolicy::Deny {
                                return PolicyGateVerdict {
                                    allow: false,
                                    reason: Some(format!(
                                        "policy_gate `{}` returned {detail}",
                                        spec.name
                                    )),
                                };
                            }
                        }
                    }
                }
                Err(err) => {
                    eprintln!(
                        "[locktender] policy_gate `{}` on `{}` error: {err}",
                        spec.name, envelope.event
                    );
                    if spec.on_error == PluginErrorPolicy::Deny {
                        return PolicyGateVerdict {
                            allow: false,
                            reason: Some(format!("policy_gate `{}` failed: {err}", spec.name)),
                        };
                    }
                }
            }
        }
        PolicyGateVerdict::default()
    }

    /// Executes a single `PluginSpec` directly against `envelope`, capturing timing, `stdout`,
    /// and (for `PolicyGate` plugins) validating the JSON `PolicyGateVerdict` contract.
    pub async fn test_plugin(
        &self,
        spec: &PluginSpec,
        envelope: &PluginEventEnvelope,
    ) -> PluginTestReport {
        let started = std::time::Instant::now();
        let json_bytes = match serde_json::to_vec(envelope) {
            Ok(b) => b,
            Err(err) => {
                return PluginTestReport {
                    plugin: spec.name.clone(),
                    event: envelope.event.clone(),
                    mode: spec.mode,
                    ok: false,
                    elapsed_ms: started.elapsed().as_millis() as u64,
                    stdout: String::new(),
                    verdict: None,
                    error: Some(format!("failed to serialize envelope: {err}")),
                };
            }
        };
        match self.deliver_one(spec, envelope, &json_bytes).await {
            Ok(stdout) => {
                let elapsed_ms = started.elapsed().as_millis() as u64;
                if spec.mode == PluginMode::PolicyGate {
                    match serde_json::from_str::<PolicyGateVerdict>(stdout.trim()) {
                        Ok(verdict) => PluginTestReport {
                            plugin: spec.name.clone(),
                            event: envelope.event.clone(),
                            mode: spec.mode,
                            ok: true,
                            elapsed_ms,
                            stdout,
                            verdict: Some(verdict),
                            error: None,
                        },
                        Err(parse_err) => PluginTestReport {
                            plugin: spec.name.clone(),
                            event: envelope.event.clone(),
                            mode: spec.mode,
                            ok: false,
                            elapsed_ms,
                            stdout,
                            verdict: None,
                            error: Some(format!(
                                "policy_gate protocol error: expected JSON {{\"allow\":true|false,\"reason\":...}}: {parse_err}"
                            )),
                        },
                    }
                } else {
                    PluginTestReport {
                        plugin: spec.name.clone(),
                        event: envelope.event.clone(),
                        mode: spec.mode,
                        ok: true,
                        elapsed_ms,
                        stdout,
                        verdict: None,
                        error: None,
                    }
                }
            }
            Err(err) => PluginTestReport {
                plugin: spec.name.clone(),
                event: envelope.event.clone(),
                mode: spec.mode,
                ok: false,
                elapsed_ms: started.elapsed().as_millis() as u64,
                stdout: String::new(),
                verdict: None,
                error: Some(err.to_string()),
            },
        }
    }

    async fn deliver_one(
        &self,
        spec: &PluginSpec,
        envelope: &PluginEventEnvelope,
        json_bytes: &[u8],
    ) -> Result<String, AdapterError> {
        let timeout = Duration::from_secs(spec.timeout_secs.max(1));

        if let Some(ref cmd_str) = spec.cmd {
            let mut cmd = Command::new("/bin/sh");
            cmd.arg("-c")
                .arg(cmd_str)
                .envs(&spec.env)
                .env("LOCKTENDER_EVENT", &envelope.event)
                .env("LOCKTENDER_REPO", &envelope.repo)
                .env("LOCKTENDER_TARGET_BRANCH", &envelope.target_branch)
                .env("LOCKTENDER_PRIORITY", &envelope.priority)
                .env("LOCKTENDER_SUBJECT", &envelope.subject)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            #[cfg(unix)]
            cmd.process_group(0);
            cmd.kill_on_drop(true);

            let mut child = cmd.spawn().map_err(|e| {
                AdapterError::Forge(format!("failed to spawn plugin `{}`: {e}", spec.name))
            })?;
            let pgid = child.id();
            let io_deadline = tokio::time::Instant::now() + timeout;
            if let Some(mut stdin) = child.stdin.take() {
                let write_fut = async {
                    let _ = stdin.write_all(json_bytes).await;
                    let _ = stdin.shutdown().await;
                };
                if tokio::time::timeout_at(io_deadline, write_fut)
                    .await
                    .is_err()
                {
                    kill_plugin_process_group(pgid).await;
                    return Err(AdapterError::Forge(format!(
                        "plugin `{}` timed out writing stdin after {:?}",
                        spec.name, timeout
                    )));
                }
            }
            let out = match tokio::time::timeout_at(io_deadline, child.wait_with_output()).await {
                Ok(res) => res,
                Err(_) => {
                    kill_plugin_process_group(pgid).await;
                    return Err(AdapterError::Forge(format!(
                        "plugin `{}` timed out after {:?}",
                        spec.name, timeout
                    )));
                }
            }
            .map_err(|e| AdapterError::Forge(format!("plugin `{}` wait failed: {e}", spec.name)))?;

            let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
            if !out.status.success() {
                let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
                return Err(AdapterError::Forge(format!(
                    "exit {:?}: {} {}",
                    out.status.code(),
                    stderr,
                    stdout
                )));
            }
            return Ok(stdout);
        }

        if let Some(ref raw_url) = spec.webhook_url {
            let Some(ref client) = self.http else {
                return Err(AdapterError::Forge(
                    "webhook HTTP client unavailable".into(),
                ));
            };
            let url = expand_env_placeholders(raw_url, &spec.env);
            let body = render_webhook_body(
                spec.body_template.as_deref(),
                &spec.env,
                envelope,
                json_bytes,
            );
            let mut req = client
                .post(&url)
                .timeout(timeout)
                .header("content-type", "application/json")
                .header("x-locktender-event", &envelope.event);
            for (hdr_name, hdr_tpl) in &spec.headers {
                let hdr_val = expand_env_placeholders(hdr_tpl, &spec.env);
                req = req.header(hdr_name.as_str(), hdr_val);
            }
            let resp = req
                .body(body)
                .send()
                .await
                .map_err(|e| AdapterError::Forge(format!("webhook POST failed: {e}")))?;
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(AdapterError::Forge(format!(
                    "webhook POST returned {status}: {text}"
                )));
            }
            return Ok(text);
        }

        Ok(String::new())
    }
}

async fn kill_plugin_process_group(pgid: Option<u32>) {
    #[cfg(unix)]
    if let Some(pid) = pgid {
        unsafe {
            let _ = libc::kill(-(pid as i32), libc::SIGTERM);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        unsafe {
            let _ = libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
    #[cfg(not(unix))]
    let _ = pgid;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use tempfile::TempDir;

    const TS_SDK: &str = include_str!("../../../sdk/ts/locktender-plugin.ts");

    /// Field names of `export interface <name>` in the TS SDK at `indent` spaces (2 = top level,
    /// 4 = inline object members such as `ConfigAdvicePayload.advice[]`).
    fn ts_interface_fields(name: &str, indent: usize) -> BTreeSet<String> {
        let header = format!("export interface {name} {{");
        let body = TS_SDK
            .split_once(&header)
            .unwrap_or_else(|| panic!("`{name}` missing from sdk/ts/locktender-plugin.ts"))
            .1;
        let body = &body[..body.find("\n}").expect("interface end")];
        body.lines()
            .filter(|l| l.len() > indent && l[..indent].trim().is_empty())
            .filter(|l| !l.as_bytes()[indent].is_ascii_whitespace())
            .filter_map(|l| l.trim().split_once(':').map(|(k, _)| k))
            .filter(|k| !k.starts_with('['))
            .map(|k| k.trim_end_matches('?').to_owned())
            .collect()
    }

    fn keys(value: &serde_json::Value) -> BTreeSet<String> {
        value
            .as_object()
            .expect("payload object")
            .keys()
            .cloned()
            .collect()
    }

    #[test]
    fn sample_and_engine_payloads_match_the_typescript_sdk() {
        let cases = [
            ("batch.started", "BatchStartedPayload"),
            ("batch.landed", "BatchLandedPayload"),
            ("batch.land_rejected", "BatchLandRejectedPayload"),
            ("pr.conflict", "PrRejectedConflictPayload"),
            ("pr.ci_failed", "PrCiFailedPayload"),
            ("pr.rejected", "PrCiFailedPayload"),
            ("open_pr.auto_updated", "OpenPrAutoUpdatedPayload"),
            ("flaky.quarantined", "FlakyQuarantinedPayload"),
            ("flaky.main_flake", "MainFlakePayload"),
            ("flaky.main_flake_resolved", "MainFlakeResolvedPayload"),
            ("config.advice", "ConfigAdvicePayload"),
            ("pre_land", "PreLandPayload"),
        ];
        for (event, iface) in cases {
            let env = sample_event_envelope(event, "acme/repo", "main", 1);
            assert_eq!(keys(&env.payload), ts_interface_fields(iface, 2), "{event}");
        }
        let advice = sample_event_envelope("config.advice", "acme/repo", "main", 1);
        assert_eq!(
            keys(&advice.payload["advice"][0]),
            ts_interface_fields("ConfigAdvicePayload", 4)
        );

        // Discriminants the TS unions narrow on.
        let conflict = sample_event_envelope("pr.conflict", "acme/repo", "main", 1);
        assert_eq!(conflict.payload["kind"], "conflict");
        assert!(conflict.payload["reason"]["MergeConflict"].is_object());
        let ci = sample_event_envelope("pr.ci_failed", "acme/repo", "main", 1);
        assert_eq!(ci.payload["kind"], "gate_failed");
        assert!(ci.payload["conflicting_files"].is_null());
        assert!(ci.payload["reason"]["CiFailed"]["log_tail"].is_string());
        let started = sample_event_envelope("batch.started", "acme/repo", "main", 1);
        assert_eq!(started.payload["profile"], "full");

        // Emitted only by the open-PR watcher (no fixture).
        let files = vec!["src/a.rs".to_owned()];
        let open = payload_json(&OpenPrConflictPayload::new(7, "feat/x", None, &files));
        assert_eq!(keys(&open), ts_interface_fields("OpenPrConflictPayload", 2));
        assert_eq!(open["kind"], "open_pr_conflict");
    }

    #[tokio::test]
    async fn reference_orca_plugin_script_and_policy_gate_work_over_json_stdin() {
        let tmp = TempDir::new().unwrap();
        let fake_orca = tmp.path().join("fake-orca.sh");
        let captured_args = tmp.path().join("orca_args.txt");
        let captured_body = tmp.path().join("orca_body.txt");

        std::fs::write(
            &fake_orca,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{}\"\ncat > \"{}\"\necho '{{\"messageId\":\"msg_plugin_1\"}}'\n",
                captured_args.display(),
                captured_body.display(),
            ),
        )
        .unwrap();
        let mut perms = std::fs::metadata(&fake_orca).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&fake_orca, perms).unwrap();

        let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let orca_plugin_script = repo_root.join("plugins/orca/index.ts");

        let mut env = BTreeMap::new();
        env.insert(
            "LOCKTENDER_ORCA_BIN".into(),
            fake_orca.to_string_lossy().into_owned(),
        );
        env.insert("LOCKTENDER_ORCA_FROM".into(), "term_pf_plugin".into());
        env.insert("LOCKTENDER_ORCA_TO".into(), "run:run_target_42".into());

        let host = PluginHost::new(vec![
            PluginSpec {
                name: "orca-script".into(),
                events: vec!["batch.landed".into(), "pr.rejected".into()],
                mode: PluginMode::AsyncEvent,
                cmd: Some(orca_plugin_script.to_string_lossy().into_owned()),
                webhook_url: None,
                headers: BTreeMap::new(),
                body_template: None,
                required_env: vec!["LOCKTENDER_ORCA_TO".into()],
                env,
                timeout_secs: 10,
                on_error: PluginErrorPolicy::Warn,
            },
            PluginSpec {
                name: "friday-freeze".into(),
                events: vec!["pre_land".into()],
                mode: PluginMode::PolicyGate,
                cmd: Some("cat >/dev/null && printf '{\"allow\":false,\"reason\":\"Friday deploy freeze\"}'".into()),
                webhook_url: None,
                headers: BTreeMap::new(),
                body_template: None,
                required_env: Vec::new(),
                env: BTreeMap::new(),
                timeout_secs: 5,
                on_error: PluginErrorPolicy::Deny,
            },
        ]);

        let landed = PluginEventEnvelope {
            schema_version: 1,
            event: "batch.landed".into(),
            timestamp: 1_765_942_000,
            repo: "acme/app".into(),
            target_branch: "main".into(),
            priority: "high".into(),
            subject: "[locktender:landed] batch #9 -> main a1b2c3d4".into(),
            markdown_body: "Landed branches:\n- `feat/go-api`\n- quotes \"ok\" & $SAFE".into(),
            payload: serde_json::json!({ "batch_id": 9, "branches": ["feat/go-api"] }),
        };

        let count = host.emit_event(&landed).await;
        assert_eq!(count, 1);

        let args = std::fs::read_to_string(&captured_args).unwrap();
        assert!(args.contains("run:run_target_42"));
        assert!(args.contains("term_pf_plugin"));
        assert!(args.contains("[locktender:landed] batch #9 -> main a1b2c3d4"));
        let body = std::fs::read_to_string(&captured_body).unwrap();
        assert!(body.contains("`feat/go-api`"));
        assert!(body.contains("$SAFE"));

        let gate_env = PluginEventEnvelope {
            event: "pre_land".into(),
            ..landed
        };
        let verdict = host.evaluate_policy_gate(&gate_env).await;
        assert!(!verdict.allow);
        assert_eq!(verdict.reason.as_deref(), Some("Friday deploy freeze"));
    }

    #[tokio::test]
    async fn conflict_router_separates_agent_auto_rebase_from_human_notifications() {
        let tmp = tempfile::TempDir::new().unwrap();
        let agent_out = tmp.path().join("agent_rebase.txt");
        let human_out = tmp.path().join("human_notify.txt");

        let repo_root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let router_script = repo_root.join("plugins/conflict-router/index.ts");

        let mut env = BTreeMap::new();
        env.insert(
            "LOCKTENDER_AGENT_CONFLICT_CMD".into(),
            format!(
                "printf 'AGENT:%s:%s\\n' \"$LOCKTENDER_AUTHOR\" \"$LOCKTENDER_BRANCH\" >> \"{}\"",
                agent_out.display()
            ),
        );
        env.insert(
            "LOCKTENDER_HUMAN_NOTIFY_CMD".into(),
            format!("cat >> \"{}\"", human_out.display()),
        );

        let host = PluginHost::new(vec![PluginSpec {
            name: "conflict-router".into(),
            events: vec!["pr.conflict".into()],
            mode: PluginMode::AsyncEvent,
            cmd: Some(router_script.to_string_lossy().into_owned()),
            webhook_url: None,
            headers: BTreeMap::new(),
            body_template: None,
            required_env: Vec::new(),
            env,
            timeout_secs: 5,
            on_error: PluginErrorPolicy::Warn,
        }]);

        // 1. Agent branch (`agent/feat-auth` by `claude-bot`) -> triggers `LOCKTENDER_AGENT_CONFLICT_CMD`, NOT human notify!
        let agent_conflict = PluginEventEnvelope {
            schema_version: 1,
            event: "pr.conflict".into(),
            timestamp: 1_765_950_000,
            repo: "corp/app".into(),
            target_branch: "main".into(),
            priority: "normal".into(),
            subject: "[locktender:conflict] agent/feat-auth".into(),
            markdown_body: "conflict".into(),
            payload: serde_json::json!({
                "pr": 11,
                "branch": "agent/feat-auth",
                "author": "claude-bot",
                "conflicting_files": ["src/auth.rs"],
            }),
        };
        assert_eq!(
            host.emit_event_with_aliases(&agent_conflict, &["pr.rejected"])
                .await,
            1
        );
        assert!(agent_out.exists());
        assert!(!human_out.exists());
        assert!(
            std::fs::read_to_string(&agent_out)
                .unwrap()
                .contains("AGENT:claude-bot:agent/feat-auth")
        );

        // 2. Human branch (`feature/payments` by `alice`) -> notifies human with @alice & file list, never touches agent hook!
        let human_conflict = PluginEventEnvelope {
            payload: serde_json::json!({
                "pr": 12,
                "branch": "feature/payments",
                "author": "alice",
                "conflicting_files": ["src/billing/invoice.rs", "Cargo.lock"],
            }),
            ..agent_conflict
        };
        assert_eq!(
            host.emit_event_with_aliases(&human_conflict, &["pr.rejected"])
                .await,
            1
        );
        let human_msg = std::fs::read_to_string(&human_out).unwrap();
        assert!(human_msg.contains("@alice"));
        assert!(human_msg.contains("src/billing/invoice.rs"));
        assert!(human_msg.contains("git merge origin/main"));
    }

    #[tokio::test]
    async fn policy_gate_fails_closed_on_empty_or_corrupt_stdout_and_timeout_kills_process_group() {
        let tmp = tempfile::TempDir::new().unwrap();
        let pid_file = tmp.path().join("plugin_grandchild.pid");

        let host = PluginHost::new(vec![
            PluginSpec {
                name: "corrupt-deny-gate".into(),
                events: vec!["pre_land".into()],
                mode: PluginMode::PolicyGate,
                cmd: Some("cat >/dev/null && printf 'NOT_JSON'".into()),
                webhook_url: None,
                headers: BTreeMap::new(),
                body_template: None,
                required_env: Vec::new(),
                env: BTreeMap::new(),
                timeout_secs: 2,
                on_error: PluginErrorPolicy::Deny,
            },
            PluginSpec {
                name: "hung-async-plugin".into(),
                events: vec!["batch.started".into()],
                mode: PluginMode::AsyncEvent,
                cmd: Some(format!(
                    "cat >/dev/null && (sleep 30 & echo $! > \"{}\") && sleep 30",
                    pid_file.display()
                )),
                webhook_url: None,
                headers: BTreeMap::new(),
                body_template: None,
                required_env: Vec::new(),
                env: BTreeMap::new(),
                timeout_secs: 1,
                on_error: PluginErrorPolicy::Warn,
            },
        ]);

        let gate_env = PluginEventEnvelope {
            schema_version: 1,
            event: "pre_land".into(),
            timestamp: 100,
            repo: "corp/app".into(),
            target_branch: "main".into(),
            priority: "normal".into(),
            subject: "pre_land".into(),
            markdown_body: String::new(),
            payload: serde_json::json!({}),
        };
        let verdict = host.evaluate_policy_gate(&gate_env).await;
        assert!(
            !verdict.allow,
            "PolicyGate with on_error=Deny MUST fail-closed on invalid/empty JSON stdout"
        );

        let async_env = PluginEventEnvelope {
            event: "batch.started".into(),
            ..gate_env
        };
        let start = std::time::Instant::now();
        host.spawn_event(async_env);
        assert!(
            start.elapsed() < Duration::from_millis(200),
            "spawn_event must never block the caller"
        );
        host.flush().await;

        let grandchild_pid: i32 = std::fs::read_to_string(&pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let alive = unsafe { libc::kill(grandchild_pid, 0) == 0 };
        assert!(
            !alive,
            "timed-out plugin process group and grandchildren must be killed"
        );
    }

    #[tokio::test]
    async fn declarative_webhook_expands_headers_and_json_escapes_body_template() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(String::new()));
        let captured_srv = Arc::clone(&captured);

        let srv = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                *captured_srv.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).into_owned();
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    .await;
            }
        });

        let mut env = BTreeMap::new();
        env.insert("DEMO_AUTH_TOKEN".into(), "tok-xyz-123".into());
        env.insert("DEMO_CHAT_ID".into(), "-100123456".into());
        let mut headers = BTreeMap::new();
        headers.insert("Authorization".into(), "Bearer ${DEMO_AUTH_TOKEN}".into());

        let spec = PluginSpec {
            name: "zero-code-chat".into(),
            events: vec!["pr.conflict".into()],
            mode: PluginMode::AsyncEvent,
            cmd: None,
            webhook_url: Some(format!("http://{addr}/notify")),
            headers,
            body_template: Some(
                r#"{"chat_id":"${DEMO_CHAT_ID}","text":"{{subject}}\n{{markdown_body}}","event":"{{event}}"}"#.into(),
            ),
            required_env: vec!["DEMO_AUTH_TOKEN".into(), "DEMO_CHAT_ID".into()],
            env,
            timeout_secs: 5,
            on_error: PluginErrorPolicy::Warn,
        };
        let host = PluginHost::new(vec![spec.clone()]);
        let mut envelope = sample_event_envelope("pr.conflict", "corp/app", "main", 1_765_960_000);
        // Must NEVER expand `${DEMO_AUTH_TOKEN}` inside untrusted PR subject!
        envelope.subject = "conflict with \"quotes\" & \\slash ${DEMO_AUTH_TOKEN}".into();

        let report = host.test_plugin(&spec, &envelope).await;
        srv.await.unwrap();
        assert!(report.ok, "webhook test report failed: {:?}", report.error);

        let raw_http = captured.lock().unwrap().clone();
        assert!(
            raw_http
                .to_ascii_lowercase()
                .contains("authorization: bearer tok-xyz-123"),
            "missing expanded Authorization header in:\n{raw_http}"
        );
        let (_, body_str) = raw_http.split_once("\r\n\r\n").unwrap();
        let parsed: serde_json::Value = serde_json::from_str(body_str)
            .unwrap_or_else(|e| panic!("body_template produced invalid JSON `{body_str}`: {e}"));
        assert_eq!(parsed["chat_id"], "-100123456");
        assert_eq!(parsed["event"], "pr.conflict");
        assert!(
            parsed["text"]
                .as_str()
                .unwrap()
                .contains("conflict with \"quotes\" & \\slash ${DEMO_AUTH_TOKEN}"),
            "untrusted subject must preserve literal ${{...}} without env expansion"
        );
    }

    #[test]
    fn body_template_never_rescans_substituted_pr_text_for_placeholders() {
        let mut env = BTreeMap::new();
        env.insert("GITHUB_TOKEN".into(), "ghs_secret".into());
        let mut envelope = sample_event_envelope("pr.conflict", "corp/app", "main", 1_765_960_000);
        envelope.subject = "evil {{payload}} {{markdown_body}} ${GITHUB_TOKEN}".into();
        envelope.markdown_body = "body {{subject}}".into();
        let tpl =
            r#"{"title":"{{subject}}","md":"{{markdown_body}}","p":{{payload}},"x":"{{unknown}}"}"#;
        let body = render_webhook_body(Some(tpl), &env, &envelope, b"{}");
        let body_str = String::from_utf8(body).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&body_str)
            .unwrap_or_else(|e| panic!("invalid JSON `{body_str}`: {e}"));
        assert_eq!(
            parsed["title"],
            "evil {{payload}} {{markdown_body}} ${GITHUB_TOKEN}"
        );
        assert_eq!(parsed["md"], "body {{subject}}");
        assert_eq!(parsed["x"], "{{unknown}}");
        assert_eq!(parsed["p"], envelope.payload);
        assert!(!body_str.contains("ghs_secret"));
    }
}
