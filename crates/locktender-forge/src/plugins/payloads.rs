//! Plugin wire protocol: the event envelope, typed event payloads, the envelope JSON Schema and
//! sample envelopes.

use serde::{Deserialize, Serialize};

use locktender_core::{BatchId, PrNumber, RejectionReason, RunProfile, SlotId, UnixSecs};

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    const TS_SDK: &str = include_str!("../../../../sdk/ts/locktender-plugin.ts");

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
}
