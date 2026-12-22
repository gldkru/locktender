//! Universal Subprocess (`JSON-over-stdin`) & HTTP Webhook Plugin Host (`RFC 0008` Section 2).
//!
//! Decouples the core merge-queue orchestrator from external agent harnesses (`orca`, `agy`,
//! `claude`, `codex`), issue trackers (`Linear`, `Jira`), chat systems, and deploy-freeze policy
//! gates. Faults or timeouts in `on_error = "warn"` plugins are isolated and never stall merges.

mod host;
mod payloads;
mod template;

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

pub use host::{PluginHost, PluginTestReport, PolicyGateVerdict};
pub use payloads::{
    BatchLandRejectedPayload, BatchLandedPayload, BatchStartedPayload, ConfigAdviceItem,
    ConfigAdvicePayload, FlakyQuarantinedPayload, MainFlakePayload, MainFlakeResolvedPayload,
    OpenPrAutoUpdatedPayload, OpenPrConflictPayload, PluginEventEnvelope, PrRejectedPayload,
    PreLandPayload, payload_json, plugin_envelope_json_schema, sample_event_envelope,
};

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
