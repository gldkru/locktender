//! `PluginHost`: subprocess and webhook event delivery, policy gate evaluation, process group
//! cleanup and single-plugin test runs.

use std::process::Stdio;
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::Semaphore;

use super::template::{expand_env_placeholders, render_webhook_body};
use super::{PluginErrorPolicy, PluginEventEnvelope, PluginMode, PluginSpec};
use crate::AdapterError;

static INIT_PLUGIN_TLS: Once = Once::new();

#[allow(deprecated)]
fn ensure_tls_provider() {
    INIT_PLUGIN_TLS.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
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
mod tests;
