//! Locktender (`locktender`) configuration loader (`RFC 0001` Section 5).

mod convert;
mod host;
mod sections;
mod validate;

pub use host::{DaemonConfig, HostConfig, LoadedProjects, ProjectError, ProjectSet, load_project};
pub use sections::{
    DockerSection, ExternalCiSection, ExternalForgeSection, LabelsSection, OpenPrsSection,
    QueueSection, RemoteSlotSection, RepoSection, RunnerSection, StorageSection, WebhooksSection,
};
pub use validate::ConfigFinding;

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::Context;
use locktender_core::SlotId;
pub use locktender_flaky::FlakyConfig;
use locktender_forge::plugins::PluginSpec;
pub use locktender_resources::{ProfileResourceReq, ResourcesConfig, candidate_batch_slot_pool};
pub use locktender_tui::StageLogConfig;
use serde::{Deserialize, Serialize};

use crate::scopes::ScopeConfig;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub repo: RepoSection,
    pub storage: StorageSection,
    pub queue: QueueSection,
    pub labels: LabelsSection,
    pub runner: RunnerSection,
    #[serde(default)]
    pub scopes: BTreeMap<String, ScopeConfig>,
    #[serde(default)]
    pub flaky: FlakyConfig,
    #[serde(default)]
    pub telemetry: StageLogConfig,
    #[serde(default)]
    pub open_prs: OpenPrsSection,
    #[serde(default)]
    pub webhooks: WebhooksSection,
    #[serde(default)]
    pub plugins: Vec<PluginSpec>,
}

impl AppConfig {
    /// Loads a single-project config: the daemon root (`[repo]` at the top) or a project file.
    pub fn from_file(path: &Path) -> anyhow::Result<Self> {
        Self::load(path, false)
    }

    /// Loads a project file included by a host config; host-only keys are rejected.
    pub fn from_project_file(path: &Path) -> anyhow::Result<Self> {
        Self::load(path, true)
    }

    fn load(path: &Path, host_project: bool) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let table: toml::Table =
            toml::from_str(&raw).with_context(|| format!("invalid TOML in {}", path.display()))?;
        validate::check_top_level_keys(&table, path, host_project)?;
        let mut parsed: Self =
            toml::from_str(&raw).with_context(|| format!("invalid TOML in {}", path.display()))?;
        validate::check_repo(&parsed.repo, path)?;
        validate::check_runner(&parsed.runner, path)?;
        validate::check_plugin_drivers(&parsed.plugins, path)?;
        validate::check_queue(&parsed.queue, path)?;
        validate::check_scopes(&parsed.scopes, path)?;
        validate::check_flaky(&parsed.flaky, path)?;
        validate::check_plugin_env(&parsed.plugins, path)?;
        parsed.runner.resources.remote_slot_ids =
            parsed.runner.remote_slots.iter().map(|r| r.slot).collect();
        // Local slot processes share the daemon's cgroup unless `enforce_cgroup` can actually
        // place them into their own systemd user scopes.
        parsed.runner.resources.slots_run_in_daemon_cgroup =
            parsed.runner.backend.eq_ignore_ascii_case("local_slots")
                && !(parsed.runner.resources.enforce_cgroup
                    && locktender_resources::systemd_user_scope_available());
        let fallback_full = parsed.runner.resources.full.clone();
        parsed.runner.resources.scope_profiles = parsed
            .scopes
            .iter()
            .map(|(name, sc)| (name.clone(), sc.to_profile_req(&fallback_full)))
            .collect();
        Ok(parsed)
    }

    /// `owner/name`, the project's identity in logs and `--repo`.
    pub fn slug(&self) -> String {
        format!("{}/{}", self.repo.owner, self.repo.name)
    }

    /// Every `LOCKTENDER_SLOT_ID` this project may use, including the elastic `max_batch_slots` pool.
    pub fn claimed_slots(&self) -> Vec<SlotId> {
        let mut slots = if self.runner.resources.enabled {
            candidate_batch_slot_pool(
                &self.runner.batch_slots,
                self.runner.fast_slot,
                self.runner.resources.max_batch_slots,
            )
        } else {
            self.runner.batch_slots.clone()
        };
        if let Some(fs) = self.runner.fast_slot
            && !slots.contains(&fs)
        {
            slots.push(fs);
        }
        slots
    }

    /// Settings a running project cannot pick up live (`[repo]`, `[storage]`, `[runner]` except
    /// `[runner.resources]` tuning, and the slot pool): a change means drain and rebuild.
    pub fn restart_key(&self) -> String {
        let mut runner = self.runner.clone();
        runner.resources = ResourcesConfig::default();
        serde_json::json!({
            "repo": self.repo,
            "storage": self.storage,
            "runner": runner,
            "slots": self.claimed_slots(),
        })
        .to_string()
    }
}

#[cfg(test)]
mod tests;
