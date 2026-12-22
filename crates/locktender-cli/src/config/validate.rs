//! Checks applied while loading an `AppConfig`, one function per config section, and the
//! `locktender check-config` findings that loading does not enforce.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::bail;
use locktender_core::{ConflictResolveStrategy, validate_glob_pattern};
use locktender_flaky::{FlakyConfig, LanguageRegistry};
use locktender_forge::plugins::PluginSpec;

use super::{AppConfig, QueueSection, RepoSection, RunnerSection};
use crate::scopes::{ScopeConfig, validate_scopes_config};

/// Top-level keys that only a host config may set.
const HOST_ONLY_KEYS: [&str; 2] = ["include_configs", "webhooks"];

/// Rejects unsupported top-level keys and host-only keys in a project file.
pub(super) fn check_top_level_keys(
    table: &toml::Table,
    path: &Path,
    host_project: bool,
) -> anyhow::Result<()> {
    if table.contains_key("repos") {
        bail!(
            "`[[repos]]` in {} is no longer supported: list one file per project in a host config's `include_configs` (docs/OPERATIONS.md#several-projects-on-one-host)",
            path.display()
        );
    }
    for key in HOST_ONLY_KEYS {
        if table.contains_key(key) && (host_project || key == "include_configs") {
            bail!(
                "`{key}` in {} belongs to the host config (a file without `[repo]`), not to a project file (docs/OPERATIONS.md#several-projects-on-one-host)",
                path.display()
            );
        }
    }
    Ok(())
}

/// Checks `[repo]`.
pub(super) fn check_repo(repo: &RepoSection, path: &Path) -> anyhow::Result<()> {
    if !matches!(
        repo.forge.to_ascii_lowercase().as_str(),
        "git" | "github" | "gitlab" | "external"
    ) {
        bail!(
            "invalid `[repo] forge = {:?}` in {} (expected `\"git\"`, `\"github\"`, `\"gitlab\"`, or `\"external\"`)",
            repo.forge,
            path.display()
        );
    }
    if repo.git_timeout_secs == 0 {
        bail!(
            "`[repo] git_timeout_secs` in {} must be at least 1",
            path.display()
        );
    }
    if repo.forge.eq_ignore_ascii_case("external")
        && (repo.external_forge.list_prs_cmd.trim().is_empty()
            || repo.external_forge.reject_pr_cmd.trim().is_empty())
    {
        bail!(
            "`[repo] forge = \"external\"` in {} requires non-empty `[repo.external_forge] list_prs_cmd` and `reject_pr_cmd`",
            path.display()
        );
    }
    Ok(())
}

/// Checks `[runner]`.
pub(super) fn check_runner(runner: &RunnerSection, path: &Path) -> anyhow::Result<()> {
    if !matches!(
        runner.backend.as_str(),
        "local_slots" | "docker_slots" | "external_ci"
    ) {
        bail!(
            "invalid `[runner] backend = {:?}` in {} (expected `\"local_slots\"`, `\"docker_slots\"`, or `\"external_ci\"`)",
            runner.backend,
            path.display()
        );
    }
    if runner.backend == "docker_slots" && runner.docker.image.trim().is_empty() {
        bail!(
            "`[runner] backend = \"docker_slots\"` in {} requires `[runner.docker] image = \"...\"`",
            path.display()
        );
    }
    if runner.backend == "external_ci"
        && (runner.external.start_cmd.trim().is_empty()
            || runner.external.poll_cmd.trim().is_empty())
    {
        bail!(
            "`[runner] backend = \"external_ci\"` in {} requires non-empty `[runner.external] start_cmd` and `poll_cmd`",
            path.display()
        );
    }
    Ok(())
}

/// Checks that every `[[plugins]]` entry has a name, events and a driver.
pub(super) fn check_plugin_drivers(plugins: &[PluginSpec], path: &Path) -> anyhow::Result<()> {
    for plugin in plugins {
        if plugin.name.trim().is_empty() || plugin.events.is_empty() {
            bail!(
                "invalid `[[plugins]]` entry in {}: `name` and `events` must be non-empty",
                path.display()
            );
        }
        let has_driver = plugin.cmd.as_deref().is_some_and(|s| !s.trim().is_empty())
            || plugin
                .webhook_url
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
        if !has_driver {
            bail!(
                "plugin `{}` in {} must specify `cmd` or `webhook_url`",
                plugin.name,
                path.display()
            );
        }
    }
    Ok(())
}

/// Checks `[queue]` globs and conflict resolvers.
pub(super) fn check_queue(queue: &QueueSection, path: &Path) -> anyhow::Result<()> {
    for pat in &queue.global_trigger_paths {
        if let Err(reason) = validate_glob_pattern(pat) {
            bail!(
                "invalid `[queue] global_trigger_paths` glob in {}: {reason}",
                path.display()
            );
        }
    }
    for pat in &queue.fast_track_paths {
        if let Err(reason) = validate_glob_pattern(pat) {
            bail!(
                "invalid `[queue] fast_track_paths` glob in {}: {reason}",
                path.display()
            );
        }
    }
    for resolver in &queue.conflict_resolvers {
        if resolver.name.trim().is_empty() || resolver.paths.is_empty() {
            bail!(
                "`[[queue.conflict_resolvers]]` entry in {} requires non-empty `name` and `paths`",
                path.display()
            );
        }
        for pat in &resolver.paths {
            if let Err(reason) = validate_glob_pattern(pat) {
                bail!(
                    "conflict resolver `{}` in {} has invalid path glob: {reason}",
                    resolver.name,
                    path.display()
                );
            }
        }
        if resolver.strategy == ConflictResolveStrategy::Regenerate
            && resolver.cmd.as_deref().is_none_or(|c| c.trim().is_empty())
        {
            bail!(
                "conflict resolver `{}` in {} uses `strategy = \"regenerate\"` and requires a non-empty `cmd`",
                resolver.name,
                path.display()
            );
        }
    }
    Ok(())
}

/// Checks `[scopes.*]`.
pub(super) fn check_scopes(
    scopes: &BTreeMap<String, ScopeConfig>,
    path: &Path,
) -> anyhow::Result<()> {
    let (scope_errors, _) = validate_scopes_config(scopes);
    if !scope_errors.is_empty() {
        bail!(
            "invalid `[scopes.*]` in {}: {}",
            path.display(),
            scope_errors.join("; ")
        );
    }
    Ok(())
}

/// Checks that the `[flaky]` language packs load.
pub(super) fn check_flaky(flaky: &FlakyConfig, path: &Path) -> anyhow::Result<()> {
    if let Err(err) = LanguageRegistry::from_config(
        flaky.languages_dir.as_deref(),
        &flaky.custom_failure_prefixes,
    ) {
        bail!(
            "invalid `[flaky] languages_dir` in {}: {err}",
            path.display()
        );
    }
    Ok(())
}

/// Checks that every `[[plugins]]` entry has its `required_env`.
pub(super) fn check_plugin_env(plugins: &[PluginSpec], path: &Path) -> anyhow::Result<()> {
    for plugin in plugins {
        if plugin.name.trim().is_empty() {
            bail!(
                "`[[plugins]]` entry in {} requires a non-empty `name`",
                path.display()
            );
        }
        if plugin.cmd.as_deref().is_none_or(|c| c.trim().is_empty())
            && plugin
                .webhook_url
                .as_deref()
                .is_none_or(|u| u.trim().is_empty())
        {
            bail!(
                "plugin `{}` in {} must configure either `cmd` or `webhook_url`",
                plugin.name,
                path.display()
            );
        }
        for req_key in &plugin.required_env {
            let key = req_key.trim();
            if key.is_empty() {
                continue;
            }
            let in_cfg = plugin.env.get(key).is_some_and(|v| !v.trim().is_empty());
            let in_host = std::env::var(key).is_ok_and(|v| !v.trim().is_empty());
            if !in_cfg && !in_host {
                bail!(
                    "plugin `{}` in {} requires environment variable `{key}` (set it in `[[plugins]] env` or host environment)",
                    plugin.name,
                    path.display()
                );
            }
        }
    }
    Ok(())
}

/// A `locktender check-config` finding that `AppConfig::from_file` deliberately does not enforce, so a
/// running daemon (and its hot reload) keeps working on existing deployments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigFinding {
    Warning(String),
    /// Makes `locktender check-config` exit non-zero.
    Error(String),
}

impl AppConfig {
    /// `locktender check-config` finding for `regenerate` resolvers that would run on the daemon host as the
    /// daemon's own uid (no `docker_slots` sandbox): an error when
    /// `[open_prs]` auto-regenerates unreviewed same-repo branches, otherwise a warning.
    pub fn regenerate_isolation_finding(&self) -> Option<ConfigFinding> {
        let regenerate_configured = self
            .queue
            .conflict_resolvers
            .iter()
            .any(|r| r.strategy == ConflictResolveStrategy::Regenerate);
        if !regenerate_configured || self.to_engine_settings().regen_sandbox.is_some() {
            return None;
        }
        let msg = format!(
            "`strategy = \"regenerate\"` resolvers run on the daemon host as the daemon's own uid under `backend = {:?}`: \
             they can read its environment (`/proc/$PPID/environ`, forge tokens), `~/.ssh`, and `bare.git/config`. \
             Fine for trusted contributors only; untrusted contributors require `backend = \"docker_slots\"`",
            self.runner.backend
        );
        if self.open_prs.enabled && self.open_prs.auto_resolve_generated {
            Some(ConfigFinding::Error(format!(
                "{msg}; required with `[open_prs] auto_resolve_generated`, which regenerates unreviewed open-PR branches"
            )))
        } else {
            Some(ConfigFinding::Warning(msg))
        }
    }

    /// `locktender check-config` warning naming the experimental (Tier 2) features in use, if any.
    pub fn tier2_experimental_finding(&self) -> Option<String> {
        let mut features = Vec::new();
        let backend = self.runner.backend.to_ascii_lowercase();
        if matches!(
            backend.as_str(),
            "docker_slots" | "remote_slots" | "external_ci"
        ) {
            features.push(format!("backend = {:?}", self.runner.backend));
        }
        let forge = self.repo.forge.to_ascii_lowercase();
        if matches!(forge.as_str(), "github" | "gitlab" | "external") {
            if self.open_prs.enabled {
                features.push(format!("`[open_prs]` with forge = {:?}", self.repo.forge));
            }
            if !self.queue.conflict_resolvers.is_empty() {
                features.push(format!(
                    "auto conflict resolvers with forge = {:?}",
                    self.repo.forge
                ));
            }
        }
        (!features.is_empty()).then(|| {
            format!(
                "experimental (Tier 2): {}; supported production profile is private repo, local_slots, no fork PRs — see docs/FAQ_AND_RECIPES.md#support-tiers",
                features.join(", ")
            )
        })
    }
}
