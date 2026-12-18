//! Locktender (`locktender`) configuration loader (`RFC 0001` Section 5).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use locktender_core::{
    ConflictResolveStrategy, ConflictResolverRule, MainUpdatePolicy, MergeStrategy, QueueConfig,
    SlotId, validate_glob_pattern,
};
pub use locktender_flaky::FlakyConfig;
use locktender_flaky::LanguageRegistry;
use locktender_forge::LabelMapping;
use locktender_forge::plugins::PluginSpec;
pub use locktender_resources::{ProfileResourceReq, ResourcesConfig, candidate_batch_slot_pool};
use locktender_runner::remote_runner::RemoteSlotNodeConfig;
pub use locktender_tui::StageLogConfig;
use serde::{Deserialize, Serialize};

use crate::engine::EngineSettings;
use crate::scopes::{ScopeConfig, validate_scopes_config};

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
    /// Optional additional per-repository TOML files managed together by a single shared-host broker (`locktender daemon`).
    #[serde(default)]
    pub include_configs: Vec<PathBuf>,
    /// Optional inline additional repositories managed together by a single shared-host broker (`[[repos]]`).
    #[serde(default)]
    pub repos: Vec<AdditionalRepoSpec>,
}

fn default_webhook_debounce_ms() -> u64 {
    1500
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhooksSection {
    pub enabled: bool,
    pub bind: String,
    pub secret_env: String,
    /// Explicit opt-in required to expose an unsigned webhook listener on a non-loopback address.
    pub allow_unsigned: bool,
    /// Per-repository webhook coalescing interval (ms) to prevent burst POST storms from exhausting Forge API quotas.
    #[serde(default = "default_webhook_debounce_ms")]
    pub debounce_ms: u64,
}

impl Default for WebhooksSection {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: "0.0.0.0:9876".into(),
            secret_env: "LOCKTENDER_WEBHOOK_SECRET".into(),
            allow_unsigned: false,
            debounce_ms: default_webhook_debounce_ms(),
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_open_prs_commit_message() -> String {
    "chore(locktender): merge {target_branch} and regenerate files".into()
}

/// Proactive vendor-neutral open-PR/MR drift watcher & generated-file branch auto-updater (`[open_prs]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct OpenPrsSection {
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub auto_resolve_generated: bool,
    #[serde(default = "default_true")]
    pub notify_on_code_conflict: bool,
    /// Optional `-o ci.skip` Git push option when auto-updating same-repo branches (useful on GitLab CI).
    pub push_ci_skip: bool,
    #[serde(default = "default_open_prs_commit_message")]
    pub commit_message: String,
}

impl Default for OpenPrsSection {
    fn default() -> Self {
        Self {
            enabled: false,
            auto_resolve_generated: true,
            notify_on_code_conflict: true,
            push_ci_skip: false,
            commit_message: default_open_prs_commit_message(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdditionalRepoSpec {
    pub forge: Option<String>,
    pub owner: String,
    pub name: String,
    #[serde(default)]
    pub target_branch: Option<String>,
    pub remote_url: String,
    pub root_dir: PathBuf,
    pub batch_slots: Vec<SlotId>,
    #[serde(default)]
    pub fast_slot: Option<SlotId>,
    #[serde(default)]
    pub max_batch_slots: Option<usize>,
    #[serde(default)]
    pub full_cmd: Option<String>,
    #[serde(default)]
    pub fast_cmd: Option<String>,
    #[serde(default)]
    pub max_cores: Option<u32>,
    #[serde(default)]
    pub max_ram_gb: Option<f64>,
    #[serde(default)]
    pub min_cores: Option<u32>,
    #[serde(default)]
    pub min_ram_gb: Option<f64>,
    #[serde(default)]
    pub gitlab_api_base: Option<String>,
    #[serde(default)]
    pub gitlab_project_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepoSection {
    pub forge: String,
    pub owner: String,
    pub name: String,
    pub target_branch: String,
    pub remote_url: String,
    pub poll_interval_secs: u64,
    pub gate_context: String,
    /// Optional GitLab REST API v4 base URL for `forge = "gitlab"` (default `"https://gitlab.com/api/v4"`).
    #[serde(default)]
    pub gitlab_api_base: Option<String>,
    /// Optional GitLab numeric project ID or `group/subgroup/repo` path for `forge = "gitlab"`.
    #[serde(default)]
    pub gitlab_project_id: Option<String>,
    #[serde(default)]
    pub external_forge: ExternalForgeSection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ExternalForgeSection {
    pub fetch_refspecs: Vec<String>,
    pub list_prs_cmd: String,
    pub list_open_prs_cmd: Option<String>,
    pub set_status_cmd: Option<String>,
    pub reject_pr_cmd: String,
    pub comment_pr_cmd: Option<String>,
    pub finalize_pr_cmd: Option<String>,
    pub hook_timeout_secs: u64,
    pub env: BTreeMap<String, String>,
}

impl Default for ExternalForgeSection {
    fn default() -> Self {
        Self {
            fetch_refspecs: Vec::new(),
            list_prs_cmd: String::new(),
            list_open_prs_cmd: None,
            set_status_cmd: None,
            reject_pr_cmd: String::new(),
            comment_pr_cmd: None,
            finalize_pr_cmd: None,
            hook_timeout_secs: 20,
            env: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageSection {
    pub root_dir: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueSection {
    pub max_batch_size: usize,
    pub batch_wait_secs: u64,
    pub aging_points_per_min: u32,
    pub monster_diff_files_threshold: usize,
    pub max_flaky_retries: u32,
    pub main_update_policy: MainUpdatePolicy,
    #[serde(default)]
    pub merge_strategy: MergeStrategy,
    #[serde(default)]
    pub global_trigger_paths: Vec<String>,
    #[serde(default)]
    pub fast_track_paths: Vec<String>,
    /// Automatic generated/lockfile conflict resolvers (`[[queue.conflict_resolvers]]`).
    /// Triggered only when 100% of conflicting files in a PR match configured rules.
    #[serde(default)]
    pub conflict_resolvers: Vec<ConflictResolverRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LabelsSection {
    pub p0: String,
    pub p1: String,
    pub ready: String,
    pub low: String,
    pub fast: String,
    pub rejected: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunnerSection {
    pub backend: String,
    pub batch_slots: Vec<SlotId>,
    pub fast_slot: Option<SlotId>,
    pub full_cmd: String,
    pub fast_cmd: String,
    pub timeout_mins: u64,
    #[serde(default)]
    pub preserve_caches: Vec<String>,
    /// Optional substring patterns that classify a non-zero CI exit (with zero extracted test failures)
    /// as a transient infrastructure hiccup eligible for 1 extra retry (alongside POSIX `exit 75` `EX_TEMPFAIL`).
    #[serde(default)]
    pub transient_infra_patterns: Vec<String>,
    #[serde(default)]
    pub docker: DockerSection,
    #[serde(default)]
    pub external: ExternalCiSection,
    #[serde(default)]
    pub remote_slots: Vec<RemoteSlotSection>,
    #[serde(default)]
    pub resources: ResourcesConfig,
}

/// A `locktender check-config` finding that `AppConfig::from_file` deliberately does not enforce, so a
/// running daemon (and its hot reload) keeps working on existing deployments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigFinding {
    Warning(String),
    /// Makes `locktender check-config` exit non-zero.
    Error(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ExternalCiSection {
    pub push_staging_ref: Option<String>,
    pub cleanup_staging_ref: bool,
    pub poll_interval_secs: u64,
    pub hook_timeout_secs: u64,
    pub start_cmd: String,
    pub poll_cmd: String,
    pub cancel_cmd: Option<String>,
    pub env: BTreeMap<String, String>,
}

impl Default for ExternalCiSection {
    fn default() -> Self {
        Self {
            push_staging_ref: None,
            cleanup_staging_ref: true,
            poll_interval_secs: 10,
            hook_timeout_secs: 30,
            start_cmd: String::new(),
            poll_cmd: String::new(),
            cancel_cmd: None,
            env: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DockerSection {
    pub image: String,
    pub docker_bin: String,
    pub workdir: String,
    pub cache_mount: Option<String>,
    pub shm_size: Option<String>,
    pub network: Option<String>,
    pub map_host_user: bool,
    pub extra_args: Vec<String>,
    pub env_passthrough: Vec<String>,
}

impl Default for DockerSection {
    fn default() -> Self {
        Self {
            image: String::new(),
            docker_bin: "docker".into(),
            workdir: "/workspace".into(),
            cache_mount: Some("/cache".into()),
            shm_size: Some("2g".into()),
            network: None,
            map_host_user: true,
            extra_args: Vec::new(),
            env_passthrough: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteSlotSection {
    pub slot: SlotId,
    pub ssh_host: String,
    pub remote_root: PathBuf,
    #[serde(default)]
    pub enforce_cgroup: bool,
}

impl RemoteSlotSection {
    pub fn to_node_config(&self) -> RemoteSlotNodeConfig {
        RemoteSlotNodeConfig {
            slot: self.slot,
            ssh_host: self.ssh_host.clone(),
            remote_root: self.remote_root.clone(),
            enforce_cgroup: self.enforce_cgroup,
        }
    }
}

impl AppConfig {
    pub fn from_file(path: &Path) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        let mut parsed: Self =
            toml::from_str(&raw).with_context(|| format!("invalid TOML in {}", path.display()))?;
        if !matches!(
            parsed.repo.forge.to_ascii_lowercase().as_str(),
            "git" | "github" | "gitlab" | "external"
        ) {
            bail!(
                "invalid `[repo] forge = {:?}` in {} (expected `\"git\"`, `\"github\"`, `\"gitlab\"`, or `\"external\"`)",
                parsed.repo.forge,
                path.display()
            );
        }
        if parsed.repo.forge.eq_ignore_ascii_case("external")
            && (parsed.repo.external_forge.list_prs_cmd.trim().is_empty()
                || parsed.repo.external_forge.reject_pr_cmd.trim().is_empty())
        {
            bail!(
                "`[repo] forge = \"external\"` in {} requires non-empty `[repo.external_forge] list_prs_cmd` and `reject_pr_cmd`",
                path.display()
            );
        }
        if !matches!(
            parsed.runner.backend.as_str(),
            "local_slots" | "docker_slots" | "external_ci"
        ) {
            bail!(
                "invalid `[runner] backend = {:?}` in {} (expected `\"local_slots\"`, `\"docker_slots\"`, or `\"external_ci\"`)",
                parsed.runner.backend,
                path.display()
            );
        }
        if parsed.runner.backend == "docker_slots" && parsed.runner.docker.image.trim().is_empty() {
            bail!(
                "`[runner] backend = \"docker_slots\"` in {} requires `[runner.docker] image = \"...\"`",
                path.display()
            );
        }
        if parsed.runner.backend == "external_ci"
            && (parsed.runner.external.start_cmd.trim().is_empty()
                || parsed.runner.external.poll_cmd.trim().is_empty())
        {
            bail!(
                "`[runner] backend = \"external_ci\"` in {} requires non-empty `[runner.external] start_cmd` and `poll_cmd`",
                path.display()
            );
        }
        for plugin in &parsed.plugins {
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
        for pat in &parsed.queue.global_trigger_paths {
            if let Err(reason) = validate_glob_pattern(pat) {
                bail!(
                    "invalid `[queue] global_trigger_paths` glob in {}: {reason}",
                    path.display()
                );
            }
        }
        for pat in &parsed.queue.fast_track_paths {
            if let Err(reason) = validate_glob_pattern(pat) {
                bail!(
                    "invalid `[queue] fast_track_paths` glob in {}: {reason}",
                    path.display()
                );
            }
        }
        for resolver in &parsed.queue.conflict_resolvers {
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
                && resolver
                    .cmd
                    .as_deref()
                    .is_none_or(|c| c.trim().is_empty())
            {
                bail!(
                    "conflict resolver `{}` in {} uses `strategy = \"regenerate\"` and requires a non-empty `cmd`",
                    resolver.name,
                    path.display()
                );
            }
        }
        let (scope_errors, _) = validate_scopes_config(&parsed.scopes);
        if !scope_errors.is_empty() {
            bail!(
                "invalid `[scopes.*]` in {}: {}",
                path.display(),
                scope_errors.join("; ")
            );
        }
        if let Err(err) = LanguageRegistry::from_config(
            parsed.flaky.languages_dir.as_deref(),
            &parsed.flaky.custom_failure_prefixes,
        ) {
            bail!("invalid `[flaky] languages_dir` in {}: {err}", path.display());
        }
        for plugin in &parsed.plugins {
            if plugin.name.trim().is_empty() {
                bail!("`[[plugins]]` entry in {} requires a non-empty `name`", path.display());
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
                let in_cfg = plugin
                    .env
                    .get(key)
                    .is_some_and(|v| !v.trim().is_empty());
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

    pub fn to_queue_config(&self) -> QueueConfig {
        QueueConfig {
            max_batch_size: self.queue.max_batch_size,
            batch_wait_secs: self.queue.batch_wait_secs,
            aging_points_per_min: self.queue.aging_points_per_min,
            monster_diff_files_threshold: self.queue.monster_diff_files_threshold,
            max_flaky_retries: self.queue.max_flaky_retries,
            main_update_policy: self.queue.main_update_policy,
            batch_slots: self.runner.batch_slots.clone(),
            fast_slot: self.runner.fast_slot,
            expected_full_run_secs: (self.runner.timeout_mins * 60) / 2,
        }
    }

    pub fn to_label_mapping(&self) -> LabelMapping {
        LabelMapping {
            p0: self.labels.p0.clone(),
            p1: self.labels.p1.clone(),
            ready: self.labels.ready.clone(),
            low: self.labels.low.clone(),
            fast: self.labels.fast.clone(),
            rejected: self.labels.rejected.clone(),
        }
    }

    pub fn to_engine_settings(&self) -> EngineSettings {
        let extra_fetch_refspecs = if self.repo.forge.eq_ignore_ascii_case("external") {
            self.repo.external_forge.fetch_refspecs.clone()
        } else if self.repo.forge.eq_ignore_ascii_case("github") {
            vec!["+refs/pull/*/head:refs/remotes/origin/pr/*".to_string()]
        } else if self.repo.forge.eq_ignore_ascii_case("gitlab") {
            vec!["+refs/merge-requests/*/head:refs/remotes/origin/mr/*".to_string()]
        } else {
            Vec::new()
        };
        let regen_sandbox = if self.runner.backend.eq_ignore_ascii_case("docker_slots")
            && !self.runner.docker.image.trim().is_empty()
        {
            let ns: String = format!("{}_{}", self.repo.owner, self.repo.name)
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() {
                        c.to_ascii_lowercase()
                    } else {
                        '_'
                    }
                })
                .collect::<String>()
                .trim_matches('_')
                .to_owned();
            Some(locktender_git::RegenSandbox::Container(locktender_git::ContainerSandboxConfig {
                bin: self.runner.docker.docker_bin.clone(),
                image: self.runner.docker.image.clone(),
                workdir: self.runner.docker.workdir.clone(),
                namespace: if ns.is_empty() { "repo".into() } else { ns },
                cache_mount: self.runner.docker.cache_mount.clone(),
                network: self.runner.docker.network.clone(),
                map_host_user: self.runner.docker.map_host_user,
                extra_args: self.runner.docker.extra_args.clone(),
            }))
        } else {
            None
        };
        let supports_push_ci_skip = !self.repo.forge.eq_ignore_ascii_case("github");
        EngineSettings {
            repo_slug: format!("{}/{}", self.repo.owner, self.repo.name),
            target_branch: self.repo.target_branch.clone(),
            gate_context: self.repo.gate_context.clone(),
            extra_fetch_refspecs,
            merge_strategy: self.queue.merge_strategy,
            queue: self.to_queue_config(),
            global_trigger_paths: self.queue.global_trigger_paths.clone(),
            fast_track_paths: self.queue.fast_track_paths.clone(),
            conflict_resolvers: self.queue.conflict_resolvers.clone(),
            regen_sandbox,
            supports_push_ci_skip,
            preserve_caches: self.runner.preserve_caches.clone(),
            transient_infra_patterns: self.runner.transient_infra_patterns.clone(),
            scopes: self.scopes.clone(),
            resources: self.runner.resources.clone(),
            flaky: self.flaky.clone(),
            telemetry: self.telemetry.clone(),
            open_prs: self.open_prs.clone(),
            plugins: self.plugins.clone(),
            advisor_cooldown_hours: self.runner.resources.advisor_cooldown_hours.max(1),
        }
    }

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
        if matches!(backend.as_str(), "docker_slots" | "remote_slots" | "external_ci") {
            features.push(format!("backend = {:?}", self.runner.backend));
        }
        let forge = self.repo.forge.to_ascii_lowercase();
        if matches!(forge.as_str(), "github" | "gitlab" | "external") {
            if self.open_prs.enabled {
                features.push(format!("`[open_prs]` with forge = {:?}", self.repo.forge));
            }
            if !self.queue.conflict_resolvers.is_empty() {
                features.push(format!("auto conflict resolvers with forge = {:?}", self.repo.forge));
            }
        }
        (!features.is_empty()).then(|| {
            format!(
                "experimental (Tier 2): {}; supported production profile is private repo, local_slots, no fork PRs — see docs/FAQ_AND_RECIPES.md#support-tiers",
                features.join(", ")
            )
        })
    }

    /// Expands a single-repo or multi-repo broker configuration (`[repo]` + `[[repos]]` + `include_configs`)
    /// into validated per-repository `AppConfig` instances, enforcing disjoint `root_dir`s and `SlotId`s.
    pub fn expand_repo_configs(&self, config_file_path: &Path) -> anyhow::Result<Vec<Self>> {
        let base_dir = config_file_path.parent().unwrap_or_else(|| Path::new("."));
        let mut out = vec![self.clone()];

        for inc in &self.include_configs {
            let resolved = if inc.is_absolute() {
                inc.clone()
            } else {
                base_dir.join(inc)
            };
            let peer = Self::from_file(&resolved)?;
            out.push(peer);
        }

        for extra in &self.repos {
            let mut derived = self.clone();
            derived.include_configs.clear();
            derived.repos.clear();
            if let Some(ref fg) = extra.forge {
                derived.repo.forge = fg.clone();
            }
            derived.repo.owner = extra.owner.clone();
            derived.repo.name = extra.name.clone();
            if let Some(ref tb) = extra.target_branch {
                derived.repo.target_branch = tb.clone();
            }
            derived.repo.remote_url = extra.remote_url.clone();
            if extra.gitlab_api_base.is_some() {
                derived.repo.gitlab_api_base = extra.gitlab_api_base.clone();
            }
            if extra.gitlab_project_id.is_some() {
                derived.repo.gitlab_project_id = extra.gitlab_project_id.clone();
            }
            derived.storage.root_dir = extra.root_dir.clone();
            derived.runner.batch_slots = extra.batch_slots.clone();
            derived.runner.fast_slot = extra.fast_slot;
            if let Some(mbs) = extra.max_batch_slots {
                derived.runner.resources.max_batch_slots = mbs;
            }
            if let Some(ref fc) = extra.full_cmd {
                derived.runner.full_cmd = fc.clone();
            }
            if let Some(ref qfc) = extra.fast_cmd {
                derived.runner.fast_cmd = qfc.clone();
            }
            if extra.max_cores.is_some() {
                derived.runner.resources.max_cores = extra.max_cores;
            }
            if extra.max_ram_gb.is_some() {
                derived.runner.resources.max_ram_gb = extra.max_ram_gb;
            }
            if let Some(mc) = extra.min_cores {
                derived.runner.resources.full.min_cores = mc;
            }
            if let Some(mr) = extra.min_ram_gb {
                derived.runner.resources.full.min_ram_gb = mr;
            }
            derived.scopes.clear();
            derived.runner.resources.scope_profiles.clear();
            out.push(derived);
        }

        if out.len() > 1 {
            let mut seen_roots = BTreeMap::new();
            let mut seen_slots = BTreeMap::new();
            for cfg in &out {
                let slug = format!("{}/{}", cfg.repo.owner, cfg.repo.name);
                if let Some(prev) = seen_roots.insert(cfg.storage.root_dir.clone(), slug.clone()) {
                    bail!(
                        "multi-repo broker collision: `{slug}` and `{prev}` share the same `root_dir = {}`",
                        cfg.storage.root_dir.display()
                    );
                }
                let mut repo_slots = if cfg.runner.resources.enabled {
                    candidate_batch_slot_pool(
                        &cfg.runner.batch_slots,
                        cfg.runner.fast_slot,
                        cfg.runner.resources.max_batch_slots,
                    )
                } else {
                    cfg.runner.batch_slots.clone()
                };
                if let Some(fs) = cfg.runner.fast_slot
                    && !repo_slots.contains(&fs)
                {
                    repo_slots.push(fs);
                }
                for s in repo_slots {
                    if let Some(prev) = seen_slots.insert(s, slug.clone()) {
                        bail!(
                            "multi-repo broker collision: `{slug}` and `{prev}` both claim `LOCKTENDER_SLOT_ID = {s}` (including elastic `max_batch_slots`; assign disjoint slot ranges such as `[0]` and `[10]`)"
                        );
                    }
                }
            }
        }

        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_toml_parses_cleanly() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("locktender.example.toml");
        let cfg = AppConfig::from_file(&root).expect("locktender.example.toml must stay valid");
        assert_eq!(cfg.queue.max_batch_size, 6);
        assert_eq!(cfg.runner.batch_slots, vec![0, 1]);
        assert_eq!(cfg.runner.fast_slot, Some(2));
        assert!(cfg.runner.resources.enabled);
        assert_eq!(cfg.runner.resources.max_batch_slots, 3);
        assert_eq!(cfg.runner.resources.max_concurrent_cold_slots, 1);
        assert!(cfg.flaky.enabled);
        assert_eq!(cfg.flaky.quarantine_threshold, 2);
    }

    #[test]
    fn parses_external_forge_external_ci_and_plugins_cleanly() {
        let tmp = tempfile::TempDir::new().unwrap();
        let cfg_path = tmp.path().join("ext.toml");
        std::fs::write(
            &cfg_path,
            r#"
[repo]
forge = "external"
owner = "corp"
name = "monorepo"
target_branch = "main"
remote_url = "/tmp/bare.git"
poll_interval_secs = 10
gate_context = "locktender/gate"

[repo.external_forge]
fetch_refspecs = ["+refs/merge-requests/*/head:refs/remotes/origin/mr/*"]
list_prs_cmd = "./plugins/external-forge-gitlab/list-mrs.ts"
reject_pr_cmd = "./plugins/external-forge-gitlab/reject-mr.ts"

[storage]
root_dir = "/tmp/pf"

[queue]
max_batch_size = 4
batch_wait_secs = 5
aging_points_per_min = 2
monster_diff_files_threshold = 40
max_flaky_retries = 1
main_update_policy = "smart"

[labels]
p0 = "mq:p0"
p1 = "mq:p1"
ready = "mq:ready"
low = "mq:low"
fast = "mq:fast"
rejected = "mq:rejected"

[runner]
backend = "external_ci"
batch_slots = [0, 1]
fast_slot = 2
full_cmd = "unused"
fast_cmd = "unused"
timeout_mins = 30

[runner.external]
push_staging_ref = "refs/heads/locktender-ci/slot-{slot}"
start_cmd = "./plugins/external-ci-jenkins/start.ts"
poll_cmd = "./plugins/external-ci-jenkins/poll.ts"

[flaky]
custom_failure_prefixes = ["FAIL_SPEC:"]

[[plugins]]
name = "claude-fixer"
events = ["pr.rejected", "flaky.quarantined"]
cmd = "./plugins/agent-cli/index.ts"

[[plugins]]
name = "orca-plugin"
events = ["batch.landed", "pr.rejected", "flaky.quarantined", "config.advice", "plugin.ping"]
cmd = "./plugins/orca/index.ts"
required_env = ["LOCKTENDER_ORCA_TO"]
env = { LOCKTENDER_ORCA_TO = "run:run_abc" }

[[plugins]]
name = "team-webhook"
events = ["pr.conflict"]
webhook_url = "https://hooks.example.test/notify"
headers = { Authorization = "Bearer ${HOOK_SECRET}" }
body_template = '{"text":"{{subject}}\\n{{markdown_body}}"}'
required_env = ["HOOK_SECRET"]
env = { HOOK_SECRET = "test-secret" }
"#,
        )
        .unwrap();

        let cfg = AppConfig::from_file(&cfg_path).unwrap();
        assert_eq!(cfg.repo.forge, "external");
        assert_eq!(cfg.runner.backend, "external_ci");
        assert_eq!(cfg.flaky.custom_failure_prefixes, vec!["FAIL_SPEC:"]);
        assert_eq!(cfg.plugins.len(), 3);
        assert_eq!(cfg.plugins[0].name, "claude-fixer");
        assert_eq!(cfg.plugins[1].name, "orca-plugin");
        assert_eq!(cfg.plugins[2].headers.get("Authorization").map(String::as_str), Some("Bearer ${HOOK_SECRET}"));
        assert!(cfg.plugins[2].body_template.is_some());

        // Missing `required_env` MUST fail fast at `AppConfig::from_file` (`locktender check-config`)!
        let bad_cfg_path = tmp.path().join("missing_env.toml");
        let raw_ok = std::fs::read_to_string(&cfg_path).unwrap();
        std::fs::write(
            &bad_cfg_path,
            raw_ok.replace("HOOK_SECRET = \"test-secret\"", "OTHER = \"1\""),
        )
        .unwrap();
        let err = AppConfig::from_file(&bad_cfg_path).unwrap_err();
        assert!(
            err.to_string().contains("HOOK_SECRET"),
            "expected missing required_env error, got: {err}"
        );
    }

    #[test]
    fn host_mode_regenerate_isolation_is_checked_without_blocking_daemon_load() {
        let tmp = tempfile::TempDir::new().unwrap();
        let base = r#"
[repo]
forge = "git"
owner = "corp"
name = "svc"
target_branch = "main"
remote_url = "/tmp/origin.git"
poll_interval_secs = 10
gate_context = "locktender/gate"

[storage]
root_dir = "/tmp/pf"

[queue]
max_batch_size = 4
batch_wait_secs = 5
aging_points_per_min = 2
monster_diff_files_threshold = 40
max_flaky_retries = 1
main_update_policy = "smart"

[[queue.conflict_resolvers]]
name = "lock"
paths = ["Cargo.lock"]
strategy = "regenerate"
cmd = "cargo generate-lockfile"

[labels]
p0 = "p0"
p1 = "p1"
ready = "ready"
low = "low"
fast = "fast"
rejected = "rejected"

[runner]
backend = "local_slots"
batch_slots = [0]
full_cmd = "true"
fast_cmd = "true"
timeout_mins = 30
"#;
        let load = |name: &str, toml: &str| {
            let p = tmp.path().join(name);
            std::fs::write(&p, toml).unwrap();
            AppConfig::from_file(&p)
        };

        // Production shape (`local_slots` + regenerate, no sandbox, no `[open_prs]`):
        // loads fine (daemon + hot reload unaffected), check-config only warns.
        let cfg = load("warn.toml", base).unwrap();
        assert!(matches!(
            &cfg.regenerate_isolation_finding(),
            Some(ConfigFinding::Warning(m)) if m.contains("docker_slots")
        ));

        let with_open_prs = format!("{base}\n[open_prs]\nenabled = true\n");
        let cfg = load("err.toml", &with_open_prs).unwrap();
        assert!(matches!(cfg.regenerate_isolation_finding(), Some(ConfigFinding::Error(_))));

        let no_regen = base.replace("strategy = \"regenerate\"", "strategy = \"ours\"");
        assert_eq!(load("ours.toml", &no_regen).unwrap().regenerate_isolation_finding(), None);

        // Supported profile (local_slots + forge git + host regenerate) is not experimental.
        assert!(!base.contains("forge = \"github\""), "fixture must stay on the git forge");
        assert_eq!(load("tier1.toml", base).unwrap().tier2_experimental_finding(), None);
        let docker = format!(
            "{}\n[runner.docker]\nimage = \"ci:1\"\n",
            base.replace("backend = \"local_slots\"", "backend = \"docker_slots\"")
        );
        let msg = load("docker.toml", &docker)
            .unwrap()
            .tier2_experimental_finding()
            .expect("docker_slots warns");
        assert!(msg.starts_with("experimental (Tier 2): backend = \"docker_slots\""), "{msg}");
    }

    fn strip_cfg_test_and_comments(raw: &str) -> String {
        let before_tests = raw.split("#[cfg(test)]").next().unwrap_or(raw);
        before_tests
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    collect_rs_files(&p, out);
                } else if p.extension().and_then(|s| s.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    #[test]
    fn core_crates_enforce_strict_vendor_neutral_boundaries() {
        let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();

        // 1. Pure domain & presentation crates (`locktender-core`, `locktender-flaky`, `locktender-resources`, `locktender-git`, `locktender-tui`)
        //    must NEVER depend on network/DB/async/adapter crates or contain vendor/project literals.
        let pure_crates = ["locktender-core", "locktender-flaky", "locktender-resources", "locktender-git", "locktender-tui"];
        let forbidden_deps = [
            "reqwest", "rustls", "rusqlite", "tokio", "clap", "locktender-forge", "locktender-runner", "locktender-cli",
        ];
        let forbidden_core_vendors = [
            "orca",
            "claude",
            "codex",
            "agy",
            "github",
            "gitlab",
            "jenkins",
            "teamcity",
            "buildkite",
            "slack",
            "telegram",
        ];

        for crate_name in pure_crates {
            let crate_dir = workspace_root.join("crates").join(crate_name);
            let cargo_toml =
                std::fs::read_to_string(crate_dir.join("Cargo.toml")).expect("read Cargo.toml");
            for dep in forbidden_deps {
                assert!(
                    !cargo_toml.contains(dep),
                    "boundary violation: pure crate `{crate_name}` Cargo.toml must not depend on `{dep}`"
                );
            }

            let mut rs_files = Vec::new();
            collect_rs_files(&crate_dir.join("src"), &mut rs_files);
            assert!(!rs_files.is_empty());
            for file in rs_files {
                let raw = std::fs::read_to_string(&file).expect("read .rs");
                // Allow serde backward-compat alias attribute while scanning all runtime code:
                let cleaned = strip_cfg_test_and_comments(&raw)
                    .replace("alias = \"orca_notified_at\"", "");
                let lower = cleaned.to_ascii_lowercase();
                for vendor in forbidden_core_vendors {
                    assert!(
                        !lower.contains(vendor),
                        "vendor leak in pure crate `{crate_name}` ({}): found `{vendor}`",
                        file.display()
                    );
                }
            }
        }

        // 2. Across ALL 8 workspace crates (including `locktender-runner`, `locktender-forge`, `locktender-cli`),
        //    zero agent-harness vendor runtime coupling (`orca`, `claude`, `codex`, `agy`) is allowed.
        let all_crates = [
            "locktender-core",
            "locktender-flaky",
            "locktender-resources",
            "locktender-git",
            "locktender-tui",
            "locktender-runner",
            "locktender-forge",
            "locktender-cli",
        ];
        let forbidden_agent_vendors = ["orca", "claude", "codex", "agy"];
        for crate_name in all_crates {
            let mut rs_files = Vec::new();
            collect_rs_files(
                &workspace_root.join("crates").join(crate_name).join("src"),
                &mut rs_files,
            );
            for file in rs_files {
                let raw = std::fs::read_to_string(&file).expect("read .rs");
                let cleaned = strip_cfg_test_and_comments(&raw)
                    .replace("alias = \"orca_notified_at\"", "")
                    .replace("orca_notified_at", "");
                let lower = cleaned.to_ascii_lowercase();
                for agent_vendor in forbidden_agent_vendors {
                    assert!(
                        !lower.contains(agent_vendor),
                        "agent-vendor coupling in `{crate_name}` ({}): found `{agent_vendor}`",
                        file.display()
                    );
                }
        // 3. Crate self-containment: no crate may escape its own `CARGO_MANIFEST_DIR` via `../../..` in `include_str!` / `include_bytes!`.
                assert!(
                    !cleaned.contains("include_str!(\"../../")
                        && !cleaned.contains("include_bytes!(\"../../"),
                    "crate boundary escape in `{crate_name}` ({}): `include_str!`/`include_bytes!` must stay inside `{crate_name}`",
                    file.display()
                );
            }
        }
    }

    #[test]
    fn plugins_follow_per_plugin_directory_and_readme_convention() {
        let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let plugins_dir = workspace_root.join("plugins");
        assert!(plugins_dir.is_dir(), "expected plugins/ directory at repo root");

        let mut plugin_dirs = 0usize;
        for entry in std::fs::read_dir(&plugins_dir).expect("read plugins/") {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') {
                continue;
            }
            if path.is_file() {
                assert_eq!(
                    name, "README.md",
                    "loose file `{}` in plugins/ root violates per-plugin directory rule: place each plugin in `plugins/<name>/` with its own `README.md`",
                    path.display()
                );
                continue;
            }
            if path.is_dir() {
                plugin_dirs += 1;
                let readme = path.join("README.md");
                assert!(
                    readme.is_file(),
                    "plugin directory `{}` is missing required `README.md`",
                    path.display()
                );
                let readme_text = std::fs::read_to_string(&readme).expect("read plugin README.md");
                assert!(
                    !readme_text.trim().is_empty(),
                    "plugin `{}` has an empty `README.md`",
                    path.display()
                );
                let non_readme_files = std::fs::read_dir(&path)
                    .expect("read plugin subdir")
                    .flatten()
                    .filter(|e| e.file_name().to_string_lossy() != "README.md")
                    .count();
                assert!(
                    non_readme_files > 0,
                    "plugin directory `{}` must contain at least one plugin file alongside `README.md`",
                    path.display()
                );
            }
        }
        assert!(
            plugin_dirs >= 5,
            "expected at least 5 plugin subdirectories under plugins/, found {plugin_dirs}"
        );
    }
}
