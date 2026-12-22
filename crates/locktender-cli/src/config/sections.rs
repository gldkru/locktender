//! TOML sections of a project config (`[repo]`, `[storage]`, `[queue]`, `[labels]`, `[runner]`,
//! `[open_prs]`, `[webhooks]`) and their defaults.

use std::collections::BTreeMap;
use std::path::PathBuf;

use locktender_core::{ConflictResolverRule, MainUpdatePolicy, MergeStrategy, SlotId};
use locktender_resources::ResourcesConfig;
use serde::{Deserialize, Serialize};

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

fn default_git_timeout_secs() -> u64 {
    locktender_git::DEFAULT_NETWORK_TIMEOUT.as_secs()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepoSection {
    pub forge: String,
    pub owner: String,
    pub name: String,
    pub target_branch: String,
    pub remote_url: String,
    pub poll_interval_secs: u64,
    /// Deadline of one `git fetch` / `git push`; the command is killed when it is exceeded.
    #[serde(default = "default_git_timeout_secs")]
    pub git_timeout_secs: u64,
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
    /// Days to keep run logs and JUnit reports in `logs/` (`0` = forever).
    #[serde(default = "default_log_retention_days")]
    pub log_retention_days: u64,
    /// Total size of `logs/` above which the oldest files are deleted (`0` = unlimited).
    #[serde(default = "default_max_logs_gb")]
    pub max_logs_gb: u64,
    /// Days to keep audit, resource and flaky event rows in `state.db` (`0` = forever).
    #[serde(default = "default_telemetry_retention_days")]
    pub telemetry_retention_days: u64,
}

fn default_log_retention_days() -> u64 {
    30
}

fn default_max_logs_gb() -> u64 {
    20
}

fn default_telemetry_retention_days() -> u64 {
    90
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
