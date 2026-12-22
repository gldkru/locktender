//! Reconcile orchestrator binding `locktender-core`, `locktender-git`, `locktender-forge`, and `SqliteStore`.
//!
//! Shared identically between `locktender daemon` and `locktender sim`.

mod admission;
mod assemble;
mod drift;
mod effects;
mod flaky_audit;
mod landing;
mod notify;
mod open_prs;
mod regen;
mod slot_run;
#[cfg(test)]
mod tests;
mod tick;

use std::collections::{BTreeMap, HashMap};

use locktender_core::{
    BatchId, CommitSha, ConflictResolverRule, MergeStrategy, PrNumber, QueueConfig, QueueState,
    SlotWarmth,
};
use locktender_forge::Forge;
use locktender_forge::plugins::{PluginHost, PluginSpec};
use locktender_git::{GitEngine, RegenSandbox};
use locktender_runner::CiBackend;
use locktender_tui::StageLogConfig;

use crate::config::{FlakyConfig, OpenPrsSection, ResourcesConfig};
use crate::flaky::LanguageRegistry;
use crate::scopes::ScopeConfig;
use crate::store::SqliteStore;

#[derive(Debug, Clone)]
struct CachedDiffStats {
    changed_files_count: usize,
    all_fast_track: bool,
    scope: Option<String>,
}

#[derive(Debug, Clone)]
pub struct EngineSettings {
    pub repo_slug: String,
    pub target_branch: String,
    pub gate_context: String,
    pub extra_fetch_refspecs: Vec<String>,
    pub merge_strategy: MergeStrategy,
    pub queue: QueueConfig,
    pub global_trigger_paths: Vec<String>,
    pub fast_track_paths: Vec<String>,
    pub conflict_resolvers: Vec<ConflictResolverRule>,
    pub regen_sandbox: Option<RegenSandbox>,
    pub supports_push_ci_skip: bool,
    pub preserve_caches: Vec<String>,
    pub transient_infra_patterns: Vec<String>,
    pub scopes: BTreeMap<String, ScopeConfig>,
    pub resources: ResourcesConfig,
    pub flaky: FlakyConfig,
    pub telemetry: StageLogConfig,
    pub open_prs: OpenPrsSection,
    pub plugins: Vec<PluginSpec>,
    pub advisor_cooldown_hours: u64,
}

#[derive(Debug, Clone)]
struct PendingFailedAttempt {
    failed_tests: Vec<String>,
    failed_stage: Option<String>,
    log_path: Option<String>,
    host_load1: f64,
    warmth: SlotWarmth,
}

type LandedHook = Box<dyn Fn(&[PrNumber], &CommitSha) + Send + Sync>;

/// What [`Orchestrator::tick_with`] does about the remote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteSync {
    Skip,
    /// Fetch, then reconcile PRs and `main`.
    Fetch,
    /// The caller already ran [`Orchestrator::spawn_fetch`].
    Fetched,
}

pub struct Orchestrator<F, C> {
    pub state: QueueState,
    pub settings: EngineSettings,
    pub git: GitEngine,
    pub forge: F,
    pub ci: C,
    pub store: SqliteStore,
    plugins: PluginHost,
    language_registry: LanguageRegistry,
    diff_cache: HashMap<(CommitSha, CommitSha), CachedDiffStats>,
    candidate_meta_cache: HashMap<PrNumber, (String, Option<String>)>,
    pending_failed_attempts: HashMap<(BatchId, CommitSha), PendingFailedAttempt>,
    last_quarantine_hits_by_batch: HashMap<BatchId, Vec<String>>,
    last_open_pr_watch_main: Option<CommitSha>,
    open_pr_watch_pending_slot: bool,
    open_pr_sync_attempted: HashMap<PrNumber, (CommitSha, CommitSha)>,
    peer_reserved_resources: (u32, u64),
    on_landed_hook: Option<LandedHook>,
    /// Draining for a binary upgrade: admission grants no slot, so no new run starts.
    draining: bool,
}

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    pub fn new(
        state: QueueState,
        settings: EngineSettings,
        git: GitEngine,
        forge: F,
        ci: C,
        store: SqliteStore,
    ) -> Self {
        let plugins = PluginHost::new(settings.plugins.clone());
        let language_registry = LanguageRegistry::from_config(
            settings.flaky.languages_dir.as_deref(),
            &settings.flaky.custom_failure_prefixes,
        )
        .unwrap_or_default()
        .with_stage_config(
            settings.telemetry.stage_fail_prefixes.clone(),
            settings.telemetry.stage_aliases.clone(),
        )
        .with_stage_start_prefixes(settings.telemetry.stage_start_prefixes.clone());
        Self {
            state,
            settings,
            git,
            forge,
            ci,
            store,
            plugins,
            language_registry,
            diff_cache: HashMap::new(),
            candidate_meta_cache: HashMap::new(),
            pending_failed_attempts: HashMap::new(),
            last_quarantine_hits_by_batch: HashMap::new(),
            last_open_pr_watch_main: None,
            open_pr_watch_pending_slot: false,
            open_pr_sync_attempted: HashMap::new(),
            peer_reserved_resources: (0, 0),
            on_landed_hook: None,
            draining: false,
        }
    }

    /// Waits for any in-flight background `AsyncEvent` plugin deliveries to finish.
    pub async fn flush_plugins(&self) {
        self.plugins.flush().await;
    }

    /// Sets live `(cores, host_ram_mb)` currently reserved by sibling repositories in `MultiRepoBroker`.
    pub fn set_peer_reserved_resources(&mut self, cores: u32, ram_mb: u64) {
        self.peer_reserved_resources = (cores, ram_mb);
    }

    /// Stops (or resumes) starting new slot runs; everything else keeps reconciling.
    pub fn set_draining(&mut self, draining: bool) {
        self.draining = draining;
    }

    /// No batch is assembling or running, so the process can exit without losing work.
    pub fn is_idle(&self) -> bool {
        self.state.active_batches.is_empty() && self.state.assembling.is_empty()
    }

    /// No batch is assembling, and every running one continues without this process.
    pub fn can_hand_over(&self) -> bool {
        self.state.assembling.is_empty()
            && self
                .state
                .active_batches
                .iter()
                .all(|(&slot, b)| b.completed_waiting_for_parent || self.ci.outlives_daemon(slot))
    }

    pub fn with_on_landed_hook(
        mut self,
        hook: impl Fn(&[PrNumber], &CommitSha) + Send + Sync + 'static,
    ) -> Self {
        self.on_landed_hook = Some(Box::new(hook));
        self
    }

    /// Hot-reloads mutable queue, resource admission, flaky quarantine, and `[[plugins]]` settings
    /// without interrupting in-flight warm slots.
    pub fn apply_hot_reloaded_settings(&mut self, updated: EngineSettings) {
        if self.settings.scopes != updated.scopes
            || self.settings.fast_track_paths != updated.fast_track_paths
            || self.settings.global_trigger_paths != updated.global_trigger_paths
        {
            self.diff_cache.clear();
        }
        if (!self.settings.open_prs.enabled && updated.open_prs.enabled)
            || self.settings.conflict_resolvers != updated.conflict_resolvers
        {
            self.last_open_pr_watch_main = None;
        }
        self.plugins = PluginHost::new(updated.plugins.clone());
        if let Ok(reg) = LanguageRegistry::from_config(
            updated.flaky.languages_dir.as_deref(),
            &updated.flaky.custom_failure_prefixes,
        ) {
            self.language_registry = reg
                .with_stage_config(
                    updated.telemetry.stage_fail_prefixes.clone(),
                    updated.telemetry.stage_aliases.clone(),
                )
                .with_stage_start_prefixes(updated.telemetry.stage_start_prefixes.clone());
        }
        self.settings = updated;
    }
}
