//! Reconcile orchestrator binding `locktender-core`, `locktender-git`, `locktender-forge`, and `SqliteStore`.
//!
//! Shared identically between `locktender daemon` and `locktender sim`.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use locktender_core::{
    BatchId, CandidatePr, CommitSha, ConflictResolverRule, Effect, Event, MergeStrategy, PrNumber,
    Priority, QueueConfig, QueueState, RejectionReason, RunProfile, SlotId, SlotWarmth, UnixSecs,
    step,
};
use locktender_forge::plugins::{
    BatchLandRejectedPayload, BatchLandedPayload, BatchStartedPayload, ConfigAdviceItem,
    ConfigAdvicePayload, FlakyQuarantinedPayload, MainFlakePayload, MainFlakeResolvedPayload,
    OpenPrAutoUpdatedPayload, OpenPrConflictPayload, PluginEventEnvelope, PluginHost, PluginSpec,
    PrRejectedPayload, PreLandPayload, payload_json,
};
use locktender_forge::{Forge, GateStatus};
use locktender_git::{
    BranchSyncOutcome, ConflictResolveContext, FastForwardOutcome, GitEngine, GitError,
    RegenSandbox, path_matches_any,
};
use locktender_resources::{HostSnapshot, sample_admission_host_snapshot};
use locktender_runner::{CiBackend, POSIX_EX_TEMPFAIL, SlotPollOutcome, SlotRunSpec};
use locktender_tui::StageLogConfig;

use crate::config::{FlakyConfig, OpenPrsSection, ResourcesConfig};
use crate::flaky::{
    FlakyTestRecord, LanguageRegistry, MainFlakeRecord, extract_audit_with_registry,
    extract_test_log_excerpt, is_quarantinable_test_id, pr_touches_failing_test,
};
use crate::resources::{
    AdmissionPlan, SlotDiskAndRss, candidate_batch_slot_pool, evaluate_admission,
    evaluate_config_advice,
};
use crate::run_log::read_run_log;
use crate::scopes::{
    ScopeConfig, ScopeRoute, classify_pr_scope, diff_touches_unscoped_shared_path,
};
use crate::store::{FlakeBatchContext, ProfileCalibration, ResourceSampleInput, SqliteStore};

const MAX_DIFF_CACHE_ENTRIES: usize = 4096;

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

    /// Returns `(reserved_cores, reserved_ram_mb)` actively occupied by this repo's running/assembling slots.
    pub fn active_reserved_resources(&self) -> (u32, u64) {
        if self.state.active_batches.is_empty() && self.state.assembling.is_empty() {
            return (0, 0);
        }
        let host = sample_admission_host_snapshot(
            self.git.bare_dir(),
            self.settings.resources.slots_run_in_daemon_cgroup,
        );
        let calibrations = self.store.load_resource_calibrations().unwrap_or_default();
        let plan = evaluate_admission(
            &self.settings.queue,
            &self.settings.resources,
            &host,
            &calibrations,
            &self.state,
            &self.build_slot_disk_states(),
        );
        if self.settings.resources.enabled {
            (plan.reserved_cores, plan.reserved_ram_mb)
        } else {
            let busy_count = (self.state.active_batches.len() + self.state.assembling.len()) as u32;
            let per_slot_cores = self.settings.resources.full.min_cores.max(1);
            let per_slot_ram_mb =
                ((self.settings.resources.full.min_ram_gb.max(0.5)) * 1024.0).round() as u64;
            (
                busy_count.saturating_mul(per_slot_cores),
                u64::from(busy_count).saturating_mul(per_slot_ram_mb),
            )
        }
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

    fn build_envelope(
        &self,
        now: UnixSecs,
        event: &str,
        priority: &str,
        subject: String,
        markdown_body: String,
        payload: serde_json::Value,
    ) -> PluginEventEnvelope {
        PluginEventEnvelope {
            schema_version: 1,
            event: event.to_owned(),
            timestamp: now,
            repo: self.settings.repo_slug.clone(),
            target_branch: self.settings.target_branch.clone(),
            priority: priority.to_owned(),
            subject,
            markdown_body,
            payload,
        }
    }

    pub fn all_slots(&self) -> Vec<SlotId> {
        let max_pool = if self.settings.resources.enabled {
            self.settings
                .resources
                .max_batch_slots
                .max(self.settings.queue.batch_slots.len())
        } else {
            self.settings.queue.batch_slots.len().max(1)
        };
        let mut slots = candidate_batch_slot_pool(
            &self.settings.queue.batch_slots,
            self.settings.queue.fast_slot,
            max_pool,
        );
        if let Some(fs) = self.settings.queue.fast_slot
            && !slots.contains(&fs)
        {
            slots.push(fs);
        }
        for &active_slot in self.state.active_batches.keys() {
            if !slots.contains(&active_slot) {
                slots.push(active_slot);
            }
        }
        slots
    }

    /// Local slot whose `regen-<slot>` worktree a `regenerate` resolver may borrow: `own_slot`
    /// (the batch's slot) when it is local, else any idle local slot. Remote slot ids are never
    /// lent: `regenerate` runs on this host and must be charged to a real local slot.
    fn regen_work_slot(&self, own_slot: Option<SlotId>) -> Option<SlotId> {
        let remote = &self.settings.resources.remote_slot_ids;
        own_slot.filter(|s| !remote.contains(s)).or_else(|| {
            self.all_slots()
                .into_iter()
                .find(|&s| !self.state.is_slot_busy(s) && !remote.contains(&s))
        })
    }

    /// Batch conflict resolvers. Without any local slot (`all-remote` pools) `regenerate` can
    /// never get a work slot, so it is dropped and such conflicts reject normally instead of
    /// failing assembly/restitch transiently forever.
    fn batch_conflict_resolvers(&self) -> Vec<ConflictResolverRule> {
        let remote = &self.settings.resources.remote_slot_ids;
        if self.all_slots().iter().any(|s| !remote.contains(s)) {
            return self.settings.conflict_resolvers.clone();
        }
        self.settings
            .conflict_resolvers
            .iter()
            .filter(|r| r.strategy != locktender_core::ConflictResolveStrategy::Regenerate)
            .cloned()
            .collect()
    }

    fn build_slot_disk_states(&self) -> BTreeMap<SlotId, SlotDiskAndRss> {
        let mut slot_states = BTreeMap::new();
        for s in self.all_slots() {
            let worktree_exists = self.git.slot_path(s).join(".git").exists();
            let warmth = self
                .git
                .inspect_slot_warmth(s, &self.settings.preserve_caches);
            let live_rss_mb = self.ci.live_slot_rss_mb(s);
            slot_states.insert(
                s,
                SlotDiskAndRss {
                    worktree_exists,
                    warmth,
                    live_rss_mb,
                    start_avail_ram_mb: self.ci.slot_start_avail_ram_mb(s),
                },
            );
        }
        slot_states
    }

    pub fn compute_admission(
        &self,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
    ) -> AdmissionPlan {
        let mut plan = self.compute_resource_admission(host, calibrations);
        if self.draining {
            plan.queue_config.batch_slots.clear();
            plan.queue_config.fast_slot = None;
            plan.throttle_reason = Some("draining for binary upgrade".to_owned());
        }
        plan
    }

    fn compute_resource_admission(
        &self,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
    ) -> AdmissionPlan {
        let mut slot_states = self.build_slot_disk_states();
        let (peer_cores, peer_ram_mb) = self.peer_reserved_resources;
        if peer_cores == 0 && peer_ram_mb == 0 {
            return evaluate_admission(
                &self.settings.queue,
                &self.settings.resources,
                host,
                calibrations,
                &self.state,
                &slot_states,
            );
        }

        let mut eff_res = self.settings.resources.clone();
        let mut eff_host = host.clone();
        let base_budget_cores = eff_res.effective_budget_cores(host.total_cores);
        let base_budget_ram_mb = eff_res.effective_budget_ram_mb(host.total_ram_mb);
        let rem_cores = base_budget_cores.saturating_sub(peer_cores);
        let rem_ram_mb = base_budget_ram_mb.saturating_sub(peer_ram_mb);

        if rem_cores < eff_res.full.min_cores
            || (rem_ram_mb as f64) < (eff_res.full.min_ram_gb * 1024.0)
        {
            // Sibling repo(s) in MultiRepoBroker currently saturate the shared host budget:
            // yield new batch slots politely instead of force-admitting `min_batch_slots = 1`.
            eff_res.enabled = true;
            eff_res.min_batch_slots = 0;
        }
        eff_res.max_cores = Some(rem_cores.max(1));
        eff_res.max_ram_gb = Some((rem_ram_mb.max(512) as f64) / 1024.0);
        eff_host.avail_ram_mb = eff_host.avail_ram_mb.saturating_sub(peer_ram_mb);
        for st in slot_states.values_mut() {
            st.start_avail_ram_mb = st.start_avail_ram_mb.map(|b| b.saturating_sub(peer_ram_mb));
        }

        let mut plan = evaluate_admission(
            &self.settings.queue,
            &eff_res,
            &eff_host,
            calibrations,
            &self.state,
            &slot_states,
        );
        if rem_cores < eff_res.full.min_cores
            && self.state.active_batches.is_empty()
            && self.state.assembling.is_empty()
        {
            plan.queue_config.batch_slots.clear();
            plan.throttle_reason = Some(format!(
                "shared_broker_busy (peer_cores={peer_cores}/{base_budget_cores})"
            ));
        }
        plan
    }

    /// Executes one non-blocking reconcile tick:
    /// 1. Harvests finished slot runs (`SlotFinished`) & persists Cold/Warm resource telemetry.
    /// 2. Optionally fetches `origin`, syncs open PRs, applies CLI priority overrides & cached path-based `FastTrack`.
    /// 3. Evaluates dual-gate elastic slot admission (`RFC 0004`), drains all emitted `Effect`s to fixed point,
    ///    and checkpoints dirty state to SQLite WAL.
    pub async fn tick(&mut self, now: UnixSecs, sync_remote: bool) -> anyhow::Result<()> {
        let sync = if sync_remote {
            RemoteSync::Fetch
        } else {
            RemoteSync::Skip
        };
        self.tick_with(now, sync).await
    }

    /// Fetches the target branch and PR refs off the runtime. Nothing else may use the bare
    /// repository until it finishes.
    pub fn spawn_fetch(&self) -> tokio::task::JoinHandle<Result<(), GitError>> {
        let git = self.git.clone();
        let target = self.settings.target_branch.clone();
        let refspecs = self.settings.extra_fetch_refspecs.clone();
        tokio::task::spawn_blocking(move || git.fetch_origin_for_branch(&target, &refspecs))
    }

    /// [`Self::tick`] with the fetch optionally done beforehand.
    pub async fn tick_with(&mut self, now: UnixSecs, sync: RemoteSync) -> anyhow::Result<()> {
        let mut pending_effects = VecDeque::new();
        let host = sample_admission_host_snapshot(
            self.git.bare_dir(),
            self.settings.resources.slots_run_in_daemon_cgroup,
        );
        let mut calibrations = self.store.load_resource_calibrations()?;

        if let Ok(expired_mfs) = self.store.expire_main_flake_quarantines(now) {
            for mf in expired_mfs {
                self.emit_plugin_main_flake_resolved(
                    now,
                    &mf,
                    true,
                    "temporary main-flake quarantine TTL expired",
                )
                .await;
            }
        }

        for slot in self.all_slots() {
            let poll_res = match self.ci.poll_slot(slot).await {
                Ok(outcome) => outcome,
                Err(err) => {
                    eprintln!("[locktender] poll_slot({slot}) transient error: {err}");
                    continue;
                }
            };
            if let SlotPollOutcome::Finished {
                batch_id,
                passed,
                log_tail,
                metrics,
            } = poll_res
            {
                let concurrent_active = self.state.active_batches.len();
                let finishing_meta = self
                    .state
                    .active_batches
                    .get(&slot)
                    .filter(|b| b.id == batch_id)
                    .cloned();

                let mut observed_warmth = SlotWarmth::Warm;
                let mut observed_load1 = host.load1;
                let mut attempt_log_path: Option<String> = None;
                let mut attempt_junit_path: Option<String> = None;

                if let (Some(batch_meta), Some(m)) = (&finishing_meta, &metrics) {
                    observed_warmth = m.warmth;
                    observed_load1 = m.peak_load1;
                    attempt_log_path = m.log_path.clone();
                    attempt_junit_path = m.junit_path.clone();
                    let host_delta = m
                        .peak_host_used_ram_mb
                        .saturating_sub(m.baseline_host_used_ram_mb);
                    let effective_peak_ram_mb = if concurrent_active <= 1 {
                        m.peak_pgid_rss_mb.max(host_delta)
                    } else {
                        m.peak_pgid_rss_mb
                    };
                    let _ = self.store.record_resource_sample(&ResourceSampleInput {
                        ts: now,
                        batch_id,
                        slot_id: slot,
                        profile: batch_meta.profile,
                        warmth: m.warmth,
                        scope: batch_meta.scope.clone(),
                        passed,
                        duration_secs: m.duration_secs,
                        peak_pgid_rss_mb: m.peak_pgid_rss_mb,
                        effective_peak_ram_mb,
                        peak_load1: m.peak_load1,
                        peak_cpu_psi_pct: m.peak_cpu_psi_pct,
                        allocated_cores: m.allocated_cores,
                    });
                    if passed {
                        calibrations = self.store.load_resource_calibrations()?;
                    }
                }

                let exit_code = metrics.as_ref().and_then(|m| m.exit_code);
                let mut transient_infra_failure = !passed && exit_code == Some(POSIX_EX_TEMPFAIL);
                let mut main_flake_only = false;
                if let Some(ref batch_meta) = finishing_meta {
                    let (has_real_test_failure, is_main_flake_only) = self
                        .audit_flaky_outcome(
                            now,
                            slot,
                            batch_meta,
                            passed,
                            &log_tail,
                            attempt_log_path,
                            attempt_junit_path.as_deref(),
                            observed_warmth,
                            observed_load1,
                        )
                        .await;
                    main_flake_only = is_main_flake_only;
                    if !passed
                        && !transient_infra_failure
                        && !main_flake_only
                        && !has_real_test_failure
                        && !self.settings.transient_infra_patterns.is_empty()
                    {
                        let lower = log_tail.to_ascii_lowercase();
                        transient_infra_failure = self
                            .settings
                            .transient_infra_patterns
                            .iter()
                            .filter(|p| !p.trim().is_empty())
                            .any(|pat| lower.contains(&pat.to_ascii_lowercase()));
                    }
                    if !passed && main_flake_only {
                        let held_branches = self.resolve_pr_labels(&batch_meta.prs);
                        let _ = self.store.record_audit(
                            now,
                            "batch_held_main_flake",
                            Some(batch_id),
                            batch_meta.prs.len(),
                            &held_branches.join(", "),
                        );
                    }
                }

                self.check_and_notify_config_advice(now, &host, &calibrations)
                    .await;

                let main_flake_hold_secs =
                    if main_flake_only && !self.settings.flaky.main_flake_auto_quarantine {
                        self.settings.flaky.main_flake_retry_cooldown_secs
                    } else {
                        0
                    };
                let plan = self.compute_admission(&host, &calibrations);
                let effs = step(
                    &mut self.state,
                    Event::SlotFinished {
                        now,
                        slot,
                        batch_id,
                        passed,
                        transient_infra_failure,
                        main_flake_only,
                        main_flake_hold_secs,
                        log_tail,
                    },
                    &plan.queue_config,
                );
                pending_effects.extend(effs);
                self.drain_effects(now, &host, &calibrations, &mut pending_effects)
                    .await;
            }
        }
        let _ = self.store.save_state(&self.state, now)?;

        if sync != RemoteSync::Skip {
            if sync == RemoteSync::Fetch {
                self.spawn_fetch().await??;
            }
            self.resolve_lost_linear_landings(now, &host, &calibrations, &mut pending_effects)
                .await;
            let main_sha = self
                .forge
                .fetch_target_head(&self.settings.target_branch)
                .await?;

            let mut candidates = self.forge.list_queued_prs().await?;
            let overrides = self.store.list_priority_overrides()?;

            for pr in &mut candidates {
                if let Some(&override_prio) = overrides.get(&pr.number) {
                    pr.priority = override_prio;
                }
                if pr.author.is_none() {
                    pr.author = self.git.commit_author_handle(&pr.head_sha);
                }
                self.enrich_candidate_from_git(&main_sha, pr);
                self.candidate_meta_cache
                    .insert(pr.number, (pr.title.clone(), pr.author.clone()));
            }

            let plan = self.compute_admission(&host, &calibrations);
            let effs = step(
                &mut self.state,
                Event::SyncCandidates {
                    now,
                    main_sha,
                    open_candidates: candidates,
                },
                &plan.queue_config,
            );
            pending_effects.extend(effs);
            self.drain_effects(now, &host, &calibrations, &mut pending_effects)
                .await;

            // Re-evaluate any persistent `policy_held_lands` that remain valid on `main_sha`.
            if !self.state.policy_held_lands.is_empty() {
                let held_snapshot: Vec<_> =
                    self.state.policy_held_lands.values().cloned().collect();
                for held in held_snapshot {
                    let verdict = self
                        .evaluate_pre_land_gate(
                            now,
                            held.batch_id,
                            &held.expected_base,
                            &held.new_tip,
                            &held.merged_prs,
                        )
                        .await;
                    if verdict.allow {
                        let plan = self.compute_admission(&host, &calibrations);
                        let rel_effs = step(
                            &mut self.state,
                            Event::PolicyHoldReleased {
                                now,
                                batch_id: held.batch_id,
                            },
                            &plan.queue_config,
                        );
                        pending_effects.extend(rel_effs);
                        self.drain_effects(now, &host, &calibrations, &mut pending_effects)
                            .await;
                    }
                }
            }

            if self.settings.open_prs.enabled
                && let Some(current_main) = self.state.main_sha.clone()
                && (self.last_open_pr_watch_main.as_ref() != Some(&current_main)
                    || self.open_pr_watch_pending_slot)
            {
                self.reconcile_open_prs_drift(now, &current_main).await;
            }
        }

        let _ = self.store.save_state(&self.state, now)?;
        Ok(())
    }

    /// Settles linear landings whose push outcome is unknown (transport error or restart) by
    /// looking for their tip in the freshly fetched target branch.
    async fn resolve_lost_linear_landings(
        &mut self,
        now: UnixSecs,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
        effects: &mut VecDeque<Effect>,
    ) {
        let tips: BTreeSet<CommitSha> = self
            .state
            .pending_finalizations
            .values()
            .filter(|p| !p.landed)
            .map(|p| p.landed_tip.clone())
            .collect();
        if tips.is_empty() {
            return;
        }
        let target = format!("refs/remotes/origin/{}", self.settings.target_branch);
        for new_tip in tips {
            let landed = self
                .git
                .rev_parse(&target)
                .and_then(|main| self.git.is_ancestor(&new_tip, &main));
            match landed {
                Ok(landed) => effects.extend(step(
                    &mut self.state,
                    Event::LinearLandResolved { new_tip, landed },
                    &self.settings.queue,
                )),
                Err(err) => eprintln!(
                    "[locktender] cannot tell whether {} landed, retrying: {err}",
                    new_tip.as_str()
                ),
            }
        }
        self.drain_effects(now, host, calibrations, effects).await;
    }

    /// Memoizes `pr_head` merge-base diff inspection in memory so repeat poll ticks across
    /// 50–100 queued agent PRs spawn zero `git diff` child processes and never inflate PR size
    /// as `main` advances ahead of older PR branches.
    fn enrich_candidate_from_git(&mut self, main_sha: &CommitSha, pr: &mut CandidatePr) {
        let key = (CommitSha("merge-base".into()), pr.head_sha.clone());
        let stats = if let Some(cached) = self.diff_cache.get(&key).cloned() {
            Some(cached)
        } else if let Ok(files) = self.git.pr_changed_files(main_sha, &pr.head_sha) {
            let route = classify_pr_scope(
                &files,
                &self.settings.global_trigger_paths,
                &self.settings.fast_track_paths,
                &self.settings.scopes,
            );
            let computed = CachedDiffStats {
                changed_files_count: files.len(),
                all_fast_track: matches!(route, ScopeRoute::FastTrack { .. })
                    || (!files.is_empty()
                        && !self.settings.fast_track_paths.is_empty()
                        && files
                            .iter()
                            .all(|p| path_matches_any(p, &self.settings.fast_track_paths))),
                scope: route.queue_scope_opt(),
            };
            if self.diff_cache.len() >= MAX_DIFF_CACHE_ENTRIES {
                self.diff_cache.clear();
            }
            self.diff_cache.insert(key, computed.clone());
            Some(computed)
        } else {
            None
        };

        if let Some(s) = stats
            && s.changed_files_count > 0
        {
            pr.changed_files_count = s.changed_files_count;
            if pr.priority == Priority::P2 && s.all_fast_track {
                pr.priority = Priority::FastTrack;
                pr.scope = None;
            } else if !pr.priority.uses_fast_profile() {
                pr.scope = s.scope;
            }
        }
    }

    async fn drain_effects(
        &mut self,
        now: UnixSecs,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
        queue: &mut VecDeque<Effect>,
    ) {
        while let Some(effect) = queue.pop_front() {
            match effect {
                Effect::AssembleBatch {
                    batch_id,
                    slot,
                    base_sha,
                    candidates,
                    max_prs,
                    profile,
                } => {
                    // Like `RestitchAndLand`: a remote batch slot borrows an idle local slot.
                    let work_slot = self.regen_work_slot(Some(slot));
                    let trusted_base = self.regenerate_base_trusted(&base_sha);
                    let git_bg = self.git.clone();
                    let base_bg = base_sha.clone();
                    let cands_bg = candidates;
                    let strategy = self.settings.merge_strategy;
                    let resolvers_bg = self.batch_conflict_resolvers();
                    let sandbox_bg = self.settings.regen_sandbox.clone();
                    let preserve_bg = self.settings.preserve_caches.clone();
                    let build_res = tokio::task::spawn_blocking(move || {
                        git_bg.build_batch_chain_up_to_with_resolvers(
                            batch_id,
                            &base_bg,
                            &cands_bg,
                            max_prs,
                            strategy,
                            &ConflictResolveContext {
                                resolvers: &resolvers_bg,
                                work_slot,
                                ci_slot: Some(slot),
                                preserve_caches: &preserve_bg,
                                sandbox: sandbox_bg.as_ref(),
                                trusted_base,
                            },
                        )
                    })
                    .await;
                    let chain = match build_res {
                        Ok(Ok(c)) => c,
                        Ok(Err(git_err)) => {
                            let is_permanent = git_err.is_permanent_assembly_error();
                            eprintln!(
                                "[locktender] AssembleBatch #{batch_id} on slot-{slot} failed (permanent={is_permanent}): {git_err:#}"
                            );
                            let _ = self.store.record_audit(
                                now,
                                "batch_assembly_failed",
                                Some(batch_id),
                                0,
                                &format!("slot={slot} permanent={is_permanent} err={git_err}"),
                            );
                            let plan = self.compute_admission(host, calibrations);
                            let rollback = step(
                                &mut self.state,
                                Event::BatchAssemblyFailed {
                                    now,
                                    slot,
                                    batch_id,
                                    is_permanent,
                                },
                                &plan.queue_config,
                            );
                            queue.extend(rollback);
                            continue;
                        }
                        Err(join_err) => {
                            eprintln!(
                                "[locktender] AssembleBatch #{batch_id} on slot-{slot} worker panicked: {join_err}"
                            );
                            let plan = self.compute_admission(host, calibrations);
                            let rollback = step(
                                &mut self.state,
                                Event::BatchAssemblyFailed {
                                    now,
                                    slot,
                                    batch_id,
                                    is_permanent: false,
                                },
                                &plan.queue_config,
                            );
                            queue.extend(rollback);
                            continue;
                        }
                    };
                    self.record_regen_failures(now, batch_id, &chain.regen_failures);
                    if !chain.auto_resolved.is_empty() {
                        let summary: Vec<String> = chain
                            .auto_resolved
                            .iter()
                            .map(|ar| {
                                format!("pr=#{} files={:?} via {:?}", ar.pr, ar.files, ar.resolvers)
                            })
                            .collect();
                        let _ = self.store.record_audit(
                            now,
                            "conflict_auto_resolved",
                            Some(batch_id),
                            chain.auto_resolved.len(),
                            &summary.join("; "),
                        );
                    }
                    let plan = self.compute_admission(host, calibrations);
                    let follow = step(
                        &mut self.state,
                        Event::BatchAssembled {
                            now,
                            batch_id,
                            slot,
                            base_sha,
                            tip_sha: chain.tip_sha,
                            included_prs: chain.included_prs,
                            noop_prs: chain.noop_prs,
                            rejected_conflicts: chain.rejected_conflicts,
                            profile,
                        },
                        &plan.queue_config,
                    );
                    queue.extend(follow);
                }
                Effect::SettleNoopPrs { prs } => {
                    if let Some(ref main_sha) = self.state.main_sha
                        && let Some(hook) = &self.on_landed_hook
                    {
                        hook(&prs, main_sha);
                    }
                    for &pr in &prs {
                        let _ = self.store.remove_priority_override(pr);
                    }
                    let labels = self.resolve_pr_labels(&prs);
                    let _ = self.store.record_audit(
                        now,
                        "noop_pr_settled",
                        None,
                        prs.len(),
                        &format!("noop_already_in_main={labels:?}"),
                    );
                }
                Effect::StartSlotRun {
                    slot,
                    batch_id,
                    base_sha,
                    commit_sha,
                    profile,
                    scope,
                    attempt,
                } => {
                    let plan = self.compute_admission(host, calibrations);
                    let quota = plan.quotas.get(&slot).copied();
                    let warmth = quota.map_or_else(
                        || {
                            self.git
                                .inspect_slot_warmth(slot, &self.settings.preserve_caches)
                        },
                        |q| q.warmth,
                    );
                    let cmd_override = if profile == RunProfile::Full {
                        scope
                            .as_ref()
                            .and_then(|s| self.settings.scopes.get(s))
                            .and_then(|sc| sc.cmd.clone())
                    } else {
                        None
                    };
                    let quarantined_tests = if self.settings.flaky.enabled {
                        self.store
                            .expire_and_list_active_quarantined(now)
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    let scope_tag = scope.as_deref().unwrap_or("global");
                    let _ = self
                        .forge
                        .set_gate_status(
                            &commit_sha,
                            &self.settings.gate_context,
                            GateStatus::Pending,
                            &format!(
                                "Locktender testing batch #{batch_id} on slot-{slot} [scope={scope_tag}] ({}, try {attempt})",
                                warmth.as_str()
                            ),
                        )
                        .await;
                    if let Err(err) = self
                        .ci
                        .start_slot(SlotRunSpec {
                            slot,
                            batch_id,
                            base_sha,
                            commit_sha: commit_sha.clone(),
                            profile,
                            scope: scope.clone(),
                            cmd_override,
                            attempt,
                            warmth,
                            allocated_cores: quota.map(|q| q.cores),
                            allocated_ram_mb: quota.map(|q| q.ram_mb),
                            quarantined_tests,
                            // Same whole-tree trust as `Regenerate`: the batch tip is trusted only
                            // if its PRs and every speculative ancestor are non-fork. Untrusted
                            // runs get a separate cache namespace (fail closed on unknown tips).
                            trusted: self.regenerate_base_trusted(&commit_sha),
                        })
                        .await
                    {
                        eprintln!(
                            "[locktender] StartSlotRun batch #{batch_id} on slot-{slot} failed: {err}"
                        );
                        let _ = self.store.record_audit(
                            now,
                            "slot_start_failed",
                            Some(batch_id),
                            0,
                            &format!("slot={slot} err={err}"),
                        );
                        let rollback = step(
                            &mut self.state,
                            Event::SlotStartFailed {
                                now,
                                slot,
                                batch_id,
                            },
                            &plan.queue_config,
                        );
                        queue.extend(rollback);
                        continue;
                    }
                    let audit_kind = match profile {
                        RunProfile::Full => "slot_started_full",
                        RunProfile::Fast => "slot_started_fast",
                    };
                    let _ = self.store.record_audit(
                        now,
                        audit_kind,
                        Some(batch_id),
                        1,
                        &format!(
                            "slot={slot} try={attempt} warmth={} sha={}",
                            warmth.as_str(),
                            commit_sha.as_str()
                        ),
                    );
                    // A successful start proves setup infra works (ends any infra outage backoff).
                    let started = step(
                        &mut self.state,
                        Event::SlotRunStarted {
                            now,
                            slot,
                            batch_id,
                        },
                        &plan.queue_config,
                    );
                    queue.extend(started);
                    if self.plugins.has_subscribers("batch.started") {
                        let env = self.build_envelope(
                            now,
                            "batch.started",
                            "low",
                            format!("[locktender:started] batch #{batch_id} on slot-{slot} [scope={scope_tag}]"),
                            format!(
                                "Locktender started batch #{batch_id} on `slot-{slot}` (`{scope_tag}`, `{}`, try {attempt}, sha `{}`).",
                                warmth.as_str(),
                                commit_sha.as_str()
                            ),
                            payload_json(&BatchStartedPayload {
                                batch_id,
                                slot,
                                scope: scope_tag,
                                profile,
                                warmth: warmth.as_str(),
                                attempt,
                                commit_sha: commit_sha.as_str(),
                            }),
                        );
                        self.plugins.spawn_event(env);
                    }
                }
                Effect::CancelSlotRun { slot, batch_id } => {
                    if let Err(err) = self.ci.cancel_slot(slot).await {
                        eprintln!("[locktender] cancel_slot({slot}) warning: {err}");
                    }
                    let _ = self.store.record_audit(
                        now,
                        "slot_cancelled",
                        Some(batch_id),
                        1,
                        &format!("slot={slot}"),
                    );
                }
                Effect::InspectMainDrift {
                    slot,
                    batch_id,
                    old_base,
                    new_main,
                    batch_tip,
                    candidates,
                    elapsed_ratio_pct,
                } => {
                    let git_bg = self.git.clone();
                    let old_bg = old_base.clone();
                    let new_bg = new_main.clone();
                    let tip_bg = batch_tip.clone();
                    let cands_bg = candidates;
                    let global_bg = self.settings.global_trigger_paths.clone();
                    let fast_bg = self.settings.fast_track_paths.clone();
                    let resolvers_bg = self.batch_conflict_resolvers();
                    let drift_res = tokio::task::spawn_blocking(move || {
                        git_bg.analyze_main_drift_with_resolvers(
                            &old_bg,
                            &new_bg,
                            &tip_bg,
                            &cands_bg,
                            &global_bg,
                            &fast_bg,
                            &resolvers_bg,
                            elapsed_ratio_pct,
                        )
                    })
                    .await
                    .map_err(|e| anyhow::anyhow!("InspectMainDrift worker panicked: {e}"))
                    .and_then(|r| r.map_err(anyhow::Error::from));
                    let mut input = match drift_res {
                        Ok(inp) => inp,
                        Err(err) => {
                            eprintln!(
                                "[locktender] InspectMainDrift batch #{batch_id} on slot-{slot} error (falling back to conservative rebuild): {err:#}"
                            );
                            locktender_core::MainDriftInput {
                                has_git_conflict: false,
                                conflicting_prs: Vec::new(),
                                touched_global_trigger: true,
                                paths_overlap: true,
                                main_only_touched_fast_paths: false,
                                elapsed_ratio_pct,
                            }
                        }
                    };
                    // Symmetric shared-code semantic guard (`RFC 0007` Section 3.2):
                    // If `[scopes.*]` is active and either `new_main` or the in-flight batch modified
                    // an unscoped/shared path (e.g. `shared/proto.rs`), require clean re-verification
                    // even when files have zero textual Git conflict.
                    if !self.settings.scopes.is_empty() && !input.has_git_conflict {
                        let main_diff = self.git.changed_files(&old_base, &new_main);
                        let batch_diff = self.git.changed_files(&old_base, &batch_tip);
                        if self.may_touch_shared_path(main_diff)
                            || self.may_touch_shared_path(batch_diff)
                        {
                            input.touched_global_trigger = true;
                        }
                    }
                    let plan = self.compute_admission(host, calibrations);
                    let follow = step(
                        &mut self.state,
                        Event::MainDriftInspected {
                            now,
                            slot,
                            batch_id,
                            new_main,
                            input,
                        },
                        &plan.queue_config,
                    );
                    queue.extend(follow);
                }
                Effect::LandBatch {
                    batch_id,
                    expected_base,
                    new_tip,
                    merged_prs,
                } => {
                    if let Err(err) = self
                        .land_tip(
                            now,
                            batch_id,
                            &expected_base,
                            &new_tip,
                            merged_prs,
                            host,
                            calibrations,
                            queue,
                        )
                        .await
                    {
                        eprintln!(
                            "[locktender] LandBatch #{batch_id} failed transiently (rolling back landing_batches): {err:#}"
                        );
                        let _ = self.store.record_audit(
                            now,
                            "batch_land_errored",
                            Some(batch_id),
                            0,
                            &format!("{err:#}"),
                        );
                        let plan = self.compute_admission(host, calibrations);
                        let rollback = step(
                            &mut self.state,
                            Event::BatchLandErrored { now, batch_id },
                            &plan.queue_config,
                        );
                        queue.extend(rollback);
                    }
                }
                Effect::RestitchAndLand {
                    batch_id,
                    new_base,
                    candidates,
                } => {
                    // Preserve full `[[queue.conflict_resolvers]]` (including `regenerate`) so a CI-passed
                    // batch whose lockfile conflict had already been auto-resolved is never falsely rejected
                    // during restitch. If any resolver fires during restitch, route the regenerated tip
                    // through `RestitchNeedsFastVerify` instead of pushing untested output to `target_branch`.
                    // `regenerate` borrows only a real idle local slot; with none free it fails with the
                    // transient `RegenerateSlotUnavailable`, rolled back below via `BatchLandErrored`
                    // (PRs stay queued, never rejected) and retried on a later tick.
                    let idle_local_slot = self.regen_work_slot(None);
                    let trusted_base = self.regenerate_base_trusted(&new_base);
                    let git_bg = self.git.clone();
                    let new_base_bg = new_base.clone();
                    let restitch_shas: BTreeMap<PrNumber, CommitSha> = candidates
                        .iter()
                        .map(|c| (c.number, c.head_sha.clone()))
                        .collect();
                    let cands_bg = candidates;
                    let strategy = self.settings.merge_strategy;
                    let resolvers_bg = self.batch_conflict_resolvers();
                    let sandbox_bg = self.settings.regen_sandbox.clone();
                    let preserve_bg = self.settings.preserve_caches.clone();
                    let restitch_res = tokio::task::spawn_blocking(move || {
                        git_bg.build_batch_chain_up_to_with_resolvers(
                            batch_id,
                            &new_base_bg,
                            &cands_bg,
                            cands_bg.len(),
                            strategy,
                            &ConflictResolveContext {
                                resolvers: &resolvers_bg,
                                work_slot: idle_local_slot,
                                ci_slot: None,
                                preserve_caches: &preserve_bg,
                                sandbox: sandbox_bg.as_ref(),
                                trusted_base,
                            },
                        )
                    })
                    .await
                    .map_err(|e| anyhow::anyhow!("RestitchAndLand worker panicked: {e}"))
                    .and_then(|r| r.map_err(anyhow::Error::from));
                    let chain = match restitch_res {
                        Ok(c) => c,
                        Err(err) => {
                            eprintln!(
                                "[locktender] RestitchAndLand #{batch_id} build failed transiently: {err:#}"
                            );
                            let _ = self.store.record_audit(
                                now,
                                "batch_land_errored",
                                Some(batch_id),
                                0,
                                &format!("{err:#}"),
                            );
                            let plan = self.compute_admission(host, calibrations);
                            let rollback = step(
                                &mut self.state,
                                Event::BatchLandErrored { now, batch_id },
                                &plan.queue_config,
                            );
                            queue.extend(rollback);
                            continue;
                        }
                    };
                    self.record_regen_failures(now, batch_id, &chain.regen_failures);
                    if !chain.auto_resolved.is_empty() {
                        let summary: Vec<String> = chain
                            .auto_resolved
                            .iter()
                            .map(|ar| {
                                format!("pr=#{} files={:?} via {:?}", ar.pr, ar.files, ar.resolvers)
                            })
                            .collect();
                        let _ = self.store.record_audit(
                            now,
                            "conflict_auto_resolved_restitch",
                            Some(batch_id),
                            chain.auto_resolved.len(),
                            &summary.join("; "),
                        );
                    }
                    if !chain.noop_prs.is_empty() {
                        queue.push_back(Effect::SettleNoopPrs {
                            prs: chain.noop_prs,
                        });
                    }
                    if !chain.rejected_conflicts.is_empty() {
                        let conflicts = chain
                            .rejected_conflicts
                            .into_iter()
                            .filter_map(|(pr, files)| {
                                restitch_shas.get(&pr).map(|sha| (pr, sha.clone(), files))
                            })
                            .collect();
                        queue.extend(step(
                            &mut self.state,
                            Event::RestitchConflicted { now, conflicts },
                            &self.settings.queue,
                        ));
                    }
                    if !chain.included_prs.is_empty() {
                        if !chain.auto_resolved.is_empty() {
                            // Never push newly auto-resolved/regenerated files to `target_branch` untested:
                            // verify the restitched tip via `FastVerify` first!
                            let plan = self.compute_admission(host, calibrations);
                            let verify_effs = step(
                                &mut self.state,
                                Event::RestitchNeedsFastVerify {
                                    now,
                                    batch_id,
                                    new_base,
                                    tip_sha: chain.tip_sha,
                                    prs: chain.included_prs,
                                },
                                &plan.queue_config,
                            );
                            queue.extend(verify_effs);
                        } else if let Err(err) = self
                            .land_tip(
                                now,
                                batch_id,
                                &new_base,
                                &chain.tip_sha,
                                chain.included_prs,
                                host,
                                calibrations,
                                queue,
                            )
                            .await
                        {
                            eprintln!(
                                "[locktender] RestitchAndLand #{batch_id} push failed transiently: {err:#}"
                            );
                            let _ = self.store.record_audit(
                                now,
                                "batch_land_errored",
                                Some(batch_id),
                                0,
                                &format!("{err:#}"),
                            );
                            let plan = self.compute_admission(host, calibrations);
                            let rollback = step(
                                &mut self.state,
                                Event::BatchLandErrored { now, batch_id },
                                &plan.queue_config,
                            );
                            queue.extend(rollback);
                        }
                    } else {
                        // Every PR in the restitch became a no-op or conflicted: release landing_batches!
                        let plan = self.compute_admission(host, calibrations);
                        let cleanup = step(
                            &mut self.state,
                            Event::BatchLandErrored { now, batch_id },
                            &plan.queue_config,
                        );
                        queue.extend(cleanup);
                    }
                }
                Effect::RejectPr {
                    pr,
                    head_sha,
                    reason,
                } => {
                    let cached_meta = self.candidate_meta_cache.get(&pr).cloned();
                    let branch_label = cached_meta
                        .as_ref()
                        .map(|(t, _)| t.clone())
                        .or_else(|| self.resolve_pr_labels(&[pr]).into_iter().next())
                        .unwrap_or_else(|| format!("#{pr}"));
                    let author = cached_meta.and_then(|(_, a)| a);
                    if let Err(err) = self.forge.reject_pr(pr, &reason).await {
                        eprintln!(
                            "[locktender] forge.reject_pr(#{pr}) failed transiently (queued for retry): {err}"
                        );
                        let _ = self.store.record_audit(
                            now,
                            "pr_rejection_failed",
                            None,
                            1,
                            &format!("pr=#{pr} ref={branch_label} err={err}"),
                        );
                        let plan = self.compute_admission(host, calibrations);
                        let retry_effs = step(
                            &mut self.state,
                            Event::PrRejectionFailed {
                                pr,
                                head_sha,
                                reason,
                            },
                            &plan.queue_config,
                        );
                        queue.extend(retry_effs);
                        continue;
                    }
                    let _ = self.store.remove_priority_override(pr);
                    let plan = self.compute_admission(host, calibrations);
                    let ack_effs = step(
                        &mut self.state,
                        Event::PrRejectionConfirmed { pr, head_sha },
                        &plan.queue_config,
                    );
                    queue.extend(ack_effs);
                    let kind = match &reason {
                        RejectionReason::MergeConflict { .. } => "pr_rejected_conflict",
                        RejectionReason::CiFailed { .. } => "pr_rejected_ci",
                    };
                    let _ = self.store.record_audit(
                        now,
                        kind,
                        None,
                        1,
                        &format!("pr=#{pr} ref={branch_label}"),
                    );
                    self.emit_plugin_rejection(now, pr, &branch_label, author.as_deref(), &reason)
                        .await;
                }
                Effect::FinalizeLandedPr {
                    pr,
                    landed_tip,
                    strategy,
                } => {
                    let closed = self
                        .forge
                        .finalize_linear_landed_prs(&[pr], &landed_tip, strategy)
                        .await;
                    let event = match closed {
                        Ok(()) => Event::PrFinalized { pr, landed_tip },
                        Err(err) => {
                            eprintln!(
                                "[locktender] closing landed PR #{pr} failed (queued for retry): {err}"
                            );
                            Event::PrFinalizeFailed {
                                now,
                                pr,
                                landed_tip,
                            }
                        }
                    };
                    queue.extend(step(&mut self.state, event, &self.settings.queue));
                }
                Effect::Audit { kind, prs, detail } => {
                    eprintln!("[locktender] {kind} prs={prs:?}: {detail}");
                    let _ = self.store.record_audit(
                        now,
                        &kind,
                        None,
                        prs.len(),
                        &format!("prs={prs:?} {detail}"),
                    );
                }
            }
        }
    }

    /// Whether a drift diff reaches code outside every scope. A diff that could not be computed
    /// may, so it forces re-verification.
    fn may_touch_shared_path(&self, diff: Result<BTreeSet<String>, GitError>) -> bool {
        diff.map_or(true, |files| {
            diff_touches_unscoped_shared_path(
                &files,
                &self.settings.global_trigger_paths,
                &self.settings.fast_track_paths,
                &self.settings.scopes,
            )
        })
    }

    async fn evaluate_pre_land_gate(
        &self,
        now: UnixSecs,
        batch_id: BatchId,
        expected_base: &CommitSha,
        new_tip: &CommitSha,
        merged_prs: &[PrNumber],
    ) -> locktender_forge::plugins::PolicyGateVerdict {
        let pre_land_branches = self.resolve_pr_labels(merged_prs);
        let pre_land_env = self.build_envelope(
            now,
            "pre_land",
            "normal",
            format!(
                "[locktender:pre_land] batch #{batch_id} -> {}",
                self.settings.target_branch
            ),
            format!(
                "Evaluating `pre_land` policy gate for batch #{batch_id}: {}",
                pre_land_branches.join(", ")
            ),
            payload_json(&PreLandPayload {
                batch_id,
                expected_base: expected_base.as_str(),
                new_tip: new_tip.as_str(),
                prs: merged_prs,
                branches: &pre_land_branches,
            }),
        );
        self.plugins.evaluate_policy_gate(&pre_land_env).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn land_tip(
        &mut self,
        now: UnixSecs,
        batch_id: locktender_core::BatchId,
        expected_base: &CommitSha,
        new_tip: &CommitSha,
        merged_prs: Vec<PrNumber>,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
        queue: &mut VecDeque<Effect>,
    ) -> anyhow::Result<()> {
        let gate_verdict = self
            .evaluate_pre_land_gate(now, batch_id, expected_base, new_tip, &merged_prs)
            .await;
        if !gate_verdict.allow {
            let reason = gate_verdict
                .reason
                .unwrap_or_else(|| "denied by pre_land policy_gate".into());
            let _ = self
                .forge
                .set_gate_status(
                    new_tip,
                    &self.settings.gate_context,
                    GateStatus::Pending,
                    &format!("Locktender pre_land policy hold: {reason}"),
                )
                .await;
            let _ = self.store.record_audit(
                now,
                "pre_land_held",
                Some(batch_id),
                merged_prs.len(),
                &reason,
            );
            let plan = self.compute_admission(host, calibrations);
            let hold_effs = step(
                &mut self.state,
                Event::BatchHeldByPolicy {
                    now,
                    batch_id,
                    expected_base: expected_base.clone(),
                    new_tip: new_tip.clone(),
                    merged_prs,
                },
                &plan.queue_config,
            );
            queue.extend(hold_effs);
            return Ok(());
        }

        let _ = self
            .forge
            .set_gate_status(
                new_tip,
                &self.settings.gate_context,
                GateStatus::Success,
                &format!(
                    "Locktender verified {} PR(s) in batch #{batch_id}",
                    merged_prs.len()
                ),
            )
            .await;

        let strategy = self.settings.merge_strategy;
        if !strategy.preserves_second_parent() {
            // The forge will not see these PRs as merged. Persist that they must be closed before
            // the push, so neither a lost push result nor a crash leaves them open.
            queue.extend(step(
                &mut self.state,
                Event::LinearLandPrepared {
                    batch_id,
                    new_tip: new_tip.clone(),
                    strategy,
                    prs: merged_prs.clone(),
                },
                &self.settings.queue,
            ));
            self.store.save_state(&self.state, now)?;
        }

        let pushed = {
            let git = self.git.clone();
            let (base, tip) = (expected_base.clone(), new_tip.clone());
            let target = self.settings.target_branch.clone();
            tokio::task::spawn_blocking(move || git.fast_forward_remote(&base, &tip, &target))
                .await??
        };
        match pushed {
            FastForwardOutcome::Updated => {
                // Capture branch labels BEFORE `BatchLanded` removes landed PRs from `state.candidates`,
                // then transition `QueueState` immediately (E1c: a best-effort SQLite audit error AFTER
                // an already-pushed fast-forward MUST NEVER roll back `BatchLanded` into `BatchLandErrored`!).
                let landed_branches = self.resolve_pr_labels(&merged_prs);
                let landed_changed = self
                    .git
                    .changed_files(expected_base, new_tip)
                    .unwrap_or_default();
                let q_hits = self
                    .last_quarantine_hits_by_batch
                    .remove(&batch_id)
                    .unwrap_or_default();
                let prs_for_post = merged_prs.clone();

                let plan = self.compute_admission(host, calibrations);
                let follow = step(
                    &mut self.state,
                    Event::BatchLanded {
                        now,
                        batch_id,
                        new_main_sha: new_tip.clone(),
                        merged_prs,
                    },
                    &plan.queue_config,
                );
                queue.extend(follow);

                for &pr in &prs_for_post {
                    let _ = self.store.remove_priority_override(pr);
                }
                if let Some(hook) = &self.on_landed_hook {
                    hook(&prs_for_post, new_tip);
                }
                if let Err(err) = self.store.record_audit(
                    now,
                    "batch_landed",
                    Some(batch_id),
                    prs_for_post.len(),
                    &format!("prs={prs_for_post:?} tip={}", new_tip.as_str()),
                ) {
                    eprintln!(
                        "[locktender] non-fatal audit write error after landing batch #{batch_id}: {err:#}"
                    );
                }
                self.emit_plugin_landed(
                    now,
                    batch_id,
                    new_tip,
                    &prs_for_post,
                    &landed_branches,
                    &q_hits,
                )
                .await;
                if let Ok(resolved_mfs) = self.store.resolve_main_flakes_touched_by_diff(
                    now,
                    &landed_changed,
                    &landed_branches,
                ) {
                    let reason = format!(
                        "fix touching failing test path landed in {}",
                        landed_branches.join(", ")
                    );
                    for (mf, was_quarantined) in resolved_mfs {
                        self.emit_plugin_main_flake_resolved(now, &mf, was_quarantined, &reason)
                            .await;
                    }
                }
            }
            FastForwardOutcome::RejectedNonFastForward { .. } => {
                self.spawn_fetch().await??;
                let observed = self.git.rev_parse(&format!(
                    "refs/remotes/origin/{}",
                    self.settings.target_branch
                ))?;
                let plan = self.compute_admission(host, calibrations);
                let follow = step(
                    &mut self.state,
                    Event::BatchLandFailedNonFastForward {
                        now,
                        batch_id,
                        observed_main_sha: observed,
                        prs: merged_prs,
                    },
                    &plan.queue_config,
                );
                queue.extend(follow);
            }
            FastForwardOutcome::RejectedByRemotePolicy { detail } => {
                eprintln!(
                    "[locktender] batch #{batch_id} push refused by remote policy (`! [remote rejected]`): {detail}"
                );
                let _ = self.store.record_audit(
                    now,
                    "batch_land_remote_rejected",
                    Some(batch_id),
                    merged_prs.len(),
                    &detail,
                );
                if self.plugins.has_subscribers("batch.land_rejected") {
                    let branches = self.resolve_pr_labels(&merged_prs);
                    let env = self.build_envelope(
                        now,
                        "batch.land_rejected",
                        "high",
                        format!(
                            "[locktender:land-rejected] batch #{batch_id} refused by remote policy on `{}`",
                            self.settings.target_branch
                        ),
                        format!(
                            "Remote refused fast-forward push of batch #{batch_id} ({}) to `{}`:\n{detail}\n\nLocktender applied exponential backoff so CI does not spin.",
                            branches.join(", "),
                            self.settings.target_branch
                        ),
                        payload_json(&BatchLandRejectedPayload {
                            batch_id,
                            target_branch: &self.settings.target_branch,
                            prs: &merged_prs,
                            branches: &branches,
                            detail: &detail,
                        }),
                    );
                    self.plugins.spawn_event(env);
                }
                let plan = self.compute_admission(host, calibrations);
                let follow = step(
                    &mut self.state,
                    Event::BatchLandRejectedByRemote {
                        now,
                        batch_id,
                        detail,
                    },
                    &plan.queue_config,
                );
                queue.extend(follow);
            }
        }
        Ok(())
    }

    fn resolve_pr_labels(&self, prs: &[PrNumber]) -> Vec<String> {
        let ticket_map: BTreeMap<PrNumber, String> = self
            .store
            .list_branch_tickets(None, 200)
            .unwrap_or_default()
            .into_iter()
            .map(|t| (t.id, t.branch))
            .collect();

        prs.iter()
            .map(|id| {
                self.state
                    .candidates
                    .get(id)
                    .map(|c| c.title.clone())
                    .or_else(|| ticket_map.get(id).cloned())
                    .unwrap_or_else(|| format!("#{id}"))
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    async fn audit_flaky_outcome(
        &mut self,
        now: UnixSecs,
        slot: SlotId,
        batch: &locktender_core::BatchRun,
        passed: bool,
        log_tail: &str,
        attempt_log_path: Option<String>,
        attempt_junit_path: Option<&str>,
        warmth: SlotWarmth,
        host_load1: f64,
    ) -> (bool, bool) {
        let full_log = attempt_log_path
            .as_deref()
            .and_then(|p| read_run_log(std::path::Path::new(p)).ok());
        let junit_xml = attempt_junit_path.and_then(|p| std::fs::read_to_string(p).ok());
        let log_source = full_log.as_deref().unwrap_or(log_tail);
        let audit =
            extract_audit_with_registry(junit_xml.as_deref(), log_source, &self.language_registry);
        let real_failures: Vec<String> = audit
            .failed_tests
            .iter()
            .filter(|id| is_quarantinable_test_id(id))
            .cloned()
            .collect();
        let has_real_test_failure = !real_failures.is_empty();
        let key = (batch.id, batch.tip_sha.clone());

        if !passed {
            let branches = self.resolve_pr_labels(&batch.prs);
            let batch_changed = self
                .git
                .changed_files(&batch.base_sha, &batch.tip_sha)
                .unwrap_or_default();
            let untouched_failures: Vec<(String, Option<String>)> = real_failures
                .iter()
                .filter(|tid| !pr_touches_failing_test(tid, &batch_changed))
                .map(|tid| (tid.clone(), extract_test_log_excerpt(log_source, tid)))
                .collect();

            let fail_ctx = FlakeBatchContext {
                batch_id: batch.id,
                slot_id: slot,
                profile: batch.profile,
                commit_sha: batch.tip_sha.0.clone(),
                branches,
                warmth,
                host_load1,
                log_path: attempt_log_path.clone(),
            };
            let mut main_flake_only = false;
            if let Ok((active_main_flakes, alertable)) =
                self.store.record_untouched_failures_and_detect_main_flakes(
                    now,
                    &self.settings.flaky,
                    &fail_ctx,
                    &untouched_failures,
                )
            {
                for mf in alertable {
                    self.emit_plugin_main_flake(now, &mf).await;
                }
                main_flake_only = self.settings.flaky.main_flake_enabled
                    && has_real_test_failure
                    && audit
                        .failed_tests
                        .iter()
                        .all(|id| is_quarantinable_test_id(id))
                    && untouched_failures.len() == real_failures.len()
                    && real_failures
                        .iter()
                        .all(|tid| active_main_flakes.contains(tid));
            }

            if batch.retries_used == 0 {
                self.pending_failed_attempts.insert(
                    key,
                    PendingFailedAttempt {
                        failed_tests: audit.failed_tests,
                        failed_stage: audit.failed_stage,
                        log_path: attempt_log_path,
                        host_load1,
                        warmth,
                    },
                );
            } else {
                // Failed retry on the exact same commit_sha -> deterministic bug (or main-flake), not a 1-off retry pass.
                self.pending_failed_attempts.remove(&key);
            }
            return (has_real_test_failure, main_flake_only);
        }

        let branches = self.resolve_pr_labels(&batch.prs);
        if batch.retries_used > 0
            && let Some(prev) = self.pending_failed_attempts.remove(&key)
            && !prev.failed_tests.is_empty()
        {
            let ctx = FlakeBatchContext {
                batch_id: batch.id,
                slot_id: slot,
                profile: batch.profile,
                commit_sha: batch.tip_sha.0.clone(),
                branches: branches.clone(),
                warmth: prev.warmth,
                host_load1: prev.host_load1,
                log_path: prev.log_path,
            };
            if let Ok(newly_quarantined) = self.store.record_proven_flakes(
                now,
                &self.settings.flaky,
                &ctx,
                &prev.failed_tests,
                prev.failed_stage.as_deref(),
            ) {
                for rec in newly_quarantined {
                    self.emit_plugin_quarantine(now, &rec, &branches).await;
                }
            }
        }

        if !audit.quarantine_hits.is_empty() {
            self.last_quarantine_hits_by_batch
                .insert(batch.id, audit.quarantine_hits.clone());
        }
        let pass_ctx = FlakeBatchContext {
            batch_id: batch.id,
            slot_id: slot,
            profile: batch.profile,
            commit_sha: batch.tip_sha.0.clone(),
            branches,
            warmth,
            host_load1,
            log_path: attempt_log_path,
        };
        let _ = self.store.record_quarantine_hits_and_clean_pass(
            now,
            &self.settings.flaky,
            &pass_ctx,
            &audit.quarantine_hits,
        );
        (has_real_test_failure, false)
    }

    async fn emit_plugin_main_flake(&self, now: UnixSecs, rec: &MainFlakeRecord) {
        if !self
            .plugins
            .has_any_subscribers(&["flaky.main_flake", "flaky.quarantined"])
        {
            return;
        }
        let batch_tags: Vec<String> = rec.batch_ids.iter().map(|b| format!("#{b}")).collect();
        let quarantine_line = if rec.status == "quarantined" {
            format!(
                "- temporary_quarantine: **ACTIVE** (`main_flake_auto_quarantine = true`, TTL {}h or until a branch touching this test lands; injected into `LOCKTENDER_QUARANTINED_TESTS`)",
                self.settings.flaky.main_flake_quarantine_ttl_hours
            )
        } else {
            format!(
                "- queue_protection: **HOLD WITHOUT BISECT/REJECT** (`main_flake_auto_quarantine = false`; branches failing solely on this test stay queued instead of being bisected or rejected; cooldown={}s)",
                self.settings.flaky.main_flake_retry_cooldown_secs
            )
        };
        let excerpt_block = rec
            .last_log_excerpt
            .as_deref()
            .map(|ex| format!("\nLast log excerpt:\n```text\n{ex}\n```"))
            .unwrap_or_default();
        let subject = format!(
            "[locktender:main-flake] {} failed in {} unrelated batches ({})",
            rec.test_id,
            rec.distinct_batches,
            batch_tags.join(", ")
        );
        let body = format!(
            "Locktender detected a `main` branch defect/flake failing across {} pairwise-disjoint unrelated batches:\n\
             - test: `{}`\n\
             - batches: {} (branches: {})\n\
             - last_log: {}\n\
             {quarantine_line}{excerpt_block}\n\n\
             Action for coordinator: dispatch a high-priority `fix/*` branch on `{}` (or clear manually via `locktender flaky resolve --test '{}'`).",
            rec.distinct_batches,
            rec.test_id,
            batch_tags.join(", "),
            rec.branches.join(", "),
            rec.last_log_path.as_deref().unwrap_or("<log_tail>"),
            self.settings.target_branch,
            rec.test_id,
        );
        let env = self.build_envelope(
            now,
            "flaky.main_flake",
            "high",
            subject,
            body,
            payload_json(&MainFlakePayload {
                test_id: &rec.test_id,
                status: &rec.status,
                distinct_batches: rec.distinct_batches,
                batch_ids: &rec.batch_ids,
                branches: &rec.branches,
                quarantined_until: rec.quarantined_until,
                last_log_excerpt: rec.last_log_excerpt.as_deref(),
                last_log_path: rec.last_log_path.as_deref(),
            }),
        );
        self.plugins
            .spawn_event_with_aliases(env, &["flaky.quarantined"]);
        let _ = self
            .store
            .mark_main_flake_notified(&rec.test_id, rec.distinct_batches);
        let _ = self.store.record_audit(
            now,
            "plugin_notified_main_flake",
            None,
            rec.distinct_batches,
            &rec.test_id,
        );
    }

    async fn emit_plugin_main_flake_resolved(
        &self,
        now: UnixSecs,
        rec: &MainFlakeRecord,
        was_quarantined: bool,
        reason: &str,
    ) {
        if !self.plugins.has_any_subscribers(&[
            "flaky.main_flake_resolved",
            "flaky.main_flake",
            "flaky.quarantined",
        ]) {
            return;
        }
        let q_tag = if was_quarantined {
            " (temporary quarantine ended)"
        } else {
            ""
        };
        let subject = format!(
            "[locktender:main-flake-resolved] {}{q_tag}: {reason}",
            rec.test_id
        );
        let body = format!(
            "Locktender main-flake state updated for `{}`:\n\
             - previous_unrelated_batches: {}\n\
             - quarantine_ended: {}\n\
             - reason: {}",
            rec.test_id, rec.distinct_batches, was_quarantined, reason
        );
        let env = self.build_envelope(
            now,
            "flaky.main_flake_resolved",
            "normal",
            subject,
            body,
            payload_json(&MainFlakeResolvedPayload {
                test_id: &rec.test_id,
                distinct_batches: rec.distinct_batches,
                quarantine_ended: was_quarantined,
                reason,
            }),
        );
        self.plugins
            .spawn_event_with_aliases(env, &["flaky.main_flake", "flaky.quarantined"]);
        let _ = self.store.record_audit(
            now,
            "plugin_notified_main_flake_resolved",
            None,
            1,
            &rec.test_id,
        );
    }

    async fn emit_plugin_quarantine(
        &self,
        now: UnixSecs,
        rec: &FlakyTestRecord,
        branches: &[String],
    ) {
        if !self.plugins.has_subscribers("flaky.quarantined") {
            return;
        }
        let subject = format!(
            "[locktender:quarantine] Flaky test quarantined: {}",
            rec.test_id
        );
        let body = format!(
            "Locktender auto-quarantined a recurring flaky test (`RFC 0005`):\n\
             - test: `{}`\n\
             - total_flakes: {} (reason: {})\n\
             - last_load1: {:.1} ({})\n\
             - batch_branches: {}\n\
             - try0_log: {}\n\
             - quarantine_ttl: {}h (defanged on unrelated branches; strict on branches modifying this test)\n\n\
             Action for coordinator: schedule a `fix/*` task to eliminate the race/timing flake, then run `locktender flaky resolve --test '{}'` once landed.",
            rec.test_id,
            rec.total_flakes,
            rec.reason.as_deref().unwrap_or("threshold_reached"),
            rec.last_load1,
            rec.last_warmth.as_str(),
            branches.join(", "),
            rec.last_log_path.as_deref().unwrap_or("<log_tail>"),
            self.settings.flaky.quarantine_ttl_hours,
            rec.test_id,
        );
        let env = self.build_envelope(
            now,
            "flaky.quarantined",
            "high",
            subject,
            body,
            payload_json(&FlakyQuarantinedPayload {
                test_id: &rec.test_id,
                total_flakes: rec.total_flakes,
                reason: rec.reason.as_deref(),
                last_load1: rec.last_load1,
                warmth: rec.last_warmth.as_str(),
                branches,
                log_path: rec.last_log_path.as_deref(),
                quarantine_ttl_hours: self.settings.flaky.quarantine_ttl_hours,
            }),
        );
        self.plugins.spawn_event(env);
        let _ = self.store.mark_flaky_plugin_notified(&rec.test_id, now);
        let _ = self
            .store
            .record_audit(now, "plugin_notified_quarantine", None, 1, &rec.test_id);
    }

    async fn emit_plugin_rejection(
        &self,
        now: UnixSecs,
        pr: PrNumber,
        branch: &str,
        author: Option<&str>,
        reason: &RejectionReason,
    ) {
        let payload = PrRejectedPayload::new(pr, branch, author, reason);
        let primary_event = payload.event();
        let kind_label = payload.kind;
        if !self
            .plugins
            .has_any_subscribers(&[primary_event, "pr.rejected"])
        {
            return;
        }
        let detail = match reason {
            RejectionReason::MergeConflict { conflicting_files } => {
                format!("Conflicting files:\n- {}", conflicting_files.join("\n- "))
            }
            RejectionReason::CiFailed { log_tail } => {
                format!("Log tail:\n```text\n{}\n```", log_tail.trim())
            }
        };
        let author_tag = author.map_or_else(String::new, |a| format!(", author: @{a}"));
        let subject = format!("[locktender:rejected] {branch} ({kind_label})");
        let body = format!(
            "Locktender ejected `{branch}` (ticket #{pr}{author_tag}, reason: `{kind_label}`):\n\n{detail}"
        );
        let env = self.build_envelope(
            now,
            primary_event,
            "normal",
            subject,
            body,
            payload_json(&payload),
        );
        self.plugins.spawn_event_with_aliases(env, &["pr.rejected"]);
        let _ = self
            .store
            .record_audit(now, "plugin_notified_rejection", None, 1, branch);
    }

    async fn emit_plugin_landed(
        &self,
        now: UnixSecs,
        batch_id: BatchId,
        new_tip: &CommitSha,
        prs: &[PrNumber],
        branches: &[String],
        quarantine_hits: &[String],
    ) {
        if !self.plugins.has_subscribers("batch.landed") {
            return;
        }
        let short_sha = &new_tip.as_str()[..new_tip.as_str().len().min(8)];
        let subject = format!(
            "[locktender:landed] batch #{batch_id} -> {} {short_sha} ({} branch(es))",
            self.settings.target_branch,
            branches.len()
        );
        let q_note = if quarantine_hits.is_empty() {
            String::new()
        } else {
            format!(
                "\nQuarantine defang hits (saved 20m retry): {}",
                quarantine_hits.join(", ")
            )
        };
        let body = format!(
            "Locktender landed batch #{batch_id} onto `{}` (`{}`):\n- {}{q_note}",
            self.settings.target_branch,
            new_tip.as_str(),
            branches.join("\n- ")
        );
        let env = self.build_envelope(
            now,
            "batch.landed",
            "normal",
            subject,
            body,
            payload_json(&BatchLandedPayload {
                batch_id,
                new_main_sha: new_tip.as_str(),
                prs,
                branches,
                quarantine_hits,
            }),
        );
        self.plugins.spawn_event(env);
        let _ = self.store.record_audit(
            now,
            "plugin_notified_landed",
            Some(batch_id),
            branches.len(),
            short_sha,
        );
    }

    /// Proactive vendor-neutral open-PR/MR drift watcher (`[open_prs]`):
    /// Inspects open non-draft PRs/MRs in `bare.git` when `target_branch` advances, auto-regenerating
    /// & non-force CAS fast-forwarding branches whose conflicts are 100% covered by
    /// `[[queue.conflict_resolvers]]`, or posting deduplicated conflict alerts on source-code conflicts.
    async fn reconcile_open_prs_drift(&mut self, now: UnixSecs, target_sha: &CommitSha) {
        let open_prs = match self.forge.list_open_prs_for_conflict_watch().await {
            Ok(list) => list,
            Err(err) => {
                eprintln!("[locktender] list_open_prs_for_conflict_watch error: {err}");
                return;
            }
        };

        let in_flight = self.state.prs_in_flight();
        let work_slot = self.all_slots().into_iter().find(|&s| {
            !self.state.is_slot_busy(s) && !self.settings.resources.remote_slot_ids.contains(&s)
        });
        let trusted_base = self.regenerate_base_trusted(target_sha);
        let active_resolvers: Vec<ConflictResolverRule> =
            if self.settings.open_prs.auto_resolve_generated {
                self.batch_conflict_resolvers()
            } else {
                Vec::new()
            };
        let commit_msg = self
            .settings
            .open_prs
            .commit_message
            .replace("{target_branch}", &self.settings.target_branch);

        const MAX_OPEN_PR_REGENS_PER_TICK: usize = 3;
        const MAX_OPEN_PR_TICK_BUDGET: std::time::Duration = std::time::Duration::from_secs(15);
        let open_pr_started = std::time::Instant::now();
        let mut deferred_for_slot = false;
        let mut regens_this_tick = 0usize;

        for open_pr in open_prs {
            if in_flight.contains(&open_pr.number)
                || self.state.candidates.contains_key(&open_pr.number)
            {
                continue;
            }
            if self.open_pr_sync_attempted.get(&open_pr.number)
                == Some(&(open_pr.head_sha.clone(), target_sha.clone()))
            {
                continue;
            }

            // Security boundary (external fork PRs): NEVER check out untrusted fork code into a host
            // worktree or run `regenerate` commands unless `source_branch` is an owned in-repo branch!
            // Fork PRs (`source_branch == None`) run strictly read-only `git merge-tree` with zero resolvers.
            let can_auto_heal =
                self.settings.open_prs.auto_resolve_generated && open_pr.source_branch.is_some();
            if can_auto_heal
                && (regens_this_tick >= MAX_OPEN_PR_REGENS_PER_TICK
                    || (regens_this_tick > 0
                        && open_pr_started.elapsed() >= MAX_OPEN_PR_TICK_BUDGET))
            {
                // Bound per-tick regenerate count AND wall-clock budget so MultiRepoBroker ticks
                // stay responsive; remaining open PRs resume on the next reconcile tick.
                deferred_for_slot = true;
                continue;
            }
            let resolvers_bg: Vec<ConflictResolverRule> = if can_auto_heal {
                active_resolvers.to_vec()
            } else {
                Vec::new()
            };
            let work_slot_bg = can_auto_heal.then_some(work_slot).flatten();
            let git_bg = self.git.clone();
            let preserve_bg = self.settings.preserve_caches.clone();
            let sandbox_bg = self.settings.regen_sandbox.clone();
            let pr_num = open_pr.number;
            let pr_head_bg = open_pr.head_sha.clone();
            let target_bg = target_sha.clone();
            let commit_msg_bg = commit_msg.clone();
            let pr_is_fork = open_pr.source_branch.is_none();

            let outcome = match tokio::task::spawn_blocking(move || {
                let ctx = ConflictResolveContext {
                    resolvers: &resolvers_bg,
                    work_slot: work_slot_bg,
                    ci_slot: None,
                    preserve_caches: &preserve_bg,
                    sandbox: sandbox_bg.as_ref(),
                    trusted_base,
                };
                git_bg.build_branch_sync_merge_commit(
                    pr_num,
                    &pr_head_bg,
                    &target_bg,
                    &commit_msg_bg,
                    pr_is_fork,
                    &ctx,
                )
            })
            .await
            {
                Ok(Ok(out)) => out,
                Ok(Err(_)) | Err(_) => {
                    if can_auto_heal {
                        regens_this_tick += 1;
                    }
                    self.record_open_pr_sync_attempted(
                        open_pr.number,
                        &open_pr.head_sha,
                        target_sha,
                    );
                    continue;
                }
            };

            if !matches!(outcome, BranchSyncOutcome::DeferredNeedWarmSlot) {
                self.record_open_pr_sync_attempted(open_pr.number, &open_pr.head_sha, target_sha);
            }
            if can_auto_heal
                && !matches!(
                    outcome,
                    BranchSyncOutcome::CleanOrUpToDate | BranchSyncOutcome::DeferredNeedWarmSlot
                )
            {
                regens_this_tick += 1;
            }

            match outcome {
                BranchSyncOutcome::CleanOrUpToDate => {}
                BranchSyncOutcome::DeferredNeedWarmSlot => {
                    deferred_for_slot = true;
                }
                BranchSyncOutcome::AutoHealed {
                    new_branch_tip,
                    healed_files,
                    used_resolvers,
                } => {
                    if can_auto_heal && let Some(ref branch) = open_pr.source_branch {
                        let git_push = self.git.clone();
                        let old_head_bg = open_pr.head_sha.clone();
                        let new_tip_bg = new_branch_tip.clone();
                        let branch_bg = branch.clone();
                        let push_ci_skip = self.settings.open_prs.push_ci_skip
                            && self.settings.supports_push_ci_skip;
                        let push_ok = tokio::task::spawn_blocking(move || {
                            git_push.push_branch_cas_fast_forward(
                                &old_head_bg,
                                &new_tip_bg,
                                &branch_bg,
                                push_ci_skip,
                            )
                        })
                        .await
                        .ok()
                        .and_then(Result::ok);
                        if matches!(push_ok, Some(FastForwardOutcome::Updated)) {
                            let _ = self.store.record_audit(
                                now,
                                "open_pr_auto_synced",
                                None,
                                1,
                                &format!(
                                    "pr=#{} branch={branch} resolvers=[{}] files=[{}]",
                                    open_pr.number,
                                    used_resolvers.join(","),
                                    healed_files.join(",")
                                ),
                            );
                            if self.plugins.has_subscribers("open_pr.auto_updated") {
                                let short_tip = &new_branch_tip.as_str()
                                    [..new_branch_tip.as_str().len().min(8)];
                                let env = self.build_envelope(
                                    now,
                                    "open_pr.auto_updated",
                                    "normal",
                                    format!(
                                        "[locktender:open-pr-synced] #{}: {branch} -> {short_tip}",
                                        open_pr.number
                                    ),
                                    format!(
                                        "Locktender merged `{}` into `{branch}` (#{}) and regenerated: {}",
                                        self.settings.target_branch,
                                        open_pr.number,
                                        healed_files.join(", ")
                                    ),
                                    payload_json(&OpenPrAutoUpdatedPayload {
                                        pr: open_pr.number,
                                        branch,
                                        author: open_pr.author.as_deref(),
                                        old_head_sha: open_pr.head_sha.as_str(),
                                        new_head_sha: new_branch_tip.as_str(),
                                        healed_files: &healed_files,
                                        resolvers: &used_resolvers,
                                    }),
                                );
                                self.plugins.spawn_event(env);
                            }
                        }
                    } else {
                        self.notify_open_pr_code_conflict(now, &open_pr, &healed_files)
                            .await;
                    }
                }
                BranchSyncOutcome::CodeConflict {
                    conflicting_files,
                    regen_failure,
                } => {
                    if let Some(detail) = regen_failure {
                        eprintln!(
                            "[locktender] open PR #{} regenerate failed: {detail}",
                            open_pr.number
                        );
                        let _ = self.store.record_audit(
                            now,
                            "open_pr_regenerate_failed",
                            None,
                            1,
                            &format!("pr=#{} {detail}", open_pr.number),
                        );
                    }
                    self.notify_open_pr_code_conflict(now, &open_pr, &conflicting_files)
                        .await;
                }
            }
        }

        self.last_open_pr_watch_main = Some(target_sha.clone());
        self.open_pr_watch_pending_slot = deferred_for_slot;
    }

    /// Whether `Regenerate` may execute a tree built on `base_sha` (see [`regenerate_base_trusted`]).
    fn regenerate_base_trusted(&self, base_sha: &CommitSha) -> bool {
        let main = self.state.main_sha.as_ref();
        regenerate_base_trusted(&self.state, base_sha, |sha| {
            main.is_some_and(|m| self.git.is_ancestor(sha, m).unwrap_or(false))
        })
    }

    /// Logs and audits `regenerate` resolver failures (exit status/timeout/whitelist + output tail).
    fn record_regen_failures(
        &self,
        now: UnixSecs,
        batch_id: BatchId,
        failures: &[(PrNumber, String)],
    ) {
        for (pr, detail) in failures {
            eprintln!("[locktender] batch #{batch_id} PR #{pr} regenerate failed: {detail}");
            let _ = self.store.record_audit(
                now,
                "regenerate_failed",
                Some(batch_id),
                1,
                &format!("pr=#{pr} {detail}"),
            );
        }
    }

    fn record_open_pr_sync_attempted(
        &mut self,
        pr: PrNumber,
        head_sha: &CommitSha,
        target_sha: &CommitSha,
    ) {
        if self.open_pr_sync_attempted.len() >= 1024
            && !self.open_pr_sync_attempted.contains_key(&pr)
        {
            self.open_pr_sync_attempted.clear();
        }
        self.open_pr_sync_attempted
            .insert(pr, (head_sha.clone(), target_sha.clone()));
    }

    async fn notify_open_pr_code_conflict(
        &self,
        now: UnixSecs,
        open_pr: &locktender_forge::OpenPrBranch,
        conflicting_files: &[String],
    ) {
        if !self.settings.open_prs.notify_on_code_conflict {
            return;
        }
        if self
            .store
            .is_open_pr_conflict_notified(open_pr.number, &open_pr.head_sha, conflicting_files)
            .unwrap_or(false)
        {
            return;
        }

        let files_md = conflicting_files
            .iter()
            .map(|f| format!("- `{f}`"))
            .collect::<Vec<_>>()
            .join("\n");
        let branch_label = open_pr
            .source_branch
            .as_deref()
            .unwrap_or(open_pr.title.as_str());
        let author = open_pr
            .author
            .clone()
            .or_else(|| self.git.commit_author_handle(&open_pr.head_sha));
        let comment = format!(
            "<!-- locktender:open-pr-conflict pr={} head={} -->\n\
             ### Locktender: Conflict with `{}` Detected\n\n\
             `{}` advanced and now conflicts with #{} (`{branch_label}`).\n\n\
             **Conflicting files:**\n{files_md}\n\n\
             Merge or rebase latest `{}` before adding a merge-queue label.",
            open_pr.number,
            open_pr.head_sha.as_str(),
            self.settings.target_branch,
            self.settings.target_branch,
            open_pr.number,
            self.settings.target_branch,
        );
        if let Err(err) = self
            .forge
            .notify_open_pr_conflict(open_pr.number, &comment)
            .await
        {
            eprintln!(
                "[locktender] notify_open_pr_conflict(#{}) failed (will retry): {err}",
                open_pr.number
            );
            return;
        }
        // Only record deduplication fingerprint AFTER successful delivery!
        let _ = self.store.record_open_pr_conflict_notified(
            open_pr.number,
            &open_pr.head_sha,
            conflicting_files,
            now,
        );
        let _ = self.store.record_audit(
            now,
            "open_pr_conflict_notified",
            None,
            conflicting_files.len(),
            &format!("pr=#{} branch={branch_label}", open_pr.number),
        );

        if self.plugins.has_subscribers("pr.conflict") {
            let author_tag = author
                .as_deref()
                .map_or_else(String::new, |a| format!(", author: @{a}"));
            let env = self.build_envelope(
                now,
                "pr.conflict",
                "normal",
                format!("[locktender:conflict] {branch_label} (#{})", open_pr.number),
                format!(
                    "Locktender detected an open PR/MR conflict on `{branch_label}` (#{}{author_tag}):\n\nConflicting files:\n{files_md}",
                    open_pr.number
                ),
                payload_json(&OpenPrConflictPayload::new(
                    open_pr.number,
                    branch_label,
                    author.as_deref(),
                    conflicting_files,
                )),
            );
            self.plugins.spawn_event(env);
        }
    }

    async fn check_and_notify_config_advice(
        &self,
        now: UnixSecs,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
    ) {
        if !self.settings.resources.enabled || !self.plugins.has_subscribers("config.advice") {
            return;
        }
        let Ok(pressure) = self.store.load_telemetry_pressure_stats(
            self.settings
                .resources
                .effective_budget_cores(host.total_cores),
            self.settings.resources.max_cpu_pressure_pct,
        ) else {
            return;
        };
        let advice =
            evaluate_config_advice(&self.settings.resources, host, calibrations, &pressure);
        if advice.is_empty() {
            return;
        }
        let fingerprint: String = advice
            .iter()
            .map(|a| format!("{}:{}", a.code, a.recommended_toml.replace('\n', ";")))
            .collect::<Vec<_>>()
            .join("|");
        let cooldown_secs = self.settings.advisor_cooldown_hours.max(1) * 3600;
        if !self
            .store
            .should_emit_advisor_alert(&fingerprint, now, cooldown_secs)
            .unwrap_or(false)
        {
            return;
        }

        let codes: Vec<&str> = advice.iter().map(|a| a.code.as_str()).collect();
        let subject = format!(
            "[locktender:advisor] Resource config tuning suggested ({})",
            codes.join(", ")
        );
        let items: Vec<String> = advice
            .iter()
            .map(|a| {
                format!(
                    "- **[{}] `{}`:** {}\n```toml\n{}\n```",
                    a.severity, a.code, a.summary, a.recommended_toml
                )
            })
            .collect();
        let body = format!(
            "Locktender analyzed live slot telemetry (`resource_samples` + `flaky_events`) and detected a non-optimal `[runner.resources]` configuration:\n\n{}\n\nShould we apply this `[runner.resources]` update to `locktender.toml`?",
            items.join("\n\n")
        );

        let env = self.build_envelope(
            now,
            "config.advice",
            "normal",
            subject,
            body,
            payload_json(&ConfigAdvicePayload {
                advice: &advice
                    .iter()
                    .map(|a| ConfigAdviceItem {
                        code: &a.code,
                        severity: &a.severity,
                        summary: &a.summary,
                        recommended_toml: &a.recommended_toml,
                    })
                    .collect::<Vec<_>>(),
            }),
        );
        self.plugins.spawn_event(env);
        let _ = self.store.record_advisor_alert_sent(&fingerprint, now);
        let _ = self.store.record_audit(
            now,
            "plugin_notified_advisor",
            None,
            advice.len(),
            &codes.join(","),
        );
    }
}

/// `true` only when every commit reachable from `base_sha` may be executed by `Regenerate`
/// resolvers: landed target-branch history (`is_landed`, an ancestor of the target tip) or a
/// speculative parent tip whose folded PRs are all tracked non-fork candidates and whose own base
/// is recursively trusted. Unknown provenance (unlisted tip, untracked PR) fails closed.
fn regenerate_base_trusted(
    state: &QueueState,
    base_sha: &CommitSha,
    is_landed: impl Fn(&CommitSha) -> bool,
) -> bool {
    let mut cur = base_sha;
    // Each hop moves to an older batch; bounding by the batch count rules out cycles.
    for _ in 0..=state.active_batches.len() {
        if state.main_sha.as_ref() == Some(cur) || is_landed(cur) {
            return true;
        }
        let Some(parent) = state.active_batches.values().find(|b| &b.tip_sha == cur) else {
            return false;
        };
        if parent
            .prs
            .iter()
            .any(|pr| state.candidates.get(pr).is_none_or(|c| c.is_fork))
        {
            return false;
        }
        cur = &parent.base_sha;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use locktender_core::MainUpdatePolicy;
    use locktender_forge::FakeForge;
    use locktender_forge::plugins::{PluginErrorPolicy, PluginMode};
    use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
    use std::path::PathBuf;
    use std::time::Duration;
    use tempfile::TempDir;

    #[tokio::test]
    async fn orchestrator_holds_verified_batch_on_pre_land_freeze_and_delivers_orca_plugin_on_lift()
    {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        let server_root = tmp.path().join("server");
        std::fs::create_dir_all(&work).unwrap();

        let run_git = |dir: &std::path::Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@localhost")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@localhost")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        std::fs::write(work.join("app.rb"), "puts 'v1'\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "init"]);
        let main_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "main"]);

        run_git(&work, &["checkout", "-b", "feat-ruby"]);
        std::fs::write(work.join("feat.rb"), "puts 'feat'\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "feat"]);
        let pr_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "feat-ruby"]);

        let freeze_flag = tmp.path().join("deploy_freeze.flag");
        std::fs::write(&freeze_flag, "FROZEN\n").unwrap();

        let gate_script = tmp.path().join("freeze_gate.sh");
        std::fs::write(
            &gate_script,
            format!(
                "#!/bin/sh\ncat >/dev/null\nif [ -f \"{}\" ]; then\n  echo '{{\"allow\":false,\"reason\":\"friday deploy freeze\"}}'\nelse\n  echo '{{\"allow\":true}}'\nfi\n",
                freeze_flag.display()
            ),
        )
        .unwrap();

        let fake_orca_bin = tmp.path().join("fake-orca");
        let captured_orca_out = tmp.path().join("orca_msg.txt");
        std::fs::write(
            &fake_orca_bin,
            format!(
                "#!/bin/sh\n{{\n  printf 'ARGS:%s\\n' \"$*\"\n  cat\n}} > \"{}\"\n",
                captured_orca_out.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for p in [&gate_script, &fake_orca_bin] {
                let mut perms = std::fs::metadata(p).unwrap().permissions();
                perms.set_mode(0o755);
                std::fs::set_permissions(p, perms).unwrap();
            }
        }

        let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let orca_plugin_script = repo_root.join("plugins/orca/index.ts");

        let git = GitEngine::new(server_root.join("bare.git"), server_root.join("slots"));
        git.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();

        let ci = LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: server_root.join("logs"),
                full_cmd: "echo '0 failures'".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: Vec::new(),
                enforce_cgroup: false,
            },
        );
        let cand = CandidatePr {
            number: 1,
            title: "feat-ruby".into(),
            head_sha: pr_sha.clone(),
            priority: Priority::P1,
            changed_files_count: 1,
            enqueued_at: 100,
            scope: None,
            author: Some("alice".into()),
            is_fork: false,
        };
        let forge = FakeForge::new(main_sha.clone(), vec![cand]);
        let forge_hook = forge.clone();
        let store = SqliteStore::open(&server_root.join("state.db")).unwrap();

        let mut orca_env = BTreeMap::new();
        orca_env.insert("LOCKTENDER_ORCA_TO".into(), "run:coord_1".into());
        orca_env.insert(
            "LOCKTENDER_ORCA_BIN".into(),
            fake_orca_bin.to_string_lossy().into_owned(),
        );

        let settings = EngineSettings {
            repo_slug: "corp/ruby-app".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 4,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 1,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![0],
                fast_slot: None,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: Vec::new(),
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources: ResourcesConfig::default(),
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection::default(),
            plugins: vec![
                PluginSpec {
                    name: "deploy-freeze".into(),
                    events: vec!["pre_land".into()],
                    mode: PluginMode::PolicyGate,
                    cmd: Some(gate_script.to_string_lossy().into_owned()),
                    webhook_url: None,
                    headers: BTreeMap::new(),
                    body_template: None,
                    required_env: Vec::new(),
                    env: BTreeMap::new(),
                    timeout_secs: 5,
                    on_error: PluginErrorPolicy::Deny,
                },
                PluginSpec {
                    name: "orca-plugin".into(),
                    events: vec!["batch.landed".into()],
                    mode: PluginMode::AsyncEvent,
                    cmd: Some(orca_plugin_script.to_string_lossy().into_owned()),
                    webhook_url: None,
                    headers: BTreeMap::new(),
                    body_template: None,
                    required_env: vec!["LOCKTENDER_ORCA_TO".into()],
                    env: orca_env,
                    timeout_secs: 5,
                    on_error: PluginErrorPolicy::Warn,
                },
            ],
            advisor_cooldown_hours: 6,
        };

        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings.clone(),
            git.clone(),
            forge.clone(),
            ci.clone(),
            store,
        )
        .with_on_landed_hook(move |prs, tip| {
            forge_hook.mark_merged(prs, tip.clone());
        });

        // Tick 1: starts slot run.
        orch.tick(1_000, true).await.unwrap();
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            orch.tick(1_005, false).await.unwrap();
            if orch.state.active_batches.is_empty() {
                break;
            }
        }

        // Batch finished green, but `deploy_freeze.flag` exists -> held persistently in `policy_held_lands`!
        assert_eq!(orch.state.policy_held_lands.len(), 1);
        git.fetch_origin().unwrap();
        assert_eq!(git.rev_parse("refs/remotes/origin/main").unwrap(), main_sha);
        assert_eq!(orch.store.read_counters().unwrap().full_runs_started, 1);
        assert!(!captured_orca_out.exists());

        // Simulate daemon restart from SQLite while frozen (`load_for_daemon_boot`):
        drop(orch);
        let reboot_store = SqliteStore::open(&server_root.join("state.db")).unwrap();
        let reboot_state = reboot_store.load_for_daemon_boot().unwrap();
        assert_eq!(reboot_state.policy_held_lands.len(), 1);
        let forge_hook2 = forge.clone();
        let mut orch =
            Orchestrator::new(reboot_state, settings, git.clone(), forge, ci, reboot_store)
                .with_on_landed_hook(move |prs, tip| {
                    forge_hook2.mark_merged(prs, tip.clone());
                });

        // Another sync tick while still frozen -> zero duplicate CI runs!
        orch.tick(1_010, true).await.unwrap();
        assert_eq!(orch.store.read_counters().unwrap().full_runs_started, 1);

        // Lift deploy freeze -> next sync tick lands immediately with 0 extra CI runs and fires `locktender-plugin-orca.sh`!
        std::fs::remove_file(&freeze_flag).unwrap();
        orch.tick(1_015, true).await.unwrap();
        orch.flush_plugins().await;

        git.fetch_origin().unwrap();
        let landed_main = git.rev_parse("refs/remotes/origin/main").unwrap();
        assert_ne!(landed_main, main_sha);
        assert!(git.is_ancestor(&pr_sha, &landed_main).unwrap());
        assert_eq!(orch.store.read_counters().unwrap().full_runs_started, 1);
        assert_eq!(orch.store.read_counters().unwrap().batches_landed, 1);

        let orca_delivered = std::fs::read_to_string(&captured_orca_out).unwrap();
        assert!(orca_delivered.contains("--to run:coord_1"));
        assert!(orca_delivered.contains("[locktender:landed]"));
        assert!(orca_delivered.contains("feat-ruby"));
    }

    #[tokio::test]
    async fn orchestrator_detects_main_flake_holds_unrelated_batch_without_bisect_or_reject_and_resolves_on_fix_land()
     {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&author_dir).unwrap();

        let git_cmd = |cwd: &std::path::Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .env("GIT_AUTHOR_NAME", "test")
                .env("GIT_AUTHOR_EMAIL", "test@local")
                .env("GIT_COMMITTER_NAME", "test")
                .env("GIT_COMMITTER_EMAIL", "test@local")
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        git_cmd(
            tmp.path(),
            &["init", "--bare", origin_dir.to_str().unwrap()],
        );
        git_cmd(&author_dir, &["init", "-b", "main"]);
        git_cmd(
            &author_dir,
            &["remote", "add", "origin", origin_dir.to_str().unwrap()],
        );
        std::fs::create_dir_all(author_dir.join("tests/persistence_history")).unwrap();
        // `main` has a trunk defect (`BROKEN_MAIN` marker inside `tests/persistence_history/support.rs`)!
        std::fs::write(
            author_dir.join("tests/persistence_history/support.rs"),
            "BROKEN_MAIN\n",
        )
        .unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "init with broken main test"]);
        let main_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "main"]);

        // 3 completely unrelated clean branches + 1 fix branch touching `tests/persistence_history/support.rs`:
        let make_branch = |name: &str, path: &str, content: &str| -> CommitSha {
            git_cmd(&author_dir, &["checkout", "-B", name, main_sha.as_str()]);
            if let Some(parent) = author_dir.join(path).parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(author_dir.join(path), content).unwrap();
            git_cmd(&author_dir, &["add", "."]);
            git_cmd(&author_dir, &["commit", "-m", name]);
            let sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
            git_cmd(&author_dir, &["push", "origin", name]);
            sha
        };

        let sha_upload = make_branch("feature/upload", "src/upload.rs", "pub fn up() {}\n");
        let sha_csv = make_branch("feature/csv", "src/csv.rs", "pub fn csv() {}\n");
        let sha_blob = make_branch("feature/blob", "src/blob.rs", "pub fn blob() {}\n");
        let sha_fix = make_branch(
            "fix/sqlite-concurrent-writes",
            "tests/persistence_history/support.rs",
            "FIXED_MAIN\n",
        );

        let captured_plugin_log = tmp.path().join("plugin_events.log");
        let plugin_recorder = tmp.path().join("record-plugin.sh");
        std::fs::write(
            &plugin_recorder,
            format!(
                "#!/usr/bin/env bash\ncat >> \"{}\"\necho '' >> \"{}\"\n",
                captured_plugin_log.display(),
                captured_plugin_log.display()
            ),
        )
        .unwrap();
        let ci_script = tmp.path().join("ci.sh");
        std::fs::write(
            &ci_script,
            "#!/usr/bin/env bash\n\
             if grep -q BROKEN_MAIN tests/persistence_history/support.rs; then\n\
               echo '---- persistence_history::concurrency::nodes_starting_together_seed_once stdout ----'\n\
               echo 'panicked at tests/persistence_history/support.rs:46:10: database is locked'\n\
               exit 1\n\
             fi\n\
             exit 0\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for p in [&plugin_recorder, &ci_script] {
                let mut perms = std::fs::metadata(p).unwrap().permissions();
                perms.set_mode(0o755);
                std::fs::set_permissions(p, perms).unwrap();
            }
        }

        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();
        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let ci = LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: pf_root.join("logs"),
                full_cmd: ci_script.to_string_lossy().into_owned(),
                fast_cmd: ci_script.to_string_lossy().into_owned(),
                timeout: Duration::from_secs(10),
                preserve_caches: Vec::new(),
                enforce_cgroup: false,
            },
        );

        // Wave 1: PR #1 (`feature/upload`) fails alone -> count=1 (<2), rejected as single isolated failure.
        let forge = FakeForge::new(
            main_sha.clone(),
            vec![CandidatePr {
                number: 1,
                title: "feature/upload".into(),
                head_sha: sha_upload,
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 100,
                scope: None,
                author: None,
                is_fork: false,
            }],
        );
        let forge_hook = forge.clone();
        let settings = EngineSettings {
            repo_slug: "corp/app".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 4,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![0],
                fast_slot: None,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: Vec::new(),
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources: ResourcesConfig::default(),
            flaky: FlakyConfig {
                main_flake_enabled: true,
                main_flake_batch_threshold: 2,
                main_flake_retry_cooldown_secs: 300,
                main_flake_auto_quarantine: false,
                ..FlakyConfig::default()
            },
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection::default(),
            plugins: vec![PluginSpec {
                name: "recorder".into(),
                events: vec![
                    "flaky.main_flake".into(),
                    "flaky.main_flake_resolved".into(),
                ],
                mode: PluginMode::AsyncEvent,
                cmd: Some(plugin_recorder.to_string_lossy().into_owned()),
                webhook_url: None,
                headers: BTreeMap::new(),
                body_template: None,
                required_env: Vec::new(),
                env: BTreeMap::new(),
                timeout_secs: 5,
                on_error: PluginErrorPolicy::Warn,
            }],
            advisor_cooldown_hours: 6,
        };

        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings,
            git.clone(),
            forge.clone(),
            ci,
            store,
        )
        .with_on_landed_hook(move |prs, tip| {
            forge_hook.mark_merged(prs, tip.clone());
        });

        orch.tick(1_000, true).await.unwrap();
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            orch.tick(1_005, false).await.unwrap();
            if orch.state.active_batches.is_empty() {
                break;
            }
        }
        assert_eq!(orch.store.read_counters().unwrap().prs_rejected_ci, 1);

        // Wave 2: Two unrelated branches `[feature/csv, feature/blob]` enter together!
        // When their batch fails on the SAME trunk test, `distinct_batches` hits 2 ->
        // `[locktender:main-flake]` fires, and NEITHER `feature/csv` NOR `feature/blob` is bisected or rejected!
        forge.set_open_prs(vec![
            CandidatePr {
                number: 2,
                title: "feature/csv".into(),
                head_sha: sha_csv.clone(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 200,
                scope: None,
                author: None,
                is_fork: false,
            },
            CandidatePr {
                number: 3,
                title: "feature/blob".into(),
                head_sha: sha_blob.clone(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 201,
                scope: None,
                author: None,
                is_fork: false,
            },
        ]);
        orch.tick(1_020, true).await.unwrap();
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            orch.tick(1_025, false).await.unwrap();
            if orch.state.active_batches.is_empty() {
                break;
            }
        }

        // Verify: ZERO extra rejections (still 1 from wave 1), ZERO bisection shards, BOTH #2 and #3 still queued!
        assert_eq!(orch.store.read_counters().unwrap().prs_rejected_ci, 1);
        assert!(orch.state.bisect_queue.is_empty());
        assert!(orch.state.candidates.contains_key(&2));
        assert!(orch.state.candidates.contains_key(&3));
        assert_eq!(orch.store.list_active_main_flakes().unwrap().len(), 1);
        orch.flush_plugins().await;
        let events_txt = std::fs::read_to_string(&captured_plugin_log).unwrap();
        assert!(events_txt.contains("[locktender:main-flake]"));
        assert!(events_txt.contains("database is locked"));

        // Wave 3: Fix branch #4 (`fix/sqlite-concurrent-writes`, touching `tests/persistence_history/support.rs`)
        // arrives -> breaks the hold immediately, packs `[#4, #2, #3]`, passes CI, lands all 3, and resolves main-flake!
        forge.set_open_prs(vec![
            CandidatePr {
                number: 2,
                title: "feature/csv".into(),
                head_sha: sha_csv.clone(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 200,
                scope: None,
                author: None,
                is_fork: false,
            },
            CandidatePr {
                number: 3,
                title: "feature/blob".into(),
                head_sha: sha_blob.clone(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 201,
                scope: None,
                author: None,
                is_fork: false,
            },
            CandidatePr {
                number: 4,
                title: "fix/sqlite-concurrent-writes".into(),
                head_sha: sha_fix.clone(),
                priority: Priority::P1,
                changed_files_count: 1,
                enqueued_at: 300,
                scope: None,
                author: None,
                is_fork: false,
            },
        ]);
        orch.tick(1_040, true).await.unwrap();
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            orch.tick(1_045, false).await.unwrap();
            if orch.state.active_batches.is_empty() {
                break;
            }
        }

        assert_eq!(orch.store.read_counters().unwrap().prs_landed, 3);
        assert!(orch.store.list_active_main_flakes().unwrap().is_empty());
        orch.flush_plugins().await;
        let events_after = std::fs::read_to_string(&captured_plugin_log).unwrap();
        assert!(events_after.contains("[locktender:main-flake-resolved]"));
    }

    #[tokio::test]
    async fn orchestrator_recovers_from_unfetched_sha_race_without_false_conflict_or_wedged_slot() {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&author_dir).unwrap();

        let git_cmd = |cwd: &std::path::Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .env("GIT_AUTHOR_NAME", "test")
                .env("GIT_AUTHOR_EMAIL", "test@local")
                .env("GIT_COMMITTER_NAME", "test")
                .env("GIT_COMMITTER_EMAIL", "test@local")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        git_cmd(
            tmp.path(),
            &["init", "--bare", origin_dir.to_str().unwrap()],
        );
        git_cmd(&author_dir, &["init", "-b", "main"]);
        git_cmd(
            &author_dir,
            &["remote", "add", "origin", origin_dir.to_str().unwrap()],
        );
        std::fs::write(author_dir.join("lib.rs"), "pub fn ok() {}\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "init"]);
        let main_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "main"]);

        // Create local commit `sha_unpushed` on `author_dir` WITHOUT pushing it to `origin` yet!
        git_cmd(&author_dir, &["checkout", "-b", "feat/race"]);
        std::fs::write(author_dir.join("feat.rs"), "pub fn race() {}\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "feat race"]);
        let sha_unpushed = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));

        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();

        let ci = LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: pf_root.join("logs"),
                full_cmd: "true".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: Vec::new(),
                enforce_cgroup: false,
            },
        );
        let cand = CandidatePr {
            number: 77,
            title: "feat/race".into(),
            head_sha: sha_unpushed.clone(),
            priority: Priority::P1,
            changed_files_count: 1,
            enqueued_at: 100,
            scope: None,
            author: None,
            is_fork: false,
        };
        let forge = FakeForge::new(main_sha.clone(), vec![cand]);
        let forge_hook = forge.clone();
        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let settings = EngineSettings {
            repo_slug: "corp/race".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 2,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![0],
                fast_slot: None,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: Vec::new(),
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources: ResourcesConfig::default(),
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection::default(),
            plugins: Vec::new(),
            advisor_cooldown_hours: 6,
        };

        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings,
            git.clone(),
            forge,
            ci,
            store,
        )
        .with_on_landed_hook(move |prs, tip| {
            forge_hook.mark_merged(prs, tip.clone());
        });

        // Tick 1 while `sha_unpushed` is not in `origin` yet:
        // Must NOT return `Err`, must NOT falsely reject PR #77 as a merge conflict, and must roll back `assembling`!
        orch.tick(1_000, true).await.unwrap();
        assert!(orch.state.assembling.is_empty());
        assert_eq!(orch.store.read_counters().unwrap().prs_rejected_conflict, 0);
        assert!(orch.state.candidates.contains_key(&77));

        // Now push `feat/race` to `origin` -> next tick fetches, assembles, tests, and lands PR #77!
        git_cmd(&author_dir, &["push", "origin", "feat/race"]);
        orch.tick(1_005, true).await.unwrap();
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            orch.tick(1_010, false).await.unwrap();
            if orch.state.active_batches.is_empty() {
                break;
            }
        }

        assert_eq!(orch.store.read_counters().unwrap().prs_landed, 1);
        git.fetch_origin().unwrap();
        let tip = git.rev_parse("refs/remotes/origin/main").unwrap();
        assert!(git.is_ancestor(&sha_unpushed, &tip).unwrap());
    }

    #[tokio::test]
    async fn draining_lets_the_running_batch_land_but_starts_nothing_new() {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&author_dir).unwrap();

        let git_cmd = |cwd: &std::path::Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .env("GIT_AUTHOR_NAME", "test")
                .env("GIT_AUTHOR_EMAIL", "test@local")
                .env("GIT_COMMITTER_NAME", "test")
                .env("GIT_COMMITTER_EMAIL", "test@local")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        git_cmd(
            tmp.path(),
            &["init", "--bare", origin_dir.to_str().unwrap()],
        );
        git_cmd(&author_dir, &["init", "-b", "main"]);
        git_cmd(
            &author_dir,
            &["remote", "add", "origin", origin_dir.to_str().unwrap()],
        );
        std::fs::write(author_dir.join("lib.rs"), "pub fn ok() {}\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "init"]);
        let main_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "main"]);
        let mut cands = Vec::new();
        for (number, file) in [(1u64, "a.rs"), (2u64, "b.rs")] {
            git_cmd(
                &author_dir,
                &["checkout", "-q", "-B", file, main_sha.0.as_str()],
            );
            std::fs::write(author_dir.join(file), "pub fn f() {}\n").unwrap();
            git_cmd(&author_dir, &["add", "."]);
            git_cmd(&author_dir, &["commit", "-m", file]);
            git_cmd(&author_dir, &["push", "origin", file]);
            cands.push(CandidatePr {
                number,
                title: file.into(),
                head_sha: CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"])),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 100 + number,
                scope: None,
                author: None,
                is_fork: false,
            });
        }

        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();
        let ci = LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: pf_root.join("logs"),
                full_cmd: "sleep 0.3".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: Vec::new(),
                enforce_cgroup: false,
            },
        );
        let forge = FakeForge::new(main_sha.clone(), cands);
        let forge_hook = forge.clone();
        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let settings = EngineSettings {
            repo_slug: "corp/drain".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 1,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![0],
                fast_slot: None,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: Vec::new(),
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources: ResourcesConfig::default(),
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection::default(),
            plugins: Vec::new(),
            advisor_cooldown_hours: 6,
        };
        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings,
            git.clone(),
            forge,
            ci,
            store,
        )
        .with_on_landed_hook(move |prs, tip| {
            forge_hook.mark_merged(prs, tip.clone());
        });

        orch.tick(1_000, true).await.unwrap();
        assert!(
            !orch.is_idle(),
            "first PR must be running before the drain starts"
        );
        orch.set_draining(true);
        for _ in 0..150 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            orch.tick(1_010, true).await.unwrap();
            if orch.is_idle() {
                break;
            }
        }
        assert!(orch.is_idle());
        assert_eq!(orch.store.read_counters().unwrap().prs_landed, 1);
        // Several more drained ticks: the second PR waits, nothing assembles or runs.
        for t in 0..5 {
            orch.tick(1_020 + t, true).await.unwrap();
            assert!(orch.is_idle());
        }
        assert!(orch.state.candidates.contains_key(&2));

        orch.set_draining(false);
        for _ in 0..150 {
            orch.tick(1_100, true).await.unwrap();
            if orch.store.read_counters().unwrap().prs_landed == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(orch.store.read_counters().unwrap().prs_landed, 2);
    }

    #[tokio::test]
    async fn open_prs_watcher_auto_updates_generated_lockfile_branch_and_deduplicates_code_conflict_alerts()
     {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&origin_dir).unwrap();
        std::fs::create_dir_all(&author_dir).unwrap();

        let git_cmd = |cwd: &std::path::Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(cwd)
                .env("GIT_AUTHOR_NAME", "test")
                .env("GIT_AUTHOR_EMAIL", "test@local")
                .env("GIT_COMMITTER_NAME", "test")
                .env("GIT_COMMITTER_EMAIL", "test@local")
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        git_cmd(&origin_dir, &["init", "--bare", "-b", "main"]);
        git_cmd(&author_dir, &["init", "-b", "main"]);
        git_cmd(
            &author_dir,
            &["remote", "add", "origin", origin_dir.to_str().unwrap()],
        );

        std::fs::write(author_dir.join("app.rs"), "pub fn v() -> i32 { 0 }\n").unwrap();
        std::fs::write(author_dir.join("deps.txt"), "core\n").unwrap();
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "base"]);
        git_cmd(&author_dir, &["push", "origin", "main"]);

        // 1. Open unqueued PR #101 (`feat/clean`): clean non-conflicting change -> must stay untouched.
        git_cmd(&author_dir, &["checkout", "-b", "feat/clean", "main"]);
        std::fs::write(
            author_dir.join("clean.rs"),
            "pub const CLEAN: bool = true;\n",
        )
        .unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "clean pr"]);
        let clean_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "feat/clean"]);

        // 2. Open unqueued PR #102 (`feat/gen-drift`): conflicts ONLY on generated `Cargo.lock` -> must auto-regenerate & FF push!
        git_cmd(&author_dir, &["checkout", "-b", "feat/gen-drift", "main"]);
        std::fs::write(author_dir.join("deps.txt"), "core\nhttp_client\n").unwrap();
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core,http_client\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "add http_client"]);
        let gen_old_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "feat/gen-drift"]);

        // 3. Open unqueued PR #103 (`feat/code-conflict`): conflicts on hand-written `app.rs` -> must notify ONCE & emit `pr.conflict`!
        git_cmd(
            &author_dir,
            &["checkout", "-b", "feat/code-conflict", "main"],
        );
        std::fs::write(author_dir.join("app.rs"), "pub fn v() -> i32 { 103 }\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "edit app.rs in 103"]);
        let code_conflict_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "feat/code-conflict"]);

        // Advance `main` with both a `Cargo.lock` update AND an `app.rs` update:
        git_cmd(&author_dir, &["checkout", "main"]);
        std::fs::write(author_dir.join("app.rs"), "pub fn v() -> i32 { 1 }\n").unwrap();
        std::fs::write(author_dir.join("deps.txt"), "metrics\ncore\n").unwrap();
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:metrics,core\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "advance main"]);
        let new_main_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "main"]);

        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();

        let ci = LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: pf_root.join("logs"),
                full_cmd: "true".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: Vec::new(),
                enforce_cgroup: false,
            },
        );

        let forge = FakeForge::new(new_main_sha.clone(), Vec::new());
        forge.set_open_watch_prs(vec![
            locktender_forge::OpenPrBranch {
                number: 101,
                title: "Clean PR".into(),
                source_branch: Some("feat/clean".into()),
                head_sha: clean_sha.clone(),
                author: Some("alice".into()),
            },
            locktender_forge::OpenPrBranch {
                number: 102,
                title: "Generated Lockfile PR".into(),
                source_branch: Some("feat/gen-drift".into()),
                head_sha: gen_old_sha.clone(),
                author: Some("agent-07".into()),
            },
            locktender_forge::OpenPrBranch {
                number: 103,
                title: "Handwritten Conflict PR".into(),
                source_branch: Some("feat/code-conflict".into()),
                head_sha: code_conflict_sha.clone(),
                author: Some("bob".into()),
            },
        ]);

        let events_log = tmp.path().join("open_pr_events.jsonl");
        let recorder_script = tmp.path().join("record_open_pr_events.sh");
        std::fs::write(
            &recorder_script,
            format!(
                "#!/usr/bin/env bash\ncat >> \"{}\"\nprintf '\\n' >> \"{}\"\n",
                events_log.display(),
                events_log.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&recorder_script, std::fs::Permissions::from_mode(0o755))
                .unwrap();
        }

        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let settings = EngineSettings {
            repo_slug: "corp/service".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 4,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![0],
                fast_slot: None,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: vec![
                ConflictResolverRule {
                    name: "deps-union".into(),
                    paths: vec!["deps.txt".into()],
                    strategy: locktender_core::ConflictResolveStrategy::Union,
                    cmd: None,
                    timeout_secs: 30,
                },
                ConflictResolverRule {
                    name: "regen-lock".into(),
                    paths: vec!["Cargo.lock".into()],
                    strategy: locktender_core::ConflictResolveStrategy::Regenerate,
                    cmd: Some("printf 'LOCK:%s\\n' \"$(paste -sd, deps.txt)\" > Cargo.lock".into()),
                    timeout_secs: 30,
                },
            ],
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources: ResourcesConfig::default(),
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection {
                enabled: true,
                auto_resolve_generated: true,
                notify_on_code_conflict: true,
                push_ci_skip: false,
                commit_message: "chore(locktender): sync {target_branch} & regenerate".into(),
            },
            plugins: vec![PluginSpec {
                name: "open-pr-recorder".into(),
                events: vec!["open_pr.auto_updated".into(), "pr.conflict".into()],
                mode: PluginMode::AsyncEvent,
                cmd: Some(recorder_script.to_string_lossy().into_owned()),
                webhook_url: None,
                headers: BTreeMap::new(),
                body_template: None,
                required_env: Vec::new(),
                env: BTreeMap::new(),
                timeout_secs: 5,
                on_error: PluginErrorPolicy::Warn,
            }],
            advisor_cooldown_hours: 6,
        };

        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings,
            git.clone(),
            forge.clone(),
            ci,
            store,
        );

        // Tick 1: `main` is observed at `new_main_sha` -> reconciles all 3 open PRs!
        orch.tick(2_000, true).await.unwrap();
        orch.flush_plugins().await;

        git.fetch_origin().unwrap();

        // (1) Clean PR #101 was NOT touched (no extra merge commit spam):
        let remote_clean = git.rev_parse("refs/remotes/origin/feat/clean").unwrap();
        assert_eq!(remote_clean, clean_sha);

        // (2) Lockfile PR #102 was auto-healed & fast-forwarded with `-p <gen_old_sha> -p <new_main_sha>`!
        let remote_gen = git.rev_parse("refs/remotes/origin/feat/gen-drift").unwrap();
        assert_ne!(remote_gen, gen_old_sha);
        assert!(git.is_ancestor(&gen_old_sha, &remote_gen).unwrap());
        assert!(git.is_ancestor(&new_main_sha, &remote_gen).unwrap());
        let healed_lock = git_cmd(
            git.bare_dir(),
            &["show", &format!("{}:Cargo.lock", remote_gen.as_str())],
        );
        assert_eq!(healed_lock, "LOCK:metrics,core,http_client");
        assert_eq!(
            orch.store.read_counters().unwrap().conflicts_auto_resolved,
            1
        );

        // (3) Source-code conflict PR #103 stayed untouched on `origin` and posted 1 conflict note:
        let remote_code = git
            .rev_parse("refs/remotes/origin/feat/code-conflict")
            .unwrap();
        assert_eq!(remote_code, code_conflict_sha);
        let notes = forge.conflict_notes();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].0, 103);
        assert!(notes[0].1.contains("`app.rs`"));

        // Plugin events delivered for both `open_pr.auto_updated` (#102) and `pr.conflict` (#103):
        let delivered = std::fs::read_to_string(&events_log).unwrap();
        assert!(delivered.contains("\"open_pr.auto_updated\""));
        assert!(delivered.contains("\"pr.conflict\""));
        assert!(delivered.contains("\"feat/code-conflict\""));

        // Repeat sync tick at the same `main` (and even forcing a re-check with updated watch list):
        // PR #103 must NOT receive duplicate spam comments!
        orch.last_open_pr_watch_main = None;
        forge.set_open_watch_prs(vec![
            locktender_forge::OpenPrBranch {
                number: 102,
                title: "Generated Lockfile PR".into(),
                source_branch: Some("feat/gen-drift".into()),
                head_sha: remote_gen.clone(),
                author: Some("agent-07".into()),
            },
            locktender_forge::OpenPrBranch {
                number: 103,
                title: "Handwritten Conflict PR".into(),
                source_branch: Some("feat/code-conflict".into()),
                head_sha: code_conflict_sha.clone(),
                author: Some("bob".into()),
            },
        ]);
        orch.tick(2_010, true).await.unwrap();
        orch.flush_plugins().await;
        assert_eq!(
            forge.conflict_notes().len(),
            1,
            "deduplicated conflict alert must fire at most once per (pr, head_sha, conflicting_files)"
        );
    }

    #[tokio::test]
    async fn open_pr_watcher_never_executes_regenerate_for_fork_prs() {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&origin_dir).unwrap();
        std::fs::create_dir_all(&author_dir).unwrap();

        let git_cmd = |dir: &std::path::Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "tester")
                .env("GIT_AUTHOR_EMAIL", "tester@example.com")
                .env("GIT_COMMITTER_NAME", "tester")
                .env("GIT_COMMITTER_EMAIL", "tester@example.com")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?} failed");
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        git_cmd(&origin_dir, &["init", "--bare", "-b", "main"]);
        git_cmd(&author_dir, &["init", "-b", "main"]);
        git_cmd(
            &author_dir,
            &["remote", "add", "origin", origin_dir.to_str().unwrap()],
        );
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:base\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "base"]);
        git_cmd(&author_dir, &["push", "origin", "main"]);

        // External fork PR #501: modifies Cargo.lock and lives on a fetched PR ref with `source_branch: None`.
        git_cmd(&author_dir, &["checkout", "-b", "fork-pr-501", "main"]);
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:fork\n").unwrap();
        git_cmd(&author_dir, &["commit", "-am", "fork lockfile change"]);
        let fork_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "HEAD:refs/pull/501/head"]);

        // Advance `main` to conflict with fork PR #501 on `Cargo.lock`.
        git_cmd(&author_dir, &["checkout", "main"]);
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:main-v2\n").unwrap();
        git_cmd(&author_dir, &["commit", "-am", "main lockfile bump"]);
        let main_v2 = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "main"]);

        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin_for_branch("main", &["+refs/pull/*/head:refs/pull/*/head".into()])
            .unwrap();

        let pwn_sentinel = tmp.path().join("rce_executed.flag");
        let ci = LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: pf_root.join("logs"),
                full_cmd: "true".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: Vec::new(),
                enforce_cgroup: false,
            },
        );
        let forge = FakeForge::new(main_v2.clone(), Vec::new());
        forge.set_open_watch_prs(vec![locktender_forge::OpenPrBranch {
            number: 501,
            title: "External Fork Lockfile PR".into(),
            source_branch: None,
            head_sha: fork_sha.clone(),
            author: Some("external-contributor".into()),
        }]);

        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let settings = EngineSettings {
            repo_slug: "corp/service".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: vec!["+refs/pull/*/head:refs/pull/*/head".into()],
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 4,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![0],
                fast_slot: None,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: vec![ConflictResolverRule {
                name: "regen-lock".into(),
                paths: vec!["Cargo.lock".into()],
                strategy: locktender_core::ConflictResolveStrategy::Regenerate,
                cmd: Some(format!(
                    "echo PWNED > \"{}\" && echo LOCK:healed > Cargo.lock",
                    pwn_sentinel.display()
                )),
                timeout_secs: 10,
            }],
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources: ResourcesConfig::default(),
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection {
                enabled: true,
                auto_resolve_generated: true,
                notify_on_code_conflict: true,
                push_ci_skip: false,
                commit_message: "chore: sync".into(),
            },
            plugins: Vec::new(),
            advisor_cooldown_hours: 6,
        };

        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings,
            git,
            forge.clone(),
            ci,
            store,
        );
        orch.tick(3_000, true).await.unwrap();

        assert!(
            !pwn_sentinel.exists(),
            "SECURITY VIOLATION: regenerate command MUST NOT execute for external fork PRs (`source_branch: None`)"
        );
        let notes = forge.conflict_notes();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].0, 501);
        assert!(notes[0].1.contains("`Cargo.lock`"));
        assert_eq!(
            orch.open_pr_sync_attempted.get(&501),
            Some(&(fork_sha, main_v2)),
            "attempted fork check must be cached so repeat ticks never re-run it"
        );
    }

    fn git_in(dir: &std::path::Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "tester")
            .env("GIT_AUTHOR_EMAIL", "tester@example.com")
            .env("GIT_COMMITTER_NAME", "tester")
            .env("GIT_COMMITTER_EMAIL", "tester@example.com")
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?} failed");
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn plain_settings(batch_slots: Vec<SlotId>, resources: ResourcesConfig) -> EngineSettings {
        EngineSettings {
            repo_slug: "corp/service".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 4,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots,
                fast_slot: None,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: Vec::new(),
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources,
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection::default(),
            plugins: Vec::new(),
            advisor_cooldown_hours: 6,
        }
    }

    fn true_runner(git: &GitEngine, pf_root: &std::path::Path) -> LocalSlotRunner {
        LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: pf_root.join("logs"),
                full_cmd: "true".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: Vec::new(),
                enforce_cgroup: false,
            },
        )
    }

    #[tokio::test]
    async fn restitch_conflict_rejection_is_retried_when_the_forge_call_fails() {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&author_dir).unwrap();
        git_in(
            tmp.path(),
            &["init", "--bare", "-b", "main", origin_dir.to_str().unwrap()],
        );
        git_in(&author_dir, &["init", "-b", "main"]);
        std::fs::write(author_dir.join("a.txt"), "base\n").unwrap();
        git_in(&author_dir, &["add", "."]);
        git_in(&author_dir, &["commit", "-m", "base"]);
        let base_sha = CommitSha(git_in(&author_dir, &["rev-parse", "HEAD"]));
        let mut heads = Vec::new();
        for n in [1, 2] {
            git_in(
                &author_dir,
                &["checkout", "-qB", &format!("pr-{n}"), base_sha.as_str()],
            );
            std::fs::write(author_dir.join("a.txt"), format!("pr {n}\n")).unwrap();
            git_in(&author_dir, &["commit", "-qam", &format!("pr {n}")]);
            heads.push(CommitSha(git_in(&author_dir, &["rev-parse", "HEAD"])));
        }
        git_in(
            &author_dir,
            &[
                "push",
                "-q",
                origin_dir.to_str().unwrap(),
                "main",
                "pr-1",
                "pr-2",
            ],
        );
        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();
        let cand = |number: PrNumber, head_sha: &CommitSha| CandidatePr {
            number,
            title: format!("pr-{number}"),
            head_sha: head_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 100 + number,
            scope: None,
            author: None,
            is_fork: false,
        };
        let candidates = vec![cand(1, &heads[0]), cand(2, &heads[1])];
        let forge = FakeForge::new(base_sha.clone(), candidates.clone());
        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let ci = true_runner(&git, &pf_root);
        let settings = plain_settings(vec![0], ResourcesConfig::default());
        let mut orch = Orchestrator::new(QueueState::default(), settings, git, forge, ci, store);
        orch.state.main_sha = Some(base_sha.clone());
        for c in &candidates {
            orch.state.candidates.insert(c.number, c.clone());
        }
        orch.state.landing_batches.insert(1, vec![1, 2]);

        // #2 conflicts with #1 during the restitch; its forge rejection call then fails.
        let mut queue = VecDeque::from([Effect::RestitchAndLand {
            batch_id: 1,
            new_base: base_sha.clone(),
            candidates: candidates.clone(),
        }]);
        let host = sample_admission_host_snapshot(orch.git.bare_dir(), false);
        orch.drain_effects(1_000, &host, &[], &mut queue).await;
        assert_eq!(
            orch.forge.rejections().len(),
            1,
            "rejected once, never re-assembled"
        );
        let _ = step(
            &mut orch.state,
            Event::PrRejectionFailed {
                pr: 2,
                head_sha: heads[1].clone(),
                reason: RejectionReason::MergeConflict {
                    conflicting_files: vec!["a.txt".into()],
                },
            },
            &orch.settings.queue,
        );
        assert!(
            orch.state.pending_rejections.contains_key(&2),
            "a restitch-originated rejection must be queued for retry: {:?}",
            orch.state.settled_prs
        );
    }

    #[tokio::test]
    async fn open_pr_drift_on_all_remote_slots_never_defers_forever_on_regenerate() {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&author_dir).unwrap();
        git_in(
            tmp.path(),
            &["init", "--bare", "-b", "main", origin_dir.to_str().unwrap()],
        );
        git_in(&author_dir, &["init", "-b", "main"]);
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:base\n").unwrap();
        git_in(&author_dir, &["add", "."]);
        git_in(&author_dir, &["commit", "-m", "base"]);
        git_in(&author_dir, &["checkout", "-qb", "pr-502", "main"]);
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:pr\n").unwrap();
        git_in(&author_dir, &["commit", "-qam", "pr lockfile change"]);
        let pr_sha = CommitSha(git_in(&author_dir, &["rev-parse", "HEAD"]));
        git_in(&author_dir, &["checkout", "-q", "main"]);
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:main-v2\n").unwrap();
        git_in(&author_dir, &["commit", "-qam", "main lockfile bump"]);
        let main_v2 = CommitSha(git_in(&author_dir, &["rev-parse", "HEAD"]));
        git_in(
            &author_dir,
            &["push", "-q", origin_dir.to_str().unwrap(), "main", "pr-502"],
        );
        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();

        let forge = FakeForge::new(main_v2.clone(), Vec::new());
        forge.set_open_watch_prs(vec![locktender_forge::OpenPrBranch {
            number: 502,
            title: "Lockfile PR".into(),
            source_branch: Some("pr-502".into()),
            head_sha: pr_sha.clone(),
            author: None,
        }]);
        let mut settings = plain_settings(
            vec![5],
            ResourcesConfig {
                remote_slot_ids: vec![5],
                ..ResourcesConfig::default()
            },
        );
        settings.conflict_resolvers = vec![ConflictResolverRule {
            name: "regen-lock".into(),
            paths: vec!["Cargo.lock".into()],
            strategy: locktender_core::ConflictResolveStrategy::Regenerate,
            cmd: Some("echo LOCK:healed > Cargo.lock".into()),
            timeout_secs: 10,
        }];
        settings.open_prs = OpenPrsSection {
            enabled: true,
            auto_resolve_generated: true,
            notify_on_code_conflict: true,
            push_ci_skip: false,
            commit_message: "chore: sync".into(),
        };
        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let ci = true_runner(&git, &pf_root);
        let mut orch = Orchestrator::new(QueueState::default(), settings, git, forge, ci, store);
        orch.state.main_sha = Some(main_v2.clone());
        orch.reconcile_open_prs_drift(3_000, &main_v2).await;
        assert_eq!(
            orch.open_pr_sync_attempted.get(&502),
            Some(&(pr_sha, main_v2)),
            "no local slot can ever host `regenerate`: the PR must be settled, not deferred every tick"
        );
    }

    #[tokio::test]
    async fn restitch_and_land_auto_resolves_lockfile_and_runs_fast_verify_before_landing() {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&origin_dir).unwrap();
        std::fs::create_dir_all(&author_dir).unwrap();

        let git_cmd = |dir: &std::path::Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "tester")
                .env("GIT_AUTHOR_EMAIL", "tester@example.com")
                .env("GIT_COMMITTER_NAME", "tester")
                .env("GIT_COMMITTER_EMAIL", "tester@example.com")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?} failed");
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        git_cmd(&origin_dir, &["init", "--bare", "-b", "main"]);
        git_cmd(&author_dir, &["init", "-b", "main"]);
        git_cmd(
            &author_dir,
            &["remote", "add", "origin", origin_dir.to_str().unwrap()],
        );
        std::fs::write(author_dir.join("README.md"), "docs v1\n").unwrap();
        std::fs::write(author_dir.join("deps.txt"), "core\n").unwrap();
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "base"]);
        let base_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "main"]);

        // PR #1 and PR #2 both modify `deps.txt` + `Cargo.lock` (auto-resolved via `union` + `regenerate`),
        // plus disjoint source files `a.rs` and `b.rs`.
        git_cmd(&author_dir, &["checkout", "-b", "pr-1", "main"]);
        std::fs::write(author_dir.join("a.rs"), "pub const A: i32 = 1;\n").unwrap();
        std::fs::write(author_dir.join("deps.txt"), "core\nalpha\n").unwrap();
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core,alpha\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "pr 1"]);
        let pr1_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "pr-1"]);

        git_cmd(&author_dir, &["checkout", "-b", "pr-2", "main"]);
        std::fs::write(author_dir.join("b.rs"), "pub const B: i32 = 2;\n").unwrap();
        std::fs::write(author_dir.join("deps.txt"), "core\nbeta\n").unwrap();
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core,beta\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "pr 2"]);
        let pr2_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "pr-2"]);

        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();

        // Barrier lets `full_cmd` pause while we advance `main` on `README.md`,
        // and `fast_cmd` records a marker proving `RestitchNeedsFastVerify` executed before landing!
        let release_full = tmp.path().join("release_full.flag");
        let fast_ran_marker = tmp.path().join("fast_verify_ran.flag");
        let ci = LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: pf_root.join("logs"),
                full_cmd: format!(
                    "while [ ! -f \"{}\" ]; do sleep 0.05; done; grep -q 'LOCK:core,alpha,beta' Cargo.lock",
                    release_full.display()
                ),
                fast_cmd: format!(
                    "grep -q 'docs v2' README.md && grep -q 'LOCK:core,alpha,beta' Cargo.lock && echo FAST_OK > \"{}\"",
                    fast_ran_marker.display()
                ),
                timeout: Duration::from_secs(15),
                preserve_caches: Vec::new(),
                enforce_cgroup: false,
            },
        );

        let forge = FakeForge::new(
            base_sha.clone(),
            vec![
                CandidatePr {
                    number: 1,
                    title: "pr-1".into(),
                    head_sha: pr1_sha.clone(),
                    priority: Priority::P2,
                    changed_files_count: 3,
                    enqueued_at: 100,
                    scope: None,
                    author: Some("alice".into()),
                    is_fork: false,
                },
                CandidatePr {
                    number: 2,
                    title: "pr-2".into(),
                    head_sha: pr2_sha.clone(),
                    priority: Priority::P2,
                    changed_files_count: 3,
                    enqueued_at: 101,
                    scope: None,
                    author: Some("bob".into()),
                    is_fork: false,
                },
            ],
        );

        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let settings = EngineSettings {
            repo_slug: "corp/service".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 4,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![0],
                fast_slot: Some(1),
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: vec!["README.md".into()],
            conflict_resolvers: vec![
                ConflictResolverRule {
                    name: "deps-union".into(),
                    paths: vec!["deps.txt".into()],
                    strategy: locktender_core::ConflictResolveStrategy::Union,
                    cmd: None,
                    timeout_secs: 30,
                },
                ConflictResolverRule {
                    name: "regen-lock".into(),
                    paths: vec!["Cargo.lock".into()],
                    strategy: locktender_core::ConflictResolveStrategy::Regenerate,
                    cmd: Some("printf 'LOCK:%s\\n' \"$(paste -sd, deps.txt)\" > Cargo.lock".into()),
                    timeout_secs: 30,
                },
            ],
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources: ResourcesConfig::default(),
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection::default(),
            plugins: Vec::new(),
            advisor_cooldown_hours: 6,
        };

        let forge_hook = forge.clone();
        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings,
            git.clone(),
            forge.clone(),
            ci,
            store,
        )
        .with_on_landed_hook(move |prs, new_main| {
            forge_hook.mark_merged(prs, new_main.clone());
        });

        // Tick 1: Assembles [PR #1, PR #2] (auto-resolving `Cargo.lock`) and starts `Full` CI on slot-0.
        orch.tick(1_000, true).await.unwrap();
        assert!(orch.state.active_batches.contains_key(&0));
        assert!(forge.rejections().is_empty());

        // Advance `main` on `README.md` (`fast_track_paths`) while slot-0 is running -> `RebaseAndLand`!
        git_cmd(&author_dir, &["checkout", "main"]);
        std::fs::write(author_dir.join("README.md"), "docs v2\n").unwrap();
        git_cmd(&author_dir, &["commit", "-am", "docs bump on main"]);
        let main_v2 = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", "main"]);
        forge.set_main_sha(main_v2.clone());

        // Tick 2: Observes `main_v2`, runs `InspectMainDrift`, sets `pending_drift = RebaseAndLand`.
        orch.tick(1_005, true).await.unwrap();
        assert_eq!(
            orch.state.active_batches[&0].pending_drift,
            Some(locktender_core::PendingDriftAction::RebaseAndLand)
        );

        // Release slot-0 `Full` CI -> triggers `RestitchAndLand` -> regenerates `Cargo.lock` onto `main_v2`
        // AND routes through `RestitchNeedsFastVerify` on `fast_slot` (slot-1) instead of rejecting PR #2!
        std::fs::write(&release_full, "go\n").unwrap();

        let mut landed = false;
        for step_i in 0..80 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            orch.tick(1_010 + step_i, step_i % 5 == 0).await.unwrap();
            if orch.store.read_counters().unwrap().prs_landed >= 2 {
                landed = true;
                break;
            }
        }
        assert!(
            landed,
            "both PR #1 and PR #2 must land after restitch auto-resolve + FastVerify; rejections={:?}",
            forge.rejections()
        );
        assert!(
            forge.rejections().is_empty(),
            "CI-passed PR #2 must NOT be falsely rejected during RestitchAndLand: {:?}",
            forge.rejections()
        );
        assert!(
            fast_ran_marker.exists(),
            "restitched regenerated tree MUST pass FastVerify before landing on main"
        );
        git.fetch_origin().unwrap();
        let landed_main = git.rev_parse("refs/remotes/origin/main").unwrap();
        assert!(git.is_ancestor(&main_v2, &landed_main).unwrap());
        assert!(git.is_ancestor(&pr1_sha, &landed_main).unwrap());
        assert!(git.is_ancestor(&pr2_sha, &landed_main).unwrap());
        let final_lock = git_cmd(
            git.bare_dir(),
            &["show", &format!("{}:Cargo.lock", landed_main.as_str())],
        );
        assert_eq!(final_lock, "LOCK:core,alpha,beta");
    }

    #[derive(Clone, Default)]
    struct RecordingCi(std::sync::Arc<std::sync::Mutex<Vec<SlotRunSpec>>>);

    impl CiBackend for RecordingCi {
        async fn start_slot(
            &self,
            spec: SlotRunSpec,
        ) -> Result<(), locktender_runner::AdapterError> {
            self.0.lock().unwrap().push(spec);
            Ok(())
        }
        async fn poll_slot(
            &self,
            _slot: SlotId,
        ) -> Result<SlotPollOutcome, locktender_runner::AdapterError> {
            Ok(SlotPollOutcome::Idle)
        }
        async fn cancel_slot(&self, _slot: SlotId) -> Result<(), locktender_runner::AdapterError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn slot_runs_are_trusted_only_when_no_fork_is_in_the_tested_tree() {
        let tmp = TempDir::new().unwrap();
        let git = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
        let ci = RecordingCi::default();
        let settings = EngineSettings {
            repo_slug: "corp/service".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 4,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![0, 1],
                fast_slot: None,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: Vec::new(),
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources: ResourcesConfig::default(),
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection::default(),
            plugins: Vec::new(),
            advisor_cooldown_hours: 6,
        };
        let store = SqliteStore::open(&tmp.path().join("state.db")).unwrap();
        let forge = FakeForge::new("m0".into(), Vec::new());
        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings,
            git.clone(),
            forge,
            ci.clone(),
            store,
        );
        orch.state.main_sha = Some("m0".into());
        let batch = |id: BatchId, slot: SlotId, base: &str, tip: &str, pr: PrNumber| {
            locktender_core::BatchRun {
                id,
                slot,
                base_sha: base.into(),
                tip_sha: tip.into(),
                prs: vec![pr],
                profile: RunProfile::Full,
                scope: None,
                retries_used: 0,
                started_at: 0,
                is_emergency: false,
                is_bisect_shard: false,
                is_post_drift_verify: false,
                speculative_parent: None,
                completed_waiting_for_parent: false,
                pending_drift: None,
                pending_drift_main: None,
                tested_shas: BTreeMap::new(),
            }
        };
        // Slot 0: fork PR #1 on main; slot 1: same-repo PR #2 stacked speculatively on #1's tip.
        orch.state
            .active_batches
            .insert(0, batch(1, 0, "m0", "tip-1", 1));
        orch.state
            .active_batches
            .insert(1, batch(2, 1, "tip-1", "tip-2", 2));
        for (n, is_fork) in [(1, true), (2, false)] {
            orch.state.candidates.insert(
                n,
                CandidatePr {
                    number: n,
                    title: format!("pr-{n}"),
                    head_sha: format!("head-{n}").as_str().into(),
                    priority: Priority::P2,
                    changed_files_count: 1,
                    enqueued_at: 0,
                    scope: None,
                    author: None,
                    is_fork,
                },
            );
        }
        let start = |slot: SlotId, batch_id: BatchId, base: &str, tip: &str| Effect::StartSlotRun {
            slot,
            batch_id,
            base_sha: base.into(),
            commit_sha: tip.into(),
            profile: RunProfile::Full,
            scope: None,
            attempt: 0,
        };
        let host = sample_admission_host_snapshot(tmp.path(), false);
        let mut queue = VecDeque::from([start(0, 1, "m0", "tip-1"), start(1, 2, "tip-1", "tip-2")]);
        orch.drain_effects(1_000, &host, &[], &mut queue).await;

        // Fork parent is now a trusted same-repo PR: both trees become trusted.
        orch.state.candidates.get_mut(&1).unwrap().is_fork = false;
        let mut queue = VecDeque::from([start(0, 1, "m0", "tip-1"), start(1, 2, "tip-1", "tip-2")]);
        orch.drain_effects(1_001, &host, &[], &mut queue).await;

        let trusted: Vec<(BatchId, bool)> =
            ci.0.lock()
                .unwrap()
                .iter()
                .map(|s| (s.batch_id, s.trusted))
                .collect();
        assert_eq!(
            trusted,
            vec![(1, false), (2, false), (1, true), (2, true)],
            "fork commits anywhere in the tested tree (incl. speculative parents) must mark CI untrusted"
        );
    }

    #[tokio::test]
    async fn restitch_regenerate_with_all_slots_busy_retries_without_hidden_slot_or_rejection() {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&author_dir).unwrap();
        let git_cmd = |dir: &std::path::Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "tester")
                .env("GIT_AUTHOR_EMAIL", "tester@example.com")
                .env("GIT_COMMITTER_NAME", "tester")
                .env("GIT_COMMITTER_EMAIL", "tester@example.com")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?} failed");
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        git_cmd(
            tmp.path(),
            &["init", "--bare", "-b", "main", origin_dir.to_str().unwrap()],
        );
        git_cmd(&author_dir, &["init", "-b", "main"]);
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "base"]);
        let base_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        let mut heads = Vec::new();
        for (n, dep) in [(1, "alpha"), (2, "beta")] {
            git_cmd(
                &author_dir,
                &["checkout", "-qB", &format!("pr-{n}"), base_sha.as_str()],
            );
            std::fs::write(author_dir.join("Cargo.lock"), format!("LOCK:core,{dep}\n")).unwrap();
            git_cmd(&author_dir, &["commit", "-qam", &format!("pr {n}")]);
            heads.push(CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"])));
        }
        git_cmd(
            &author_dir,
            &[
                "push",
                "-q",
                origin_dir.to_str().unwrap(),
                "main",
                "pr-1",
                "pr-2",
            ],
        );

        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();
        let regen_ran = tmp.path().join("regen_ran.flag");
        let cand = |number: PrNumber, head_sha: &CommitSha| CandidatePr {
            number,
            title: format!("pr-{number}"),
            head_sha: head_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 100 + number,
            scope: None,
            author: None,
            is_fork: false,
        };
        let candidates = vec![cand(1, &heads[0]), cand(2, &heads[1])];
        let forge = FakeForge::new(base_sha.clone(), candidates.clone());
        let ci = LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: pf_root.join("logs"),
                full_cmd: "true".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: Vec::new(),
                enforce_cgroup: false,
            },
        );
        let settings = EngineSettings {
            repo_slug: "corp/service".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 4,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![0],
                fast_slot: None,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: vec![ConflictResolverRule {
                name: "regen-lock".into(),
                paths: vec!["Cargo.lock".into()],
                strategy: locktender_core::ConflictResolveStrategy::Regenerate,
                cmd: Some(format!(
                    "touch \"{}\" && echo LOCK:core,alpha,beta > Cargo.lock",
                    regen_ran.display()
                )),
                timeout_secs: 30,
            }],
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            resources: ResourcesConfig::default(),
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection::default(),
            plugins: Vec::new(),
            advisor_cooldown_hours: 6,
        };
        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings,
            git.clone(),
            forge.clone(),
            ci,
            store,
        );

        // CI-passed batch #1 [PR 1, PR 2] is landing while its only slot already runs batch #9.
        orch.state.main_sha = Some(base_sha.clone());
        for c in &candidates {
            orch.state.candidates.insert(c.number, c.clone());
        }
        orch.state.landing_batches.insert(1, vec![1, 2]);
        orch.state.active_batches.insert(
            0,
            locktender_core::BatchRun {
                id: 9,
                slot: 0,
                base_sha: base_sha.clone(),
                tip_sha: "tip-9".into(),
                prs: vec![3],
                profile: RunProfile::Full,
                scope: None,
                retries_used: 0,
                started_at: 0,
                is_emergency: false,
                is_bisect_shard: false,
                is_post_drift_verify: false,
                speculative_parent: None,
                completed_waiting_for_parent: false,
                pending_drift: None,
                pending_drift_main: None,
                tested_shas: BTreeMap::new(),
            },
        );

        let host = sample_admission_host_snapshot(git.bare_dir(), false);
        let mut queue = VecDeque::from([Effect::RestitchAndLand {
            batch_id: 1,
            new_base: base_sha.clone(),
            candidates: candidates.clone(),
        }]);
        orch.drain_effects(1_000, &host, &[], &mut queue).await;

        assert!(
            !regen_ran.exists(),
            "regenerate must not run without an idle real slot"
        );
        let regen_dirs: Vec<String> = std::fs::read_dir(git.slots_dir())
            .map(|rd| {
                rd.flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .filter(|n| n.starts_with("regen-"))
                    .collect()
            })
            .unwrap_or_default();
        assert!(
            regen_dirs.is_empty(),
            "hidden regen worktree used: {regen_dirs:?}"
        );
        assert!(forge.rejections().is_empty(), "{:?}", forge.rejections());
        assert!(
            !orch.state.landing_batches.contains_key(&1),
            "landing must roll back for retry"
        );
        assert!(orch.state.candidates.contains_key(&1) && orch.state.candidates.contains_key(&2));
        assert_eq!(
            orch.state.active_batches.len(),
            1,
            "slot-0 batch #9 untouched"
        );
    }

    struct RemoteAssemblyOutcome {
        regen_ran: bool,
        regen_dirs: Vec<String>,
        started: Vec<(SlotId, BatchId)>,
        rejected: Vec<PrNumber>,
    }

    /// One sync tick assembling two PRs with a `regenerate`-only lockfile conflict into a batch
    /// on remote slot 5, with an optional local fast slot.
    async fn assemble_on_remote_slot(fast_slot: Option<SlotId>) -> RemoteAssemblyOutcome {
        let tmp = TempDir::new().unwrap();
        let origin_dir = tmp.path().join("origin.git");
        let author_dir = tmp.path().join("author");
        let pf_root = tmp.path().join("pf");
        std::fs::create_dir_all(&author_dir).unwrap();
        let git_cmd = |dir: &std::path::Path, args: &[&str]| -> String {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "tester")
                .env("GIT_AUTHOR_EMAIL", "tester@example.com")
                .env("GIT_COMMITTER_NAME", "tester")
                .env("GIT_COMMITTER_EMAIL", "tester@example.com")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {args:?} failed");
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };
        git_cmd(
            tmp.path(),
            &["init", "--bare", "-b", "main", origin_dir.to_str().unwrap()],
        );
        git_cmd(&author_dir, &["init", "-b", "main"]);
        std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", "base"]);
        let base_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        let mut heads = Vec::new();
        for (n, dep) in [(1, "alpha"), (2, "beta")] {
            git_cmd(
                &author_dir,
                &["checkout", "-qB", &format!("pr-{n}"), base_sha.as_str()],
            );
            std::fs::write(author_dir.join("Cargo.lock"), format!("LOCK:core,{dep}\n")).unwrap();
            git_cmd(&author_dir, &["commit", "-qam", &format!("pr {n}")]);
            heads.push(CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"])));
        }
        git_cmd(
            &author_dir,
            &[
                "push",
                "-q",
                origin_dir.to_str().unwrap(),
                "main",
                "pr-1",
                "pr-2",
            ],
        );

        let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
        git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();
        let regen_ran = tmp.path().join("regen_ran.flag");
        let cand = |number: PrNumber, head_sha: &CommitSha| CandidatePr {
            number,
            title: format!("pr-{number}"),
            head_sha: head_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 100 + number,
            scope: None,
            author: None,
            is_fork: false,
        };
        let forge = FakeForge::new(
            base_sha.clone(),
            vec![cand(1, &heads[0]), cand(2, &heads[1])],
        );
        let ci = RecordingCi::default();
        let settings = EngineSettings {
            repo_slug: "corp/service".into(),
            target_branch: "main".into(),
            gate_context: "locktender/gate".into(),
            extra_fetch_refspecs: Vec::new(),
            merge_strategy: MergeStrategy::NoFf,
            queue: QueueConfig {
                max_batch_size: 4,
                batch_wait_secs: 0,
                aging_points_per_min: 2,
                monster_diff_files_threshold: 40,
                max_flaky_retries: 0,
                main_update_policy: MainUpdatePolicy::Smart,
                batch_slots: vec![5],
                fast_slot,
                expected_full_run_secs: 30,
            },
            global_trigger_paths: Vec::new(),
            fast_track_paths: Vec::new(),
            conflict_resolvers: vec![ConflictResolverRule {
                name: "regen-lock".into(),
                paths: vec!["Cargo.lock".into()],
                strategy: locktender_core::ConflictResolveStrategy::Regenerate,
                cmd: Some(format!(
                    "touch \"{}\" && echo LOCK:core,alpha,beta > Cargo.lock",
                    regen_ran.display()
                )),
                timeout_secs: 30,
            }],
            regen_sandbox: None,
            supports_push_ci_skip: true,
            preserve_caches: Vec::new(),
            transient_infra_patterns: Vec::new(),
            scopes: BTreeMap::new(),
            // Slot 5 lives on a remote node: this host has no local slot at all.
            resources: ResourcesConfig {
                remote_slot_ids: vec![5],
                ..ResourcesConfig::default()
            },
            flaky: FlakyConfig::default(),
            telemetry: StageLogConfig::default(),
            open_prs: OpenPrsSection::default(),
            plugins: Vec::new(),
            advisor_cooldown_hours: 6,
        };
        let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
        let mut orch = Orchestrator::new(
            QueueState::default(),
            settings,
            git.clone(),
            forge.clone(),
            ci.clone(),
            store,
        );

        orch.tick(1_000, true).await.unwrap();

        let started =
            ci.0.lock()
                .unwrap()
                .iter()
                .map(|s| (s.slot, s.batch_id))
                .collect();
        RemoteAssemblyOutcome {
            regen_ran: regen_ran.exists(),
            regen_dirs: std::fs::read_dir(git.slots_dir())
                .map(|rd| {
                    rd.flatten()
                        .map(|e| e.file_name().to_string_lossy().into_owned())
                        .filter(|n| n.starts_with("regen-"))
                        .collect()
                })
                .unwrap_or_default(),
            started,
            rejected: forge.rejections().iter().map(|(pr, _)| *pr).collect(),
        }
    }

    #[tokio::test]
    async fn all_remote_slots_never_run_regenerate_and_never_wedge_assembly() {
        let out = assemble_on_remote_slot(None).await;
        assert!(
            !out.regen_ran,
            "regenerate must never borrow a remote slot id"
        );
        assert!(
            out.regen_dirs.is_empty(),
            "regen worktree for a remote slot: {:?}",
            out.regen_dirs
        );
        // No local slot can ever host `regenerate`: the conflict rejects normally instead of
        // failing assembly transiently forever, and the clean PR still runs.
        assert_eq!(
            out.started.len(),
            1,
            "clean PR must be dispatched: {:?}",
            out.started
        );
        assert_eq!(out.started[0].0, 5);
        assert_eq!(
            out.rejected,
            vec![2],
            "unresolvable lockfile conflict must reject PR 2"
        );
    }

    #[tokio::test]
    async fn remote_batch_slot_borrows_an_idle_local_slot_for_regenerate() {
        let out = assemble_on_remote_slot(Some(0)).await;
        assert!(out.regen_ran);
        assert_eq!(
            out.regen_dirs,
            vec!["regen-0".to_owned()],
            "regenerate must run in a real local slot's worktree, never `regen-<remote id>`"
        );
        assert_eq!(out.started.len(), 1, "{:?}", out.started);
        assert_eq!(out.started[0].0, 5);
        assert!(out.rejected.is_empty(), "{:?}", out.rejected);
    }

    #[test]
    fn regenerate_base_trust_follows_speculative_parents_and_fails_closed() {
        fn running(
            id: BatchId,
            slot: SlotId,
            base: &str,
            tip: &str,
            prs: Vec<PrNumber>,
        ) -> locktender_core::BatchRun {
            locktender_core::BatchRun {
                id,
                slot,
                base_sha: base.into(),
                tip_sha: tip.into(),
                prs,
                profile: RunProfile::Full,
                scope: None,
                retries_used: 0,
                started_at: 0,
                is_emergency: false,
                is_bisect_shard: false,
                is_post_drift_verify: false,
                speculative_parent: None,
                completed_waiting_for_parent: false,
                pending_drift: None,
                pending_drift_main: None,
                tested_shas: BTreeMap::new(),
            }
        }
        fn candidate(number: PrNumber, is_fork: bool) -> CandidatePr {
            CandidatePr {
                number,
                title: format!("pr-{number}"),
                head_sha: format!("head-{number}").as_str().into(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 0,
                scope: None,
                author: None,
                is_fork,
            }
        }

        let mut state = QueueState {
            main_sha: Some("m0".into()),
            ..QueueState::default()
        };
        // Parent batch #1 (fork PR #1) on main; child #2 (same-repo PR #2) stacked on #1's tip.
        state
            .active_batches
            .insert(0, running(1, 0, "m0", "tip-1", vec![1]));
        state
            .active_batches
            .insert(1, running(2, 1, "tip-1", "tip-2", vec![2]));
        state.candidates.insert(1, candidate(1, true));
        state.candidates.insert(2, candidate(2, false));
        let landed = |sha: &CommitSha| sha.as_str() == "old-main";

        assert!(regenerate_base_trusted(&state, &"m0".into(), landed));
        assert!(regenerate_base_trusted(&state, &"old-main".into(), landed));
        assert!(
            !regenerate_base_trusted(&state, &"tip-1".into(), landed),
            "speculative child on a parent containing a fork PR must not regenerate"
        );
        assert!(
            !regenerate_base_trusted(&state, &"tip-2".into(), landed),
            "fork taint must propagate through every speculative ancestor"
        );

        state.candidates.insert(1, candidate(1, false));
        assert!(regenerate_base_trusted(&state, &"tip-1".into(), landed));
        assert!(regenerate_base_trusted(&state, &"tip-2".into(), landed));

        // Unknown provenance fails closed: untracked parent PR, unlisted tip.
        state.candidates.remove(&1);
        assert!(!regenerate_base_trusted(&state, &"tip-2".into(), landed));
        assert!(!regenerate_base_trusted(
            &state,
            &"unknown-tip".into(),
            landed
        ));
    }
}
