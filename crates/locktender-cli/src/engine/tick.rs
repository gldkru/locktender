//! The reconcile tick: harvesting finished runs, fetching, syncing candidates and `main`.

use std::collections::{BTreeSet, VecDeque};

use locktender_core::{
    BatchId, CandidatePr, CommitSha, Effect, Event, Priority, SlotId, SlotWarmth, UnixSecs, step,
};
use locktender_forge::Forge;
use locktender_git::{GitError, path_matches_any};
use locktender_resources::{HostSnapshot, sample_admission_host_snapshot};
use locktender_runner::{CiBackend, POSIX_EX_TEMPFAIL, SlotPollOutcome, SlotRunMetrics};

use crate::engine::{CachedDiffStats, Orchestrator, RemoteSync};
use crate::scopes::{ScopeRoute, classify_pr_scope};
use crate::store::{ProfileCalibration, ResourceSampleInput};

const MAX_DIFF_CACHE_ENTRIES: usize = 4096;

/// A finished run as reported by [`CiBackend::poll_slot`].
struct FinishedSlot {
    slot: SlotId,
    batch_id: BatchId,
    passed: bool,
    log_tail: String,
    metrics: Option<SlotRunMetrics>,
}

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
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
                let finished = FinishedSlot {
                    slot,
                    batch_id,
                    passed,
                    log_tail,
                    metrics,
                };
                self.harvest_finished_slot(
                    now,
                    finished,
                    &host,
                    &mut calibrations,
                    &mut pending_effects,
                )
                .await?;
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

    /// Records a finished slot run, audits its flakes and feeds `SlotFinished` to the queue.
    async fn harvest_finished_slot(
        &mut self,
        now: UnixSecs,
        finished: FinishedSlot,
        host: &HostSnapshot,
        calibrations: &mut Vec<ProfileCalibration>,
        pending_effects: &mut VecDeque<Effect>,
    ) -> anyhow::Result<()> {
        let FinishedSlot {
            slot,
            batch_id,
            passed,
            log_tail,
            metrics,
        } = finished;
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
                *calibrations = self.store.load_resource_calibrations()?;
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

        self.check_and_notify_config_advice(now, host, calibrations)
            .await;

        let main_flake_hold_secs =
            if main_flake_only && !self.settings.flaky.main_flake_auto_quarantine {
                self.settings.flaky.main_flake_retry_cooldown_secs
            } else {
                0
            };
        let plan = self.compute_admission(host, calibrations);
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
        self.drain_effects(now, host, calibrations, pending_effects)
            .await;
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
}
