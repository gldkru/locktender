//! Landing verified batches: the pre-land gate, restitching and the fast-forward push.

use std::collections::{BTreeMap, VecDeque};

use locktender_core::{BatchId, CandidatePr, CommitSha, Effect, Event, PrNumber, UnixSecs, step};
use locktender_forge::plugins::{BatchLandRejectedPayload, PreLandPayload, payload_json};
use locktender_forge::{Forge, GateStatus};
use locktender_git::{ConflictResolveContext, FastForwardOutcome};
use locktender_resources::HostSnapshot;
use locktender_runner::CiBackend;

use crate::engine::Orchestrator;
use crate::engine::effects::EffectContext;
use crate::store::ProfileCalibration;

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    /// Lands a verified batch, rolling `landing_batches` back on a transient error.
    pub(super) async fn run_land_batch(
        &mut self,
        ctx: EffectContext<'_>,
        batch_id: BatchId,
        expected_base: CommitSha,
        new_tip: CommitSha,
        merged_prs: Vec<PrNumber>,
        queue: &mut VecDeque<Effect>,
    ) {
        let EffectContext {
            now,
            host,
            calibrations,
        } = ctx;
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

    /// Rebuilds a passed batch on the current `main`, then lands it or sends it to fast verify.
    pub(super) async fn run_restitch_and_land(
        &mut self,
        ctx: EffectContext<'_>,
        batch_id: BatchId,
        new_base: CommitSha,
        candidates: Vec<CandidatePr>,
        queue: &mut VecDeque<Effect>,
    ) {
        let EffectContext {
            now,
            host,
            calibrations,
        } = ctx;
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
                return;
            }
        };
        self.record_regen_failures(now, batch_id, &chain.regen_failures);
        if !chain.auto_resolved.is_empty() {
            let summary: Vec<String> = chain
                .auto_resolved
                .iter()
                .map(|ar| format!("pr=#{} files={:?} via {:?}", ar.pr, ar.files, ar.resolvers))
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

    pub(super) async fn evaluate_pre_land_gate(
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
}
