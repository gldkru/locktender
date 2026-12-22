//! Drains queue effects to a fixed point: the dispatcher and the small effects.

use std::collections::VecDeque;

use locktender_core::{
    CommitSha, Effect, Event, MergeStrategy, PrNumber, RejectionReason, UnixSecs, step,
};
use locktender_forge::Forge;
use locktender_resources::HostSnapshot;
use locktender_runner::CiBackend;

use crate::engine::Orchestrator;
use crate::store::ProfileCalibration;

/// What every effect of one drain runs against.
#[derive(Clone, Copy)]
pub(super) struct EffectContext<'a> {
    pub(super) now: UnixSecs,
    pub(super) host: &'a HostSnapshot,
    pub(super) calibrations: &'a [ProfileCalibration],
}

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    pub(super) async fn drain_effects(
        &mut self,
        now: UnixSecs,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
        queue: &mut VecDeque<Effect>,
    ) {
        let ctx = EffectContext {
            now,
            host,
            calibrations,
        };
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
                    self.run_assemble_batch(
                        ctx, batch_id, slot, base_sha, candidates, max_prs, profile, queue,
                    )
                    .await;
                }
                Effect::SettleNoopPrs { prs } => {
                    self.run_settle_noop_prs(now, prs);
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
                    self.run_start_slot_run(
                        ctx, slot, batch_id, base_sha, commit_sha, profile, scope, attempt, queue,
                    )
                    .await;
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
                    self.run_inspect_main_drift(
                        ctx,
                        slot,
                        batch_id,
                        old_base,
                        new_main,
                        batch_tip,
                        candidates,
                        elapsed_ratio_pct,
                        queue,
                    )
                    .await;
                }
                Effect::LandBatch {
                    batch_id,
                    expected_base,
                    new_tip,
                    merged_prs,
                } => {
                    self.run_land_batch(ctx, batch_id, expected_base, new_tip, merged_prs, queue)
                        .await;
                }
                Effect::RestitchAndLand {
                    batch_id,
                    new_base,
                    candidates,
                } => {
                    self.run_restitch_and_land(ctx, batch_id, new_base, candidates, queue)
                        .await;
                }
                Effect::RejectPr {
                    pr,
                    head_sha,
                    reason,
                } => {
                    self.run_reject_pr(ctx, pr, head_sha, reason, queue).await;
                }
                Effect::FinalizeLandedPr {
                    pr,
                    landed_tip,
                    strategy,
                } => {
                    self.run_finalize_landed_pr(now, pr, landed_tip, strategy, queue)
                        .await;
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

    /// Settles PRs whose changes are already in `main`.
    fn run_settle_noop_prs(&self, now: UnixSecs, prs: Vec<PrNumber>) {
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

    /// Rejects `pr` on the forge; a failed call is queued for retry.
    async fn run_reject_pr(
        &mut self,
        ctx: EffectContext<'_>,
        pr: PrNumber,
        head_sha: CommitSha,
        reason: RejectionReason,
        queue: &mut VecDeque<Effect>,
    ) {
        let EffectContext {
            now,
            host,
            calibrations,
        } = ctx;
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
            return;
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
        let _ =
            self.store
                .record_audit(now, kind, None, 1, &format!("pr=#{pr} ref={branch_label}"));
        self.emit_plugin_rejection(now, pr, &branch_label, author.as_deref(), &reason)
            .await;
    }

    /// Closes a linearly landed PR on the forge; a failed call is queued for retry.
    async fn run_finalize_landed_pr(
        &mut self,
        now: UnixSecs,
        pr: PrNumber,
        landed_tip: CommitSha,
        strategy: MergeStrategy,
        queue: &mut VecDeque<Effect>,
    ) {
        let closed = self
            .forge
            .finalize_linear_landed_prs(&[pr], &landed_tip, strategy)
            .await;
        let event = match closed {
            Ok(()) => Event::PrFinalized { pr, landed_tip },
            Err(err) => {
                eprintln!("[locktender] closing landed PR #{pr} failed (queued for retry): {err}");
                Event::PrFinalizeFailed {
                    now,
                    pr,
                    landed_tip,
                }
            }
        };
        queue.extend(step(&mut self.state, event, &self.settings.queue));
    }
}
