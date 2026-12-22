//! Assembling a batch chain for a slot.

use std::collections::VecDeque;

use locktender_core::{BatchId, CandidatePr, CommitSha, Effect, Event, RunProfile, SlotId, step};
use locktender_forge::Forge;
use locktender_git::ConflictResolveContext;
use locktender_runner::CiBackend;

use crate::engine::Orchestrator;
use crate::engine::effects::EffectContext;

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    /// Builds the batch chain in the background and reports the assembled tip or the failure.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_assemble_batch(
        &mut self,
        ctx: EffectContext<'_>,
        batch_id: BatchId,
        slot: SlotId,
        base_sha: CommitSha,
        candidates: Vec<CandidatePr>,
        max_prs: usize,
        profile: RunProfile,
        queue: &mut VecDeque<Effect>,
    ) {
        let EffectContext {
            now,
            host,
            calibrations,
        } = ctx;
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
                return;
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
}
