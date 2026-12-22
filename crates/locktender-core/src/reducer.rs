//! The state transition function: dispatches each [`Event`] to the module that owns its topic.

use crate::batch::{cancel_speculative_children, on_batch_assembled, on_slot_finished};
use crate::drift::{handle_main_update, on_main_drift_inspected, on_restitch_needs_fast_verify};
use crate::event::{Effect, Event};
use crate::landing::{
    emit_due_finalizations, mark_linear_land_landed, on_batch_held_by_policy, on_batch_landed,
    on_linear_land_prepared, on_policy_hold_released, on_pr_finalize_failed,
    on_restitch_conflicted,
};
use crate::remote_reject::on_batch_land_rejected_by_remote;
use crate::schedule::schedule_slots;
use crate::setup_failure::{handle_batch_setup_failure, note_infra_healthy, on_slot_start_failed};
use crate::state::QueueState;
use crate::sync::{reap_wedged_transitions, sync_open_candidates};
use crate::types::QueueConfig;

/// Pure deterministic state transition function.
pub fn step(state: &mut QueueState, event: Event, config: &QueueConfig) -> Vec<Effect> {
    let mut effects = Vec::new();

    match event {
        Event::SyncCandidates {
            now,
            main_sha,
            open_candidates,
        } => {
            reap_wedged_transitions(state, now, &mut effects);
            sync_open_candidates(state, now, open_candidates, &mut effects);
            emit_due_finalizations(state, now, &mut effects);
            handle_main_update(state, now, &main_sha, config, &mut effects);
            schedule_slots(state, now, config, &mut effects);
        }
        Event::BatchAssembled {
            now,
            batch_id,
            slot,
            base_sha,
            tip_sha,
            included_prs,
            noop_prs,
            rejected_conflicts,
            profile,
        } => {
            on_batch_assembled(
                state,
                now,
                batch_id,
                slot,
                base_sha,
                tip_sha,
                included_prs,
                noop_prs,
                rejected_conflicts,
                profile,
                config,
                &mut effects,
            );
        }
        Event::MainDriftInspected {
            now,
            slot,
            batch_id,
            new_main,
            input,
        } => {
            on_main_drift_inspected(
                state,
                now,
                slot,
                batch_id,
                new_main,
                input,
                config,
                &mut effects,
            );
        }
        Event::SlotFinished {
            now,
            slot,
            batch_id,
            passed,
            transient_infra_failure,
            main_flake_only,
            main_flake_hold_secs,
            log_tail,
        } => {
            on_slot_finished(
                state,
                now,
                slot,
                batch_id,
                passed,
                transient_infra_failure,
                main_flake_only,
                main_flake_hold_secs,
                log_tail,
                config,
                &mut effects,
            );
        }
        Event::BatchLanded {
            now,
            batch_id,
            new_main_sha,
            merged_prs,
        } => {
            on_batch_landed(
                state,
                now,
                batch_id,
                new_main_sha,
                merged_prs,
                config,
                &mut effects,
            );
        }
        Event::BatchLandFailedNonFastForward {
            now,
            batch_id,
            observed_main_sha,
            ..
        } => {
            state.landing_batches.remove(&batch_id);
            state.landing_batch_shas.remove(&batch_id);
            state.landing_started_at.remove(&batch_id);
            state.policy_held_lands.remove(&batch_id);
            cancel_speculative_children(state, batch_id, &mut effects);
            handle_main_update(state, now, &observed_main_sha, config, &mut effects);
            schedule_slots(state, now, config, &mut effects);
        }
        Event::BatchAssemblyFailed {
            now,
            slot,
            batch_id,
            is_permanent,
        } => {
            if state
                .assembling
                .get(&slot)
                .is_some_and(|a| a.id == batch_id)
                && let Some(removed) = state.assembling.remove(&slot)
            {
                handle_batch_setup_failure(state, now, removed, is_permanent, &mut effects);
            }
        }
        Event::SlotStartFailed {
            now,
            slot,
            batch_id,
        } => {
            on_slot_start_failed(state, now, slot, batch_id, &mut effects);
        }
        Event::SlotRunStarted {
            now,
            slot,
            batch_id,
        } => {
            if let Some(run) = state.active_batches.get(&slot).filter(|b| b.id == batch_id) {
                for pr in &run.prs {
                    state.assembly_transient_fail_counts.remove(pr);
                }
            }
            if note_infra_healthy(state, now, &mut effects) {
                schedule_slots(state, now, config, &mut effects);
            }
        }
        Event::BatchLandErrored { now: _, batch_id } => {
            state.landing_batches.remove(&batch_id);
            state.landing_batch_shas.remove(&batch_id);
            state.landing_started_at.remove(&batch_id);
            state.policy_held_lands.remove(&batch_id);
            cancel_speculative_children(state, batch_id, &mut effects);
        }
        Event::BatchLandRejectedByRemote {
            now,
            batch_id,
            detail,
        } => {
            on_batch_land_rejected_by_remote(state, now, batch_id, detail, &mut effects);
        }
        Event::RestitchNeedsFastVerify {
            now,
            batch_id,
            new_base,
            tip_sha,
            prs,
        } => {
            on_restitch_needs_fast_verify(
                state,
                now,
                batch_id,
                new_base,
                tip_sha,
                prs,
                config,
                &mut effects,
            );
        }
        Event::PrRejectionFailed {
            pr,
            head_sha,
            reason,
        } => {
            // Only the SHA that was actually rejected (still settled at exactly that SHA) may be
            // retried. If the PR pushed a new head (or was re-enqueued, or a newer head landed)
            // meanwhile, the stale rejection is dropped instead of being pinned onto another commit.
            if state.settled_prs.get(&pr) == Some(&head_sha) {
                state.settled_prs.remove(&pr);
                state.settled_at.remove(&pr);
                state.pending_rejections.insert(pr, (head_sha, reason));
            }
        }
        Event::PrRejectionConfirmed { pr, head_sha } => {
            if state
                .pending_rejections
                .get(&pr)
                .is_some_and(|(sha, _)| *sha == head_sha)
            {
                state.pending_rejections.remove(&pr);
                state.pending_rejection_retry.remove(&pr);
            }
        }
        Event::RestitchConflicted { now, conflicts } => {
            on_restitch_conflicted(state, now, conflicts, &mut effects);
        }
        Event::LinearLandPrepared {
            batch_id,
            new_tip,
            strategy,
            prs,
        } => {
            on_linear_land_prepared(state, batch_id, new_tip, strategy, prs);
        }
        Event::LinearLandResolved { new_tip, landed } => {
            if landed {
                mark_linear_land_landed(state, &new_tip, &mut effects);
            } else {
                state
                    .pending_finalizations
                    .retain(|_, p| p.landed || p.landed_tip != new_tip);
            }
        }
        Event::PrFinalized { pr, landed_tip } => {
            if state
                .pending_finalizations
                .get(&pr)
                .is_some_and(|p| p.landed_tip == landed_tip)
            {
                state.pending_finalizations.remove(&pr);
            }
        }
        Event::PrFinalizeFailed {
            now,
            pr,
            landed_tip,
        } => {
            on_pr_finalize_failed(state, now, pr, landed_tip, &mut effects);
        }
        Event::BatchHeldByPolicy {
            now,
            batch_id,
            expected_base,
            new_tip,
            merged_prs,
        } => {
            on_batch_held_by_policy(
                state,
                now,
                batch_id,
                expected_base,
                new_tip,
                merged_prs,
                config,
                &mut effects,
            );
        }
        Event::PolicyHoldReleased { now, batch_id } => {
            on_policy_hold_released(state, now, batch_id, config, &mut effects);
        }
    }

    effects
}
