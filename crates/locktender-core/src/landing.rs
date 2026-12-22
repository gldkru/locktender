//! Landing bookkeeping: landed batches, `pre_land` policy holds and pending forge finalizations.

use crate::batch::{all_tested_shas_current, cancel_speculative_children, reject_pr};
use crate::drift::inspect_drifted_batches;
use crate::event::Effect;
use crate::lanes::{exp_backoff_secs, scope_backoff_key};
use crate::remote_reject::REMOTE_CONTENT_REJECT_THRESHOLD;
use crate::schedule::schedule_slots;
use crate::setup_failure::note_infra_healthy;
use crate::state::{BatchRun, PendingFinalization, PolicyHeldLand, QueueState, RejectionReason};
use crate::types::{
    BatchId, CandidatePr, CommitSha, MergeStrategy, PrNumber, QueueConfig, SlotId, UnixSecs,
};

const FINALIZE_RETRY_BASE_SECS: u64 = 30;
const FINALIZE_RETRY_MAX_SECS: u64 = 10 * 60;
/// Failed attempts to close a landed PR (about 16 hours of backoff) before giving up on it.
const MAX_FINALIZE_ATTEMPTS: u32 = 100;

pub(super) fn on_batch_landed(
    state: &mut QueueState,
    now: UnixSecs,
    batch_id: BatchId,
    new_main_sha: CommitSha,
    merged_prs: Vec<PrNumber>,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    state.landing_batches.remove(&batch_id);
    state.landing_started_at.remove(&batch_id);
    let held_shas = state
        .policy_held_lands
        .remove(&batch_id)
        .map(|h| h.merged_shas);
    let landed_shas = state
        .landing_batch_shas
        .remove(&batch_id)
        .or(held_shas)
        .unwrap_or_default();
    let landed_cands: Vec<&CandidatePr> = merged_prs
        .iter()
        .filter_map(|pr| state.candidates.get(pr))
        .collect();
    let landed_lane = landed_cands.first().map(|first| {
        scope_backoff_key(
            first.scope.as_deref(),
            landed_cands.iter().all(|c| c.priority.uses_fast_profile()),
        )
    });

    for pr in &merged_prs {
        let actual_landed_sha = landed_shas
            .get(pr)
            .cloned()
            .or_else(|| state.candidates.get(pr).map(|c| c.head_sha.clone()));
        let head_unchanged =
            state.candidates.get(pr).map(|c| &c.head_sha) == actual_landed_sha.as_ref();

        if head_unchanged {
            state.candidates.remove(pr);
            state.first_seen_at.remove(pr);
            for set in &mut state.proven_bug_sets {
                set.remove(pr);
            }
        }
        if let Some(sha) = actual_landed_sha {
            state.settled_prs.insert(*pr, sha);
            state.settled_at.insert(*pr, now);
        }
    }
    mark_linear_land_landed(state, &new_main_sha, effects);
    // Our own landing proves the remote accepts pushes again, so this lane's Policy backoff
    // and strikes reset, and content backoffs lift everywhere (the solo re-verify may now
    // gather its evidence). Another lane's Policy backoff survives: a refusal that keeps
    // hitting only that lane while others land is not repo-wide, and lifting it on every
    // foreign landing would let it (even a `P0`) re-run CI and re-push at that rate.
    // Content-attributable refusal counts of *other* PRs survive on purpose:
    // innocent bisect halves landing would otherwise reset a culprit's count forever.
    for pr in &merged_prs {
        state.remote_reject_counts.remove(pr);
        state.remote_reject_at.remove(pr);
        state.remote_accept_evidence.remove(pr);
    }
    // ...but this push is positive evidence that the remote accepts pushes without them, so
    // PRs held for an unattributed refusal retry now (and are rejected if refused again).
    for (pr, accepted) in &mut state.remote_accept_evidence {
        *accepted = true;
        if state
            .remote_reject_counts
            .get(pr)
            .is_some_and(|(_, n)| *n >= REMOTE_CONTENT_REJECT_THRESHOLD)
            && let Some(park) = state.parked_prs.get_mut(pr)
        {
            // Ends the hold but keeps its solo identity: it retries as a solo shard.
            park.until = park.until.min(now);
        }
    }
    note_infra_healthy(state, now, effects);
    state.proven_bug_sets.retain(|s| !s.is_empty());
    state.main_sha = Some(new_main_sha.clone());
    state.main_flake_hold_until = None;
    if let Some(lane) = &landed_lane {
        state.scope_land_backoff_strikes.remove(lane);
    }
    let strikes = &state.scope_land_backoff_strikes;
    state
        .scope_land_backoff_until
        .retain(|lane, _| strikes.contains_key(lane));
    state.scope_assembly_backoff_until.clear();
    invalidate_stale_policy_holds(state, &new_main_sha, effects);

    // Clear `speculative_parent` on any child still in `assembling` stacked on `batch_id`.
    for asm in state.assembling.values_mut() {
        if asm.speculative_parent == Some(batch_id) {
            asm.speculative_parent = None;
        }
    }

    // Promote any speculative child stacked on `batch_id` (or `new_main_sha`).
    let child_slots: Vec<SlotId> = state
        .active_batches
        .iter()
        .filter(|(_, b)| b.speculative_parent == Some(batch_id) || b.base_sha == new_main_sha)
        .map(|(&s, _)| s)
        .collect();

    for c_slot in child_slots {
        let exact_base_ready = state
            .active_batches
            .get_mut(&c_slot)
            .map(|child| {
                child.speculative_parent = None;
                child.completed_waiting_for_parent && child.base_sha == new_main_sha
            })
            .unwrap_or(false);

        if exact_base_ready && let Some(done_child) = state.active_batches.remove(&c_slot) {
            if all_tested_shas_current(state, &done_child) {
                record_landing_start_from_batch(state, &done_child, now);
                effects.push(Effect::LandBatch {
                    batch_id: done_child.id,
                    expected_base: done_child.base_sha,
                    new_tip: done_child.tip_sha,
                    merged_prs: done_child.prs,
                });
            } else {
                cancel_speculative_children(state, done_child.id, effects);
            }
        }
    }

    // Force drift inspection across all remaining active batches whose base != new_main_sha
    // (including a completed speculative child whose parent restitched onto a FastTrack/P0 commit!).
    inspect_drifted_batches(state, now, &new_main_sha, config, effects);
    schedule_slots(state, now, config, effects);
}

pub(super) fn on_restitch_conflicted(
    state: &mut QueueState,
    now: UnixSecs,
    conflicts: Vec<(PrNumber, CommitSha, Vec<String>)>,
    effects: &mut Vec<Effect>,
) {
    for (pr, head_sha, conflicting_files) in conflicts {
        if state
            .candidates
            .get(&pr)
            .is_some_and(|c| c.head_sha == head_sha)
        {
            reject_pr(
                state,
                pr,
                now,
                RejectionReason::MergeConflict { conflicting_files },
                effects,
            );
        }
    }
}

pub(super) fn on_linear_land_prepared(
    state: &mut QueueState,
    batch_id: BatchId,
    new_tip: CommitSha,
    strategy: MergeStrategy,
    prs: Vec<PrNumber>,
) {
    let shas = state.landing_batch_shas.get(&batch_id);
    for pr in prs {
        let head_sha = shas
            .and_then(|m| m.get(&pr))
            .or_else(|| state.candidates.get(&pr).map(|c| &c.head_sha));
        let Some(head_sha) = head_sha.cloned() else {
            continue;
        };
        state.pending_finalizations.insert(
            pr,
            PendingFinalization {
                head_sha,
                landed_tip: new_tip.clone(),
                strategy,
                landed: false,
                next_retry_at: 0,
                attempts: 0,
            },
        );
    }
}

pub(super) fn on_pr_finalize_failed(
    state: &mut QueueState,
    now: UnixSecs,
    pr: PrNumber,
    landed_tip: CommitSha,
    effects: &mut Vec<Effect>,
) {
    if let Some(pending) = state
        .pending_finalizations
        .get_mut(&pr)
        .filter(|p| p.landed_tip == landed_tip)
    {
        pending.attempts += 1;
        pending.next_retry_at = now.saturating_add(exp_backoff_secs(
            FINALIZE_RETRY_BASE_SECS,
            pending.attempts,
            FINALIZE_RETRY_MAX_SECS,
        ));
        if pending.attempts >= MAX_FINALIZE_ATTEMPTS {
            state.pending_finalizations.remove(&pr);
            effects.push(Effect::Audit {
                kind: "pr_finalize_abandoned".into(),
                prs: vec![pr],
                detail: format!(
                    "landed as {} but the forge refused to close it {MAX_FINALIZE_ATTEMPTS} times; close it by hand",
                    landed_tip.as_str()
                ),
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn on_batch_held_by_policy(
    state: &mut QueueState,
    now: UnixSecs,
    batch_id: BatchId,
    expected_base: CommitSha,
    new_tip: CommitSha,
    merged_prs: Vec<PrNumber>,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    state.landing_batches.remove(&batch_id);
    state.landing_started_at.remove(&batch_id);
    let merged_shas = state
        .landing_batch_shas
        .remove(&batch_id)
        .unwrap_or_else(|| {
            merged_prs
                .iter()
                .filter_map(|pr| state.candidates.get(pr).map(|c| (*pr, c.head_sha.clone())))
                .collect()
        });
    if state.main_sha.as_ref() == Some(&expected_base) {
        state.policy_held_lands.insert(
            batch_id,
            PolicyHeldLand {
                batch_id,
                expected_base,
                new_tip,
                merged_prs,
                merged_shas,
                held_since: now,
            },
        );
    } else {
        cancel_speculative_children(state, batch_id, effects);
        schedule_slots(state, now, config, effects);
    }
}

pub(super) fn on_policy_hold_released(
    state: &mut QueueState,
    now: UnixSecs,
    batch_id: BatchId,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    if let Some(held) = state.policy_held_lands.remove(&batch_id) {
        let all_candidates_intact = held.merged_prs.iter().all(|pr| {
            match (state.candidates.get(pr), held.merged_shas.get(pr)) {
                (Some(cur), Some(expected)) => &cur.head_sha == expected,
                (Some(_), None) => true,
                (None, _) => false,
            }
        });
        if state.main_sha.as_ref() == Some(&held.expected_base) && all_candidates_intact {
            state
                .landing_batches
                .insert(held.batch_id, held.merged_prs.clone());
            state
                .landing_batch_shas
                .insert(held.batch_id, held.merged_shas);
            state.landing_started_at.insert(held.batch_id, now);
            effects.push(Effect::LandBatch {
                batch_id: held.batch_id,
                expected_base: held.expected_base,
                new_tip: held.new_tip,
                merged_prs: held.merged_prs,
            });
        } else {
            cancel_speculative_children(state, held.batch_id, effects);
            schedule_slots(state, now, config, effects);
        }
    }
}

/// The push of `landed_tip` is proven: its PRs may now be closed on the forge.
pub(super) fn mark_linear_land_landed(
    state: &mut QueueState,
    landed_tip: &CommitSha,
    effects: &mut Vec<Effect>,
) {
    for (&pr, pending) in &mut state.pending_finalizations {
        if !pending.landed && pending.landed_tip == *landed_tip {
            pending.landed = true;
            effects.push(Effect::FinalizeLandedPr {
                pr,
                landed_tip: pending.landed_tip.clone(),
                strategy: pending.strategy,
            });
        }
    }
}

/// Retries closing landed PRs whose backoff elapsed. Not limited to PRs still listed as queued:
/// a half-finished close may already have removed the queue label.
pub(super) fn emit_due_finalizations(state: &QueueState, now: UnixSecs, effects: &mut Vec<Effect>) {
    for (&pr, pending) in &state.pending_finalizations {
        if pending.landed && now >= pending.next_retry_at {
            effects.push(Effect::FinalizeLandedPr {
                pr,
                landed_tip: pending.landed_tip.clone(),
                strategy: pending.strategy,
            });
        }
    }
}

pub(super) fn record_landing_start(
    state: &mut QueueState,
    batch_id: BatchId,
    candidates: &[CandidatePr],
    now: UnixSecs,
) {
    state
        .landing_batches
        .insert(batch_id, candidates.iter().map(|c| c.number).collect());
    state.landing_batch_shas.insert(
        batch_id,
        candidates
            .iter()
            .map(|c| (c.number, c.head_sha.clone()))
            .collect(),
    );
    state.landing_started_at.insert(batch_id, now);
}

pub(super) fn record_landing_start_from_batch(
    state: &mut QueueState,
    batch: &BatchRun,
    now: UnixSecs,
) {
    state.landing_batches.insert(batch.id, batch.prs.clone());
    let shas = batch
        .prs
        .iter()
        .filter_map(|pr| {
            batch
                .tested_shas
                .get(pr)
                .cloned()
                .or_else(|| state.candidates.get(pr).map(|c| c.head_sha.clone()))
                .map(|sha| (*pr, sha))
        })
        .collect();
    state.landing_batch_shas.insert(batch.id, shas);
    state.landing_started_at.insert(batch.id, now);
}

pub(super) fn invalidate_stale_policy_holds(
    state: &mut QueueState,
    current_main: &CommitSha,
    effects: &mut Vec<Effect>,
) {
    let stale_ids: Vec<BatchId> = state
        .policy_held_lands
        .iter()
        .filter(|(_, h)| &h.expected_base != current_main)
        .map(|(&id, _)| id)
        .collect();
    for bid in stale_ids {
        state.policy_held_lands.remove(&bid);
        state.landing_batches.remove(&bid);
        state.landing_batch_shas.remove(&bid);
        state.landing_started_at.remove(&bid);
        cancel_speculative_children(state, bid, effects);
    }
}

#[cfg(test)]
mod tests;
