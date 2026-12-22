//! `main` moving under running batches: classification, inspection and post-drift verification.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::batch::{
    abort_batch_and_children, all_tested_shas_current, cancel_speculative_children,
    collect_candidates, reject_pr,
};
use crate::event::Effect;
use crate::landing::{invalidate_stale_policy_holds, record_landing_start};
use crate::schedule::schedule_slots;
use crate::setup_failure::note_infra_healthy;
use crate::state::{AssemblingBatch, BatchRun, PendingDriftAction, QueueState, RejectionReason};
use crate::types::{
    BatchId, CommitSha, MainUpdatePolicy, PrNumber, QueueConfig, RunProfile, SlotId, UnixSecs,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MainDriftInput {
    pub has_git_conflict: bool,
    pub conflicting_prs: Vec<(PrNumber, Vec<String>)>,
    pub touched_global_trigger: bool,
    pub paths_overlap: bool,
    pub main_only_touched_fast_paths: bool,
    pub elapsed_ratio_pct: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MainDriftDecision {
    /// Physical merge conflict detected via `git merge-tree`: kill CI immediately & eject culprits.
    CancelAndEjectConflicting { eject: Vec<(PrNumber, Vec<String>)> },
    /// Code paths overlap or strict mode: abort running slot and rebuild onto new `main`.
    CancelAndRebuild,
    /// Disjoint code change: keep current 20m CI alive, then run 1-2m `fast_cmd` on merged tip.
    ContinueThenFastVerify,
    /// `main` only changed docs/fast-track paths with zero conflict: keep CI alive & land onto new `main`.
    ContinueAndLand,
}

/// Evaluates `RFC 0002` Section 4 (`Smart Main Update`) when `main` advances mid-batch.
pub fn classify_main_drift(input: &MainDriftInput, policy: MainUpdatePolicy) -> MainDriftDecision {
    if input.has_git_conflict {
        return MainDriftDecision::CancelAndEjectConflicting {
            eject: input.conflicting_prs.clone(),
        };
    }

    match policy {
        MainUpdatePolicy::Strict => MainDriftDecision::CancelAndRebuild,
        MainUpdatePolicy::Smart => {
            if !input.touched_global_trigger && !input.paths_overlap {
                if input.main_only_touched_fast_paths {
                    MainDriftDecision::ContinueAndLand
                } else {
                    MainDriftDecision::ContinueThenFastVerify
                }
            } else if input.elapsed_ratio_pct >= 70 && !input.touched_global_trigger {
                MainDriftDecision::ContinueThenFastVerify
            } else {
                MainDriftDecision::CancelAndRebuild
            }
        }
        MainUpdatePolicy::FastReverify => {
            if input.elapsed_ratio_pct < 25 || input.touched_global_trigger {
                MainDriftDecision::CancelAndRebuild
            } else {
                MainDriftDecision::ContinueThenFastVerify
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn on_main_drift_inspected(
    state: &mut QueueState,
    now: UnixSecs,
    slot: SlotId,
    batch_id: BatchId,
    new_main: CommitSha,
    input: MainDriftInput,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    if state.main_sha.is_none() {
        state.main_sha = Some(new_main.clone());
    }
    let Some(current) = state.active_batches.get(&slot).cloned() else {
        return;
    };
    if current.id != batch_id {
        return;
    }
    // Ignore stale drift inspections if `main_sha` has already moved past `new_main`;
    // re-trigger drift inspection against the latest `main_sha` so completed batches never stall.
    if let Some(latest_main) = state.main_sha.clone()
        && latest_main != new_main
    {
        if current.speculative_parent.is_none() && current.base_sha != latest_main {
            let candidates = collect_candidates(&state.candidates, &current.prs);
            let pct = if current.completed_waiting_for_parent {
                100
            } else {
                now.saturating_sub(current.started_at)
                    .saturating_mul(100)
                    .checked_div(config.expected_full_run_secs)
                    .map_or(50, |v| v.min(100) as u8)
            };
            effects.push(Effect::InspectMainDrift {
                slot,
                batch_id: current.id,
                old_base: current.base_sha,
                new_main: latest_main,
                batch_tip: current.tip_sha,
                candidates,
                elapsed_ratio_pct: pct,
            });
        }
        return;
    }

    match classify_main_drift(&input, config.main_update_policy) {
        MainDriftDecision::CancelAndEjectConflicting { eject } => {
            abort_batch_and_children(state, slot, effects);
            for (pr, files) in eject {
                let matches_tested = current.tested_shas.get(&pr).is_none_or(|tested| {
                    state.candidates.get(&pr).map(|c| &c.head_sha) == Some(tested)
                });
                if matches_tested {
                    reject_pr(
                        state,
                        pr,
                        now,
                        RejectionReason::MergeConflict {
                            conflicting_files: files,
                        },
                        effects,
                    );
                }
            }
            schedule_slots(state, now, config, effects);
        }
        MainDriftDecision::CancelAndRebuild => {
            abort_batch_and_children(state, slot, effects);
            schedule_slots(state, now, config, effects);
        }
        MainDriftDecision::ContinueThenFastVerify => {
            // If this batch ALREADY finished its test run (e.g. speculative child or drift before finish),
            // launch the 1-min FastVerify immediately instead of waiting for a non-existent process exit!
            if current.completed_waiting_for_parent {
                state.active_batches.remove(&slot);
                dispatch_post_drift_fast_verify(state, now, slot, new_main, &current, effects);
                schedule_slots(state, now, config, effects);
            } else if let Some(b) = state.active_batches.get_mut(&slot) {
                b.pending_drift = Some(PendingDriftAction::RebaseAndFastVerify);
                b.pending_drift_main = Some(new_main);
            }
        }
        MainDriftDecision::ContinueAndLand => {
            if current.completed_waiting_for_parent {
                state.active_batches.remove(&slot);
                if all_tested_shas_current(state, &current) {
                    let cands = collect_candidates(&state.candidates, &current.prs);
                    if !cands.is_empty() {
                        record_landing_start(state, current.id, &cands, now);
                        effects.push(Effect::RestitchAndLand {
                            batch_id: current.id,
                            new_base: new_main,
                            candidates: cands,
                        });
                    }
                } else {
                    cancel_speculative_children(state, current.id, effects);
                }
                schedule_slots(state, now, config, effects);
            } else if let Some(b) = state.active_batches.get_mut(&slot) {
                b.pending_drift = Some(PendingDriftAction::RebaseAndLand);
                b.pending_drift_main = Some(new_main);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn on_restitch_needs_fast_verify(
    state: &mut QueueState,
    now: UnixSecs,
    batch_id: BatchId,
    new_base: CommitSha,
    tip_sha: CommitSha,
    prs: Vec<PrNumber>,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    let saved_shas = state
        .landing_batch_shas
        .remove(&batch_id)
        .unwrap_or_default();
    state.landing_batches.remove(&batch_id);
    state.landing_started_at.remove(&batch_id);
    state.policy_held_lands.remove(&batch_id);
    cancel_speculative_children(state, batch_id, effects);

    let still_current = !prs.is_empty()
        && prs.iter().all(|pr| {
            state
                .candidates
                .get(pr)
                .is_some_and(|c| saved_shas.get(pr).is_none_or(|s| s == &c.head_sha))
        });
    let free_slot = config
        .fast_slot
        .filter(|&s| !state.is_slot_busy(s))
        .or_else(|| {
            config
                .batch_slots
                .iter()
                .copied()
                .find(|&s| !state.is_slot_busy(s))
        });
    if still_current && let Some(slot) = free_slot {
        state.next_batch_id += 1;
        let verify_id = state.next_batch_id;
        let batch_scope = prs
            .first()
            .and_then(|pr| state.candidates.get(pr))
            .and_then(|c| c.scope.clone());
        let tested_shas: BTreeMap<PrNumber, CommitSha> = prs
            .iter()
            .filter_map(|pr| state.candidates.get(pr).map(|c| (*pr, c.head_sha.clone())))
            .collect();
        state.active_batches.insert(
            slot,
            BatchRun {
                id: verify_id,
                slot,
                base_sha: new_base.clone(),
                tip_sha: tip_sha.clone(),
                prs,
                profile: RunProfile::Fast,
                scope: batch_scope.clone(),
                retries_used: 0,
                started_at: now,
                is_emergency: false,
                is_bisect_shard: false,
                is_post_drift_verify: true,
                speculative_parent: None,
                completed_waiting_for_parent: false,
                pending_drift: None,
                pending_drift_main: None,
                tested_shas,
            },
        );
        effects.push(Effect::StartSlotRun {
            slot,
            batch_id: verify_id,
            base_sha: new_base,
            commit_sha: tip_sha,
            profile: RunProfile::Fast,
            scope: batch_scope,
            attempt: 0,
        });
    } else {
        schedule_slots(state, now, config, effects);
    }
}

pub(super) fn dispatch_post_drift_fast_verify(
    state: &mut QueueState,
    now: UnixSecs,
    slot: SlotId,
    new_main: CommitSha,
    finished: &BatchRun,
    effects: &mut Vec<Effect>,
) {
    if !all_tested_shas_current(state, finished) {
        cancel_speculative_children(state, finished.id, effects);
        return;
    }
    let cands = collect_candidates(&state.candidates, &finished.prs);
    if !cands.is_empty() {
        let max_prs = cands.len();
        state.next_batch_id += 1;
        let verify_id = state.next_batch_id;

        // Re-point any speculative child stacked on `finished.id` to `verify_id` so the child
        // waits for `verify_id` to land instead of racing ahead with a NonFastForward rejection!
        for child in state.active_batches.values_mut() {
            if child.speculative_parent == Some(finished.id) {
                child.speculative_parent = Some(verify_id);
            }
        }
        for child in state.assembling.values_mut() {
            if child.speculative_parent == Some(finished.id) {
                child.speculative_parent = Some(verify_id);
            }
        }

        let candidate_shas = cands
            .iter()
            .map(|c| (c.number, c.head_sha.clone()))
            .collect();
        state.assembling.insert(
            slot,
            AssemblingBatch {
                id: verify_id,
                slot,
                prs: finished.prs.clone(),
                candidate_shas,
                scope: finished.scope.clone(),
                is_emergency: finished.is_emergency,
                is_bisect_shard: finished.is_bisect_shard,
                is_post_drift_verify: true,
                speculative_parent: None,
                assembled_at: now,
            },
        );
        effects.push(Effect::AssembleBatch {
            batch_id: verify_id,
            slot,
            base_sha: new_main,
            candidates: cands,
            max_prs,
            profile: RunProfile::Fast,
        });
    }
}

pub(super) fn handle_main_update(
    state: &mut QueueState,
    now: UnixSecs,
    new_main: &CommitSha,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    let changed = state.main_sha.as_ref() != Some(new_main);
    state.main_sha = Some(new_main.clone());
    invalidate_stale_policy_holds(state, new_main, effects);
    if !changed {
        return;
    }
    state.main_flake_hold_until = None;
    state.scope_land_backoff_until.clear();
    state.scope_land_backoff_strikes.clear();
    state.scope_assembly_backoff_until.clear();
    // An externally advanced `main` (new rules/config may have landed with it) restarts
    // content-attribution evidence from scratch.
    state.remote_reject_counts.clear();
    state.remote_reject_at.clear();
    state.remote_accept_evidence.clear();
    note_infra_healthy(state, now, effects);
    inspect_drifted_batches(state, now, new_main, config, effects);
}

pub(super) fn inspect_drifted_batches(
    state: &mut QueueState,
    now: UnixSecs,
    new_main: &CommitSha,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    let active_snapshot: Vec<BatchRun> = state.active_batches.values().cloned().collect();
    for batch in active_snapshot {
        if batch.base_sha == *new_main {
            if let Some(b) = state.active_batches.get_mut(&batch.slot) {
                b.speculative_parent = None;
            }
            continue;
        }
        if batch.speculative_parent.is_some() {
            continue;
        }
        let elapsed = now.saturating_sub(batch.started_at);
        let pct = elapsed
            .saturating_mul(100)
            .checked_div(config.expected_full_run_secs)
            .map_or(50, |v| v.min(100) as u8);
        let candidates = collect_candidates(&state.candidates, &batch.prs);
        effects.push(Effect::InspectMainDrift {
            slot: batch.slot,
            batch_id: batch.id,
            old_base: batch.base_sha,
            new_main: new_main.clone(),
            batch_tip: batch.tip_sha,
            candidates,
            elapsed_ratio_pct: pct,
        });
    }
}

#[cfg(test)]
mod tests;
