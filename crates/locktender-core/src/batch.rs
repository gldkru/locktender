//! Life of a batch in its slot: from assembled chain to CI verdict, bisection and cancellation.

use std::collections::{BTreeMap, BTreeSet};

use crate::drift::dispatch_post_drift_fast_verify;
use crate::event::Effect;
use crate::landing::{record_landing_start, record_landing_start_from_batch};
use crate::lanes::scope_backoff_key;
use crate::schedule::schedule_slots;
use crate::setup_failure::note_infra_healthy;
use crate::state::{BatchRun, PendingDriftAction, QueueState, RejectionReason};
use crate::types::{
    BatchId, CandidatePr, CommitSha, PrNumber, QueueConfig, RunProfile, SlotId, UnixSecs,
};

#[allow(clippy::too_many_arguments)]
pub(super) fn on_batch_assembled(
    state: &mut QueueState,
    now: UnixSecs,
    batch_id: BatchId,
    slot: SlotId,
    base_sha: CommitSha,
    tip_sha: CommitSha,
    included_prs: Vec<PrNumber>,
    noop_prs: Vec<PrNumber>,
    rejected_conflicts: Vec<(PrNumber, Vec<String>)>,
    profile: RunProfile,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    let Some(meta) = state.assembling.remove(&slot) else {
        return;
    };
    if meta.id != batch_id {
        state.assembling.insert(slot, meta);
        return;
    }

    if !noop_prs.is_empty() {
        let mut valid_noops = Vec::new();
        for &pr in &noop_prs {
            let matches_assembled = meta.candidate_shas.get(&pr).is_none_or(|assembled| {
                state.candidates.get(&pr).map(|c| &c.head_sha) == Some(assembled)
            });
            if matches_assembled {
                if let Some(removed) = state.candidates.remove(&pr) {
                    state.settled_prs.insert(pr, removed.head_sha);
                    state.settled_at.insert(pr, now);
                }
                state.first_seen_at.remove(&pr);
                valid_noops.push(pr);
            }
        }
        if !valid_noops.is_empty() {
            effects.push(Effect::SettleNoopPrs { prs: valid_noops });
        }
    }

    for (pr, files) in rejected_conflicts {
        let matches_assembled = meta.candidate_shas.get(&pr).is_none_or(|assembled| {
            state.candidates.get(&pr).map(|c| &c.head_sha) == Some(assembled)
        });
        if matches_assembled {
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

    // If any included PR disappeared or pushed a new `head_sha` while `AssembleBatch`
    // was running, discard this stale assembly and let `schedule_slots` re-pack fresh SHAs.
    let stale_included = included_prs.iter().any(|pr| {
        match (state.candidates.get(pr), meta.candidate_shas.get(pr)) {
            (None, _) => true,
            (Some(cur), Some(assembled)) => &cur.head_sha != assembled,
            (Some(_), None) => false,
        }
    });
    if stale_included {
        if meta.is_bisect_shard {
            state.bisect_queue.push_front(included_prs);
        }
        schedule_slots(state, now, config, effects);
        return;
    }

    // If a speculative parent exited the pipeline without landing while we were assembling,
    // do not launch onto a dead parent tip; let `schedule_slots` re-pack cleanly.
    if meta
        .speculative_parent
        .is_some_and(|pid| !is_batch_in_pipeline(state, pid))
    {
        if meta.is_bisect_shard {
            state.bisect_queue.push_front(included_prs);
        }
        schedule_slots(state, now, config, effects);
        return;
    }

    if !included_prs.is_empty() {
        for pr in &included_prs {
            state.assembly_fail_counts.remove(pr);
        }
        let ok_scope_key = scope_backoff_key(meta.scope.as_deref(), profile == RunProfile::Fast);
        state.scope_assembly_backoff_until.remove(&ok_scope_key);
        let batch_scope = meta.scope;
        let prs_for_drift = included_prs.clone();
        let tested_shas: BTreeMap<PrNumber, CommitSha> = included_prs
            .iter()
            .filter_map(|pr| {
                meta.candidate_shas
                    .get(pr)
                    .cloned()
                    .or_else(|| state.candidates.get(pr).map(|c| c.head_sha.clone()))
                    .map(|sha| (*pr, sha))
            })
            .collect();
        state.active_batches.insert(
            slot,
            BatchRun {
                id: batch_id,
                slot,
                base_sha: base_sha.clone(),
                tip_sha: tip_sha.clone(),
                prs: included_prs,
                profile,
                scope: batch_scope.clone(),
                retries_used: 0,
                started_at: now,
                is_emergency: meta.is_emergency,
                is_bisect_shard: meta.is_bisect_shard,
                is_post_drift_verify: meta.is_post_drift_verify,
                speculative_parent: meta.speculative_parent,
                completed_waiting_for_parent: false,
                pending_drift: None,
                pending_drift_main: None,
                tested_shas,
            },
        );
        effects.push(Effect::StartSlotRun {
            slot,
            batch_id,
            base_sha: base_sha.clone(),
            commit_sha: tip_sha.clone(),
            profile,
            scope: batch_scope,
            attempt: 0,
        });

        // If `main` advanced while this root batch was assembling, inspect drift immediately.
        if meta.speculative_parent.is_none()
            && let Some(cur_main) = state.main_sha.clone()
            && cur_main != base_sha
        {
            let candidates = collect_candidates(&state.candidates, &prs_for_drift);
            effects.push(Effect::InspectMainDrift {
                slot,
                batch_id,
                old_base: base_sha,
                new_main: cur_main,
                batch_tip: tip_sha,
                candidates,
                elapsed_ratio_pct: 0,
            });
        }
    }

    schedule_slots(state, now, config, effects);
}

#[allow(clippy::too_many_arguments)]
pub(super) fn on_slot_finished(
    state: &mut QueueState,
    now: UnixSecs,
    slot: SlotId,
    batch_id: BatchId,
    passed: bool,
    transient_infra_failure: bool,
    main_flake_only: bool,
    main_flake_hold_secs: u64,
    log_tail: String,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    let Some(mut finished) = state.active_batches.remove(&slot) else {
        return;
    };
    if finished.id != batch_id {
        state.active_batches.insert(slot, finished);
        return;
    }
    // The batch actually ran: its PRs' transient setup-failure evidence and parks are cleared.
    for pr in &finished.prs {
        state.assembly_transient_fail_counts.remove(pr);
        state.parked_prs.remove(pr);
    }
    note_infra_healthy(state, finished.started_at, effects);

    if passed {
        if !all_tested_shas_current(state, &finished) {
            cancel_speculative_children(state, finished.id, effects);
            schedule_slots(state, now, config, effects);
            return;
        }
        // Speculative child finished ahead of its parent batch: hold until parent finishes
        // ALL stages (including `landing_batches` and `policy_held_lands`!).
        if let Some(parent_id) = finished.speculative_parent {
            if is_batch_in_pipeline(state, parent_id) {
                finished.completed_waiting_for_parent = true;
                state.active_batches.insert(slot, finished);
                return;
            }
            // Parent left the pipeline without landing (otherwise `BatchLanded` clears `speculative_parent`).
            // Never land or restitch onto an unlanded parent tip!
            cancel_speculative_children(state, finished.id, effects);
            schedule_slots(state, now, config, effects);
            return;
        }

        let current_main = state
            .main_sha
            .clone()
            .unwrap_or_else(|| finished.base_sha.clone());

        if finished.base_sha == current_main {
            record_landing_start_from_batch(state, &finished, now);
            effects.push(Effect::LandBatch {
                batch_id: finished.id,
                expected_base: finished.base_sha,
                new_tip: finished.tip_sha,
                merged_prs: finished.prs,
            });
        } else if finished.pending_drift_main.as_ref() == Some(&current_main)
            && matches!(
                finished.pending_drift,
                Some(PendingDriftAction::RebaseAndFastVerify)
            )
        {
            // Note: intentionally applies even when `finished.is_post_drift_verify == true`
            // so a 2nd `main` drift during `FastVerify` runs `FastVerify` again on the newer `main`!
            dispatch_post_drift_fast_verify(state, now, slot, current_main, &finished, effects);
            schedule_slots(state, now, config, effects);
        } else if finished.pending_drift_main.as_ref() == Some(&current_main)
            && matches!(
                finished.pending_drift,
                Some(PendingDriftAction::RebaseAndLand)
            )
        {
            let cands = collect_candidates(&state.candidates, &finished.prs);
            if !cands.is_empty() {
                record_landing_start(state, finished.id, &cands, now);
                effects.push(Effect::RestitchAndLand {
                    batch_id: finished.id,
                    new_base: current_main,
                    candidates: cands,
                });
            } else {
                schedule_slots(state, now, config, effects);
            }
        } else {
            // `main` moved to `current_main` without an up-to-date drift classification for `current_main`.
            // Never `RestitchAndLand` uninspected trees — park as completed and run `InspectMainDrift`!
            let cands = collect_candidates(&state.candidates, &finished.prs);
            if !cands.is_empty() {
                let old_base = finished.base_sha.clone();
                let batch_tip = finished.tip_sha.clone();
                let bid = finished.id;
                finished.completed_waiting_for_parent = true;
                finished.pending_drift = None;
                finished.pending_drift_main = None;
                state.active_batches.insert(slot, finished);
                effects.push(Effect::InspectMainDrift {
                    slot,
                    batch_id: bid,
                    old_base,
                    new_main: current_main,
                    batch_tip,
                    candidates: cands,
                    elapsed_ratio_pct: 100,
                });
            } else {
                schedule_slots(state, now, config, effects);
            }
        }
        return;
    }

    // Known `main-flake` guard: when every failure in this batch is an established
    // cross-batch trunk defect/flake on `main`, NEVER bisect and NEVER reject innocent
    // branches! Keep them queued in `state.candidates` (either re-running immediately
    // when `main_flake_auto_quarantine` is active, or holding for `main_flake_hold_secs`
    // until a fix branch arrives or `main` advances).
    if main_flake_only {
        cancel_speculative_children(state, finished.id, effects);
        let target_scope = finished.scope.clone();
        let candidates_ref = &state.candidates;
        state.bisect_queue.retain(|sh| {
            let is_fast = !sh.is_empty()
                && sh.iter().all(|id| {
                    candidates_ref
                        .get(id)
                        .is_some_and(|c| c.priority.uses_fast_profile())
                });
            let sh_scope = sh
                .first()
                .and_then(|id| candidates_ref.get(id))
                .and_then(|c| c.scope.clone());
            is_fast || sh_scope != target_scope
        });
        state.main_flake_hold_until =
            (main_flake_hold_secs > 0).then(|| now.saturating_add(main_flake_hold_secs));
        schedule_slots(state, now, config, effects);
        return;
    }

    // Failed run:
    // - Retry top-level batches once to absorb flakes without shattering 6-PR batches.
    // - Skip retries on intermediate multi-PR bisection shards.
    // - On 1-PR bisection leaves, retry once UNLESS complement deduction already proved
    //   every sibling in its deterministic failure set passed cleanly!
    // - If the runner/adapter classified the failure as a transient infrastructure
    //   hiccup (`exit 75` `EX_TEMPFAIL` or configured `[runner] transient_infra_patterns`
    //   with zero test failures), grant 1 extra infrastructure retry so clean branches
    //   aren't ejected by container/network teardown hiccups.
    let infra_transient = transient_infra_failure;
    let max_retries = if infra_transient {
        config.max_flaky_retries.saturating_add(1)
    } else {
        config.max_flaky_retries
    };
    let sole_proven_culprit =
        finished.prs.len() == 1 && state.is_proven_sole_suspect(finished.prs[0]);
    let should_retry_flake = finished.retries_used < max_retries
        && (infra_transient
            || (!finished.is_post_drift_verify
                && (!finished.is_bisect_shard
                    || (finished.prs.len() == 1 && !sole_proven_culprit))));

    if should_retry_flake {
        finished.retries_used += 1;
        let attempt = finished.retries_used;
        let base = finished.base_sha.clone();
        let tip = finished.tip_sha.clone();
        let profile = finished.profile;
        let retry_scope = finished.scope.clone();
        let id = finished.id;
        state.active_batches.insert(slot, finished);
        effects.push(Effect::StartSlotRun {
            slot,
            batch_id: id,
            base_sha: base,
            commit_sha: tip,
            profile,
            scope: retry_scope,
            attempt,
        });
        return;
    }

    // Retries exhausted: record deterministic failure set for complement deduction,
    // and cancel any speculative child stacked on this failed batch.
    if !finished.is_bisect_shard && finished.prs.len() >= 2 {
        let bug_set: BTreeSet<PrNumber> = finished.prs.iter().copied().collect();
        if !state.proven_bug_sets.contains(&bug_set) {
            state.proven_bug_sets.push(bug_set);
        }
    }
    cancel_speculative_children(state, finished.id, effects);

    if finished.prs.len() == 1 {
        let guilty = finished.prs[0];
        let matches_tested = finished.tested_shas.get(&guilty).is_none_or(|tested| {
            state.candidates.get(&guilty).map(|c| &c.head_sha) == Some(tested)
        });
        if matches_tested {
            reject_pr(
                state,
                guilty,
                now,
                RejectionReason::CiFailed { log_tail },
                effects,
            );
        }
    } else if finished.prs.len() >= 2 {
        let mid = finished.prs.len() / 2;
        let left = finished.prs[..mid].to_vec();
        let right = finished.prs[mid..].to_vec();
        state.bisect_queue.push_back(left);
        state.bisect_queue.push_back(right);
    }

    schedule_slots(state, now, config, effects);
}

/// Settles open `pr` as rejected at its current `head_sha` and emits [`Effect::RejectPr`] for
/// exactly that SHA (a PR that already left the queue is not rejected).
pub(super) fn reject_pr(
    state: &mut QueueState,
    pr: PrNumber,
    now: UnixSecs,
    reason: RejectionReason,
    effects: &mut Vec<Effect>,
) {
    state.first_seen_at.remove(&pr);
    // Any bug set containing an ejected culprit is now explained; drop it so remaining siblings aren't blamed.
    state.proven_bug_sets.retain(|set| !set.contains(&pr));
    let Some(removed) = state.candidates.remove(&pr) else {
        return;
    };
    state.settled_prs.insert(pr, removed.head_sha.clone());
    state.settled_at.insert(pr, now);
    effects.push(Effect::RejectPr {
        pr,
        head_sha: removed.head_sha,
        reason,
    });
}

pub(super) fn abort_batch_and_children(
    state: &mut QueueState,
    slot: SlotId,
    effects: &mut Vec<Effect>,
) {
    if let Some(removed) = state.active_batches.remove(&slot) {
        if !removed.completed_waiting_for_parent {
            effects.push(Effect::CancelSlotRun {
                slot,
                batch_id: removed.id,
            });
        }
        if removed.is_bisect_shard {
            state.bisect_queue.push_front(removed.prs);
        }
        cancel_speculative_children(state, removed.id, effects);
    }
}

pub(super) fn cancel_speculative_children(
    state: &mut QueueState,
    parent_batch_id: BatchId,
    effects: &mut Vec<Effect>,
) {
    let child_slots: Vec<SlotId> = state
        .active_batches
        .iter()
        .filter(|(_, b)| b.speculative_parent == Some(parent_batch_id))
        .map(|(&s, _)| s)
        .collect();
    let mut cancelled_ids = Vec::new();
    for c_slot in child_slots {
        if let Some(child) = state.active_batches.remove(&c_slot) {
            cancelled_ids.push(child.id);
            if !child.completed_waiting_for_parent {
                effects.push(Effect::CancelSlotRun {
                    slot: c_slot,
                    batch_id: child.id,
                });
            }
        }
    }

    let assembling_children: Vec<SlotId> = state
        .assembling
        .iter()
        .filter(|(_, b)| b.speculative_parent == Some(parent_batch_id))
        .map(|(&s, _)| s)
        .collect();
    for c_slot in assembling_children {
        if let Some(child) = state.assembling.remove(&c_slot) {
            cancelled_ids.push(child.id);
        }
    }
    for cid in cancelled_ids {
        cancel_speculative_children(state, cid, effects);
    }
}

pub(super) fn is_batch_in_pipeline(state: &QueueState, batch_id: BatchId) -> bool {
    state.active_batches.values().any(|b| b.id == batch_id)
        || state.assembling.values().any(|b| b.id == batch_id)
        || state.landing_batches.contains_key(&batch_id)
        || state.policy_held_lands.contains_key(&batch_id)
}

pub(super) fn all_tested_shas_current(state: &QueueState, batch: &BatchRun) -> bool {
    batch.prs.iter().all(|pr| {
        let Some(cur) = state.candidates.get(pr) else {
            return false;
        };
        batch
            .tested_shas
            .get(pr)
            .is_none_or(|tested| &cur.head_sha == tested)
    })
}

pub(super) fn collect_candidates(
    map: &BTreeMap<PrNumber, CandidatePr>,
    prs: &[PrNumber],
) -> Vec<CandidatePr> {
    prs.iter().filter_map(|p| map.get(p).cloned()).collect()
}

#[cfg(test)]
mod tests;
