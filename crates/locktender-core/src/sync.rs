//! Periodic reconciliation: open candidates from the forge and transitions whose callback was lost.

use std::collections::{BTreeMap, BTreeSet};

use crate::batch::{
    abort_batch_and_children, all_tested_shas_current, cancel_speculative_children,
    collect_candidates, is_batch_in_pipeline,
};
use crate::event::Effect;
use crate::landing::record_landing_start_from_batch;
use crate::lanes::exp_backoff_secs;
use crate::setup_failure::handle_batch_setup_failure;
use crate::state::QueueState;
use crate::types::{BatchId, CandidatePr, PrNumber, SlotId, UnixSecs};

/// Watchdog threshold (seconds) after which an unanswered `assembling` or `landing_batches`
/// transition is rolled back on the next `SyncCandidates` tick so a missed callback never wedges PRs.
const WEDGED_TRANSITION_TIMEOUT_SECS: u64 = 600;
const REJECT_RETRY_BASE_SECS: u64 = 30;
const REJECT_RETRY_MAX_SECS: u64 = 10 * 60;

pub(super) fn reap_wedged_transitions(
    state: &mut QueueState,
    now: UnixSecs,
    effects: &mut Vec<Effect>,
) {
    // Entries persisted before timestamps existed (`0` / missing) start their watchdog clock at the
    // first observation so they are eventually reaped instead of being skipped forever.
    for asm in state.assembling.values_mut() {
        if asm.assembled_at == 0 {
            asm.assembled_at = now;
        }
    }
    for &bid in state.landing_batches.keys() {
        let started = state.landing_started_at.entry(bid).or_insert(now);
        if *started == 0 {
            *started = now;
        }
    }

    let stale_assembling: Vec<SlotId> = state
        .assembling
        .iter()
        .filter(|(_, a)| now.saturating_sub(a.assembled_at) >= WEDGED_TRANSITION_TIMEOUT_SECS)
        .map(|(&slot, _)| slot)
        .collect();
    for slot in stale_assembling {
        if let Some(removed) = state.assembling.remove(&slot) {
            // A hung assembly is an unattributed transient failure: count it so a PR that wedges
            // `locktender-git` every time is split out and parked instead of blocking its scope forever.
            handle_batch_setup_failure(state, now, removed, false, effects);
        }
    }

    let stale_landings: Vec<BatchId> = state
        .landing_started_at
        .iter()
        .filter(|(_, started)| now.saturating_sub(**started) >= WEDGED_TRANSITION_TIMEOUT_SECS)
        .map(|(&bid, _)| bid)
        .collect();
    for bid in stale_landings {
        state.landing_started_at.remove(&bid);
        state.landing_batches.remove(&bid);
        state.landing_batch_shas.remove(&bid);
        cancel_speculative_children(state, bid, effects);
    }

    // Speculative children whose parent left the pipeline without landing (e.g. all of the
    // parent's PRs closed while it was landing, or its callback was lost) can never land.
    let orphaned_parents: BTreeSet<BatchId> = state
        .active_batches
        .values()
        .filter_map(|b| b.speculative_parent)
        .chain(
            state
                .assembling
                .values()
                .filter_map(|a| a.speculative_parent),
        )
        .filter(|&parent| !is_batch_in_pipeline(state, parent))
        .collect();
    for parent in orphaned_parents {
        cancel_speculative_children(state, parent, effects);
    }

    // A completed root batch waits only for `MainDriftInspected`; if that callback is lost (daemon
    // restart), re-issue the inspection against the current `main` (or land / drop it when `main`
    // is back at its base) instead of holding the slot forever.
    let awaiting_drift: Vec<(SlotId, BatchId)> = state
        .active_batches
        .iter()
        .filter(|(_, b)| b.completed_waiting_for_parent && b.speculative_parent.is_none())
        .map(|(&slot, b)| (slot, b.id))
        .collect();
    state
        .drift_inspect_since
        .retain(|bid, _| awaiting_drift.iter().any(|(_, id)| id == bid));
    for (slot, bid) in awaiting_drift {
        let since = *state.drift_inspect_since.entry(bid).or_insert(now);
        if now.saturating_sub(since) < WEDGED_TRANSITION_TIMEOUT_SECS {
            continue;
        }
        state.drift_inspect_since.insert(bid, now);
        let Some(batch) = state.active_batches.get(&slot) else {
            continue;
        };
        match state.main_sha.clone() {
            Some(main) if main != batch.base_sha => {
                effects.push(Effect::InspectMainDrift {
                    slot,
                    batch_id: bid,
                    old_base: batch.base_sha.clone(),
                    new_main: main,
                    batch_tip: batch.tip_sha.clone(),
                    candidates: collect_candidates(&state.candidates, &batch.prs),
                    elapsed_ratio_pct: 100,
                });
            }
            _ => {
                let Some(done) = state.active_batches.remove(&slot) else {
                    continue;
                };
                state.drift_inspect_since.remove(&bid);
                if state.main_sha.as_ref() == Some(&done.base_sha)
                    && all_tested_shas_current(state, &done)
                {
                    record_landing_start_from_batch(state, &done, now);
                    effects.push(Effect::LandBatch {
                        batch_id: done.id,
                        expected_base: done.base_sha,
                        new_tip: done.tip_sha,
                        merged_prs: done.prs,
                    });
                } else {
                    if done.is_bisect_shard {
                        state.bisect_queue.push_front(done.prs);
                    }
                    cancel_speculative_children(state, done.id, effects);
                }
            }
        }
    }
}

pub(super) fn sync_open_candidates(
    state: &mut QueueState,
    now: UnixSecs,
    open_candidates: Vec<CandidatePr>,
    effects: &mut Vec<Effect>,
) {
    let raw_open_ids: BTreeSet<PrNumber> = open_candidates.iter().map(|p| p.number).collect();
    state
        .first_seen_at
        .retain(|num, _| raw_open_ids.contains(num));
    state
        .settled_prs
        .retain(|num, _| raw_open_ids.contains(num));
    state.settled_at.retain(|num, _| raw_open_ids.contains(num));
    state
        .assembly_fail_counts
        .retain(|num, _| raw_open_ids.contains(num));
    state
        .assembly_transient_fail_counts
        .retain(|num, _| raw_open_ids.contains(num));
    state.parked_prs.retain(|num, _| raw_open_ids.contains(num));
    state
        .remote_reject_counts
        .retain(|num, _| raw_open_ids.contains(num));
    state
        .remote_reject_at
        .retain(|num, _| raw_open_ids.contains(num));
    state
        .remote_accept_evidence
        .retain(|num, _| raw_open_ids.contains(num));
    state
        .pending_rejections
        .retain(|num, _| raw_open_ids.contains(num));
    let pending_ref = &state.pending_rejections;
    state
        .pending_rejection_retry
        .retain(|num, _| pending_ref.contains_key(num));

    let mut incoming_by_num = BTreeMap::new();
    for mut pr in open_candidates {
        if let Some((rej_sha, rej_reason)) = state.pending_rejections.get(&pr.number).cloned() {
            if rej_sha == pr.head_sha {
                // Retry the failed `Forge::reject_pr` call (exponential backoff, capped) without
                // re-scheduling CI on the rejected SHA.
                state.settled_prs.insert(pr.number, rej_sha.clone());
                state.settled_at.insert(pr.number, now);
                let (next_at, attempts) = state
                    .pending_rejection_retry
                    .get(&pr.number)
                    .copied()
                    .unwrap_or((0, 0));
                if now >= next_at {
                    let attempts = attempts.saturating_add(1);
                    let delay =
                        exp_backoff_secs(REJECT_RETRY_BASE_SECS, attempts, REJECT_RETRY_MAX_SECS);
                    state
                        .pending_rejection_retry
                        .insert(pr.number, (now.saturating_add(delay), attempts));
                    effects.push(Effect::RejectPr {
                        pr: pr.number,
                        head_sha: rej_sha,
                        reason: rej_reason,
                    });
                }
                continue;
            }
            // Author pushed a fresh commit -> clear pending rejection and let the new SHA enter the queue.
            state.pending_rejections.remove(&pr.number);
            state.pending_rejection_retry.remove(&pr.number);
        }
        if let Some(pending) = state.pending_finalizations.get(&pr.number)
            && pending.landed
        {
            if pending.head_sha == pr.head_sha {
                // Already in the target branch, only its close is outstanding.
                continue;
            }
            // New work was pushed after the landing: the PR must stay open.
            state.pending_finalizations.remove(&pr.number);
        }
        if let Some(settled_sha) = state.settled_prs.get(&pr.number) {
            let settled_ts = state.settled_at.get(&pr.number).copied().unwrap_or(0);
            if *settled_sha == pr.head_sha && pr.enqueued_at <= settled_ts {
                continue;
            }
            state.settled_prs.remove(&pr.number);
            state.settled_at.remove(&pr.number);
        }
        let first_ts = *state.first_seen_at.entry(pr.number).or_insert_with(|| {
            if pr.enqueued_at > 0 {
                pr.enqueued_at
            } else {
                now
            }
        });
        pr.enqueued_at = first_ts;
        incoming_by_num.insert(pr.number, pr);
    }

    let mut saw_new_or_updated_candidate = false;
    for (&pr_num, new_cand) in &incoming_by_num {
        match state.candidates.get(&pr_num) {
            None => {
                saw_new_or_updated_candidate = true;
            }
            Some(old_cand) if old_cand.head_sha != new_cand.head_sha => {
                saw_new_or_updated_candidate = true;
                state.proven_bug_sets.retain(|set| !set.contains(&pr_num));
                state.assembly_fail_counts.remove(&pr_num);
                state.assembly_transient_fail_counts.remove(&pr_num);
                state.parked_prs.remove(&pr_num);
                state.remote_reject_counts.remove(&pr_num);
                state.remote_reject_at.remove(&pr_num);
                state.remote_accept_evidence.remove(&pr_num);
            }
            _ => {}
        }
    }
    if saw_new_or_updated_candidate {
        state.main_flake_hold_until = None;
    }

    let slots_to_abort: Vec<SlotId> = state
        .active_batches
        .iter()
        .filter(|(_, batch)| {
            batch.prs.iter().any(|pr_num| {
                match (state.candidates.get(pr_num), incoming_by_num.get(pr_num)) {
                    (Some(old), Some(new)) => old.head_sha != new.head_sha,
                    (_, None) => true,
                    _ => false,
                }
            })
        })
        .map(|(&slot, _)| slot)
        .collect();

    for slot in slots_to_abort {
        abort_batch_and_children(state, slot, effects);
    }

    // Also abort any `assembling` batch whose candidate disappeared or pushed a new `head_sha`!
    let assembling_to_abort: Vec<SlotId> = state
        .assembling
        .iter()
        .filter(|(_, asm)| {
            asm.prs.iter().any(|pr_num| {
                match (state.candidates.get(pr_num), incoming_by_num.get(pr_num)) {
                    (Some(old), Some(new)) => old.head_sha != new.head_sha,
                    (_, None) => true,
                    _ => false,
                }
            })
        })
        .map(|(&slot, _)| slot)
        .collect();
    for slot in assembling_to_abort {
        if let Some(removed) = state.assembling.remove(&slot) {
            if removed.is_bisect_shard {
                state.bisect_queue.push_front(removed.prs);
            }
            cancel_speculative_children(state, removed.id, effects);
        }
    }

    // Invalidate any `policy_held_lands` whose constituent PR disappeared or pushed a new `head_sha`!
    let mutated_policy_holds: Vec<BatchId> = state
        .policy_held_lands
        .iter()
        .filter(|(_, held)| {
            held.merged_prs.iter().any(|pr_num| {
                match (state.candidates.get(pr_num), incoming_by_num.get(pr_num)) {
                    (Some(old), Some(new)) => old.head_sha != new.head_sha,
                    _ => true,
                }
            })
        })
        .map(|(&bid, _)| bid)
        .collect();
    for bid in mutated_policy_holds {
        state.policy_held_lands.remove(&bid);
        cancel_speculative_children(state, bid, effects);
    }

    for shard in &mut state.bisect_queue {
        shard.retain(|p| incoming_by_num.contains_key(p));
    }
    state.bisect_queue.retain(|s| !s.is_empty());
    for set in &mut state.proven_bug_sets {
        set.retain(|p| incoming_by_num.contains_key(p));
    }
    state.proven_bug_sets.retain(|s| !s.is_empty());
    for prs in state.landing_batches.values_mut() {
        prs.retain(|p| incoming_by_num.contains_key(p));
    }
    let closed_landings: Vec<BatchId> = state
        .landing_batches
        .iter()
        .filter(|(_, prs)| prs.is_empty())
        .map(|(&bid, _)| bid)
        .collect();
    for bid in closed_landings {
        state.landing_batches.remove(&bid);
        cancel_speculative_children(state, bid, effects);
    }
    state
        .landing_started_at
        .retain(|bid, _| state.landing_batches.contains_key(bid));
    state
        .landing_batch_shas
        .retain(|bid, _| state.landing_batches.contains_key(bid));

    state.candidates = incoming_by_num;
}

#[cfg(test)]
mod tests;
