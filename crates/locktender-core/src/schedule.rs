//! Slot scheduling: emergency, fast-track, bisect, root and speculative batches, and pool packing.

use crate::batch::{abort_batch_and_children, collect_candidates};
use crate::event::Effect;
use crate::lanes::{
    any_scoped_batch_in_flight, land_backed_off, scope_has_bisect_shards, scope_is_backed_off,
    scope_is_in_flight, shard_is_fast,
};
use crate::setup_failure::{
    infra_outage_holds, release_exhausted_outage_bench, requeue_unparked_solo_shards,
};
use crate::state::{AssemblingBatch, BatchRun, QueueState};
use crate::types::{
    BatchId, CandidatePr, CommitSha, Priority, QueueConfig, RunProfile, SlotId, UnixSecs,
};

pub(super) fn schedule_slots(
    state: &mut QueueState,
    now: UnixSecs,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    let Some(main_sha) = state.main_sha.clone() else {
        return;
    };
    release_exhausted_outage_bench(state, now);
    requeue_unparked_solo_shards(state, now);

    // 1. Emergency P0 lane: use fast_slot, any free batch_slot, or preempt a non-emergency batch.
    loop {
        // `P0` bypasses assembly backoffs, but not an infra outage's shared backoff (nothing can
        // start) nor its lane's remote-refusal backoff: re-running CI (and preempting healthy
        // batches) only to have the push refused again is pure waste.
        if infra_outage_holds(state, now, None) {
            break;
        }
        let waiting_p0 = state
            .ordered_waiting(now, config.aging_points_per_min)
            .into_iter()
            .find(|c| {
                c.priority.is_emergency() && !land_backed_off(state, now, c.scope.as_deref(), false)
            });
        let Some(p0) = waiting_p0 else {
            break;
        };

        let target_slot = config
            .fast_slot
            .filter(|&s| !state.is_slot_busy(s))
            .or_else(|| {
                config
                    .batch_slots
                    .iter()
                    .copied()
                    .find(|&s| !state.is_slot_busy(s))
            });

        if let Some(slot) = target_slot {
            dispatch_assembly(
                state,
                now,
                slot,
                main_sha.clone(),
                vec![p0],
                1,
                RunProfile::Full,
                true,
                false,
                None,
                effects,
            );
            continue;
        }

        let preempt_slot = state
            .active_batches
            .values()
            .filter(|b| !b.is_emergency)
            .max_by_key(|b| (b.speculative_parent.is_some(), b.started_at))
            .map(|b| b.slot);

        if let Some(busy_slot) = preempt_slot {
            abort_batch_and_children(state, busy_slot, effects);
            dispatch_assembly(
                state,
                now,
                busy_slot,
                main_sha.clone(),
                vec![p0],
                1,
                RunProfile::Full,
                true,
                false,
                None,
                effects,
            );
        } else {
            break;
        }
    }

    // 2. Fast-Track bisection shards take priority on `fast_slot` (or any free `batch_slots`)
    //    using `RunProfile::Fast` — isolated from unrelated scope land/assembly backoffs!
    if !scope_is_backed_off(state, now, None, true) {
        schedule_fast_bisect_shards(state, now, &main_sha, config, effects);

        // 2b. Fast-Track lane on dedicated `fast_slot` when free (with 2x backfill pool).
        if let Some(fast_slot) = config.fast_slot.filter(|&s| !state.is_slot_busy(s)) {
            let max_sz = config.max_batch_size.max(1);
            let fast_waiting: Vec<CandidatePr> = state
                .ordered_waiting(now, config.aging_points_per_min)
                .into_iter()
                .filter(|c| c.priority.uses_fast_profile())
                .take(max_sz * 2)
                .collect();
            if !fast_waiting.is_empty() {
                dispatch_assembly(
                    state,
                    now,
                    fast_slot,
                    main_sha.clone(),
                    fast_waiting,
                    max_sz,
                    RunProfile::Fast,
                    false,
                    false,
                    None,
                    effects,
                );
            }
        }
    }

    // Hold non-emergency `Full` batches during a `main-flake` cooldown window (while still allowing
    // `P0` and `FastTrack` above to proceed immediately).
    if state.main_flake_hold_until.is_some_and(|until| now < until) {
        return;
    }
    if state.main_flake_hold_until.is_some() {
        state.main_flake_hold_until = None;
    }

    // 3. Parallel binary bisection shards take priority on `batch_slots` (preserving `RunProfile`
    //    and honoring per-scope backoff without stalling healthy sibling scopes).
    while let Some(free_slot) = config
        .batch_slots
        .iter()
        .copied()
        .find(|&s| !state.is_slot_busy(s))
    {
        let next_ready_idx = state.bisect_queue.iter().position(|sh| {
            let cands = collect_candidates(&state.candidates, sh);
            if cands.is_empty() {
                return true;
            }
            let fast = cands.iter().all(|c| c.priority.uses_fast_profile());
            let sc = cands.first().and_then(|c| c.scope.as_deref());
            !scope_is_backed_off(state, now, sc, fast)
        });
        let Some(idx) = next_ready_idx else {
            break;
        };
        let Some(shard) = state.bisect_queue.remove(idx) else {
            break;
        };
        let cands = collect_candidates(&state.candidates, &shard);
        if cands.is_empty() {
            continue;
        }
        let profile = if cands.iter().all(|c| c.priority.uses_fast_profile()) {
            RunProfile::Fast
        } else {
            RunProfile::Full
        };
        let max_prs = cands.len();
        dispatch_assembly(
            state,
            now,
            free_slot,
            main_sha.clone(),
            cands,
            max_prs,
            profile,
            false,
            true,
            None,
            effects,
        );
    }

    // 4. Independent root batches on `main_sha` across disjoint monorepo scopes (`RFC 0007`).
    //    - Distinct `Some(scope)` lanes launch directly on `main_sha` (`speculative_parent = None`)
    //      in parallel so a failure/bisection in `web` never cancels `go_api` or `py_worker`.
    //    - A `"global"` (`None`) batch acts as a barrier: at most one `"global"` root runs on `main_sha`,
    //      and while `"global"` is in flight no new independent `main_sha` roots are started.
    loop {
        if scope_is_in_flight(state, &None) {
            break;
        }
        let Some(free_slot) = config
            .batch_slots
            .iter()
            .copied()
            .find(|&s| !state.is_slot_busy(s))
        else {
            break;
        };
        let any_scoped_busy = any_scoped_batch_in_flight(state);
        let Some((pool, max_prs, profile)) = pack_next_root_batch_pool(
            state,
            now,
            config,
            config.fast_slot.is_none(),
            any_scoped_busy,
        ) else {
            break;
        };
        dispatch_assembly(
            state,
            now,
            free_slot,
            main_sha.clone(),
            pool,
            max_prs,
            profile,
            false,
            false,
            None,
            effects,
        );
    }

    // 5. Speculative batch chain (`Depth = batch_slots.len()`): stack onto an active childless
    //    full batch (same scope, or behind/into a `"global"` barrier) while `batch_slots` has free capacity.
    let any_speculative_assembling = state
        .assembling
        .values()
        .any(|b| b.speculative_parent.is_some());

    if !any_speculative_assembling
        && let Some(free_slot) = config
            .batch_slots
            .iter()
            .copied()
            .find(|&s| !state.is_slot_busy(s))
    {
        let candidate_parents: Vec<BatchRun> = config
            .batch_slots
            .iter()
            .filter_map(|s| state.active_batches.get(s))
            .filter(|b| {
                !b.is_emergency
                    && !b.is_bisect_shard
                    && b.pending_drift.is_none()
                    && b.profile == RunProfile::Full
                    && !scope_has_bisect_shards(state, &b.scope)
                    && !state
                        .active_batches
                        .values()
                        .any(|child| child.speculative_parent == Some(b.id))
                    && !state
                        .assembling
                        .values()
                        .any(|child| child.speculative_parent == Some(b.id))
            })
            .cloned()
            .collect();

        let active_root_count = state
            .active_batches
            .values()
            .filter(|b| {
                !b.is_emergency && b.speculative_parent.is_none() && b.profile == RunProfile::Full
            })
            .count()
            + state
                .assembling
                .values()
                .filter(|b| !b.is_emergency && b.speculative_parent.is_none())
                .count();

        for parent in candidate_parents {
            if let Some((pool, max_prs, profile)) =
                pack_speculative_child_pool(state, now, config, &parent.scope, active_root_count)
            {
                dispatch_assembly(
                    state,
                    now,
                    free_slot,
                    parent.tip_sha,
                    pool,
                    max_prs,
                    profile,
                    false,
                    false,
                    Some(parent.id),
                    effects,
                );
                break;
            }
        }
    }
}

fn schedule_fast_bisect_shards(
    state: &mut QueueState,
    now: UnixSecs,
    main_sha: &CommitSha,
    config: &QueueConfig,
    effects: &mut Vec<Effect>,
) {
    // Drop any empty/closed shards up front.
    state
        .bisect_queue
        .retain(|sh| sh.iter().any(|id| state.candidates.contains_key(id)));

    while let Some(fast_idx) = state
        .bisect_queue
        .iter()
        .position(|sh| shard_is_fast(state, sh))
    {
        let target_slot = config
            .fast_slot
            .filter(|&s| !state.is_slot_busy(s))
            .or_else(|| {
                config
                    .batch_slots
                    .iter()
                    .copied()
                    .find(|&s| !state.is_slot_busy(s))
            });
        let Some(slot) = target_slot else {
            break;
        };
        let Some(shard) = state.bisect_queue.remove(fast_idx) else {
            break;
        };
        let cands = collect_candidates(&state.candidates, &shard);
        if cands.is_empty() {
            continue;
        }
        let max_prs = cands.len();
        dispatch_assembly(
            state,
            now,
            slot,
            main_sha.clone(),
            cands,
            max_prs,
            RunProfile::Fast,
            false,
            true,
            None,
            effects,
        );
    }
}

/// Selects the highest-priority root batch pool whose `scope` does not already have an active/bisecting batch.
fn pack_next_root_batch_pool(
    state: &QueueState,
    now: UnixSecs,
    config: &QueueConfig,
    allow_fast_track: bool,
    defer_global_root: bool,
) -> Option<(Vec<CandidatePr>, usize, RunProfile)> {
    let ordered: Vec<CandidatePr> = state
        .ordered_waiting(now, config.aging_points_per_min)
        .into_iter()
        .filter(|c| {
            !c.priority.is_emergency()
                && (allow_fast_track || !c.priority.uses_fast_profile())
                && !(defer_global_root && c.scope.is_none() && !c.priority.uses_fast_profile())
                && !scope_is_in_flight(state, &c.scope)
                && !scope_is_backed_off(
                    state,
                    now,
                    c.scope.as_deref(),
                    c.priority.uses_fast_profile(),
                )
        })
        .collect();

    pack_pool_from_filtered(ordered, now, config)
}

/// Selects a speculative child batch to stack onto `parent_scope`.
fn pack_speculative_child_pool(
    state: &QueueState,
    now: UnixSecs,
    config: &QueueConfig,
    parent_scope: &Option<String>,
    active_root_count: usize,
) -> Option<(Vec<CandidatePr>, usize, RunProfile)> {
    let ordered: Vec<CandidatePr> = state
        .ordered_waiting(now, config.aging_points_per_min)
        .into_iter()
        .filter(|c| {
            !c.priority.is_emergency()
                && !c.priority.uses_fast_profile()
                && !scope_has_bisect_shards(state, &c.scope)
                && !scope_is_backed_off(state, now, c.scope.as_deref(), false)
                && (parent_scope.is_none()
                    || &c.scope == parent_scope
                    || (c.scope.is_none() && active_root_count <= 1))
        })
        .collect();

    pack_pool_from_filtered(ordered, now, config)
}

fn pack_pool_from_filtered(
    ordered: Vec<CandidatePr>,
    now: UnixSecs,
    config: &QueueConfig,
) -> Option<(Vec<CandidatePr>, usize, RunProfile)> {
    // Evaluate each distinct scope/lane in priority order so `batch_wait_secs` on one freshly
    // arrived scope never blocks another scope that already met `max_batch_size` or wait threshold!
    let mut skipped_scopes: Vec<(Option<String>, bool)> = Vec::new();
    let mut picked_idx: Option<(usize, usize)> = None;
    for (idx, cand) in ordered.iter().enumerate() {
        let lane = (cand.scope.clone(), cand.priority.uses_fast_profile());
        if skipped_scopes.contains(&lane) {
            continue;
        }
        let max_sz = if cand.is_monster(config.monster_diff_files_threshold) {
            1
        } else {
            config.max_batch_size.max(1)
        };
        let same_scope_waiting = ordered
            .iter()
            .filter(|c| c.scope == cand.scope && c.priority.uses_fast_profile() == lane.1)
            .count();
        if config.batch_wait_secs > 0
            && same_scope_waiting < max_sz
            && !matches!(cand.priority, Priority::P1 | Priority::FastTrack)
            && now.saturating_sub(cand.enqueued_at) < config.batch_wait_secs
        {
            skipped_scopes.push(lane);
            continue;
        }
        picked_idx = Some((idx, max_sz));
        break;
    }

    let (first_idx, max_sz) = picked_idx?;
    let first = ordered[first_idx].clone();
    let profile = if first.priority.uses_fast_profile() {
        RunProfile::Fast
    } else {
        RunProfile::Full
    };

    let pool_cap = (max_sz * 2).max(1);
    let mut pool = vec![first];
    for (idx, cand) in ordered.into_iter().enumerate() {
        if idx == first_idx {
            continue;
        }
        if pool.len() >= pool_cap {
            break;
        }
        if pool.iter().all(|existing| {
            existing.can_share_batch_with(&cand, config.monster_diff_files_threshold)
        }) {
            pool.push(cand);
        }
    }

    Some((pool, max_sz, profile))
}

#[allow(clippy::too_many_arguments)]
fn dispatch_assembly(
    state: &mut QueueState,
    now: UnixSecs,
    slot: SlotId,
    base_sha: CommitSha,
    candidates: Vec<CandidatePr>,
    max_prs: usize,
    profile: RunProfile,
    is_emergency: bool,
    is_bisect_shard: bool,
    speculative_parent: Option<BatchId>,
    effects: &mut Vec<Effect>,
) {
    state.next_batch_id += 1;
    let batch_id = state.next_batch_id;
    let scope = if profile == RunProfile::Fast {
        None
    } else {
        candidates.first().and_then(|c| c.scope.clone())
    };
    let prs = candidates.iter().map(|c| c.number).collect();
    let candidate_shas = candidates
        .iter()
        .map(|c| (c.number, c.head_sha.clone()))
        .collect();
    state.assembling.insert(
        slot,
        AssemblingBatch {
            id: batch_id,
            slot,
            prs,
            candidate_shas,
            scope,
            is_emergency,
            is_bisect_shard,
            is_post_drift_verify: false,
            speculative_parent,
            assembled_at: now,
        },
    );
    effects.push(Effect::AssembleBatch {
        batch_id,
        slot,
        base_sha,
        candidates,
        max_prs,
        profile,
    });
}

#[cfg(test)]
mod tests;
