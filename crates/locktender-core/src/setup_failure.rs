//! Batches that fail before CI gives a verdict: splitting, parking and infra-wide outage detection.

use std::collections::{BTreeMap, BTreeSet};

use crate::batch::{cancel_speculative_children, reject_pr};
use crate::event::Effect;
use crate::lanes::{
    exp_backoff_secs, land_backed_off, lane_backoff_holds, scope_backoff_key, scope_is_in_flight,
};
use crate::state::{
    AssemblingBatch, InfraOutage, ParkedPr, QueueState, RejectionReason, SetupFailure,
};
use crate::types::{BatchId, CommitSha, PrNumber, SlotId, UnixSecs};

/// Permanent assembly failures of a solo PR (same `head_sha`) before it is rejected.
const MAX_CONSECUTIVE_ASSEMBLY_FAILS: u32 = 5;
/// Assembly failures (any kind) of any member after which a multi-PR batch/shard splits into solos.
const ASSEMBLY_SPLIT_THRESHOLD: u32 = 2;
/// Transient assembly failures (same `head_sha`) after which a solo PR is parked.
const TRANSIENT_ASSEMBLY_PARK_THRESHOLD: u32 = 3;
pub(super) const PARK_BASE_SECS: u64 = 60;
const PARK_MAX_SECS: u64 = 30 * 60;
/// Transient setup failures of this many pairwise-disjoint PR sets (fewer if fewer candidates
/// exist, but at least 2) since the last successful run start declare an [`InfraOutage`].
const INFRA_OUTAGE_INDEPENDENT_FAILURES: usize = 3;
/// Setup failures older than this never count towards outage detection.
const INFRA_OUTAGE_WINDOW_SECS: u64 = 15 * 60;
const MAX_RECENT_SETUP_FAILURES: usize = 64;
const INFRA_OUTAGE_BACKOFF_BASE_SECS: u64 = 30;
const INFRA_OUTAGE_BACKOFF_MAX_SECS: u64 = 5 * 60;
/// Max bench of a failed outage probe: outlives the capped shared backoff so the next probe tries
/// another PR, but never holds a PR (`P0` included) indefinitely.
pub(super) const OUTAGE_BENCH_MAX_SECS: u64 = 10 * 60;

pub(super) fn on_slot_start_failed(
    state: &mut QueueState,
    now: UnixSecs,
    slot: SlotId,
    batch_id: BatchId,
    effects: &mut Vec<Effect>,
) {
    if state
        .active_batches
        .get(&slot)
        .is_some_and(|b| b.id == batch_id)
        && let Some(removed) = state.active_batches.remove(&slot)
    {
        // A runner that cannot even start a batch (checkout of the tip, container, SSH) is an
        // unattributed transient setup failure: never rejects, but a PR whose tree breaks
        // the start every time is split out and parked instead of looping forever.
        let setup = AssemblingBatch {
            id: removed.id,
            slot,
            prs: removed.prs,
            candidate_shas: removed.tested_shas,
            scope: removed.scope,
            is_emergency: removed.is_emergency,
            is_bisect_shard: removed.is_bisect_shard,
            is_post_drift_verify: removed.is_post_drift_verify,
            speculative_parent: removed.speculative_parent,
            assembled_at: now,
        };
        handle_batch_setup_failure(state, now, setup, false, effects);
    }
}

/// Rolls back a batch whose setup failed before CI produced a verdict: `BatchAssemblyFailed`, a
/// watchdog-reaped assembly, or `SlotStartFailed`. Failures are counted per `(PrNumber, head_sha)`
/// for every PR in the pool so each path re-queues an unchanged batch/shard only a bounded number
/// of times:
/// - multi-PR batch/shard whose members reached `ASSEMBLY_SPLIT_THRESHOLD` failures -> solo shards;
/// - solo PR with `MAX_CONSECUTIVE_ASSEMBLY_FAILS` permanent failures -> rejected;
/// - solo PR with `TRANSIENT_ASSEMBLY_PARK_THRESHOLD` transient failures -> parked (never rejected),
///   lifting the scope backoff so the rest of the scope proceeds while it is parked.
pub(super) fn handle_batch_setup_failure(
    state: &mut QueueState,
    now: UnixSecs,
    removed: AssemblingBatch,
    is_permanent: bool,
    effects: &mut Vec<Effect>,
) {
    cancel_speculative_children(state, removed.id, effects);

    let mut live: Vec<(PrNumber, CommitSha)> = Vec::with_capacity(removed.prs.len());
    for &pr in &removed.prs {
        let Some(cand) = state.candidates.get(&pr) else {
            continue;
        };
        let sha = removed
            .candidate_shas
            .get(&pr)
            .cloned()
            .unwrap_or_else(|| cand.head_sha.clone());
        live.push((pr, sha));
    }
    let is_fast = !live.is_empty()
        && live.iter().all(|(pr, _)| {
            state
                .candidates
                .get(pr)
                .is_some_and(|c| c.priority.uses_fast_profile())
        });
    let sk = scope_backoff_key(removed.scope.as_deref(), is_fast);

    let mut max_total = 0u32;
    let mut last_counts = (0u32, 0u32);
    for (pr, sha) in &live {
        let (bumped, other) = if is_permanent {
            (
                &mut state.assembly_fail_counts,
                &state.assembly_transient_fail_counts,
            )
        } else {
            (
                &mut state.assembly_transient_fail_counts,
                &state.assembly_fail_counts,
            )
        };
        let entry = bumped.entry(*pr).or_insert_with(|| (sha.clone(), 0));
        if entry.0 == *sha {
            entry.1 = entry.1.saturating_add(1);
        } else {
            *entry = (sha.clone(), 1);
        }
        let this_kind = entry.1;
        let other_kind = other
            .get(pr)
            .filter(|(s, _)| s == sha)
            .map_or(0, |(_, n)| *n);
        max_total = max_total.max(this_kind.saturating_add(other_kind));
        last_counts = if is_permanent {
            (this_kind, other_kind)
        } else {
            (other_kind, this_kind)
        };
    }
    let in_outage = !is_permanent
        && !live.is_empty()
        && note_transient_setup_failure(state, now, &sk, &live, effects);

    let set_transient_backoff = |state: &mut QueueState, sk: String| {
        // Pause this scope briefly (5s on first blip, 30s on consecutive blips until an assembly
        // succeeds) so fast ticks do not hammer a broken git/disk.
        let delay = if state.scope_assembly_backoff_until.contains_key(&sk) {
            30
        } else {
            5
        };
        state
            .scope_assembly_backoff_until
            .insert(sk, now.saturating_add(delay));
    };

    match live.as_slice() {
        [] => {}
        [(pr, sha)] => {
            let (pr, sha) = (*pr, sha.clone());
            let (permanent_fails, transient_fails) = last_counts;
            if is_permanent && permanent_fails >= MAX_CONSECUTIVE_ASSEMBLY_FAILS {
                state.assembly_fail_counts.remove(&pr);
                state.assembly_transient_fail_counts.remove(&pr);
                state.parked_prs.remove(&pr);
                reject_pr(
                    state,
                    pr,
                    now,
                    RejectionReason::CiFailed {
                        log_tail: format!(
                            "batch assembly failed permanently {MAX_CONSECUTIVE_ASSEMBLY_FAILS} consecutive times (check git history or unrelated histories)"
                        ),
                    },
                    effects,
                );
            } else if in_outage {
                // Infra-wide outage: no exponential park. Bench this PR until infra recovers so the
                // next probe tries a different PR (one PR broken on its own can never keep the outage
                // alive); once every other candidate is held too, the bench starts a new round.
                bump_infra_outage_backoff(state, now);
                bench_outage_probe(state, now, pr, sha);
            } else if !is_permanent && transient_fails >= TRANSIENT_ASSEMBLY_PARK_THRESHOLD {
                park_pr(state, now, pr, sha);
                state.scope_assembly_backoff_until.remove(&sk);
            } else {
                if removed.is_bisect_shard {
                    state.bisect_queue.push_front(vec![pr]);
                }
                if !is_permanent {
                    set_transient_backoff(state, sk);
                }
            }
        }
        _ => {
            let prs: Vec<PrNumber> = live.iter().map(|(pr, _)| *pr).collect();
            if max_total >= ASSEMBLY_SPLIT_THRESHOLD {
                // Split ANY repeatedly failing multi-PR batch (including multi-PR bisect shards) into
                // solo shards so one unmergeable/broken PR never loops forever or starves siblings.
                for pr in prs.into_iter().rev() {
                    state.bisect_queue.push_front(vec![pr]);
                }
            } else if removed.is_bisect_shard {
                state.bisect_queue.push_front(prs);
            }
            if in_outage {
                bump_infra_outage_backoff(state, now);
            } else if !is_permanent {
                set_transient_backoff(state, sk);
            }
        }
    }
}

/// Records a transient setup failure of `live` on `lane` (already counted in
/// `assembly_transient_fail_counts`) and returns `true` if setup is in an infra-wide outage: either
/// one is already active, or this failure brings the transient failures since the last successful
/// run start to `INFRA_OUTAGE_INDEPENDENT_FAILURES` pairwise-disjoint PR sets. Disjointness matters:
/// one broken PR failing in a batch, its split shards, and its solo retries all overlap and count
/// once. Failures involving a PR that already failed before infra was last seen healthy (its count
/// exceeds its failures in the window by more than one) are not outage evidence either, so PRs that keep failing
/// while others succeed are still parked individually.
fn note_transient_setup_failure(
    state: &mut QueueState,
    now: UnixSecs,
    lane: &str,
    live: &[(PrNumber, CommitSha)],
    effects: &mut Vec<Effect>,
) -> bool {
    let prs: Vec<PrNumber> = live.iter().map(|(pr, _)| *pr).collect();
    if let Some(outage) = state.infra_outage.as_mut() {
        outage.lanes.insert(lane.to_owned());
        outage.prs.extend(prs.iter().copied());
        return true;
    }
    state
        .recent_setup_failures
        .retain(|f| now.saturating_sub(f.at) <= INFRA_OUTAGE_WINDOW_SECS);
    if state.recent_setup_failures.len() >= MAX_RECENT_SETUP_FAILURES {
        state.recent_setup_failures.remove(0);
    }
    state.recent_setup_failures.push(SetupFailure {
        at: now,
        lane: lane.to_owned(),
        prs,
    });

    let mut in_window: BTreeMap<PrNumber, u32> = BTreeMap::new();
    for p in state
        .recent_setup_failures
        .iter()
        .flat_map(|f| f.prs.iter())
    {
        *in_window.entry(*p).or_insert(0) += 1;
    }
    let carried_over = |p: &PrNumber| {
        state
            .assembly_transient_fail_counts
            .get(p)
            // A single earlier failure is not evidence of a sick PR: a lone transient before a
            // healthy signal (which clears the window, not the counter) must not hide it forever.
            .is_some_and(|(_, n)| n.saturating_sub(in_window.get(p).copied().unwrap_or(0)) > 1)
    };
    // Greedy smallest-first packing of pairwise-disjoint failed PR sets.
    let mut by_size: Vec<&SetupFailure> = state
        .recent_setup_failures
        .iter()
        .filter(|f| !f.prs.iter().any(carried_over))
        .collect();
    by_size.sort_by_key(|f| f.prs.len());
    let mut covered = BTreeSet::new();
    let mut independent = 0usize;
    for f in by_size {
        if f.prs.iter().all(|p| !covered.contains(p)) {
            covered.extend(f.prs.iter().copied());
            independent += 1;
        }
    }
    let threshold = INFRA_OUTAGE_INDEPENDENT_FAILURES.min(state.candidates.len().max(2));
    if independent < threshold {
        return false;
    }

    let mut outage = InfraOutage {
        since: now,
        until: now,
        strikes: 0,
        lanes: BTreeSet::new(),
        prs: BTreeSet::new(),
        benched: BTreeSet::new(),
    };
    for f in &state.recent_setup_failures {
        outage.lanes.insert(f.lane.clone());
        outage.prs.extend(f.prs.iter().copied());
    }
    // Parks issued for these failures were outage-induced: the shared backoff replaces them.
    expire_parks(state, &outage.prs, now);
    effects.push(Effect::Audit {
        kind: "infra_outage_declared".into(),
        prs: outage.prs.iter().copied().collect(),
        detail: format!(
            "transient setup failures hit {independent} independent PR sets since the last successful run start; holding lanes {:?} with one shared backoff (cap {INFRA_OUTAGE_BACKOFF_MAX_SECS}s) instead of parking PRs",
            outage.lanes
        ),
    });
    state.infra_outage = Some(outage);
    true
}

/// Extends the active outage's shared backoff (30s doubling, capped at 5min).
fn bump_infra_outage_backoff(state: &mut QueueState, now: UnixSecs) {
    if let Some(outage) = state.infra_outage.as_mut() {
        outage.strikes = outage.strikes.saturating_add(1);
        outage.until = now.saturating_add(exp_backoff_secs(
            INFRA_OUTAGE_BACKOFF_BASE_SECS,
            outage.strikes,
            INFRA_OUTAGE_BACKOFF_MAX_SECS,
        ));
    }
}

/// Holds `pr` (whose solo probe just failed during the outage) until recovery so the next probe
/// tries another PR (see `release_exhausted_outage_bench`). Keeps the park escalation level and
/// solo identity. The round's benches all end `OUTAGE_BENCH_MAX_SECS` after the latest failed
/// probe: while other PRs keep being probed (one per shared backoff) nobody benched is retried
/// ahead of them, yet a round that stops making progress never holds anyone (`P0` included) for
/// long.
fn bench_outage_probe(state: &mut QueueState, now: UnixSecs, pr: PrNumber, sha: CommitSha) {
    let QueueState {
        infra_outage: Some(outage),
        parked_prs,
        ..
    } = state
    else {
        return;
    };
    let until = now.saturating_add(OUTAGE_BENCH_MAX_SECS);
    for benched in &outage.benched {
        if let Some(park) = parked_prs.get_mut(benched)
            && park.until > now
        {
            park.until = until;
        }
    }
    outage.benched.insert(pr);
    let (parks, solo_shard) = state
        .parked_prs
        .get(&pr)
        .filter(|p| p.head_sha == sha)
        .map_or((0, false), |p| (p.parks, p.solo_shard));
    hold_pr(
        state,
        pr,
        ParkedPr {
            head_sha: sha,
            until,
            parks,
            solo_shard,
        },
    );
}

/// Ends the parks of `prs` at `at` while keeping their escalation level (`ParkedPr::parks`), so a
/// PR that keeps failing on its own after an outage still escalates to long parks.
fn expire_parks(state: &mut QueueState, prs: &BTreeSet<PrNumber>, at: UnixSecs) {
    for pr in prs {
        if let Some(park) = state.parked_prs.get_mut(pr) {
            park.until = park.until.min(at);
        }
    }
}

/// Setup infrastructure was healthy at `healthy_at` (a run started then, a push landed, or `main`
/// advanced): failures up to then stop counting towards outage detection, and an outage declared
/// no later than `healthy_at` ends, releasing its shared backoff and every park/bench of its PRs.
/// The outage explained its PRs' transient failures, so their transient counters restart too:
/// otherwise `note_transient_setup_failure` would treat them as carried over and never recognise
/// a second outage hitting the same PRs. Park escalation (`ParkedPr::parks`) survives, so a PR
/// that keeps failing alone afterwards is parked again after `TRANSIENT_ASSEMBLY_PARK_THRESHOLD`
/// failures, for longer. A healthy signal without an outage keeps every counter (a PR clears its
/// own by actually running). Returns `true` if an outage ended.
pub(super) fn note_infra_healthy(
    state: &mut QueueState,
    healthy_at: UnixSecs,
    effects: &mut Vec<Effect>,
) -> bool {
    state.recent_setup_failures.retain(|f| f.at > healthy_at);
    if state
        .infra_outage
        .as_ref()
        .is_none_or(|o| o.since > healthy_at)
    {
        return false;
    }
    let Some(outage) = state.infra_outage.take() else {
        return false;
    };
    expire_parks(state, &outage.prs, healthy_at);
    for pr in &outage.prs {
        state.assembly_transient_fail_counts.remove(pr);
    }
    effects.push(Effect::Audit {
        kind: "infra_outage_cleared".into(),
        prs: outage.prs.into_iter().collect(),
        detail: format!(
            "setup infrastructure healthy again after {} failure(s); lifted shared backoff on lanes {:?}",
            outage.strikes, outage.lanes
        ),
    });
    true
}

/// Once no probe is in flight and no other work could be scheduled now, the outage bench starts a
/// new round so probing continues (still throttled by the shared backoff). Benches also expire on
/// their own after `OUTAGE_BENCH_MAX_SECS` (benches persisted without a deadline are capped here).
pub(super) fn release_exhausted_outage_bench(state: &mut QueueState, now: UnixSecs) {
    let QueueState {
        infra_outage: Some(outage),
        parked_prs,
        ..
    } = state
    else {
        return;
    };
    let cap = now.saturating_add(OUTAGE_BENCH_MAX_SECS);
    for pr in &outage.benched {
        if let Some(park) = parked_prs.get_mut(pr) {
            park.until = park.until.min(cap);
        }
    }
    let any_benched = state
        .infra_outage
        .as_ref()
        .is_some_and(|o| o.benched.iter().any(|&pr| state.is_parked(pr, now)));
    let probe_in_flight = !state.assembling.is_empty()
        || state
            .active_batches
            .values()
            .any(|b| !b.completed_waiting_for_parent);
    if !any_benched || probe_in_flight || has_schedulable_work(state, now) {
        return;
    }
    if let Some(outage) = state.infra_outage.as_mut() {
        let released = std::mem::take(&mut outage.benched);
        expire_parks(state, &released, now);
    }
}

/// `true` if some waiting candidate or queued bisect shard could be scheduled at `now` ignoring
/// the infra outage's shared backoff: not parked, not in flight (`policy_held_lands`, landing,
/// running), not held by a `main-flake` cooldown (`Full` lanes), a lane backoff, or (for a `Full`
/// root) another batch of its scope still in flight (e.g. a `pre_land` policy hold).
fn has_schedulable_work(state: &QueueState, now: UnixSecs) -> bool {
    let flake_hold = state.main_flake_hold_until.is_some_and(|until| now < until);
    let lane_ready = |scope: Option<&str>, fast: bool, emergency: bool| {
        if emergency {
            return !land_backed_off(state, now, scope, false);
        }
        !(flake_hold && !fast) && !lane_backoff_holds(state, now, &scope_backoff_key(scope, fast))
    };
    let in_flight = state.prs_in_flight();
    let waiting_ready = state.candidates.values().any(|c| {
        let full_root = !c.priority.is_emergency() && !c.priority.uses_fast_profile();
        !in_flight.contains(&c.number)
            && !state.is_parked(c.number, now)
            && lane_ready(
                c.scope.as_deref(),
                c.priority.uses_fast_profile(),
                c.priority.is_emergency(),
            )
            && !(full_root && scope_is_in_flight(state, &c.scope))
    });
    waiting_ready
        || state.bisect_queue.iter().any(|shard| {
            let mut cands = shard
                .iter()
                .filter_map(|p| state.candidates.get(p))
                .peekable();
            let Some(first) = cands.peek().copied() else {
                return false;
            };
            let fast = cands.all(|c| c.priority.uses_fast_profile());
            lane_ready(first.scope.as_deref(), fast, false)
        })
}

/// `true` while an [`InfraOutage`] holds `lane` (or every lane when `lane` is `None`, used for `P0`).
pub(super) fn infra_outage_holds(state: &QueueState, now: UnixSecs, lane: Option<&str>) -> bool {
    state
        .infra_outage
        .as_ref()
        .is_some_and(|o| now < o.until && lane.is_none_or(|l| o.lanes.contains(l)))
}

/// Parks `pr` at `sha` for an exponentially growing window (60s doubling, capped at 30min).
fn park_pr(state: &mut QueueState, now: UnixSecs, pr: PrNumber, sha: CommitSha) {
    let parks = state
        .parked_prs
        .get(&pr)
        .filter(|p| p.head_sha == sha)
        .map_or(0, |p| p.parks)
        .saturating_add(1);
    let until = now.saturating_add(exp_backoff_secs(PARK_BASE_SECS, parks, PARK_MAX_SECS));
    hold_pr(
        state,
        pr,
        ParkedPr {
            head_sha: sha,
            until,
            parks,
            solo_shard: true,
        },
    );
}

/// Excludes `pr` from scheduling (including queued bisect shards) per `park`.
pub(super) fn hold_pr(state: &mut QueueState, pr: PrNumber, park: ParkedPr) {
    state.parked_prs.insert(pr, park);
    for shard in &mut state.bisect_queue {
        shard.retain(|p| *p != pr);
    }
    state.bisect_queue.retain(|s| !s.is_empty());
}

/// A PR whose park (`ParkedPr::solo_shard`) ended at the same `head_sha` re-enters as a solo
/// bisect shard, so a suspect never rejoins (and breaks) a batch of innocent PRs.
pub(super) fn requeue_unparked_solo_shards(state: &mut QueueState, now: UnixSecs) {
    let ready: Vec<PrNumber> = state
        .parked_prs
        .iter()
        .filter(|(pr, park)| {
            park.solo_shard
                && now >= park.until
                && state
                    .candidates
                    .get(pr)
                    .is_some_and(|c| c.head_sha == park.head_sha)
        })
        .map(|(&pr, _)| pr)
        .collect();
    if ready.is_empty() {
        return;
    }
    let in_flight = state.prs_in_flight();
    for pr in ready {
        if let Some(park) = state.parked_prs.get_mut(&pr) {
            park.solo_shard = false;
        }
        // A `P0` stays in the normal waiting path: a bisect shard would lose its emergency
        // preemption and fast-slot eligibility (it runs alone there anyway).
        let emergency = state
            .candidates
            .get(&pr)
            .is_some_and(|c| c.priority.is_emergency());
        if !emergency && !in_flight.contains(&pr) {
            state.bisect_queue.push_back(vec![pr]);
        }
    }
}

#[cfg(test)]
mod tests;
