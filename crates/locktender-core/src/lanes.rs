//! Scheduling lanes: which scopes are in flight, which are backed off, and backoff arithmetic.

use crate::batch::collect_candidates;
use crate::setup_failure::infra_outage_holds;
use crate::state::QueueState;
use crate::types::{PrNumber, RunProfile, UnixSecs};

/// `base * 2^(attempt-1)`, capped at `max` (`attempt` is 1-based).
pub(super) fn exp_backoff_secs(base: u64, attempt: u32, max: u64) -> u64 {
    base.saturating_mul(1u64 << attempt.saturating_sub(1).min(20))
        .min(max)
}

pub(super) fn shard_is_fast(state: &QueueState, shard: &[PrNumber]) -> bool {
    let cands = collect_candidates(&state.candidates, shard);
    !cands.is_empty() && cands.iter().all(|c| c.priority.uses_fast_profile())
}

fn shard_scope(state: &QueueState, shard: &[PrNumber]) -> Option<String> {
    shard
        .first()
        .and_then(|id| state.candidates.get(id))
        .and_then(|c| c.scope.clone())
}

pub(super) fn scope_has_bisect_shards(state: &QueueState, target_scope: &Option<String>) -> bool {
    state
        .bisect_queue
        .iter()
        .any(|sh| !shard_is_fast(state, sh) && &shard_scope(state, sh) == target_scope)
        || state
            .active_batches
            .values()
            .any(|b| b.is_bisect_shard && b.profile == RunProfile::Full && &b.scope == target_scope)
        || state
            .assembling
            .values()
            .any(|b| b.is_bisect_shard && &b.scope == target_scope)
}

pub(super) fn scope_is_in_flight(state: &QueueState, target_scope: &Option<String>) -> bool {
    let landing_or_held_in_scope = state
        .landing_batches
        .values()
        .flatten()
        .chain(
            state
                .policy_held_lands
                .values()
                .flat_map(|h| h.merged_prs.iter()),
        )
        .filter_map(|id| state.candidates.get(id))
        .any(|c| {
            !c.priority.is_emergency()
                && !c.priority.uses_fast_profile()
                && &c.scope == target_scope
        });

    landing_or_held_in_scope
        || state
            .active_batches
            .values()
            .any(|b| !b.is_emergency && b.profile == RunProfile::Full && &b.scope == target_scope)
        || state.assembling.values().any(|b| {
            !b.is_emergency
                && &b.scope == target_scope
                && b.prs
                    .first()
                    .and_then(|id| state.candidates.get(id))
                    .is_none_or(|c| !c.priority.uses_fast_profile())
        })
        || scope_has_bisect_shards(state, target_scope)
}

pub(super) fn any_scoped_batch_in_flight(state: &QueueState) -> bool {
    let landing_or_held_scoped = state
        .landing_batches
        .values()
        .flatten()
        .chain(
            state
                .policy_held_lands
                .values()
                .flat_map(|h| h.merged_prs.iter()),
        )
        .filter_map(|id| state.candidates.get(id))
        .any(|c| !c.priority.is_emergency() && c.scope.is_some());

    landing_or_held_scoped
        || state
            .active_batches
            .values()
            .any(|b| !b.is_emergency && b.scope.is_some())
        || state
            .assembling
            .values()
            .any(|b| !b.is_emergency && b.scope.is_some())
}

/// Unambiguous backoff key per scheduling lane: `lane:fast`, `lane:global`, or `scope:<name>`
/// (a scope literally named `__fast__`, `fast`, `global`, or `""` can never collide with a lane).
/// Legacy keys from older persisted state never match and are dropped on the next `main` advance.
pub(super) fn scope_backoff_key(scope: Option<&str>, is_fast: bool) -> String {
    match (is_fast, scope) {
        (true, _) => "lane:fast".to_owned(),
        (false, None) => "lane:global".to_owned(),
        (false, Some(name)) => format!("scope:{name}"),
    }
}

/// `true` while the lane has an active remote-refusal (`! [remote rejected]`) backoff.
pub(super) fn land_backed_off(
    state: &QueueState,
    now: UnixSecs,
    scope: Option<&str>,
    is_fast: bool,
) -> bool {
    state
        .scope_land_backoff_until
        .get(&scope_backoff_key(scope, is_fast))
        .is_some_and(|&until| now < until)
}

pub(super) fn scope_is_backed_off(
    state: &QueueState,
    now: UnixSecs,
    scope: Option<&str>,
    is_fast: bool,
) -> bool {
    let key = scope_backoff_key(scope, is_fast);
    infra_outage_holds(state, now, Some(&key)) || lane_backoff_holds(state, now, &key)
}

/// `true` while `key`'s lane has an active remote-refusal or assembly backoff (not the outage's).
pub(super) fn lane_backoff_holds(state: &QueueState, now: UnixSecs, key: &str) -> bool {
    state
        .scope_land_backoff_until
        .get(key)
        .is_some_and(|&until| now < until)
        || state
            .scope_assembly_backoff_until
            .get(key)
            .is_some_and(|&until| now < until)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::scope_backoff_key;

    #[test]
    fn scope_backoff_keys_never_collide_across_lanes_and_scope_names() {
        let keys = [
            scope_backoff_key(None, true),
            scope_backoff_key(None, false),
            scope_backoff_key(Some(""), false),
            scope_backoff_key(Some("__fast__"), false),
            scope_backoff_key(Some("fast"), false),
            scope_backoff_key(Some("global"), false),
            scope_backoff_key(Some("lane:fast"), false),
            scope_backoff_key(Some("web"), false),
        ];
        let distinct: BTreeSet<&String> = keys.iter().collect();
        assert_eq!(distinct.len(), keys.len(), "{keys:?}");
        // Every lane of the fast track shares one key regardless of scope.
        assert_eq!(
            scope_backoff_key(Some("web"), true),
            scope_backoff_key(None, true)
        );
    }
}
