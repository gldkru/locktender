//! Which slot, resolvers and trees `regenerate` conflict resolution may use.

use locktender_core::{
    BatchId, CommitSha, ConflictResolverRule, PrNumber, QueueState, SlotId, UnixSecs,
};
use locktender_forge::Forge;
use locktender_runner::CiBackend;

use crate::engine::Orchestrator;

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    /// Local slot whose `regen-<slot>` worktree a `regenerate` resolver may borrow: `own_slot`
    /// (the batch's slot) when it is local, else any idle local slot. Remote slot ids are never
    /// lent: `regenerate` runs on this host and must be charged to a real local slot.
    pub(super) fn regen_work_slot(&self, own_slot: Option<SlotId>) -> Option<SlotId> {
        let remote = &self.settings.resources.remote_slot_ids;
        own_slot.filter(|s| !remote.contains(s)).or_else(|| {
            self.all_slots()
                .into_iter()
                .find(|&s| !self.state.is_slot_busy(s) && !remote.contains(&s))
        })
    }

    /// Batch conflict resolvers. Without any local slot (`all-remote` pools) `regenerate` can
    /// never get a work slot, so it is dropped and such conflicts reject normally instead of
    /// failing assembly/restitch transiently forever.
    pub(super) fn batch_conflict_resolvers(&self) -> Vec<ConflictResolverRule> {
        let remote = &self.settings.resources.remote_slot_ids;
        if self.all_slots().iter().any(|s| !remote.contains(s)) {
            return self.settings.conflict_resolvers.clone();
        }
        self.settings
            .conflict_resolvers
            .iter()
            .filter(|r| r.strategy != locktender_core::ConflictResolveStrategy::Regenerate)
            .cloned()
            .collect()
    }

    /// Whether `Regenerate` may execute a tree built on `base_sha` (see [`regenerate_base_trusted`]).
    pub(super) fn regenerate_base_trusted(&self, base_sha: &CommitSha) -> bool {
        let main = self.state.main_sha.as_ref();
        regenerate_base_trusted(&self.state, base_sha, |sha| {
            main.is_some_and(|m| self.git.is_ancestor(sha, m).unwrap_or(false))
        })
    }

    /// Logs and audits `regenerate` resolver failures (exit status/timeout/whitelist + output tail).
    pub(super) fn record_regen_failures(
        &self,
        now: UnixSecs,
        batch_id: BatchId,
        failures: &[(PrNumber, String)],
    ) {
        for (pr, detail) in failures {
            eprintln!("[locktender] batch #{batch_id} PR #{pr} regenerate failed: {detail}");
            let _ = self.store.record_audit(
                now,
                "regenerate_failed",
                Some(batch_id),
                1,
                &format!("pr=#{pr} {detail}"),
            );
        }
    }
}

/// `true` only when every commit reachable from `base_sha` may be executed by `Regenerate`
/// resolvers: landed target-branch history (`is_landed`, an ancestor of the target tip) or a
/// speculative parent tip whose folded PRs are all tracked non-fork candidates and whose own base
/// is recursively trusted. Unknown provenance (unlisted tip, untracked PR) fails closed.
fn regenerate_base_trusted(
    state: &QueueState,
    base_sha: &CommitSha,
    is_landed: impl Fn(&CommitSha) -> bool,
) -> bool {
    let mut cur = base_sha;
    // Each hop moves to an older batch; bounding by the batch count rules out cycles.
    for _ in 0..=state.active_batches.len() {
        if state.main_sha.as_ref() == Some(cur) || is_landed(cur) {
            return true;
        }
        let Some(parent) = state.active_batches.values().find(|b| &b.tip_sha == cur) else {
            return false;
        };
        if parent
            .prs
            .iter()
            .any(|pr| state.candidates.get(pr).is_none_or(|c| c.is_fork))
        {
            return false;
        }
        cur = &parent.base_sha;
    }
    false
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use locktender_core::{
        BatchId, CandidatePr, CommitSha, PrNumber, Priority, QueueState, RunProfile, SlotId,
    };

    use super::regenerate_base_trusted;

    #[test]
    fn regenerate_base_trust_follows_speculative_parents_and_fails_closed() {
        fn running(
            id: BatchId,
            slot: SlotId,
            base: &str,
            tip: &str,
            prs: Vec<PrNumber>,
        ) -> locktender_core::BatchRun {
            locktender_core::BatchRun {
                id,
                slot,
                base_sha: base.into(),
                tip_sha: tip.into(),
                prs,
                profile: RunProfile::Full,
                scope: None,
                retries_used: 0,
                started_at: 0,
                is_emergency: false,
                is_bisect_shard: false,
                is_post_drift_verify: false,
                speculative_parent: None,
                completed_waiting_for_parent: false,
                pending_drift: None,
                pending_drift_main: None,
                tested_shas: BTreeMap::new(),
            }
        }
        fn candidate(number: PrNumber, is_fork: bool) -> CandidatePr {
            CandidatePr {
                number,
                title: format!("pr-{number}"),
                head_sha: format!("head-{number}").as_str().into(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 0,
                scope: None,
                author: None,
                is_fork,
            }
        }

        let mut state = QueueState {
            main_sha: Some("m0".into()),
            ..QueueState::default()
        };
        // Parent batch #1 (fork PR #1) on main; child #2 (same-repo PR #2) stacked on #1's tip.
        state
            .active_batches
            .insert(0, running(1, 0, "m0", "tip-1", vec![1]));
        state
            .active_batches
            .insert(1, running(2, 1, "tip-1", "tip-2", vec![2]));
        state.candidates.insert(1, candidate(1, true));
        state.candidates.insert(2, candidate(2, false));
        let landed = |sha: &CommitSha| sha.as_str() == "old-main";

        assert!(regenerate_base_trusted(&state, &"m0".into(), landed));
        assert!(regenerate_base_trusted(&state, &"old-main".into(), landed));
        assert!(
            !regenerate_base_trusted(&state, &"tip-1".into(), landed),
            "speculative child on a parent containing a fork PR must not regenerate"
        );
        assert!(
            !regenerate_base_trusted(&state, &"tip-2".into(), landed),
            "fork taint must propagate through every speculative ancestor"
        );

        state.candidates.insert(1, candidate(1, false));
        assert!(regenerate_base_trusted(&state, &"tip-1".into(), landed));
        assert!(regenerate_base_trusted(&state, &"tip-2".into(), landed));

        // Unknown provenance fails closed: untracked parent PR, unlisted tip.
        state.candidates.remove(&1);
        assert!(!regenerate_base_trusted(&state, &"tip-2".into(), landed));
        assert!(!regenerate_base_trusted(
            &state,
            &"unknown-tip".into(),
            landed
        ));
    }
}
