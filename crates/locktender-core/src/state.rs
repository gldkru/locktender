//! Persistent queue state: running, assembling and landing batches, holds, parks and backoffs.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::types::{
    BatchId, CandidatePr, CommitSha, MergeStrategy, PrNumber, RunProfile, SlotId, UnixSecs,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PendingDriftAction {
    RebaseAndLand,
    RebaseAndFastVerify,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchRun {
    pub id: BatchId,
    pub slot: SlotId,
    pub base_sha: CommitSha,
    pub tip_sha: CommitSha,
    pub prs: Vec<PrNumber>,
    pub profile: RunProfile,
    #[serde(default)]
    pub scope: Option<String>,
    pub retries_used: u32,
    pub started_at: UnixSecs,
    pub is_emergency: bool,
    pub is_bisect_shard: bool,
    pub is_post_drift_verify: bool,
    pub speculative_parent: Option<BatchId>,
    pub completed_waiting_for_parent: bool,
    pub pending_drift: Option<PendingDriftAction>,
    #[serde(default)]
    pub pending_drift_main: Option<CommitSha>,
    #[serde(default)]
    pub tested_shas: BTreeMap<PrNumber, CommitSha>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssemblingBatch {
    pub id: BatchId,
    pub slot: SlotId,
    pub prs: Vec<PrNumber>,
    #[serde(default)]
    pub candidate_shas: BTreeMap<PrNumber, CommitSha>,
    #[serde(default)]
    pub scope: Option<String>,
    pub is_emergency: bool,
    pub is_bisect_shard: bool,
    pub is_post_drift_verify: bool,
    pub speculative_parent: Option<BatchId>,
    #[serde(default)]
    pub assembled_at: UnixSecs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyHeldLand {
    pub batch_id: BatchId,
    pub expected_base: CommitSha,
    pub new_tip: CommitSha,
    pub merged_prs: Vec<PrNumber>,
    #[serde(default)]
    pub merged_shas: BTreeMap<PrNumber, CommitSha>,
    pub held_since: UnixSecs,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejectionReason {
    MergeConflict { conflicting_files: Vec<String> },
    CiFailed { log_tail: String },
}

/// A PR excluded from scheduling after repeated transient assembly failures while running solo, or
/// after a content-looking remote refusal that could not be attributed to it (no other push landed
/// since). It re-enters the queue once `until` passes or its `head_sha` changes; parking alone
/// never rejects it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParkedPr {
    pub head_sha: CommitSha,
    pub until: UnixSecs,
    /// Number of consecutive parks at `head_sha` (drives the exponential park duration).
    pub parks: u32,
    /// The PR was failing on its own (as a solo batch/shard): once the park ends it re-enters as a
    /// solo bisect shard instead of rejoining a batch of innocent PRs.
    #[serde(default)]
    pub solo_shard: bool,
}

/// A transient setup failure (`BatchAssemblyFailed`, watchdog-reaped assembly, `SlotStartFailed`)
/// remembered for infra-outage detection until a run starts successfully.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetupFailure {
    pub at: UnixSecs,
    /// Scheduling lane key (`scope_backoff_key`) of the failed batch.
    pub lane: String,
    pub prs: Vec<PrNumber>,
}

/// Infra-wide setup outage: transient setup failures hit independent (disjoint) PR sets, so no PR is
/// parked for it. Every affected lane shares ONE backoff (`until`, capped at 5min) and everything is
/// lifted as soon as a run starts successfully, a batch lands, or `main` advances.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InfraOutage {
    pub since: UnixSecs,
    pub until: UnixSecs,
    /// Failures since `since` (drives the exponential shared backoff).
    pub strikes: u32,
    pub lanes: BTreeSet<String>,
    /// PRs whose setup failed during the outage; their parks/benches are lifted on recovery.
    pub prs: BTreeSet<PrNumber>,
    /// Solo PRs whose probe failed during the outage, held (`parked_prs`) until recovery so the
    /// next probe tries another PR; released as a round once no other candidate is left to try.
    #[serde(default)]
    pub benched: BTreeSet<PrNumber>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueState {
    pub main_sha: Option<CommitSha>,
    pub next_batch_id: BatchId,
    /// Active open candidates (both queued and currently running in slots).
    pub candidates: BTreeMap<PrNumber, CandidatePr>,
    /// Preserves initial enqueue timestamp across preemptions, drift restarts, and bisections.
    pub first_seen_at: BTreeMap<PrNumber, UnixSecs>,
    /// Pending binary bisection shards (`Left`, `Right`) awaiting free batch slots.
    pub bisect_queue: VecDeque<Vec<PrNumber>>,
    /// Deterministic failure sets (batches that failed after exhausting flaky retries).
    /// When landed siblings narrow a failure set down to 1 sole suspect, that leaf needs no extra retry on failure.
    #[serde(default)]
    pub proven_bug_sets: Vec<BTreeSet<PrNumber>>,
    /// Slots currently assembling a `--no-ff` merge chain in `locktender-git`.
    pub assembling: BTreeMap<SlotId, AssemblingBatch>,
    /// Slots actively executing (or holding completed speculative results).
    pub active_batches: BTreeMap<SlotId, BatchRun>,
    /// Verified batches currently executing `Effect::LandBatch` / `Effect::RestitchAndLand`
    /// so `schedule_slots` never double-schedules their PRs before `Event::BatchLanded` arrives.
    #[serde(default)]
    pub landing_batches: BTreeMap<BatchId, Vec<PrNumber>>,
    /// Exact tested `(PrNumber -> CommitSha)` map for each batch in `landing_batches`, ensuring
    /// a commit pushed mid-land is never falsely marked settled in `Event::BatchLanded`.
    #[serde(default)]
    pub landing_batch_shas: BTreeMap<BatchId, BTreeMap<PrNumber, CommitSha>>,
    /// Timestamp when each batch entered `landing_batches` (used by the stale-transition watchdog).
    #[serde(default)]
    pub landing_started_at: BTreeMap<BatchId, UnixSecs>,
    /// Verified batches held at `pre_land` by an external `PolicyGate`, persisted in SQLite
    /// and automatically invalidated if `main_sha` drifts or any constituent PR mutates.
    #[serde(default)]
    pub policy_held_lands: BTreeMap<BatchId, PolicyHeldLand>,
    /// Recently landed or rejected PRs within current epoch so stale polls don't re-enqueue immediately.
    pub settled_prs: BTreeMap<PrNumber, CommitSha>,
    /// Timestamp when each entry in `settled_prs` was settled, allowing explicit re-enqueues
    /// (`enqueued_at > settled_at`) on the same `head_sha` after transient infra failures.
    #[serde(default)]
    pub settled_at: BTreeMap<PrNumber, UnixSecs>,
    /// Optional cooldown timestamp holding non-emergency `Full` batch assembly while `main` has an
    /// unquarantined `main-flake` (cleared automatically on `main` advance or new candidate arrival).
    #[serde(default)]
    pub main_flake_hold_until: Option<UnixSecs>,
    /// Tracks consecutive permanent `BatchAssemblyFailed` counts per `(PrNumber, head_sha)` so an
    /// unmergeable or broken-history PR is isolated and rejected after `MAX_CONSECUTIVE_ASSEMBLY_FAILS`
    /// solo failures without mass-rejecting clean PRs.
    #[serde(default)]
    pub assembly_fail_counts: BTreeMap<PrNumber, (CommitSha, u32)>,
    /// Tracks transient setup failures per `(PrNumber, head_sha)` since the PR last actually ran
    /// (transient `BatchAssemblyFailed`, watchdog-reaped assemblies, `SlotStartFailed`) so a
    /// deterministic error misclassified as transient splits multi-PR batches and parks the solo PR
    /// (`parked_prs`) instead of stalling its scope forever. Never leads to rejection.
    #[serde(default)]
    pub assembly_transient_fail_counts: BTreeMap<PrNumber, (CommitSha, u32)>,
    /// PRs parked after `TRANSIENT_ASSEMBLY_PARK_THRESHOLD` transient assembly failures (or held
    /// after an unattributed content-looking remote refusal), excluded from scheduling until
    /// `ParkedPr::until` (exponential, capped) or a new `head_sha`.
    #[serde(default)]
    pub parked_prs: BTreeMap<PrNumber, ParkedPr>,
    /// Per-scope short backoff timestamp after transient `BatchAssemblyFailed` (`index.lock`, disk full,
    /// fetch race) so repeated fast ticks pause cleanly instead of rejecting innocent PRs.
    #[serde(default)]
    pub scope_assembly_backoff_until: BTreeMap<String, UnixSecs>,
    /// Rejections whose `Forge::reject_pr` call failed transiently (e.g. HTTP 502) and must be
    /// retried on subsequent `SyncCandidates` ticks while preventing the PR from re-entering CI.
    #[serde(default)]
    pub pending_rejections: BTreeMap<PrNumber, (CommitSha, RejectionReason)>,
    /// `(next_retry_at, attempts)` exponential backoff for re-emitting `pending_rejections`.
    #[serde(default)]
    pub pending_rejection_retry: BTreeMap<PrNumber, (UnixSecs, u32)>,
    /// Per-scope backoff timestamps after a remote push refusal (`! [remote rejected]`),
    /// isolating the affected scope while allowing unrelated scopes and `FastTrack` to proceed.
    #[serde(default)]
    pub scope_land_backoff_until: BTreeMap<String, UnixSecs>,
    /// Consecutive `RemoteRejectKind::Policy` refusals per scope key (drives the 60/180/600s
    /// backoff); reset whenever `main` advances.
    #[serde(default)]
    pub scope_land_backoff_strikes: BTreeMap<String, u32>,
    /// Tracks repeated content-attributable remote push refusals for solo PRs at the same SHA
    /// so push-protection culprits are attributed and rejected instead of spinning CI forever.
    #[serde(default)]
    pub remote_reject_counts: BTreeMap<PrNumber, (CommitSha, u32)>,
    /// Timestamp of the last counted refusal in `remote_reject_counts`; older entries are ignored.
    #[serde(default)]
    pub remote_reject_at: BTreeMap<PrNumber, UnixSecs>,
    /// PRs that were part of a content-attributable remote refusal -> whether another push has
    /// landed since (for a solo PR: since its previous solo refusal). A solo culprit is rejected
    /// only with this positive evidence that the remote accepts pushes without it; otherwise the
    /// refusal may be a repo-wide hook and the PR is only held.
    #[serde(default)]
    pub remote_accept_evidence: BTreeMap<PrNumber, bool>,
    /// Transient setup failures since the last run that started successfully (bounded window).
    #[serde(default)]
    pub recent_setup_failures: Vec<SetupFailure>,
    /// Active infra-wide setup outage, if any (see [`InfraOutage`]).
    #[serde(default)]
    pub infra_outage: Option<InfraOutage>,
    /// Completed root batches awaiting `MainDriftInspected` -> when the watchdog first saw them
    /// waiting (or last re-issued their `InspectMainDrift`).
    #[serde(default)]
    pub drift_inspect_since: BTreeMap<BatchId, UnixSecs>,
    /// PRs landed (or being landed) as rewritten commits, which the forge cannot recognize as
    /// merged by itself: each stays here until `Forge` closed it, across failures and restarts.
    #[serde(default)]
    pub pending_finalizations: BTreeMap<PrNumber, PendingFinalization>,
}

impl QueueState {
    pub fn prs_in_flight(&self) -> BTreeSet<PrNumber> {
        let active = self
            .active_batches
            .values()
            .flat_map(|b| b.prs.iter().copied());
        let assembling = self.assembling.values().flat_map(|b| b.prs.iter().copied());
        let bisecting = self.bisect_queue.iter().flat_map(|s| s.iter().copied());
        let landing = self
            .landing_batches
            .values()
            .flat_map(|v| v.iter().copied());
        let policy_held = self
            .policy_held_lands
            .values()
            .flat_map(|h| h.merged_prs.iter().copied());
        active
            .chain(assembling)
            .chain(bisecting)
            .chain(landing)
            .chain(policy_held)
            .collect()
    }

    /// Settles what a stopped daemon left behind. Batches whose run can be continued
    /// (`has_run`) or that already completed stay active, as long as the batch they are stacked
    /// on stays too; interrupted ones go back to the queue. Aging, bisection shards and
    /// `policy_held_lands` are kept.
    pub fn resume_after_restart(&mut self, has_run: impl Fn(&BatchRun) -> bool) {
        let (mut kept, mut dropped): (BTreeMap<_, _>, BTreeMap<_, _>) =
            std::mem::take(&mut self.active_batches)
                .into_iter()
                .partition(|(_, b)| b.completed_waiting_for_parent || has_run(b));
        loop {
            let ids: BTreeSet<BatchId> = kept.values().map(|b| b.id).collect();
            let (stay, orphaned): (BTreeMap<_, _>, BTreeMap<_, _>) =
                kept.into_iter().partition(|(_, b)| {
                    b.speculative_parent
                        .is_none_or(|parent| ids.contains(&parent))
                });
            kept = stay;
            if orphaned.is_empty() {
                break;
            }
            dropped.extend(orphaned);
        }
        self.active_batches = kept;
        let interrupted = std::mem::take(&mut self.assembling);
        let shards = dropped
            .into_values()
            .map(|b| (b.is_bisect_shard, b.prs))
            .chain(
                interrupted
                    .into_values()
                    .map(|a| (a.is_bisect_shard, a.prs)),
            );
        for (is_bisect_shard, prs) in shards {
            if is_bisect_shard {
                self.bisect_queue.push_front(prs);
            }
        }
        self.landing_batches.clear();
        self.landing_batch_shas.clear();
        self.landing_started_at.clear();
    }

    pub fn is_slot_busy(&self, slot: SlotId) -> bool {
        self.active_batches.contains_key(&slot) || self.assembling.contains_key(&slot)
    }

    /// `true` while `pr` is parked at its current `head_sha` (excluded from scheduling).
    pub fn is_parked(&self, pr: PrNumber, now: UnixSecs) -> bool {
        self.parked_prs.get(&pr).is_some_and(|p| {
            now < p.until
                && self
                    .candidates
                    .get(&pr)
                    .is_some_and(|c| c.head_sha == p.head_sha)
        })
    }

    pub fn is_proven_sole_suspect(&self, pr: PrNumber) -> bool {
        self.proven_bug_sets
            .iter()
            .any(|set| set.len() == 1 && set.contains(&pr))
    }

    /// Returns schedulable waiting (not in-flight, not parked) candidates ordered deterministically
    /// by `(is_p0, effective_score, -pr_number)`.
    pub fn ordered_waiting(&self, now: UnixSecs, aging_per_min: u32) -> Vec<CandidatePr> {
        let in_flight = self.prs_in_flight();
        let mut list: Vec<CandidatePr> = self
            .candidates
            .values()
            .filter(|c| !in_flight.contains(&c.number) && !self.is_parked(c.number, now))
            .cloned()
            .collect();
        list.sort_by(|a, b| {
            let key_a = (
                a.priority.is_emergency(),
                a.priority
                    .effective_score(a.enqueued_at, now, aging_per_min),
                std::cmp::Reverse(a.number),
            );
            let key_b = (
                b.priority.is_emergency(),
                b.priority
                    .effective_score(b.enqueued_at, now, aging_per_min),
                std::cmp::Reverse(b.number),
            );
            key_b.cmp(&key_a)
        });
        list
    }
}

/// One PR of a linear (`squash` / `rebase`) landing that the forge still has to close.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingFinalization {
    /// PR head that was tested and landed.
    pub head_sha: CommitSha,
    pub landed_tip: CommitSha,
    pub strategy: MergeStrategy,
    /// `false` between the write-ahead record and proof that the push reached the remote.
    pub landed: bool,
    pub next_retry_at: UnixSecs,
    pub attempts: u32,
}

#[cfg(test)]
mod tests {
    use super::{BatchRun, QueueState};
    use crate::test_support::mk_pr;
    use crate::types::Priority;

    fn batch(slot: u32, id: u64, parent: Option<u64>) -> BatchRun {
        BatchRun {
            id,
            slot,
            base_sha: "base".into(),
            tip_sha: "tip".into(),
            prs: vec![id],
            profile: crate::types::RunProfile::Full,
            scope: None,
            retries_used: 0,
            started_at: 0,
            is_emergency: false,
            is_bisect_shard: true,
            is_post_drift_verify: false,
            speculative_parent: parent,
            completed_waiting_for_parent: false,
            pending_drift: None,
            pending_drift_main: None,
            tested_shas: std::collections::BTreeMap::new(),
        }
    }

    #[test]
    fn restart_keeps_continued_batches_and_requeues_those_stacked_on_lost_ones() {
        let mut state = QueueState::default();
        // 1 <- 2 <- 3 with the run of 1 lost; 4 <- 5 with 5 completed.
        for b in [
            batch(0, 1, None),
            batch(1, 2, Some(1)),
            batch(2, 3, Some(2)),
            batch(3, 4, None),
            BatchRun {
                completed_waiting_for_parent: true,
                ..batch(4, 5, Some(4))
            },
        ] {
            state.active_batches.insert(b.slot, b);
        }
        state.resume_after_restart(|b| b.id != 1 && b.id != 5);
        let kept: Vec<u64> = state.active_batches.values().map(|b| b.id).collect();
        assert_eq!(kept, [4, 5]);
        let mut requeued: Vec<_> = state.bisect_queue.into_iter().flatten().collect();
        requeued.sort_unstable();
        assert_eq!(requeued, [1, 2, 3]);
    }

    #[test]
    fn aging_allows_waiting_p2_to_overtake_fresh_p1() {
        let mut state = QueueState::default();
        state.candidates.insert(1, mk_pr(1, Priority::P2, 4, 0));
        state
            .candidates
            .insert(2, mk_pr(2, Priority::P1, 4, 260 * 60));

        let ordered = state.ordered_waiting(260 * 60, 2);
        assert_eq!(ordered[0].number, 1);
        assert_eq!(ordered[1].number, 2);
    }
}
