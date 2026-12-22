//! Inputs of the state machine ([`Event`]) and the side effects it asks adapters to run ([`Effect`]).

use serde::{Deserialize, Serialize};

use crate::drift::MainDriftInput;
use crate::state::RejectionReason;
use crate::types::{
    BatchId, CandidatePr, CommitSha, MergeStrategy, PrNumber, RunProfile, SlotId, UnixSecs,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Event {
    SyncCandidates {
        now: UnixSecs,
        main_sha: CommitSha,
        open_candidates: Vec<CandidatePr>,
    },
    BatchAssembled {
        now: UnixSecs,
        batch_id: BatchId,
        slot: SlotId,
        base_sha: CommitSha,
        tip_sha: CommitSha,
        included_prs: Vec<PrNumber>,
        noop_prs: Vec<PrNumber>,
        rejected_conflicts: Vec<(PrNumber, Vec<String>)>,
        profile: RunProfile,
    },
    MainDriftInspected {
        now: UnixSecs,
        slot: SlotId,
        batch_id: BatchId,
        new_main: CommitSha,
        input: MainDriftInput,
    },
    SlotFinished {
        now: UnixSecs,
        slot: SlotId,
        batch_id: BatchId,
        passed: bool,
        #[serde(default)]
        transient_infra_failure: bool,
        /// True when every extracted test failure in this failed run is a proven cross-batch `main-flake`
        /// (failed across >=2 unrelated batches whose diffs do not touch that test).
        #[serde(default)]
        main_flake_only: bool,
        /// Optional hold cooldown (seconds) before re-attempting held branches when `main_flake_only`
        /// is true and `main_flake_auto_quarantine` is false (`0` re-schedules immediately).
        #[serde(default)]
        main_flake_hold_secs: u64,
        log_tail: String,
    },
    BatchLanded {
        now: UnixSecs,
        batch_id: BatchId,
        new_main_sha: CommitSha,
        merged_prs: Vec<PrNumber>,
    },
    BatchLandFailedNonFastForward {
        now: UnixSecs,
        batch_id: BatchId,
        observed_main_sha: CommitSha,
        prs: Vec<PrNumber>,
    },
    /// Emitted when `Effect::AssembleBatch` fails (e.g. missing SHA fetch race, `index.lock`, or
    /// permanent unrelated-histories error), rolling back `state.assembling[slot]` cleanly.
    /// Failures are counted per `(PrNumber, head_sha)`: a multi-PR batch/shard failing twice splits
    /// into solo shards; a solo PR is rejected only after `MAX_CONSECUTIVE_ASSEMBLY_FAILS` permanent
    /// failures and is parked (never rejected) after repeated transient ones.
    BatchAssemblyFailed {
        now: UnixSecs,
        slot: SlotId,
        batch_id: BatchId,
        #[serde(default)]
        is_permanent: bool,
    },
    /// Emitted when `Effect::StartSlotRun` fails to launch on the runner backend (e.g. SSH/Docker error),
    /// rolling back `state.active_batches[slot]` and re-queuing any bisection shard.
    SlotStartFailed {
        now: UnixSecs,
        slot: SlotId,
        batch_id: BatchId,
    },
    /// Emitted when `Effect::StartSlotRun` launched successfully: proof that setup infrastructure
    /// works, which ends any [`InfraOutage`] and clears its shared backoff.
    ///
    /// [`InfraOutage`]: crate::InfraOutage
    SlotRunStarted {
        now: UnixSecs,
        slot: SlotId,
        batch_id: BatchId,
    },
    /// Emitted when `Effect::LandBatch` or `Effect::RestitchAndLand` encounters an adapter/network error,
    /// rolling back `state.landing_batches[batch_id]` and cancelling speculative children.
    BatchLandErrored { now: UnixSecs, batch_id: BatchId },
    /// Emitted when `origin` refuses a push with `! [remote rejected]`, rolling back `landing_batches`.
    /// `detail` is classified by [`classify_remote_rejection`]: `Policy` refusals only apply per-scope
    /// exponential backoff; `ContentAttributable` refusals bisect and reject a solo culprit.
    ///
    /// [`classify_remote_rejection`]: crate::classify_remote_rejection
    BatchLandRejectedByRemote {
        now: UnixSecs,
        batch_id: BatchId,
        detail: String,
    },
    /// Emitted when `Effect::RestitchAndLand` succeeded only by auto-resolving/regenerating files onto
    /// `new_base`, requiring a post-drift `FastVerify` run on `tip_sha` before landing on `main`.
    RestitchNeedsFastVerify {
        now: UnixSecs,
        batch_id: BatchId,
        new_base: CommitSha,
        tip_sha: CommitSha,
        prs: Vec<PrNumber>,
    },
    /// Emitted when `Forge::reject_pr` fails transiently so `locktender-core` retains the rejection in
    /// `pending_rejections` and retries on the next `SyncCandidates` tick instead of dropping it.
    /// `head_sha` is the one from `Effect::RejectPr`: a late event never pins a rejection onto a
    /// newer commit of the same PR.
    PrRejectionFailed {
        pr: PrNumber,
        head_sha: CommitSha,
        reason: RejectionReason,
    },
    /// Emitted when `Forge::reject_pr` succeeds, clearing the retry entry in `pending_rejections`
    /// for `head_sha` (a pending rejection of another SHA is kept).
    PrRejectionConfirmed { pr: PrNumber, head_sha: CommitSha },
    /// PRs that conflicted while `Effect::RestitchAndLand` rebuilt the batch: `(pr, head_sha that
    /// was restitched, conflicting files)`. A PR whose head moved on meanwhile stays queued.
    RestitchConflicted {
        now: UnixSecs,
        conflicts: Vec<(PrNumber, CommitSha, Vec<String>)>,
    },
    /// Write-ahead record of a linear landing, sent (and persisted) before the push of `new_tip`.
    LinearLandPrepared {
        batch_id: BatchId,
        new_tip: CommitSha,
        strategy: MergeStrategy,
        prs: Vec<PrNumber>,
    },
    /// Outcome of a prepared linear landing whose push result was lost (error or restart).
    LinearLandResolved { new_tip: CommitSha, landed: bool },
    /// The forge closed `pr` after its linear landing as `landed_tip`.
    PrFinalized { pr: PrNumber, landed_tip: CommitSha },
    /// The forge failed to close `pr`; it is retried with backoff on later `SyncCandidates`.
    PrFinalizeFailed {
        now: UnixSecs,
        pr: PrNumber,
        landed_tip: CommitSha,
    },
    /// Parks a verified green batch in persistent `state.policy_held_lands` when a `pre_land` `PolicyGate` denies.
    BatchHeldByPolicy {
        now: UnixSecs,
        batch_id: BatchId,
        expected_base: CommitSha,
        new_tip: CommitSha,
        merged_prs: Vec<PrNumber>,
    },
    /// Releases a `PolicyHeldLand` back into `Effect::LandBatch` once the `pre_land` `PolicyGate` allows.
    PolicyHoldReleased { now: UnixSecs, batch_id: BatchId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Effect {
    AssembleBatch {
        batch_id: BatchId,
        slot: SlotId,
        base_sha: CommitSha,
        /// Candidate pool ordered by priority; `locktender-git` greedily folds up to `max_prs`
        /// non-conflicting PRs so mid-pool conflicts automatically backfill to a full batch.
        candidates: Vec<CandidatePr>,
        max_prs: usize,
        profile: RunProfile,
    },
    StartSlotRun {
        slot: SlotId,
        batch_id: BatchId,
        base_sha: CommitSha,
        commit_sha: CommitSha,
        profile: RunProfile,
        #[serde(default)]
        scope: Option<String>,
        attempt: u32,
    },
    SettleNoopPrs {
        prs: Vec<PrNumber>,
    },
    CancelSlotRun {
        slot: SlotId,
        batch_id: BatchId,
    },
    InspectMainDrift {
        slot: SlotId,
        batch_id: BatchId,
        old_base: CommitSha,
        new_main: CommitSha,
        batch_tip: CommitSha,
        candidates: Vec<CandidatePr>,
        elapsed_ratio_pct: u8,
    },
    LandBatch {
        batch_id: BatchId,
        expected_base: CommitSha,
        new_tip: CommitSha,
        merged_prs: Vec<PrNumber>,
    },
    RestitchAndLand {
        batch_id: BatchId,
        new_base: CommitSha,
        candidates: Vec<CandidatePr>,
    },
    /// Rejects `pr` at `head_sha` (the SHA that was tested/settled); the adapter echoes `head_sha`
    /// back in `PrRejectionFailed` / `PrRejectionConfirmed`.
    RejectPr {
        pr: PrNumber,
        head_sha: CommitSha,
        reason: RejectionReason,
    },
    /// Closes `pr` on the forge: it landed as part of `landed_tip` through a linear `strategy`.
    FinalizeLandedPr {
        pr: PrNumber,
        landed_tip: CommitSha,
        strategy: MergeStrategy,
    },
    /// Operator-visible decision with no side effect beyond logging/auditing (e.g. a content-looking
    /// remote refusal not attributed for lack of evidence, an infra outage declared/cleared).
    Audit {
        kind: String,
        prs: Vec<PrNumber>,
        detail: String,
    },
}
