//! Pure, deterministic, I/O-free merge queue state machine, glob matcher, and monorepo scope router (`RFC 0002`, `RFC 0007`).
//!
//! Keep all network, Git, SQLite, and process execution out of this crate.

#[cfg(test)]
mod fuzz_tests;
pub mod glob;
pub mod scopes;

pub use glob::{path_matches_any, validate_glob_pattern};
pub use scopes::ProfileResourceReq;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

pub type PrNumber = u64;
pub type BatchId = u64;
pub type SlotId = u32;
pub type UnixSecs = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdapterError {
    Forge(String),
    Runner(String),
}

impl std::fmt::Display for AdapterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Forge(msg) => write!(f, "forge request failed: {msg}"),
            Self::Runner(msg) => write!(f, "runner execution failed: {msg}"),
        }
    }
}

impl std::error::Error for AdapterError {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CommitSha(pub String);

impl CommitSha {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<&str> for CommitSha {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Priority {
    /// Emergency lane: bypasses batching, runs on fast slot or preempts active batch.
    P0,
    /// Docs / config / safe-path fast-track: runs `fast_cmd` instead of full 20m suite.
    FastTrack,
    /// High priority unblocker; isolated from monster-sized PRs.
    P1,
    /// Standard ready PR (`mq:ready`).
    P2,
    /// Background / large refactor (`mq:low`).
    P3,
}

impl Priority {
    pub const fn base_weight(self) -> i64 {
        match self {
            Self::P0 => 10_000,
            Self::FastTrack => 5_000,
            Self::P1 => 1_000,
            Self::P2 => 500,
            Self::P3 => 100,
        }
    }

    pub const fn is_emergency(self) -> bool {
        matches!(self, Self::P0)
    }

    pub const fn uses_fast_profile(self) -> bool {
        matches!(self, Self::FastTrack)
    }

    pub fn effective_score(self, enqueued_at: UnixSecs, now: UnixSecs, aging_per_min: u32) -> i64 {
        let waited_mins = now.saturating_sub(enqueued_at) / 60;
        self.base_weight() + (waited_mins as i64) * i64::from(aging_per_min)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunProfile {
    Full,
    Fast,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SlotWarmth {
    Cold,
    Warm,
}

impl SlotWarmth {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cold => "cold",
            Self::Warm => "warm",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MainUpdatePolicy {
    Smart,
    FastReverify,
    Strict,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeStrategy {
    /// Two-parent `--no-ff` merge commit preserving `pr_head_sha` as second parent (default).
    #[default]
    NoFf,
    /// Single linear commit per PR (`-p <prev>`), preserving original PR head author.
    Squash,
    /// Worktree-free linear replay of each individual commit in `<merge_base>..<pr_head>`.
    Rebase,
}

impl MergeStrategy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NoFf => "no_ff",
            Self::Squash => "squash",
            Self::Rebase => "rebase",
        }
    }

    pub const fn preserves_second_parent(self) -> bool {
        matches!(self, Self::NoFf)
    }
}

fn default_conflict_resolver_timeout_secs() -> u64 {
    60
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConflictResolveStrategy {
    /// Restores a conflict-marker-free base tree and runs `cmd` inside the warm slot, enforcing
    /// that only files matching `paths` are modified before writing the merged commit tree.
    #[default]
    Regenerate,
    /// Resolves conflicted generated files in `bare.git` memory by keeping the queue/trunk (`lhs`) blob.
    Ours,
    /// Resolves conflicted generated files in `bare.git` memory by keeping the PR (`rhs`) blob.
    Theirs,
    /// Resolves conflicted generated files in `bare.git` memory via 3-way `git merge-file --union`.
    Union,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictResolverRule {
    pub name: String,
    pub paths: Vec<String>,
    #[serde(default)]
    pub strategy: ConflictResolveStrategy,
    #[serde(default)]
    pub cmd: Option<String>,
    #[serde(default = "default_conflict_resolver_timeout_secs")]
    pub timeout_secs: u64,
}

/// Returns `Some(file_to_rule_pairs)` iff **100%** of `conflicting_files` (non-empty) match at least
/// one configured `ConflictResolverRule`. If even one file is unmatched (e.g. hand-written source code),
/// returns `None` so the PR is rejected immediately as a genuine merge conflict.
pub fn match_conflict_resolvers<'a>(
    conflicting_files: &[String],
    resolvers: &'a [ConflictResolverRule],
) -> Option<Vec<(String, &'a ConflictResolverRule)>> {
    if conflicting_files.is_empty() || resolvers.is_empty() {
        return None;
    }
    let mut plan = Vec::with_capacity(conflicting_files.len());
    for file in conflicting_files {
        let matched = resolvers
            .iter()
            .find(|r| crate::glob::path_matches_any(file, &r.paths))?;
        plan.push((file.clone(), matched));
    }
    Some(plan)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConfig {
    pub max_batch_size: usize,
    pub batch_wait_secs: u64,
    pub aging_points_per_min: u32,
    pub monster_diff_files_threshold: usize,
    pub max_flaky_retries: u32,
    pub main_update_policy: MainUpdatePolicy,
    pub batch_slots: Vec<SlotId>,
    pub fast_slot: Option<SlotId>,
    pub expected_full_run_secs: u64,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            max_batch_size: 6,
            batch_wait_secs: 0,
            aging_points_per_min: 2,
            monster_diff_files_threshold: 40,
            max_flaky_retries: 1,
            main_update_policy: MainUpdatePolicy::Smart,
            batch_slots: vec![0, 1],
            fast_slot: Some(2),
            expected_full_run_secs: 20 * 60,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CandidatePr {
    pub number: PrNumber,
    pub title: String,
    pub head_sha: CommitSha,
    pub priority: Priority,
    pub changed_files_count: usize,
    pub enqueued_at: UnixSecs,
    /// Optional disjoint monorepo scope (`None` = `"global"` barrier/default queue).
    #[serde(default)]
    pub scope: Option<String>,
    /// Optional PR/branch author handle or email (used by human vs. agent conflict/rejection hooks).
    #[serde(default)]
    pub author: Option<String>,
    /// `true` when the PR originates from an external fork (or an unverified/deleted fork repo).
    /// Fork PRs MUST NEVER execute host-side `Regenerate` conflict resolvers.
    #[serde(default)]
    pub is_fork: bool,
}

impl CandidatePr {
    pub fn is_monster(&self, threshold: usize) -> bool {
        threshold > 0 && self.changed_files_count >= threshold
    }

    /// Isolates high-risk monster diffs (`>= monster_threshold` files) into solo batches
    /// so a large refactor failure never drags 5 healthy PRs into bisection, while keeping
    /// emergency (`P0`), `FastTrack` profiles, and distinct monorepo scopes strictly segregated.
    pub fn can_share_batch_with(&self, other: &Self, monster_threshold: usize) -> bool {
        if self.scope != other.scope {
            return false;
        }
        if self.priority.is_emergency() || other.priority.is_emergency() {
            return false;
        }
        if self.priority.uses_fast_profile() != other.priority.uses_fast_profile() {
            return false;
        }
        if self.is_monster(monster_threshold) || other.is_monster(monster_threshold) {
            return false;
        }
        true
    }
}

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

/// Attribution class of a `! [remote rejected]` push refusal (see [`classify_remote_rejection`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteRejectKind {
    /// The refusal names something inside the pushed commits (secret scanning / push protection,
    /// oversized files), so bisecting the batch isolates the PR that carries it.
    ContentAttributable,
    /// Repository-wide policy or infrastructure refusal (protected-branch hook, required status
    /// checks, ref lock contention, permissions, unknown text). Never attributed to any PR.
    Policy,
}

/// Classifies the remote's `! [remote rejected]` stderr. Only explicit per-content signals are
/// [`RemoteRejectKind::ContentAttributable`]; everything else (including unknown text) is
/// [`RemoteRejectKind::Policy`] so a repo-wide refusal can never reject innocent PRs.
///
/// Only server-authored text is inspected: `remote:` lines and the parenthesised reason of
/// `! [remote rejected] <src> -> <dst> (<reason>)` lines. Repository URLs (`To <url>`, `https://…`
/// tokens) and ref names (`refs/…`, the `<src> -> <dst>` part) are ignored, so a repository called
/// `secrets-service` or a branch called `fix-secret-rotation` never looks like content.
pub fn classify_remote_rejection(detail: &str) -> RemoteRejectKind {
    // Push protection / secret scanning (`GH009`, "Push cannot contain secrets", "Secrets
    // detected"), large-file refusals (`GH001`, "exceeds ... file size limit", "larger than the
    // allowed size").
    const CONTENT_PHRASES: &[&str] = &[
        "push protection",
        "push cannot contain secrets",
        "secret scanning",
        "secrets detected",
        "large files detected",
        "larger than the allowed size",
    ];
    const CONTENT_CODES: &[&str] = &["gh001", "gh009"];
    // `GH013` is a generic ruleset violation code: it names content only when no ref-level rule
    // (protected ref, PR-only, reviews, code owners, status checks, signatures, ...) is listed.
    const REF_POLICY_PHRASES: &[&str] = &[
        "protected ref",
        "protected branch",
        "pull request",
        "status check",
        "approving review",
        "review is required",
        "review required",
        "code owner",
        "codeowner",
        "verified signature",
        "signed",
        "merge commit",
        "merge queue",
        "required workflow",
        "linear history",
        "deployment",
        "being restricted",
        "hook declined",
        "lock ref",
        "failed to update ref",
        "permission",
        "denied",
        "not allowed",
    ];
    let mut text = String::with_capacity(detail.len());
    let mut codes: Vec<String> = Vec::new();
    for line in detail.lines() {
        let line = line.trim();
        let server_text = if line
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("remote:"))
        {
            &line[7..]
        } else if line.starts_with('!') {
            // `! [remote rejected] <src> -> <dst> (<reason>)`: ref names never contain spaces.
            match line
                .split_once("-> ")
                .and_then(|(_, dst)| dst.split_once(" ("))
            {
                Some((_, reason)) => reason,
                None => continue,
            }
        } else {
            continue;
        };
        for word in server_text.split_whitespace() {
            let bare = word.trim_matches(|c: char| !c.is_ascii_alphanumeric());
            if word.contains("://") || bare.starts_with("refs/") {
                continue;
            }
            if bare.len() == 5 && bare.get(..2).is_some_and(|p| p.eq_ignore_ascii_case("gh")) {
                codes.push(bare.to_ascii_lowercase());
            }
            text.extend(word.chars().map(|c| c.to_ascii_lowercase()));
            text.push(' ');
        }
    }
    let has = |phrase: &str| text.contains(phrase);
    let has_code = |code: &str| codes.iter().any(|c| c == code);
    let ruleset = has_code("gh013");
    if ruleset && REF_POLICY_PHRASES.iter().any(|p| has(p)) {
        return RemoteRejectKind::Policy;
    }
    if CONTENT_PHRASES.iter().any(|p| has(p))
        || CONTENT_CODES.iter().any(|c| has_code(c))
        || (has("exceeds") && has("file size limit"))
        || ruleset
    {
        return RemoteRejectKind::ContentAttributable;
    }
    RemoteRejectKind::Policy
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

/// Watchdog threshold (seconds) after which an unanswered `assembling` or `landing_batches`
/// transition is rolled back on the next `SyncCandidates` tick so a missed callback never wedges PRs.
const WEDGED_TRANSITION_TIMEOUT_SECS: u64 = 600;
/// Permanent assembly failures of a solo PR (same `head_sha`) before it is rejected.
const MAX_CONSECUTIVE_ASSEMBLY_FAILS: u32 = 5;
/// Assembly failures (any kind) of any member after which a multi-PR batch/shard splits into solos.
const ASSEMBLY_SPLIT_THRESHOLD: u32 = 2;
/// Transient assembly failures (same `head_sha`) after which a solo PR is parked.
const TRANSIENT_ASSEMBLY_PARK_THRESHOLD: u32 = 3;
const PARK_BASE_SECS: u64 = 60;
const PARK_MAX_SECS: u64 = 30 * 60;
/// Park cap for a PR whose content-looking remote refusal could not be attributed (no evidence).
const REMOTE_UNATTRIBUTED_PARK_MAX_SECS: u64 = 10 * 60;
/// Per-scope backoff after consecutive `RemoteRejectKind::Policy` refusals.
const REMOTE_POLICY_BACKOFF_SECS: [u64; 3] = [60, 180, 600];
/// Scope backoff after a solo content-attributable refusal before the solo re-verify.
const REMOTE_CONTENT_BACKOFF_SECS: u64 = 60;
/// Solo content-attributable refusals (same `head_sha`) before the PR is rejected.
const REMOTE_CONTENT_REJECT_THRESHOLD: u32 = 2;
/// Content-attributable refusal counts older than this are ignored.
const REMOTE_REJECT_COUNT_TTL_SECS: u64 = 24 * 60 * 60;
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
const OUTAGE_BENCH_MAX_SECS: u64 = 10 * 60;
const REJECT_RETRY_BASE_SECS: u64 = 30;
const REJECT_RETRY_MAX_SECS: u64 = 10 * 60;
const FINALIZE_RETRY_BASE_SECS: u64 = 30;
const FINALIZE_RETRY_MAX_SECS: u64 = 10 * 60;
/// Failed attempts to close a landed PR (about 16 hours of backoff) before giving up on it.
const MAX_FINALIZE_ATTEMPTS: u32 = 100;

/// `base * 2^(attempt-1)`, capped at `max` (`attempt` is 1-based).
fn exp_backoff_secs(base: u64, attempt: u32, max: u64) -> u64 {
    base.saturating_mul(1u64 << attempt.saturating_sub(1).min(20))
        .min(max)
}

/// Pure deterministic state transition function.
pub fn step(state: &mut QueueState, event: Event, config: &QueueConfig) -> Vec<Effect> {
    let mut effects = Vec::new();

    match event {
        Event::SyncCandidates {
            now,
            main_sha,
            open_candidates,
        } => {
            reap_wedged_transitions(state, now, &mut effects);
            sync_open_candidates(state, now, open_candidates, &mut effects);
            emit_due_finalizations(state, now, &mut effects);
            handle_main_update(state, now, &main_sha, config, &mut effects);
            schedule_slots(state, now, config, &mut effects);
        }
        Event::BatchAssembled {
            now,
            batch_id,
            slot,
            base_sha,
            tip_sha,
            included_prs,
            noop_prs,
            rejected_conflicts,
            profile,
        } => {
            let Some(meta) = state.assembling.remove(&slot) else {
                return effects;
            };
            if meta.id != batch_id {
                state.assembling.insert(slot, meta);
                return effects;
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
                        &mut effects,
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
                schedule_slots(state, now, config, &mut effects);
                return effects;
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
                schedule_slots(state, now, config, &mut effects);
                return effects;
            }

            if !included_prs.is_empty() {
                for pr in &included_prs {
                    state.assembly_fail_counts.remove(pr);
                }
                let ok_scope_key =
                    scope_backoff_key(meta.scope.as_deref(), profile == RunProfile::Fast);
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

            schedule_slots(state, now, config, &mut effects);
        }
        Event::MainDriftInspected {
            now,
            slot,
            batch_id,
            new_main,
            input,
        } => {
            if state.main_sha.is_none() {
                state.main_sha = Some(new_main.clone());
            }
            let Some(current) = state.active_batches.get(&slot).cloned() else {
                return effects;
            };
            if current.id != batch_id {
                return effects;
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
                return effects;
            }

            match classify_main_drift(&input, config.main_update_policy) {
                MainDriftDecision::CancelAndEjectConflicting { eject } => {
                    abort_batch_and_children(state, slot, &mut effects);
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
                                &mut effects,
                            );
                        }
                    }
                    schedule_slots(state, now, config, &mut effects);
                }
                MainDriftDecision::CancelAndRebuild => {
                    abort_batch_and_children(state, slot, &mut effects);
                    schedule_slots(state, now, config, &mut effects);
                }
                MainDriftDecision::ContinueThenFastVerify => {
                    // If this batch ALREADY finished its test run (e.g. speculative child or drift before finish),
                    // launch the 1-min FastVerify immediately instead of waiting for a non-existent process exit!
                    if current.completed_waiting_for_parent {
                        state.active_batches.remove(&slot);
                        dispatch_post_drift_fast_verify(
                            state,
                            now,
                            slot,
                            new_main,
                            &current,
                            &mut effects,
                        );
                        schedule_slots(state, now, config, &mut effects);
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
                            cancel_speculative_children(state, current.id, &mut effects);
                        }
                        schedule_slots(state, now, config, &mut effects);
                    } else if let Some(b) = state.active_batches.get_mut(&slot) {
                        b.pending_drift = Some(PendingDriftAction::RebaseAndLand);
                        b.pending_drift_main = Some(new_main);
                    }
                }
            }
        }
        Event::SlotFinished {
            now,
            slot,
            batch_id,
            passed,
            transient_infra_failure,
            main_flake_only,
            main_flake_hold_secs,
            log_tail,
        } => {
            let Some(mut finished) = state.active_batches.remove(&slot) else {
                return effects;
            };
            if finished.id != batch_id {
                state.active_batches.insert(slot, finished);
                return effects;
            }
            // The batch actually ran: its PRs' transient setup-failure evidence and parks are cleared.
            for pr in &finished.prs {
                state.assembly_transient_fail_counts.remove(pr);
                state.parked_prs.remove(pr);
            }
            note_infra_healthy(state, finished.started_at, &mut effects);

            if passed {
                if !all_tested_shas_current(state, &finished) {
                    cancel_speculative_children(state, finished.id, &mut effects);
                    schedule_slots(state, now, config, &mut effects);
                    return effects;
                }
                // Speculative child finished ahead of its parent batch: hold until parent finishes
                // ALL stages (including `landing_batches` and `policy_held_lands`!).
                if let Some(parent_id) = finished.speculative_parent {
                    if is_batch_in_pipeline(state, parent_id) {
                        finished.completed_waiting_for_parent = true;
                        state.active_batches.insert(slot, finished);
                        return effects;
                    }
                    // Parent left the pipeline without landing (otherwise `BatchLanded` clears `speculative_parent`).
                    // Never land or restitch onto an unlanded parent tip!
                    cancel_speculative_children(state, finished.id, &mut effects);
                    schedule_slots(state, now, config, &mut effects);
                    return effects;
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
                    dispatch_post_drift_fast_verify(
                        state,
                        now,
                        slot,
                        current_main,
                        &finished,
                        &mut effects,
                    );
                    schedule_slots(state, now, config, &mut effects);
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
                        schedule_slots(state, now, config, &mut effects);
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
                        schedule_slots(state, now, config, &mut effects);
                    }
                }
                return effects;
            }

            // Known `main-flake` guard: when every failure in this batch is an established
            // cross-batch trunk defect/flake on `main`, NEVER bisect and NEVER reject innocent
            // branches! Keep them queued in `state.candidates` (either re-running immediately
            // when `main_flake_auto_quarantine` is active, or holding for `main_flake_hold_secs`
            // until a fix branch arrives or `main` advances).
            if main_flake_only {
                cancel_speculative_children(state, finished.id, &mut effects);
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
                schedule_slots(state, now, config, &mut effects);
                return effects;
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
                return effects;
            }

            // Retries exhausted: record deterministic failure set for complement deduction,
            // and cancel any speculative child stacked on this failed batch.
            if !finished.is_bisect_shard && finished.prs.len() >= 2 {
                let bug_set: BTreeSet<PrNumber> = finished.prs.iter().copied().collect();
                if !state.proven_bug_sets.contains(&bug_set) {
                    state.proven_bug_sets.push(bug_set);
                }
            }
            cancel_speculative_children(state, finished.id, &mut effects);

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
                        &mut effects,
                    );
                }
            } else if finished.prs.len() >= 2 {
                let mid = finished.prs.len() / 2;
                let left = finished.prs[..mid].to_vec();
                let right = finished.prs[mid..].to_vec();
                state.bisect_queue.push_back(left);
                state.bisect_queue.push_back(right);
            }

            schedule_slots(state, now, config, &mut effects);
        }
        Event::BatchLanded {
            now,
            batch_id,
            new_main_sha,
            merged_prs,
        } => {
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
            mark_linear_land_landed(state, &new_main_sha, &mut effects);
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
            note_infra_healthy(state, now, &mut effects);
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
            invalidate_stale_policy_holds(state, &new_main_sha, &mut effects);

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
                .filter(|(_, b)| {
                    b.speculative_parent == Some(batch_id) || b.base_sha == new_main_sha
                })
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
                        cancel_speculative_children(state, done_child.id, &mut effects);
                    }
                }
            }

            // Force drift inspection across all remaining active batches whose base != new_main_sha
            // (including a completed speculative child whose parent restitched onto a FastTrack/P0 commit!).
            inspect_drifted_batches(state, now, &new_main_sha, config, &mut effects);
            schedule_slots(state, now, config, &mut effects);
        }
        Event::BatchLandFailedNonFastForward {
            now,
            batch_id,
            observed_main_sha,
            ..
        } => {
            state.landing_batches.remove(&batch_id);
            state.landing_batch_shas.remove(&batch_id);
            state.landing_started_at.remove(&batch_id);
            state.policy_held_lands.remove(&batch_id);
            cancel_speculative_children(state, batch_id, &mut effects);
            handle_main_update(state, now, &observed_main_sha, config, &mut effects);
            schedule_slots(state, now, config, &mut effects);
        }
        Event::BatchAssemblyFailed {
            now,
            slot,
            batch_id,
            is_permanent,
        } => {
            if state
                .assembling
                .get(&slot)
                .is_some_and(|a| a.id == batch_id)
                && let Some(removed) = state.assembling.remove(&slot)
            {
                handle_batch_setup_failure(state, now, removed, is_permanent, &mut effects);
            }
        }
        Event::SlotStartFailed {
            now,
            slot,
            batch_id,
        } => {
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
                handle_batch_setup_failure(state, now, setup, false, &mut effects);
            }
        }
        Event::SlotRunStarted {
            now,
            slot,
            batch_id,
        } => {
            if let Some(run) = state.active_batches.get(&slot).filter(|b| b.id == batch_id) {
                for pr in &run.prs {
                    state.assembly_transient_fail_counts.remove(pr);
                }
            }
            if note_infra_healthy(state, now, &mut effects) {
                schedule_slots(state, now, config, &mut effects);
            }
        }
        Event::BatchLandErrored { now: _, batch_id } => {
            state.landing_batches.remove(&batch_id);
            state.landing_batch_shas.remove(&batch_id);
            state.landing_started_at.remove(&batch_id);
            state.policy_held_lands.remove(&batch_id);
            cancel_speculative_children(state, batch_id, &mut effects);
        }
        Event::BatchLandRejectedByRemote {
            now,
            batch_id,
            detail,
        } => {
            // A refusal for a batch that is no longer landing (watchdog-reaped, all PRs closed, or a
            // duplicate) carries no lane or PR to attribute it to: ignore it entirely.
            let Some(prs) = state.landing_batches.remove(&batch_id) else {
                return effects;
            };
            let saved_shas = state
                .landing_batch_shas
                .remove(&batch_id)
                .unwrap_or_default();
            state.landing_started_at.remove(&batch_id);
            state.policy_held_lands.remove(&batch_id);
            cancel_speculative_children(state, batch_id, &mut effects);

            // The lane comes from the batch's still-open PRs; with all of them closed nothing will
            // retry this push, so there is nothing to back off.
            let open_prs: Vec<&CandidatePr> = prs
                .iter()
                .filter_map(|pr| state.candidates.get(pr))
                .collect();
            let Some(first) = open_prs.first() else {
                return effects;
            };
            let is_fast = open_prs.iter().all(|c| c.priority.uses_fast_profile());
            let sk = scope_backoff_key(first.scope.as_deref(), is_fast);
            // Only PRs still open at the pushed SHA are content evidence; a PR that pushed a new
            // head meanwhile simply re-queues with untested content.
            let active_prs: Vec<PrNumber> = open_prs
                .iter()
                .filter(|c| {
                    saved_shas
                        .get(&c.number)
                        .is_none_or(|pushed| *pushed == c.head_sha)
                })
                .map(|c| c.number)
                .collect();

            if classify_remote_rejection(&detail) == RemoteRejectKind::Policy {
                // Repo-wide policy / infra refusal (hook declined, protected branch, ref lock, ...):
                // nothing attributes it to any PR -> never bisect, never count, never reject. Back off
                // only this scope (60s -> 180s -> 600s) until `main` advances or a push succeeds.
                let strikes = state
                    .scope_land_backoff_strikes
                    .entry(sk.clone())
                    .or_insert(0);
                *strikes = strikes.saturating_add(1);
                let idx = (*strikes as usize - 1).min(REMOTE_POLICY_BACKOFF_SECS.len() - 1);
                state
                    .scope_land_backoff_until
                    .insert(sk, now.saturating_add(REMOTE_POLICY_BACKOFF_SECS[idx]));
                return effects;
            }
            if active_prs.is_empty() {
                return effects;
            }
            // Content-looking refusal: remember who was in it, so any later successful push proves
            // the remote accepts pushes without them (see `remote_accept_evidence`).
            for pr in &active_prs {
                state.remote_accept_evidence.entry(*pr).or_insert(false);
            }
            if active_prs.len() > 1 {
                // Content-attributable refusal (e.g. secret push protection on one PR): bisect so the
                // culprit is isolated while innocent siblings land. The halves are ordinary bisect
                // shards, so they honor any active scope backoff in `schedule_slots`.
                let mid = active_prs.len() / 2;
                let left = active_prs[..mid].to_vec();
                let right = active_prs[mid..].to_vec();
                state.bisect_queue.push_front(right);
                state.bisect_queue.push_front(left);
            } else {
                let pr = active_prs[0];
                let sha = saved_shas
                    .get(&pr)
                    .cloned()
                    .or_else(|| state.candidates.get(&pr).map(|c| c.head_sha.clone()))
                    .unwrap_or_else(|| CommitSha(String::new()));
                let fresh = state
                    .remote_reject_at
                    .get(&pr)
                    .is_some_and(|&at| now.saturating_sub(at) <= REMOTE_REJECT_COUNT_TTL_SECS);
                let count = match state.remote_reject_counts.get(&pr) {
                    Some((prev_sha, n)) if fresh && *prev_sha == sha => n.saturating_add(1),
                    _ => 1,
                };
                let accepted_without_pr = state.remote_accept_evidence.get(&pr) == Some(&true);
                if count >= REMOTE_CONTENT_REJECT_THRESHOLD && accepted_without_pr {
                    // Repeated content refusal on the same solo PR SHA while another push landed
                    // since its previous refusal -> attribute & reject PR!
                    state.remote_reject_counts.remove(&pr);
                    state.remote_reject_at.remove(&pr);
                    state.remote_accept_evidence.remove(&pr);
                    reject_pr(
                        state,
                        pr,
                        now,
                        RejectionReason::CiFailed {
                            log_tail: format!("remote rejected pushed content: {detail}"),
                        },
                        &mut effects,
                    );
                } else if count >= REMOTE_CONTENT_REJECT_THRESHOLD {
                    // Nothing has landed since this PR's previous refusal, so a repo-wide hook whose
                    // message merely looks content-specific cannot be ruled out: never reject on that.
                    // Keep the count and hold only this PR (60s doubling per refusal, capped at 10min;
                    // even a `P0` waits) so the rest of its lane keeps landing and can produce that
                    // evidence; the first push that lands releases it, and its next refusal rejects it.
                    state.remote_reject_counts.insert(pr, (sha.clone(), count));
                    state.remote_reject_at.insert(pr, now);
                    state.remote_accept_evidence.insert(pr, false);
                    let holds = count - (REMOTE_CONTENT_REJECT_THRESHOLD - 1);
                    let wait =
                        exp_backoff_secs(PARK_BASE_SECS, holds, REMOTE_UNATTRIBUTED_PARK_MAX_SECS);
                    hold_pr(
                        state,
                        pr,
                        ParkedPr {
                            head_sha: sha,
                            until: now.saturating_add(wait),
                            parks: holds,
                            solo_shard: true,
                        },
                    );
                    effects.push(Effect::Audit {
                        kind: "remote_content_rejection_unattributed".into(),
                        prs: vec![pr],
                        detail: format!(
                            "PR #{pr} refused {count}x by the remote with a content-looking message, but no other push has landed since its previous refusal; not rejecting, holding it {wait}s: {detail}"
                        ),
                    });
                } else {
                    // First solo refusal: keep the PR isolated as a solo shard (so it is never
                    // re-batched with innocent PRs) and back off this scope before re-verifying once.
                    state.remote_reject_counts.insert(pr, (sha, count));
                    state.remote_reject_at.insert(pr, now);
                    // Evidence must be fresh: only a push landing after THIS refusal counts.
                    state.remote_accept_evidence.insert(pr, false);
                    state.bisect_queue.push_front(vec![pr]);
                    state
                        .scope_land_backoff_until
                        .insert(sk, now.saturating_add(REMOTE_CONTENT_BACKOFF_SECS));
                }
            }
        }
        Event::RestitchNeedsFastVerify {
            now,
            batch_id,
            new_base,
            tip_sha,
            prs,
        } => {
            let saved_shas = state
                .landing_batch_shas
                .remove(&batch_id)
                .unwrap_or_default();
            state.landing_batches.remove(&batch_id);
            state.landing_started_at.remove(&batch_id);
            state.policy_held_lands.remove(&batch_id);
            cancel_speculative_children(state, batch_id, &mut effects);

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
                schedule_slots(state, now, config, &mut effects);
            }
        }
        Event::PrRejectionFailed {
            pr,
            head_sha,
            reason,
        } => {
            // Only the SHA that was actually rejected (still settled at exactly that SHA) may be
            // retried. If the PR pushed a new head (or was re-enqueued, or a newer head landed)
            // meanwhile, the stale rejection is dropped instead of being pinned onto another commit.
            if state.settled_prs.get(&pr) == Some(&head_sha) {
                state.settled_prs.remove(&pr);
                state.settled_at.remove(&pr);
                state.pending_rejections.insert(pr, (head_sha, reason));
            }
        }
        Event::PrRejectionConfirmed { pr, head_sha } => {
            if state
                .pending_rejections
                .get(&pr)
                .is_some_and(|(sha, _)| *sha == head_sha)
            {
                state.pending_rejections.remove(&pr);
                state.pending_rejection_retry.remove(&pr);
            }
        }
        Event::RestitchConflicted { now, conflicts } => {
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
                        &mut effects,
                    );
                }
            }
        }
        Event::LinearLandPrepared {
            batch_id,
            new_tip,
            strategy,
            prs,
        } => {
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
        Event::LinearLandResolved { new_tip, landed } => {
            if landed {
                mark_linear_land_landed(state, &new_tip, &mut effects);
            } else {
                state
                    .pending_finalizations
                    .retain(|_, p| p.landed || p.landed_tip != new_tip);
            }
        }
        Event::PrFinalized { pr, landed_tip } => {
            if state
                .pending_finalizations
                .get(&pr)
                .is_some_and(|p| p.landed_tip == landed_tip)
            {
                state.pending_finalizations.remove(&pr);
            }
        }
        Event::PrFinalizeFailed {
            now,
            pr,
            landed_tip,
        } => {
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
        Event::BatchHeldByPolicy {
            now,
            batch_id,
            expected_base,
            new_tip,
            merged_prs,
        } => {
            state.landing_batches.remove(&batch_id);
            state.landing_started_at.remove(&batch_id);
            let merged_shas = state
                .landing_batch_shas
                .remove(&batch_id)
                .unwrap_or_else(|| {
                    merged_prs
                        .iter()
                        .filter_map(|pr| {
                            state.candidates.get(pr).map(|c| (*pr, c.head_sha.clone()))
                        })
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
                cancel_speculative_children(state, batch_id, &mut effects);
                schedule_slots(state, now, config, &mut effects);
            }
        }
        Event::PolicyHoldReleased { now, batch_id } => {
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
                    cancel_speculative_children(state, held.batch_id, &mut effects);
                    schedule_slots(state, now, config, &mut effects);
                }
            }
        }
    }

    effects
}

/// The push of `landed_tip` is proven: its PRs may now be closed on the forge.
fn mark_linear_land_landed(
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
fn emit_due_finalizations(state: &QueueState, now: UnixSecs, effects: &mut Vec<Effect>) {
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

fn all_tested_shas_current(state: &QueueState, batch: &BatchRun) -> bool {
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

fn record_landing_start(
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

fn record_landing_start_from_batch(state: &mut QueueState, batch: &BatchRun, now: UnixSecs) {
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

fn is_batch_in_pipeline(state: &QueueState, batch_id: BatchId) -> bool {
    state.active_batches.values().any(|b| b.id == batch_id)
        || state.assembling.values().any(|b| b.id == batch_id)
        || state.landing_batches.contains_key(&batch_id)
        || state.policy_held_lands.contains_key(&batch_id)
}

fn invalidate_stale_policy_holds(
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

/// Rolls back a batch whose setup failed before CI produced a verdict: `BatchAssemblyFailed`, a
/// watchdog-reaped assembly, or `SlotStartFailed`. Failures are counted per `(PrNumber, head_sha)`
/// for every PR in the pool so each path re-queues an unchanged batch/shard only a bounded number
/// of times:
/// - multi-PR batch/shard whose members reached `ASSEMBLY_SPLIT_THRESHOLD` failures -> solo shards;
/// - solo PR with `MAX_CONSECUTIVE_ASSEMBLY_FAILS` permanent failures -> rejected;
/// - solo PR with `TRANSIENT_ASSEMBLY_PARK_THRESHOLD` transient failures -> parked (never rejected),
///   lifting the scope backoff so the rest of the scope proceeds while it is parked.
fn handle_batch_setup_failure(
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
fn note_infra_healthy(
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
fn release_exhausted_outage_bench(state: &mut QueueState, now: UnixSecs) {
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
fn infra_outage_holds(state: &QueueState, now: UnixSecs, lane: Option<&str>) -> bool {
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
fn hold_pr(state: &mut QueueState, pr: PrNumber, park: ParkedPr) {
    state.parked_prs.insert(pr, park);
    for shard in &mut state.bisect_queue {
        shard.retain(|p| *p != pr);
    }
    state.bisect_queue.retain(|s| !s.is_empty());
}

/// A PR whose park (`ParkedPr::solo_shard`) ended at the same `head_sha` re-enters as a solo
/// bisect shard, so a suspect never rejoins (and breaks) a batch of innocent PRs.
fn requeue_unparked_solo_shards(state: &mut QueueState, now: UnixSecs) {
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

fn reap_wedged_transitions(state: &mut QueueState, now: UnixSecs, effects: &mut Vec<Effect>) {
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

/// Settles open `pr` as rejected at its current `head_sha` and emits [`Effect::RejectPr`] for
/// exactly that SHA (a PR that already left the queue is not rejected).
fn reject_pr(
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

fn dispatch_post_drift_fast_verify(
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

fn collect_candidates(map: &BTreeMap<PrNumber, CandidatePr>, prs: &[PrNumber]) -> Vec<CandidatePr> {
    prs.iter().filter_map(|p| map.get(p).cloned()).collect()
}

fn sync_open_candidates(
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

fn handle_main_update(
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

fn inspect_drifted_batches(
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

fn abort_batch_and_children(state: &mut QueueState, slot: SlotId, effects: &mut Vec<Effect>) {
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

fn cancel_speculative_children(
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

fn schedule_slots(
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

fn shard_is_fast(state: &QueueState, shard: &[PrNumber]) -> bool {
    let cands = collect_candidates(&state.candidates, shard);
    !cands.is_empty() && cands.iter().all(|c| c.priority.uses_fast_profile())
}

fn shard_scope(state: &QueueState, shard: &[PrNumber]) -> Option<String> {
    shard
        .first()
        .and_then(|id| state.candidates.get(id))
        .and_then(|c| c.scope.clone())
}

fn scope_has_bisect_shards(state: &QueueState, target_scope: &Option<String>) -> bool {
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

fn scope_is_in_flight(state: &QueueState, target_scope: &Option<String>) -> bool {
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

fn any_scoped_batch_in_flight(state: &QueueState) -> bool {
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
fn scope_backoff_key(scope: Option<&str>, is_fast: bool) -> String {
    match (is_fast, scope) {
        (true, _) => "lane:fast".to_owned(),
        (false, None) => "lane:global".to_owned(),
        (false, Some(name)) => format!("scope:{name}"),
    }
}

/// `true` while the lane has an active remote-refusal (`! [remote rejected]`) backoff.
fn land_backed_off(state: &QueueState, now: UnixSecs, scope: Option<&str>, is_fast: bool) -> bool {
    state
        .scope_land_backoff_until
        .get(&scope_backoff_key(scope, is_fast))
        .is_some_and(|&until| now < until)
}

fn scope_is_backed_off(
    state: &QueueState,
    now: UnixSecs,
    scope: Option<&str>,
    is_fast: bool,
) -> bool {
    let key = scope_backoff_key(scope, is_fast);
    infra_outage_holds(state, now, Some(&key)) || lane_backoff_holds(state, now, &key)
}

/// `true` while `key`'s lane has an active remote-refusal or assembly backoff (not the outage's).
fn lane_backoff_holds(state: &QueueState, now: UnixSecs, key: &str) -> bool {
    state
        .scope_land_backoff_until
        .get(key)
        .is_some_and(|&until| now < until)
        || state
            .scope_assembly_backoff_until
            .get(key)
            .is_some_and(|&until| now < until)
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
mod tests {
    use super::*;

    fn linear_landing(state: &mut QueueState, cfg: &QueueConfig) {
        state.candidates.insert(1, mk_pr(1, Priority::P2, 1, 0));
        let _ = step(
            state,
            Event::LinearLandPrepared {
                batch_id: 7,
                new_tip: "tip".into(),
                strategy: MergeStrategy::Squash,
                prs: vec![1],
            },
            cfg,
        );
    }

    fn sync(
        state: &mut QueueState,
        now: UnixSecs,
        open: Vec<CandidatePr>,
        cfg: &QueueConfig,
    ) -> Vec<Effect> {
        step(
            state,
            Event::SyncCandidates {
                now,
                main_sha: "tip".into(),
                open_candidates: open,
            },
            cfg,
        )
    }

    fn finalizes(effects: &[Effect]) -> bool {
        effects
            .iter()
            .any(|e| matches!(e, Effect::FinalizeLandedPr { pr: 1, .. }))
    }

    #[test]
    fn failed_close_of_a_squashed_pr_is_retried_with_backoff_until_confirmed() {
        let cfg = QueueConfig::default();
        let mut state = QueueState::default();
        linear_landing(&mut state, &cfg);
        let landed = step(
            &mut state,
            Event::BatchLanded {
                now: 100,
                batch_id: 7,
                new_main_sha: "tip".into(),
                merged_prs: vec![1],
            },
            &cfg,
        );
        assert!(finalizes(&landed));
        let _ = step(
            &mut state,
            Event::PrFinalizeFailed {
                now: 100,
                pr: 1,
                landed_tip: "tip".into(),
            },
            &cfg,
        );
        // The label is already gone, so the PR is no longer listed; its close must survive that.
        assert!(!finalizes(&sync(&mut state, 101, vec![], &cfg)));
        assert!(finalizes(&sync(&mut state, 130, vec![], &cfg)));
        let _ = step(
            &mut state,
            Event::PrFinalized {
                pr: 1,
                landed_tip: "tip".into(),
            },
            &cfg,
        );
        assert!(!finalizes(&sync(&mut state, 5_000, vec![], &cfg)));
    }

    #[test]
    fn lost_push_result_is_resolved_before_the_pr_can_be_queued_again() {
        let cfg = QueueConfig::default();
        let mut state = QueueState::default();
        linear_landing(&mut state, &cfg);
        let mut not_landed = state.clone();

        let resolved = step(
            &mut state,
            Event::LinearLandResolved {
                new_tip: "tip".into(),
                landed: true,
            },
            &cfg,
        );
        assert!(finalizes(&resolved));
        let _ = sync(&mut state, 200, vec![mk_pr(1, Priority::P2, 1, 0)], &cfg);
        assert!(
            !state.candidates.contains_key(&1),
            "a landed PR must not run again"
        );

        let mut newer = mk_pr(1, Priority::P2, 1, 0);
        newer.head_sha = "newer".into();
        assert!(!finalizes(&sync(&mut state, 210, vec![newer], &cfg)));
        assert!(
            state.candidates.contains_key(&1),
            "new work stays open and queued"
        );

        let dropped = step(
            &mut not_landed,
            Event::LinearLandResolved {
                new_tip: "tip".into(),
                landed: false,
            },
            &cfg,
        );
        assert!(!finalizes(&dropped));
        assert!(not_landed.pending_finalizations.is_empty());
        assert!(not_landed.candidates.contains_key(&1));
    }

    #[test]
    fn restitch_conflict_rejects_only_the_head_that_was_restitched() {
        let cfg = QueueConfig::default();
        let mut state = QueueState::default();
        state.candidates.insert(1, mk_pr(1, Priority::P2, 1, 0));
        state.candidates.insert(2, mk_pr(2, Priority::P2, 1, 0));
        let effects = step(
            &mut state,
            Event::RestitchConflicted {
                now: 50,
                conflicts: vec![
                    (1, "sha-1".into(), vec!["a.rs".into()]),
                    (2, "sha-stale".into(), vec!["a.rs".into()]),
                ],
            },
            &cfg,
        );
        assert!(matches!(
            effects.as_slice(),
            [Effect::RejectPr { pr: 1, .. }]
        ));
        assert_eq!(state.settled_prs.get(&1), Some(&"sha-1".into()));
        assert!(state.candidates.contains_key(&2));
    }

    fn mk_pr(
        number: PrNumber,
        priority: Priority,
        files: usize,
        enqueued_at: UnixSecs,
    ) -> CandidatePr {
        CandidatePr {
            number,
            title: format!("PR #{number}"),
            head_sha: CommitSha(format!("sha-{number}")),
            priority,
            changed_files_count: files,
            enqueued_at,
            scope: None,
            author: None,
            is_fork: false,
        }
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

    #[test]
    fn monster_diff_runs_isolated_from_both_p1_and_regular_p2() {
        let small_p1 = mk_pr(10, Priority::P1, 3, 100);
        let regular_p2 = mk_pr(11, Priority::P2, 4, 100);
        let monster_p2 = mk_pr(12, Priority::P2, 65, 100);
        assert!(!small_p1.can_share_batch_with(&monster_p2, 40));
        assert!(!regular_p2.can_share_batch_with(&monster_p2, 40));
        assert!(small_p1.can_share_batch_with(&regular_p2, 40));
    }

    #[test]
    fn complement_deduction_skips_redundant_retry_on_sole_remaining_suspect() {
        let cfg = QueueConfig {
            max_batch_size: 2,
            max_flaky_retries: 1,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 10,
                main_sha: "m0".into(),
                open_candidates: vec![mk_pr(1, Priority::P2, 1, 10), mk_pr(2, Priority::P2, 1, 11)],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 11,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "t12".into(),
                included_prs: vec![1, 2],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        // Fail #1 (retry) + Fail #2 (bisect into [1] on slot 0 and [2] on slot 1, recording {1, 2} bug set).
        let _ = step(
            &mut state,
            Event::SlotFinished {
                now: 20,
                slot: 0,
                batch_id: 1,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "err".into(),
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::SlotFinished {
                now: 30,
                slot: 0,
                batch_id: 1,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "err".into(),
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 31,
                batch_id: 2,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "t1".into(),
                included_prs: vec![1],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 31,
                batch_id: 3,
                slot: 1,
                base_sha: "m0".into(),
                tip_sha: "t2".into(),
                included_prs: vec![2],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        // PR #1 passes and lands -> narrows proven bug set {1, 2} down to sole suspect {2}!
        let _ = step(
            &mut state,
            Event::SlotFinished {
                now: 40,
                slot: 0,
                batch_id: 2,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: String::new(),
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchLanded {
                now: 41,
                batch_id: 2,
                new_main_sha: "t1".into(),
                merged_prs: vec![1],
            },
            &cfg,
        );
        assert!(state.is_proven_sole_suspect(2));

        // Now PR #2 fails once on slot 1 -> rejected immediately with ZERO wasted retry!
        let eff = step(
            &mut state,
            Event::SlotFinished {
                now: 45,
                slot: 1,
                batch_id: 3,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "broken".into(),
            },
            &cfg,
        );
        assert!(
            eff.iter()
                .any(|e| matches!(e, Effect::RejectPr { pr: 2, .. }))
        );
    }

    #[test]
    fn completed_speculative_child_restitches_immediately_when_parent_drifted_onto_docs() {
        let cfg = QueueConfig {
            max_batch_size: 2,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let prs = (1..=4).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 10,
                main_sha: "m0".into(),
                open_candidates: prs,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 11,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "t_a".into(),
                included_prs: vec![1, 2],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 12,
                batch_id: 2,
                slot: 1,
                base_sha: "t_a".into(),
                tip_sha: "t_b".into(),
                included_prs: vec![3, 4],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        // Speculative child finishes early and waits for parent.
        let _ = step(
            &mut state,
            Event::SlotFinished {
                now: 50,
                slot: 1,
                batch_id: 2,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: String::new(),
            },
            &cfg,
        );

        // Suppose parent restitched onto a docs update and landed at `t_a_rebased != t_a`!
        let eff = step(
            &mut state,
            Event::BatchLanded {
                now: 60,
                batch_id: 1,
                new_main_sha: "t_a_rebased".into(),
                merged_prs: vec![1, 2],
            },
            &cfg,
        );
        assert!(eff.iter().any(|e| matches!(
            e,
            Effect::InspectMainDrift {
                slot: 1,
                batch_id: 2,
                ..
            }
        )));

        // Drift inspection reports only fast-track docs changed -> child restitches and lands with 0 extra CI runs!
        let eff = step(
            &mut state,
            Event::MainDriftInspected {
                now: 61,
                slot: 1,
                batch_id: 2,
                new_main: "t_a_rebased".into(),
                input: MainDriftInput {
                    has_git_conflict: false,
                    conflicting_prs: vec![],
                    touched_global_trigger: false,
                    paths_overlap: false,
                    main_only_touched_fast_paths: true,
                    elapsed_ratio_pct: 100,
                },
            },
            &cfg,
        );
        assert!(
            eff.iter()
                .any(|e| matches!(e, Effect::RestitchAndLand { batch_id: 2, .. }))
        );
    }

    #[test]
    fn speculative_slot_1_stacks_on_slot_0_and_auto_lands_when_parent_lands() {
        let cfg = QueueConfig {
            max_batch_size: 2,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let prs = vec![
            mk_pr(1, Priority::P2, 2, 10),
            mk_pr(2, Priority::P2, 2, 11),
            mk_pr(3, Priority::P2, 2, 12),
            mk_pr(4, Priority::P2, 2, 13),
        ];

        let eff = step(
            &mut state,
            Event::SyncCandidates {
                now: 20,
                main_sha: "m0".into(),
                open_candidates: prs,
            },
            &cfg,
        );
        assert_eq!(eff.len(), 1);
        assert!(matches!(
            &eff[0],
            Effect::AssembleBatch { batch_id: 1, slot: 0, max_prs: 2, base_sha, .. } if base_sha.as_str() == "m0"
        ));

        let eff = step(
            &mut state,
            Event::BatchAssembled {
                now: 21,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip-1".into(),
                included_prs: vec![1, 2],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        assert!(eff.iter().any(|e| matches!(
            e,
            Effect::StartSlotRun {
                slot: 0,
                batch_id: 1,
                ..
            }
        )));
        assert!(eff.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { batch_id: 2, slot: 1, base_sha, .. } if base_sha.as_str() == "tip-1"
        )));

        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 22,
                batch_id: 2,
                slot: 1,
                base_sha: "tip-1".into(),
                tip_sha: "tip-2".into(),
                included_prs: vec![3, 4],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        let eff = step(
            &mut state,
            Event::SlotFinished {
                now: 500,
                slot: 1,
                batch_id: 2,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: String::new(),
            },
            &cfg,
        );
        assert!(eff.is_empty());

        let eff = step(
            &mut state,
            Event::SlotFinished {
                now: 505,
                slot: 0,
                batch_id: 1,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: String::new(),
            },
            &cfg,
        );
        assert!(matches!(&eff[0], Effect::LandBatch { batch_id: 1, .. }));

        let eff = step(
            &mut state,
            Event::BatchLanded {
                now: 506,
                batch_id: 1,
                new_main_sha: "tip-1".into(),
                merged_prs: vec![1, 2],
            },
            &cfg,
        );
        assert!(eff.iter().any(|e| matches!(
            e,
            Effect::LandBatch { batch_id: 2, expected_base, new_tip, .. }
                if expected_base.as_str() == "tip-1" && new_tip.as_str() == "tip-2"
        )));
    }

    #[test]
    fn flaky_retry_then_parallel_bisection_isolates_broken_pr() {
        let cfg = QueueConfig {
            max_batch_size: 4,
            max_flaky_retries: 1,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let prs = (1..=4).map(|n| mk_pr(n, Priority::P2, 2, n * 10)).collect();

        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 50,
                main_sha: "m0".into(),
                open_candidates: prs,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 51,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip-all".into(),
                included_prs: vec![1, 2, 3, 4],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        let eff = step(
            &mut state,
            Event::SlotFinished {
                now: 100,
                slot: 0,
                batch_id: 1,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "flake?".into(),
            },
            &cfg,
        );
        assert_eq!(
            eff,
            vec![Effect::StartSlotRun {
                slot: 0,
                batch_id: 1,
                base_sha: "m0".into(),
                commit_sha: "tip-all".into(),
                profile: RunProfile::Full,
                scope: None,
                attempt: 1,
            }]
        );

        let eff = step(
            &mut state,
            Event::SlotFinished {
                now: 150,
                slot: 0,
                batch_id: 1,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "real failure".into(),
            },
            &cfg,
        );
        assert_eq!(eff.len(), 2);
        assert!(matches!(
            &eff[0],
            Effect::AssembleBatch { slot: 0, candidates, .. }
                if candidates.iter().map(|c| c.number).collect::<Vec<_>>() == vec![1, 2]
        ));
        assert!(matches!(
            &eff[1],
            Effect::AssembleBatch { slot: 1, candidates, .. }
                if candidates.iter().map(|c| c.number).collect::<Vec<_>>() == vec![3, 4]
        ));
    }

    #[test]
    fn p0_preempts_when_all_slots_are_saturated_and_preserves_waiting_age() {
        let cfg = QueueConfig {
            max_batch_size: 2,
            batch_slots: vec![0],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 100,
                main_sha: "m0".into(),
                open_candidates: vec![
                    mk_pr(1, Priority::P2, 2, 100),
                    mk_pr(2, Priority::P2, 2, 100),
                ],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 101,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "t1".into(),
                included_prs: vec![1, 2],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        let eff = step(
            &mut state,
            Event::SyncCandidates {
                now: 400,
                main_sha: "m0".into(),
                open_candidates: vec![
                    mk_pr(1, Priority::P2, 2, 999),
                    mk_pr(2, Priority::P2, 2, 999),
                    mk_pr(99, Priority::P0, 1, 400),
                ],
            },
            &cfg,
        );
        assert!(eff.iter().any(|e| matches!(
            e,
            Effect::CancelSlotRun {
                slot: 0,
                batch_id: 1
            }
        )));
        assert!(eff.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { slot: 0, candidates, .. } if candidates[0].number == 99
        )));
        assert_eq!(state.candidates[&1].enqueued_at, 100);
    }

    #[test]
    fn smart_main_update_preserves_ci_on_disjoint_changes_and_aborts_on_conflict() {
        let conflict = MainDriftInput {
            has_git_conflict: true,
            conflicting_prs: vec![(42, vec!["src/lib.rs".into()])],
            touched_global_trigger: false,
            paths_overlap: true,
            main_only_touched_fast_paths: false,
            elapsed_ratio_pct: 80,
        };
        assert_eq!(
            classify_main_drift(&conflict, MainUpdatePolicy::Smart),
            MainDriftDecision::CancelAndEjectConflicting {
                eject: vec![(42, vec!["src/lib.rs".into()])]
            }
        );

        let disjoint_docs = MainDriftInput {
            has_git_conflict: false,
            conflicting_prs: vec![],
            touched_global_trigger: false,
            paths_overlap: false,
            main_only_touched_fast_paths: true,
            elapsed_ratio_pct: 60,
        };
        assert_eq!(
            classify_main_drift(&disjoint_docs, MainUpdatePolicy::Smart),
            MainDriftDecision::ContinueAndLand
        );
    }

    #[test]
    fn speculative_depth_3_chains_across_elastic_slots_and_cascades_cancel_on_root_fail() {
        let mut cfg = QueueConfig {
            max_batch_size: 1,
            max_flaky_retries: 0,
            batch_slots: vec![0, 1, 2],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();

        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 100,
                main_sha: "m0".into(),
                open_candidates: vec![
                    mk_pr(1, Priority::P2, 2, 100),
                    mk_pr(2, Priority::P2, 2, 101),
                    mk_pr(3, Priority::P2, 2, 102),
                ],
            },
            &cfg,
        );
        let eff1 = step(
            &mut state,
            Event::BatchAssembled {
                now: 101,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "t1".into(),
                included_prs: vec![1],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        assert!(eff1.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { slot: 1, base_sha, .. } if base_sha.as_str() == "t1"
        )));

        let eff2 = step(
            &mut state,
            Event::BatchAssembled {
                now: 102,
                batch_id: 2,
                slot: 1,
                base_sha: "t1".into(),
                tip_sha: "t2".into(),
                included_prs: vec![2],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        assert!(eff2.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { slot: 2, base_sha, .. } if base_sha.as_str() == "t2"
        )));

        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 103,
                batch_id: 3,
                slot: 2,
                base_sha: "t2".into(),
                tip_sha: "t3".into(),
                included_prs: vec![3],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        assert_eq!(state.active_batches[&1].speculative_parent, Some(1));
        assert_eq!(state.active_batches[&2].speculative_parent, Some(2));

        cfg.batch_slots = vec![0];
        let fail_eff = step(
            &mut state,
            Event::SlotFinished {
                now: 200,
                slot: 0,
                batch_id: 1,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "broken".into(),
            },
            &cfg,
        );
        assert!(fail_eff.iter().any(|e| matches!(
            e,
            Effect::CancelSlotRun {
                slot: 1,
                batch_id: 2
            }
        )));
        assert!(fail_eff.iter().any(|e| matches!(
            e,
            Effect::CancelSlotRun {
                slot: 2,
                batch_id: 3
            }
        )));
    }

    #[test]
    fn re_enqueue_same_sha_and_infra_teardown_timeout_retry_cleanly() {
        let cfg = QueueConfig {
            max_batch_size: 2,
            batch_wait_secs: 0,
            max_flaky_retries: 0,
            batch_slots: vec![0],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let mut pr13 = mk_pr(13, Priority::P2, 4, 100);
        pr13.head_sha = "sha-domain".into();

        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 100,
                main_sha: "m0".into(),
                open_candidates: vec![pr13.clone()],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 101,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip-13".into(),
                included_prs: vec![13],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        // Adapter-classified `transient_infra_failure = true` grants 1 extra infra retry even when `max_flaky_retries == 0`!
        let teardown_log = "EX_TEMPFAIL (75): transient container teardown timeout";
        let retry_eff = step(
            &mut state,
            Event::SlotFinished {
                now: 200,
                slot: 0,
                batch_id: 1,
                passed: false,
                transient_infra_failure: true,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: teardown_log.into(),
            },
            &cfg,
        );
        assert!(retry_eff.iter().any(|e| matches!(
            e,
            Effect::StartSlotRun {
                batch_id: 1,
                attempt: 1,
                ..
            }
        )));

        // If a deterministic code error then fails on attempt 1, #13 is rejected at `t = 250`.
        let rej_eff = step(
            &mut state,
            Event::SlotFinished {
                now: 250,
                slot: 0,
                batch_id: 1,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "test result: FAILED. 1 failed".into(),
            },
            &cfg,
        );
        assert!(
            rej_eff
                .iter()
                .any(|e| matches!(e, Effect::RejectPr { pr: 13, .. }))
        );

        // Stale Forge poll at `t = 252` with old `enqueued_at = 100 <= 250` is still ignored:
        let stale_eff = step(
            &mut state,
            Event::SyncCandidates {
                now: 252,
                main_sha: "m0".into(),
                open_candidates: vec![pr13.clone()],
            },
            &cfg,
        );
        assert!(stale_eff.is_empty());
        assert!(!state.candidates.contains_key(&13));

        // Explicit operator/coordinator re-enqueue (`locktender enqueue --branch ...`) at `t = 260` on the SAME `head_sha` unsticks #13 immediately!
        let mut reenqueued = pr13;
        reenqueued.enqueued_at = 260;
        let wake_eff = step(
            &mut state,
            Event::SyncCandidates {
                now: 261,
                main_sha: "m0".into(),
                open_candidates: vec![reenqueued],
            },
            &cfg,
        );
        assert!(state.candidates.contains_key(&13));
        assert!(
            wake_eff
                .iter()
                .any(|e| matches!(e, Effect::AssembleBatch { slot: 0, .. }))
        );
    }

    #[test]
    fn disjoint_scopes_run_on_independent_roots_and_isolate_failures_across_modules() {
        let cfg = QueueConfig {
            max_batch_size: 2,
            batch_wait_secs: 0,
            max_flaky_retries: 0,
            batch_slots: vec![0, 1, 2],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();

        let mut web1 = mk_pr(1, Priority::P2, 2, 10);
        web1.scope = Some("web".into());
        let mut web2 = mk_pr(2, Priority::P2, 2, 11);
        web2.scope = Some("web".into());
        let mut go1 = mk_pr(3, Priority::P2, 2, 12);
        go1.scope = Some("go_api".into());
        let mut py1 = mk_pr(4, Priority::P2, 2, 13);
        py1.scope = Some("py_worker".into());

        // All 3 disjoint scopes schedule concurrently as independent `main_sha = m0` roots (`speculative_parent == None`)!
        let sync_eff = step(
            &mut state,
            Event::SyncCandidates {
                now: 20,
                main_sha: "m0".into(),
                open_candidates: vec![web1, web2, go1, py1],
            },
            &cfg,
        );
        assert_eq!(sync_eff.len(), 3);
        for s in [0, 1, 2] {
            assert_eq!(state.assembling[&s].speculative_parent, None);
        }
        assert_eq!(state.assembling[&0].scope.as_deref(), Some("web"));
        assert_eq!(state.assembling[&0].prs, vec![1, 2]);
        assert_eq!(state.assembling[&1].scope.as_deref(), Some("go_api"));
        assert_eq!(state.assembling[&1].prs, vec![3]);
        assert_eq!(state.assembling[&2].scope.as_deref(), Some("py_worker"));
        assert_eq!(state.assembling[&2].prs, vec![4]);

        for (slot, bid, tip, prs) in [
            (0, 1, "tip-web", vec![1, 2]),
            (1, 2, "tip-go", vec![3]),
            (2, 3, "tip-py", vec![4]),
        ] {
            let start_eff = step(
                &mut state,
                Event::BatchAssembled {
                    now: 21,
                    batch_id: bid,
                    slot,
                    base_sha: "m0".into(),
                    tip_sha: tip.into(),
                    included_prs: prs,
                    noop_prs: vec![],
                    rejected_conflicts: vec![],
                    profile: RunProfile::Full,
                },
                &cfg,
            );
            assert!(
                start_eff
                    .iter()
                    .any(|e| matches!(e, Effect::StartSlotRun { slot: s, .. } if *s == slot))
            );
        }

        // `web` fails on slot-0 and enters bisection: `go_api` (slot-1) and `py_worker` (slot-2) suffer ZERO cancellations!
        let web_fail = step(
            &mut state,
            Event::SlotFinished {
                now: 50,
                slot: 0,
                batch_id: 1,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "test result: FAILED".into(),
            },
            &cfg,
        );
        assert!(
            !web_fail
                .iter()
                .any(|e| matches!(e, Effect::CancelSlotRun { .. })),
            "failing `web` batch must never cancel independent `go_api` or `py_worker` slots"
        );
        assert!(state.active_batches.contains_key(&1));
        assert!(state.active_batches.contains_key(&2));
    }

    #[test]
    fn main_flake_skips_bisection_keeps_branches_queued_and_wakes_on_fix_arrival() {
        let cfg = QueueConfig {
            max_batch_size: 4,
            batch_wait_secs: 0,
            max_flaky_retries: 1,
            batch_slots: vec![0, 1],
            fast_slot: Some(2),
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let pr1 = mk_pr(1, Priority::P2, 3, 10);
        let pr2 = mk_pr(2, Priority::P2, 3, 11);

        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 20,
                main_sha: "m0".into(),
                open_candidates: vec![pr1.clone(), pr2.clone()],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 21,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip-1-2".into(),
                included_prs: vec![1, 2],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        // Known `main-flake` fails batch #1 (`[1, 2]`): must NOT bisect, must NOT reject #1 or #2,
        // and must hold non-emergency re-runs for `main_flake_hold_secs = 180`!
        let hold_eff = step(
            &mut state,
            Event::SlotFinished {
                now: 100,
                slot: 0,
                batch_id: 1,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: true,
                main_flake_hold_secs: 180,
                log_tail: "database is locked".into(),
            },
            &cfg,
        );
        assert!(
            hold_eff.is_empty(),
            "held main-flake batch must not reject, bisect, or hot-spin"
        );
        assert!(state.bisect_queue.is_empty());
        assert!(state.proven_bug_sets.is_empty());
        assert!(state.candidates.contains_key(&1));
        assert!(state.candidates.contains_key(&2));
        assert_eq!(state.main_flake_hold_until, Some(280));

        // As soon as a new fix PR (#3, P1) arrives at `t = 120` (well before `280`), the hold lifts
        // immediately so the fix + held branches assemble right away!
        let fix_pr = mk_pr(3, Priority::P1, 2, 120);
        let wake_eff = step(
            &mut state,
            Event::SyncCandidates {
                now: 120,
                main_sha: "m0".into(),
                open_candidates: vec![pr1, pr2, fix_pr],
            },
            &cfg,
        );
        assert_eq!(state.main_flake_hold_until, None);
        assert!(
            wake_eff
                .iter()
                .any(|e| matches!(e, Effect::AssembleBatch { slot: 0, .. }))
        );
    }

    #[test]
    fn speculative_child_waits_for_parent_in_landing_and_policy_hold_and_cancels_on_non_ff() {
        let cfg = QueueConfig {
            max_batch_size: 1,
            batch_slots: vec![0, 1],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let prs = vec![mk_pr(1, Priority::P2, 2, 10), mk_pr(2, Priority::P2, 2, 11)];

        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 20,
                main_sha: "m0".into(),
                open_candidates: prs,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 21,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip-1".into(),
                included_prs: vec![1],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 22,
                batch_id: 2,
                slot: 1,
                base_sha: "tip-1".into(),
                tip_sha: "tip-2".into(),
                included_prs: vec![2],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        // Parent finishes FIRST and enters `landing_batches` (and then `policy_held_lands`)!
        let parent_fin = step(
            &mut state,
            Event::SlotFinished {
                now: 100,
                slot: 0,
                batch_id: 1,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: String::new(),
            },
            &cfg,
        );
        assert!(matches!(
            &parent_fin[0],
            Effect::LandBatch { batch_id: 1, .. }
        ));
        assert!(state.landing_batches.contains_key(&1));

        let _ = step(
            &mut state,
            Event::BatchHeldByPolicy {
                now: 101,
                batch_id: 1,
                expected_base: "m0".into(),
                new_tip: "tip-1".into(),
                merged_prs: vec![1],
            },
            &cfg,
        );
        assert!(state.policy_held_lands.contains_key(&1));

        // Now speculative child finishes while parent is held at `pre_land`:
        // MUST wait for parent — MUST NEVER `RestitchAndLand` onto `m0` without parent's PR #1!
        let child_fin = step(
            &mut state,
            Event::SlotFinished {
                now: 105,
                slot: 1,
                batch_id: 2,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: String::new(),
            },
            &cfg,
        );
        assert!(
            child_fin.is_empty(),
            "speculative child must wait while parent is in landing_batches / policy_held_lands, got {child_fin:?}"
        );
        assert!(state.active_batches[&1].completed_waiting_for_parent);

        // Policy hold releases, then parent push fails NonFastForward because external `m_ext` landed:
        // both parent AND speculative child must cancel/reschedule cleanly onto `m_ext`!
        let rel = step(
            &mut state,
            Event::PolicyHoldReleased {
                now: 110,
                batch_id: 1,
            },
            &cfg,
        );
        assert!(matches!(&rel[0], Effect::LandBatch { batch_id: 1, .. }));

        let nff = step(
            &mut state,
            Event::BatchLandFailedNonFastForward {
                now: 111,
                batch_id: 1,
                observed_main_sha: "m_ext".into(),
                prs: vec![1],
            },
            &cfg,
        );
        assert!(!state.active_batches.contains_key(&1));
        assert!(nff.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { base_sha, candidates, .. }
                if base_sha.as_str() == "m_ext" && candidates[0].number == 1
        )));
    }

    #[test]
    fn second_drift_during_post_drift_fast_verify_reruns_fast_verify_instead_of_unverified_land() {
        let cfg = QueueConfig {
            max_batch_size: 2,
            batch_slots: vec![0],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let pr1 = mk_pr(1, Priority::P2, 2, 10);

        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 10,
                main_sha: "m0".into(),
                open_candidates: vec![pr1.clone()],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 11,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip-m0".into(),
                included_prs: vec![1],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        // Drift #1 (`m0 -> m1`, disjoint code): schedules `FastVerify` after full run finishes.
        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 20,
                main_sha: "m1".into(),
                open_candidates: vec![pr1.clone()],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::MainDriftInspected {
                now: 21,
                slot: 0,
                batch_id: 1,
                new_main: "m1".into(),
                input: MainDriftInput {
                    has_git_conflict: false,
                    conflicting_prs: vec![],
                    touched_global_trigger: false,
                    paths_overlap: false,
                    main_only_touched_fast_paths: false,
                    elapsed_ratio_pct: 50,
                },
            },
            &cfg,
        );
        let fv1 = step(
            &mut state,
            Event::SlotFinished {
                now: 50,
                slot: 0,
                batch_id: 1,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: String::new(),
            },
            &cfg,
        );
        assert!(fv1.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { batch_id: 2, base_sha, profile: RunProfile::Fast, .. }
                if base_sha.as_str() == "m1"
        )));
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 51,
                batch_id: 2,
                slot: 0,
                base_sha: "m1".into(),
                tip_sha: "tip-m1".into(),
                included_prs: vec![1],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Fast,
            },
            &cfg,
        );

        // Drift #2 (`m1 -> m2`, disjoint code) arrives WHILE post-drift `FastVerify` #2 is running!
        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 55,
                main_sha: "m2".into(),
                open_candidates: vec![pr1],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::MainDriftInspected {
                now: 56,
                slot: 0,
                batch_id: 2,
                new_main: "m2".into(),
                input: MainDriftInput {
                    has_git_conflict: false,
                    conflicting_prs: vec![],
                    touched_global_trigger: false,
                    paths_overlap: false,
                    main_only_touched_fast_paths: false,
                    elapsed_ratio_pct: 50,
                },
            },
            &cfg,
        );

        // When `FastVerify` #2 finishes on `m1`, it MUST launch `FastVerify` #3 onto `m2`, NOT `RestitchAndLand`!
        let fv2_done = step(
            &mut state,
            Event::SlotFinished {
                now: 60,
                slot: 0,
                batch_id: 2,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: String::new(),
            },
            &cfg,
        );
        assert!(
            !fv2_done
                .iter()
                .any(|e| matches!(e, Effect::RestitchAndLand { .. } | Effect::LandBatch { .. })),
            "2nd code drift during FastVerify must never land without verifying on m2: {fv2_done:?}"
        );
        assert!(fv2_done.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { batch_id: 3, base_sha, profile: RunProfile::Fast, .. }
                if base_sha.as_str() == "m2"
        )));
    }

    #[test]
    fn head_sha_mutation_during_assembling_and_failure_events_rollback_cleanly() {
        let cfg = QueueConfig {
            max_batch_size: 2,
            batch_slots: vec![0],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let mut pr1 = mk_pr(1, Priority::P2, 2, 10);

        let eff = step(
            &mut state,
            Event::SyncCandidates {
                now: 10,
                main_sha: "m0".into(),
                open_candidates: vec![pr1.clone()],
            },
            &cfg,
        );
        assert!(matches!(
            &eff[0],
            Effect::AssembleBatch {
                batch_id: 1,
                slot: 0,
                ..
            }
        ));

        // PR #1 pushes a new commit `sha-1-v2` BEFORE `BatchAssembled` for batch #1 arrives!
        pr1.head_sha = "sha-1-v2".into();
        let eff2 = step(
            &mut state,
            Event::SyncCandidates {
                now: 12,
                main_sha: "m0".into(),
                open_candidates: vec![pr1.clone()],
            },
            &cfg,
        );
        assert!(eff2.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { batch_id: 2, slot: 0, candidates, .. }
                if candidates[0].head_sha.as_str() == "sha-1-v2"
        )));

        // Stale `BatchAssembled` for batch #1 (`sha-1`) is ignored!
        let stale = step(
            &mut state,
            Event::BatchAssembled {
                now: 13,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "stale-tip".into(),
                included_prs: vec![1],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        assert!(stale.is_empty());

        // Transient assembly error rolls back `assembling[0]` with short backoff, never rejecting clean PR #1:
        let _ = step(
            &mut state,
            Event::BatchAssemblyFailed {
                now: 14,
                slot: 0,
                batch_id: 2,
                is_permanent: false,
            },
            &cfg,
        );
        assert!(state.assembling.is_empty());
        let retry_eff = step(
            &mut state,
            Event::SyncCandidates {
                now: 50,
                main_sha: "m0".into(),
                open_candidates: vec![pr1],
            },
            &cfg,
        );
        assert!(matches!(
            &retry_eff[0],
            Effect::AssembleBatch {
                batch_id: 3,
                slot: 0,
                ..
            }
        ));
    }

    #[test]
    fn fast_track_bisection_preserves_fast_profile_on_shards() {
        let cfg = QueueConfig {
            max_batch_size: 4,
            max_flaky_retries: 0,
            batch_slots: vec![0],
            fast_slot: Some(1),
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let prs = vec![
            mk_pr(10, Priority::FastTrack, 1, 10),
            mk_pr(11, Priority::FastTrack, 1, 11),
        ];

        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 20,
                main_sha: "m0".into(),
                open_candidates: prs,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 21,
                batch_id: 1,
                slot: 1,
                base_sha: "m0".into(),
                tip_sha: "tip-ft".into(),
                included_prs: vec![10, 11],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Fast,
            },
            &cfg,
        );

        let bisect_eff = step(
            &mut state,
            Event::SlotFinished {
                now: 30,
                slot: 1,
                batch_id: 1,
                passed: false,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "docs link check failed".into(),
            },
            &cfg,
        );
        assert_eq!(bisect_eff.len(), 2);
        assert!(
            bisect_eff.iter().all(|e| matches!(
                e,
                Effect::AssembleBatch {
                    profile: RunProfile::Fast,
                    ..
                }
            )),
            "FastTrack bisect shards must run RunProfile::Fast, got {bisect_eff:?}"
        );
    }

    #[test]
    fn batch_assembly_failed_caps_retries_and_isolates_broken_pr_without_starving_clean_prs() {
        let cfg = QueueConfig {
            batch_slots: vec![0],
            fast_slot: None,
            batch_wait_secs: 0,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let bad = mk_pr(41, Priority::P2, 1, 10);
        let good = mk_pr(42, Priority::P2, 1, 11);

        // 1st + 2nd combined assembly failures split [41, 42] into solo shards so 41 gets isolated:
        let eff1 = step(
            &mut state,
            Event::SyncCandidates {
                now: 20,
                main_sha: "m0".into(),
                open_candidates: vec![bad.clone(), good.clone()],
            },
            &cfg,
        );
        let bid1 = match &eff1[0] {
            Effect::AssembleBatch { batch_id, .. } => *batch_id,
            other => panic!("expected AssembleBatch, got {other:?}"),
        };
        let _ = step(
            &mut state,
            Event::BatchAssemblyFailed {
                now: 21,
                slot: 0,
                batch_id: bid1,
                is_permanent: true,
            },
            &cfg,
        );
        let eff2 = step(
            &mut state,
            Event::SyncCandidates {
                now: 25,
                main_sha: "m0".into(),
                open_candidates: vec![bad.clone(), good.clone()],
            },
            &cfg,
        );
        let bid2 = match &eff2[0] {
            Effect::AssembleBatch { batch_id, .. } => *batch_id,
            other => panic!("expected AssembleBatch, got {other:?}"),
        };
        let _ = step(
            &mut state,
            Event::BatchAssemblyFailed {
                now: 26,
                slot: 0,
                batch_id: bid2,
                is_permanent: true,
            },
            &cfg,
        );
        assert_eq!(state.bisect_queue.len(), 2);

        // Next ticks run solo shard [41] -> failures 3, 4, and 5 hit the 5-strike cap and reject PR #41!
        let mut rejected_41 = false;
        for tick_idx in 0..3u64 {
            let t = 30 + tick_idx * 5;
            let eff = step(
                &mut state,
                Event::SyncCandidates {
                    now: t,
                    main_sha: "m0".into(),
                    open_candidates: vec![bad.clone(), good.clone()],
                },
                &cfg,
            );
            let (bid, cands) = match &eff[0] {
                Effect::AssembleBatch {
                    batch_id,
                    candidates,
                    ..
                } => (*batch_id, candidates.clone()),
                other => panic!("expected solo AssembleBatch for #41, got {other:?}"),
            };
            assert_eq!(cands.len(), 1);
            assert_eq!(cands[0].number, 41);

            let fail_effs = step(
                &mut state,
                Event::BatchAssemblyFailed {
                    now: t + 1,
                    slot: 0,
                    batch_id: bid,
                    is_permanent: true,
                },
                &cfg,
            );
            if fail_effs
                .iter()
                .any(|e| matches!(e, Effect::RejectPr { pr: 41, .. }))
            {
                rejected_41 = true;
            }
        }
        assert!(
            rejected_41,
            "5th consecutive permanent assembly failure must reject broken PR #41"
        );
        assert!(!state.candidates.contains_key(&41));

        // Clean PR #42 can now assemble and proceed cleanly!
        let eff4 = step(
            &mut state,
            Event::SyncCandidates {
                now: 55,
                main_sha: "m0".into(),
                open_candidates: vec![bad, good],
            },
            &cfg,
        );
        assert!(eff4.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { candidates, .. } if candidates.len() == 1 && candidates[0].number == 42
        )));

        // Also verify: 6 transient `BatchAssemblyFailed(is_permanent = false)` errors (e.g. `index.lock`
        // or disk full) NEVER reject clean PRs, AND a failing multi-PR `bisect_shard` splits cleanly!
        // (Both PRs failing independently is an infra outage: rounds wait out its shared backoff.)
        let mut state_t = QueueState::default();
        let p_a = mk_pr(61, Priority::P2, 1, 10);
        let p_b = mk_pr(62, Priority::P2, 1, 11);
        let mut t = 60;
        for round in 0..6u64 {
            let bid = loop {
                t += 40;
                assert!(t < 5_000, "transient round {round} never re-assembled");
                let effs = step(
                    &mut state_t,
                    Event::SyncCandidates {
                        now: t,
                        main_sha: "m0".into(),
                        open_candidates: vec![p_a.clone(), p_b.clone()],
                    },
                    &cfg,
                );
                if let Some(Effect::AssembleBatch { batch_id, .. }) = effs.first() {
                    break *batch_id;
                }
            };
            let fail = step(
                &mut state_t,
                Event::BatchAssemblyFailed {
                    now: t + 1,
                    slot: 0,
                    batch_id: bid,
                    is_permanent: false,
                },
                &cfg,
            );
            assert!(
                !fail.iter().any(|e| matches!(e, Effect::RejectPr { .. })),
                "transient assembly outage must NEVER reject clean PRs"
            );
        }
        assert!(state_t.candidates.contains_key(&61) && state_t.candidates.contains_key(&62));

        // Multi-PR bisect shard hitting permanent assembly errors MUST split into solo shards (never loop!).
        let mut state_t = QueueState::default();
        state_t.bisect_queue.push_front(vec![61, 62]);
        for round in 0..2u64 {
            let t = 500 + round * 40;
            let effs = step(
                &mut state_t,
                Event::SyncCandidates {
                    now: t,
                    main_sha: "m0".into(),
                    open_candidates: vec![p_a.clone(), p_b.clone()],
                },
                &cfg,
            );
            let bid = match &effs[0] {
                Effect::AssembleBatch { batch_id, .. } => *batch_id,
                other => panic!("expected bisect shard assembly, got {other:?}"),
            };
            let _ = step(
                &mut state_t,
                Event::BatchAssemblyFailed {
                    now: t + 1,
                    slot: 0,
                    batch_id: bid,
                    is_permanent: true,
                },
                &cfg,
            );
        }
        assert_eq!(
            state_t.bisect_queue,
            VecDeque::from([vec![61], vec![62]]),
            "failing multi-PR bisect shard must split into solo shards instead of looping forever"
        );
    }

    #[test]
    fn failed_pr_rejection_retries_until_confirmed_and_remote_policy_rejection_backs_off() {
        let cfg = QueueConfig {
            batch_slots: vec![0],
            fast_slot: None,
            batch_wait_secs: 0,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        let pr50 = mk_pr(50, Priority::P1, 1, 10);

        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 20,
                main_sha: "m0".into(),
                open_candidates: vec![pr50.clone()],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 21,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip-50".into(),
                included_prs: vec![],
                noop_prs: vec![],
                rejected_conflicts: vec![(50, vec!["src/lib.rs".into()])],
                profile: RunProfile::Full,
            },
            &cfg,
        );

        // Simulate transient GitHub 502 on `reject_pr`:
        let _ = step(
            &mut state,
            Event::PrRejectionFailed {
                pr: 50,
                head_sha: pr50.head_sha.clone(),
                reason: RejectionReason::MergeConflict {
                    conflicting_files: vec!["src/lib.rs".into()],
                },
            },
            &cfg,
        );
        assert!(state.pending_rejections.contains_key(&50));

        // Next sync tick sees PR #50 still open at same SHA -> retries RejectPr WITHOUT running CI!
        let retry_effs = step(
            &mut state,
            Event::SyncCandidates {
                now: 30,
                main_sha: "m0".into(),
                open_candidates: vec![pr50.clone()],
            },
            &cfg,
        );
        assert!(
            retry_effs
                .iter()
                .any(|e| matches!(e, Effect::RejectPr { pr: 50, .. }))
        );
        assert!(
            !retry_effs
                .iter()
                .any(|e| matches!(e, Effect::AssembleBatch { .. }))
        );

        // Once confirmed, no further retries occur:
        let _ = step(
            &mut state,
            Event::PrRejectionConfirmed {
                pr: 50,
                head_sha: pr50.head_sha.clone(),
            },
            &cfg,
        );
        let quiet = step(
            &mut state,
            Event::SyncCandidates {
                now: 40,
                main_sha: "m0".into(),
                open_candidates: vec![pr50],
            },
            &cfg,
        );
        assert!(quiet.is_empty());

        // Now test `! [remote rejected]` push backoff:
        let pr51 = mk_pr(51, Priority::P1, 1, 50);
        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 50,
                main_sha: "m0".into(),
                open_candidates: vec![pr51.clone()],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 51,
                batch_id: 2,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip-51".into(),
                included_prs: vec![51],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::SlotFinished {
                now: 60,
                slot: 0,
                batch_id: 2,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "ok".into(),
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchLandRejectedByRemote {
                now: 61,
                batch_id: 2,
                detail: "remote: error: GH009: Secrets detected! This push failed.\n ! [remote rejected] main -> main (pre-receive hook declined)".into(),
            },
            &cfg,
        );
        assert_eq!(
            state.scope_land_backoff_until.get("lane:global"),
            Some(&121)
        );

        // During backoff (t=80 < 121), global PR #51 is backed off, BUT an unrelated FastTrack PR #52
        // proceeds immediately (backoff is per-scope, never global)!
        let pr52_fast = mk_pr(52, Priority::FastTrack, 1, 70);
        let cfg_with_fast = QueueConfig {
            fast_slot: Some(1),
            ..cfg.clone()
        };
        let during_backoff = step(
            &mut state,
            Event::SyncCandidates {
                now: 80,
                main_sha: "m0".into(),
                open_candidates: vec![pr51.clone(), pr52_fast],
            },
            &cfg_with_fast,
        );
        assert!(
            during_backoff.iter().any(|e| matches!(
                e,
                Effect::AssembleBatch { candidates, .. } if candidates.len() == 1 && candidates[0].number == 52
            )),
            "FastTrack must not be blocked by global scope remote-reject backoff"
        );
        assert!(
            !during_backoff.iter().any(|e| matches!(
                e,
                Effect::AssembleBatch { candidates, .. } if candidates.iter().any(|c| c.number == 51)
            )),
            "backed-off PR #51 must not spin during backoff"
        );
        // Another push lands meanwhile: evidence that the remote accepts pushes without #51. The
        // successful push also lifts the lane backoff, so PR #51 retries solo right away; a 2nd
        // content refusal on the same SHA (with that evidence) attributes & rejects PR #51 so it
        // never spins CI forever!
        let after_land = step(
            &mut state,
            Event::BatchLanded {
                now: 90,
                batch_id: 9_999,
                new_main_sha: "m1".into(),
                merged_prs: vec![],
            },
            &cfg,
        );
        let bid_retry = match after_land
            .iter()
            .find(|e| matches!(e, Effect::AssembleBatch { .. }))
        {
            Some(Effect::AssembleBatch {
                batch_id,
                candidates,
                ..
            }) if candidates.len() == 1 && candidates[0].number == 51 => *batch_id,
            other => panic!("expected solo retry AssembleBatch for #51, got {other:?}"),
        };
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 123,
                batch_id: bid_retry,
                slot: 0,
                base_sha: "m1".into(),
                tip_sha: "tip-51-r2".into(),
                included_prs: vec![51],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::SlotFinished {
                now: 130,
                slot: 0,
                batch_id: bid_retry,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "ok".into(),
            },
            &cfg,
        );
        let reject_effs = step(
            &mut state,
            Event::BatchLandRejectedByRemote {
                now: 131,
                batch_id: bid_retry,
                detail: "remote: error: GH009: Secrets detected! This push failed.\n ! [remote rejected] main -> main (pre-receive hook declined)".into(),
            },
            &cfg,
        );
        assert!(
            reject_effs
                .iter()
                .any(|e| matches!(e, Effect::RejectPr { pr: 51, .. })),
            "2nd remote policy refusal on solo PR #51 must attribute and reject PR #51"
        );

        // Repo-wide `protected branch hook declined` on solo PR #53 is Policy: any number of refusals
        // NEVER rejects it; the scope backs off 60s -> 180s -> 600s (capped) instead.
        let pr53 = mk_pr(53, Priority::P1, 1, 140);
        let mut t = 140u64;
        let mut deltas = Vec::new();
        for _ in 0..5 {
            let effs = step(
                &mut state,
                Event::SyncCandidates {
                    now: t,
                    main_sha: "m1".into(),
                    open_candidates: vec![pr53.clone()],
                },
                &cfg,
            );
            let bid = match effs
                .iter()
                .find(|e| matches!(e, Effect::AssembleBatch { .. }))
            {
                Some(Effect::AssembleBatch { batch_id, .. }) => *batch_id,
                other => panic!("expected AssembleBatch for #53 at t={t}, got {other:?}"),
            };
            let _ = step(
                &mut state,
                Event::BatchAssembled {
                    now: t + 1,
                    batch_id: bid,
                    slot: 0,
                    base_sha: "m1".into(),
                    tip_sha: format!("tip-53-{bid}").as_str().into(),
                    included_prs: vec![53],
                    noop_prs: vec![],
                    rejected_conflicts: vec![],
                    profile: RunProfile::Full,
                },
                &cfg,
            );
            let _ = step(
                &mut state,
                Event::SlotFinished {
                    now: t + 2,
                    slot: 0,
                    batch_id: bid,
                    passed: true,
                    transient_infra_failure: false,
                    main_flake_only: false,
                    main_flake_hold_secs: 0,
                    log_tail: "ok".into(),
                },
                &cfg,
            );
            let refused = step(
                &mut state,
                Event::BatchLandRejectedByRemote {
                    now: t + 3,
                    batch_id: bid,
                    detail: "To origin\n ! [remote rejected] main -> main (protected branch hook declined)\nerror: failed to push some refs".into(),
                },
                &cfg,
            );
            assert!(
                !refused.iter().any(|e| matches!(e, Effect::RejectPr { .. })),
                "Policy refusal must never reject a PR"
            );
            let until = state.scope_land_backoff_until["lane:global"];
            deltas.push(until - (t + 3));
            // Still backed off just before expiry:
            let held = step(
                &mut state,
                Event::SyncCandidates {
                    now: until - 1,
                    main_sha: "m1".into(),
                    open_candidates: vec![pr53.clone()],
                },
                &cfg,
            );
            assert!(held.is_empty(), "backed-off scope must not spin: {held:?}");
            t = until;
        }
        assert_eq!(deltas, vec![60, 180, 600, 600, 600]);
        assert!(state.candidates.contains_key(&53));
        assert!(state.remote_reject_counts.is_empty() && state.bisect_queue.is_empty());

        // `main` advancing resets the Policy strike ladder.
        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: t,
                main_sha: "m2".into(),
                open_candidates: vec![pr53],
            },
            &cfg,
        );
        assert!(state.scope_land_backoff_strikes.is_empty());
    }

    /// Deterministic harness for failure-path tests: each `AssembleBatch` fails via
    /// `assemble_fail(prs) -> Some(is_permanent)` or includes every candidate (up to `max_prs`),
    /// every run passes, and each land is refused via `land_refusal(prs) -> Some(detail)` or lands.
    struct Harness {
        state: QueueState,
        cfg: QueueConfig,
        now: UnixSecs,
        main: CommitSha,
        open: BTreeMap<PrNumber, CandidatePr>,
        landed: BTreeSet<PrNumber>,
        log: Vec<Effect>,
        assembly_failures: usize,
        /// `(prs, scope backoff seconds set by the refusal)` for each remote refusal.
        refusals: Vec<(Vec<PrNumber>, u64)>,
        /// PRs whose tree makes `StartSlotRun` fail every time (e.g. checkout breaks on the runner).
        start_fail: BTreeSet<PrNumber>,
        /// Runner backend down: every `StartSlotRun` fails.
        start_outage: bool,
    }

    type AssembleFail<'a> = &'a dyn Fn(&[PrNumber]) -> Option<bool>;
    type LandRefusal<'a> = &'a dyn Fn(&[PrNumber]) -> Option<String>;

    impl Harness {
        fn new(cfg: QueueConfig, prs: Vec<CandidatePr>) -> Self {
            Self {
                state: QueueState::default(),
                cfg,
                now: 100,
                main: "m0".into(),
                open: prs.into_iter().map(|p| (p.number, p)).collect(),
                landed: BTreeSet::new(),
                log: Vec::new(),
                assembly_failures: 0,
                refusals: Vec::new(),
                start_fail: BTreeSet::new(),
                start_outage: false,
            }
        }

        fn audits(&self, kind: &str) -> usize {
            self.log
                .iter()
                .filter(|e| matches!(e, Effect::Audit { kind: k, .. } if k == kind))
                .count()
        }

        fn rejected(&self) -> Vec<PrNumber> {
            self.log
                .iter()
                .filter_map(|e| match e {
                    Effect::RejectPr { pr, .. } => Some(*pr),
                    _ => None,
                })
                .collect()
        }

        fn tick(&mut self, secs: u64, assemble_fail: AssembleFail, land_refusal: LandRefusal) {
            self.now += secs;
            let sync = Event::SyncCandidates {
                now: self.now,
                main_sha: self.main.clone(),
                open_candidates: self.open.values().cloned().collect(),
            };
            self.drive(sync, assemble_fail, land_refusal);
        }

        /// Another lane's push lands on the remote (moving `main`), with every follow-up processed.
        fn land_elsewhere(
            &mut self,
            new_main: &str,
            assemble_fail: AssembleFail,
            land_refusal: LandRefusal,
        ) {
            self.main = new_main.into();
            let landed = Event::BatchLanded {
                now: self.now,
                batch_id: 900_000 + self.now,
                new_main_sha: self.main.clone(),
                merged_prs: vec![],
            };
            self.drive(landed, assemble_fail, land_refusal);
        }

        fn drive(&mut self, event: Event, assemble_fail: AssembleFail, land_refusal: LandRefusal) {
            let now = self.now;
            let mut queue: VecDeque<Effect> = step(&mut self.state, event, &self.cfg).into();
            while let Some(eff) = queue.pop_front() {
                self.log.push(eff.clone());
                let follow = match eff {
                    Effect::AssembleBatch {
                        batch_id,
                        slot,
                        base_sha,
                        candidates,
                        max_prs,
                        profile,
                    } => {
                        let prs: Vec<PrNumber> = candidates.iter().map(|c| c.number).collect();
                        if let Some(is_permanent) = assemble_fail(&prs) {
                            self.assembly_failures += 1;
                            step(
                                &mut self.state,
                                Event::BatchAssemblyFailed {
                                    now,
                                    slot,
                                    batch_id,
                                    is_permanent,
                                },
                                &self.cfg,
                            )
                        } else {
                            step(
                                &mut self.state,
                                Event::BatchAssembled {
                                    now,
                                    batch_id,
                                    slot,
                                    base_sha,
                                    tip_sha: CommitSha(format!("tip-{batch_id}")),
                                    included_prs: prs.into_iter().take(max_prs).collect(),
                                    noop_prs: vec![],
                                    rejected_conflicts: vec![],
                                    profile,
                                },
                                &self.cfg,
                            )
                        }
                    }
                    Effect::StartSlotRun { slot, batch_id, .. } => {
                        let start_breaks =
                            self.start_outage
                                || self.state.active_batches.get(&slot).is_some_and(|b| {
                                    b.prs.iter().any(|p| self.start_fail.contains(p))
                                });
                        if start_breaks {
                            step(
                                &mut self.state,
                                Event::SlotStartFailed {
                                    now,
                                    slot,
                                    batch_id,
                                },
                                &self.cfg,
                            )
                        } else {
                            let mut follow = step(
                                &mut self.state,
                                Event::SlotRunStarted {
                                    now,
                                    slot,
                                    batch_id,
                                },
                                &self.cfg,
                            );
                            follow.extend(step(
                                &mut self.state,
                                Event::SlotFinished {
                                    now,
                                    slot,
                                    batch_id,
                                    passed: true,
                                    transient_infra_failure: false,
                                    main_flake_only: false,
                                    main_flake_hold_secs: 0,
                                    log_tail: "ok".into(),
                                },
                                &self.cfg,
                            ));
                            follow
                        }
                    }
                    Effect::LandBatch {
                        batch_id,
                        expected_base,
                        new_tip,
                        merged_prs,
                    } => {
                        if let Some(detail) = land_refusal(&merged_prs) {
                            let follow = step(
                                &mut self.state,
                                Event::BatchLandRejectedByRemote {
                                    now,
                                    batch_id,
                                    detail,
                                },
                                &self.cfg,
                            );
                            let backoff = self
                                .state
                                .scope_land_backoff_until
                                .values()
                                .max()
                                .map_or(0, |until| until.saturating_sub(now));
                            self.refusals.push((merged_prs, backoff));
                            follow
                        } else {
                            assert_eq!(
                                expected_base, self.main,
                                "single-slot harness never races main"
                            );
                            self.main = new_tip.clone();
                            for pr in &merged_prs {
                                self.open.remove(pr);
                                self.landed.insert(*pr);
                            }
                            step(
                                &mut self.state,
                                Event::BatchLanded {
                                    now,
                                    batch_id,
                                    new_main_sha: new_tip,
                                    merged_prs,
                                },
                                &self.cfg,
                            )
                        }
                    }
                    Effect::RejectPr { pr, .. } => {
                        self.open.remove(&pr);
                        Vec::new()
                    }
                    Effect::SettleNoopPrs { .. }
                    | Effect::CancelSlotRun { .. }
                    | Effect::FinalizeLandedPr { .. }
                    | Effect::Audit { .. } => Vec::new(),
                    other => panic!("unexpected effect in single-slot harness: {other:?}"),
                };
                queue.extend(follow);
            }
        }
    }

    fn single_slot_cfg(max_batch_size: usize) -> QueueConfig {
        QueueConfig {
            max_batch_size,
            batch_slots: vec![0],
            fast_slot: None,
            batch_wait_secs: 0,
            ..QueueConfig::default()
        }
    }

    #[test]
    fn transient_assembly_failures_split_and_park_bad_pr_while_siblings_land() {
        // `git merge-base` exit 1 with empty stderr on PR #70 is misclassified as transient forever.
        let mut h = Harness::new(
            single_slot_cfg(6),
            vec![
                mk_pr(70, Priority::P2, 1, 10),
                mk_pr(71, Priority::P2, 1, 11),
            ],
        );
        let fail_bad = |prs: &[PrNumber]| prs.contains(&70).then_some(false);
        let accept = |_: &[PrNumber]| None;
        let mut ticks = 0usize;
        while h.assembly_failures < 50 {
            ticks += 1;
            assert!(ticks < 5_000, "transient failures stopped being retried");
            h.tick(60, &fail_bad, &accept);
            if ticks == 6 {
                assert!(
                    h.landed.contains(&71),
                    "clean sibling #71 must land promptly"
                );
            }
        }
        assert!(h.landed.contains(&71));
        assert!(
            h.rejected().is_empty(),
            "transient failures must never reject: {:?}",
            h.rejected()
        );
        assert!(h.state.candidates.contains_key(&70));
        assert!(
            h.state.is_parked(70, h.now),
            "#70 must be parked after its latest failure"
        );
        let park = &h.state.parked_prs[&70];
        assert!(
            park.until - h.now <= 30 * 60,
            "park window must be capped at 30min"
        );
        assert!(
            park.parks >= 5,
            "park window must grow on repeated failures"
        );

        // While #70 is parked, a fresh PR of the same scope is NOT blocked by any scope backoff.
        h.open.insert(72, mk_pr(72, Priority::P2, 1, h.now));
        h.tick(1, &fail_bad, &accept);
        assert!(h.landed.contains(&72), "parked PR must not stall its scope");
        assert!(h.state.is_parked(70, h.now));

        // A new `head_sha` unparks immediately; the fixed PR lands.
        let mut fixed = h.open[&70].clone();
        fixed.head_sha = "sha-70-fixed".into();
        h.open.insert(70, fixed);
        let fail_old_sha = |_: &[PrNumber]| None;
        h.tick(1, &fail_old_sha, &accept);
        assert!(h.landed.contains(&70));
    }

    #[test]
    fn slot_start_failures_caused_by_one_pr_split_and_park_it_while_siblings_land() {
        let mut h = Harness::new(
            single_slot_cfg(6),
            vec![
                mk_pr(75, Priority::P2, 1, 10),
                mk_pr(76, Priority::P2, 1, 11),
            ],
        );
        h.start_fail.insert(75);
        for _ in 0..300 {
            h.tick(60, &|_| None, &|_| None);
        }
        assert!(
            h.landed.contains(&76),
            "sibling must not be stalled by #75's start failures"
        );
        assert!(h.rejected().is_empty(), "start failures must never reject");
        assert!(h.state.candidates.contains_key(&75));
        assert!(h.state.parked_prs.contains_key(&75));
        let starts_of_75 = h
            .log
            .iter()
            .filter(|e| matches!(e, Effect::AssembleBatch { candidates, .. } if candidates.iter().any(|c| c.number == 75)))
            .count();
        // 5h of 60s ticks: parks grow to 30min, so #75 is retried O(10) times, not every tick.
        assert!(starts_of_75 < 30, "#75 retried {starts_of_75} times in 5h");
    }

    #[test]
    fn transient_failures_of_multi_pr_bisect_shard_split_and_never_requeue_unboundedly() {
        let mut h = Harness::new(
            single_slot_cfg(6),
            vec![
                mk_pr(61, Priority::P2, 1, 10),
                mk_pr(62, Priority::P2, 1, 11),
                mk_pr(63, Priority::P2, 1, 12),
            ],
        );
        h.state.main_sha = Some("m0".into());
        for p in h.open.values() {
            h.state.candidates.insert(p.number, p.clone());
        }
        h.state.bisect_queue.push_back(vec![61, 62, 63]);
        let always_fail = |_: &[PrNumber]| Some(false);
        let accept = |_: &[PrNumber]| None;
        h.tick(45, &always_fail, &accept);
        assert_eq!(h.state.bisect_queue, VecDeque::from([vec![61, 62, 63]]));
        h.tick(45, &always_fail, &accept);
        assert_eq!(
            h.state.bisect_queue,
            VecDeque::from([vec![61], vec![62], vec![63]]),
            "multi-PR shard must split into solo shards after 2 transient failures"
        );
        for _ in 0..400 {
            h.tick(45, &always_fail, &accept);
        }
        assert!(h.rejected().is_empty());
        let attempts = h
            .log
            .iter()
            .filter(|e| matches!(e, Effect::AssembleBatch { .. }))
            .count();
        // Every candidate failing independently is indistinguishable from an infra outage: ~5h of 45s
        // ticks under ONE shared backoff capped at 5min, not one attempt per tick.
        assert!(
            attempts < 100,
            "unchanged PRs re-assembled {attempts} times in 5h"
        );
        assert!(h.state.infra_outage.is_some());
        assert!(
            h.state
                .parked_prs
                .keys()
                .filter(|p| h.state.is_parked(**p, h.now))
                .all(|p| h
                    .state
                    .infra_outage
                    .as_ref()
                    .is_some_and(|o| o.benched.contains(p))),
            "an infra outage only benches probes until recovery, never parks: {:?}",
            h.state.parked_prs
        );
    }

    #[test]
    fn policy_remote_rejection_on_multi_pr_batch_never_bisects_or_rejects() {
        let prs: Vec<CandidatePr> = (80..=83).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(4), prs);
        let accept_assembly = |_: &[PrNumber]| None;
        let hook_declined = |_: &[PrNumber]| {
            Some("To origin\n ! [remote rejected] main -> main (pre-receive hook declined)\nerror: failed to push some refs to 'origin'".to_owned())
        };
        for _ in 0..120 {
            h.tick(60, &accept_assembly, &hook_declined);
        }
        assert!(
            h.refusals.len() >= 6,
            "expected repeated refusals, got {}",
            h.refusals.len()
        );
        assert!(
            h.rejected().is_empty(),
            "Policy refusals must never reject: {:?}",
            h.rejected()
        );
        assert!(
            h.refusals.iter().all(|(prs, _)| prs.len() == 4),
            "Policy refusals must never bisect: {:?}",
            h.refusals
        );
        let backoffs: Vec<u64> = h.refusals.iter().map(|(_, b)| *b).collect();
        assert_eq!(&backoffs[..4], &[60, 180, 600, 600]);
        assert!(h.state.bisect_queue.is_empty() && h.state.remote_reject_counts.is_empty());
        assert_eq!(h.state.candidates.len(), 4);

        // Once the hook is fixed, all 4 land together.
        for _ in 0..12 {
            h.tick(60, &accept_assembly, &|_| None);
        }
        assert_eq!(h.landed, (80..=83).collect::<BTreeSet<_>>());
        assert!(h.state.scope_land_backoff_strikes.is_empty());
    }

    #[test]
    fn content_remote_rejection_bisects_and_rejects_only_the_culprit() {
        let prs: Vec<CandidatePr> = (90..=93).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(4), prs);
        let gh013 = |prs: &[PrNumber]| {
            prs.contains(&92).then(|| {
                "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - GITHUB PUSH PROTECTION\nremote:   Push cannot contain secrets\n ! [remote rejected] main -> main (push declined due to repository rule violations)".to_owned()
            })
        };
        while !h.state.remote_reject_counts.contains_key(&92) {
            assert!(h.now < 10_000, "culprit #92 never isolated");
            h.tick(30, &|_| None, &gh013);
        }
        // Another lane landing between the culprit's solo refusals must not reset its evidence
        // (otherwise innocent bisect halves landing would keep the culprit spinning forever).
        let _ = step(
            &mut h.state,
            Event::BatchLanded {
                now: h.now,
                batch_id: 10_000,
                new_main_sha: "m-other-lane".into(),
                merged_prs: vec![],
            },
            &h.cfg,
        );
        h.main = "m-other-lane".into();
        for _ in 0..60 {
            if h.open.is_empty() {
                break;
            }
            h.tick(30, &|_| None, &gh013);
        }
        assert_eq!(h.rejected(), vec![92]);
        assert_eq!(h.landed, BTreeSet::from([90, 91, 93]));
        assert!(h.state.bisect_queue.is_empty());
        let solo_refusals = h.refusals.iter().filter(|(prs, _)| prs == &[92]).count();
        assert_eq!(
            solo_refusals, 2,
            "culprit must be rejected on its 2nd solo refusal"
        );
    }

    #[test]
    fn content_refusal_evidence_expires_after_ttl_and_on_external_main_advance() {
        let gh013 = |_: &[PrNumber]| {
            Some(
                "remote: error: GH013: Repository rule violations found for refs/heads/main."
                    .to_owned(),
            )
        };
        let mut h = Harness::new(single_slot_cfg(4), vec![mk_pr(92, Priority::P2, 1, 10)]);
        let solo_refusals = |h: &Harness| h.refusals.len();

        h.tick(30, &|_| None, &gh013);
        assert_eq!(
            (solo_refusals(&h), h.state.remote_reject_counts[&92].1),
            (1, 1)
        );
        // Evidence older than 24h is ignored: the next refusal counts as the first again.
        h.tick(REMOTE_REJECT_COUNT_TTL_SECS + 1, &|_| None, &gh013);
        assert_eq!(solo_refusals(&h), 2);
        assert!(h.rejected().is_empty(), "stale evidence must not reject");

        // An external `main` advance resets the evidence as well.
        h.main = "m-external".into();
        h.tick(60, &|_| None, &gh013);
        assert!(
            h.rejected().is_empty(),
            "evidence must reset on external main advance"
        );
        // A 2nd refusal with no other push landed since cannot rule out a repo-wide hook.
        h.tick(60, &|_| None, &gh013);
        assert!(
            h.rejected().is_empty(),
            "no rejection without evidence that other pushes land"
        );
        assert_eq!(h.audits("remote_content_rejection_unattributed"), 1);
        // Once another push lands, the next refusal attributes it.
        h.land_elsewhere("m-other-lane", &|_| None, &gh013);
        assert_eq!(h.rejected(), vec![92]);
    }

    #[test]
    fn repo_wide_content_looking_refusal_never_rejects_without_evidence_that_other_pushes_land() {
        // A broken repo-wide hook refuses EVERY push with a message naming push protection.
        let scanner_down = |_: &[PrNumber]| {
            Some("remote: secret scanning service unavailable: push protection blocked this push\n ! [remote rejected] main -> main (pre-receive hook declined)".to_owned())
        };
        assert_eq!(
            classify_remote_rejection(&scanner_down(&[]).unwrap_or_default()),
            RemoteRejectKind::ContentAttributable
        );
        let prs: Vec<CandidatePr> = (100..=103).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(4), prs);
        for _ in 0..240 {
            h.tick(60, &|_| None, &scanner_down);
        }
        let solo_refusals = h.refusals.iter().filter(|(prs, _)| prs.len() == 1).count();
        assert!(
            solo_refusals >= 8,
            "every PR must be refused solo repeatedly, got {solo_refusals}"
        );
        assert!(
            h.rejected().is_empty(),
            "repo-wide refusal rejected innocent PRs {:?}",
            h.rejected()
        );
        assert!(h.audits("remote_content_rejection_unattributed") >= 4);
        // Unattributed suspects are held with a growing (capped) backoff instead of spinning CI.
        assert!(h.state.parked_prs.values().any(|p| p.parks >= 4));
        assert!(
            h.refusals.len() < 120,
            "{} refusals in 4h",
            h.refusals.len()
        );

        // Hook fixed: everything lands.
        for _ in 0..30 {
            h.tick(60, &|_| None, &|_| None);
        }
        assert_eq!(h.landed, (100..=103).collect::<BTreeSet<_>>());
        assert!(
            h.state.remote_accept_evidence.is_empty() && h.state.remote_reject_counts.is_empty()
        );
    }

    #[test]
    fn infra_outage_shares_one_capped_backoff_parks_nobody_and_lands_all_right_after_recovery() {
        let prs: Vec<CandidatePr> = (110..=115).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(2), prs);
        let outage = std::cell::Cell::new(true);
        // Half the attempts die in `locktender-git` (fetch/disk), the rest at runner start (SSH/Docker).
        let fail = |prs: &[PrNumber]| (outage.get() && prs[0].is_multiple_of(2)).then_some(false);
        h.start_outage = true;
        // Failing probes are only benched until recovery (so others get probed), never parked.
        let only_benched = |h: &Harness| {
            h.state
                .parked_prs
                .keys()
                .filter(|p| h.state.is_parked(**p, h.now))
                .all(|p| {
                    h.state
                        .infra_outage
                        .as_ref()
                        .is_some_and(|o| o.benched.contains(p))
                })
        };
        for tick in 0..120 {
            h.tick(30, &fail, &|_| None);
            // (The first few failures, before the outage is recognised, may park briefly.)
            if tick >= 20 {
                assert!(
                    only_benched(&h),
                    "outage must not park PRs: {:?}",
                    h.state.parked_prs
                );
            }
            if let Some(o) = &h.state.infra_outage {
                assert!(
                    o.until.saturating_sub(h.now) <= 300,
                    "shared backoff must cap at 5min"
                );
            }
        }
        assert!(h.landed.is_empty() && h.rejected().is_empty());
        assert!(
            h.state.infra_outage.is_some(),
            "1h of failures across all PRs is an outage"
        );
        assert_eq!(h.audits("infra_outage_declared"), 1);
        let attempts = h
            .log
            .iter()
            .filter(|e| matches!(e, Effect::AssembleBatch { .. }))
            .count();
        assert!(
            attempts < 30,
            "{attempts} setup attempts in 1h: backoff must be shared"
        );

        // Infra recovers: the first probe after the (<=5min) shared backoff starts a run, which lifts
        // everything at once; all PRs land right away instead of sitting out individual parks.
        outage.set(false);
        h.start_outage = false;
        for _ in 0..12 {
            h.tick(30, &fail, &|_| None);
        }
        assert_eq!(h.landed, (110..=115).collect::<BTreeSet<_>>());
        assert!(h.state.infra_outage.is_none() && h.state.recent_setup_failures.is_empty());
        assert!(
            h.state
                .parked_prs
                .keys()
                .all(|p| !h.state.is_parked(*p, h.now))
        );
        assert_eq!(h.audits("infra_outage_cleared"), 1);
    }

    #[test]
    fn infra_outage_recovery_still_parks_the_one_pr_that_keeps_failing_while_others_land() {
        let prs: Vec<CandidatePr> = (120..=123).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(4), prs);
        let outage = std::cell::Cell::new(true);
        let fail = |prs: &[PrNumber]| (outage.get() || prs.contains(&120)).then_some(false);
        for _ in 0..60 {
            h.tick(30, &fail, &|_| None);
        }
        assert!(h.state.infra_outage.is_some() && h.rejected().is_empty());

        outage.set(false);
        for _ in 0..40 {
            h.tick(30, &fail, &|_| None);
        }
        assert_eq!(h.landed, BTreeSet::from([121, 122, 123]));
        assert!(
            h.state.infra_outage.is_none(),
            "#120 alone must not keep the outage alive"
        );
        assert!(
            h.state.is_parked(120, h.now),
            "#120 keeps failing alone: parked as before"
        );
        assert!(h.rejected().is_empty());
    }

    #[test]
    fn classify_remote_rejection_only_attributes_explicit_content_signals() {
        for content in [
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - GITHUB PUSH PROTECTION\nremote: Push cannot contain secrets",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.",
            "remote: error: GH001: Large files detected. You may want to try Git Large File Storage",
            "remote: error: File big.bin is 120.00 MB; this exceeds GitHub's file size limit of 100.00 MB",
            "remote: GitLab: File \"dump.sql\" is larger than the allowed size of 10 MiB\n ! [remote rejected] main -> main (pre-receive hook declined)",
            "remote: GitLab: PUSH BLOCKED: Secrets detected in code changes\n ! [remote rejected] main -> main (pre-receive hook declined)",
            // Realistic push protection output, pushed to a repo/branch whose names say "secret".
            "To https://github.com/org/secrets-service.git\nremote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: Review all repository rules at https://github.com/org/secrets-service/rules?ref=refs%2Fheads%2Fmain\nremote: \nremote: - GITHUB PUSH PROTECTION\nremote:   —————————————————————————————————————————\nremote:     Resolve the following violations before pushing again\nremote: \nremote:     - Push cannot contain secrets\nremote: \nremote:      (?) Learn how to resolve a blocked push\nremote:      https://docs.github.com/code-security/secret-scanning/pushing-a-branch-blocked-by-push-protection\nremote: \nremote:      —— GitHub Personal Access Token ——————————————————————\nremote:        locations:\nremote:          - commit: 8728dbe67\nremote:            path: config/token.txt:4\n ! [remote rejected] fix-secret-rotation -> main (push declined due to repository rule violations)\nerror: failed to push some refs to 'https://github.com/org/secrets-service.git'",
            "remote: error: GH009: Secrets detected! This push failed.\n ! [remote rejected] main -> main (pre-receive hook declined)",
            // `locktender sim --infra-faults` repo-wide hook (crates/locktender-cli/src/sim.rs), as git reports it.
            "remote: secret scanning service unavailable: push protection blocked this push\nTo /tmp/pf-sim/origin.git\n ! [remote rejected] main -> main (pre-receive hook declined)\nerror: failed to push some refs to '/tmp/pf-sim/origin.git'",
            "remote: error: GH001: Large files detected. You may want to try Git Large File Storage - https://git-lfs.github.com.\n ! [remote rejected] main -> main (pre-receive hook declined)",
        ] {
            assert_eq!(
                classify_remote_rejection(content),
                RemoteRejectKind::ContentAttributable,
                "{content}"
            );
        }
        for policy in [
            " ! [remote rejected] main -> main (protected branch hook declined)",
            " ! [remote rejected] main -> main (pre-receive hook declined)",
            "remote: error: GH006: Protected branch update failed for refs/heads/main.\nremote: error: Required status check \"ci\" is expected.",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - Cannot update this protected ref.\nremote: - Changes must be made through a pull request.",
            " ! [remote rejected] main -> main (cannot lock ref 'refs/heads/main': is at abc but expected def)",
            " ! [remote rejected] main -> main (failed to update ref)",
            "remote: Permission to org/repo.git denied to bot.",
            "",
            "something nobody has seen before",
            // Repo URL / branch / ref names mentioning secrets are never content signals.
            "To https://github.com/org/secrets-service.git\n ! [remote rejected] main -> main (protected branch hook declined)\nerror: failed to push some refs to 'https://github.com/org/secrets-service.git'",
            "To git@example.com:org/secrets-service.git\n ! [remote rejected] fix-secret-rotation -> main (pre-receive hook declined)",
            "remote: error: GH006: Protected branch update failed for refs/heads/fix-secret-rotation.\n ! [remote rejected] fix-secret-rotation -> fix-secret-rotation (protected branch hook declined)",
            "remote: Permission to org/secrets-service.git denied to bot.\nfatal: unable to access 'https://example.com/org/secrets-service.git/': The requested URL returned error: 403",
            " ! [remote rejected] refs/heads/push-protection-docs -> main (failed to update ref)",
            "error: failed to push some refs to 'https://github.com/org/large-files-detected.git'",
            // GH013 listing ref-level ruleset rules (reviews, code owners, status checks, PR-only).
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: Review all repository rules at https://github.com/org/repo/rules?ref=refs%2Fheads%2Fmain\nremote: - Changes must be made through a pull request.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - At least 1 approving review is required by reviewers with write access.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - Waiting on code owner review from @org/platform.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - 2 of 2 required status checks are expected.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - Commits must have verified signatures.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
        ] {
            assert_eq!(
                classify_remote_rejection(policy),
                RemoteRejectKind::Policy,
                "{policy}"
            );
        }
    }

    #[test]
    fn failed_reject_pr_retries_with_capped_exponential_backoff() {
        let cfg = single_slot_cfg(6);
        let mut state = QueueState::default();
        let pr = mk_pr(60, Priority::P2, 1, 10);
        let reason = RejectionReason::MergeConflict {
            conflicting_files: vec!["a.rs".into()],
        };
        let _ = step(
            &mut state,
            Event::SyncCandidates {
                now: 20,
                main_sha: "m0".into(),
                open_candidates: vec![pr.clone()],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: 21,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip".into(),
                included_prs: vec![],
                noop_prs: vec![],
                rejected_conflicts: vec![(60, vec!["a.rs".into()])],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::PrRejectionFailed {
                pr: 60,
                head_sha: pr.head_sha.clone(),
                reason: reason.clone(),
            },
            &cfg,
        );
        let mut emitted_at = Vec::new();
        for now in 30..=4_000u64 {
            let effs = step(
                &mut state,
                Event::SyncCandidates {
                    now,
                    main_sha: "m0".into(),
                    open_candidates: vec![pr.clone()],
                },
                &cfg,
            );
            assert!(
                !effs
                    .iter()
                    .any(|e| matches!(e, Effect::AssembleBatch { .. }))
            );
            if effs
                .iter()
                .any(|e| matches!(e, Effect::RejectPr { pr: 60, .. }))
            {
                emitted_at.push(now);
                let _ = step(
                    &mut state,
                    Event::PrRejectionFailed {
                        pr: 60,
                        head_sha: pr.head_sha.clone(),
                        reason: reason.clone(),
                    },
                    &cfg,
                );
            }
        }
        let gaps: Vec<u64> = emitted_at.windows(2).map(|w| w[1] - w[0]).collect();
        assert_eq!(&gaps[..6], &[30, 60, 120, 240, 480, 600]);
        assert!(gaps[6..].iter().all(|&g| g == 600), "{gaps:?}");

        let _ = step(
            &mut state,
            Event::PrRejectionConfirmed {
                pr: 60,
                head_sha: pr.head_sha.clone(),
            },
            &cfg,
        );
        assert!(state.pending_rejection_retry.is_empty());
    }

    #[test]
    fn watchdog_reaps_pre_upgrade_assembling_and_landing_entries_without_timestamps() {
        let cfg = QueueConfig {
            batch_slots: vec![0, 1],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let pr1 = mk_pr(1, Priority::P2, 1, 10);
        let pr2 = mk_pr(2, Priority::P2, 1, 11);
        let mut state = QueueState {
            main_sha: Some("m0".into()),
            next_batch_id: 6,
            ..QueueState::default()
        };
        state.candidates.insert(1, pr1.clone());
        state.candidates.insert(2, pr2.clone());
        // Persisted by a pre-upgrade build: `assembled_at` defaulted to 0, no `landing_started_at`.
        state.assembling.insert(
            0,
            AssemblingBatch {
                id: 5,
                slot: 0,
                prs: vec![1],
                candidate_shas: BTreeMap::new(),
                scope: None,
                is_emergency: false,
                is_bisect_shard: false,
                is_post_drift_verify: false,
                speculative_parent: None,
                assembled_at: 0,
            },
        );
        state.landing_batches.insert(6, vec![2]);
        state
            .landing_batch_shas
            .insert(6, BTreeMap::from([(2, pr2.head_sha.clone())]));

        let sync = |state: &mut QueueState, now| {
            step(
                state,
                Event::SyncCandidates {
                    now,
                    main_sha: "m0".into(),
                    open_candidates: vec![pr1.clone(), pr2.clone()],
                },
                &cfg,
            )
        };
        let first = sync(&mut state, 50_000);
        assert!(
            first.is_empty(),
            "first observation only stamps timestamps: {first:?}"
        );
        assert_eq!(state.assembling[&0].assembled_at, 50_000);
        assert_eq!(state.landing_started_at.get(&6), Some(&50_000));

        assert!(sync(&mut state, 50_599).is_empty());

        let _ = sync(&mut state, 50_600);
        assert!(state.landing_batches.is_empty() && state.landing_started_at.is_empty());
        assert!(state.assembling.is_empty());

        // The reaped assembly counts as one transient failure (short scope backoff), then both PRs re-run.
        let rescheduled = sync(&mut state, 50_606);
        assert!(
            rescheduled.iter().any(|e| matches!(
                e,
                Effect::AssembleBatch { candidates, .. }
                    if candidates.iter().map(|c| c.number).collect::<Vec<_>>() == vec![1, 2]
            )),
            "{rescheduled:?}"
        );
    }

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

    fn sync_ev(now: UnixSecs, main: &str, open: &[CandidatePr]) -> Event {
        Event::SyncCandidates {
            now,
            main_sha: main.into(),
            open_candidates: open.to_vec(),
        }
    }

    fn assembled_ev(
        now: UnixSecs,
        batch_id: BatchId,
        slot: SlotId,
        base: &str,
        prs: Vec<PrNumber>,
    ) -> Event {
        Event::BatchAssembled {
            now,
            batch_id,
            slot,
            base_sha: base.into(),
            tip_sha: CommitSha(format!("tip-{batch_id}")),
            included_prs: prs,
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        }
    }

    fn finished_ev(now: UnixSecs, slot: SlotId, batch_id: BatchId, passed: bool) -> Event {
        Event::SlotFinished {
            now,
            slot,
            batch_id,
            passed,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "ok".into(),
        }
    }

    fn assembled_ids(effs: &[Effect]) -> Vec<(BatchId, SlotId, Vec<PrNumber>)> {
        effs.iter()
            .filter_map(|e| match e {
                Effect::AssembleBatch {
                    batch_id,
                    slot,
                    candidates,
                    ..
                } => Some((
                    *batch_id,
                    *slot,
                    candidates.iter().map(|c| c.number).collect(),
                )),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn outage_bench_never_starves_p0_behind_a_policy_hold_or_main_flake_hold() {
        // Persisted by an older build: every failed probe benched without a deadline while #2 sits
        // in a `pre_land` policy hold and #5 waits behind a `main-flake` cooldown. Neither can be
        // scheduled, so the bench must start a new round (the P0 first) once the shared backoff ends.
        let cfg = single_slot_cfg(4);
        let p0 = mk_pr(1, Priority::P0, 1, 10);
        let open: Vec<CandidatePr> = std::iter::once(p0)
            .chain([2, 3, 4, 5].map(|n| mk_pr(n, Priority::P2, 1, n)))
            .collect();
        let mut state = QueueState {
            main_sha: Some("m0".into()),
            next_batch_id: 10,
            main_flake_hold_until: Some(50_000),
            ..QueueState::default()
        };
        for c in &open {
            state.candidates.insert(c.number, c.clone());
            state.first_seen_at.insert(c.number, c.enqueued_at);
        }
        state.policy_held_lands.insert(
            7,
            PolicyHeldLand {
                batch_id: 7,
                expected_base: "m0".into(),
                new_tip: "tip-7".into(),
                merged_prs: vec![2],
                merged_shas: BTreeMap::from([(2, "sha-2".into())]),
                held_since: 100,
            },
        );
        for pr in [1, 3, 4] {
            state.parked_prs.insert(
                pr,
                ParkedPr {
                    head_sha: CommitSha(format!("sha-{pr}")),
                    until: UnixSecs::MAX,
                    parks: 0,
                    solo_shard: false,
                },
            );
        }
        state.infra_outage = Some(InfraOutage {
            since: 100,
            until: 400,
            strikes: 3,
            lanes: BTreeSet::from(["lane:global".to_owned()]),
            prs: BTreeSet::from([1, 3, 4]),
            benched: BTreeSet::from([1, 3, 4]),
        });

        assert!(assembled_ids(&step(&mut state, sync_ev(300, "m0", &open), &cfg)).is_empty());
        let effs = step(&mut state, sync_ev(400, "m0", &open), &cfg);
        assert_eq!(
            assembled_ids(&effs)
                .into_iter()
                .map(|(_, _, prs)| prs)
                .collect::<Vec<_>>(),
            vec![vec![1]],
            "benched P0 must probe again once nothing else is schedulable: {effs:?}"
        );
        assert!(
            state
                .parked_prs
                .values()
                .all(|p| p.until <= 400 + OUTAGE_BENCH_MAX_SECS),
            "benches must be finite: {:?}",
            state.parked_prs
        );
    }

    #[test]
    fn p0_honors_remote_policy_backoff_instead_of_spinning_and_preempting() {
        // A permanent repo-wide Policy refusal hits every push carrying P0 #1 (lane:global) while
        // `web` PRs keep landing. Runs take 120s.
        let cfg = QueueConfig {
            max_batch_size: 2,
            batch_slots: vec![0, 1],
            fast_slot: None,
            batch_wait_secs: 0,
            ..QueueConfig::default()
        };
        let mut open: BTreeMap<PrNumber, CandidatePr> = BTreeMap::new();
        open.insert(1, mk_pr(1, Priority::P0, 1, 10));
        for n in 10..30 {
            let mut c = mk_pr(n, Priority::P2, 1, n);
            c.scope = Some("web".into());
            open.insert(n, c);
        }
        let refusal = "To https://example.com/org/repo.git\n ! [remote rejected] main -> main (protected branch hook declined)";
        let mut state = QueueState::default();
        let mut main = CommitSha::from("m0");
        let mut running: BTreeMap<SlotId, (BatchId, UnixSecs)> = BTreeMap::new();
        let mut p0_land_attempts = 0usize;
        let mut preempted_web = 0usize;
        let mut landed: BTreeSet<PrNumber> = BTreeSet::new();
        let mut now = 100u64;
        while now < 100 + 3_600 {
            now += 10;
            let mut queue: VecDeque<Event> = VecDeque::new();
            queue.push_back(sync_ev(
                now,
                &main.0,
                &open.values().cloned().collect::<Vec<_>>(),
            ));
            let done: Vec<(SlotId, BatchId)> = running
                .iter()
                .filter(|(_, (_, started))| now >= started + 120)
                .map(|(&s, &(b, _))| (s, b))
                .collect();
            for (slot, bid) in done {
                running.remove(&slot);
                queue.push_back(finished_ev(now, slot, bid, true));
            }
            while let Some(ev) = queue.pop_front() {
                for eff in step(&mut state, ev, &cfg) {
                    match eff {
                        Effect::AssembleBatch {
                            batch_id,
                            slot,
                            base_sha,
                            candidates,
                            max_prs,
                            ..
                        } => queue.push_back(assembled_ev(
                            now,
                            batch_id,
                            slot,
                            &base_sha.0,
                            candidates.iter().take(max_prs).map(|c| c.number).collect(),
                        )),
                        Effect::StartSlotRun { slot, batch_id, .. } => {
                            running.insert(slot, (batch_id, now));
                        }
                        Effect::CancelSlotRun { slot, batch_id } => {
                            if running.get(&slot).is_some_and(|(b, _)| *b == batch_id) {
                                running.remove(&slot);
                                preempted_web += 1;
                            }
                        }
                        Effect::LandBatch {
                            batch_id,
                            new_tip,
                            merged_prs,
                            ..
                        } => {
                            if merged_prs.contains(&1) {
                                p0_land_attempts += 1;
                                queue.push_back(Event::BatchLandRejectedByRemote {
                                    now,
                                    batch_id,
                                    detail: refusal.into(),
                                });
                            } else {
                                main = new_tip.clone();
                                for pr in &merged_prs {
                                    open.remove(pr);
                                    landed.insert(*pr);
                                }
                                queue.push_back(Event::BatchLanded {
                                    now,
                                    batch_id,
                                    new_main_sha: new_tip,
                                    merged_prs,
                                });
                            }
                        }
                        Effect::InspectMainDrift {
                            slot,
                            batch_id,
                            new_main,
                            elapsed_ratio_pct,
                            ..
                        } => queue.push_back(Event::MainDriftInspected {
                            now,
                            slot,
                            batch_id,
                            new_main,
                            input: MainDriftInput {
                                has_git_conflict: false,
                                conflicting_prs: vec![],
                                paths_overlap: false,
                                touched_global_trigger: false,
                                main_only_touched_fast_paths: false,
                                elapsed_ratio_pct,
                            },
                        }),
                        Effect::RestitchAndLand {
                            batch_id,
                            new_base,
                            candidates,
                        } => {
                            let merged: Vec<PrNumber> =
                                candidates.iter().map(|c| c.number).collect();
                            if merged.contains(&1) {
                                p0_land_attempts += 1;
                                queue.push_back(Event::BatchLandRejectedByRemote {
                                    now,
                                    batch_id,
                                    detail: refusal.into(),
                                });
                            } else {
                                let tip =
                                    CommitSha(format!("restitch-{batch_id}-on-{}", new_base.0));
                                main = tip.clone();
                                for pr in &merged {
                                    open.remove(pr);
                                    landed.insert(*pr);
                                }
                                queue.push_back(Event::BatchLanded {
                                    now,
                                    batch_id,
                                    new_main_sha: tip,
                                    merged_prs: merged,
                                });
                            }
                        }
                        Effect::RejectPr { pr, .. } => panic!("Policy refusal rejected #{pr}"),
                        Effect::SettleNoopPrs { .. }
                        | Effect::FinalizeLandedPr { .. }
                        | Effect::Audit { .. } => {}
                    }
                }
            }
        }
        // 60s -> 180s -> 600s ladder: ~7 refused pushes in 1h, not one per 120s CI cycle (~27).
        assert!(
            p0_land_attempts <= 8,
            "P0 pushed {p0_land_attempts} times in 1h"
        );
        assert!(
            preempted_web <= p0_land_attempts,
            "{preempted_web} healthy web batches preempted for {p0_land_attempts} doomed P0 pushes"
        );
        assert_eq!(
            landed,
            (10..30).collect::<BTreeSet<_>>(),
            "web lane must keep landing"
        );
    }

    #[test]
    fn second_infra_outage_with_the_same_prs_is_detected_after_recovery() {
        let prs: Vec<CandidatePr> = (130..=133).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(4), prs);
        let fail = |_: &[PrNumber]| Some(false);
        for _ in 0..60 {
            h.tick(30, &fail, &|_| None);
        }
        assert_eq!(h.audits("infra_outage_declared"), 1);
        // Another lane's push lands: infra is healthy again; then setup breaks once more.
        h.land_elsewhere("m-other-lane", &fail, &|_| None);
        assert_eq!(h.audits("infra_outage_cleared"), 1);
        assert!(h.state.infra_outage.is_none());
        for _ in 0..60 {
            h.tick(30, &fail, &|_| None);
        }
        assert_eq!(
            h.audits("infra_outage_declared"),
            2,
            "the second outage over the same PRs must be recognised"
        );
        let attempts_after = h
            .log
            .iter()
            .rev()
            .take_while(
                |e| !matches!(e, Effect::Audit { kind, .. } if kind == "infra_outage_declared"),
            )
            .filter(|e| matches!(e, Effect::AssembleBatch { .. }))
            .count();
        assert!(
            attempts_after < 20,
            "{attempts_after} attempts: backoff must be shared again"
        );
        assert!(
            h.state
                .parked_prs
                .keys()
                .filter(|p| h.state.is_parked(**p, h.now))
                .all(|p| {
                    h.state
                        .infra_outage
                        .as_ref()
                        .is_some_and(|o| o.benched.contains(p))
                }),
            "an outage only benches probes, never parks: {:?}",
            h.state.parked_prs
        );
    }

    #[test]
    fn late_reject_pr_callbacks_never_pin_a_rejection_onto_another_sha() {
        let cfg = single_slot_cfg(4);
        let old = mk_pr(40, Priority::P2, 1, 10);
        let mut state = QueueState::default();
        let _ = step(
            &mut state,
            sync_ev(20, "m0", std::slice::from_ref(&old)),
            &cfg,
        );
        let effs = step(
            &mut state,
            Event::BatchAssembled {
                now: 21,
                batch_id: 1,
                slot: 0,
                base_sha: "m0".into(),
                tip_sha: "tip".into(),
                included_prs: vec![],
                noop_prs: vec![],
                rejected_conflicts: vec![(40, vec!["a.rs".into()])],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        assert!(effs.iter().any(
            |e| matches!(e, Effect::RejectPr { pr: 40, head_sha, .. } if *head_sha == old.head_sha)
        ));
        // The author pushes a fix, which is tested and lands before the forge callback for the
        // old rejection arrives.
        let mut fixed = old.clone();
        fixed.head_sha = "sha-40-fixed".into();
        let effs = step(
            &mut state,
            sync_ev(30, "m0", std::slice::from_ref(&fixed)),
            &cfg,
        );
        let (bid, slot, _) = assembled_ids(&effs)[0].clone();
        let _ = step(
            &mut state,
            assembled_ev(31, bid, slot, "m0", vec![40]),
            &cfg,
        );
        let _ = step(&mut state, finished_ev(32, slot, bid, true), &cfg);
        let _ = step(
            &mut state,
            Event::BatchLanded {
                now: 33,
                batch_id: bid,
                new_main_sha: "m1".into(),
                merged_prs: vec![40],
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::PrRejectionFailed {
                pr: 40,
                head_sha: old.head_sha.clone(),
                reason: RejectionReason::MergeConflict {
                    conflicting_files: vec!["a.rs".into()],
                },
            },
            &cfg,
        );
        assert!(
            state.pending_rejections.is_empty(),
            "{:?}",
            state.pending_rejections
        );
        // The forge has not closed the merged PR yet: it must not be rejected at its merged SHA.
        let effs = step(
            &mut state,
            sync_ev(40, "m1", std::slice::from_ref(&fixed)),
            &cfg,
        );
        assert!(
            !effs.iter().any(|e| matches!(e, Effect::RejectPr { .. })),
            "{effs:?}"
        );
    }

    #[test]
    fn remote_refusal_for_an_unknown_batch_backs_off_nothing() {
        let cfg = single_slot_cfg(4);
        let pr = mk_pr(1, Priority::P2, 1, 10);
        let mut state = QueueState::default();
        let _ = step(
            &mut state,
            sync_ev(20, "m0", std::slice::from_ref(&pr)),
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchLandRejectedByRemote {
                now: 21,
                batch_id: 999,
                detail: " ! [remote rejected] main -> main (protected branch hook declined)".into(),
            },
            &cfg,
        );
        assert!(
            state.scope_land_backoff_until.is_empty()
                && state.scope_land_backoff_strikes.is_empty()
        );
    }

    #[test]
    fn outage_is_detected_after_a_lone_transient_failure_was_followed_by_health() {
        let prs: Vec<CandidatePr> = (140..=142).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(1), prs);
        let fail = |_: &[PrNumber]| Some(false);
        // One transient failure of #140, then infra is seen healthy (no outage was active).
        h.tick(30, &fail, &|_| None);
        assert_eq!(h.assembly_failures, 1);
        h.land_elsewhere("m-other-lane", &fail, &|_| None);
        assert!(h.state.infra_outage.is_none() && h.landed.is_empty());
        // Now setup really breaks for everyone: {140}, {141}, {142} are disjoint evidence.
        for _ in 0..60 {
            h.tick(30, &fail, &|_| None);
        }
        assert_eq!(
            h.audits("infra_outage_declared"),
            1,
            "{:?}",
            h.state.parked_prs
        );
    }

    #[test]
    fn unparked_p0_suspect_keeps_emergency_scheduling_instead_of_a_bisect_shard() {
        let cfg = single_slot_cfg(4);
        let p2 = mk_pr(1, Priority::P2, 1, 10);
        let p0 = mk_pr(2, Priority::P0, 1, 10);
        let mut state = QueueState::default();
        let effs = step(
            &mut state,
            sync_ev(20, "m0", std::slice::from_ref(&p2)),
            &cfg,
        );
        let (bid, slot, _) = assembled_ids(&effs)[0].clone();
        let _ = step(&mut state, assembled_ev(21, bid, slot, "m0", vec![1]), &cfg);
        // The P0 suspect's solo park has just ended at the same head.
        state.parked_prs.insert(
            2,
            ParkedPr {
                head_sha: p0.head_sha.clone(),
                until: 30,
                parks: 1,
                solo_shard: true,
            },
        );
        let effs = step(&mut state, sync_ev(30, "m0", &[p2, p0]), &cfg);
        assert!(state.bisect_queue.is_empty(), "{:?}", state.bisect_queue);
        assert!(
            effs.iter().any(|e| matches!(e, Effect::AssembleBatch { candidates, .. } if candidates.iter().any(|c| c.number == 2))),
            "the P0 must preempt the running batch: {effs:?}"
        );
    }

    #[test]
    fn parked_suspect_returns_as_a_solo_shard_instead_of_rejoining_a_batch() {
        // #70 breaks assembly ("transient") whenever it is included. Fresh PRs keep arriving.
        let mut h = Harness::new(
            single_slot_cfg(4),
            vec![
                mk_pr(70, Priority::P2, 1, 10),
                mk_pr(71, Priority::P2, 1, 11),
            ],
        );
        let fail_bad = |prs: &[PrNumber]| prs.contains(&70).then_some(false);
        let mut first_park_at_log = None;
        for next in 100..300 {
            h.open.insert(next, mk_pr(next, Priority::P2, 1, h.now));
            h.tick(30, &fail_bad, &|_| None);
            if first_park_at_log.is_none() && h.state.parked_prs.contains_key(&70) {
                first_park_at_log = Some(h.log.len());
            }
        }
        let start = first_park_at_log.expect("#70 must be parked");
        let retries: Vec<Vec<PrNumber>> = h.log[start..]
            .iter()
            .filter_map(|e| match e {
                Effect::AssembleBatch { candidates, .. }
                    if candidates.iter().any(|c| c.number == 70) =>
                {
                    Some(candidates.iter().map(|c| c.number).collect())
                }
                _ => None,
            })
            .collect();
        assert!(
            retries.len() >= 2,
            "#70 must be retried after its parks: {retries:?}"
        );
        assert!(
            retries.iter().all(|prs| prs == &vec![70]),
            "an unparked suspect must retry solo, never rejoin a batch: {retries:?}"
        );
        assert!(h.rejected().is_empty());
        assert!(h.landed.contains(&71));
    }

    #[test]
    fn watchdog_reissues_a_lost_main_drift_inspection_of_a_completed_batch() {
        let cfg = single_slot_cfg(4);
        let pr = mk_pr(1, Priority::P2, 1, 10);
        let open = vec![pr];
        let mut state = QueueState::default();
        let effs = step(&mut state, sync_ev(20, "m0", &open), &cfg);
        let (bid, slot, _) = assembled_ids(&effs)[0].clone();
        let _ = step(&mut state, assembled_ev(21, bid, slot, "m0", vec![1]), &cfg);
        // `main` advances during the run; that inspection callback is lost (daemon restart)...
        let _ = step(&mut state, sync_ev(30, "m1", &open), &cfg);
        // ...the run passes and parks as completed with another inspection, also lost.
        let effs = step(&mut state, finished_ev(40, slot, bid, true), &cfg);
        assert!(
            effs.iter()
                .any(|e| matches!(e, Effect::InspectMainDrift { .. }))
        );
        assert!(step(&mut state, sync_ev(50, "m1", &open), &cfg).is_empty());
        assert!(step(&mut state, sync_ev(649, "m1", &open), &cfg).is_empty());
        let effs = step(&mut state, sync_ev(650, "m1", &open), &cfg);
        let reissued = effs.iter().find_map(|e| match e {
            Effect::InspectMainDrift {
                batch_id, new_main, ..
            } => Some((*batch_id, new_main.clone())),
            _ => None,
        });
        assert_eq!(reissued, Some((bid, CommitSha::from("m1"))), "{effs:?}");
        let effs = step(
            &mut state,
            Event::MainDriftInspected {
                now: 651,
                slot,
                batch_id: bid,
                new_main: "m1".into(),
                input: MainDriftInput {
                    has_git_conflict: false,
                    conflicting_prs: vec![],
                    paths_overlap: false,
                    touched_global_trigger: false,
                    main_only_touched_fast_paths: true,
                    elapsed_ratio_pct: 100,
                },
            },
            &cfg,
        );
        assert!(
            effs.iter()
                .any(|e| matches!(e, Effect::RestitchAndLand { batch_id, .. } if *batch_id == bid)),
            "{effs:?}"
        );
    }

    #[test]
    fn speculative_child_of_a_landing_parent_whose_prs_closed_is_cancelled() {
        let cfg = QueueConfig {
            max_batch_size: 1,
            batch_slots: vec![0, 1],
            fast_slot: None,
            batch_wait_secs: 0,
            ..QueueConfig::default()
        };
        let p1 = mk_pr(1, Priority::P2, 1, 10);
        let p2 = mk_pr(2, Priority::P2, 1, 11);
        let mut state = QueueState::default();
        let effs = step(
            &mut state,
            sync_ev(20, "m0", std::slice::from_ref(&p1)),
            &cfg,
        );
        let (parent, pslot, _) = assembled_ids(&effs)[0].clone();
        let _ = step(
            &mut state,
            assembled_ev(21, parent, pslot, "m0", vec![1]),
            &cfg,
        );
        let effs = step(
            &mut state,
            sync_ev(22, "m0", &[p1.clone(), p2.clone()]),
            &cfg,
        );
        let (child, cslot, _) = assembled_ids(&effs)[0].clone();
        let _ = step(
            &mut state,
            assembled_ev(23, child, cslot, "tip-parent", vec![2]),
            &cfg,
        );
        assert_eq!(
            state.active_batches[&cslot].speculative_parent,
            Some(parent)
        );
        // Child passes first and waits; the parent passes and starts landing.
        let _ = step(&mut state, finished_ev(30, cslot, child, true), &cfg);
        assert!(state.active_batches[&cslot].completed_waiting_for_parent);
        let effs = step(&mut state, finished_ev(31, pslot, parent, true), &cfg);
        assert!(effs.iter().any(|e| matches!(e, Effect::LandBatch { .. })));
        // The parent's only PR is closed while landing; its land callback never arrives.
        let _ = step(
            &mut state,
            sync_ev(40, "m0", std::slice::from_ref(&p2)),
            &cfg,
        );
        let _ = step(
            &mut state,
            sync_ev(41, "m0", std::slice::from_ref(&p2)),
            &cfg,
        );
        assert!(
            state.active_batches.values().all(|b| b.id != child),
            "orphaned child must not hold its slot forever: {:?}",
            state.active_batches
        );
        assert!(
            state.prs_in_flight().contains(&2),
            "#2 must be re-tested on main"
        );
    }
}
