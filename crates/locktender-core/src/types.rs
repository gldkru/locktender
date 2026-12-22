//! Identifiers, priorities, queue configuration and the candidate PR model shared by every module.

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

#[cfg(test)]
mod tests {
    use super::Priority;
    use crate::test_support::mk_pr;

    #[test]
    fn monster_diff_runs_isolated_from_both_p1_and_regular_p2() {
        let small_p1 = mk_pr(10, Priority::P1, 3, 100);
        let regular_p2 = mk_pr(11, Priority::P2, 4, 100);
        let monster_p2 = mk_pr(12, Priority::P2, 65, 100);
        assert!(!small_p1.can_share_batch_with(&monster_p2, 40));
        assert!(!regular_p2.can_share_batch_with(&monster_p2, 40));
        assert!(small_p1.can_share_batch_with(&regular_p2, 40));
    }
}
