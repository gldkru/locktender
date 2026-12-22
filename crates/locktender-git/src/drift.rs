//! Reactions to a moved target branch: drift analysis of a tested batch and sync of open PR branches.

use locktender_core::{
    CandidatePr, CommitSha, ConflictResolveStrategy, ConflictResolverRule, MainDriftInput,
    MergeStrategy, PrNumber, match_conflict_resolvers, path_matches_any,
};

use crate::engine::GitEngine;
use crate::error::GitError;
use crate::merge::MergeTreeOutcome;
use crate::resolve::ConflictResolveContext;

/// Builds a proactive `[open_prs]` conflict-sync merge commit (`-p <pr_head_sha> -p <target_sha>`)
/// when 100% of conflicting files match `ctx.resolvers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchSyncOutcome {
    /// `pr_head_sha` already contains `target_sha` or merges cleanly with zero Git conflicts.
    CleanOrUpToDate,
    /// Conflict matched a `Regenerate` resolver, but no idle warm slot was free right now; retry when a slot frees up.
    DeferredNeedWarmSlot,
    /// 100% of conflicting files matched `ctx.resolvers` and were auto-healed into `new_branch_tip`.
    AutoHealed {
        new_branch_tip: CommitSha,
        healed_files: Vec<String>,
        used_resolvers: Vec<String>,
    },
    /// At least one conflicting file did not match `ctx.resolvers` (or a resolver failed/violated its path whitelist).
    CodeConflict {
        conflicting_files: Vec<String>,
        /// Why a matching `regenerate` resolver did not heal the conflict (exit status, timeout, or
        /// whitelist violation plus a bounded output tail); `None` for plain unmatched conflicts.
        regen_failure: Option<String>,
    },
}

impl GitEngine {
    /// Computes `MainDriftInput` (`RFC 0002` Section 4) when `main` advances from `old_base` to `new_main`
    /// while a batch (`batch_tip`) is running.
    #[allow(clippy::too_many_arguments)]
    pub fn analyze_main_drift(
        &self,
        old_base: &CommitSha,
        new_main: &CommitSha,
        batch_tip: &CommitSha,
        candidates: &[CandidatePr],
        global_trigger_paths: &[String],
        fast_track_paths: &[String],
        elapsed_ratio_pct: u8,
    ) -> Result<MainDriftInput, GitError> {
        self.analyze_main_drift_with_resolvers(
            old_base,
            new_main,
            batch_tip,
            candidates,
            global_trigger_paths,
            fast_track_paths,
            &[],
            elapsed_ratio_pct,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn analyze_main_drift_with_resolvers(
        &self,
        old_base: &CommitSha,
        new_main: &CommitSha,
        batch_tip: &CommitSha,
        candidates: &[CandidatePr],
        global_trigger_paths: &[String],
        fast_track_paths: &[String],
        resolvers: &[ConflictResolverRule],
        elapsed_ratio_pct: u8,
    ) -> Result<MainDriftInput, GitError> {
        match self.check_merge_tree(new_main, batch_tip)? {
            MergeTreeOutcome::Conflicted {
                conflicting_files, ..
            } => {
                // If 100% of conflicting drift files are covered by `[[queue.conflict_resolvers]]`
                // (and no fork PR would require `Regenerate`), signal a rebuild onto `new_main`.
                let any_fork = candidates.iter().any(|c| c.is_fork);
                let drift_resolvers: Vec<ConflictResolverRule> = if any_fork {
                    resolvers
                        .iter()
                        .filter(|r| r.strategy != ConflictResolveStrategy::Regenerate)
                        .cloned()
                        .collect()
                } else {
                    resolvers.to_vec()
                };
                if match_conflict_resolvers(&conflicting_files, &drift_resolvers).is_some() {
                    return Ok(MainDriftInput {
                        has_git_conflict: false,
                        conflicting_prs: Vec::new(),
                        touched_global_trigger: true,
                        paths_overlap: true,
                        main_only_touched_fast_paths: false,
                        elapsed_ratio_pct,
                    });
                }

                // Pinpoint which specific PR(s) in the batch have unresolvable conflicts with `new_main`
                // without ever executing `Regenerate` commands inside drift inspection.
                let pure_resolvers: Vec<ConflictResolverRule> = resolvers
                    .iter()
                    .filter(|r| r.strategy != ConflictResolveStrategy::Regenerate)
                    .cloned()
                    .collect();
                let chain = self.build_batch_chain_up_to_with_resolvers(
                    0,
                    new_main,
                    candidates,
                    candidates.len(),
                    MergeStrategy::NoFf,
                    &ConflictResolveContext {
                        resolvers: &pure_resolvers,
                        work_slot: None,
                        ci_slot: None,
                        preserve_caches: &[],
                        sandbox: None,
                        trusted_base: false,
                    },
                )?;
                let culprits = if !chain.rejected_conflicts.is_empty() {
                    chain.rejected_conflicts
                } else {
                    candidates
                        .first()
                        .map(|c| vec![(c.number, conflicting_files)])
                        .unwrap_or_default()
                };
                Ok(MainDriftInput {
                    has_git_conflict: true,
                    conflicting_prs: culprits,
                    touched_global_trigger: true,
                    paths_overlap: true,
                    main_only_touched_fast_paths: false,
                    elapsed_ratio_pct,
                })
            }
            MergeTreeOutcome::Clean { .. } => {
                let main_diff = self.changed_files(old_base, new_main)?;
                let batch_diff = self.changed_files(old_base, batch_tip)?;

                let touched_global_trigger = main_diff
                    .iter()
                    .any(|p| path_matches_any(p, global_trigger_paths));
                let paths_overlap = !main_diff.is_disjoint(&batch_diff);
                let main_only_touched_fast_paths = !main_diff.is_empty()
                    && main_diff
                        .iter()
                        .all(|p| path_matches_any(p, fast_track_paths));

                Ok(MainDriftInput {
                    has_git_conflict: false,
                    conflicting_prs: Vec::new(),
                    touched_global_trigger,
                    paths_overlap,
                    main_only_touched_fast_paths,
                    elapsed_ratio_pct,
                })
            }
        }
    }

    /// Inspects an open PR/MR branch (`pr_head_sha`) against `target_sha` in `bare.git` memory (`~10 ms`).
    /// - If clean or already up-to-date: returns `CleanOrUpToDate` (never creates unnecessary merge commits).
    /// - If 100% of conflicts match `ctx.resolvers`: runs resolvers and constructs a 2-parent merge commit
    ///   `-p <pr_head_sha> -p <target_sha>` ready for non-force CAS fast-forward push onto the PR branch.
    /// - Otherwise: returns `CodeConflict { conflicting_files }` for deduplicated author/agent notification.
    ///
    /// `Regenerate` resolvers apply only when `ctx.trusted_base` attests `target_sha` and `pr_is_fork`
    /// is `false`; otherwise only pure in-memory resolvers (`ours`/`theirs`/`union`) are considered.
    pub fn build_branch_sync_merge_commit(
        &self,
        _pr_number: PrNumber,
        pr_head_sha: &CommitSha,
        target_sha: &CommitSha,
        commit_message: &str,
        pr_is_fork: bool,
        ctx: &ConflictResolveContext<'_>,
    ) -> Result<BranchSyncOutcome, GitError> {
        if self.is_ancestor(target_sha, pr_head_sha)? {
            return Ok(BranchSyncOutcome::CleanOrUpToDate);
        }

        match self.check_merge_tree(target_sha, pr_head_sha)? {
            MergeTreeOutcome::Clean { .. } => Ok(BranchSyncOutcome::CleanOrUpToDate),
            MergeTreeOutcome::Conflicted {
                conflicted_tree_oid,
                conflicting_files,
            } => {
                let untrusted_resolvers: Vec<ConflictResolverRule>;
                let untrusted_ctx;
                let ctx = if ctx.trusted_base && !pr_is_fork {
                    ctx
                } else {
                    untrusted_resolvers = ctx
                        .resolvers
                        .iter()
                        .filter(|r| r.strategy != ConflictResolveStrategy::Regenerate)
                        .cloned()
                        .collect();
                    untrusted_ctx = ConflictResolveContext {
                        resolvers: &untrusted_resolvers,
                        work_slot: None,
                        ci_slot: None,
                        preserve_caches: &[],
                        sandbox: None,
                        trusted_base: false,
                    };
                    &untrusted_ctx
                };
                let Some(plan) = match_conflict_resolvers(&conflicting_files, ctx.resolvers) else {
                    return Ok(BranchSyncOutcome::CodeConflict {
                        conflicting_files,
                        regen_failure: None,
                    });
                };
                let needs_slot = plan
                    .iter()
                    .any(|(_, rule)| rule.strategy == ConflictResolveStrategy::Regenerate);
                if needs_slot && ctx.work_slot.is_none() {
                    return Ok(BranchSyncOutcome::DeferredNeedWarmSlot);
                }

                match self
                    .try_auto_resolve_conflicted_tree(
                        None,
                        target_sha,
                        pr_head_sha,
                        &conflicted_tree_oid,
                        &conflicting_files,
                        ctx,
                    )?
                    .into_result()
                {
                    Ok((resolved_tree_oid, used_resolvers)) => {
                        let new_branch_tip = self.commit_merge_tree(
                            &resolved_tree_oid,
                            pr_head_sha,
                            target_sha,
                            commit_message,
                        )?;
                        Ok(BranchSyncOutcome::AutoHealed {
                            new_branch_tip,
                            healed_files: conflicting_files,
                            used_resolvers,
                        })
                    }
                    Err(regen_failure) => Ok(BranchSyncOutcome::CodeConflict {
                        conflicting_files,
                        regen_failure,
                    }),
                }
            }
        }
    }
}
