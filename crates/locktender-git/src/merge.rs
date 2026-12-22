//! In-memory merges: `merge-tree` checks, batch chains per merge strategy, and commit creation.

use locktender_core::{
    BatchId, CandidatePr, CommitSha, ConflictResolveStrategy, ConflictResolverRule, MergeStrategy,
    PrNumber,
};

use crate::engine::{GitEngine, is_valid_git_oid};
use crate::error::GitError;
use crate::process::local_git;
use crate::resolve::ConflictResolveContext;
use crate::worktree::CacheNamespace;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeTreeOutcome {
    Clean {
        tree_oid: String,
    },
    Conflicted {
        conflicted_tree_oid: String,
        conflicting_files: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutoResolvedConflict {
    pub pr: PrNumber,
    pub files: Vec<String>,
    pub resolvers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeChainResult {
    pub tip_sha: CommitSha,
    pub included_prs: Vec<PrNumber>,
    pub noop_prs: Vec<PrNumber>,
    pub rejected_conflicts: Vec<(PrNumber, Vec<String>)>,
    pub auto_resolved: Vec<AutoResolvedConflict>,
    /// Rejected PRs whose matching `regenerate` resolver failed, with exit status/timeout/whitelist
    /// detail and a bounded tail of the command's combined stdout/stderr.
    pub regen_failures: Vec<(PrNumber, String)>,
}

enum RebaseReplayOutcome {
    Noop,
    Clean {
        new_tip: CommitSha,
        new_tree: String,
        resolved_files: Vec<String>,
        resolver_names: Vec<String>,
    },
    Conflicted {
        conflicting_files: Vec<String>,
        regen_failure: Option<String>,
    },
}

impl GitEngine {
    /// Runs a 3-way merge purely in `bare.git` object memory without touching any worktree.
    pub fn check_merge_tree(
        &self,
        lhs_commit: &CommitSha,
        rhs_commit: &CommitSha,
    ) -> Result<MergeTreeOutcome, GitError> {
        self.check_merge_tree_inner(None, lhs_commit, rhs_commit)
    }

    /// Runs a 3-way merge with an explicit `--merge-base=<base_oid>` purely in `bare.git` memory
    /// (used for worktree-free multi-commit linear rebase replay in `RFC 0006` Section 5).
    pub fn check_merge_tree_with_base(
        &self,
        base_oid: &str,
        lhs_commit: &CommitSha,
        rhs_commit: &CommitSha,
    ) -> Result<MergeTreeOutcome, GitError> {
        self.check_merge_tree_inner(Some(base_oid), lhs_commit, rhs_commit)
    }

    fn check_merge_tree_inner(
        &self,
        explicit_base: Option<&str>,
        lhs_commit: &CommitSha,
        rhs_commit: &CommitSha,
    ) -> Result<MergeTreeOutcome, GitError> {
        let base_flag = explicit_base.map(|b| format!("--merge-base={b}"));
        let cmd_desc = format!(
            "git merge-tree --write-tree --name-only --no-messages {} {} {}",
            base_flag.as_deref().unwrap_or(""),
            lhs_commit.as_str(),
            rhs_commit.as_str()
        );
        let mut cmd = local_git();
        cmd.arg("--git-dir").arg(&self.bare_dir).args([
            "merge-tree",
            "--write-tree",
            "--name-only",
            "--no-messages",
        ]);
        if let Some(ref flag) = base_flag {
            cmd.arg(flag);
        }
        let output = cmd
            .args([lhs_commit.as_str(), rhs_commit.as_str()])
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        if output.status.success() {
            let tree_oid = stdout
                .lines()
                .next()
                .map(str::trim)
                .filter(|s| is_valid_git_oid(s))
                .ok_or_else(|| GitError::CommandFailed {
                    cmd: cmd_desc.clone(),
                    code: output.status.code(),
                    stderr: if stderr.is_empty() {
                        format!("invalid tree OID in merge-tree stdout: `{}`", stdout.trim())
                    } else {
                        stderr.clone()
                    },
                })?
                .to_owned();
            return Ok(MergeTreeOutcome::Clean { tree_oid });
        }

        if output.status.code() == Some(1) {
            let mut lines = stdout.lines();
            let conflicted_tree_oid = lines.next().map(str::trim).unwrap_or("").to_owned();
            let files: Vec<String> = lines
                .map(str::trim)
                .take_while(|line| !line.is_empty())
                .map(ToOwned::to_owned)
                .collect();
            // Only classify exit 1 as a merge conflict when stdout carries a valid 40/64-hex
            // conflicted tree OID AND at least one conflicted file path; otherwise (e.g. an
            // unfetched/unknown SHA race or unrelated-histories error with empty stdout) return
            // `Err(GitError::CommandFailed)` so valid PRs are never falsely rejected as conflicts!
            if is_valid_git_oid(&conflicted_tree_oid) && !files.is_empty() {
                return Ok(MergeTreeOutcome::Conflicted {
                    conflicted_tree_oid,
                    conflicting_files: files,
                });
            }
        }

        Err(GitError::CommandFailed {
            cmd: cmd_desc,
            code: output.status.code(),
            stderr,
        })
    }

    /// Folds all `candidates` onto `base_sha` as a chain of genuine 2-parent `--no-ff` merge commits.
    pub fn build_no_ff_chain(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
    ) -> Result<MergeChainResult, GitError> {
        self.build_batch_chain_up_to(
            batch_id,
            base_sha,
            candidates,
            candidates.len(),
            MergeStrategy::NoFf,
        )
    }

    /// Folds all `candidates` onto `base_sha` using the specified `MergeStrategy` (`no_ff`, `squash`, or `rebase`).
    pub fn build_batch_chain(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
        strategy: MergeStrategy,
    ) -> Result<MergeChainResult, GitError> {
        self.build_batch_chain_up_to(batch_id, base_sha, candidates, candidates.len(), strategy)
    }

    /// Greedily folds up to `max_prs` non-conflicting candidates from `candidates` onto `base_sha` using `--no-ff`.
    pub fn build_no_ff_chain_up_to(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
        max_prs: usize,
    ) -> Result<MergeChainResult, GitError> {
        self.build_batch_chain_up_to(batch_id, base_sha, candidates, max_prs, MergeStrategy::NoFf)
    }

    /// Greedily folds up to `max_prs` non-conflicting candidates from `candidates` onto `base_sha`
    /// under `strategy` (`no_ff`, `squash`, or worktree-free multi-commit `rebase`),
    /// ejecting conflicting PRs in milliseconds and backfilling from subsequent pool candidates.
    pub fn build_batch_chain_up_to(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
        max_prs: usize,
        strategy: MergeStrategy,
    ) -> Result<MergeChainResult, GitError> {
        self.build_batch_chain_up_to_with_resolvers(
            batch_id,
            base_sha,
            candidates,
            max_prs,
            strategy,
            &ConflictResolveContext::default(),
        )
    }

    /// Greedily folds up to `max_prs` candidates onto `base_sha`, automatically resolving conflicts
    /// when **100%** of a PR's `conflicting_files` match `resolve_ctx.resolvers` (`[[queue.conflict_resolvers]]`).
    pub fn build_batch_chain_up_to_with_resolvers(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
        max_prs: usize,
        strategy: MergeStrategy,
        resolve_ctx: &ConflictResolveContext<'_>,
    ) -> Result<MergeChainResult, GitError> {
        let cap = max_prs.max(1);
        let mut acc = base_sha.clone();
        let mut current_tree = self
            .run_bare(&["rev-parse", &format!("{}^{{tree}}", acc.as_str())])?
            .trim()
            .to_owned();
        let mut included_prs = Vec::with_capacity(cap.min(candidates.len()));
        let mut noop_prs = Vec::new();
        let mut rejected_conflicts = Vec::new();
        let mut auto_resolved = Vec::new();
        let mut regen_failures = Vec::new();

        // Whole-tree trust guard: `Regenerate` executes the tree it heals (`npm install`, `go generate`),
        // so it may run only while EVERY commit in that tree is trusted. `chain_trusted` starts from the
        // caller's base attestation and is cleared permanently once any fork PR is folded into `acc`;
        // from then on (and for fork PRs themselves) only pure in-memory resolvers apply.
        let untrusted_resolvers: Vec<ConflictResolverRule> = resolve_ctx
            .resolvers
            .iter()
            .filter(|r| r.strategy != ConflictResolveStrategy::Regenerate)
            .cloned()
            .collect();
        let untrusted_ctx = ConflictResolveContext {
            resolvers: &untrusted_resolvers,
            work_slot: None,
            ci_slot: None,
            preserve_caches: &[],
            sandbox: None,
            trusted_base: false,
        };
        let mut chain_trusted = resolve_ctx.trusted_base;

        for pr in candidates {
            if included_prs.len() >= cap {
                break;
            }
            let effective_ctx = if chain_trusted && !pr.is_fork {
                resolve_ctx
            } else {
                &untrusted_ctx
            };
            match strategy {
                MergeStrategy::NoFf | MergeStrategy::Squash => {
                    let resolved_outcome = match self.check_merge_tree(&acc, &pr.head_sha)? {
                        MergeTreeOutcome::Clean { tree_oid } => Ok((tree_oid, None)),
                        MergeTreeOutcome::Conflicted {
                            conflicted_tree_oid,
                            conflicting_files,
                        } => match self
                            .try_auto_resolve_conflicted_tree(
                                None,
                                &acc,
                                &pr.head_sha,
                                &conflicted_tree_oid,
                                &conflicting_files,
                                effective_ctx,
                            )?
                            .into_result()
                        {
                            Ok((healed_tree, resolver_names)) => Ok((
                                healed_tree,
                                Some(AutoResolvedConflict {
                                    pr: pr.number,
                                    files: conflicting_files,
                                    resolvers: resolver_names,
                                }),
                            )),
                            Err(regen_failure) => Err((conflicting_files, regen_failure)),
                        },
                    };

                    match resolved_outcome {
                        Ok((tree_oid, healed_meta)) => {
                            if tree_oid == current_tree {
                                noop_prs.push(pr.number);
                                continue;
                            }
                            if strategy == MergeStrategy::NoFf {
                                let message = format!(
                                    "Merge PR #{}: {} [locktender batch {}]",
                                    pr.number, pr.title, batch_id
                                );
                                acc = self.commit_merge_tree(
                                    &tree_oid,
                                    &acc,
                                    &pr.head_sha,
                                    &message,
                                )?;
                            } else {
                                let (author_name, author_email, _) =
                                    self.read_commit_author_and_body(&pr.head_sha);
                                let message = format!(
                                    "{} (#{}) [locktender batch {}]",
                                    pr.title, pr.number, batch_id
                                );
                                acc = self.commit_linear_tree(
                                    &tree_oid,
                                    &acc,
                                    &author_name,
                                    &author_email,
                                    &message,
                                )?;
                            }
                            current_tree = tree_oid;
                            included_prs.push(pr.number);
                            chain_trusted &= !pr.is_fork;
                            if let Some(meta) = healed_meta {
                                auto_resolved.push(meta);
                            }
                        }
                        Err((conflicting_files, regen_failure)) => {
                            if let Some(detail) = regen_failure {
                                regen_failures.push((pr.number, detail));
                            }
                            rejected_conflicts.push((pr.number, conflicting_files));
                        }
                    }
                }
                MergeStrategy::Rebase => {
                    match self.replay_pr_commits_linear(
                        &acc,
                        &current_tree,
                        &pr.head_sha,
                        effective_ctx,
                    )? {
                        RebaseReplayOutcome::Noop => {
                            noop_prs.push(pr.number);
                        }
                        RebaseReplayOutcome::Clean {
                            new_tip,
                            new_tree,
                            resolved_files,
                            resolver_names,
                        } => {
                            acc = new_tip;
                            current_tree = new_tree;
                            included_prs.push(pr.number);
                            chain_trusted &= !pr.is_fork;
                            if !resolved_files.is_empty() {
                                auto_resolved.push(AutoResolvedConflict {
                                    pr: pr.number,
                                    files: resolved_files,
                                    resolvers: resolver_names,
                                });
                            }
                        }
                        RebaseReplayOutcome::Conflicted {
                            conflicting_files,
                            regen_failure,
                        } => {
                            if let Some(detail) = regen_failure {
                                regen_failures.push((pr.number, detail));
                            }
                            rejected_conflicts.push((pr.number, conflicting_files));
                        }
                    }
                }
            }
        }

        // Align `work_slot` to the final assembled `acc` so the upcoming `StartSlotRun` hits the
        // zero-checkout fast path (`regenerate` itself ran in the separate `regen-<slot>` worktree).
        // `acc` lands in a CI slot, so it goes through the cache-namespace switch with the trust of
        // the tree itself: once a fork PR is folded in, the trusted caches are parked BEFORE any of
        // its files are written.
        if !auto_resolved.is_empty()
            && let Some(slot) = resolve_ctx.ci_slot
            && resolve_ctx.work_slot == Some(slot)
        {
            let _ = self.prepare_slot_worktree_for_ci(
                slot,
                &acc,
                resolve_ctx.preserve_caches,
                CacheNamespace::from_trusted(chain_trusted),
            );
        }

        Ok(MergeChainResult {
            tip_sha: acc,
            included_prs,
            noop_prs,
            rejected_conflicts,
            auto_resolved,
            regen_failures,
        })
    }

    pub(super) fn commit_merge_tree(
        &self,
        tree_oid: &str,
        first_parent: &CommitSha,
        second_parent: &CommitSha,
        message: &str,
    ) -> Result<CommitSha, GitError> {
        let cmd_desc = format!("git commit-tree {tree_oid}");
        let output = local_git()
            .arg("--git-dir")
            .arg(&self.bare_dir)
            .env("GIT_AUTHOR_NAME", "locktender-bot")
            .env("GIT_AUTHOR_EMAIL", "locktender-bot@localhost")
            .env("GIT_COMMITTER_NAME", "locktender-bot")
            .env("GIT_COMMITTER_EMAIL", "locktender-bot@localhost")
            .args([
                "commit-tree",
                tree_oid,
                "-p",
                first_parent.as_str(),
                "-p",
                second_parent.as_str(),
                "-m",
                message,
            ])
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;

        if !output.status.success() {
            return Err(GitError::CommandFailed {
                cmd: cmd_desc,
                code: output.status.code(),
                stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }

        let sha = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if sha.is_empty() {
            return Err(GitError::EmptyOutput { cmd: cmd_desc });
        }
        Ok(CommitSha(sha))
    }

    pub(super) fn commit_linear_tree(
        &self,
        tree_oid: &str,
        parent: &CommitSha,
        author_name: &str,
        author_email: &str,
        message: &str,
    ) -> Result<CommitSha, GitError> {
        let cmd_desc = format!("git commit-tree {tree_oid} -p {}", parent.as_str());
        let output = local_git()
            .arg("--git-dir")
            .arg(&self.bare_dir)
            .env("GIT_AUTHOR_NAME", author_name)
            .env("GIT_AUTHOR_EMAIL", author_email)
            .env("GIT_COMMITTER_NAME", "locktender-bot")
            .env("GIT_COMMITTER_EMAIL", "locktender-bot@localhost")
            .args([
                "commit-tree",
                tree_oid,
                "-p",
                parent.as_str(),
                "-m",
                message,
            ])
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;

        if !output.status.success() {
            return Err(GitError::CommandFailed {
                cmd: cmd_desc,
                code: output.status.code(),
                stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }
        let sha = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if sha.is_empty() {
            return Err(GitError::EmptyOutput { cmd: cmd_desc });
        }
        Ok(CommitSha(sha))
    }

    /// Returns the commit author's email or display name from `bare.git` for human/agent conflict routing.
    pub fn commit_author_handle(&self, commit: &CommitSha) -> Option<String> {
        let (name, email, _) = self.read_commit_author_and_body(commit);
        if !email.is_empty() && email != "locktender-bot@localhost" {
            Some(email)
        } else if !name.is_empty() && name != "locktender-bot" {
            Some(name)
        } else {
            None
        }
    }

    fn read_commit_author_and_body(&self, commit: &CommitSha) -> (String, String, String) {
        let raw = self
            .run_bare(&["log", "-1", "--format=%an%n%ae%n%B", commit.as_str()])
            .unwrap_or_default();
        let mut lines = raw.lines();
        let name = lines
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("locktender-bot")
            .to_owned();
        let email = lines
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("locktender-bot@localhost")
            .to_owned();
        let body = lines.collect::<Vec<_>>().join("\n").trim().to_owned();
        (name, email, body)
    }

    fn replay_pr_commits_linear(
        &self,
        base_tip: &CommitSha,
        base_tree: &str,
        pr_head: &CommitSha,
        resolve_ctx: &ConflictResolveContext<'_>,
    ) -> Result<RebaseReplayOutcome, GitError> {
        let merge_base = self.merge_base(base_tip.as_str(), pr_head.as_str())?;
        let range = format!("{merge_base}..{}", pr_head.as_str());
        let rev_list = self.run_bare(&["rev-list", "--reverse", "--first-parent", &range])?;
        let commits: Vec<&str> = rev_list
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        if commits.is_empty() {
            return Ok(RebaseReplayOutcome::Noop);
        }

        let mut cur_tip = base_tip.clone();
        let mut cur_tree = base_tree.to_owned();
        let mut resolved_files = Vec::new();
        let mut resolver_names = Vec::new();

        for c_str in commits {
            let commit_sha = CommitSha(c_str.to_owned());
            let parent_oid = self
                .run_bare(&["rev-parse", &format!("{c_str}^")])?
                .trim()
                .to_owned();
            let tree_oid =
                match self.check_merge_tree_with_base(&parent_oid, &cur_tip, &commit_sha)? {
                    MergeTreeOutcome::Clean { tree_oid } => tree_oid,
                    MergeTreeOutcome::Conflicted {
                        conflicted_tree_oid,
                        conflicting_files,
                    } => match self
                        .try_auto_resolve_conflicted_tree(
                            Some(&parent_oid),
                            &cur_tip,
                            &commit_sha,
                            &conflicted_tree_oid,
                            &conflicting_files,
                            resolve_ctx,
                        )?
                        .into_result()
                    {
                        Ok((healed_tree, names)) => {
                            for f in conflicting_files {
                                if !resolved_files.contains(&f) {
                                    resolved_files.push(f);
                                }
                            }
                            for n in names {
                                if !resolver_names.contains(&n) {
                                    resolver_names.push(n);
                                }
                            }
                            healed_tree
                        }
                        Err(regen_failure) => {
                            return Ok(RebaseReplayOutcome::Conflicted {
                                conflicting_files,
                                regen_failure,
                            });
                        }
                    },
                };

            if tree_oid == cur_tree {
                continue;
            }
            let (author_name, author_email, body) = self.read_commit_author_and_body(&commit_sha);
            let msg = if body.is_empty() {
                format!("Rebased {}", &c_str[..c_str.len().min(8)])
            } else {
                body
            };
            cur_tip =
                self.commit_linear_tree(&tree_oid, &cur_tip, &author_name, &author_email, &msg)?;
            cur_tree = tree_oid;
        }

        if cur_tree == base_tree {
            Ok(RebaseReplayOutcome::Noop)
        } else {
            Ok(RebaseReplayOutcome::Clean {
                new_tip: cur_tip,
                new_tree: cur_tree,
                resolved_files,
                resolver_names,
            })
        }
    }
}

#[cfg(test)]
mod tests;
