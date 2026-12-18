//! Pure Git + SQLite branch-queue `Forge` (`forge = "git"`).
//!
//! Enables direct branch queueing (`locktender enqueue --branch feature/foo --priority p1`) against
//! any SSH or local Git repository (such as `ci-host:/srv/git/acme/app.git`)
//! without requiring GitHub Pull Requests or `GITHUB_TOKEN`.

use std::path::PathBuf;

use locktender_core::{CandidatePr, CommitSha, MergeStrategy, PrNumber, RejectionReason};
use locktender_forge::external_forge::ExternalForge;
use locktender_forge::github::GitHubForge;
use locktender_forge::gitlab::GitLabForge;
use locktender_forge::{AdapterError, Forge, GateStatus, OpenPrBranch};
use locktender_git::GitEngine;

use crate::store::{SqliteStore, unix_now};

#[derive(Clone)]
pub struct GitBranchForge {
    git: GitEngine,
    db_path: PathBuf,
    target_branch: String,
}

impl GitBranchForge {
    pub fn new(git: GitEngine, db_path: PathBuf, target_branch: String) -> Self {
        Self {
            git,
            db_path,
            target_branch,
        }
    }
}

impl Forge for GitBranchForge {
    async fn fetch_target_head(&self, branch: &str) -> Result<CommitSha, AdapterError> {
        self.git.sync_local_branch_ref(branch);
        self.git
            .rev_parse(&format!("refs/remotes/origin/{branch}"))
            .map_err(|e| AdapterError::Forge(format!("failed to resolve origin/{branch}: {e}")))
    }

    async fn list_queued_prs(&self) -> Result<Vec<CandidatePr>, AdapterError> {
        let store = SqliteStore::open(&self.db_path)
            .map_err(|e| AdapterError::Forge(format!("sqlite open failed: {e}")))?;
        let tickets = store
            .list_branch_tickets(Some("queued"), 500)
            .map_err(|e| AdapterError::Forge(format!("list_branch_tickets failed: {e}")))?;

        let main_sha = self.fetch_target_head(&self.target_branch).await?;
        let now = unix_now();
        let mut out = Vec::new();

        for t in tickets {
            let remote_ref = format!("refs/remotes/origin/{}", t.branch);
            let Ok(head_sha) = self.git.rev_parse(&remote_ref) else {
                // Branch not pushed to remote yet or deleted; skip until visible on origin.
                continue;
            };

            if self.git.is_ancestor(&head_sha, &main_sha).unwrap_or(false) {
                let _ = store.mark_branches_merged(&[t.id], &main_sha, now);
                continue;
            }

            let author = t
                .author
                .or_else(|| self.git.commit_author_handle(&head_sha));
            out.push(CandidatePr {
                number: t.id,
                title: t.branch,
                head_sha,
                priority: t.priority,
                changed_files_count: 1,
                enqueued_at: t.enqueued_at,
                scope: None,
                author,
                is_fork: false,
            });
        }

        Ok(out)
    }

    async fn set_gate_status(
        &self,
        _sha: &CommitSha,
        _context: &str,
        _status: GateStatus,
        _description: &str,
    ) -> Result<(), AdapterError> {
        Ok(())
    }

    async fn reject_pr(&self, pr: PrNumber, reason: &RejectionReason) -> Result<(), AdapterError> {
        let store = SqliteStore::open(&self.db_path)
            .map_err(|e| AdapterError::Forge(format!("sqlite open failed: {e}")))?;
        store
            .mark_branch_rejected(pr, reason, unix_now())
            .map_err(|e| AdapterError::Forge(format!("mark_branch_rejected failed: {e}")))
    }

    async fn list_open_prs_for_conflict_watch(&self) -> Result<Vec<OpenPrBranch>, AdapterError> {
        let store = SqliteStore::open(&self.db_path)
            .map_err(|e| AdapterError::Forge(format!("sqlite open failed: {e}")))?;
        let tickets = store
            .list_branch_tickets(Some("queued"), 500)
            .map_err(|e| AdapterError::Forge(format!("list_branch_tickets failed: {e}")))?;
        let mut out = Vec::new();
        for t in tickets {
            let remote_ref = format!("refs/remotes/origin/{}", t.branch);
            let Ok(head_sha) = self.git.rev_parse(&remote_ref) else {
                continue;
            };
            let author = t
                .author
                .or_else(|| self.git.commit_author_handle(&head_sha));
            out.push(OpenPrBranch {
                number: t.id,
                title: t.branch.clone(),
                source_branch: Some(t.branch),
                head_sha,
                author,
            });
        }
        Ok(out)
    }
}

/// Polymorphic runtime `Forge` dispatcher supporting `forge = "git"`, `"github"`, `"gitlab"`, and `"external"`.
#[derive(Clone)]
pub enum RuntimeForge {
    Git(GitBranchForge),
    GitHub(GitHubForge),
    GitLab(GitLabForge),
    External(ExternalForge),
}

impl Forge for RuntimeForge {
    async fn fetch_target_head(&self, branch: &str) -> Result<CommitSha, AdapterError> {
        match self {
            Self::Git(f) => f.fetch_target_head(branch).await,
            Self::GitHub(f) => f.fetch_target_head(branch).await,
            Self::GitLab(f) => f.fetch_target_head(branch).await,
            Self::External(f) => f.fetch_target_head(branch).await,
        }
    }

    async fn list_queued_prs(&self) -> Result<Vec<CandidatePr>, AdapterError> {
        match self {
            Self::Git(f) => f.list_queued_prs().await,
            Self::GitHub(f) => f.list_queued_prs().await,
            Self::GitLab(f) => f.list_queued_prs().await,
            Self::External(f) => f.list_queued_prs().await,
        }
    }

    async fn set_gate_status(
        &self,
        sha: &CommitSha,
        context: &str,
        status: GateStatus,
        description: &str,
    ) -> Result<(), AdapterError> {
        match self {
            Self::Git(f) => f.set_gate_status(sha, context, status, description).await,
            Self::GitHub(f) => f.set_gate_status(sha, context, status, description).await,
            Self::GitLab(f) => f.set_gate_status(sha, context, status, description).await,
            Self::External(f) => f.set_gate_status(sha, context, status, description).await,
        }
    }

    async fn reject_pr(&self, pr: PrNumber, reason: &RejectionReason) -> Result<(), AdapterError> {
        match self {
            Self::Git(f) => f.reject_pr(pr, reason).await,
            Self::GitHub(f) => f.reject_pr(pr, reason).await,
            Self::GitLab(f) => f.reject_pr(pr, reason).await,
            Self::External(f) => f.reject_pr(pr, reason).await,
        }
    }

    async fn finalize_linear_landed_prs(
        &self,
        prs: &[PrNumber],
        landed_tip: &CommitSha,
        strategy: MergeStrategy,
    ) -> Result<(), AdapterError> {
        match self {
            Self::Git(f) => f.finalize_linear_landed_prs(prs, landed_tip, strategy).await,
            Self::GitHub(f) => f.finalize_linear_landed_prs(prs, landed_tip, strategy).await,
            Self::GitLab(f) => f.finalize_linear_landed_prs(prs, landed_tip, strategy).await,
            Self::External(f) => f.finalize_linear_landed_prs(prs, landed_tip, strategy).await,
        }
    }

    async fn list_open_prs_for_conflict_watch(&self) -> Result<Vec<OpenPrBranch>, AdapterError> {
        match self {
            Self::Git(f) => f.list_open_prs_for_conflict_watch().await,
            Self::GitHub(f) => f.list_open_prs_for_conflict_watch().await,
            Self::GitLab(f) => f.list_open_prs_for_conflict_watch().await,
            Self::External(f) => f.list_open_prs_for_conflict_watch().await,
        }
    }

    async fn notify_open_pr_conflict(
        &self,
        pr: PrNumber,
        markdown_comment: &str,
    ) -> Result<(), AdapterError> {
        match self {
            Self::Git(f) => f.notify_open_pr_conflict(pr, markdown_comment).await,
            Self::GitHub(f) => f.notify_open_pr_conflict(pr, markdown_comment).await,
            Self::GitLab(f) => f.notify_open_pr_conflict(pr, markdown_comment).await,
            Self::External(f) => f.notify_open_pr_conflict(pr, markdown_comment).await,
        }
    }
}
