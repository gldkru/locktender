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
        let mut refetched = false;

        for t in tickets {
            let remote_ref = format!("refs/remotes/origin/{}", t.branch);
            let Ok(mut head_sha) = self.git.rev_parse(&remote_ref) else {
                // Branch not pushed to remote yet or deleted; skip until visible on origin.
                continue;
            };

            let expected = t.expected_head.map(CommitSha);
            // A pinned commit that landed is merged, even if the branch has moved on since.
            let landing = expected.as_ref().unwrap_or(&head_sha);
            if self.git.is_ancestor(landing, &main_sha).unwrap_or(false) {
                let _ = store.mark_branches_merged(&[t.id], &main_sha, now);
                continue;
            }
            if let Some(expected) = expected.filter(|e| *e != head_sha) {
                // The ticket may be newer than the last fetch: look again before rejecting.
                if !refetched {
                    let (git, target) = (self.git.clone(), self.target_branch.clone());
                    tokio::task::spawn_blocking(move || git.fetch_origin_for_branch(&target, &[]))
                        .await
                        .map_err(|e| AdapterError::Forge(format!("fetch task failed: {e}")))?
                        .map_err(|e| AdapterError::Forge(format!("fetch failed: {e}")))?;
                    refetched = true;
                }
                let Ok(current) = self.git.rev_parse(&remote_ref) else {
                    continue;
                };
                if current != expected {
                    store
                        .reject_moved_branch(t.id, &expected, &current, now)
                        .map_err(|e| {
                            AdapterError::Forge(format!("reject_moved_branch failed: {e}"))
                        })?;
                    continue;
                }
                head_sha = current;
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
            Self::Git(f) => {
                f.finalize_linear_landed_prs(prs, landed_tip, strategy)
                    .await
            }
            Self::GitHub(f) => {
                f.finalize_linear_landed_prs(prs, landed_tip, strategy)
                    .await
            }
            Self::GitLab(f) => {
                f.finalize_linear_landed_prs(prs, landed_tip, strategy)
                    .await
            }
            Self::External(f) => {
                f.finalize_linear_landed_prs(prs, landed_tip, strategy)
                    .await
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::SqliteStore;
    use crate::test_support::{origin_with_branch, run_git};
    use locktender_core::Priority;
    use tempfile::TempDir;

    struct Fixture {
        tmp: TempDir,
        forge: GitBranchForge,
        store: SqliteStore,
        approved: CommitSha,
    }

    impl Fixture {
        fn new() -> Self {
            let tmp = TempDir::new().unwrap();
            let (origin, approved) = origin_with_branch(tmp.path(), "app");
            let git = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
            git.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
            git.fetch_origin().unwrap();
            let db = tmp.path().join("state.db");
            let store = SqliteStore::open(&db).unwrap();
            let forge = GitBranchForge::new(git, db, "main".into());
            Self {
                tmp,
                forge,
                store,
                approved,
            }
        }

        fn enqueue(&self, head: Option<&CommitSha>, now: u64) {
            self.store
                .enqueue_branch_at("feat/one", Priority::P2, None, head, now)
                .unwrap();
        }

        fn work(&self, args: &[&str]) -> String {
            run_git(&self.tmp.path().join("work-app"), args)
        }

        /// Pushes one more commit to `feat/one`; the queue has not fetched it yet.
        fn push_more(&self) -> CommitSha {
            self.work(&["commit", "--allow-empty", "-m", "more"]);
            self.work(&["push", "origin", "feat/one"]);
            CommitSha(self.work(&["rev-parse", "HEAD"]))
        }

        fn ticket(&self) -> (String, Option<String>) {
            let t = self.store.list_branch_tickets(None, 1).unwrap().remove(0);
            (t.status, t.rejection_detail)
        }

        async fn heads(&self) -> Vec<CommitSha> {
            let prs = self.forge.list_queued_prs().await.unwrap();
            prs.into_iter().map(|p| p.head_sha).collect()
        }
    }

    #[tokio::test]
    async fn a_pinned_ticket_never_offers_another_head() {
        let f = Fixture::new();
        f.enqueue(Some(&f.approved), 1);
        assert_eq!(f.heads().await, std::slice::from_ref(&f.approved));

        let moved = f.push_more();
        f.forge.git.fetch_origin().unwrap();
        // Changing the priority must not drop the pin.
        f.enqueue(None, 2);
        assert_eq!(f.heads().await, []);
        let detail = format!(
            "head_moved: enqueued at {}, branch is at {}",
            f.approved.as_str(),
            moved.as_str()
        );
        assert_eq!(f.ticket(), ("rejected".into(), Some(detail)));

        f.enqueue(Some(&moved), 3);
        assert_eq!(f.heads().await, [moved]);
    }

    #[tokio::test]
    async fn a_head_pushed_after_the_last_fetch_is_not_rejected() {
        let f = Fixture::new();
        let fresh = f.push_more();
        f.enqueue(Some(&fresh), 1);
        assert_eq!(f.heads().await, [fresh]);
        assert_eq!(f.ticket().0, "queued");
    }

    #[tokio::test]
    async fn a_landed_pin_is_merged_even_if_the_branch_moved_on() {
        let f = Fixture::new();
        f.enqueue(Some(&f.approved), 1);
        f.work(&["push", "origin", &format!("{}:main", f.approved.as_str())]);
        f.push_more();
        f.forge.git.fetch_origin().unwrap();
        assert_eq!(f.heads().await, []);
        assert_eq!(f.ticket().0, "merged");
    }

    #[tokio::test]
    async fn a_ticket_without_a_head_follows_the_branch() {
        let f = Fixture::new();
        f.enqueue(None, 1);
        let moved = f.push_more();
        f.forge.git.fetch_origin().unwrap();
        assert_eq!(f.heads().await, [moved]);
    }
}
