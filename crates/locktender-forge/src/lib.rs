//! Code-review `Forge` seam (`GitHubForge`, `ExternalForge`, `FakeForge`) and Universal `PluginHost`
//! event/policy bus (`RFC 0001`, `RFC 0005`, `RFC 0008`).

pub mod external_forge;
pub mod github;
pub mod gitlab;
pub mod plugins;
pub mod ratelimit;
pub mod webhooks;

use std::future::Future;
use std::sync::{Arc, Mutex};

pub use locktender_core::AdapterError;
use locktender_core::{CandidatePr, CommitSha, MergeStrategy, PrNumber, Priority, RejectionReason};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelMapping {
    pub p0: String,
    pub p1: String,
    pub ready: String,
    pub low: String,
    pub fast: String,
    pub rejected: String,
}

impl Default for LabelMapping {
    fn default() -> Self {
        Self {
            p0: "mq:p0".into(),
            p1: "mq:p1".into(),
            ready: "mq:ready".into(),
            low: "mq:low".into(),
            fast: "mq:fast".into(),
            rejected: "mq:rejected".into(),
        }
    }
}

impl LabelMapping {
    /// Resolves highest-precedence queue priority from a PR's label names.
    /// Returns `None` if the PR is marked `rejected` or carries no queue label.
    pub fn classify_labels<'a>(
        &self,
        labels: impl IntoIterator<Item = &'a str>,
    ) -> Option<Priority> {
        let mut has_p0 = false;
        let mut has_fast = false;
        let mut has_p1 = false;
        let mut has_ready = false;
        let mut has_low = false;

        for label in labels {
            if label == self.rejected {
                return None;
            }
            if label == self.p0 {
                has_p0 = true;
            } else if label == self.fast {
                has_fast = true;
            } else if label == self.p1 {
                has_p1 = true;
            } else if label == self.ready {
                has_ready = true;
            } else if label == self.low {
                has_low = true;
            }
        }

        if has_p0 {
            Some(Priority::P0)
        } else if has_fast {
            Some(Priority::FastTrack)
        } else if has_p1 {
            Some(Priority::P1)
        } else if has_ready {
            Some(Priority::P2)
        } else if has_low {
            Some(Priority::P3)
        } else {
            None
        }
    }

    pub fn queue_labels(&self) -> [&str; 5] {
        [&self.p0, &self.fast, &self.p1, &self.ready, &self.low]
    }
}

/// Formats a structured PR rejection comment easily parsed by both humans and coding agents.
pub fn format_rejection_comment(pr: PrNumber, reason: &RejectionReason) -> String {
    match reason {
        RejectionReason::MergeConflict { conflicting_files } => {
            let list = if conflicting_files.is_empty() {
                "- (tree merge conflict)".to_owned()
            } else {
                conflicting_files
                    .iter()
                    .map(|f| format!("- `{f}`"))
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            format!(
                "<!-- locktender:rejection kind=conflict pr={pr} -->\n\
                 ### Locktender: Merge Conflict Detected\n\n\
                 PR #{pr} could not be merged cleanly into the current merge queue batch.\n\n\
                 **Conflicting files:**\n{list}\n\n\
                 Rebase or merge latest `main`, verify locally, remove `mq:rejected`, and re-add your `mq:*` label."
            )
        }
        RejectionReason::CiFailed { log_tail } => {
            format!(
                "<!-- locktender:rejection kind=ci_failed pr={pr} -->\n\
                 ### Locktender: Pre-Merge Verification Failed\n\n\
                 Binary bisection isolated a verification failure to PR #{pr}.\n\n\
                 ```text\n{}\n```\n\n\
                 Fix the failing check, push a new commit, remove `mq:rejected`, and re-add your `mq:*` label.",
                log_tail.trim()
            )
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateStatus {
    Pending,
    Success,
    Failure,
}

/// Vendor-neutral descriptor of an open PR/MR targeting `target_branch` (queued or unqueued),
/// used by the `[open_prs]` proactive drift watcher & generated-file branch auto-updater.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenPrBranch {
    pub number: PrNumber,
    pub title: String,
    /// Same-repository branch name eligible for non-force CAS fast-forward updates (`None` for external forks).
    pub source_branch: Option<String>,
    pub head_sha: CommitSha,
    pub author: Option<String>,
}

/// Hosting platform seam (`GitHubForge`, `GitLabForge`, `ExternalForge`, `GitBranchForge`, `FakeForge`).
pub trait Forge: Send + Sync {
    fn fetch_target_head(
        &self,
        branch: &str,
    ) -> impl Future<Output = Result<CommitSha, AdapterError>> + Send;

    fn list_queued_prs(
        &self,
    ) -> impl Future<Output = Result<Vec<CandidatePr>, AdapterError>> + Send;

    fn set_gate_status(
        &self,
        sha: &CommitSha,
        context: &str,
        status: GateStatus,
        description: &str,
    ) -> impl Future<Output = Result<(), AdapterError>> + Send;

    fn reject_pr(
        &self,
        pr: PrNumber,
        reason: &RejectionReason,
    ) -> impl Future<Output = Result<(), AdapterError>> + Send;

    /// Closes PRs landed via linear strategies (`squash` / `rebase`) where `pr_head_sha`
    /// is not preserved as a second parent in `main`. Default is a no-op (`GitBranchForge`, `FakeForge`).
    fn finalize_linear_landed_prs(
        &self,
        _prs: &[PrNumber],
        _landed_tip: &CommitSha,
        _strategy: MergeStrategy,
    ) -> impl Future<Output = Result<(), AdapterError>> + Send {
        async { Ok(()) }
    }

    /// Lists all open non-draft PRs/MRs targeting `target_branch` (with or without `mq:*` labels)
    /// for proactive `[open_prs]` conflict detection & generated-file branch auto-updating.
    fn list_open_prs_for_conflict_watch(
        &self,
    ) -> impl Future<Output = Result<Vec<OpenPrBranch>, AdapterError>> + Send {
        async { Ok(Vec::new()) }
    }

    /// Posts a proactive conflict advisory comment/note on an open PR/MR when `target_branch` advances.
    fn notify_open_pr_conflict(
        &self,
        _pr: PrNumber,
        _markdown_comment: &str,
    ) -> impl Future<Output = Result<(), AdapterError>> + Send {
        async { Ok(()) }
    }
}

/// In-memory deterministic `Forge` test double for simulator and integration tests.
#[derive(Debug, Clone, Default)]
pub struct FakeForge {
    inner: Arc<Mutex<FakeForgeState>>,
}

#[derive(Debug, Default)]
pub struct FakeForgeState {
    pub main_sha: Option<CommitSha>,
    pub candidates: Vec<CandidatePr>,
    pub open_watch_prs: Vec<OpenPrBranch>,
    pub rejections: Vec<(PrNumber, RejectionReason)>,
    pub statuses: Vec<(CommitSha, String, GateStatus)>,
    pub conflict_notes: Vec<(PrNumber, String)>,
    pub finalized: Vec<PrNumber>,
    /// Number of upcoming `finalize_linear_landed_prs` calls that fail.
    pub failing_finalizations: usize,
}

impl FakeForge {
    pub fn new(main_sha: CommitSha, candidates: Vec<CandidatePr>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(FakeForgeState {
                main_sha: Some(main_sha),
                candidates,
                ..FakeForgeState::default()
            })),
        }
    }

    pub fn fail_next_finalizations(&self, count: usize) {
        self.inner
            .lock()
            .expect("fake forge lock")
            .failing_finalizations = count;
    }

    pub fn finalized(&self) -> Vec<PrNumber> {
        self.inner
            .lock()
            .expect("fake forge lock")
            .finalized
            .clone()
    }

    pub fn set_open_watch_prs(&self, prs: Vec<OpenPrBranch>) {
        self.inner.lock().expect("fake forge lock").open_watch_prs = prs;
    }

    pub fn conflict_notes(&self) -> Vec<(PrNumber, String)> {
        self.inner
            .lock()
            .expect("fake forge lock")
            .conflict_notes
            .clone()
    }

    pub fn set_main_sha(&self, sha: CommitSha) {
        self.inner.lock().expect("fake forge lock").main_sha = Some(sha);
    }

    pub fn push_candidate(&self, pr: CandidatePr) {
        let mut guard = self.inner.lock().expect("fake forge lock");
        guard.candidates.retain(|c| c.number != pr.number);
        guard.candidates.push(pr);
    }

    pub fn set_open_prs(&self, candidates: Vec<CandidatePr>) {
        self.inner.lock().expect("fake forge lock").candidates = candidates;
    }

    pub fn mark_merged(&self, merged_prs: &[PrNumber], new_main: CommitSha) {
        let mut guard = self.inner.lock().expect("fake forge lock");
        guard.main_sha = Some(new_main);
        guard.candidates.retain(|c| !merged_prs.contains(&c.number));
    }

    pub fn rejections(&self) -> Vec<(PrNumber, RejectionReason)> {
        self.inner
            .lock()
            .expect("fake forge lock")
            .rejections
            .clone()
    }

    pub fn statuses(&self) -> Vec<(CommitSha, String, GateStatus)> {
        self.inner.lock().expect("fake forge lock").statuses.clone()
    }
}

impl Forge for FakeForge {
    async fn fetch_target_head(&self, _branch: &str) -> Result<CommitSha, AdapterError> {
        self.inner
            .lock()
            .expect("fake forge lock")
            .main_sha
            .clone()
            .ok_or_else(|| AdapterError::Forge("main_sha unset".into()))
    }

    async fn list_queued_prs(&self) -> Result<Vec<CandidatePr>, AdapterError> {
        Ok(self
            .inner
            .lock()
            .expect("fake forge lock")
            .candidates
            .clone())
    }

    async fn set_gate_status(
        &self,
        sha: &CommitSha,
        context: &str,
        status: GateStatus,
        _description: &str,
    ) -> Result<(), AdapterError> {
        self.inner.lock().expect("fake forge lock").statuses.push((
            sha.clone(),
            context.to_owned(),
            status,
        ));
        Ok(())
    }

    async fn reject_pr(&self, pr: PrNumber, reason: &RejectionReason) -> Result<(), AdapterError> {
        let mut guard = self.inner.lock().expect("fake forge lock");
        guard.candidates.retain(|c| c.number != pr);
        guard.rejections.push((pr, reason.clone()));
        Ok(())
    }

    async fn finalize_linear_landed_prs(
        &self,
        prs: &[PrNumber],
        _landed_tip: &CommitSha,
        _strategy: MergeStrategy,
    ) -> Result<(), AdapterError> {
        let mut guard = self.inner.lock().expect("fake forge lock");
        if guard.failing_finalizations > 0 {
            guard.failing_finalizations -= 1;
            return Err(AdapterError::Forge("502 Bad Gateway".into()));
        }
        guard.candidates.retain(|c| !prs.contains(&c.number));
        guard.finalized.extend_from_slice(prs);
        Ok(())
    }

    async fn list_open_prs_for_conflict_watch(&self) -> Result<Vec<OpenPrBranch>, AdapterError> {
        Ok(self
            .inner
            .lock()
            .expect("fake forge lock")
            .open_watch_prs
            .clone())
    }

    async fn notify_open_pr_conflict(
        &self,
        pr: PrNumber,
        markdown_comment: &str,
    ) -> Result<(), AdapterError> {
        self.inner
            .lock()
            .expect("fake forge lock")
            .conflict_notes
            .push((pr, markdown_comment.to_owned()));
        Ok(())
    }
}
