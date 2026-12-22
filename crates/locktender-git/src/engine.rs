//! The [`GitEngine`] handle: its paths and limits, and basic queries and commands on `bare.git`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use locktender_core::{CommitSha, SlotId};

use crate::error::GitError;
use crate::process::{
    NetworkLimits, local_git, network_git, run_git_output, run_network_git, stdout_or_failure,
};

pub(super) static RESOLVE_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
pub struct GitEngine {
    pub(super) bare_dir: PathBuf,
    pub(super) slots_dir: PathBuf,
    pub(super) network: NetworkLimits,
}

impl GitEngine {
    pub fn new(bare_dir: impl Into<PathBuf>, slots_dir: impl Into<PathBuf>) -> Self {
        Self {
            bare_dir: bare_dir.into(),
            slots_dir: slots_dir.into(),
            network: NetworkLimits::default(),
        }
    }

    #[must_use]
    pub fn with_network_limits(mut self, network: NetworkLimits) -> Self {
        self.network = network;
        self
    }

    pub fn network_limits(&self) -> &NetworkLimits {
        &self.network
    }

    /// Aborts running and future fetches and pushes of this engine and all its clones (shutdown).
    pub fn cancel_network(&self) {
        self.network.cancel.store(true, Ordering::Relaxed);
    }

    pub fn bare_dir(&self) -> &Path {
        &self.bare_dir
    }

    pub fn slots_dir(&self) -> &Path {
        &self.slots_dir
    }

    pub fn slot_path(&self, slot: SlotId) -> PathBuf {
        self.slots_dir.join(format!("slot-{slot}"))
    }

    /// Resolves a ref or revision expression inside `bare.git` to a full 40-char `CommitSha`.
    pub fn rev_parse(&self, rev: &str) -> Result<CommitSha, GitError> {
        let out = self.run_bare(&["rev-parse", "--verify", rev])?;
        let sha = out.trim();
        if sha.is_empty() {
            return Err(GitError::EmptyOutput {
                cmd: format!("git rev-parse --verify {rev}"),
            });
        }
        Ok(CommitSha(sha.to_owned()))
    }

    /// Checks whether `ancestor` is reachable from `descendant`.
    pub fn is_ancestor(
        &self,
        ancestor: &CommitSha,
        descendant: &CommitSha,
    ) -> Result<bool, GitError> {
        let cmd_desc = format!(
            "git merge-base --is-ancestor {} {}",
            ancestor.as_str(),
            descendant.as_str()
        );
        let output = local_git()
            .arg("--git-dir")
            .arg(&self.bare_dir)
            .args([
                "merge-base",
                "--is-ancestor",
                ancestor.as_str(),
                descendant.as_str(),
            ])
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;

        match output.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            code => Err(GitError::CommandFailed {
                cmd: cmd_desc,
                code,
                stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            }),
        }
    }

    /// Lists file paths changed between two trees (`git diff --name-only base head`).
    pub fn changed_files(
        &self,
        base: &CommitSha,
        head: &CommitSha,
    ) -> Result<BTreeSet<String>, GitError> {
        let out = self.run_bare(&["diff", "--name-only", base.as_str(), head.as_str()])?;
        Ok(out
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(ToOwned::to_owned)
            .collect())
    }

    /// Lists file paths modified by a PR branch relative to its merge-base with `target`
    /// (`git diff --name-only target...pr_head`), unaffected by subsequent commits on `target`.
    pub fn pr_changed_files(
        &self,
        target: &CommitSha,
        pr_head: &CommitSha,
    ) -> Result<BTreeSet<String>, GitError> {
        let range = format!("{}...{}", target.as_str(), pr_head.as_str());
        let out = self.run_bare(&["diff", "--name-only", &range])?;
        Ok(out
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(ToOwned::to_owned)
            .collect())
    }

    /// `git merge-base a b`, reporting "no common ancestor" (exit 1, empty stderr) as a self-describing
    /// permanent error instead of an opaque empty `CommandFailed`.
    pub(super) fn merge_base(&self, a: &str, b: &str) -> Result<String, GitError> {
        match self.run_bare(&["merge-base", a, b]) {
            Ok(out) => {
                let oid = out.trim();
                if oid.is_empty() {
                    return Err(GitError::EmptyOutput {
                        cmd: format!("git merge-base {a} {b}"),
                    });
                }
                Ok(oid.to_owned())
            }
            Err(GitError::CommandFailed {
                cmd,
                code: Some(1),
                stderr,
            }) if stderr.trim().is_empty() => Err(GitError::CommandFailed {
                cmd,
                code: Some(1),
                stderr: format!("no common ancestor between {a} and {b} (unrelated histories)"),
            }),
            Err(err) => Err(err),
        }
    }

    pub(super) fn run_bare(&self, args: &[&str]) -> Result<String, GitError> {
        let cmd_desc = format!(
            "git --git-dir={} {}",
            self.bare_dir.display(),
            args.join(" ")
        );
        let mut cmd = local_git();
        cmd.arg("--git-dir").arg(&self.bare_dir).args(args);
        run_git_output(cmd, cmd_desc)
    }

    /// [`Self::run_bare`] for commands that reach `origin` (see [`network_git`]).
    pub(super) fn run_bare_network(&self, args: &[&str]) -> Result<String, GitError> {
        let cmd_desc = format!(
            "git --git-dir={} {}",
            self.bare_dir.display(),
            args.join(" ")
        );
        let mut cmd = network_git();
        cmd.arg("--git-dir").arg(&self.bare_dir).args(args);
        stdout_or_failure(&run_network_git(cmd, &cmd_desc, &self.network)?, cmd_desc)
    }
}

pub(super) fn is_valid_git_oid(s: &str) -> bool {
    (s.len() == 40 || s.len() == 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}
