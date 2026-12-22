//! Traffic with `origin`: the initial clone, fetches, and compare-and-swap fast-forward pushes.

use std::sync::Arc;
use std::time::Duration;

use locktender_core::CommitSha;

use crate::engine::GitEngine;
use crate::error::GitError;
use crate::process::{NetworkLimits, network_git, run_network_git, stdout_or_failure};
use crate::worktree::remove_path_if_exists;

/// Deadline of the initial clone, which transfers the whole history.
const CLONE_TIMEOUT: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FastForwardOutcome {
    Updated,
    RejectedNonFastForward { detail: String },
    RejectedByRemotePolicy { detail: String },
}

impl GitEngine {
    /// Initializes `bare.git` against `remote_url` if not yet present, or updates `origin` URL.
    pub fn ensure_bare_repo(&self, remote_url: &str) -> Result<(), GitError> {
        if !self.bare_dir.join("HEAD").exists() {
            if let Some(parent) = self.bare_dir.parent() {
                std::fs::create_dir_all(parent).map_err(|source| GitError::Io {
                    cmd: format!("mkdir -p {}", parent.display()),
                    source,
                })?;
            }
            // Cloned aside and renamed: an interrupted clone must not pass for a complete one.
            let partial = self.bare_dir.with_extension("git.partial");
            let fs_err = |what: &str, source| GitError::Io {
                cmd: format!("{what} {}", partial.display()),
                source,
            };
            remove_path_if_exists(&partial).map_err(|e| fs_err("rm -rf", e))?;
            let partial_str = partial.to_string_lossy().into_owned();
            let clone_args = ["clone", "--bare", remote_url, &partial_str];
            let cmd_desc = format!("git {}", clone_args.join(" "));
            let mut clone = network_git();
            clone.args(clone_args);
            let limits = NetworkLimits {
                timeout: self.network.timeout.max(CLONE_TIMEOUT),
                cancel: Arc::clone(&self.network.cancel),
            };
            stdout_or_failure(&run_network_git(clone, &cmd_desc, &limits)?, cmd_desc)?;
            std::fs::rename(&partial, &self.bare_dir).map_err(|e| fs_err("mv", e))?;
            // Enable commit-graph generation numbers in bare.git for O(1) ancestry & faster merge-tree.
            let _ = self.run_bare(&[
                "config",
                "remote.origin.fetch",
                "+refs/heads/*:refs/remotes/origin/*",
            ]);
            let _ = self.run_bare(&["config", "core.commitGraph", "true"]);
            let _ = self.run_bare(&["config", "fetch.writeCommitGraph", "true"]);
            let _ = self.run_bare(&["config", "gc.writeCommitGraph", "true"]);
        } else {
            let _ = self.run_bare(&["remote", "set-url", "origin", remote_url]);
        }
        Ok(())
    }

    /// Fetches branch heads into `bare.git` and mirrors `refs/remotes/origin/main` to `refs/heads/main`
    /// for detached worktree scripts that compute `git merge-base HEAD main`.
    pub fn fetch_origin(&self) -> Result<(), GitError> {
        self.fetch_origin_for_branch("main", &[])
    }

    /// Fetches branch heads alongside any adapter-configured Forge refspecs (defaulting mirror to `main`).
    pub fn fetch_origin_with_refspecs(&self, extra_refspecs: &[String]) -> Result<(), GitError> {
        self.fetch_origin_for_branch("main", extra_refspecs)
    }

    /// Fetches branch heads alongside any adapter-configured Forge refspecs and mirrors
    /// `refs/remotes/origin/<target_branch>` onto `refs/heads/<target_branch>` inside `bare.git`.
    pub fn fetch_origin_for_branch(
        &self,
        target_branch: &str,
        extra_refspecs: &[String],
    ) -> Result<(), GitError> {
        let mut args: Vec<&str> = vec![
            "fetch",
            "--prune",
            "--no-tags",
            "origin",
            "+refs/heads/*:refs/remotes/origin/*",
        ];
        for spec in extra_refspecs {
            let trimmed = spec.trim();
            if !trimmed.is_empty() {
                args.push(trimmed);
            }
        }
        self.run_bare_network(&args)?;
        let branch = target_branch.trim();
        if !branch.is_empty() {
            self.sync_local_branch_ref(branch);
        }
        if branch != "main" {
            self.sync_local_branch_ref("main");
        }
        Ok(())
    }

    /// Mirrors `refs/remotes/origin/<branch>` onto `refs/heads/<branch>` inside `bare.git`.
    pub fn sync_local_branch_ref(&self, branch: &str) {
        let remote_ref = format!("refs/remotes/origin/{branch}");
        let local_ref = format!("refs/heads/{branch}");
        if let Ok(oid) = self.rev_parse(&remote_ref) {
            let _ = self.run_bare(&["update-ref", &local_ref, oid.as_str()]);
        }
    }

    /// Atomically fast-forwards `refs/heads/<target_branch>` on `origin` from `expected_base` to `new_tip`
    /// using both local `is_ancestor(expected_base, new_tip)` verification (forward-only, never rewinds)
    /// AND server-side `--force-with-lease=refs/heads/<target>:<expected_base>` Compare-And-Swap
    /// (rejecting the push if remote moved forward OR was rewound backwards to an ancestor).
    pub fn fast_forward_remote(
        &self,
        expected_base: &CommitSha,
        new_tip: &CommitSha,
        target_branch: &str,
    ) -> Result<FastForwardOutcome, GitError> {
        self.push_branch_cas_fast_forward(expected_base, new_tip, target_branch, false)
    }

    /// Atomically fast-forwards `refs/heads/<branch>` on `origin` from `expected_head` to `new_tip`
    /// with exact `--force-with-lease` CAS + local `is_ancestor` check, optionally passing `-o ci.skip`.
    pub fn push_branch_cas_fast_forward(
        &self,
        expected_head: &CommitSha,
        new_tip: &CommitSha,
        branch: &str,
        push_ci_skip: bool,
    ) -> Result<FastForwardOutcome, GitError> {
        if !self.is_ancestor(expected_head, new_tip)? {
            return Ok(FastForwardOutcome::RejectedNonFastForward {
                detail: format!(
                    "expected_base {} is not an ancestor of {}",
                    expected_head.as_str(),
                    new_tip.as_str()
                ),
            });
        }

        let lease = format!(
            "--force-with-lease=refs/heads/{branch}:{}",
            expected_head.as_str()
        );
        let refspec = format!("{}:refs/heads/{branch}", new_tip.as_str());
        let cmd_desc = format!("git push {lease} origin {refspec}");
        let mut cmd = network_git();
        cmd.arg("--git-dir")
            .arg(&self.bare_dir)
            .arg("push")
            .arg(&lease);
        if push_ci_skip {
            cmd.args(["-o", "ci.skip"]);
        }
        cmd.args(["origin", &refspec]);
        let output = run_network_git(cmd, &cmd_desc, &self.network)?;

        if output.status.success() {
            // Keep local remote-tracking ref in sync immediately.
            let tracking_ref = format!("refs/remotes/origin/{branch}");
            let _ = self.run_bare(&["update-ref", &tracking_ref, new_tip.as_str()]);
            return Ok(FastForwardOutcome::Updated);
        }

        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        if stderr.contains("[remote rejected]") {
            return Ok(FastForwardOutcome::RejectedByRemotePolicy { detail: stderr });
        }
        if stderr.contains("non-fast-forward")
            || stderr.contains("fetch first")
            || stderr.contains("stale info")
            || stderr.contains("[rejected]")
        {
            return Ok(FastForwardOutcome::RejectedNonFastForward { detail: stderr });
        }

        Err(GitError::CommandFailed {
            cmd: cmd_desc,
            code: output.status.code(),
            stderr,
        })
    }
}

#[cfg(test)]
mod tests;
