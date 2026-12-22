//! What can go wrong in a git operation and whether a retry can help.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum GitError {
    #[error("failed to spawn git command `{cmd}`: {source}")]
    Io {
        cmd: String,
        #[source]
        source: std::io::Error,
    },
    #[error("git command `{cmd}` failed (exit {code:?}): {stderr}")]
    CommandFailed {
        cmd: String,
        code: Option<i32>,
        stderr: String,
    },
    #[error("unexpected empty output from `{cmd}`")]
    EmptyOutput { cmd: String },
    #[error("git command `{cmd}` timed out after {secs}s")]
    TimedOut { cmd: String, secs: u64 },
    #[error("git command `{cmd}` cancelled by shutdown")]
    Cancelled { cmd: String },
    /// A `regenerate` resolver must run but the caller supplied no idle warm slot
    /// (`ConflictResolveContext::work_slot`). Transient: the caller retries once a slot frees.
    #[error("`regenerate` conflict resolver needs an idle warm slot, but none is available")]
    RegenerateSlotUnavailable,
}

impl GitError {
    /// Returns `true` only for deterministic, permanent repository/history errors (e.g. unrelated
    /// histories) that cannot succeed on retry, while classifying lock contention, disk-full, I/O,
    /// and fetch-race errors as transient (`false`) so clean PRs are never mass-rejected.
    pub fn is_permanent_assembly_error(&self) -> bool {
        match self {
            Self::CommandFailed { cmd, code, stderr } => {
                let lower = stderr.to_ascii_lowercase();
                lower.contains("unrelated histories")
                    || lower.contains("no common ancestor")
                    || lower.contains("cannot rebase")
                    || lower.contains("corrupt commit")
                    // `git merge-base A B` exits 1 with empty stderr when A and B share no history;
                    // missing objects (fetch race) exit 128 with a non-empty `fatal:` message instead.
                    || (*code == Some(1)
                        && lower.trim().is_empty()
                        && cmd.split_whitespace().any(|t| t == "merge-base"))
            }
            Self::Io { .. }
            | Self::EmptyOutput { .. }
            | Self::TimedOut { .. }
            | Self::Cancelled { .. }
            | Self::RegenerateSlotUnavailable => false,
        }
    }
}

#[cfg(test)]
mod tests;
