//! Zero-checkout `--no-ff` Git engine and warm worktree manager over `bare.git` (`RFC 0003`).
//!
//! Uses `git merge-tree --write-tree --name-only --no-messages` and `git commit-tree`
//! so multi-PR batches are constructed in memory without working-tree checkouts and preserve
//! every PR's `head_sha` as second parent for atomic single-push closure on GitHub and GitLab.

mod drift;
mod engine;
mod error;
mod merge;
mod process;
mod regenerate;
mod remote;
mod resolve;
#[cfg(test)]
mod test_fixture;
mod worktree;

pub use drift::BranchSyncOutcome;
pub use engine::GitEngine;
pub use error::GitError;
pub use locktender_core::path_matches_any;
pub use merge::{AutoResolvedConflict, MergeChainResult, MergeTreeOutcome};
pub use process::{
    DEFAULT_NETWORK_TIMEOUT, HOST_GIT_CONFIG, HOST_GIT_ENV, NetworkLimits, network_git,
    run_network_git,
};
pub use regenerate::{ContainerSandboxConfig, RegenSandbox};
pub use remote::FastForwardOutcome;
pub use resolve::ConflictResolveContext;
pub use worktree::{CACHE_NS_DIR, CacheNamespace};
