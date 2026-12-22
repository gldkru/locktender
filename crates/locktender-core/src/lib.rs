//! Pure, deterministic, I/O-free merge queue state machine, glob matcher, and monorepo scope router (`RFC 0002`, `RFC 0007`).
//!
//! Keep all network, Git, SQLite, and process execution out of this crate.

mod batch;
mod drift;
mod event;
#[cfg(test)]
mod fuzz_tests;
pub mod glob;
mod landing;
mod lanes;
mod reducer;
mod remote_reject;
mod schedule;
pub mod scopes;
mod setup_failure;
mod state;
mod sync;
#[cfg(test)]
mod test_support;
mod types;

pub use drift::{MainDriftDecision, MainDriftInput, classify_main_drift};
pub use event::{Effect, Event};
pub use glob::{path_matches_any, validate_glob_pattern};
pub use reducer::step;
pub use remote_reject::{RemoteRejectKind, classify_remote_rejection};
pub use scopes::ProfileResourceReq;
pub use state::{
    AssemblingBatch, BatchRun, InfraOutage, ParkedPr, PendingDriftAction, PendingFinalization,
    PolicyHeldLand, QueueState, RejectionReason, SetupFailure,
};
pub use types::{
    AdapterError, BatchId, CandidatePr, CommitSha, ConflictResolveStrategy, ConflictResolverRule,
    MainUpdatePolicy, MergeStrategy, PrNumber, Priority, QueueConfig, RunProfile, SlotId,
    SlotWarmth, UnixSecs, match_conflict_resolvers,
};
