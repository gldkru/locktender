//! `locktender-tui`: Terminal dashboard renderer (`locktender top`), live stage-progress log parser, and
//! JSON status/telemetry view models (`locktender status --json` / external TUI widgets).
//!
//! Kept free of `tokio`, `reqwest`, `rusqlite`, and `clap` so UI rendering compiles in `<0.5s`
//! and stays cleanly isolated from the queue daemon and storage layers.

pub mod dashboard;
pub mod telemetry;

pub use dashboard::{RepoTopView, ascii_bar, render_top_frame};
pub use telemetry::{
    ActiveSlotTelemetry, AuditCounters, BranchTicket, HostResourceView, SlotStageProgress,
    StageLogConfig, StatusJsonPayload, build_active_slots_detail,
    build_active_slots_detail_with_config, build_host_view, parse_slot_stage_from_log,
    parse_slot_stage_from_log_with_config, shorten_stage_name, shorten_stage_name_with_aliases,
};
