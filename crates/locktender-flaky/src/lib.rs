//! `locktender-flaky`: Pure polyglot test-failure parser, declarative TOML Language Pack registry,
//! JUnit XML extractor, and Run-But-Defang quarantine evaluator (`RFC 0005`, `RFC 0006`, `RFC 0008`).
//!
//! Zero async/network/SQLite dependencies — compiles in `<0.5s` alongside `locktender-core`.

pub mod builtin;
pub mod defang;
mod extract;
pub mod junit;
mod main_flake;
pub mod registry;

use std::path::PathBuf;

use locktender_core::{BatchId, SlotWarmth, UnixSecs};
use serde::{Deserialize, Serialize};

pub use defang::{DefangVerdict, evaluate_defang_check, pr_touches_failing_test};
pub(crate) use extract::push_unique;
pub use extract::{
    STAGE_BUILD_OR_SUITE_ABORT, STAGE_JUNIT_SUITE_ERROR, extract_audit_from_junit_and_log,
    extract_audit_with_config, extract_audit_with_registry, extract_test_log_excerpt,
    is_quarantinable_test_id, shorten_stage_name, shorten_stage_name_with_aliases,
};
pub use junit::parse_junit_xml_audit;
pub use main_flake::select_pairwise_disjoint_batches;
pub use registry::{
    LanguageFailureMatch, LanguageFailureRule, LanguagePack, LanguageRegistry, RuleCaptureMode,
    strip_line_col_suffix,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct FlakyConfig {
    pub enabled: bool,
    pub quarantine_threshold: u32,
    pub window_hours: u64,
    pub quarantine_ttl_hours: u64,
    pub auto_resolve_passes: u32,
    /// Optional directory with `<lang>.toml` language packs loaded dynamically without recompiling Rust.
    pub languages_dir: Option<PathBuf>,
    /// Optional inline stdout failure prefixes (e.g. `["FAIL_CASE:"]`).
    pub custom_failure_prefixes: Vec<String>,
    /// Enables cross-batch `main-flake` detection across unrelated batches whose diffs do not touch the failing test.
    pub main_flake_enabled: bool,
    /// Minimum pairwise-disjoint unrelated batches failing on the same untouched `test_id` within `main_flake_window_hours`.
    pub main_flake_batch_threshold: usize,
    /// Rolling time window (in hours) for grouping cross-batch `main-flake` failures.
    pub main_flake_window_hours: u64,
    /// Hold cooldown (in seconds) before re-attempting held branches when `main_flake_auto_quarantine == false`
    /// (bypassed immediately whenever `main` advances or a new fix candidate arrives).
    pub main_flake_retry_cooldown_secs: u64,
    /// Opt-in temporary `LOCKTENDER_QUARANTINED_TESTS` injection for detected `main-flake`s until a branch
    /// touching the test's files/module lands or `main_flake_quarantine_ttl_hours` expires (never silent).
    pub main_flake_auto_quarantine: bool,
    /// TTL (in hours) for opt-in `main_flake_auto_quarantine`.
    pub main_flake_quarantine_ttl_hours: u64,
}

impl Default for FlakyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            quarantine_threshold: 2,
            window_hours: 24,
            quarantine_ttl_hours: 72,
            auto_resolve_passes: 15,
            languages_dir: None,
            custom_failure_prefixes: Vec::new(),
            main_flake_enabled: true,
            main_flake_batch_threshold: 2,
            main_flake_window_hours: 3,
            main_flake_retry_cooldown_secs: 180,
            main_flake_auto_quarantine: false,
            main_flake_quarantine_ttl_hours: 12,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExtractedLogAudit {
    pub failed_tests: Vec<String>,
    pub quarantine_hits: Vec<String>,
    pub failed_stage: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FlakyTestRecord {
    pub test_id: String,
    pub status: String,
    pub total_flakes: u64,
    pub quarantine_hits: u64,
    pub consecutive_clean_batches: u32,
    pub first_seen_at: UnixSecs,
    pub last_flake_at: UnixSecs,
    pub last_load1: f64,
    pub last_warmth: SlotWarmth,
    pub last_log_path: Option<String>,
    pub quarantined_at: Option<UnixSecs>,
    pub expires_at: Option<UnixSecs>,
    pub reason: Option<String>,
    #[serde(default, alias = "orca_notified_at")]
    pub plugin_notified_at: Option<UnixSecs>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MainFlakeRecord {
    pub test_id: String,
    pub status: String,
    pub distinct_batches: usize,
    pub batch_ids: Vec<BatchId>,
    pub branches: Vec<String>,
    pub first_seen_at: UnixSecs,
    pub last_seen_at: UnixSecs,
    pub last_notified_count: usize,
    #[serde(default)]
    pub quarantined_until: Option<UnixSecs>,
    #[serde(default)]
    pub last_log_excerpt: Option<String>,
    #[serde(default)]
    pub last_log_path: Option<String>,
    #[serde(default)]
    pub resolved_reason: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlakySummaryView {
    pub quarantined_count: usize,
    pub observed_count: usize,
    pub saved_retries: u64,
    pub quarantined_tests: Vec<String>,
    #[serde(default)]
    pub active_main_flakes: Vec<MainFlakeRecord>,
}

#[cfg(test)]
mod tests;
