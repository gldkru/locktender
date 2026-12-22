//! Cold/Warm Resource-Aware Elastic Slot Admission Controller (`RFC 0004`).
//!
//! Computes the admissible `QueueConfig` (`batch_slots`, `fast_slot`) and per-slot resource quotas
//! deterministically from:
//! 1. Physical `SlotWarmth` (`Cold` vs `Warm`) on disk,
//! 2. Separate `(RunProfile, SlotWarmth)` empirical `P95` calibrations from SQLite,
//! 3. Dual-gate reservation + unspent-adjusted live OS sensors (`MemAvailable`, Linux PSI, `load1`, `statvfs`).

mod admission;
mod advice;
mod calibration;
pub mod config;
pub mod host_probe;
#[cfg(test)]
mod test_support;

use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth, UnixSecs};
use serde::{Deserialize, Serialize};

pub use admission::{AdmissionPlan, SlotQuota, candidate_batch_slot_pool, evaluate_admission};
pub use advice::{ConfigAdvice, evaluate_config_advice};
pub use calibration::{CalibratedProfileView, calibrated_requirement, summarize_calibrations};
pub use config::{ProfileResourceReq, ResourcesConfig};
pub use host_probe::{
    HostSnapshot, sample_admission_host_snapshot, sample_host_snapshot, sample_pgid_rss_mb,
    systemd_user_scope_available,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResourceSampleInput {
    pub ts: UnixSecs,
    pub batch_id: BatchId,
    pub slot_id: SlotId,
    pub profile: RunProfile,
    /// Optional monorepo scope (`None` = global/default suite). Keeps scoped samples isolated from global P95!
    #[serde(default)]
    pub scope: Option<String>,
    pub warmth: SlotWarmth,
    pub passed: bool,
    pub duration_secs: u64,
    pub peak_pgid_rss_mb: u64,
    pub effective_peak_ram_mb: u64,
    pub peak_load1: f64,
    pub peak_cpu_psi_pct: f64,
    pub allocated_cores: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProfileCalibration {
    pub profile: RunProfile,
    /// Optional monorepo scope (`None` = global/default suite calibration).
    #[serde(default)]
    pub scope: Option<String>,
    pub warmth: SlotWarmth,
    pub samples: usize,
    pub p95_ram_mb: u64,
    #[serde(default)]
    pub p95_pgid_rss_mb: u64,
    pub median_duration_secs: u64,
    pub p95_duration_secs: u64,
    pub p95_load1: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TelemetryPressureStats {
    pub recent_full_runs: usize,
    pub p95_all_load1: f64,
    pub p95_all_cpu_psi_pct: f64,
    pub high_load_failed_runs: usize,
    pub high_load_proven_flakes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotDiskAndRss {
    pub worktree_exists: bool,
    pub warmth: SlotWarmth,
    pub live_rss_mb: u64,
    /// `HostSnapshot::avail_ram_mb` sampled when the slot's current run started (`None` when no
    /// run is executing or the backend does not report it). Must be in the same frame as the
    /// `host` passed to [`evaluate_admission`]: a caller that lowers `host.avail_ram_mb` (e.g. by
    /// sibling-repo reservations) must lower every baseline by the same amount.
    pub start_avail_ram_mb: Option<u64>,
}

impl SlotDiskAndRss {
    const ABSENT: Self = Self {
        worktree_exists: false,
        warmth: SlotWarmth::Cold,
        live_rss_mb: 0,
        start_avail_ram_mb: None,
    };
}
