//! Cold/Warm Resource-Aware Elastic Slot Admission Controller (`RFC 0004`).
//!
//! Computes the admissible `QueueConfig` (`batch_slots`, `fast_slot`) and per-slot resource quotas
//! deterministically from:
//! 1. Physical `SlotWarmth` (`Cold` vs `Warm`) on disk,
//! 2. Separate `(RunProfile, SlotWarmth)` empirical `P95` calibrations from SQLite,
//! 3. Dual-gate reservation + unspent-adjusted live OS sensors (`MemAvailable`, Linux PSI, `load1`, `statvfs`).

pub mod config;
pub mod host_probe;

use std::collections::BTreeMap;

use locktender_core::{BatchId, QueueConfig, QueueState, RunProfile, SlotId, SlotWarmth, UnixSecs};
use serde::{Deserialize, Serialize};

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

/// Lower bound (MiB) of the external sidecar memory of the busy local slots that the host RAM
/// probe already reflects.
///
/// Host-avail drop since any active slot `k` started, minus the full live process RSS of every
/// busy slot, can only over-subtract (slots older than `k` already held part of their RSS at
/// `k`'s start; page cache in cgroup `memory.current`), so it never exceeds the sidecar memory
/// that became visible since then, up to foreign host growth (covered by `reserve_ram_gb`).
/// Every baseline yields a valid bound, so the largest one is the tightest. The bound is pooled
/// across slots: per-slot attribution is unsound because one slot's sidecar booting after
/// another slot started shows up in both deltas. Trade-off: a sidecar using more than its
/// configured `sidecar_ram_gb` can mask another slot's still-booting sidecar by the excess
/// (`external_sidecar_unaccounted` advice flags such under-configured sidecars).
fn visible_sidecar_ram_mb(
    host_avail_ram_mb: u64,
    max_start_avail_ram_mb: Option<u64>,
    busy_local_rss_mb: u64,
) -> u64 {
    max_start_avail_ram_mb.map_or(0, |baseline| {
        baseline
            .saturating_sub(host_avail_ram_mb)
            .saturating_sub(busy_local_rss_mb)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotQuota {
    pub cores: u32,
    pub ram_mb: u64,
    #[serde(default)]
    pub sidecar_ram_mb: u64,
    pub warmth: SlotWarmth,
    pub expected_secs: Option<u64>,
}

impl SlotQuota {
    pub fn total_host_ram_mb(self) -> u64 {
        self.ram_mb.saturating_add(self.sidecar_ram_mb)
    }
}

fn configured_sidecar_ram_mb(cfg: &ResourcesConfig, profile: RunProfile) -> u64 {
    (cfg.profile_req(profile).sidecar_ram_gb.max(0.0) * 1024.0).round() as u64
}

fn requirement_for_scope(
    cfg: &ResourcesConfig,
    calibrations: &[ProfileCalibration],
    profile: RunProfile,
    scope: Option<&str>,
    warmth: SlotWarmth,
) -> (u32, u64, u64, Option<u64>) {
    if profile == RunProfile::Full
        && let Some(sc_name) = scope
        && let Some(sc_req) = cfg.scope_profiles.get(sc_name)
    {
        let base_cores = sc_req.min_cores.max(1);
        let base_ram_mb = ((sc_req.min_ram_gb.max(0.5)) * 1024.0).round() as u64;
        let sidecar_mb = ((sc_req.sidecar_ram_gb.max(0.0)) * 1024.0).round() as u64;
        let sc_bucket = calibrations.iter().find(|c| {
            c.profile == profile && c.warmth == warmth && c.scope.as_deref() == Some(sc_name)
        });
        let expected_secs = sc_bucket.map(|b| b.p95_duration_secs.max(1));
        let measured_proc_mb = sc_bucket.map(|b| {
            if sidecar_mb > 0 && b.p95_pgid_rss_mb > 0 {
                b.p95_pgid_rss_mb
            } else {
                b.p95_ram_mb
            }
        });
        return match (warmth, sc_bucket, measured_proc_mb) {
            (SlotWarmth::Warm, Some(b), Some(proc_mb))
                if b.samples >= cfg.calibration_min_samples.max(1) =>
            {
                let floor_mb = ((base_ram_mb as f64) * 0.75).round() as u64;
                let p95_padded = ((proc_mb as f64) * 1.10).round() as u64;
                (
                    base_cores,
                    p95_padded.max(floor_mb),
                    sidecar_mb,
                    expected_secs,
                )
            }
            (SlotWarmth::Warm, _, _) => (base_cores, base_ram_mb, sidecar_mb, expected_secs),
            (SlotWarmth::Cold, Some(b), Some(proc_mb))
                if b.samples >= cfg.calibration_min_samples.max(1) =>
            {
                let cold_cores =
                    ((base_cores as f64) * cfg.cold_cores_multiplier.max(1.0)).ceil() as u32;
                let p95_padded = ((proc_mb as f64) * 1.10).round() as u64;
                (
                    cold_cores.max(1),
                    p95_padded.max(base_ram_mb),
                    sidecar_mb,
                    expected_secs,
                )
            }
            (SlotWarmth::Cold, _, _) => {
                let cold_cores =
                    ((base_cores as f64) * cfg.cold_cores_multiplier.max(1.0)).ceil() as u32;
                let cold_ram =
                    ((base_ram_mb as f64) * cfg.cold_ram_multiplier.max(1.0)).round() as u64;
                (
                    cold_cores.max(1),
                    cold_ram.max(base_ram_mb),
                    sidecar_mb,
                    expected_secs,
                )
            }
        };
    }
    let (cores, ram_mb, expected_secs) = calibrated_requirement(cfg, calibrations, profile, warmth);
    let sidecar_mb = configured_sidecar_ram_mb(cfg, profile);
    (cores, ram_mb, sidecar_mb, expected_secs)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CalibratedProfileView {
    pub profile: RunProfile,
    pub warmth: SlotWarmth,
    pub samples: usize,
    pub p95_ram_mb: Option<u64>,
    pub median_duration_secs: Option<u64>,
    pub p95_duration_secs: Option<u64>,
    pub effective_min_cores: u32,
    pub effective_min_ram_mb: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigAdvice {
    pub code: String,
    pub severity: String,
    pub summary: String,
    pub recommended_toml: String,
}

#[derive(Debug, Clone)]
pub struct AdmissionPlan {
    pub queue_config: QueueConfig,
    pub candidate_pool: Vec<SlotId>,
    pub quotas: BTreeMap<SlotId, SlotQuota>,
    pub budget_cores: u32,
    pub budget_ram_mb: u64,
    pub cgroup_enforced: bool,
    pub reserved_cores: u32,
    pub reserved_ram_mb: u64,
    pub effective_avail_ram_mb: u64,
    pub active_cold_full_slots: usize,
    pub throttle_reason: Option<String>,
}

/// Builds the ordered pool of candidate batch slot IDs (`len == max_batch_slots`),
/// preserving configured `base_batch_slots` order first and never colliding with `fast_slot`.
pub fn candidate_batch_slot_pool(
    base_batch_slots: &[SlotId],
    fast_slot: Option<SlotId>,
    max_batch_slots: usize,
) -> Vec<SlotId> {
    let target_len = max_batch_slots.max(1);
    let mut pool = Vec::with_capacity(target_len);
    for &s in base_batch_slots {
        if Some(s) != fast_slot && !pool.contains(&s) && pool.len() < target_len {
            pool.push(s);
        }
    }
    // Start elastic slot allocation at the repo's configured minimum base slot ID (not `0`),
    // so multi-repo broker pools such as `batch_slots = [10]`, `fast_slot = 11` expand to
    // `[10, 12, 13]` instead of wrapping down into `[0, 1]` owned by another repository!
    let mut next_id: SlotId = base_batch_slots.iter().copied().min().unwrap_or(0);
    while pool.len() < target_len {
        if Some(next_id) != fast_slot && !pool.contains(&next_id) {
            pool.push(next_id);
        }
        next_id += 1;
    }
    pool
}

/// Resolves `(min_cores, min_ram_mb, expected_secs)` for `(profile, warmth)` by blending
/// declarative `locktender.toml` safety floors with empirical `P95` measurements from `state.db`.
pub fn calibrated_requirement(
    cfg: &ResourcesConfig,
    calibrations: &[ProfileCalibration],
    profile: RunProfile,
    warmth: SlotWarmth,
) -> (u32, u64, Option<u64>) {
    let base = cfg.profile_req(profile);
    let base_ram_mb = ((base.min_ram_gb.max(0.5)) * 1024.0).round() as u64;
    let base_cores = base.min_cores.max(1);

    let bucket = calibrations
        .iter()
        .find(|c| c.profile == profile && c.warmth == warmth && c.scope.is_none());

    let expected_secs = bucket.map(|b| b.p95_duration_secs.max(1));
    // When `sidecar_ram_gb > 0` is explicitly configured, calibrate process RAM from `p95_pgid_rss_mb`
    // (when present) rather than `p95_ram_mb` (which includes `host_delta`), preventing double-counting
    // sidecar memory when admission adds `sidecar_ram_mb` on top of process RAM!
    let measured_ram_mb = bucket.map(|b| {
        if base.sidecar_ram_gb > 0.0 && b.p95_pgid_rss_mb > 0 {
            b.p95_pgid_rss_mb
        } else {
            b.p95_ram_mb
        }
    });

    match (warmth, bucket, measured_ram_mb) {
        (SlotWarmth::Warm, Some(b), Some(m_ram))
            if b.samples >= cfg.calibration_min_samples.max(1) =>
        {
            let floor_mb = ((base_ram_mb as f64) * 0.75).round() as u64;
            let p95_padded = ((m_ram as f64) * 1.10).round() as u64;
            (base_cores, p95_padded.max(floor_mb), expected_secs)
        }
        (SlotWarmth::Warm, _, _) => (base_cores, base_ram_mb, expected_secs),
        (SlotWarmth::Cold, Some(b), Some(m_ram))
            if b.samples >= cfg.calibration_min_samples.max(1) =>
        {
            let p95_padded = ((m_ram as f64) * 1.10).round() as u64;
            let cold_cores = if profile == RunProfile::Full {
                ((base_cores as f64) * cfg.cold_cores_multiplier.max(1.0)).ceil() as u32
            } else {
                base_cores
            };
            (
                cold_cores.max(1),
                p95_padded.max(base_ram_mb),
                expected_secs,
            )
        }
        (SlotWarmth::Cold, _, _) => {
            if profile == RunProfile::Full {
                let cold_ram =
                    ((base_ram_mb as f64) * cfg.cold_ram_multiplier.max(1.0)).round() as u64;
                let cold_cores =
                    ((base_cores as f64) * cfg.cold_cores_multiplier.max(1.0)).ceil() as u32;
                (cold_cores.max(1), cold_ram.max(base_ram_mb), expected_secs)
            } else {
                (base_cores, base_ram_mb, expected_secs)
            }
        }
    }
}

pub fn summarize_calibrations(
    cfg: &ResourcesConfig,
    calibrations: &[ProfileCalibration],
) -> Vec<CalibratedProfileView> {
    let mut views = Vec::with_capacity(4);
    for profile in [RunProfile::Full, RunProfile::Fast] {
        for warmth in [SlotWarmth::Cold, SlotWarmth::Warm] {
            let (cores, ram_mb, _) = calibrated_requirement(cfg, calibrations, profile, warmth);
            let found = calibrations
                .iter()
                .find(|c| c.profile == profile && c.warmth == warmth && c.scope.is_none());
            views.push(CalibratedProfileView {
                profile,
                warmth,
                samples: found.map_or(0, |f| f.samples),
                p95_ram_mb: found.map(|f| f.p95_ram_mb),
                median_duration_secs: found.map(|f| f.median_duration_secs),
                p95_duration_secs: found.map(|f| f.p95_duration_secs),
                effective_min_cores: cores,
                effective_min_ram_mb: ram_mb,
            });
        }
    }
    views
}

/// Analyzes empirical `resource_samples` + `flaky_events` telemetry against `[runner.resources]`
/// to detect CPU oversubscription (load-induced flake storms), under-provisioned RAM, or stranded capacity.
pub fn evaluate_config_advice(
    res_cfg: &ResourcesConfig,
    host: &HostSnapshot,
    calibrations: &[ProfileCalibration],
    pressure: &TelemetryPressureStats,
) -> Vec<ConfigAdvice> {
    if !res_cfg.enabled {
        return Vec::new();
    }

    let mut out = Vec::new();
    let cores = res_cfg.effective_budget_cores(host.total_cores.max(1));
    let cfg_full_cores = res_cfg.full.min_cores.max(1);
    let cfg_full_ram_gb = res_cfg.full.min_ram_gb.max(0.5);
    let max_concurrent_by_cores = (cores / cfg_full_cores).min(res_cfg.max_batch_slots as u32);

    let warm_full = calibrations.iter().find(|c| {
        c.profile == RunProfile::Full && c.warmth == SlotWarmth::Warm && c.scope.is_none()
    });
    let cold_full = calibrations.iter().find(|c| {
        c.profile == RunProfile::Full && c.warmth == SlotWarmth::Cold && c.scope.is_none()
    });

    let rec_ram_from_warm = warm_full
        .map(|w| {
            let gb = w.p95_ram_mb as f64 / 1024.0;
            (gb * 1.35).ceil().max(3.0)
        })
        .unwrap_or(cfg_full_ram_gb);

    // 1. CPU oversubscription / load-induced timing flakes when >=2 Full slots run concurrently.
    let psi_spike = pressure.p95_all_cpu_psi_pct > res_cfg.max_cpu_pressure_pct * 1.15;
    let load_spike = (!host.cpu_psi_is_cgroup_scoped
        || pressure.p95_all_cpu_psi_pct >= res_cfg.max_cpu_pressure_pct * 0.5)
        && pressure.p95_all_load1 > (cores as f64) * 1.45
        && (pressure.high_load_failed_runs >= 1 || pressure.high_load_proven_flakes >= 1);

    if pressure.recent_full_runs >= 3 && max_concurrent_by_cores >= 2 && (psi_spike || load_spike) {
        let rec_cores = ((cores / 2) + 1).max((cores * 3) / 4).min(cores);
        out.push(ConfigAdvice {
            code: "cpu_oversubscription".into(),
            severity: "warning".into(),
            summary: format!(
                "CPU oversubscription across {} concurrent `full` slots on {} cores: observed P95 load1={:.1}, P95 CPU PSI={:.1}% (limit {:.0}%), high-load try-0 failures={}, proven load-flakes={}. Raising `full.min_cores` from {} -> {} eliminates CPU-starvation retries on this host while preserving automatic multi-slot scale-out on >={}-core hosts.",
                max_concurrent_by_cores,
                cores,
                pressure.p95_all_load1,
                pressure.p95_all_cpu_psi_pct,
                res_cfg.max_cpu_pressure_pct,
                pressure.high_load_failed_runs,
                pressure.high_load_proven_flakes,
                cfg_full_cores,
                rec_cores,
                rec_cores * 2,
            ),
            recommended_toml: format!(
                "[runner.resources.full]\nmin_cores = {rec_cores}\nmin_ram_gb = {:.1}",
                rec_ram_from_warm
            ),
        });
    }

    // 2. RAM under-reserved relative to measured P95 peak (OOM risk).
    let highest_p95_ram_gb = [warm_full, cold_full]
        .into_iter()
        .flatten()
        .filter(|c| c.samples >= 2)
        .map(|c| c.p95_ram_mb as f64 / 1024.0)
        .fold(0.0_f64, f64::max);

    if !host.ram_is_estimated && highest_p95_ram_gb > cfg_full_ram_gb * 1.30 {
        let rec_ram = (highest_p95_ram_gb * 1.20).ceil();
        out.push(ConfigAdvice {
            code: "ram_under_reserved".into(),
            severity: "warning".into(),
            summary: format!(
                "Observed P95 peak RAM ({:.1} GiB) exceeds configured `full.min_ram_gb = {:.1}` by >30%; raise reservation to {:.1} GiB to prevent multi-slot OOM.",
                highest_p95_ram_gb, cfg_full_ram_gb, rec_ram
            ),
            recommended_toml: format!(
                "[runner.resources.full]\nmin_cores = {cfg_full_cores}\nmin_ram_gb = {rec_ram:.1}"
            ),
        });
    } else if !host.ram_is_estimated
        && out.is_empty()
        && let Some(w) = warm_full
        && w.samples >= 3
    {
        // 3. RAM significantly over-reserved relative to steady-state Warm P95.
        let warm_gb = w.p95_ram_mb as f64 / 1024.0;
        if cfg_full_ram_gb >= (warm_gb * 2.0).max(warm_gb + 3.0) {
            let rec_ram = (warm_gb * 1.35).ceil().max(3.0);
            out.push(ConfigAdvice {
                code: "ram_over_reserved".into(),
                severity: "suggestion".into(),
                summary: format!(
                    "Warm `full` P95 RAM is only {:.1} GiB across {} runs while `full.min_ram_gb` reserves {:.1} GiB; lowering to {:.1} GiB frees headroom.",
                    warm_gb, w.samples, cfg_full_ram_gb, rec_ram
                ),
                recommended_toml: format!(
                    "[runner.resources.full]\nmin_cores = {cfg_full_cores}\nmin_ram_gb = {rec_ram:.1}"
                ),
            });
        }
    }

    // 4. Stranded CPU capacity: single-slot core reservation while host runs <45% loaded with 0 failures.
    if pressure.recent_full_runs >= 4
        && max_concurrent_by_cores == 1
        && res_cfg.max_batch_slots >= 2
        && pressure.p95_all_load1 <= (cores as f64) * 0.45
        && pressure.p95_all_cpu_psi_pct < 10.0
        && pressure.high_load_failed_runs == 0
    {
        let rec_cores = (cores / 2).max(1);
        out.push(ConfigAdvice {
            code: "cores_over_reserved".into(),
            severity: "suggestion".into(),
            summary: format!(
                "Host CPU is under-utilized (P95 load1={:.1}/{}, PSI={:.1}%) while `full.min_cores = {}` limits concurrency to 1 `full` slot; lowering `min_cores` to {} unlocks a 2nd speculative warm slot.",
                pressure.p95_all_load1, cores, pressure.p95_all_cpu_psi_pct, cfg_full_cores, rec_cores
            ),
            recommended_toml: format!(
                "[runner.resources.full]\nmin_cores = {rec_cores}\nmin_ram_gb = {:.1}",
                rec_ram_from_warm
            ),
        });
    }

    // 5. External sidecar RAM unaccounted (`RFC 0006` Section 3.2): e.g. Go/Python suite with <0.5 GiB process RSS
    //    spinning up 3 GiB `docker compose` / system PostgreSQL containers in `system.slice`.
    if !host.ram_is_estimated
        && let Some(w) = warm_full
        && w.samples >= 3
        && w.p95_pgid_rss_mb > 0
    {
        let cfg_sidecar_mb = configured_sidecar_ram_mb(res_cfg, RunProfile::Full);
        if w.p95_ram_mb
            > w.p95_pgid_rss_mb
                .saturating_add(cfg_sidecar_mb)
                .saturating_add(1536)
        {
            let observed_sidecar_gb =
                (w.p95_ram_mb.saturating_sub(w.p95_pgid_rss_mb) as f64) / 1024.0;
            let rec_sidecar_gb = (observed_sidecar_gb * 1.15).ceil().max(1.0);
            let proc_ram_gb = ((w.p95_pgid_rss_mb as f64 / 1024.0) * 1.35).ceil().max(1.0);
            out.push(ConfigAdvice {
                code: "external_sidecar_unaccounted".into(),
                severity: "warning".into(),
                summary: format!(
                    "Slot process group P95 RSS is {:.1} GiB, while single-slot host RAM rose by {:.1} GiB (~{:.1} GiB external Docker/DB sidecars outside user cgroup). Set `sidecar_ram_gb = {:.1}` so multi-slot admission reserves external container RAM.",
                    w.p95_pgid_rss_mb as f64 / 1024.0,
                    w.p95_ram_mb as f64 / 1024.0,
                    observed_sidecar_gb,
                    rec_sidecar_gb,
                ),
                recommended_toml: format!(
                    "[runner.resources.full]\nmin_cores = {cfg_full_cores}\nmin_ram_gb = {proc_ram_gb:.1}\nsidecar_ram_gb = {rec_sidecar_gb:.1}"
                ),
            });
        }
    }

    out
}

/// Evaluates `RFC 0004` dual-gate elastic slot admission for the current reconcile tick.
pub fn evaluate_admission(
    base_queue: &QueueConfig,
    res_cfg: &ResourcesConfig,
    host: &HostSnapshot,
    calibrations: &[ProfileCalibration],
    state: &QueueState,
    slot_states: &BTreeMap<SlotId, SlotDiskAndRss>,
) -> AdmissionPlan {
    let budget_cores = res_cfg.effective_budget_cores(host.total_cores);
    let budget_ram_mb = res_cfg.effective_budget_ram_mb(host.total_ram_mb);
    let cgroup_enforced =
        res_cfg.enforce_cgroup && crate::host_probe::systemd_user_scope_available();

    if !res_cfg.enabled {
        let mut quotas = BTreeMap::new();
        for &s in &base_queue.batch_slots {
            let st = slot_states
                .get(&s)
                .copied()
                .unwrap_or(SlotDiskAndRss::ABSENT);
            let (mut cores, mut ram_mb, expected_secs) =
                calibrated_requirement(res_cfg, calibrations, RunProfile::Full, st.warmth);
            let sidecar_ram_mb = configured_sidecar_ram_mb(res_cfg, RunProfile::Full);
            if res_cfg.has_hard_budget() && !res_cfg.remote_slot_ids.contains(&s) {
                cores = cores.min(budget_cores);
                ram_mb = ram_mb.min(budget_ram_mb);
            }
            quotas.insert(
                s,
                SlotQuota {
                    cores,
                    ram_mb,
                    sidecar_ram_mb,
                    warmth: st.warmth,
                    expected_secs,
                },
            );
        }
        if let Some(fs) = base_queue.fast_slot {
            let st = slot_states
                .get(&fs)
                .copied()
                .unwrap_or(SlotDiskAndRss::ABSENT);
            let (mut cores, mut ram_mb, expected_secs) =
                calibrated_requirement(res_cfg, calibrations, RunProfile::Fast, st.warmth);
            let sidecar_ram_mb = configured_sidecar_ram_mb(res_cfg, RunProfile::Fast);
            if res_cfg.has_hard_budget() && !res_cfg.remote_slot_ids.contains(&fs) {
                cores = cores.min(budget_cores);
                ram_mb = ram_mb.min(budget_ram_mb);
            }
            quotas.insert(
                fs,
                SlotQuota {
                    cores,
                    ram_mb,
                    sidecar_ram_mb,
                    warmth: st.warmth,
                    expected_secs,
                },
            );
        }
        return AdmissionPlan {
            queue_config: base_queue.clone(),
            candidate_pool: base_queue.batch_slots.clone(),
            quotas,
            budget_cores,
            budget_ram_mb,
            cgroup_enforced,
            reserved_cores: 0,
            reserved_ram_mb: 0,
            effective_avail_ram_mb: host.avail_ram_mb,
            active_cold_full_slots: 0,
            throttle_reason: None,
        };
    }

    let pool = candidate_batch_slot_pool(
        &base_queue.batch_slots,
        base_queue.fast_slot,
        res_cfg.max_batch_slots,
    );
    let reserve_ram_mb = (res_cfg.reserve_ram_gb.max(0.0) * 1024.0).round() as u64;

    let mut admitted_batch_slots = Vec::new();
    let mut quotas = BTreeMap::new();
    let mut reserved_cores: u32 = 0;
    let mut reserved_ram_mb: u64 = 0;
    let mut unspent_active_ram_mb: u64 = 0;
    let mut active_cold_full_slots: usize = 0;
    let mut throttle_reason: Option<String> = None;

    let slot_info = |s: SlotId| -> SlotDiskAndRss {
        slot_states
            .get(&s)
            .copied()
            .unwrap_or(SlotDiskAndRss::ABSENT)
    };

    // Pass 1: Lock in all currently busy slots (active or assembling) and account for their unspent reservations.
    let mut all_known_busy: Vec<(SlotId, RunProfile, Option<String>)> = Vec::new();
    for (&s, b) in &state.active_batches {
        all_known_busy.push((s, b.profile, b.scope.clone()));
    }
    for (&s, a) in &state.assembling {
        if !all_known_busy.iter().any(|(id, _, _)| *id == s) {
            let prof = if Some(s) == base_queue.fast_slot {
                RunProfile::Fast
            } else {
                RunProfile::Full
            };
            all_known_busy.push((s, prof, a.scope.clone()));
        }
    }

    let mut busy_scopes: Vec<Option<String>> = Vec::new();
    let mut busy_sidecar_ram_mb: u64 = 0;
    let mut busy_local_rss_mb: u64 = 0;
    let mut max_start_avail_ram_mb: Option<u64> = None;
    for (s, prof, sc) in &all_known_busy {
        let s = *s;
        let prof = *prof;
        if prof == RunProfile::Full && !busy_scopes.contains(sc) {
            busy_scopes.push(sc.clone());
        }
        let info = slot_info(s);
        let is_remote = res_cfg.remote_slot_ids.contains(&s);
        let (mut cores, mut ram_mb, sidecar_ram_mb, expected_secs) =
            requirement_for_scope(res_cfg, calibrations, prof, sc.as_deref(), info.warmth);
        if !is_remote {
            cores = cores.min(budget_cores);
            ram_mb = ram_mb.min(budget_ram_mb);
            let total_slot_ram = ram_mb.saturating_add(sidecar_ram_mb).min(budget_ram_mb);
            reserved_cores = reserved_cores.saturating_add(cores);
            reserved_ram_mb = reserved_ram_mb.saturating_add(total_slot_ram);
            // `live_rss_mb` measures only the slot's process group / scope; external sidecars
            // (Docker DBs, browsers) live outside it, so process RSS never proves a sidecar has
            // allocated its memory. Sidecar reservations are released after this loop only by
            // the part the host probe provably already reflects (`visible_sidecar_ram_mb`).
            unspent_active_ram_mb =
                unspent_active_ram_mb.saturating_add(ram_mb.saturating_sub(info.live_rss_mb));
            busy_sidecar_ram_mb = busy_sidecar_ram_mb.saturating_add(sidecar_ram_mb);
            busy_local_rss_mb = busy_local_rss_mb.saturating_add(info.live_rss_mb);
            max_start_avail_ram_mb = max_start_avail_ram_mb.max(info.start_avail_ram_mb);
            if prof == RunProfile::Full && info.warmth == SlotWarmth::Cold {
                active_cold_full_slots += 1;
            }
        }
        quotas.insert(
            s,
            SlotQuota {
                cores,
                ram_mb,
                sidecar_ram_mb,
                warmth: info.warmth,
                expected_secs,
            },
        );
        if Some(s) != base_queue.fast_slot && !admitted_batch_slots.contains(&s) {
            admitted_batch_slots.push(s);
        }
    }
    // Startup: the sidecar is not yet in `host.avail_ram_mb` -> its full reservation stays.
    // Steady state: it already is -> reserving it again would double-count it.
    unspent_active_ram_mb =
        unspent_active_ram_mb.saturating_add(busy_sidecar_ram_mb.saturating_sub(
            visible_sidecar_ram_mb(host.avail_ram_mb, max_start_avail_ram_mb, busy_local_rss_mb),
        ));

    let cpu_overloaded = if host.cpu_psi_is_cgroup_scoped {
        // Inside a dedicated cgroup v2 slice, own `cpu.pressure` already reflects real CPU
        // contention experienced by Locktender (own saturation + equal/higher-weight siblings),
        // whereas host-wide `load1` counts runnable threads parked in throttled lower-weight
        // background slices on the same machine.
        host.cpu_psi_pct > res_cfg.max_cpu_pressure_pct
    } else {
        host.cpu_psi_pct > res_cfg.max_cpu_pressure_pct
            || host.load1 > (host.total_cores as f64) * res_cfg.max_load_per_core
    };
    let mem_overloaded = host.mem_psi_pct > res_cfg.max_mem_pressure_pct;

    // Pass 2: Evaluate idle candidate batch slots in order.
    let mut pending_distinct_scopes: Vec<Option<String>> = Vec::new();
    for cand in state.ordered_waiting(0, base_queue.aging_points_per_min) {
        if cand.priority.is_emergency() || cand.priority.uses_fast_profile() {
            continue;
        }
        if !busy_scopes.contains(&cand.scope) && !pending_distinct_scopes.contains(&cand.scope) {
            pending_distinct_scopes.push(cand.scope.clone());
        }
    }
    let mut pending_scope_cursor = 0usize;

    let min_slots = res_cfg.min_batch_slots.max(1).min(pool.len());
    for &s in &pool {
        if admitted_batch_slots.contains(&s) {
            continue;
        }
        let next_scope = pending_distinct_scopes
            .get(pending_scope_cursor)
            .and_then(|opt| opt.as_deref());
        let info = slot_info(s);
        let is_remote = res_cfg.remote_slot_ids.contains(&s);
        let (mut req_cores, mut req_ram_mb, sidecar_ram_mb, expected_secs) = requirement_for_scope(
            res_cfg,
            calibrations,
            RunProfile::Full,
            next_scope,
            info.warmth,
        );

        // Remote SSH slots execute on their own worker machine and do not consume local CPU/RAM.
        if is_remote {
            admitted_batch_slots.push(s);
            pending_scope_cursor += 1;
            quotas.insert(
                s,
                SlotQuota {
                    cores: req_cores,
                    ram_mb: req_ram_mb,
                    sidecar_ram_mb,
                    warmth: info.warmth,
                    expected_secs,
                },
            );
            continue;
        }

        req_cores = req_cores.min(budget_cores);
        req_ram_mb = req_ram_mb.min(budget_ram_mb);
        let host_req_ram_mb = req_ram_mb.saturating_add(sidecar_ram_mb).min(budget_ram_mb);

        let effective_avail_mb = host.avail_ram_mb.saturating_sub(unspent_active_ram_mb);

        // Guaranteed forward-progress floor (`min_batch_slots`, typically 1) unless host is under <2 GiB OOM danger.
        if admitted_batch_slots.len() < min_slots && host.avail_ram_mb >= 2048 {
            admitted_batch_slots.push(s);
            pending_scope_cursor += 1;
            reserved_cores = reserved_cores.saturating_add(req_cores);
            reserved_ram_mb = reserved_ram_mb.saturating_add(host_req_ram_mb);
            unspent_active_ram_mb = unspent_active_ram_mb.saturating_add(host_req_ram_mb);
            if info.warmth == SlotWarmth::Cold {
                active_cold_full_slots += 1;
            }
            quotas.insert(
                s,
                SlotQuota {
                    cores: req_cores,
                    ram_mb: req_ram_mb,
                    sidecar_ram_mb,
                    warmth: info.warmth,
                    expected_secs,
                },
            );
            continue;
        }

        if !info.worktree_exists && host.free_disk_gb < res_cfg.min_free_disk_gb {
            throttle_reason.get_or_insert_with(|| {
                format!(
                    "disk_headroom ({:.1}G < {:.1}G)",
                    host.free_disk_gb, res_cfg.min_free_disk_gb
                )
            });
            continue;
        }

        if info.warmth == SlotWarmth::Cold
            && active_cold_full_slots >= res_cfg.max_concurrent_cold_slots.max(1)
        {
            throttle_reason.get_or_insert_with(|| {
                format!(
                    "cold_start_guard ({}/{} cold slot warming)",
                    active_cold_full_slots,
                    res_cfg.max_concurrent_cold_slots.max(1)
                )
            });
            continue;
        }

        if cpu_overloaded {
            throttle_reason.get_or_insert_with(|| {
                format!(
                    "cpu_pressure (load {:.1}/{}, psi {:.1}%)",
                    host.load1, host.total_cores, host.cpu_psi_pct
                )
            });
            continue;
        }

        if mem_overloaded {
            throttle_reason.get_or_insert_with(|| {
                format!(
                    "mem_psi ({:.1}% > {:.1}%)",
                    host.mem_psi_pct, res_cfg.max_mem_pressure_pct
                )
            });
            continue;
        }

        if reserved_cores.saturating_add(req_cores) > budget_cores {
            throttle_reason.get_or_insert_with(|| {
                format!(
                    "cores_budget ({}+{} > {})",
                    reserved_cores, req_cores, budget_cores
                )
            });
            continue;
        }

        if reserved_ram_mb.saturating_add(host_req_ram_mb) > budget_ram_mb {
            throttle_reason.get_or_insert_with(|| {
                format!(
                    "ram_budget (reserved {:.1}G + req {:.1}G > budget {:.1}G)",
                    reserved_ram_mb as f64 / 1024.0,
                    host_req_ram_mb as f64 / 1024.0,
                    budget_ram_mb as f64 / 1024.0
                )
            });
            continue;
        }

        if effective_avail_mb < host_req_ram_mb.saturating_add(reserve_ram_mb) {
            throttle_reason.get_or_insert_with(|| {
                format!(
                    "ram_budget (eff_avail {:.1}G < req {:.1}G + reserve {:.1}G)",
                    effective_avail_mb as f64 / 1024.0,
                    host_req_ram_mb as f64 / 1024.0,
                    reserve_ram_mb as f64 / 1024.0
                )
            });
            continue;
        }

        admitted_batch_slots.push(s);
        pending_scope_cursor += 1;
        reserved_cores = reserved_cores.saturating_add(req_cores);
        reserved_ram_mb = reserved_ram_mb.saturating_add(host_req_ram_mb);
        unspent_active_ram_mb = unspent_active_ram_mb.saturating_add(host_req_ram_mb);
        if info.warmth == SlotWarmth::Cold {
            active_cold_full_slots += 1;
        }
        quotas.insert(
            s,
            SlotQuota {
                cores: req_cores,
                ram_mb: req_ram_mb,
                sidecar_ram_mb,
                warmth: info.warmth,
                expected_secs,
            },
        );
    }

    // Pass 3: Fast-track / emergency P0 slot (`fast_slot`).
    // Keep `fast_slot` open unless near hard OOM (< 2.5 GiB available) or blocked by an explicit hard budget cap.
    let admitted_fast_slot = if let Some(fs) = base_queue.fast_slot {
        let busy = state.is_slot_busy(fs);
        let info = slot_info(fs);
        let (cores, ram_mb, expected_secs) =
            calibrated_requirement(res_cfg, calibrations, RunProfile::Fast, info.warmth);
        let sidecar_ram_mb = configured_sidecar_ram_mb(res_cfg, RunProfile::Fast);
        let fast_cores = cores.min(budget_cores);
        let fast_ram_mb = ram_mb.min(budget_ram_mb);
        let fast_host_ram_mb = fast_ram_mb
            .saturating_add(sidecar_ram_mb)
            .min(budget_ram_mb);
        let fits_hard_budget = !res_cfg.has_hard_budget()
            || (reserved_cores.saturating_add(fast_cores) <= budget_cores
                && reserved_ram_mb.saturating_add(fast_host_ram_mb) <= budget_ram_mb);
        if busy || (host.avail_ram_mb >= fast_host_ram_mb.max(2048) && fits_hard_budget) {
            if !busy && res_cfg.has_hard_budget() {
                reserved_cores = reserved_cores.saturating_add(fast_cores);
                reserved_ram_mb = reserved_ram_mb.saturating_add(fast_host_ram_mb);
            }
            quotas.entry(fs).or_insert(SlotQuota {
                cores: fast_cores,
                ram_mb: fast_ram_mb,
                sidecar_ram_mb,
                warmth: info.warmth,
                expected_secs,
            });
            Some(fs)
        } else {
            None
        }
    } else {
        None
    };

    admitted_batch_slots.sort_unstable();
    let mut queue_config = base_queue.clone();
    queue_config.batch_slots = admitted_batch_slots;
    queue_config.fast_slot = admitted_fast_slot;

    AdmissionPlan {
        queue_config,
        candidate_pool: pool,
        quotas,
        budget_cores,
        budget_ram_mb,
        cgroup_enforced,
        reserved_cores,
        reserved_ram_mb,
        effective_avail_ram_mb: host.avail_ram_mb.saturating_sub(unspent_active_ram_mb),
        active_cold_full_slots,
        throttle_reason,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use locktender_core::{BatchRun, CommitSha};

    fn linux_16c_host(avail_ram_mb: u64, load1: f64, cpu_psi: f64) -> HostSnapshot {
        HostSnapshot {
            total_cores: 16,
            total_ram_mb: 31_744,
            avail_ram_mb,
            load1,
            cpu_psi_pct: cpu_psi,
            mem_psi_pct: 0.5,
            free_disk_gb: 400.0,
            ram_is_estimated: false,
            cpu_psi_is_cgroup_scoped: false,
        }
    }

    fn enabled_res_cfg() -> ResourcesConfig {
        ResourcesConfig {
            enabled: true,
            max_batch_slots: 3,
            min_batch_slots: 1,
            max_concurrent_cold_slots: 1,
            reserve_ram_gb: 4.0,
            full: crate::config::ProfileResourceReq {
                min_cores: 6,
                min_ram_gb: 9.0,
                sidecar_ram_gb: 0.0,
            },
            fast: crate::config::ProfileResourceReq {
                min_cores: 2,
                min_ram_gb: 2.0,
                sidecar_ram_gb: 0.0,
            },
            ..ResourcesConfig::default()
        }
    }

    #[test]
    fn cold_start_guard_serializes_initial_cold_slots_then_scales_out_when_warm() {
        let base_q = QueueConfig {
            batch_slots: vec![0],
            fast_slot: Some(3),
            ..QueueConfig::default()
        };
        let res_cfg = enabled_res_cfg();
        let host = linux_16c_host(29_000, 1.0, 2.0);
        let state = QueueState::default();

        // Wave 1: all slots are Cold -> admits ONLY slot-0 (1/1 cold slot), holds back slot-1 & slot-2!
        let cold_slots = BTreeMap::new();
        let plan1 = evaluate_admission(&base_q, &res_cfg, &host, &[], &state, &cold_slots);
        assert_eq!(plan1.queue_config.batch_slots, vec![0]);
        assert_eq!(plan1.quotas[&0].warmth, SlotWarmth::Cold);
        assert!(
            plan1
                .throttle_reason
                .as_deref()
                .unwrap_or_default()
                .contains("cold_start_guard")
        );

        // Wave 2: slot-0 is now Warm, slot-1 is Cold -> slot-0 (Warm: 6c, 9G) + slot-1 (Cold: 8c, 12.15G)
        // both fit inside 16c / 31G (`6+8=14 <= 16`, `9+12.15+4=25.15 <= 31`), while slot-2 stays held back!
        let mut mixed_slots = BTreeMap::new();
        mixed_slots.insert(
            0,
            SlotDiskAndRss {
                worktree_exists: true,
                warmth: SlotWarmth::Warm,
                live_rss_mb: 0,
                start_avail_ram_mb: None,
            },
        );
        let plan2 = evaluate_admission(&base_q, &res_cfg, &host, &[], &state, &mixed_slots);
        assert_eq!(plan2.queue_config.batch_slots, vec![0, 1]);
        assert_eq!(plan2.quotas[&0].warmth, SlotWarmth::Warm);
        assert_eq!(plan2.quotas[&1].warmth, SlotWarmth::Cold);
    }

    #[test]
    fn defeats_startup_illusion_and_reacts_to_noisy_neighbors_without_double_counting() {
        let base_q = QueueConfig {
            batch_slots: vec![0, 1],
            fast_slot: Some(3),
            ..QueueConfig::default()
        };
        let res_cfg = enabled_res_cfg();
        let mut warm_slots = BTreeMap::new();
        for s in [0, 1, 2] {
            warm_slots.insert(
                s,
                SlotDiskAndRss {
                    worktree_exists: true,
                    warmth: SlotWarmth::Warm,
                    // Startup Illusion: slot-0 started 5s ago, using only 200 MiB during `oxfmt`!
                    live_rss_mb: if s == 0 { 200 } else { 0 },
                    start_avail_ram_mb: None,
                },
            );
        }

        let mut state = QueueState::default();
        state.active_batches.insert(
            0,
            BatchRun {
                id: 1,
                slot: 0,
                base_sha: CommitSha("m0".into()),
                tip_sha: CommitSha("t1".into()),
                prs: vec![1, 2],
                profile: RunProfile::Full,
                scope: None,
                retries_used: 0,
                started_at: 100,
                is_emergency: false,
                is_bisect_shard: false,
                is_post_drift_verify: false,
                speculative_parent: None,
                completed_waiting_for_parent: false,
                pending_drift: None,
                pending_drift_main: None,
                tested_shas: BTreeMap::new(),
            },
        );

        // 29 GiB free at t=5s: slot-0 holds 9 GiB reservation, leaving ~20 GiB -> admits slot-1, blocks slot-2!
        let host_clean = linux_16c_host(29_000, 1.5, 3.0);
        let plan_ok = evaluate_admission(&base_q, &res_cfg, &host_clean, &[], &state, &warm_slots);
        assert_eq!(plan_ok.queue_config.batch_slots, vec![0, 1]);

        // External noisy neighbor eats 10 GiB (avail drops to 19 GiB while slot-0 only spent 200 MiB of its 9 GiB):
        // effective_avail = 19.0 - 8.8 = 10.2 GiB < 9.0 + 4.0 = 13.0 GiB -> holds back slot-1!
        let host_noisy = linux_16c_host(19_400, 4.0, 10.0);
        let plan_throttled =
            evaluate_admission(&base_q, &res_cfg, &host_noisy, &[], &state, &warm_slots);
        assert_eq!(plan_throttled.queue_config.batch_slots, vec![0]);

        // Steady state without noisy neighbor: slot-0 is now actually consuming 8.5 GiB RSS, so host avail is 21.0 GiB.
        // Because unspent reservation of slot-0 is only 0.5 GiB, effective_avail = 20.5 GiB >= 13.0 GiB -> NO double counting!
        warm_slots.get_mut(&0).unwrap().live_rss_mb = 8_704;
        let host_mid_peak = linux_16c_host(21_500, 7.0, 12.0);
        let plan_mid =
            evaluate_admission(&base_q, &res_cfg, &host_mid_peak, &[], &state, &warm_slots);
        assert_eq!(plan_mid.queue_config.batch_slots, vec![0, 1]);
    }

    #[test]
    fn heavy_cold_calibration_never_pollutes_warm_admission_budget() {
        let cfg = enabled_res_cfg();
        let cals = vec![
            ProfileCalibration {
                profile: RunProfile::Full,
                scope: None,
                warmth: SlotWarmth::Cold,
                samples: 3,
                p95_ram_mb: 16_000,
                p95_pgid_rss_mb: 15_500,
                median_duration_secs: 1100,
                p95_duration_secs: 1200,
                p95_load1: 14.0,
            },
            ProfileCalibration {
                profile: RunProfile::Full,
                scope: None,
                warmth: SlotWarmth::Warm,
                samples: 4,
                p95_ram_mb: 7_500,
                p95_pgid_rss_mb: 7_200,
                median_duration_secs: 450,
                p95_duration_secs: 510,
                p95_load1: 6.0,
            },
        ];
        let (_, cold_ram, _) =
            calibrated_requirement(&cfg, &cals, RunProfile::Full, SlotWarmth::Cold);
        let (_, warm_ram, warm_eta) =
            calibrated_requirement(&cfg, &cals, RunProfile::Full, SlotWarmth::Warm);
        assert!(cold_ram >= 17_500);
        assert!(warm_ram <= 8_500);
        assert_eq!(warm_eta, Some(510));
    }

    #[test]
    fn config_advisor_flags_cpu_oversubscription_and_stranded_capacity() {
        let mut cfg = enabled_res_cfg();
        cfg.full.min_cores = 8;
        cfg.full.min_ram_gb = 8.0;
        let host = linux_16c_host(27_000, 13.0, 5.0);
        let cals = vec![ProfileCalibration {
            profile: RunProfile::Full,
            scope: None,
            warmth: SlotWarmth::Warm,
            samples: 3,
            p95_ram_mb: 3_200,
            p95_pgid_rss_mb: 3_100,
            median_duration_secs: 240,
            p95_duration_secs: 350,
            p95_load1: 18.9,
        }];
        let oversubscribed = TelemetryPressureStats {
            recent_full_runs: 6,
            p95_all_load1: 31.2,
            p95_all_cpu_psi_pct: 52.2,
            high_load_failed_runs: 4,
            high_load_proven_flakes: 2,
        };
        let advice = evaluate_config_advice(&cfg, &host, &cals, &oversubscribed);
        assert_eq!(advice[0].code, "cpu_oversubscription");
        assert!(advice[0].recommended_toml.contains("min_cores = 12"));
        assert!(advice[0].recommended_toml.contains("min_ram_gb = 5.0"));

        // Once tuned to 12 cores on a quiet 32-core server where P95 load is only 9.0, advisor suggests unlocking 2nd slot!
        cfg.full.min_cores = 20;
        let big_host = HostSnapshot {
            total_cores: 32,
            total_ram_mb: 65_536,
            avail_ram_mb: 50_000,
            load1: 8.0,
            cpu_psi_pct: 1.0,
            mem_psi_pct: 0.0,
            free_disk_gb: 400.0,
            ram_is_estimated: false,
            cpu_psi_is_cgroup_scoped: false,
        };
        let underused = TelemetryPressureStats {
            recent_full_runs: 5,
            p95_all_load1: 10.0,
            p95_all_cpu_psi_pct: 2.0,
            high_load_failed_runs: 0,
            high_load_proven_flakes: 0,
        };
        let scale_up = evaluate_config_advice(&cfg, &big_host, &cals, &underused);
        assert!(scale_up.iter().any(|a| a.code == "cores_over_reserved"));

        // If user explicitly caps `max_cores = 20` on the 32-core server, advisor respects the forced cap!
        cfg.max_cores = Some(20);
        let capped_advice = evaluate_config_advice(&cfg, &big_host, &cals, &underused);
        assert!(
            !capped_advice
                .iter()
                .any(|a| a.code == "cores_over_reserved")
        );
    }

    #[test]
    fn forced_max_cores_and_max_ram_cap_shared_server_without_deadlocking_single_slot() {
        let base_q = QueueConfig {
            batch_slots: vec![0, 1],
            fast_slot: Some(2),
            ..QueueConfig::default()
        };
        let mut res_cfg = enabled_res_cfg();
        // Shared 16c / 31 GiB machine where Locktender is strictly limited to 8 cores and 10 GiB RAM,
        // even though `full.min_cores = 12` and `full.min_ram_gb = 9.0`.
        res_cfg.full.min_cores = 12;
        res_cfg.full.min_ram_gb = 9.0;
        res_cfg.max_cores = Some(8);
        res_cfg.max_ram_gb = Some(10.0);

        let host = linux_16c_host(28_000, 2.0, 1.0);
        let mut warm_slots = BTreeMap::new();
        for s in [0, 1, 2] {
            warm_slots.insert(
                s,
                SlotDiskAndRss {
                    worktree_exists: true,
                    warmth: SlotWarmth::Warm,
                    live_rss_mb: 0,
                    start_avail_ram_mb: None,
                },
            );
        }

        let plan = evaluate_admission(
            &base_q,
            &res_cfg,
            &host,
            &[],
            &QueueState::default(),
            &warm_slots,
        );
        assert_eq!(plan.budget_cores, 8);
        assert_eq!(plan.budget_ram_mb, 10_240);
        // Forward-progress slot-0 is NOT deadlocked; its quota is clamped to 8 cores / 9 GiB.
        assert_eq!(plan.queue_config.batch_slots, vec![0]);
        assert_eq!(plan.quotas[&0].cores, 8);
        assert_eq!(plan.quotas[&0].ram_mb, 9_216);
        // Both slot-1 (`8+8 > 8`) and fast_slot (`8+2 > 8` while slot-0 holds all 8 cores) respect the hard 8-core budget!
        assert_eq!(plan.queue_config.fast_slot, None);
        assert!(
            plan.throttle_reason
                .as_deref()
                .unwrap_or_default()
                .contains("cores_budget (8+8 > 8)")
        );

        // When `max_cores = 10` and `max_ram_gb = 12.0`, `slot-0` (8c? no, clamped from 12c -> 10c unless `min_cores = 8`):
        // With `full.min_cores = 8`, `slot-0` takes 8c/9G and `fast_slot` (2c/2G) fits inside `10c / 12G`, while `slot-1` stays blocked!
        res_cfg.full.min_cores = 8;
        res_cfg.max_cores = Some(10);
        res_cfg.max_ram_gb = Some(12.0);
        let plan2 = evaluate_admission(
            &base_q,
            &res_cfg,
            &host,
            &[],
            &QueueState::default(),
            &warm_slots,
        );
        assert_eq!(plan2.queue_config.batch_slots, vec![0]);
        assert_eq!(plan2.queue_config.fast_slot, Some(2));
        assert_eq!(plan2.reserved_cores, 10);
    }

    #[test]
    fn detects_external_docker_sidecars_and_admits_remote_ssh_slots_independently() {
        let mut cfg = enabled_res_cfg();
        cfg.full.min_cores = 12;
        cfg.full.min_ram_gb = 2.0;
        cfg.full.sidecar_ram_gb = 0.0;
        cfg.remote_slot_ids = vec![10];

        // Go/Python suite: pytest process RSS is only 300 MiB, while host RAM rises by +3.8 GiB (`docker compose` Postgres/Redis)!
        let cals = vec![ProfileCalibration {
            profile: RunProfile::Full,
            scope: None,
            warmth: SlotWarmth::Warm,
            samples: 4,
            p95_ram_mb: 3_900,
            p95_pgid_rss_mb: 300,
            median_duration_secs: 90,
            p95_duration_secs: 110,
            p95_load1: 4.0,
        }];
        let advice = evaluate_config_advice(
            &cfg,
            &linux_16c_host(26_000, 4.0, 2.0),
            &cals,
            &TelemetryPressureStats::default(),
        );
        assert!(
            advice
                .iter()
                .any(|a| a.code == "external_sidecar_unaccounted")
        );

        // Local 16-core host can only fit 1 local 12-core slot (`slot-0`), blocking local `slot-1`,
        // while remote SSH `slot-10` is admitted concurrently for multi-host speculative execution!
        let base_q = QueueConfig {
            batch_slots: vec![0, 10, 1],
            fast_slot: Some(2),
            ..QueueConfig::default()
        };
        let mut warm_slots = BTreeMap::new();
        for s in [0, 1, 2, 10] {
            warm_slots.insert(
                s,
                SlotDiskAndRss {
                    worktree_exists: true,
                    warmth: SlotWarmth::Warm,
                    live_rss_mb: 0,
                    start_avail_ram_mb: None,
                },
            );
        }
        let plan = evaluate_admission(
            &base_q,
            &cfg,
            &linux_16c_host(26_000, 3.0, 1.0),
            &[],
            &QueueState::default(),
            &warm_slots,
        );
        assert_eq!(plan.queue_config.batch_slots, vec![0, 10]);
    }

    #[test]
    fn sidecar_ram_never_double_counts_and_scoped_calibrations_stay_isolated() {
        let mut cfg = enabled_res_cfg();
        cfg.full.min_cores = 4;
        cfg.full.min_ram_gb = 2.0;
        cfg.full.sidecar_ram_gb = 3.0; // 3072 MiB Docker sidecar

        // Global Full run: process RSS was 1024 MiB, host delta (including 3 GiB sidecar) was 4096 MiB.
        // Scoped `go_api` run: tiny 512 MiB process, 30s duration — MUST NOT pollute global Full P95!
        let cals = vec![
            ProfileCalibration {
                profile: RunProfile::Full,
                scope: Some("go_api".into()),
                warmth: SlotWarmth::Warm,
                samples: 10,
                p95_ram_mb: 512,
                p95_pgid_rss_mb: 512,
                median_duration_secs: 25,
                p95_duration_secs: 30,
                p95_load1: 2.0,
            },
            ProfileCalibration {
                profile: RunProfile::Full,
                scope: None,
                warmth: SlotWarmth::Warm,
                samples: 5,
                p95_ram_mb: 4_096,
                p95_pgid_rss_mb: 1_024,
                median_duration_secs: 400,
                p95_duration_secs: 450,
                p95_load1: 8.0,
            },
        ];

        // Global calibrated requirement uses `p95_pgid_rss_mb` (1024 * 1.1 = 1126, clamped by 0.75 * 2048 = 1536 MiB),
        // NOT `p95_ram_mb` (4096 * 1.1 = 4506) + sidecar (3072) = 7578 MiB!
        let (_, proc_ram, eta) =
            calibrated_requirement(&cfg, &cals, RunProfile::Full, SlotWarmth::Warm);
        assert_eq!(
            eta,
            Some(450),
            "scoped go_api calibration must not pollute global ETA"
        );
        assert!(
            proc_ram <= 2_048,
            "sidecar RAM must not be double-counted into process RAM, got {proc_ram} MiB"
        );

        // During early startup (`live_rss_mb = 64 MiB`, sidecar containers still booting),
        // admission MUST reserve `sidecar_ram_mb` so a 2nd slot isn't over-admitted into OOM!
        let mut state = QueueState::default();
        state.active_batches.insert(
            0,
            locktender_core::BatchRun {
                id: 1,
                slot: 0,
                base_sha: locktender_core::CommitSha("m0".into()),
                tip_sha: locktender_core::CommitSha("t1".into()),
                prs: vec![1],
                profile: RunProfile::Full,
                scope: None,
                retries_used: 0,
                started_at: 100,
                is_emergency: false,
                is_bisect_shard: false,
                is_post_drift_verify: false,
                speculative_parent: None,
                completed_waiting_for_parent: false,
                pending_drift: None,
                pending_drift_main: None,
                tested_shas: BTreeMap::new(),
            },
        );
        let base_q = QueueConfig {
            batch_slots: vec![0, 1],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut early_slots = BTreeMap::new();
        early_slots.insert(
            0,
            SlotDiskAndRss {
                worktree_exists: true,
                warmth: SlotWarmth::Warm,
                live_rss_mb: 64,
                start_avail_ram_mb: None,
            },
        );
        early_slots.insert(
            1,
            SlotDiskAndRss {
                worktree_exists: true,
                warmth: SlotWarmth::Warm,
                live_rss_mb: 0,
                start_avail_ram_mb: None,
            },
        );
        // Host has 8 GiB free (`avail = 8192 MiB`), `reserve_ram = 2 GiB`, so 6 GiB usable;
        // slot-0 still needs ~2 GiB process + 3 GiB sidecar (~5 GiB unspent) -> slot-1 (needing 5 GiB) MUST be held!
        let early_plan = evaluate_admission(
            &base_q,
            &cfg,
            &linux_16c_host(8_192, 2.0, 1.0),
            &cals,
            &state,
            &early_slots,
        );
        assert_eq!(
            early_plan.queue_config.batch_slots,
            vec![0],
            "sidecar RAM must stay reserved during early slot startup to prevent OOM"
        );

        // Process RSS already above any "warmup floor" (1500 MiB) while the external sidecar
        // has not booted yet: process RSS says nothing about sidecar memory -> still held. (10 GiB free: enough for slot-1 only if the sidecar reservation were dropped.)
        early_slots.get_mut(&0).unwrap().live_rss_mb = 1_500;
        let rss_high_plan = evaluate_admission(
            &base_q,
            &cfg,
            &linux_16c_host(10_240, 2.0, 1.0),
            &cals,
            &state,
            &early_slots,
        );
        assert_eq!(
            rss_high_plan.queue_config.batch_slots,
            vec![0],
            "sidecar RAM must stay reserved even once process RSS exceeds the warmup floor"
        );
    }

    fn active_full_batch(id: BatchId, slot: SlotId) -> BatchRun {
        BatchRun {
            id,
            slot,
            base_sha: CommitSha("m0".into()),
            tip_sha: CommitSha(format!("t{id}")),
            prs: vec![id],
            profile: RunProfile::Full,
            scope: None,
            retries_used: 0,
            started_at: 100,
            is_emergency: false,
            is_bisect_shard: false,
            is_post_drift_verify: false,
            speculative_parent: None,
            completed_waiting_for_parent: false,
            pending_drift: None,
            pending_drift_main: None,
            tested_shas: BTreeMap::new(),
        }
    }

    fn running_slot(live_rss_mb: u64, start_avail_ram_mb: Option<u64>) -> SlotDiskAndRss {
        SlotDiskAndRss {
            worktree_exists: true,
            warmth: SlotWarmth::Warm,
            live_rss_mb,
            start_avail_ram_mb,
        }
    }

    fn host_32g(avail_ram_mb: u64) -> HostSnapshot {
        HostSnapshot {
            total_ram_mb: 32_768,
            ..linux_16c_host(avail_ram_mb, 1.0, 1.0)
        }
    }

    #[test]
    fn sidecar_ram_reserved_while_booting_and_not_double_counted_once_running() {
        // 32 GiB host, 2 GiB reserve: each slot needs 6 GiB process + 8 GiB external sidecar.
        let mut cfg = enabled_res_cfg();
        cfg.max_batch_slots = 2;
        cfg.reserve_ram_gb = 2.0;
        cfg.full.min_cores = 4;
        cfg.full.min_ram_gb = 6.0;
        cfg.full.sidecar_ram_gb = 8.0;
        let base_q = QueueConfig {
            batch_slots: vec![0, 1],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        state.active_batches.insert(0, active_full_batch(1, 0));
        let plan_for = |slot0: SlotDiskAndRss, avail: u64| {
            let slots = BTreeMap::from([(0, slot0), (1, running_slot(0, None))]);
            evaluate_admission(&base_q, &cfg, &host_32g(avail), &[], &state, &slots)
        };

        // Steady state: slot-0 started at 31 000 MiB free; its 6 000 MiB process and 8 GiB
        // sidecar are both up (16 808 MiB free). The host probe already shows the sidecar, so
        // slot-1 (14 GiB + 2 GiB reserve) fits.
        let steady = plan_for(running_slot(6_000, Some(31_000)), 31_000 - 6_000 - 8_192);
        assert_eq!(
            steady.queue_config.batch_slots,
            vec![0, 1],
            "a running sidecar must not be reserved on top of host RAM it already occupies: {:?}",
            steady.throttle_reason
        );

        // Startup on a busier host: the process is already at 6 000 MiB but the sidecar is still
        // booting. Its 8 GiB is not in the probe yet -> fully reserved, slot-1 held.
        let booting = plan_for(running_slot(6_000, Some(29_000)), 29_000 - 6_000);
        assert_eq!(booting.queue_config.batch_slots, vec![0]);
        assert_eq!(booting.effective_avail_ram_mb, 23_000 - 144 - 8_192);

        // Half-booted sidecar: only the not-yet-visible half stays reserved, so the effective
        // headroom is the same in every boot phase.
        let half = plan_for(running_slot(6_000, Some(29_000)), 29_000 - 6_000 - 4_096);
        assert_eq!(half.queue_config.batch_slots, vec![0]);
        assert_eq!(half.effective_avail_ram_mb, booting.effective_avail_ram_mb);

        // Without a start baseline nothing proves the sidecar is up: full reservation.
        let unknown = plan_for(running_slot(6_000, None), 31_000 - 6_000 - 8_192);
        assert_eq!(unknown.queue_config.batch_slots, vec![0]);
    }

    #[test]
    fn concurrent_slots_never_credit_one_slots_sidecar_to_another_still_booting() {
        // 32 GiB host, 6 GiB reserve: each slot needs 4 GiB process + 4 GiB sidecar.
        let mut cfg = enabled_res_cfg();
        cfg.max_batch_slots = 3;
        cfg.reserve_ram_gb = 6.0;
        cfg.full.min_cores = 4;
        cfg.full.min_ram_gb = 4.0;
        cfg.full.sidecar_ram_gb = 4.0;
        let base_q = QueueConfig {
            batch_slots: vec![0, 1, 2],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let mut state = QueueState::default();
        state.active_batches.insert(0, active_full_batch(1, 0));
        state.active_batches.insert(1, active_full_batch(2, 1));
        // slot-0 started at 30 000 MiB free; slot-1 started once slot-0's process held 4 000 MiB
        // (26 000 free). slot-0's sidecar booted only AFTER slot-1 started, so slot-1's own
        // host-avail delta (4 096 MiB beyond its RSS) is slot-0's sidecar, not its own.
        let slots = BTreeMap::from([
            (0, running_slot(4_000, Some(30_000))),
            (1, running_slot(50, Some(26_000))),
            (2, running_slot(0, None)),
        ]);
        let one_sidecar_up = 26_000 - 4_096 - 50;
        let plan_one = evaluate_admission(
            &base_q,
            &cfg,
            &host_32g(one_sidecar_up),
            &[],
            &state,
            &slots,
        );
        // Unspent: process 96 + 4 046, slot-1's 4 GiB sidecar still pending.
        assert_eq!(
            plan_one.effective_avail_ram_mb,
            one_sidecar_up - 4_142 - 4_096
        );
        assert_eq!(
            plan_one.queue_config.batch_slots,
            vec![0, 1],
            "slot-1's booting sidecar must stay reserved"
        );

        // Both sidecars up: the probe shows both, nothing left to reserve -> same headroom.
        let plan_both = evaluate_admission(
            &base_q,
            &cfg,
            &host_32g(one_sidecar_up - 4_096),
            &[],
            &state,
            &slots,
        );
        assert_eq!(
            plan_both.effective_avail_ram_mb,
            plan_one.effective_avail_ram_mb
        );
    }

    #[test]
    fn cgroup_scoped_cpu_psi_ignores_host_load1_from_throttled_siblings() {
        let mut cfg = ResourcesConfig {
            enabled: true,
            max_batch_slots: 2,
            ..ResourcesConfig::default()
        };
        cfg.full.min_cores = 6;
        cfg.full.min_ram_gb = 4.0;
        let base_q = QueueConfig {
            batch_slots: vec![0, 1],
            fast_slot: None,
            ..QueueConfig::default()
        };
        let state = QueueState::default();
        let mut slots = BTreeMap::new();
        for s in [0u32, 1u32] {
            slots.insert(
                s,
                SlotDiskAndRss {
                    worktree_exists: true,
                    warmth: SlotWarmth::Warm,
                    live_rss_mb: 0,
                    start_avail_ram_mb: None,
                },
            );
        }

        // 1. Inside a dedicated cgroup v2 slice (`cpu_psi_is_cgroup_scoped = true`), high host
        //    `load1 = 47.5 / 16` from throttled lower-weight siblings must NOT block `slot-1`
        //    when Locktender's own cgroup `cpu.pressure` is low (2.0%).
        let mut cgroup_low_psi = linux_16c_host(24_000, 47.5, 2.0);
        cgroup_low_psi.cpu_psi_is_cgroup_scoped = true;
        let plan_ok = evaluate_admission(&base_q, &cfg, &cgroup_low_psi, &[], &state, &slots);
        assert_eq!(plan_ok.queue_config.batch_slots, vec![0, 1]);
        assert_eq!(plan_ok.throttle_reason, None);

        // 2. When Locktender's own cgroup `cpu.pressure` spikes above limit (35%), `slot-1` IS held!
        let mut cgroup_high_psi = cgroup_low_psi;
        cgroup_high_psi.cpu_psi_pct = 35.0;
        let plan_psi_hold =
            evaluate_admission(&base_q, &cfg, &cgroup_high_psi, &[], &state, &slots);
        assert_eq!(plan_psi_hold.queue_config.batch_slots, vec![0]);
        assert!(
            plan_psi_hold
                .throttle_reason
                .as_deref()
                .is_some_and(|r| r.contains("cpu_pressure"))
        );

        // 3. Outside cgroup v2 (`cpu_psi_is_cgroup_scoped = false`), host `load1 = 47.5` still gates `slot-1`.
        let host_wide = linux_16c_host(24_000, 47.5, 2.0);
        let plan_load_hold = evaluate_admission(&base_q, &cfg, &host_wide, &[], &state, &slots);
        assert_eq!(plan_load_hold.queue_config.batch_slots, vec![0]);
        assert!(
            plan_load_hold
                .throttle_reason
                .as_deref()
                .is_some_and(|r| r.contains("cpu_pressure"))
        );
    }
}
