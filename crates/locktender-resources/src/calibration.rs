//! Per-profile resource requirements blended from configured floors and empirical `P95` samples.

use locktender_core::{RunProfile, SlotWarmth};
use serde::{Deserialize, Serialize};

use crate::{ProfileCalibration, ResourcesConfig};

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

pub(super) fn configured_sidecar_ram_mb(cfg: &ResourcesConfig, profile: RunProfile) -> u64 {
    (cfg.profile_req(profile).sidecar_ram_gb.max(0.0) * 1024.0).round() as u64
}

pub(super) fn requirement_for_scope(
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::enabled_res_cfg;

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
}
