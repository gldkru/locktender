//! Config advisor: turns run telemetry into `[runner.resources]` tuning suggestions.

use locktender_core::{RunProfile, SlotWarmth};
use serde::{Deserialize, Serialize};

use crate::calibration::configured_sidecar_ram_mb;
use crate::{HostSnapshot, ProfileCalibration, ResourcesConfig, TelemetryPressureStats};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigAdvice {
    pub code: String,
    pub severity: String,
    pub summary: String,
    pub recommended_toml: String,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{enabled_res_cfg, linux_16c_host};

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
}
