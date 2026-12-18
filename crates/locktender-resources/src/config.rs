//! Resource scaling, shared-host cgroup budget, and Cold/Warm profile configuration (`RFC 0004`).

use std::collections::BTreeMap;

pub use locktender_core::ProfileResourceReq;
use locktender_core::{RunProfile, SlotId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ResourcesConfig {
    pub enabled: bool,
    pub max_batch_slots: usize,
    pub min_batch_slots: usize,
    pub max_concurrent_cold_slots: usize,
    /// Optional forced hard ceiling on total CPU cores Locktender may allocate across all slots.
    pub max_cores: Option<u32>,
    /// Number of host CPU cores to always leave reserved for non-CI neighbor workloads.
    pub reserve_cores: u32,
    /// Optional forced hard ceiling on total RAM (in GiB) Locktender may allocate across all slots.
    pub max_ram_gb: Option<f64>,
    pub reserve_ram_gb: f64,
    /// When true on Linux (`systemd-run --user --scope`), wraps each slot in a transient cgroup v2
    /// scope enforcing `CPUQuota`, `MemoryHigh`, `MemoryMax`, and `cgroup.kill` cleanup.
    pub enforce_cgroup: bool,
    pub max_cpu_pressure_pct: f64,
    pub max_mem_pressure_pct: f64,
    pub max_load_per_core: f64,
    pub min_free_disk_gb: f64,
    pub cold_ram_multiplier: f64,
    pub cold_cores_multiplier: f64,
    pub calibration_min_samples: usize,
    pub advisor_cooldown_hours: u64,
    /// Populated at runtime from `[[runner.remote_slots]]` so remote SSH slots don't consume local CPU/RAM.
    #[serde(default)]
    pub remote_slot_ids: Vec<SlotId>,
    /// Populated at runtime: `true` only when slot processes share the daemon's cgroup.
    #[serde(skip)]
    pub slots_run_in_daemon_cgroup: bool,
    /// Populated at runtime from `[scopes.<name>]` so scoped batches reserve lighter per-scope quotas.
    #[serde(default)]
    pub scope_profiles: BTreeMap<String, ProfileResourceReq>,
    pub full: ProfileResourceReq,
    pub fast: ProfileResourceReq,
}

impl Default for ResourcesConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_batch_slots: 2,
            min_batch_slots: 1,
            max_concurrent_cold_slots: 1,
            max_cores: None,
            reserve_cores: 0,
            max_ram_gb: None,
            reserve_ram_gb: 4.0,
            enforce_cgroup: false,
            max_cpu_pressure_pct: 30.0,
            max_mem_pressure_pct: 15.0,
            max_load_per_core: 1.15,
            min_free_disk_gb: 35.0,
            cold_ram_multiplier: 1.35,
            cold_cores_multiplier: 1.25,
            calibration_min_samples: 2,
            advisor_cooldown_hours: 6,
            remote_slot_ids: Vec::new(),
            slots_run_in_daemon_cgroup: false,
            scope_profiles: BTreeMap::new(),
            full: ProfileResourceReq {
                min_cores: 6,
                min_ram_gb: 9.0,
                sidecar_ram_gb: 0.0,
            },
            fast: ProfileResourceReq {
                min_cores: 2,
                min_ram_gb: 2.0,
                sidecar_ram_gb: 0.0,
            },
        }
    }
}

impl ResourcesConfig {
    pub fn profile_req(&self, profile: RunProfile) -> &ProfileResourceReq {
        match profile {
            RunProfile::Full => &self.full,
            RunProfile::Fast => &self.fast,
        }
    }

    pub fn has_hard_budget(&self) -> bool {
        self.max_cores.is_some() || self.reserve_cores > 0 || self.max_ram_gb.is_some()
    }

    /// Computes total CPU cores Locktender is permitted to allocate on a host with `host_total_cores`.
    pub fn effective_budget_cores(&self, host_total_cores: u32) -> u32 {
        let after_reserve = host_total_cores
            .max(1)
            .saturating_sub(self.reserve_cores)
            .max(1);
        match self.max_cores {
            Some(cap) => after_reserve.min(cap.max(1)),
            None => after_reserve,
        }
    }

    /// Computes total RAM (in MiB) Locktender is permitted to allocate on a host with `host_total_ram_mb`.
    pub fn effective_budget_ram_mb(&self, host_total_ram_mb: u64) -> u64 {
        let reserve_ram_mb = (self.reserve_ram_gb.max(0.0) * 1024.0).round() as u64;
        let after_reserve = host_total_ram_mb.saturating_sub(reserve_ram_mb).max(512);
        match self.max_ram_gb {
            Some(cap_gb) => {
                let cap_mb = (cap_gb.max(0.5) * 1024.0).round() as u64;
                after_reserve.min(cap_mb).max(512)
            }
            None => after_reserve,
        }
    }
}
