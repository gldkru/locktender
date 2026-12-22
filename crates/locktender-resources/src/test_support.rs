//! Host and config fixtures shared by the unit tests of this crate.

use crate::{HostSnapshot, ResourcesConfig};

pub(crate) fn linux_16c_host(avail_ram_mb: u64, load1: f64, cpu_psi: f64) -> HostSnapshot {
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

pub(crate) fn enabled_res_cfg() -> ResourcesConfig {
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
