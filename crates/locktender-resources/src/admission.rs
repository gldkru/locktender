//! Dual-gate elastic slot admission: candidate slot pool, per-slot quotas and the admission plan.

use std::collections::BTreeMap;

use locktender_core::{QueueConfig, QueueState, RunProfile, SlotId, SlotWarmth};
use serde::{Deserialize, Serialize};

use crate::calibration::{
    calibrated_requirement, configured_sidecar_ram_mb, requirement_for_scope,
};
use crate::{HostSnapshot, ProfileCalibration, ResourcesConfig, SlotDiskAndRss};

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
mod tests;
