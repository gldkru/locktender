//! Cold-start, budget, headroom and CPU pressure gates.

use std::collections::BTreeMap;

use locktender_core::{BatchRun, CommitSha, QueueConfig, QueueState, RunProfile, SlotWarmth};

use crate::test_support::{enabled_res_cfg, linux_16c_host};
use crate::{ResourcesConfig, SlotDiskAndRss, evaluate_admission};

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
    let plan_mid = evaluate_admission(&base_q, &res_cfg, &host_mid_peak, &[], &state, &warm_slots);
    assert_eq!(plan_mid.queue_config.batch_slots, vec![0, 1]);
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
    let plan_psi_hold = evaluate_admission(&base_q, &cfg, &cgroup_high_psi, &[], &state, &slots);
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
