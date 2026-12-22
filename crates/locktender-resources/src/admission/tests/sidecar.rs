//! External sidecar RAM accounting and remote slots.

use std::collections::BTreeMap;

use locktender_core::{
    BatchId, BatchRun, CommitSha, QueueConfig, QueueState, RunProfile, SlotId, SlotWarmth,
};

use crate::test_support::{enabled_res_cfg, linux_16c_host};
use crate::{
    HostSnapshot, ProfileCalibration, SlotDiskAndRss, TelemetryPressureStats,
    calibrated_requirement, evaluate_admission, evaluate_config_advice,
};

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
