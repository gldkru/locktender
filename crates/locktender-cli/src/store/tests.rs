use std::collections::BTreeSet;

use locktender_core::{CommitSha, RunProfile, SlotWarmth};
use tempfile::TempDir;

use super::*;
use crate::config::FlakyConfig;

#[test]
fn dirty_tracking_skips_redundant_sqlite_writes() {
    let tmp = TempDir::new().unwrap();
    let store = SqliteStore::open(&tmp.path().join("state.db")).unwrap();
    let mut state = QueueState::default();

    assert!(store.save_state(&state, 100).unwrap());
    assert!(!store.save_state(&state, 101).unwrap());

    state.next_batch_id = 1;
    assert!(store.save_state(&state, 102).unwrap());
    assert!(!store.save_state(&state, 103).unwrap());

    // Cold and Warm resource benchmarks stay strictly segregated by `(scope, profile, warmth)`!
    store
        .record_resource_sample(&ResourceSampleInput {
            ts: 200,
            batch_id: 1,
            slot_id: 0,
            profile: RunProfile::Full,
            warmth: SlotWarmth::Cold,
            scope: None,
            passed: true,
            duration_secs: 1100,
            peak_pgid_rss_mb: 13_500,
            effective_peak_ram_mb: 14_800,
            peak_load1: 13.5,
            peak_cpu_psi_pct: 18.0,
            allocated_cores: 10,
        })
        .unwrap();
    store
        .record_resource_sample(&ResourceSampleInput {
            ts: 1400,
            batch_id: 2,
            slot_id: 0,
            profile: RunProfile::Full,
            warmth: SlotWarmth::Warm,
            scope: None,
            passed: true,
            duration_secs: 420,
            peak_pgid_rss_mb: 6_800,
            effective_peak_ram_mb: 7_900,
            peak_load1: 7.2,
            peak_cpu_psi_pct: 6.0,
            allocated_cores: 6,
        })
        .unwrap();
    // Lightweight scoped run MUST NOT pollute global `Full/Warm` calibration (F7).
    store
        .record_resource_sample(&ResourceSampleInput {
            ts: 1450,
            batch_id: 3,
            slot_id: 1,
            profile: RunProfile::Full,
            warmth: SlotWarmth::Warm,
            scope: Some("docs_fast".into()),
            passed: true,
            duration_secs: 12,
            peak_pgid_rss_mb: 220,
            effective_peak_ram_mb: 280,
            peak_load1: 1.0,
            peak_cpu_psi_pct: 0.5,
            allocated_cores: 2,
        })
        .unwrap();

    let cal = store.load_resource_calibrations().unwrap();
    assert_eq!(cal.len(), 3);
    let cold = cal
        .iter()
        .find(|c| c.scope.is_none() && c.warmth == SlotWarmth::Cold)
        .unwrap();
    let warm = cal
        .iter()
        .find(|c| c.scope.is_none() && c.warmth == SlotWarmth::Warm)
        .unwrap();
    let scoped = cal
        .iter()
        .find(|c| c.scope.as_deref() == Some("docs_fast"))
        .unwrap();
    assert_eq!(cold.p95_ram_mb, 14_800);
    assert_eq!(warm.p95_ram_mb, 7_900);
    assert_eq!(warm.median_duration_secs, 420);
    assert_eq!(scoped.p95_ram_mb, 280);

    // Flaky audit & quarantine lifecycle: observed (1st flake) -> quarantined (2nd flake) -> hit -> auto-graduated!
    let f_cfg = FlakyConfig {
        enabled: true,
        quarantine_threshold: 2,
        window_hours: 24,
        quarantine_ttl_hours: 72,
        auto_resolve_passes: 2,
        ..FlakyConfig::default()
    };
    let f_ctx = FlakeBatchContext {
        batch_id: 7,
        slot_id: 0,
        profile: RunProfile::Full,
        commit_sha: "abc123".into(),
        branches: vec!["feature/foo".into()],
        warmth: SlotWarmth::Warm,
        host_load1: 14.2,
        log_path: Some("/tmp/batch-7-try-0.log".into()),
    };
    let t_name = "page_lifecycle_races::two_panes_undo".to_string();

    let q1 = store
        .record_proven_flakes(
            1000,
            &f_cfg,
            &f_ctx,
            std::slice::from_ref(&t_name),
            Some("Headless UI"),
        )
        .unwrap();
    assert!(q1.is_empty(), "1st flake stays in observed state");
    assert_eq!(
        store.get_flaky_test(&t_name).unwrap().unwrap().status,
        "observed"
    );

    let q2 = store
        .record_proven_flakes(
            1200,
            &f_cfg,
            &f_ctx,
            std::slice::from_ref(&t_name),
            Some("Headless UI"),
        )
        .unwrap();
    assert_eq!(q2.len(), 1, "2nd flake transitions test to quarantined");
    assert_eq!(
        store.expire_and_list_active_quarantined(1205).unwrap(),
        vec![t_name.clone()]
    );

    // Defanged quarantine hit saves a 20m retry and increments saved_retries!
    store
        .record_quarantine_hits_and_clean_pass(1300, &f_cfg, &f_ctx, std::slice::from_ref(&t_name))
        .unwrap();
    assert_eq!(store.flaky_summary(1305).unwrap().saved_retries, 1);

    // Two consecutive clean Full batches auto-graduate the healed test out of quarantine!
    store
        .record_quarantine_hits_and_clean_pass(1400, &f_cfg, &f_ctx, &[])
        .unwrap();
    assert_eq!(store.flaky_summary(1405).unwrap().quarantined_count, 1);
    store
        .record_quarantine_hits_and_clean_pass(1500, &f_cfg, &f_ctx, &[])
        .unwrap();
    assert_eq!(store.flaky_summary(1505).unwrap().quarantined_count, 0);
    assert_eq!(
        store.get_flaky_test(&t_name).unwrap().unwrap().status,
        "resolved"
    );

    // Cross-batch `main-flake` lifecycle:
    // Batch #38 (`feat/upload`) -> count=1 (no alert yet).
    // Retry on same branch (`feat/upload`) -> still 1 disjoint batch (no false alert!).
    // Unrelated Batch #40 (`feat/csv`) -> count=2 disjoint batches -> triggers main-flake alert + opt-in quarantine!
    // Fix landing touching `persistence_history` -> resolves main-flake & lifts quarantine!
    let mut mf_cfg = f_cfg.clone();
    mf_cfg.main_flake_enabled = true;
    mf_cfg.main_flake_batch_threshold = 2;
    mf_cfg.main_flake_auto_quarantine = true;
    mf_cfg.main_flake_quarantine_ttl_hours = 6;
    let mf_tid = "persistence_history::concurrency::nodes_starting_together_seed_once".to_string();

    let ctx_a = FlakeBatchContext {
        batch_id: 38,
        branches: vec!["feature/asset-upload-routes".into()],
        ..f_ctx.clone()
    };
    let (active1, alert1) = store
        .record_untouched_failures_and_detect_main_flakes(
            2000,
            &mf_cfg,
            &ctx_a,
            &[(mf_tid.clone(), Some("DatabaseLocked".into()))],
        )
        .unwrap();
    assert!(active1.is_empty());
    assert!(alert1.is_empty());

    // Retry of the SAME branch must NOT count as a 2nd unrelated batch:
    let (active_dup, alert_dup) = store
        .record_untouched_failures_and_detect_main_flakes(
            2050,
            &mf_cfg,
            &ctx_a,
            &[(mf_tid.clone(), Some("DatabaseLocked".into()))],
        )
        .unwrap();
    assert!(active_dup.is_empty());
    assert!(alert_dup.is_empty());

    // Disjoint 2nd batch triggers `main-flake` + temporary quarantine:
    let ctx_b = FlakeBatchContext {
        batch_id: 40,
        branches: vec!["feature/database-csv-import-server".into()],
        ..f_ctx.clone()
    };
    let (active2, alert2) = store
        .record_untouched_failures_and_detect_main_flakes(
            2100,
            &mf_cfg,
            &ctx_b,
            &[(mf_tid.clone(), Some("DatabaseLocked".into()))],
        )
        .unwrap();
    assert!(active2.contains(&mf_tid));
    assert_eq!(alert2.len(), 1);
    assert_eq!(alert2[0].distinct_batches, 2);
    assert_eq!(alert2[0].batch_ids, vec![38, 40]);
    assert_eq!(alert2[0].status, "quarantined");
    store.mark_main_flake_notified(&mf_tid, 2).unwrap();
    assert!(
        store
            .expire_and_list_active_quarantined(2105)
            .unwrap()
            .contains(&mf_tid)
    );

    // Landing a fix touching `persistence_history` lifts the main-flake quarantine automatically:
    let fix_diff = BTreeSet::from(["crates/server/tests/persistence_history/support.rs".into()]);
    let resolved = store
        .resolve_main_flakes_touched_by_diff(
            2200,
            &fix_diff,
            &["fix/sqlite-concurrent-writes".into()],
        )
        .unwrap();
    assert_eq!(resolved.len(), 1);
    assert!(resolved[0].1, "was_quarantined must be reported as true");
    assert!(store.list_active_main_flakes().unwrap().is_empty());
    assert!(
        !store
            .expire_and_list_active_quarantined(2205)
            .unwrap()
            .contains(&mf_tid)
    );
}

#[test]
fn daemon_boot_recovery_clears_interrupted_landing_and_assembling_while_preserving_policy_holds() {
    let tmp = tempfile::TempDir::new().unwrap();
    let db_path = tmp.path().join("boot.db");
    let store = SqliteStore::open(&db_path).unwrap();

    let mut dirty = QueueState {
        main_sha: Some(CommitSha("m0".into())),
        next_batch_id: 5,
        ..QueueState::default()
    };
    dirty.assembling.insert(
        0,
        locktender_core::AssemblingBatch {
            id: 3,
            slot: 0,
            prs: vec![11, 12],
            candidate_shas: BTreeMap::new(),
            scope: None,
            is_emergency: false,
            is_bisect_shard: true,
            is_post_drift_verify: false,
            speculative_parent: None,
            assembled_at: 100,
        },
    );
    dirty.landing_batches.insert(4, vec![13]);
    dirty.landing_started_at.insert(4, 105);
    dirty.policy_held_lands.insert(
        5,
        locktender_core::PolicyHeldLand {
            batch_id: 5,
            expected_base: CommitSha("m0".into()),
            new_tip: CommitSha("tip-5".into()),
            merged_prs: vec![14],
            merged_shas: BTreeMap::from([(14, CommitSha("sha-14".into()))]),
            held_since: 110,
        },
    );
    store.save_state(&dirty, 120).unwrap();

    // Re-open (exercising idempotent `PRAGMA user_version` migration) and boot-restore:
    let reopened = SqliteStore::open(&db_path).unwrap();
    let booted = reopened.load_for_daemon_boot(|_| false).unwrap();
    assert!(booted.assembling.is_empty());
    assert!(booted.active_batches.is_empty());
    assert!(
        booted.landing_batches.is_empty(),
        "interrupted landing_batches must be cleared on daemon boot so PR #13 never wedges"
    );
    assert_eq!(booted.bisect_queue.len(), 1);
    assert_eq!(booted.bisect_queue[0], vec![11, 12]);
    assert!(
        booted.policy_held_lands.contains_key(&5),
        "intentional pre_land policy holds must survive daemon restart"
    );
}
