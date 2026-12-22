use crate::event::{Effect, Event};
use crate::reducer::step;
use crate::state::QueueState;
use crate::test_support::mk_pr;
use crate::types::{Priority, QueueConfig, RunProfile};

#[test]
fn complement_deduction_skips_redundant_retry_on_sole_remaining_suspect() {
    let cfg = QueueConfig {
        max_batch_size: 2,
        max_flaky_retries: 1,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 10,
            main_sha: "m0".into(),
            open_candidates: vec![mk_pr(1, Priority::P2, 1, 10), mk_pr(2, Priority::P2, 1, 11)],
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 11,
            batch_id: 1,
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "t12".into(),
            included_prs: vec![1, 2],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    // Fail #1 (retry) + Fail #2 (bisect into [1] on slot 0 and [2] on slot 1, recording {1, 2} bug set).
    let _ = step(
        &mut state,
        Event::SlotFinished {
            now: 20,
            slot: 0,
            batch_id: 1,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "err".into(),
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::SlotFinished {
            now: 30,
            slot: 0,
            batch_id: 1,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "err".into(),
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 31,
            batch_id: 2,
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "t1".into(),
            included_prs: vec![1],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 31,
            batch_id: 3,
            slot: 1,
            base_sha: "m0".into(),
            tip_sha: "t2".into(),
            included_prs: vec![2],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    // PR #1 passes and lands -> narrows proven bug set {1, 2} down to sole suspect {2}!
    let _ = step(
        &mut state,
        Event::SlotFinished {
            now: 40,
            slot: 0,
            batch_id: 2,
            passed: true,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: String::new(),
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchLanded {
            now: 41,
            batch_id: 2,
            new_main_sha: "t1".into(),
            merged_prs: vec![1],
        },
        &cfg,
    );
    assert!(state.is_proven_sole_suspect(2));

    // Now PR #2 fails once on slot 1 -> rejected immediately with ZERO wasted retry!
    let eff = step(
        &mut state,
        Event::SlotFinished {
            now: 45,
            slot: 1,
            batch_id: 3,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "broken".into(),
        },
        &cfg,
    );
    assert!(
        eff.iter()
            .any(|e| matches!(e, Effect::RejectPr { pr: 2, .. }))
    );
}

#[test]
fn speculative_slot_1_stacks_on_slot_0_and_auto_lands_when_parent_lands() {
    let cfg = QueueConfig {
        max_batch_size: 2,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let prs = vec![
        mk_pr(1, Priority::P2, 2, 10),
        mk_pr(2, Priority::P2, 2, 11),
        mk_pr(3, Priority::P2, 2, 12),
        mk_pr(4, Priority::P2, 2, 13),
    ];

    let eff = step(
        &mut state,
        Event::SyncCandidates {
            now: 20,
            main_sha: "m0".into(),
            open_candidates: prs,
        },
        &cfg,
    );
    assert_eq!(eff.len(), 1);
    assert!(matches!(
        &eff[0],
        Effect::AssembleBatch { batch_id: 1, slot: 0, max_prs: 2, base_sha, .. } if base_sha.as_str() == "m0"
    ));

    let eff = step(
        &mut state,
        Event::BatchAssembled {
            now: 21,
            batch_id: 1,
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "tip-1".into(),
            included_prs: vec![1, 2],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    assert!(eff.iter().any(|e| matches!(
        e,
        Effect::StartSlotRun {
            slot: 0,
            batch_id: 1,
            ..
        }
    )));
    assert!(eff.iter().any(|e| matches!(
        e,
        Effect::AssembleBatch { batch_id: 2, slot: 1, base_sha, .. } if base_sha.as_str() == "tip-1"
    )));

    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 22,
            batch_id: 2,
            slot: 1,
            base_sha: "tip-1".into(),
            tip_sha: "tip-2".into(),
            included_prs: vec![3, 4],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    let eff = step(
        &mut state,
        Event::SlotFinished {
            now: 500,
            slot: 1,
            batch_id: 2,
            passed: true,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: String::new(),
        },
        &cfg,
    );
    assert!(eff.is_empty());

    let eff = step(
        &mut state,
        Event::SlotFinished {
            now: 505,
            slot: 0,
            batch_id: 1,
            passed: true,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: String::new(),
        },
        &cfg,
    );
    assert!(matches!(&eff[0], Effect::LandBatch { batch_id: 1, .. }));

    let eff = step(
        &mut state,
        Event::BatchLanded {
            now: 506,
            batch_id: 1,
            new_main_sha: "tip-1".into(),
            merged_prs: vec![1, 2],
        },
        &cfg,
    );
    assert!(eff.iter().any(|e| matches!(
        e,
        Effect::LandBatch { batch_id: 2, expected_base, new_tip, .. }
            if expected_base.as_str() == "tip-1" && new_tip.as_str() == "tip-2"
    )));
}

#[test]
fn flaky_retry_then_parallel_bisection_isolates_broken_pr() {
    let cfg = QueueConfig {
        max_batch_size: 4,
        max_flaky_retries: 1,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let prs = (1..=4).map(|n| mk_pr(n, Priority::P2, 2, n * 10)).collect();

    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 50,
            main_sha: "m0".into(),
            open_candidates: prs,
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 51,
            batch_id: 1,
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "tip-all".into(),
            included_prs: vec![1, 2, 3, 4],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    let eff = step(
        &mut state,
        Event::SlotFinished {
            now: 100,
            slot: 0,
            batch_id: 1,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "flake?".into(),
        },
        &cfg,
    );
    assert_eq!(
        eff,
        vec![Effect::StartSlotRun {
            slot: 0,
            batch_id: 1,
            base_sha: "m0".into(),
            commit_sha: "tip-all".into(),
            profile: RunProfile::Full,
            scope: None,
            attempt: 1,
        }]
    );

    let eff = step(
        &mut state,
        Event::SlotFinished {
            now: 150,
            slot: 0,
            batch_id: 1,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "real failure".into(),
        },
        &cfg,
    );
    assert_eq!(eff.len(), 2);
    assert!(matches!(
        &eff[0],
        Effect::AssembleBatch { slot: 0, candidates, .. }
            if candidates.iter().map(|c| c.number).collect::<Vec<_>>() == vec![1, 2]
    ));
    assert!(matches!(
        &eff[1],
        Effect::AssembleBatch { slot: 1, candidates, .. }
            if candidates.iter().map(|c| c.number).collect::<Vec<_>>() == vec![3, 4]
    ));
}

#[test]
fn re_enqueue_same_sha_and_infra_teardown_timeout_retry_cleanly() {
    let cfg = QueueConfig {
        max_batch_size: 2,
        batch_wait_secs: 0,
        max_flaky_retries: 0,
        batch_slots: vec![0],
        fast_slot: None,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let mut pr13 = mk_pr(13, Priority::P2, 4, 100);
    pr13.head_sha = "sha-domain".into();

    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 100,
            main_sha: "m0".into(),
            open_candidates: vec![pr13.clone()],
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 101,
            batch_id: 1,
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "tip-13".into(),
            included_prs: vec![13],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    // Adapter-classified `transient_infra_failure = true` grants 1 extra infra retry even when `max_flaky_retries == 0`!
    let teardown_log = "EX_TEMPFAIL (75): transient container teardown timeout";
    let retry_eff = step(
        &mut state,
        Event::SlotFinished {
            now: 200,
            slot: 0,
            batch_id: 1,
            passed: false,
            transient_infra_failure: true,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: teardown_log.into(),
        },
        &cfg,
    );
    assert!(retry_eff.iter().any(|e| matches!(
        e,
        Effect::StartSlotRun {
            batch_id: 1,
            attempt: 1,
            ..
        }
    )));

    // If a deterministic code error then fails on attempt 1, #13 is rejected at `t = 250`.
    let rej_eff = step(
        &mut state,
        Event::SlotFinished {
            now: 250,
            slot: 0,
            batch_id: 1,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "test result: FAILED. 1 failed".into(),
        },
        &cfg,
    );
    assert!(
        rej_eff
            .iter()
            .any(|e| matches!(e, Effect::RejectPr { pr: 13, .. }))
    );

    // Stale Forge poll at `t = 252` with old `enqueued_at = 100 <= 250` is still ignored:
    let stale_eff = step(
        &mut state,
        Event::SyncCandidates {
            now: 252,
            main_sha: "m0".into(),
            open_candidates: vec![pr13.clone()],
        },
        &cfg,
    );
    assert!(stale_eff.is_empty());
    assert!(!state.candidates.contains_key(&13));

    // Explicit operator/coordinator re-enqueue (`locktender enqueue --branch ...`) at `t = 260` on the SAME `head_sha` unsticks #13 immediately!
    let mut reenqueued = pr13;
    reenqueued.enqueued_at = 260;
    let wake_eff = step(
        &mut state,
        Event::SyncCandidates {
            now: 261,
            main_sha: "m0".into(),
            open_candidates: vec![reenqueued],
        },
        &cfg,
    );
    assert!(state.candidates.contains_key(&13));
    assert!(
        wake_eff
            .iter()
            .any(|e| matches!(e, Effect::AssembleBatch { slot: 0, .. }))
    );
}

#[test]
fn main_flake_skips_bisection_keeps_branches_queued_and_wakes_on_fix_arrival() {
    let cfg = QueueConfig {
        max_batch_size: 4,
        batch_wait_secs: 0,
        max_flaky_retries: 1,
        batch_slots: vec![0, 1],
        fast_slot: Some(2),
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let pr1 = mk_pr(1, Priority::P2, 3, 10);
    let pr2 = mk_pr(2, Priority::P2, 3, 11);

    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 20,
            main_sha: "m0".into(),
            open_candidates: vec![pr1.clone(), pr2.clone()],
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 21,
            batch_id: 1,
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "tip-1-2".into(),
            included_prs: vec![1, 2],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    // Known `main-flake` fails batch #1 (`[1, 2]`): must NOT bisect, must NOT reject #1 or #2,
    // and must hold non-emergency re-runs for `main_flake_hold_secs = 180`!
    let hold_eff = step(
        &mut state,
        Event::SlotFinished {
            now: 100,
            slot: 0,
            batch_id: 1,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: true,
            main_flake_hold_secs: 180,
            log_tail: "database is locked".into(),
        },
        &cfg,
    );
    assert!(
        hold_eff.is_empty(),
        "held main-flake batch must not reject, bisect, or hot-spin"
    );
    assert!(state.bisect_queue.is_empty());
    assert!(state.proven_bug_sets.is_empty());
    assert!(state.candidates.contains_key(&1));
    assert!(state.candidates.contains_key(&2));
    assert_eq!(state.main_flake_hold_until, Some(280));

    // As soon as a new fix PR (#3, P1) arrives at `t = 120` (well before `280`), the hold lifts
    // immediately so the fix + held branches assemble right away!
    let fix_pr = mk_pr(3, Priority::P1, 2, 120);
    let wake_eff = step(
        &mut state,
        Event::SyncCandidates {
            now: 120,
            main_sha: "m0".into(),
            open_candidates: vec![pr1, pr2, fix_pr],
        },
        &cfg,
    );
    assert_eq!(state.main_flake_hold_until, None);
    assert!(
        wake_eff
            .iter()
            .any(|e| matches!(e, Effect::AssembleBatch { slot: 0, .. }))
    );
}

#[test]
fn head_sha_mutation_during_assembling_and_failure_events_rollback_cleanly() {
    let cfg = QueueConfig {
        max_batch_size: 2,
        batch_slots: vec![0],
        fast_slot: None,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let mut pr1 = mk_pr(1, Priority::P2, 2, 10);

    let eff = step(
        &mut state,
        Event::SyncCandidates {
            now: 10,
            main_sha: "m0".into(),
            open_candidates: vec![pr1.clone()],
        },
        &cfg,
    );
    assert!(matches!(
        &eff[0],
        Effect::AssembleBatch {
            batch_id: 1,
            slot: 0,
            ..
        }
    ));

    // PR #1 pushes a new commit `sha-1-v2` BEFORE `BatchAssembled` for batch #1 arrives!
    pr1.head_sha = "sha-1-v2".into();
    let eff2 = step(
        &mut state,
        Event::SyncCandidates {
            now: 12,
            main_sha: "m0".into(),
            open_candidates: vec![pr1.clone()],
        },
        &cfg,
    );
    assert!(eff2.iter().any(|e| matches!(
        e,
        Effect::AssembleBatch { batch_id: 2, slot: 0, candidates, .. }
            if candidates[0].head_sha.as_str() == "sha-1-v2"
    )));

    // Stale `BatchAssembled` for batch #1 (`sha-1`) is ignored!
    let stale = step(
        &mut state,
        Event::BatchAssembled {
            now: 13,
            batch_id: 1,
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "stale-tip".into(),
            included_prs: vec![1],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    assert!(stale.is_empty());

    // Transient assembly error rolls back `assembling[0]` with short backoff, never rejecting clean PR #1:
    let _ = step(
        &mut state,
        Event::BatchAssemblyFailed {
            now: 14,
            slot: 0,
            batch_id: 2,
            is_permanent: false,
        },
        &cfg,
    );
    assert!(state.assembling.is_empty());
    let retry_eff = step(
        &mut state,
        Event::SyncCandidates {
            now: 50,
            main_sha: "m0".into(),
            open_candidates: vec![pr1],
        },
        &cfg,
    );
    assert!(matches!(
        &retry_eff[0],
        Effect::AssembleBatch {
            batch_id: 3,
            slot: 0,
            ..
        }
    ));
}

#[test]
fn fast_track_bisection_preserves_fast_profile_on_shards() {
    let cfg = QueueConfig {
        max_batch_size: 4,
        max_flaky_retries: 0,
        batch_slots: vec![0],
        fast_slot: Some(1),
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let prs = vec![
        mk_pr(10, Priority::FastTrack, 1, 10),
        mk_pr(11, Priority::FastTrack, 1, 11),
    ];

    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 20,
            main_sha: "m0".into(),
            open_candidates: prs,
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 21,
            batch_id: 1,
            slot: 1,
            base_sha: "m0".into(),
            tip_sha: "tip-ft".into(),
            included_prs: vec![10, 11],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Fast,
        },
        &cfg,
    );

    let bisect_eff = step(
        &mut state,
        Event::SlotFinished {
            now: 30,
            slot: 1,
            batch_id: 1,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "docs link check failed".into(),
        },
        &cfg,
    );
    assert_eq!(bisect_eff.len(), 2);
    assert!(
        bisect_eff.iter().all(|e| matches!(
            e,
            Effect::AssembleBatch {
                profile: RunProfile::Fast,
                ..
            }
        )),
        "FastTrack bisect shards must run RunProfile::Fast, got {bisect_eff:?}"
    );
}
