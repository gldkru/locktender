use super::{MainDriftDecision, MainDriftInput, classify_main_drift};
use crate::event::{Effect, Event};
use crate::reducer::step;
use crate::state::QueueState;
use crate::test_support::mk_pr;
use crate::types::{MainUpdatePolicy, Priority, QueueConfig, RunProfile};

#[test]
fn smart_main_update_preserves_ci_on_disjoint_changes_and_aborts_on_conflict() {
    let conflict = MainDriftInput {
        has_git_conflict: true,
        conflicting_prs: vec![(42, vec!["src/lib.rs".into()])],
        touched_global_trigger: false,
        paths_overlap: true,
        main_only_touched_fast_paths: false,
        elapsed_ratio_pct: 80,
    };
    assert_eq!(
        classify_main_drift(&conflict, MainUpdatePolicy::Smart),
        MainDriftDecision::CancelAndEjectConflicting {
            eject: vec![(42, vec!["src/lib.rs".into()])]
        }
    );

    let disjoint_docs = MainDriftInput {
        has_git_conflict: false,
        conflicting_prs: vec![],
        touched_global_trigger: false,
        paths_overlap: false,
        main_only_touched_fast_paths: true,
        elapsed_ratio_pct: 60,
    };
    assert_eq!(
        classify_main_drift(&disjoint_docs, MainUpdatePolicy::Smart),
        MainDriftDecision::ContinueAndLand
    );
}

#[test]
fn completed_speculative_child_restitches_immediately_when_parent_drifted_onto_docs() {
    let cfg = QueueConfig {
        max_batch_size: 2,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let prs = (1..=4).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 10,
            main_sha: "m0".into(),
            open_candidates: prs,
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
            tip_sha: "t_a".into(),
            included_prs: vec![1, 2],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 12,
            batch_id: 2,
            slot: 1,
            base_sha: "t_a".into(),
            tip_sha: "t_b".into(),
            included_prs: vec![3, 4],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    // Speculative child finishes early and waits for parent.
    let _ = step(
        &mut state,
        Event::SlotFinished {
            now: 50,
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

    // Suppose parent restitched onto a docs update and landed at `t_a_rebased != t_a`!
    let eff = step(
        &mut state,
        Event::BatchLanded {
            now: 60,
            batch_id: 1,
            new_main_sha: "t_a_rebased".into(),
            merged_prs: vec![1, 2],
        },
        &cfg,
    );
    assert!(eff.iter().any(|e| matches!(
        e,
        Effect::InspectMainDrift {
            slot: 1,
            batch_id: 2,
            ..
        }
    )));

    // Drift inspection reports only fast-track docs changed -> child restitches and lands with 0 extra CI runs!
    let eff = step(
        &mut state,
        Event::MainDriftInspected {
            now: 61,
            slot: 1,
            batch_id: 2,
            new_main: "t_a_rebased".into(),
            input: MainDriftInput {
                has_git_conflict: false,
                conflicting_prs: vec![],
                touched_global_trigger: false,
                paths_overlap: false,
                main_only_touched_fast_paths: true,
                elapsed_ratio_pct: 100,
            },
        },
        &cfg,
    );
    assert!(
        eff.iter()
            .any(|e| matches!(e, Effect::RestitchAndLand { batch_id: 2, .. }))
    );
}

#[test]
fn second_drift_during_post_drift_fast_verify_reruns_fast_verify_instead_of_unverified_land() {
    let cfg = QueueConfig {
        max_batch_size: 2,
        batch_slots: vec![0],
        fast_slot: None,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let pr1 = mk_pr(1, Priority::P2, 2, 10);

    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 10,
            main_sha: "m0".into(),
            open_candidates: vec![pr1.clone()],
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
            tip_sha: "tip-m0".into(),
            included_prs: vec![1],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    // Drift #1 (`m0 -> m1`, disjoint code): schedules `FastVerify` after full run finishes.
    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 20,
            main_sha: "m1".into(),
            open_candidates: vec![pr1.clone()],
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::MainDriftInspected {
            now: 21,
            slot: 0,
            batch_id: 1,
            new_main: "m1".into(),
            input: MainDriftInput {
                has_git_conflict: false,
                conflicting_prs: vec![],
                touched_global_trigger: false,
                paths_overlap: false,
                main_only_touched_fast_paths: false,
                elapsed_ratio_pct: 50,
            },
        },
        &cfg,
    );
    let fv1 = step(
        &mut state,
        Event::SlotFinished {
            now: 50,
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
    assert!(fv1.iter().any(|e| matches!(
        e,
        Effect::AssembleBatch { batch_id: 2, base_sha, profile: RunProfile::Fast, .. }
            if base_sha.as_str() == "m1"
    )));
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 51,
            batch_id: 2,
            slot: 0,
            base_sha: "m1".into(),
            tip_sha: "tip-m1".into(),
            included_prs: vec![1],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Fast,
        },
        &cfg,
    );

    // Drift #2 (`m1 -> m2`, disjoint code) arrives WHILE post-drift `FastVerify` #2 is running!
    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 55,
            main_sha: "m2".into(),
            open_candidates: vec![pr1],
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::MainDriftInspected {
            now: 56,
            slot: 0,
            batch_id: 2,
            new_main: "m2".into(),
            input: MainDriftInput {
                has_git_conflict: false,
                conflicting_prs: vec![],
                touched_global_trigger: false,
                paths_overlap: false,
                main_only_touched_fast_paths: false,
                elapsed_ratio_pct: 50,
            },
        },
        &cfg,
    );

    // When `FastVerify` #2 finishes on `m1`, it MUST launch `FastVerify` #3 onto `m2`, NOT `RestitchAndLand`!
    let fv2_done = step(
        &mut state,
        Event::SlotFinished {
            now: 60,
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
    assert!(
        !fv2_done
            .iter()
            .any(|e| matches!(e, Effect::RestitchAndLand { .. } | Effect::LandBatch { .. })),
        "2nd code drift during FastVerify must never land without verifying on m2: {fv2_done:?}"
    );
    assert!(fv2_done.iter().any(|e| matches!(
        e,
        Effect::AssembleBatch { batch_id: 3, base_sha, profile: RunProfile::Fast, .. }
            if base_sha.as_str() == "m2"
    )));
}
