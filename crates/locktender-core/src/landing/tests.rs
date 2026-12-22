use crate::event::{Effect, Event};
use crate::reducer::step;
use crate::state::QueueState;
use crate::test_support::mk_pr;
use crate::types::{CandidatePr, MergeStrategy, Priority, QueueConfig, RunProfile, UnixSecs};

fn linear_landing(state: &mut QueueState, cfg: &QueueConfig) {
    state.candidates.insert(1, mk_pr(1, Priority::P2, 1, 0));
    let _ = step(
        state,
        Event::LinearLandPrepared {
            batch_id: 7,
            new_tip: "tip".into(),
            strategy: MergeStrategy::Squash,
            prs: vec![1],
        },
        cfg,
    );
}

fn sync(
    state: &mut QueueState,
    now: UnixSecs,
    open: Vec<CandidatePr>,
    cfg: &QueueConfig,
) -> Vec<Effect> {
    step(
        state,
        Event::SyncCandidates {
            now,
            main_sha: "tip".into(),
            open_candidates: open,
        },
        cfg,
    )
}

fn finalizes(effects: &[Effect]) -> bool {
    effects
        .iter()
        .any(|e| matches!(e, Effect::FinalizeLandedPr { pr: 1, .. }))
}

#[test]
fn failed_close_of_a_squashed_pr_is_retried_with_backoff_until_confirmed() {
    let cfg = QueueConfig::default();
    let mut state = QueueState::default();
    linear_landing(&mut state, &cfg);
    let landed = step(
        &mut state,
        Event::BatchLanded {
            now: 100,
            batch_id: 7,
            new_main_sha: "tip".into(),
            merged_prs: vec![1],
        },
        &cfg,
    );
    assert!(finalizes(&landed));
    let _ = step(
        &mut state,
        Event::PrFinalizeFailed {
            now: 100,
            pr: 1,
            landed_tip: "tip".into(),
        },
        &cfg,
    );
    // The label is already gone, so the PR is no longer listed; its close must survive that.
    assert!(!finalizes(&sync(&mut state, 101, vec![], &cfg)));
    assert!(finalizes(&sync(&mut state, 130, vec![], &cfg)));
    let _ = step(
        &mut state,
        Event::PrFinalized {
            pr: 1,
            landed_tip: "tip".into(),
        },
        &cfg,
    );
    assert!(!finalizes(&sync(&mut state, 5_000, vec![], &cfg)));
}

#[test]
fn lost_push_result_is_resolved_before_the_pr_can_be_queued_again() {
    let cfg = QueueConfig::default();
    let mut state = QueueState::default();
    linear_landing(&mut state, &cfg);
    let mut not_landed = state.clone();

    let resolved = step(
        &mut state,
        Event::LinearLandResolved {
            new_tip: "tip".into(),
            landed: true,
        },
        &cfg,
    );
    assert!(finalizes(&resolved));
    let _ = sync(&mut state, 200, vec![mk_pr(1, Priority::P2, 1, 0)], &cfg);
    assert!(
        !state.candidates.contains_key(&1),
        "a landed PR must not run again"
    );

    let mut newer = mk_pr(1, Priority::P2, 1, 0);
    newer.head_sha = "newer".into();
    assert!(!finalizes(&sync(&mut state, 210, vec![newer], &cfg)));
    assert!(
        state.candidates.contains_key(&1),
        "new work stays open and queued"
    );

    let dropped = step(
        &mut not_landed,
        Event::LinearLandResolved {
            new_tip: "tip".into(),
            landed: false,
        },
        &cfg,
    );
    assert!(!finalizes(&dropped));
    assert!(not_landed.pending_finalizations.is_empty());
    assert!(not_landed.candidates.contains_key(&1));
}

#[test]
fn restitch_conflict_rejects_only_the_head_that_was_restitched() {
    let cfg = QueueConfig::default();
    let mut state = QueueState::default();
    state.candidates.insert(1, mk_pr(1, Priority::P2, 1, 0));
    state.candidates.insert(2, mk_pr(2, Priority::P2, 1, 0));
    let effects = step(
        &mut state,
        Event::RestitchConflicted {
            now: 50,
            conflicts: vec![
                (1, "sha-1".into(), vec!["a.rs".into()]),
                (2, "sha-stale".into(), vec!["a.rs".into()]),
            ],
        },
        &cfg,
    );
    assert!(matches!(
        effects.as_slice(),
        [Effect::RejectPr { pr: 1, .. }]
    ));
    assert_eq!(state.settled_prs.get(&1), Some(&"sha-1".into()));
    assert!(state.candidates.contains_key(&2));
}

#[test]
fn speculative_child_waits_for_parent_in_landing_and_policy_hold_and_cancels_on_non_ff() {
    let cfg = QueueConfig {
        max_batch_size: 1,
        batch_slots: vec![0, 1],
        fast_slot: None,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let prs = vec![mk_pr(1, Priority::P2, 2, 10), mk_pr(2, Priority::P2, 2, 11)];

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
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "tip-1".into(),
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
            now: 22,
            batch_id: 2,
            slot: 1,
            base_sha: "tip-1".into(),
            tip_sha: "tip-2".into(),
            included_prs: vec![2],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    // Parent finishes FIRST and enters `landing_batches` (and then `policy_held_lands`)!
    let parent_fin = step(
        &mut state,
        Event::SlotFinished {
            now: 100,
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
    assert!(matches!(
        &parent_fin[0],
        Effect::LandBatch { batch_id: 1, .. }
    ));
    assert!(state.landing_batches.contains_key(&1));

    let _ = step(
        &mut state,
        Event::BatchHeldByPolicy {
            now: 101,
            batch_id: 1,
            expected_base: "m0".into(),
            new_tip: "tip-1".into(),
            merged_prs: vec![1],
        },
        &cfg,
    );
    assert!(state.policy_held_lands.contains_key(&1));

    // Now speculative child finishes while parent is held at `pre_land`:
    // MUST wait for parent — MUST NEVER `RestitchAndLand` onto `m0` without parent's PR #1!
    let child_fin = step(
        &mut state,
        Event::SlotFinished {
            now: 105,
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
    assert!(
        child_fin.is_empty(),
        "speculative child must wait while parent is in landing_batches / policy_held_lands, got {child_fin:?}"
    );
    assert!(state.active_batches[&1].completed_waiting_for_parent);

    // Policy hold releases, then parent push fails NonFastForward because external `m_ext` landed:
    // both parent AND speculative child must cancel/reschedule cleanly onto `m_ext`!
    let rel = step(
        &mut state,
        Event::PolicyHoldReleased {
            now: 110,
            batch_id: 1,
        },
        &cfg,
    );
    assert!(matches!(&rel[0], Effect::LandBatch { batch_id: 1, .. }));

    let nff = step(
        &mut state,
        Event::BatchLandFailedNonFastForward {
            now: 111,
            batch_id: 1,
            observed_main_sha: "m_ext".into(),
            prs: vec![1],
        },
        &cfg,
    );
    assert!(!state.active_batches.contains_key(&1));
    assert!(nff.iter().any(|e| matches!(
        e,
        Effect::AssembleBatch { base_sha, candidates, .. }
            if base_sha.as_str() == "m_ext" && candidates[0].number == 1
    )));
}
