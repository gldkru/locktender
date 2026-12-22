use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::drift::MainDriftInput;
use crate::event::{Effect, Event};
use crate::reducer::step;
use crate::state::QueueState;
use crate::test_support::{assembled_ev, finished_ev, mk_pr, sync_ev};
use crate::types::{
    BatchId, CandidatePr, CommitSha, PrNumber, Priority, QueueConfig, RunProfile, SlotId, UnixSecs,
};

#[test]
fn p0_preempts_when_all_slots_are_saturated_and_preserves_waiting_age() {
    let cfg = QueueConfig {
        max_batch_size: 2,
        batch_slots: vec![0],
        fast_slot: None,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 100,
            main_sha: "m0".into(),
            open_candidates: vec![
                mk_pr(1, Priority::P2, 2, 100),
                mk_pr(2, Priority::P2, 2, 100),
            ],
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
            tip_sha: "t1".into(),
            included_prs: vec![1, 2],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    let eff = step(
        &mut state,
        Event::SyncCandidates {
            now: 400,
            main_sha: "m0".into(),
            open_candidates: vec![
                mk_pr(1, Priority::P2, 2, 999),
                mk_pr(2, Priority::P2, 2, 999),
                mk_pr(99, Priority::P0, 1, 400),
            ],
        },
        &cfg,
    );
    assert!(eff.iter().any(|e| matches!(
        e,
        Effect::CancelSlotRun {
            slot: 0,
            batch_id: 1
        }
    )));
    assert!(eff.iter().any(|e| matches!(
        e,
        Effect::AssembleBatch { slot: 0, candidates, .. } if candidates[0].number == 99
    )));
    assert_eq!(state.candidates[&1].enqueued_at, 100);
}

#[test]
fn speculative_depth_3_chains_across_elastic_slots_and_cascades_cancel_on_root_fail() {
    let mut cfg = QueueConfig {
        max_batch_size: 1,
        max_flaky_retries: 0,
        batch_slots: vec![0, 1, 2],
        fast_slot: None,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();

    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 100,
            main_sha: "m0".into(),
            open_candidates: vec![
                mk_pr(1, Priority::P2, 2, 100),
                mk_pr(2, Priority::P2, 2, 101),
                mk_pr(3, Priority::P2, 2, 102),
            ],
        },
        &cfg,
    );
    let eff1 = step(
        &mut state,
        Event::BatchAssembled {
            now: 101,
            batch_id: 1,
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
    assert!(eff1.iter().any(|e| matches!(
        e,
        Effect::AssembleBatch { slot: 1, base_sha, .. } if base_sha.as_str() == "t1"
    )));

    let eff2 = step(
        &mut state,
        Event::BatchAssembled {
            now: 102,
            batch_id: 2,
            slot: 1,
            base_sha: "t1".into(),
            tip_sha: "t2".into(),
            included_prs: vec![2],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    assert!(eff2.iter().any(|e| matches!(
        e,
        Effect::AssembleBatch { slot: 2, base_sha, .. } if base_sha.as_str() == "t2"
    )));

    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 103,
            batch_id: 3,
            slot: 2,
            base_sha: "t2".into(),
            tip_sha: "t3".into(),
            included_prs: vec![3],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    assert_eq!(state.active_batches[&1].speculative_parent, Some(1));
    assert_eq!(state.active_batches[&2].speculative_parent, Some(2));

    cfg.batch_slots = vec![0];
    let fail_eff = step(
        &mut state,
        Event::SlotFinished {
            now: 200,
            slot: 0,
            batch_id: 1,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "broken".into(),
        },
        &cfg,
    );
    assert!(fail_eff.iter().any(|e| matches!(
        e,
        Effect::CancelSlotRun {
            slot: 1,
            batch_id: 2
        }
    )));
    assert!(fail_eff.iter().any(|e| matches!(
        e,
        Effect::CancelSlotRun {
            slot: 2,
            batch_id: 3
        }
    )));
}

#[test]
fn disjoint_scopes_run_on_independent_roots_and_isolate_failures_across_modules() {
    let cfg = QueueConfig {
        max_batch_size: 2,
        batch_wait_secs: 0,
        max_flaky_retries: 0,
        batch_slots: vec![0, 1, 2],
        fast_slot: None,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();

    let mut web1 = mk_pr(1, Priority::P2, 2, 10);
    web1.scope = Some("web".into());
    let mut web2 = mk_pr(2, Priority::P2, 2, 11);
    web2.scope = Some("web".into());
    let mut go1 = mk_pr(3, Priority::P2, 2, 12);
    go1.scope = Some("go_api".into());
    let mut py1 = mk_pr(4, Priority::P2, 2, 13);
    py1.scope = Some("py_worker".into());

    // All 3 disjoint scopes schedule concurrently as independent `main_sha = m0` roots (`speculative_parent == None`)!
    let sync_eff = step(
        &mut state,
        Event::SyncCandidates {
            now: 20,
            main_sha: "m0".into(),
            open_candidates: vec![web1, web2, go1, py1],
        },
        &cfg,
    );
    assert_eq!(sync_eff.len(), 3);
    for s in [0, 1, 2] {
        assert_eq!(state.assembling[&s].speculative_parent, None);
    }
    assert_eq!(state.assembling[&0].scope.as_deref(), Some("web"));
    assert_eq!(state.assembling[&0].prs, vec![1, 2]);
    assert_eq!(state.assembling[&1].scope.as_deref(), Some("go_api"));
    assert_eq!(state.assembling[&1].prs, vec![3]);
    assert_eq!(state.assembling[&2].scope.as_deref(), Some("py_worker"));
    assert_eq!(state.assembling[&2].prs, vec![4]);

    for (slot, bid, tip, prs) in [
        (0, 1, "tip-web", vec![1, 2]),
        (1, 2, "tip-go", vec![3]),
        (2, 3, "tip-py", vec![4]),
    ] {
        let start_eff = step(
            &mut state,
            Event::BatchAssembled {
                now: 21,
                batch_id: bid,
                slot,
                base_sha: "m0".into(),
                tip_sha: tip.into(),
                included_prs: prs,
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        assert!(
            start_eff
                .iter()
                .any(|e| matches!(e, Effect::StartSlotRun { slot: s, .. } if *s == slot))
        );
    }

    // `web` fails on slot-0 and enters bisection: `go_api` (slot-1) and `py_worker` (slot-2) suffer ZERO cancellations!
    let web_fail = step(
        &mut state,
        Event::SlotFinished {
            now: 50,
            slot: 0,
            batch_id: 1,
            passed: false,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "test result: FAILED".into(),
        },
        &cfg,
    );
    assert!(
        !web_fail
            .iter()
            .any(|e| matches!(e, Effect::CancelSlotRun { .. })),
        "failing `web` batch must never cancel independent `go_api` or `py_worker` slots"
    );
    assert!(state.active_batches.contains_key(&1));
    assert!(state.active_batches.contains_key(&2));
}

#[test]
fn p0_honors_remote_policy_backoff_instead_of_spinning_and_preempting() {
    // A permanent repo-wide Policy refusal hits every push carrying P0 #1 (lane:global) while
    // `web` PRs keep landing. Runs take 120s.
    let cfg = QueueConfig {
        max_batch_size: 2,
        batch_slots: vec![0, 1],
        fast_slot: None,
        batch_wait_secs: 0,
        ..QueueConfig::default()
    };
    let mut open: BTreeMap<PrNumber, CandidatePr> = BTreeMap::new();
    open.insert(1, mk_pr(1, Priority::P0, 1, 10));
    for n in 10..30 {
        let mut c = mk_pr(n, Priority::P2, 1, n);
        c.scope = Some("web".into());
        open.insert(n, c);
    }
    let refusal = "To https://example.com/org/repo.git\n ! [remote rejected] main -> main (protected branch hook declined)";
    let mut state = QueueState::default();
    let mut main = CommitSha::from("m0");
    let mut running: BTreeMap<SlotId, (BatchId, UnixSecs)> = BTreeMap::new();
    let mut p0_land_attempts = 0usize;
    let mut preempted_web = 0usize;
    let mut landed: BTreeSet<PrNumber> = BTreeSet::new();
    let mut now = 100u64;
    while now < 100 + 3_600 {
        now += 10;
        let mut queue: VecDeque<Event> = VecDeque::new();
        queue.push_back(sync_ev(
            now,
            &main.0,
            &open.values().cloned().collect::<Vec<_>>(),
        ));
        let done: Vec<(SlotId, BatchId)> = running
            .iter()
            .filter(|(_, (_, started))| now >= started + 120)
            .map(|(&s, &(b, _))| (s, b))
            .collect();
        for (slot, bid) in done {
            running.remove(&slot);
            queue.push_back(finished_ev(now, slot, bid, true));
        }
        while let Some(ev) = queue.pop_front() {
            for eff in step(&mut state, ev, &cfg) {
                match eff {
                    Effect::AssembleBatch {
                        batch_id,
                        slot,
                        base_sha,
                        candidates,
                        max_prs,
                        ..
                    } => queue.push_back(assembled_ev(
                        now,
                        batch_id,
                        slot,
                        &base_sha.0,
                        candidates.iter().take(max_prs).map(|c| c.number).collect(),
                    )),
                    Effect::StartSlotRun { slot, batch_id, .. } => {
                        running.insert(slot, (batch_id, now));
                    }
                    Effect::CancelSlotRun { slot, batch_id } => {
                        if running.get(&slot).is_some_and(|(b, _)| *b == batch_id) {
                            running.remove(&slot);
                            preempted_web += 1;
                        }
                    }
                    Effect::LandBatch {
                        batch_id,
                        new_tip,
                        merged_prs,
                        ..
                    } => {
                        if merged_prs.contains(&1) {
                            p0_land_attempts += 1;
                            queue.push_back(Event::BatchLandRejectedByRemote {
                                now,
                                batch_id,
                                detail: refusal.into(),
                            });
                        } else {
                            main = new_tip.clone();
                            for pr in &merged_prs {
                                open.remove(pr);
                                landed.insert(*pr);
                            }
                            queue.push_back(Event::BatchLanded {
                                now,
                                batch_id,
                                new_main_sha: new_tip,
                                merged_prs,
                            });
                        }
                    }
                    Effect::InspectMainDrift {
                        slot,
                        batch_id,
                        new_main,
                        elapsed_ratio_pct,
                        ..
                    } => queue.push_back(Event::MainDriftInspected {
                        now,
                        slot,
                        batch_id,
                        new_main,
                        input: MainDriftInput {
                            has_git_conflict: false,
                            conflicting_prs: vec![],
                            paths_overlap: false,
                            touched_global_trigger: false,
                            main_only_touched_fast_paths: false,
                            elapsed_ratio_pct,
                        },
                    }),
                    Effect::RestitchAndLand {
                        batch_id,
                        new_base,
                        candidates,
                    } => {
                        let merged: Vec<PrNumber> = candidates.iter().map(|c| c.number).collect();
                        if merged.contains(&1) {
                            p0_land_attempts += 1;
                            queue.push_back(Event::BatchLandRejectedByRemote {
                                now,
                                batch_id,
                                detail: refusal.into(),
                            });
                        } else {
                            let tip = CommitSha(format!("restitch-{batch_id}-on-{}", new_base.0));
                            main = tip.clone();
                            for pr in &merged {
                                open.remove(pr);
                                landed.insert(*pr);
                            }
                            queue.push_back(Event::BatchLanded {
                                now,
                                batch_id,
                                new_main_sha: tip,
                                merged_prs: merged,
                            });
                        }
                    }
                    Effect::RejectPr { pr, .. } => panic!("Policy refusal rejected #{pr}"),
                    Effect::SettleNoopPrs { .. }
                    | Effect::FinalizeLandedPr { .. }
                    | Effect::Audit { .. } => {}
                }
            }
        }
    }
    // 60s -> 180s -> 600s ladder: ~7 refused pushes in 1h, not one per 120s CI cycle (~27).
    assert!(
        p0_land_attempts <= 8,
        "P0 pushed {p0_land_attempts} times in 1h"
    );
    assert!(
        preempted_web <= p0_land_attempts,
        "{preempted_web} healthy web batches preempted for {p0_land_attempts} doomed P0 pushes"
    );
    assert_eq!(
        landed,
        (10..30).collect::<BTreeSet<_>>(),
        "web lane must keep landing"
    );
}
