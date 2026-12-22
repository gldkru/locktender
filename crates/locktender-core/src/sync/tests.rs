use std::collections::BTreeMap;

use crate::drift::MainDriftInput;
use crate::event::{Effect, Event};
use crate::reducer::step;
use crate::state::{AssemblingBatch, QueueState, RejectionReason};
use crate::test_support::{
    assembled_ev, assembled_ids, finished_ev, mk_pr, single_slot_cfg, sync_ev,
};
use crate::types::{CommitSha, Priority, QueueConfig, RunProfile};

#[test]
fn failed_pr_rejection_retries_until_confirmed_and_remote_policy_rejection_backs_off() {
    let cfg = QueueConfig {
        batch_slots: vec![0],
        fast_slot: None,
        batch_wait_secs: 0,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let pr50 = mk_pr(50, Priority::P1, 1, 10);

    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 20,
            main_sha: "m0".into(),
            open_candidates: vec![pr50.clone()],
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
            tip_sha: "tip-50".into(),
            included_prs: vec![],
            noop_prs: vec![],
            rejected_conflicts: vec![(50, vec!["src/lib.rs".into()])],
            profile: RunProfile::Full,
        },
        &cfg,
    );

    // Simulate transient GitHub 502 on `reject_pr`:
    let _ = step(
        &mut state,
        Event::PrRejectionFailed {
            pr: 50,
            head_sha: pr50.head_sha.clone(),
            reason: RejectionReason::MergeConflict {
                conflicting_files: vec!["src/lib.rs".into()],
            },
        },
        &cfg,
    );
    assert!(state.pending_rejections.contains_key(&50));

    // Next sync tick sees PR #50 still open at same SHA -> retries RejectPr WITHOUT running CI!
    let retry_effs = step(
        &mut state,
        Event::SyncCandidates {
            now: 30,
            main_sha: "m0".into(),
            open_candidates: vec![pr50.clone()],
        },
        &cfg,
    );
    assert!(
        retry_effs
            .iter()
            .any(|e| matches!(e, Effect::RejectPr { pr: 50, .. }))
    );
    assert!(
        !retry_effs
            .iter()
            .any(|e| matches!(e, Effect::AssembleBatch { .. }))
    );

    // Once confirmed, no further retries occur:
    let _ = step(
        &mut state,
        Event::PrRejectionConfirmed {
            pr: 50,
            head_sha: pr50.head_sha.clone(),
        },
        &cfg,
    );
    let quiet = step(
        &mut state,
        Event::SyncCandidates {
            now: 40,
            main_sha: "m0".into(),
            open_candidates: vec![pr50],
        },
        &cfg,
    );
    assert!(quiet.is_empty());

    // Now test `! [remote rejected]` push backoff:
    let pr51 = mk_pr(51, Priority::P1, 1, 50);
    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 50,
            main_sha: "m0".into(),
            open_candidates: vec![pr51.clone()],
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 51,
            batch_id: 2,
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "tip-51".into(),
            included_prs: vec![51],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::SlotFinished {
            now: 60,
            slot: 0,
            batch_id: 2,
            passed: true,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "ok".into(),
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::BatchLandRejectedByRemote {
            now: 61,
            batch_id: 2,
            detail: "remote: error: GH009: Secrets detected! This push failed.\n ! [remote rejected] main -> main (pre-receive hook declined)".into(),
        },
        &cfg,
    );
    assert_eq!(
        state.scope_land_backoff_until.get("lane:global"),
        Some(&121)
    );

    // During backoff (t=80 < 121), global PR #51 is backed off, BUT an unrelated FastTrack PR #52
    // proceeds immediately (backoff is per-scope, never global)!
    let pr52_fast = mk_pr(52, Priority::FastTrack, 1, 70);
    let cfg_with_fast = QueueConfig {
        fast_slot: Some(1),
        ..cfg.clone()
    };
    let during_backoff = step(
        &mut state,
        Event::SyncCandidates {
            now: 80,
            main_sha: "m0".into(),
            open_candidates: vec![pr51.clone(), pr52_fast],
        },
        &cfg_with_fast,
    );
    assert!(
        during_backoff.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { candidates, .. } if candidates.len() == 1 && candidates[0].number == 52
        )),
        "FastTrack must not be blocked by global scope remote-reject backoff"
    );
    assert!(
        !during_backoff.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { candidates, .. } if candidates.iter().any(|c| c.number == 51)
        )),
        "backed-off PR #51 must not spin during backoff"
    );
    // Another push lands meanwhile: evidence that the remote accepts pushes without #51. The
    // successful push also lifts the lane backoff, so PR #51 retries solo right away; a 2nd
    // content refusal on the same SHA (with that evidence) attributes & rejects PR #51 so it
    // never spins CI forever!
    let after_land = step(
        &mut state,
        Event::BatchLanded {
            now: 90,
            batch_id: 9_999,
            new_main_sha: "m1".into(),
            merged_prs: vec![],
        },
        &cfg,
    );
    let bid_retry = match after_land
        .iter()
        .find(|e| matches!(e, Effect::AssembleBatch { .. }))
    {
        Some(Effect::AssembleBatch {
            batch_id,
            candidates,
            ..
        }) if candidates.len() == 1 && candidates[0].number == 51 => *batch_id,
        other => panic!("expected solo retry AssembleBatch for #51, got {other:?}"),
    };
    let _ = step(
        &mut state,
        Event::BatchAssembled {
            now: 123,
            batch_id: bid_retry,
            slot: 0,
            base_sha: "m1".into(),
            tip_sha: "tip-51-r2".into(),
            included_prs: vec![51],
            noop_prs: vec![],
            rejected_conflicts: vec![],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::SlotFinished {
            now: 130,
            slot: 0,
            batch_id: bid_retry,
            passed: true,
            transient_infra_failure: false,
            main_flake_only: false,
            main_flake_hold_secs: 0,
            log_tail: "ok".into(),
        },
        &cfg,
    );
    let reject_effs = step(
        &mut state,
        Event::BatchLandRejectedByRemote {
            now: 131,
            batch_id: bid_retry,
            detail: "remote: error: GH009: Secrets detected! This push failed.\n ! [remote rejected] main -> main (pre-receive hook declined)".into(),
        },
        &cfg,
    );
    assert!(
        reject_effs
            .iter()
            .any(|e| matches!(e, Effect::RejectPr { pr: 51, .. })),
        "2nd remote policy refusal on solo PR #51 must attribute and reject PR #51"
    );

    // Repo-wide `protected branch hook declined` on solo PR #53 is Policy: any number of refusals
    // NEVER rejects it; the scope backs off 60s -> 180s -> 600s (capped) instead.
    let pr53 = mk_pr(53, Priority::P1, 1, 140);
    let mut t = 140u64;
    let mut deltas = Vec::new();
    for _ in 0..5 {
        let effs = step(
            &mut state,
            Event::SyncCandidates {
                now: t,
                main_sha: "m1".into(),
                open_candidates: vec![pr53.clone()],
            },
            &cfg,
        );
        let bid = match effs
            .iter()
            .find(|e| matches!(e, Effect::AssembleBatch { .. }))
        {
            Some(Effect::AssembleBatch { batch_id, .. }) => *batch_id,
            other => panic!("expected AssembleBatch for #53 at t={t}, got {other:?}"),
        };
        let _ = step(
            &mut state,
            Event::BatchAssembled {
                now: t + 1,
                batch_id: bid,
                slot: 0,
                base_sha: "m1".into(),
                tip_sha: format!("tip-53-{bid}").as_str().into(),
                included_prs: vec![53],
                noop_prs: vec![],
                rejected_conflicts: vec![],
                profile: RunProfile::Full,
            },
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::SlotFinished {
                now: t + 2,
                slot: 0,
                batch_id: bid,
                passed: true,
                transient_infra_failure: false,
                main_flake_only: false,
                main_flake_hold_secs: 0,
                log_tail: "ok".into(),
            },
            &cfg,
        );
        let refused = step(
            &mut state,
            Event::BatchLandRejectedByRemote {
                now: t + 3,
                batch_id: bid,
                detail: "To origin\n ! [remote rejected] main -> main (protected branch hook declined)\nerror: failed to push some refs".into(),
            },
            &cfg,
        );
        assert!(
            !refused.iter().any(|e| matches!(e, Effect::RejectPr { .. })),
            "Policy refusal must never reject a PR"
        );
        let until = state.scope_land_backoff_until["lane:global"];
        deltas.push(until - (t + 3));
        // Still backed off just before expiry:
        let held = step(
            &mut state,
            Event::SyncCandidates {
                now: until - 1,
                main_sha: "m1".into(),
                open_candidates: vec![pr53.clone()],
            },
            &cfg,
        );
        assert!(held.is_empty(), "backed-off scope must not spin: {held:?}");
        t = until;
    }
    assert_eq!(deltas, vec![60, 180, 600, 600, 600]);
    assert!(state.candidates.contains_key(&53));
    assert!(state.remote_reject_counts.is_empty() && state.bisect_queue.is_empty());

    // `main` advancing resets the Policy strike ladder.
    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: t,
            main_sha: "m2".into(),
            open_candidates: vec![pr53],
        },
        &cfg,
    );
    assert!(state.scope_land_backoff_strikes.is_empty());
}

#[test]
fn failed_reject_pr_retries_with_capped_exponential_backoff() {
    let cfg = single_slot_cfg(6);
    let mut state = QueueState::default();
    let pr = mk_pr(60, Priority::P2, 1, 10);
    let reason = RejectionReason::MergeConflict {
        conflicting_files: vec!["a.rs".into()],
    };
    let _ = step(
        &mut state,
        Event::SyncCandidates {
            now: 20,
            main_sha: "m0".into(),
            open_candidates: vec![pr.clone()],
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
            tip_sha: "tip".into(),
            included_prs: vec![],
            noop_prs: vec![],
            rejected_conflicts: vec![(60, vec!["a.rs".into()])],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::PrRejectionFailed {
            pr: 60,
            head_sha: pr.head_sha.clone(),
            reason: reason.clone(),
        },
        &cfg,
    );
    let mut emitted_at = Vec::new();
    for now in 30..=4_000u64 {
        let effs = step(
            &mut state,
            Event::SyncCandidates {
                now,
                main_sha: "m0".into(),
                open_candidates: vec![pr.clone()],
            },
            &cfg,
        );
        assert!(
            !effs
                .iter()
                .any(|e| matches!(e, Effect::AssembleBatch { .. }))
        );
        if effs
            .iter()
            .any(|e| matches!(e, Effect::RejectPr { pr: 60, .. }))
        {
            emitted_at.push(now);
            let _ = step(
                &mut state,
                Event::PrRejectionFailed {
                    pr: 60,
                    head_sha: pr.head_sha.clone(),
                    reason: reason.clone(),
                },
                &cfg,
            );
        }
    }
    let gaps: Vec<u64> = emitted_at.windows(2).map(|w| w[1] - w[0]).collect();
    assert_eq!(&gaps[..6], &[30, 60, 120, 240, 480, 600]);
    assert!(gaps[6..].iter().all(|&g| g == 600), "{gaps:?}");

    let _ = step(
        &mut state,
        Event::PrRejectionConfirmed {
            pr: 60,
            head_sha: pr.head_sha.clone(),
        },
        &cfg,
    );
    assert!(state.pending_rejection_retry.is_empty());
}

#[test]
fn late_reject_pr_callbacks_never_pin_a_rejection_onto_another_sha() {
    let cfg = single_slot_cfg(4);
    let old = mk_pr(40, Priority::P2, 1, 10);
    let mut state = QueueState::default();
    let _ = step(
        &mut state,
        sync_ev(20, "m0", std::slice::from_ref(&old)),
        &cfg,
    );
    let effs = step(
        &mut state,
        Event::BatchAssembled {
            now: 21,
            batch_id: 1,
            slot: 0,
            base_sha: "m0".into(),
            tip_sha: "tip".into(),
            included_prs: vec![],
            noop_prs: vec![],
            rejected_conflicts: vec![(40, vec!["a.rs".into()])],
            profile: RunProfile::Full,
        },
        &cfg,
    );
    assert!(effs.iter().any(
        |e| matches!(e, Effect::RejectPr { pr: 40, head_sha, .. } if *head_sha == old.head_sha)
    ));
    // The author pushes a fix, which is tested and lands before the forge callback for the
    // old rejection arrives.
    let mut fixed = old.clone();
    fixed.head_sha = "sha-40-fixed".into();
    let effs = step(
        &mut state,
        sync_ev(30, "m0", std::slice::from_ref(&fixed)),
        &cfg,
    );
    let (bid, slot, _) = assembled_ids(&effs)[0].clone();
    let _ = step(
        &mut state,
        assembled_ev(31, bid, slot, "m0", vec![40]),
        &cfg,
    );
    let _ = step(&mut state, finished_ev(32, slot, bid, true), &cfg);
    let _ = step(
        &mut state,
        Event::BatchLanded {
            now: 33,
            batch_id: bid,
            new_main_sha: "m1".into(),
            merged_prs: vec![40],
        },
        &cfg,
    );
    let _ = step(
        &mut state,
        Event::PrRejectionFailed {
            pr: 40,
            head_sha: old.head_sha.clone(),
            reason: RejectionReason::MergeConflict {
                conflicting_files: vec!["a.rs".into()],
            },
        },
        &cfg,
    );
    assert!(
        state.pending_rejections.is_empty(),
        "{:?}",
        state.pending_rejections
    );
    // The forge has not closed the merged PR yet: it must not be rejected at its merged SHA.
    let effs = step(
        &mut state,
        sync_ev(40, "m1", std::slice::from_ref(&fixed)),
        &cfg,
    );
    assert!(
        !effs.iter().any(|e| matches!(e, Effect::RejectPr { .. })),
        "{effs:?}"
    );
}

#[test]
fn watchdog_reaps_pre_upgrade_assembling_and_landing_entries_without_timestamps() {
    let cfg = QueueConfig {
        batch_slots: vec![0, 1],
        fast_slot: None,
        ..QueueConfig::default()
    };
    let pr1 = mk_pr(1, Priority::P2, 1, 10);
    let pr2 = mk_pr(2, Priority::P2, 1, 11);
    let mut state = QueueState {
        main_sha: Some("m0".into()),
        next_batch_id: 6,
        ..QueueState::default()
    };
    state.candidates.insert(1, pr1.clone());
    state.candidates.insert(2, pr2.clone());
    // Persisted by a pre-upgrade build: `assembled_at` defaulted to 0, no `landing_started_at`.
    state.assembling.insert(
        0,
        AssemblingBatch {
            id: 5,
            slot: 0,
            prs: vec![1],
            candidate_shas: BTreeMap::new(),
            scope: None,
            is_emergency: false,
            is_bisect_shard: false,
            is_post_drift_verify: false,
            speculative_parent: None,
            assembled_at: 0,
        },
    );
    state.landing_batches.insert(6, vec![2]);
    state
        .landing_batch_shas
        .insert(6, BTreeMap::from([(2, pr2.head_sha.clone())]));

    let sync = |state: &mut QueueState, now| {
        step(
            state,
            Event::SyncCandidates {
                now,
                main_sha: "m0".into(),
                open_candidates: vec![pr1.clone(), pr2.clone()],
            },
            &cfg,
        )
    };
    let first = sync(&mut state, 50_000);
    assert!(
        first.is_empty(),
        "first observation only stamps timestamps: {first:?}"
    );
    assert_eq!(state.assembling[&0].assembled_at, 50_000);
    assert_eq!(state.landing_started_at.get(&6), Some(&50_000));

    assert!(sync(&mut state, 50_599).is_empty());

    let _ = sync(&mut state, 50_600);
    assert!(state.landing_batches.is_empty() && state.landing_started_at.is_empty());
    assert!(state.assembling.is_empty());

    // The reaped assembly counts as one transient failure (short scope backoff), then both PRs re-run.
    let rescheduled = sync(&mut state, 50_606);
    assert!(
        rescheduled.iter().any(|e| matches!(
            e,
            Effect::AssembleBatch { candidates, .. }
                if candidates.iter().map(|c| c.number).collect::<Vec<_>>() == vec![1, 2]
        )),
        "{rescheduled:?}"
    );
}

#[test]
fn watchdog_reissues_a_lost_main_drift_inspection_of_a_completed_batch() {
    let cfg = single_slot_cfg(4);
    let pr = mk_pr(1, Priority::P2, 1, 10);
    let open = vec![pr];
    let mut state = QueueState::default();
    let effs = step(&mut state, sync_ev(20, "m0", &open), &cfg);
    let (bid, slot, _) = assembled_ids(&effs)[0].clone();
    let _ = step(&mut state, assembled_ev(21, bid, slot, "m0", vec![1]), &cfg);
    // `main` advances during the run; that inspection callback is lost (daemon restart)...
    let _ = step(&mut state, sync_ev(30, "m1", &open), &cfg);
    // ...the run passes and parks as completed with another inspection, also lost.
    let effs = step(&mut state, finished_ev(40, slot, bid, true), &cfg);
    assert!(
        effs.iter()
            .any(|e| matches!(e, Effect::InspectMainDrift { .. }))
    );
    assert!(step(&mut state, sync_ev(50, "m1", &open), &cfg).is_empty());
    assert!(step(&mut state, sync_ev(649, "m1", &open), &cfg).is_empty());
    let effs = step(&mut state, sync_ev(650, "m1", &open), &cfg);
    let reissued = effs.iter().find_map(|e| match e {
        Effect::InspectMainDrift {
            batch_id, new_main, ..
        } => Some((*batch_id, new_main.clone())),
        _ => None,
    });
    assert_eq!(reissued, Some((bid, CommitSha::from("m1"))), "{effs:?}");
    let effs = step(
        &mut state,
        Event::MainDriftInspected {
            now: 651,
            slot,
            batch_id: bid,
            new_main: "m1".into(),
            input: MainDriftInput {
                has_git_conflict: false,
                conflicting_prs: vec![],
                paths_overlap: false,
                touched_global_trigger: false,
                main_only_touched_fast_paths: true,
                elapsed_ratio_pct: 100,
            },
        },
        &cfg,
    );
    assert!(
        effs.iter()
            .any(|e| matches!(e, Effect::RestitchAndLand { batch_id, .. } if *batch_id == bid)),
        "{effs:?}"
    );
}

#[test]
fn speculative_child_of_a_landing_parent_whose_prs_closed_is_cancelled() {
    let cfg = QueueConfig {
        max_batch_size: 1,
        batch_slots: vec![0, 1],
        fast_slot: None,
        batch_wait_secs: 0,
        ..QueueConfig::default()
    };
    let p1 = mk_pr(1, Priority::P2, 1, 10);
    let p2 = mk_pr(2, Priority::P2, 1, 11);
    let mut state = QueueState::default();
    let effs = step(
        &mut state,
        sync_ev(20, "m0", std::slice::from_ref(&p1)),
        &cfg,
    );
    let (parent, pslot, _) = assembled_ids(&effs)[0].clone();
    let _ = step(
        &mut state,
        assembled_ev(21, parent, pslot, "m0", vec![1]),
        &cfg,
    );
    let effs = step(
        &mut state,
        sync_ev(22, "m0", &[p1.clone(), p2.clone()]),
        &cfg,
    );
    let (child, cslot, _) = assembled_ids(&effs)[0].clone();
    let _ = step(
        &mut state,
        assembled_ev(23, child, cslot, "tip-parent", vec![2]),
        &cfg,
    );
    assert_eq!(
        state.active_batches[&cslot].speculative_parent,
        Some(parent)
    );
    // Child passes first and waits; the parent passes and starts landing.
    let _ = step(&mut state, finished_ev(30, cslot, child, true), &cfg);
    assert!(state.active_batches[&cslot].completed_waiting_for_parent);
    let effs = step(&mut state, finished_ev(31, pslot, parent, true), &cfg);
    assert!(effs.iter().any(|e| matches!(e, Effect::LandBatch { .. })));
    // The parent's only PR is closed while landing; its land callback never arrives.
    let _ = step(
        &mut state,
        sync_ev(40, "m0", std::slice::from_ref(&p2)),
        &cfg,
    );
    let _ = step(
        &mut state,
        sync_ev(41, "m0", std::slice::from_ref(&p2)),
        &cfg,
    );
    assert!(
        state.active_batches.values().all(|b| b.id != child),
        "orphaned child must not hold its slot forever: {:?}",
        state.active_batches
    );
    assert!(
        state.prs_in_flight().contains(&2),
        "#2 must be re-tested on main"
    );
}
