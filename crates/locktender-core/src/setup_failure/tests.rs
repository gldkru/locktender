use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::OUTAGE_BENCH_MAX_SECS;
use crate::event::{Effect, Event};
use crate::reducer::step;
use crate::state::{InfraOutage, ParkedPr, PolicyHeldLand, QueueState};
use crate::test_support::{Harness, assembled_ev, assembled_ids, mk_pr, single_slot_cfg, sync_ev};
use crate::types::{CandidatePr, CommitSha, PrNumber, Priority, QueueConfig, UnixSecs};

#[test]
fn batch_assembly_failed_caps_retries_and_isolates_broken_pr_without_starving_clean_prs() {
    let cfg = QueueConfig {
        batch_slots: vec![0],
        fast_slot: None,
        batch_wait_secs: 0,
        ..QueueConfig::default()
    };
    let mut state = QueueState::default();
    let bad = mk_pr(41, Priority::P2, 1, 10);
    let good = mk_pr(42, Priority::P2, 1, 11);

    // 1st + 2nd combined assembly failures split [41, 42] into solo shards so 41 gets isolated:
    let eff1 = step(
        &mut state,
        Event::SyncCandidates {
            now: 20,
            main_sha: "m0".into(),
            open_candidates: vec![bad.clone(), good.clone()],
        },
        &cfg,
    );
    let bid1 = match &eff1[0] {
        Effect::AssembleBatch { batch_id, .. } => *batch_id,
        other => panic!("expected AssembleBatch, got {other:?}"),
    };
    let _ = step(
        &mut state,
        Event::BatchAssemblyFailed {
            now: 21,
            slot: 0,
            batch_id: bid1,
            is_permanent: true,
        },
        &cfg,
    );
    let eff2 = step(
        &mut state,
        Event::SyncCandidates {
            now: 25,
            main_sha: "m0".into(),
            open_candidates: vec![bad.clone(), good.clone()],
        },
        &cfg,
    );
    let bid2 = match &eff2[0] {
        Effect::AssembleBatch { batch_id, .. } => *batch_id,
        other => panic!("expected AssembleBatch, got {other:?}"),
    };
    let _ = step(
        &mut state,
        Event::BatchAssemblyFailed {
            now: 26,
            slot: 0,
            batch_id: bid2,
            is_permanent: true,
        },
        &cfg,
    );
    assert_eq!(state.bisect_queue.len(), 2);

    // Next ticks run solo shard [41] -> failures 3, 4, and 5 hit the 5-strike cap and reject PR #41!
    let mut rejected_41 = false;
    for tick_idx in 0..3u64 {
        let t = 30 + tick_idx * 5;
        let eff = step(
            &mut state,
            Event::SyncCandidates {
                now: t,
                main_sha: "m0".into(),
                open_candidates: vec![bad.clone(), good.clone()],
            },
            &cfg,
        );
        let (bid, cands) = match &eff[0] {
            Effect::AssembleBatch {
                batch_id,
                candidates,
                ..
            } => (*batch_id, candidates.clone()),
            other => panic!("expected solo AssembleBatch for #41, got {other:?}"),
        };
        assert_eq!(cands.len(), 1);
        assert_eq!(cands[0].number, 41);

        let fail_effs = step(
            &mut state,
            Event::BatchAssemblyFailed {
                now: t + 1,
                slot: 0,
                batch_id: bid,
                is_permanent: true,
            },
            &cfg,
        );
        if fail_effs
            .iter()
            .any(|e| matches!(e, Effect::RejectPr { pr: 41, .. }))
        {
            rejected_41 = true;
        }
    }
    assert!(
        rejected_41,
        "5th consecutive permanent assembly failure must reject broken PR #41"
    );
    assert!(!state.candidates.contains_key(&41));

    // Clean PR #42 can now assemble and proceed cleanly!
    let eff4 = step(
        &mut state,
        Event::SyncCandidates {
            now: 55,
            main_sha: "m0".into(),
            open_candidates: vec![bad, good],
        },
        &cfg,
    );
    assert!(eff4.iter().any(|e| matches!(
        e,
        Effect::AssembleBatch { candidates, .. } if candidates.len() == 1 && candidates[0].number == 42
    )));

    // Also verify: 6 transient `BatchAssemblyFailed(is_permanent = false)` errors (e.g. `index.lock`
    // or disk full) NEVER reject clean PRs, AND a failing multi-PR `bisect_shard` splits cleanly!
    // (Both PRs failing independently is an infra outage: rounds wait out its shared backoff.)
    let mut state_t = QueueState::default();
    let p_a = mk_pr(61, Priority::P2, 1, 10);
    let p_b = mk_pr(62, Priority::P2, 1, 11);
    let mut t = 60;
    for round in 0..6u64 {
        let bid = loop {
            t += 40;
            assert!(t < 5_000, "transient round {round} never re-assembled");
            let effs = step(
                &mut state_t,
                Event::SyncCandidates {
                    now: t,
                    main_sha: "m0".into(),
                    open_candidates: vec![p_a.clone(), p_b.clone()],
                },
                &cfg,
            );
            if let Some(Effect::AssembleBatch { batch_id, .. }) = effs.first() {
                break *batch_id;
            }
        };
        let fail = step(
            &mut state_t,
            Event::BatchAssemblyFailed {
                now: t + 1,
                slot: 0,
                batch_id: bid,
                is_permanent: false,
            },
            &cfg,
        );
        assert!(
            !fail.iter().any(|e| matches!(e, Effect::RejectPr { .. })),
            "transient assembly outage must NEVER reject clean PRs"
        );
    }
    assert!(state_t.candidates.contains_key(&61) && state_t.candidates.contains_key(&62));

    // Multi-PR bisect shard hitting permanent assembly errors MUST split into solo shards (never loop!).
    let mut state_t = QueueState::default();
    state_t.bisect_queue.push_front(vec![61, 62]);
    for round in 0..2u64 {
        let t = 500 + round * 40;
        let effs = step(
            &mut state_t,
            Event::SyncCandidates {
                now: t,
                main_sha: "m0".into(),
                open_candidates: vec![p_a.clone(), p_b.clone()],
            },
            &cfg,
        );
        let bid = match &effs[0] {
            Effect::AssembleBatch { batch_id, .. } => *batch_id,
            other => panic!("expected bisect shard assembly, got {other:?}"),
        };
        let _ = step(
            &mut state_t,
            Event::BatchAssemblyFailed {
                now: t + 1,
                slot: 0,
                batch_id: bid,
                is_permanent: true,
            },
            &cfg,
        );
    }
    assert_eq!(
        state_t.bisect_queue,
        VecDeque::from([vec![61], vec![62]]),
        "failing multi-PR bisect shard must split into solo shards instead of looping forever"
    );
}

#[test]
fn transient_assembly_failures_split_and_park_bad_pr_while_siblings_land() {
    // `git merge-base` exit 1 with empty stderr on PR #70 is misclassified as transient forever.
    let mut h = Harness::new(
        single_slot_cfg(6),
        vec![
            mk_pr(70, Priority::P2, 1, 10),
            mk_pr(71, Priority::P2, 1, 11),
        ],
    );
    let fail_bad = |prs: &[PrNumber]| prs.contains(&70).then_some(false);
    let accept = |_: &[PrNumber]| None;
    let mut ticks = 0usize;
    while h.assembly_failures < 50 {
        ticks += 1;
        assert!(ticks < 5_000, "transient failures stopped being retried");
        h.tick(60, &fail_bad, &accept);
        if ticks == 6 {
            assert!(
                h.landed.contains(&71),
                "clean sibling #71 must land promptly"
            );
        }
    }
    assert!(h.landed.contains(&71));
    assert!(
        h.rejected().is_empty(),
        "transient failures must never reject: {:?}",
        h.rejected()
    );
    assert!(h.state.candidates.contains_key(&70));
    assert!(
        h.state.is_parked(70, h.now),
        "#70 must be parked after its latest failure"
    );
    let park = &h.state.parked_prs[&70];
    assert!(
        park.until - h.now <= 30 * 60,
        "park window must be capped at 30min"
    );
    assert!(
        park.parks >= 5,
        "park window must grow on repeated failures"
    );

    // While #70 is parked, a fresh PR of the same scope is NOT blocked by any scope backoff.
    h.open.insert(72, mk_pr(72, Priority::P2, 1, h.now));
    h.tick(1, &fail_bad, &accept);
    assert!(h.landed.contains(&72), "parked PR must not stall its scope");
    assert!(h.state.is_parked(70, h.now));

    // A new `head_sha` unparks immediately; the fixed PR lands.
    let mut fixed = h.open[&70].clone();
    fixed.head_sha = "sha-70-fixed".into();
    h.open.insert(70, fixed);
    let fail_old_sha = |_: &[PrNumber]| None;
    h.tick(1, &fail_old_sha, &accept);
    assert!(h.landed.contains(&70));
}

#[test]
fn slot_start_failures_caused_by_one_pr_split_and_park_it_while_siblings_land() {
    let mut h = Harness::new(
        single_slot_cfg(6),
        vec![
            mk_pr(75, Priority::P2, 1, 10),
            mk_pr(76, Priority::P2, 1, 11),
        ],
    );
    h.start_fail.insert(75);
    for _ in 0..300 {
        h.tick(60, &|_| None, &|_| None);
    }
    assert!(
        h.landed.contains(&76),
        "sibling must not be stalled by #75's start failures"
    );
    assert!(h.rejected().is_empty(), "start failures must never reject");
    assert!(h.state.candidates.contains_key(&75));
    assert!(h.state.parked_prs.contains_key(&75));
    let starts_of_75 = h
        .log
        .iter()
        .filter(|e| matches!(e, Effect::AssembleBatch { candidates, .. } if candidates.iter().any(|c| c.number == 75)))
        .count();
    // 5h of 60s ticks: parks grow to 30min, so #75 is retried O(10) times, not every tick.
    assert!(starts_of_75 < 30, "#75 retried {starts_of_75} times in 5h");
}

#[test]
fn transient_failures_of_multi_pr_bisect_shard_split_and_never_requeue_unboundedly() {
    let mut h = Harness::new(
        single_slot_cfg(6),
        vec![
            mk_pr(61, Priority::P2, 1, 10),
            mk_pr(62, Priority::P2, 1, 11),
            mk_pr(63, Priority::P2, 1, 12),
        ],
    );
    h.state.main_sha = Some("m0".into());
    for p in h.open.values() {
        h.state.candidates.insert(p.number, p.clone());
    }
    h.state.bisect_queue.push_back(vec![61, 62, 63]);
    let always_fail = |_: &[PrNumber]| Some(false);
    let accept = |_: &[PrNumber]| None;
    h.tick(45, &always_fail, &accept);
    assert_eq!(h.state.bisect_queue, VecDeque::from([vec![61, 62, 63]]));
    h.tick(45, &always_fail, &accept);
    assert_eq!(
        h.state.bisect_queue,
        VecDeque::from([vec![61], vec![62], vec![63]]),
        "multi-PR shard must split into solo shards after 2 transient failures"
    );
    for _ in 0..400 {
        h.tick(45, &always_fail, &accept);
    }
    assert!(h.rejected().is_empty());
    let attempts = h
        .log
        .iter()
        .filter(|e| matches!(e, Effect::AssembleBatch { .. }))
        .count();
    // Every candidate failing independently is indistinguishable from an infra outage: ~5h of 45s
    // ticks under ONE shared backoff capped at 5min, not one attempt per tick.
    assert!(
        attempts < 100,
        "unchanged PRs re-assembled {attempts} times in 5h"
    );
    assert!(h.state.infra_outage.is_some());
    assert!(
        h.state
            .parked_prs
            .keys()
            .filter(|p| h.state.is_parked(**p, h.now))
            .all(|p| h
                .state
                .infra_outage
                .as_ref()
                .is_some_and(|o| o.benched.contains(p))),
        "an infra outage only benches probes until recovery, never parks: {:?}",
        h.state.parked_prs
    );
}

#[test]
fn infra_outage_shares_one_capped_backoff_parks_nobody_and_lands_all_right_after_recovery() {
    let prs: Vec<CandidatePr> = (110..=115).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
    let mut h = Harness::new(single_slot_cfg(2), prs);
    let outage = std::cell::Cell::new(true);
    // Half the attempts die in `locktender-git` (fetch/disk), the rest at runner start (SSH/Docker).
    let fail = |prs: &[PrNumber]| (outage.get() && prs[0].is_multiple_of(2)).then_some(false);
    h.start_outage = true;
    // Failing probes are only benched until recovery (so others get probed), never parked.
    let only_benched = |h: &Harness| {
        h.state
            .parked_prs
            .keys()
            .filter(|p| h.state.is_parked(**p, h.now))
            .all(|p| {
                h.state
                    .infra_outage
                    .as_ref()
                    .is_some_and(|o| o.benched.contains(p))
            })
    };
    for tick in 0..120 {
        h.tick(30, &fail, &|_| None);
        // (The first few failures, before the outage is recognised, may park briefly.)
        if tick >= 20 {
            assert!(
                only_benched(&h),
                "outage must not park PRs: {:?}",
                h.state.parked_prs
            );
        }
        if let Some(o) = &h.state.infra_outage {
            assert!(
                o.until.saturating_sub(h.now) <= 300,
                "shared backoff must cap at 5min"
            );
        }
    }
    assert!(h.landed.is_empty() && h.rejected().is_empty());
    assert!(
        h.state.infra_outage.is_some(),
        "1h of failures across all PRs is an outage"
    );
    assert_eq!(h.audits("infra_outage_declared"), 1);
    let attempts = h
        .log
        .iter()
        .filter(|e| matches!(e, Effect::AssembleBatch { .. }))
        .count();
    assert!(
        attempts < 30,
        "{attempts} setup attempts in 1h: backoff must be shared"
    );

    // Infra recovers: the first probe after the (<=5min) shared backoff starts a run, which lifts
    // everything at once; all PRs land right away instead of sitting out individual parks.
    outage.set(false);
    h.start_outage = false;
    for _ in 0..12 {
        h.tick(30, &fail, &|_| None);
    }
    assert_eq!(h.landed, (110..=115).collect::<BTreeSet<_>>());
    assert!(h.state.infra_outage.is_none() && h.state.recent_setup_failures.is_empty());
    assert!(
        h.state
            .parked_prs
            .keys()
            .all(|p| !h.state.is_parked(*p, h.now))
    );
    assert_eq!(h.audits("infra_outage_cleared"), 1);
}

#[test]
fn infra_outage_recovery_still_parks_the_one_pr_that_keeps_failing_while_others_land() {
    let prs: Vec<CandidatePr> = (120..=123).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
    let mut h = Harness::new(single_slot_cfg(4), prs);
    let outage = std::cell::Cell::new(true);
    let fail = |prs: &[PrNumber]| (outage.get() || prs.contains(&120)).then_some(false);
    for _ in 0..60 {
        h.tick(30, &fail, &|_| None);
    }
    assert!(h.state.infra_outage.is_some() && h.rejected().is_empty());

    outage.set(false);
    for _ in 0..40 {
        h.tick(30, &fail, &|_| None);
    }
    assert_eq!(h.landed, BTreeSet::from([121, 122, 123]));
    assert!(
        h.state.infra_outage.is_none(),
        "#120 alone must not keep the outage alive"
    );
    assert!(
        h.state.is_parked(120, h.now),
        "#120 keeps failing alone: parked as before"
    );
    assert!(h.rejected().is_empty());
}

#[test]
fn second_infra_outage_with_the_same_prs_is_detected_after_recovery() {
    let prs: Vec<CandidatePr> = (130..=133).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
    let mut h = Harness::new(single_slot_cfg(4), prs);
    let fail = |_: &[PrNumber]| Some(false);
    for _ in 0..60 {
        h.tick(30, &fail, &|_| None);
    }
    assert_eq!(h.audits("infra_outage_declared"), 1);
    // Another lane's push lands: infra is healthy again; then setup breaks once more.
    h.land_elsewhere("m-other-lane", &fail, &|_| None);
    assert_eq!(h.audits("infra_outage_cleared"), 1);
    assert!(h.state.infra_outage.is_none());
    for _ in 0..60 {
        h.tick(30, &fail, &|_| None);
    }
    assert_eq!(
        h.audits("infra_outage_declared"),
        2,
        "the second outage over the same PRs must be recognised"
    );
    let attempts_after = h
        .log
        .iter()
        .rev()
        .take_while(|e| !matches!(e, Effect::Audit { kind, .. } if kind == "infra_outage_declared"))
        .filter(|e| matches!(e, Effect::AssembleBatch { .. }))
        .count();
    assert!(
        attempts_after < 20,
        "{attempts_after} attempts: backoff must be shared again"
    );
    assert!(
        h.state
            .parked_prs
            .keys()
            .filter(|p| h.state.is_parked(**p, h.now))
            .all(|p| {
                h.state
                    .infra_outage
                    .as_ref()
                    .is_some_and(|o| o.benched.contains(p))
            }),
        "an outage only benches probes, never parks: {:?}",
        h.state.parked_prs
    );
}

#[test]
fn outage_is_detected_after_a_lone_transient_failure_was_followed_by_health() {
    let prs: Vec<CandidatePr> = (140..=142).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
    let mut h = Harness::new(single_slot_cfg(1), prs);
    let fail = |_: &[PrNumber]| Some(false);
    // One transient failure of #140, then infra is seen healthy (no outage was active).
    h.tick(30, &fail, &|_| None);
    assert_eq!(h.assembly_failures, 1);
    h.land_elsewhere("m-other-lane", &fail, &|_| None);
    assert!(h.state.infra_outage.is_none() && h.landed.is_empty());
    // Now setup really breaks for everyone: {140}, {141}, {142} are disjoint evidence.
    for _ in 0..60 {
        h.tick(30, &fail, &|_| None);
    }
    assert_eq!(
        h.audits("infra_outage_declared"),
        1,
        "{:?}",
        h.state.parked_prs
    );
}

#[test]
fn outage_bench_never_starves_p0_behind_a_policy_hold_or_main_flake_hold() {
    // Persisted by an older build: every failed probe benched without a deadline while #2 sits
    // in a `pre_land` policy hold and #5 waits behind a `main-flake` cooldown. Neither can be
    // scheduled, so the bench must start a new round (the P0 first) once the shared backoff ends.
    let cfg = single_slot_cfg(4);
    let p0 = mk_pr(1, Priority::P0, 1, 10);
    let open: Vec<CandidatePr> = std::iter::once(p0)
        .chain([2, 3, 4, 5].map(|n| mk_pr(n, Priority::P2, 1, n)))
        .collect();
    let mut state = QueueState {
        main_sha: Some("m0".into()),
        next_batch_id: 10,
        main_flake_hold_until: Some(50_000),
        ..QueueState::default()
    };
    for c in &open {
        state.candidates.insert(c.number, c.clone());
        state.first_seen_at.insert(c.number, c.enqueued_at);
    }
    state.policy_held_lands.insert(
        7,
        PolicyHeldLand {
            batch_id: 7,
            expected_base: "m0".into(),
            new_tip: "tip-7".into(),
            merged_prs: vec![2],
            merged_shas: BTreeMap::from([(2, "sha-2".into())]),
            held_since: 100,
        },
    );
    for pr in [1, 3, 4] {
        state.parked_prs.insert(
            pr,
            ParkedPr {
                head_sha: CommitSha(format!("sha-{pr}")),
                until: UnixSecs::MAX,
                parks: 0,
                solo_shard: false,
            },
        );
    }
    state.infra_outage = Some(InfraOutage {
        since: 100,
        until: 400,
        strikes: 3,
        lanes: BTreeSet::from(["lane:global".to_owned()]),
        prs: BTreeSet::from([1, 3, 4]),
        benched: BTreeSet::from([1, 3, 4]),
    });

    assert!(assembled_ids(&step(&mut state, sync_ev(300, "m0", &open), &cfg)).is_empty());
    let effs = step(&mut state, sync_ev(400, "m0", &open), &cfg);
    assert_eq!(
        assembled_ids(&effs)
            .into_iter()
            .map(|(_, _, prs)| prs)
            .collect::<Vec<_>>(),
        vec![vec![1]],
        "benched P0 must probe again once nothing else is schedulable: {effs:?}"
    );
    assert!(
        state
            .parked_prs
            .values()
            .all(|p| p.until <= 400 + OUTAGE_BENCH_MAX_SECS),
        "benches must be finite: {:?}",
        state.parked_prs
    );
}

#[test]
fn unparked_p0_suspect_keeps_emergency_scheduling_instead_of_a_bisect_shard() {
    let cfg = single_slot_cfg(4);
    let p2 = mk_pr(1, Priority::P2, 1, 10);
    let p0 = mk_pr(2, Priority::P0, 1, 10);
    let mut state = QueueState::default();
    let effs = step(
        &mut state,
        sync_ev(20, "m0", std::slice::from_ref(&p2)),
        &cfg,
    );
    let (bid, slot, _) = assembled_ids(&effs)[0].clone();
    let _ = step(&mut state, assembled_ev(21, bid, slot, "m0", vec![1]), &cfg);
    // The P0 suspect's solo park has just ended at the same head.
    state.parked_prs.insert(
        2,
        ParkedPr {
            head_sha: p0.head_sha.clone(),
            until: 30,
            parks: 1,
            solo_shard: true,
        },
    );
    let effs = step(&mut state, sync_ev(30, "m0", &[p2, p0]), &cfg);
    assert!(state.bisect_queue.is_empty(), "{:?}", state.bisect_queue);
    assert!(
        effs.iter().any(|e| matches!(e, Effect::AssembleBatch { candidates, .. } if candidates.iter().any(|c| c.number == 2))),
        "the P0 must preempt the running batch: {effs:?}"
    );
}

#[test]
fn parked_suspect_returns_as_a_solo_shard_instead_of_rejoining_a_batch() {
    // #70 breaks assembly ("transient") whenever it is included. Fresh PRs keep arriving.
    let mut h = Harness::new(
        single_slot_cfg(4),
        vec![
            mk_pr(70, Priority::P2, 1, 10),
            mk_pr(71, Priority::P2, 1, 11),
        ],
    );
    let fail_bad = |prs: &[PrNumber]| prs.contains(&70).then_some(false);
    let mut first_park_at_log = None;
    for next in 100..300 {
        h.open.insert(next, mk_pr(next, Priority::P2, 1, h.now));
        h.tick(30, &fail_bad, &|_| None);
        if first_park_at_log.is_none() && h.state.parked_prs.contains_key(&70) {
            first_park_at_log = Some(h.log.len());
        }
    }
    let start = first_park_at_log.expect("#70 must be parked");
    let retries: Vec<Vec<PrNumber>> = h.log[start..]
        .iter()
        .filter_map(|e| match e {
            Effect::AssembleBatch { candidates, .. }
                if candidates.iter().any(|c| c.number == 70) =>
            {
                Some(candidates.iter().map(|c| c.number).collect())
            }
            _ => None,
        })
        .collect();
    assert!(
        retries.len() >= 2,
        "#70 must be retried after its parks: {retries:?}"
    );
    assert!(
        retries.iter().all(|prs| prs == &vec![70]),
        "an unparked suspect must retry solo, never rejoin a batch: {retries:?}"
    );
    assert!(h.rejected().is_empty());
    assert!(h.landed.contains(&71));
}
