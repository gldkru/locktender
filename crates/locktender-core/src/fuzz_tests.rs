//! Generative 500-trace chaos fuzzer for the pure `locktender-core` state machine.
//!
//! Verifies both **Safety** and **Liveness** across randomized multi-agent interleavings:
//! - **Exact Tree Safety (`landed_tree == tested_tree`):** Tracks an explicit content-addressed
//!   commit graph (`BTreeMap<CommitSha, SimulatedTree>`) and asserts that every `LandBatch` and
//!   `RestitchAndLand` places onto `main` an exact code tree that passed CI (never landing an
//!   untested combination, missing speculative parent, unverified 2nd drift, or stale `head_sha`).
//! - **Poison Containment:** No deterministic broken or conflicting PR ever lands on `main`.
//! - **100% Clean-PR Liveness:** Under bounded chaos (out-of-order slot completions, mid-flight
//!   `head_sha` mutations during queueing/assembling/running/policy-hold, `P0` preemptions,
//!   disjoint `[scopes.*]`, `pre_land` `BatchHeldByPolicy` holds, external docs & code `main`
//!   drift, `NonFastForward` races, and transient `BatchAssemblyFailed` / `SlotStartFailed` /
//!   `BatchLandErrored` / Policy `BatchLandRejectedByRemote` / `PrRejectionFailed` /
//!   `main_flake_only` fault injection, `RestitchNeedsFastVerify` post-restitch verification,
//!   lost callbacks (dropped `AssembleBatch` / `LandBatch` / `RestitchAndLand` / `InspectMainDrift`
//!   effects recovered only by the watchdog), and clean PRs closed mid-flight), every clean PR
//!   eventually lands on `main` with its latest `head_sha` and the queue quiesces with zero stuck
//!   slots or holds.
//! - **Attribution:** every `RejectPr` targets a PR whose own content explains it (CI poison,
//!   merge conflict, push-protection secret, permanently unassemblable history). Infra/policy
//!   faults alone (every 4th seed is infra-only) never reject anything. A PR whose assembly fails
//!   "transiently" forever is parked, never rejected, and never stalls its siblings. A solo PR is
//!   only rejected for a content-looking remote refusal after another push landed since its first
//!   refusal; without that evidence it waits.
//! - **Infra bursts:** some seeds inject an infra outage window (every assembly/start fails
//!   transiently), sometimes a second one shortly after recovery, a `pre_land` policy freeze and a
//!   `main-flake` cooldown overlapping the outage, a repo-wide content-looking remote refusal
//!   window, and a repo-wide Policy refusal window. Burst-only seeds (every 4th, offset 2) must
//!   reject nothing, unpark everything once a run starts after the outage, hold no PR for setup
//!   failures longer than the bench deadline after the last outage, and land every PR within a
//!   bounded time after the faults end. A `P0` pushes into a Policy refusal window at most once per
//!   backoff step.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::{
    BatchId, CandidatePr, CommitSha, Effect, Event, MainDriftInput, MainUpdatePolicy, PrNumber,
    Priority, QueueConfig, QueueState, RemoteRejectKind, RunProfile, SlotId,
    classify_remote_rejection, step,
};

/// Repo-wide refusals that must be classified as `RemoteRejectKind::Policy`.
const POLICY_REFUSALS: &[&str] = &[
    "To origin\n ! [remote rejected] main -> main (protected branch hook declined)\nerror: failed to push some refs",
    " ! [remote rejected] main -> main (pre-receive hook declined)",
    "remote: error: GH006: Protected branch update failed for refs/heads/main.\nremote: error: Required status check \"ci\" is expected.\n ! [remote rejected] main -> main (protected branch hook declined)",
    " ! [remote rejected] main -> main (cannot lock ref 'refs/heads/main': is at 1 but expected 2)",
    " ! [remote rejected] main -> main (failed to update ref)",
    "remote: Permission to org/repo.git denied to locktender-bot.\n ! [remote rejected] main -> main",
    " ! [remote rejected] main -> main (unknown remote failure)",
];

/// Forge push-protection refusal (content-attributable to the PR carrying the secret).
const SECRET_REFUSAL: &str = "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - PUSH PROTECTION\nremote:   Push cannot contain secrets\n ! [remote rejected] main -> main (push declined due to repository rule violations)";

/// Repo-wide hook failure whose text happens to look content-specific: refuses every push.
const REPO_WIDE_CONTENT_REFUSAL: &str = "remote: secret scanning service unavailable: push protection blocked this push\n ! [remote rejected] main -> main (pre-receive hook declined)";

/// Max simulated seconds between the end of the infra bursts and the last landing in burst-only seeds.
const BURST_LIVENESS_BOUND_SECS: u64 = 60 * 60;

fn in_window(window: Option<(u64, u64)>, now: u64) -> bool {
    window.is_some_and(|(start, end)| (start..end).contains(&now))
}

struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper_excl: usize) -> usize {
        if upper_excl <= 1 {
            0
        } else {
            (self.next_u64() as usize) % upper_excl
        }
    }

    fn chance(&mut self, numerator: u64, denominator: u64) -> bool {
        (self.next_u64() % denominator) < numerator
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
struct SimulatedTree {
    /// Exact code content map (`"pr:<num>" -> "<head_sha>"` and `"ext:<ver>" -> "code"`).
    code_entries: BTreeMap<String, String>,
    /// Fast-track / docs content map (`"docs:<num>" -> "<head_sha>"` and `"ext-docs:<ver>" -> "1"`).
    docs_entries: BTreeMap<String, String>,
}

impl SimulatedTree {
    fn apply_candidates(&self, cands: &[CandidatePr]) -> Self {
        let mut next = self.clone();
        for c in cands {
            if c.priority.uses_fast_profile() {
                next.docs_entries
                    .insert(format!("docs:{}", c.number), c.head_sha.0.clone());
            } else {
                next.code_entries
                    .insert(format!("pr:{}", c.number), c.head_sha.0.clone());
            }
        }
        next
    }
}

/// Simulated remote verdict for a push of `merged_prs`: a repo-wide content-looking hook failure
/// refuses everything; push protection deterministically refuses any push carrying a secret PR;
/// otherwise a chaos-budgeted repo-wide Policy refusal may fire.
fn remote_refusal(
    merged_prs: &[PrNumber],
    secret_prs: &BTreeSet<PrNumber>,
    repo_wide_refusal: bool,
    repo_wide_policy: bool,
    chaos_budget: &mut usize,
    rng: &mut SplitMix64,
) -> Option<String> {
    if repo_wide_refusal {
        return Some(REPO_WIDE_CONTENT_REFUSAL.to_owned());
    }
    if repo_wide_policy {
        return Some(POLICY_REFUSALS[0].to_owned());
    }
    if merged_prs.iter().any(|p| secret_prs.contains(p)) {
        return Some(SECRET_REFUSAL.to_owned());
    }
    if *chaos_budget > 0 && rng.chance(1, 10) {
        *chaos_budget -= 1;
        return Some(POLICY_REFUSALS[rng.range(POLICY_REFUSALS.len())].to_owned());
    }
    None
}

/// Mirrors the reducer's evidence bookkeeping for a content-looking refusal of `merged_prs`: a solo
/// PR that was not rejected by it needs a push landing after this refusal; batch members keep any
/// evidence gathered since they were first refused.
fn note_content_refusal(
    accepted_since_refusal: &mut BTreeMap<PrNumber, bool>,
    merged_prs: &[PrNumber],
    follow: &[Effect],
) {
    if let [pr] = merged_prs {
        let rejected = follow
            .iter()
            .any(|e| matches!(e, Effect::RejectPr { pr: p, .. } if p == pr));
        if !rejected {
            accepted_since_refusal.insert(*pr, false);
        }
    } else {
        for &p in merged_prs {
            accepted_since_refusal.entry(p).or_insert(false);
        }
    }
}

/// PRs that may legitimately stay open at the end of a trace: misclassified-transient (`stuck`) PRs
/// that are parked, or held by an infra outage (indistinguishable once only they keep failing), and
/// secret PRs still waiting for evidence that the remote accepts pushes without them.
fn may_stay_open(
    state: &QueueState,
    now: u64,
    pr: PrNumber,
    stuck_prs: &BTreeSet<PrNumber>,
    secret_prs: &BTreeSet<PrNumber>,
) -> bool {
    if stuck_prs.contains(&pr) {
        return state.is_parked(pr, now)
            || state
                .infra_outage
                .as_ref()
                .is_some_and(|o| o.prs.contains(&pr));
    }
    secret_prs.contains(&pr)
        && state.candidates.contains_key(&pr)
        && state.remote_accept_evidence.get(&pr) != Some(&true)
        && !state.prs_in_flight().contains(&pr)
}

fn assert_state_invariants(
    seed: u64,
    state: &QueueState,
    never_land: &BTreeSet<PrNumber>,
    landed_prs: &BTreeMap<PrNumber, CommitSha>,
) {
    // 1. Disjoint slot occupancy: a slot cannot simultaneously be assembling and running.
    for slot in state.active_batches.keys() {
        assert!(
            !state.assembling.contains_key(slot),
            "seed {seed}: slot {slot} simultaneously in active_batches and assembling"
        );
    }

    // 2. Poison containment: no broken, conflicting, secret, or unassemblable PR may land on `main`.
    for p in never_land {
        assert!(
            !landed_prs.contains_key(p),
            "seed {seed}: bad PR #{p} leaked onto main!"
        );
    }

    // 3. No cyclic speculative_parent chains across active + assembling batches.
    let mut parent_by_id: BTreeMap<BatchId, Option<BatchId>> = state
        .active_batches
        .values()
        .map(|b| (b.id, b.speculative_parent))
        .collect();
    for asm in state.assembling.values() {
        parent_by_id.insert(asm.id, asm.speculative_parent);
    }
    for &bid in parent_by_id.keys() {
        let mut cur = Some(bid);
        let mut hops = 0usize;
        while let Some(id) = cur {
            hops += 1;
            assert!(
                hops <= parent_by_id.len() + 2,
                "seed {seed}: cycle detected in speculative_parent chain starting at batch #{bid}"
            );
            cur = parent_by_id.get(&id).copied().flatten();
        }
    }
}

#[test]
fn generative_fuzz_500_traces_enforces_tested_tree_safety_and_full_clean_liveness() {
    for seed in 1..=500u64 {
        let mut rng = SplitMix64::new(seed.wrapping_mul(0xA5A5_5A5A_F00D).wrapping_add(17));
        let slot_count = 1 + rng.range(3); // 1..=3 batch slots
        let batch_slots: Vec<SlotId> = (0..slot_count as u32).collect();
        let fast_slot = if rng.chance(2, 3) {
            Some(slot_count as u32)
        } else {
            None
        };
        let policy = match rng.range(3) {
            0 => MainUpdatePolicy::Smart,
            1 => MainUpdatePolicy::FastReverify,
            _ => MainUpdatePolicy::Strict,
        };
        let cfg = QueueConfig {
            max_batch_size: 2 + rng.range(5), // 2..=6
            batch_wait_secs: if rng.chance(1, 3) { 15 } else { 0 },
            aging_points_per_min: 2,
            monster_diff_files_threshold: 30,
            max_flaky_retries: rng.range(2) as u32, // 0 or 1
            main_update_policy: policy,
            batch_slots,
            fast_slot,
            expected_full_run_secs: 100,
        };

        let total_prs = 6 + rng.range(13); // 6..=18 PRs per trace
        let use_scopes = rng.chance(1, 2);
        let mut open_pool: BTreeMap<PrNumber, CandidatePr> = BTreeMap::new();
        let mut deferred_arrivals: Vec<CandidatePr> = Vec::new();
        // Every 4th seed injects ONLY infra/policy faults: nothing may ever be rejected. Seeds
        // `4k + 2` inject ONLY the infra bursts below (no other chaos, no bad PRs).
        let burst_only = seed % 4 == 2;
        let infra_only = seed.is_multiple_of(4) || burst_only;
        let mut burst_rng = SplitMix64::new(seed ^ 0xB0B5_1DEA);
        let with_bursts = burst_only || burst_rng.chance(1, 3);
        let mut burst_window = || {
            let start = 500 + burst_rng.range(900) as u64;
            Some((start, start + 300 + burst_rng.range(1500) as u64))
        };
        // Every assembly/start fails transiently while `outage_window` is open.
        let outage_window = if with_bursts { burst_window() } else { None };
        // Every push is refused with `REPO_WIDE_CONTENT_REFUSAL` while `refusal_window` is open.
        let refusal_window = if with_bursts { burst_window() } else { None };
        // A second outage shortly after recovery from the first (same PRs still queued).
        let second_outage = outage_window
            .filter(|_| burst_rng.chance(1, 2))
            .map(|(_, end)| {
                let start = end + 200 + burst_rng.range(700) as u64;
                (start, start + 300 + burst_rng.range(900) as u64)
            });
        let in_outage =
            move |now: u64| in_window(outage_window, now) || in_window(second_outage, now);
        let outage_end = outage_window
            .into_iter()
            .chain(second_outage)
            .map(|(_, end)| end)
            .max();
        // One verified batch stays held at `pre_land` from the outage start until `freeze_window`
        // ends, so its PRs are neither parked nor schedulable during the outage.
        let freeze_window = outage_window
            .filter(|_| burst_rng.chance(1, 2))
            .map(|(start, _)| {
                (
                    start,
                    outage_end.unwrap_or(start) + 600 + burst_rng.range(1800) as u64,
                )
            });
        // Permanent repo-wide Policy refusal of every push (`P0` included) while open.
        let policy_window = with_bursts.then(|| {
            let start = 500 + burst_rng.range(900) as u64;
            (start, start + 1200 + burst_rng.range(2400) as u64)
        });
        let policy_window = policy_window.filter(|_| burst_rng.chance(1, 2));
        // A `main-flake` cooldown hold starts once during the first outage.
        let mut inject_outage_flake = outage_window.is_some() && burst_rng.chance(1, 2);
        let faults_end = outage_end
            .into_iter()
            .chain(refusal_window.map(|(_, end)| end))
            .chain(freeze_window.map(|(_, end)| end))
            .chain(policy_window.map(|(_, end)| end))
            .max()
            .unwrap_or(0);
        let mut frozen_batch: Option<BatchId> = None;
        let mut p0_policy_refusals: BTreeMap<PrNumber, u64> = BTreeMap::new();
        let mut closed_prs: BTreeSet<PrNumber> = BTreeSet::new();
        // External `main` advances restart every lane's Policy ladder (new rules may have landed).
        let mut external_advances_in_policy_window = 0u64;
        // First successful run start after the (last) outage window closed.
        let mut recovered_at: Option<u64> = None;
        let mut last_land_at = 0u64;
        // Mirror of the reducer's attribution evidence: PR in a content-looking refusal -> whether
        // any push landed since (its previous solo refusal; cleared on external `main` advances).
        let mut accepted_since_refusal: BTreeMap<PrNumber, bool> = BTreeMap::new();
        let mut poison_prs = BTreeSet::new();
        let mut conflict_prs = BTreeSet::new();
        // Pass CI but are refused by remote push protection (content-attributable).
        let mut secret_prs = BTreeSet::new();
        // Assembly always fails permanently (unrelated histories).
        let mut broken_prs = BTreeSet::new();
        // Assembly always fails but is misclassified as transient (never rejectable, must be parked).
        let mut stuck_prs = BTreeSet::new();
        let mut latest_expected_sha: BTreeMap<PrNumber, CommitSha> = BTreeMap::new();

        for idx in 1..=total_prs {
            let pr_num = idx as u64;
            let prio = match rng.range(8) {
                0 => Priority::P0,
                1 => Priority::FastTrack,
                2 | 3 => Priority::P1,
                4..=6 => Priority::P2,
                _ => Priority::P3,
            };
            let scope = if use_scopes && !prio.is_emergency() && !prio.uses_fast_profile() {
                match rng.range(3) {
                    0 => Some("web".into()),
                    1 => Some("api".into()),
                    _ => None,
                }
            } else {
                None
            };
            let files = if rng.chance(1, 10) { 45 } else { 3 };
            let role = if infra_only { 0 } else { 1 + rng.range(84) };
            match role {
                1..=14 => poison_prs.insert(pr_num),
                15..=23 => conflict_prs.insert(pr_num),
                24..=29 => secret_prs.insert(pr_num),
                30..=34 => broken_prs.insert(pr_num),
                35..=39 => stuck_prs.insert(pr_num),
                _ => false,
            };
            let sha = CommitSha(format!("sha-pr-{pr_num}-v1"));
            latest_expected_sha.insert(pr_num, sha.clone());
            let cand = CandidatePr {
                number: pr_num,
                title: format!("fuzz-pr-{pr_num}"),
                head_sha: sha,
                priority: prio,
                changed_files_count: files,
                enqueued_at: 100 + pr_num * 3,
                scope,
                author: Some(if pr_num.is_multiple_of(2) {
                    "agent/worker-1".into()
                } else {
                    "human@corp.local".into()
                }),
                is_fork: false,
            };
            if rng.chance(1, 4) {
                deferred_arrivals.push(cand);
            } else {
                open_pool.insert(pr_num, cand);
            }
        }

        let rejectable: BTreeSet<PrNumber> = poison_prs
            .iter()
            .chain(&conflict_prs)
            .chain(&secret_prs)
            .chain(&broken_prs)
            .copied()
            .collect();
        let never_land: BTreeSet<PrNumber> = rejectable.iter().chain(&stuck_prs).copied().collect();

        let mut state = QueueState::default();
        let mut main_version = 0u64;
        let mut main_sha = CommitSha(format!("main-v{main_version}"));
        let mut commits: BTreeMap<CommitSha, SimulatedTree> = BTreeMap::new();
        let init_tree = SimulatedTree::default();
        commits.insert(main_sha.clone(), init_tree.clone());

        // Set of exact `code_entries` maps that have passed CI (or started on verified `main`),
        // plus `docs_entries` maps for FastTrack-only verification!
        let mut verified_code_trees: BTreeSet<BTreeMap<String, String>> = BTreeSet::new();
        verified_code_trees.insert(init_tree.code_entries.clone());
        let mut verified_docs_entries: BTreeSet<(String, String)> = BTreeSet::new();
        // Track whether each external main bump was docs-only (`true`) or touched code (`false`).
        let mut ext_main_docs_only: BTreeMap<CommitSha, bool> = BTreeMap::new();
        ext_main_docs_only.insert(main_sha.clone(), true);

        let mut landed_prs: BTreeMap<PrNumber, CommitSha> = BTreeMap::new();
        let mut rejected_prs = BTreeSet::new();
        let mut running_slots: BTreeMap<SlotId, (BatchId, Vec<PrNumber>, u32)> = BTreeMap::new();
        let mut effects = VecDeque::new();
        let mut now = 500u64;
        let mut chaos_budget = if burst_only {
            0
        } else if infra_only {
            24usize
        } else {
            14usize
        };
        let mut sha_mutation_seq = 1u64;

        let init_effs = step(
            &mut state,
            Event::SyncCandidates {
                now,
                main_sha: main_sha.clone(),
                open_candidates: open_pool.values().cloned().collect(),
            },
            &cfg,
        );
        effects.extend(init_effs);

        let mut guard_steps = 0usize;
        loop {
            guard_steps += 1;
            assert!(
                guard_steps < 6_000,
                "seed {seed}: livelock detected! active={:?} assembling={:?} landing={:?} held={:?} bisect={:?} open={:?}",
                state.active_batches.keys().collect::<Vec<_>>(),
                state.assembling,
                state.landing_batches,
                state.policy_held_lands,
                state.bisect_queue,
                open_pool.keys().collect::<Vec<_>>()
            );

            while !effects.is_empty() {
                let pick_idx = rng.range(effects.len());
                let eff = effects.remove(pick_idx).unwrap();
                // Chaos fault injection: a lost callback (daemon restart mid-effect); the reducer's
                // watchdog must recover the wedged assembly, landing, or drift inspection.
                if chaos_budget > 0
                    && matches!(
                        eff,
                        Effect::AssembleBatch { .. }
                            | Effect::LandBatch { .. }
                            | Effect::RestitchAndLand { .. }
                            | Effect::InspectMainDrift { .. }
                    )
                    && rng.chance(1, 40)
                {
                    chaos_budget -= 1;
                    continue;
                }
                match eff {
                    Effect::AssembleBatch {
                        batch_id,
                        slot,
                        base_sha,
                        candidates,
                        max_prs,
                        profile,
                    } => {
                        // A rejected (or rejection-pending) SHA must never re-enter a live assembly.
                        if state.assembling.get(&slot).map(|a| a.id) == Some(batch_id) {
                            for c in &candidates {
                                let rejected_sha = state.settled_prs.get(&c.number).or_else(|| {
                                    state.pending_rejections.get(&c.number).map(|(sha, _)| sha)
                                });
                                assert!(
                                    !(rejected_prs.contains(&c.number)
                                        && rejected_sha == Some(&c.head_sha)),
                                    "seed {seed}: rejected PR #{} re-entered CI at its rejected SHA",
                                    c.number
                                );
                            }
                        }
                        // Deterministic per-PR assembly failures, or chaos transient assembly failure.
                        let has_broken = candidates.iter().any(|c| broken_prs.contains(&c.number));
                        let has_stuck = candidates.iter().any(|c| stuck_prs.contains(&c.number));
                        let chaos_fail =
                            !has_broken && !has_stuck && chaos_budget > 0 && rng.chance(1, 16);
                        if chaos_fail {
                            chaos_budget -= 1;
                        }
                        // Infra outage burst: half the attempts die in assembly, the rest at start.
                        let outage_fail = in_outage(now) && burst_rng.chance(1, 2);
                        if has_broken || has_stuck || chaos_fail || outage_fail {
                            let follow = step(
                                &mut state,
                                Event::BatchAssemblyFailed {
                                    now,
                                    slot,
                                    batch_id,
                                    is_permanent: has_broken && !outage_fail,
                                },
                                &cfg,
                            );
                            effects.extend(follow);
                            continue;
                        }

                        let mut included = Vec::new();
                        let mut included_cands = Vec::new();
                        let mut rejected_conflicts = Vec::new();
                        for c in candidates {
                            if included.len() >= max_prs {
                                break;
                            }
                            if conflict_prs.contains(&c.number) {
                                rejected_conflicts.push((c.number, vec!["conflict.rs".into()]));
                            } else {
                                included.push(c.number);
                                included_cands.push(c);
                            }
                        }
                        let base_tree = commits
                            .get(&base_sha)
                            .unwrap_or_else(|| panic!("seed {seed}: unknown base_sha {base_sha:?}"))
                            .clone();
                        let tip_tree = base_tree.apply_candidates(&included_cands);
                        let tip = CommitSha(format!("batch-{batch_id}-tip-on-{}", base_sha.0));
                        commits.insert(tip.clone(), tip_tree);

                        let follow = step(
                            &mut state,
                            Event::BatchAssembled {
                                now,
                                batch_id,
                                slot,
                                base_sha,
                                tip_sha: tip,
                                included_prs: included,
                                noop_prs: Vec::new(),
                                rejected_conflicts,
                                profile,
                            },
                            &cfg,
                        );
                        effects.extend(follow);
                    }
                    Effect::SettleNoopPrs { prs } => {
                        for p in prs {
                            if let Some(removed) = open_pool.remove(&p) {
                                landed_prs.insert(p, removed.head_sha);
                            }
                        }
                    }
                    Effect::StartSlotRun {
                        slot,
                        batch_id,
                        attempt,
                        ..
                    } => {
                        if state.active_batches.get(&slot).map(|b| b.id) != Some(batch_id) {
                            continue;
                        }
                        // Chaos fault injection: transient runner start failure (always during an
                        // infra outage burst)!
                        let outage_fail = in_outage(now);
                        if outage_fail || (chaos_budget > 0 && attempt == 0 && rng.chance(1, 18)) {
                            if !outage_fail {
                                chaos_budget -= 1;
                            }
                            let follow = step(
                                &mut state,
                                Event::SlotStartFailed {
                                    now,
                                    slot,
                                    batch_id,
                                },
                                &cfg,
                            );
                            effects.extend(follow);
                            continue;
                        }
                        let prs = state
                            .active_batches
                            .get(&slot)
                            .map(|b| b.prs.clone())
                            .unwrap_or_default();
                        running_slots.insert(slot, (batch_id, prs, attempt));
                        let follow = step(
                            &mut state,
                            Event::SlotRunStarted {
                                now,
                                slot,
                                batch_id,
                            },
                            &cfg,
                        );
                        effects.extend(follow);
                        if let Some(outage_end) = outage_end
                            && now >= outage_end
                            && recovered_at.is_none()
                        {
                            recovered_at = Some(now);
                            assert!(
                                state.infra_outage.is_none(),
                                "seed {seed}: infra outage still active after a run started: {:?}",
                                state.infra_outage
                            );
                        }
                    }
                    Effect::CancelSlotRun { slot, batch_id } => {
                        if running_slots.get(&slot).map(|(bid, _, _)| *bid) == Some(batch_id) {
                            running_slots.remove(&slot);
                        }
                    }
                    Effect::InspectMainDrift {
                        slot,
                        batch_id,
                        old_base,
                        new_main,
                        candidates,
                        elapsed_ratio_pct,
                        ..
                    } => {
                        let mut conflicting_prs = Vec::new();
                        for c in &candidates {
                            if conflict_prs.contains(&c.number) {
                                conflicting_prs.push((c.number, vec!["drift.rs".into()]));
                            }
                        }
                        // Compute honest `main_only_touched_fast_paths` from actual simulated tree diff
                        // between `old_base` and `new_main`!
                        let old_tree = commits.get(&old_base).expect("old_base exists");
                        let new_tree = commits.get(&new_main).expect("new_main exists");
                        let main_only_docs = old_tree.code_entries == new_tree.code_entries;

                        let input = MainDriftInput {
                            has_git_conflict: !conflicting_prs.is_empty(),
                            conflicting_prs,
                            paths_overlap: !main_only_docs && rng.chance(1, 3),
                            touched_global_trigger: !main_only_docs && rng.chance(1, 6),
                            main_only_touched_fast_paths: main_only_docs,
                            elapsed_ratio_pct,
                        };
                        let follow = step(
                            &mut state,
                            Event::MainDriftInspected {
                                now,
                                slot,
                                batch_id,
                                new_main,
                                input,
                            },
                            &cfg,
                        );
                        effects.extend(follow);
                    }
                    Effect::LandBatch {
                        batch_id,
                        expected_base,
                        new_tip,
                        merged_prs,
                    } => {
                        // Chaos fault injection: `pre_land` PolicyGate freeze hold!
                        if expected_base == main_sha
                            && ((frozen_batch.is_none() && in_window(freeze_window, now))
                                || (chaos_budget > 0 && rng.chance(1, 6)))
                        {
                            if frozen_batch.is_none() && in_window(freeze_window, now) {
                                frozen_batch = Some(batch_id);
                            } else {
                                chaos_budget -= 1;
                            }
                            let follow = step(
                                &mut state,
                                Event::BatchHeldByPolicy {
                                    now,
                                    batch_id,
                                    expected_base,
                                    new_tip,
                                    merged_prs,
                                },
                                &cfg,
                            );
                            effects.extend(follow);
                            continue;
                        }
                        // Chaos fault injection: transient network/push error!
                        if chaos_budget > 0 && rng.chance(1, 16) {
                            chaos_budget -= 1;
                            let follow =
                                step(&mut state, Event::BatchLandErrored { now, batch_id }, &cfg);
                            effects.extend(follow);
                            continue;
                        }

                        if expected_base == main_sha
                            && let Some(detail) = remote_refusal(
                                &merged_prs,
                                &secret_prs,
                                in_window(refusal_window, now),
                                in_window(policy_window, now),
                                &mut chaos_budget,
                                &mut rng,
                            )
                        {
                            let content = classify_remote_rejection(&detail)
                                == RemoteRejectKind::ContentAttributable;
                            if in_window(policy_window, now)
                                && !in_window(refusal_window, now)
                                && state.landing_batches.contains_key(&batch_id)
                                && let [pr] = merged_prs.as_slice()
                                && state
                                    .candidates
                                    .get(pr)
                                    .is_some_and(|c| c.priority.is_emergency())
                            {
                                *p0_policy_refusals.entry(*pr).or_insert(0) += 1;
                            }
                            let follow = step(
                                &mut state,
                                Event::BatchLandRejectedByRemote {
                                    now,
                                    batch_id,
                                    detail,
                                },
                                &cfg,
                            );
                            if content {
                                note_content_refusal(
                                    &mut accepted_since_refusal,
                                    &merged_prs,
                                    &follow,
                                );
                            }
                            effects.extend(follow);
                        } else if expected_base == main_sha {
                            let landed_tree = commits
                                .get(&new_tip)
                                .unwrap_or_else(|| {
                                    panic!("seed {seed}: unknown new_tip {new_tip:?}")
                                })
                                .clone();

                            // GOLDEN SAFETY INVARIANT #1: exact code & docs tree on `main` MUST have passed CI!
                            assert!(
                                verified_code_trees.contains(&landed_tree.code_entries),
                                "seed {seed}: UNTESTED CODE TREE LANDED via LandBatch #{batch_id}! tree={:?}",
                                landed_tree.code_entries
                            );
                            for (dk, dv) in &landed_tree.docs_entries {
                                if dk.starts_with("docs:") {
                                    assert!(
                                        verified_docs_entries.contains(&(dk.clone(), dv.clone())),
                                        "seed {seed}: FastTrack entry ({dk}, {dv}) landed without passing Fast profile!"
                                    );
                                }
                            }

                            main_sha = new_tip.clone();
                            last_land_at = now;
                            accepted_since_refusal.values_mut().for_each(|v| *v = true);
                            for &p in &merged_prs {
                                assert!(
                                    !rejected_prs.contains(&p),
                                    "seed {seed}: PR #{p} landed AFTER being rejected!"
                                );
                                let merged_sha_str = landed_tree
                                    .code_entries
                                    .get(&format!("pr:{p}"))
                                    .or_else(|| landed_tree.docs_entries.get(&format!("docs:{p}")))
                                    .cloned();
                                if let Some(merged_sha) = merged_sha_str
                                    && open_pool
                                        .get(&p)
                                        .is_some_and(|cur| cur.head_sha.0 == merged_sha)
                                    && let Some(removed) = open_pool.remove(&p)
                                {
                                    landed_prs.insert(p, removed.head_sha);
                                }
                            }
                            let follow = step(
                                &mut state,
                                Event::BatchLanded {
                                    now,
                                    batch_id,
                                    new_main_sha: new_tip,
                                    merged_prs,
                                },
                                &cfg,
                            );
                            effects.extend(follow);
                        } else {
                            let follow = step(
                                &mut state,
                                Event::BatchLandFailedNonFastForward {
                                    now,
                                    batch_id,
                                    observed_main_sha: main_sha.clone(),
                                    prs: merged_prs,
                                },
                                &cfg,
                            );
                            effects.extend(follow);
                        }
                    }
                    Effect::RestitchAndLand {
                        batch_id,
                        new_base,
                        candidates,
                    } => {
                        if chaos_budget > 0 && rng.chance(1, 16) {
                            chaos_budget -= 1;
                            let follow =
                                step(&mut state, Event::BatchLandErrored { now, batch_id }, &cfg);
                            effects.extend(follow);
                            continue;
                        }

                        let merged_prs: Vec<PrNumber> =
                            candidates.iter().map(|c| c.number).collect();
                        if new_base == main_sha
                            && let Some(detail) = remote_refusal(
                                &merged_prs,
                                &secret_prs,
                                in_window(refusal_window, now),
                                in_window(policy_window, now),
                                &mut chaos_budget,
                                &mut rng,
                            )
                        {
                            let content = classify_remote_rejection(&detail)
                                == RemoteRejectKind::ContentAttributable;
                            if in_window(policy_window, now)
                                && !in_window(refusal_window, now)
                                && state.landing_batches.contains_key(&batch_id)
                                && let [pr] = merged_prs.as_slice()
                                && state
                                    .candidates
                                    .get(pr)
                                    .is_some_and(|c| c.priority.is_emergency())
                            {
                                *p0_policy_refusals.entry(*pr).or_insert(0) += 1;
                            }
                            let follow = step(
                                &mut state,
                                Event::BatchLandRejectedByRemote {
                                    now,
                                    batch_id,
                                    detail,
                                },
                                &cfg,
                            );
                            if content {
                                note_content_refusal(
                                    &mut accepted_since_refusal,
                                    &merged_prs,
                                    &follow,
                                );
                            }
                            effects.extend(follow);
                        } else if new_base == main_sha && rng.chance(1, 5) {
                            // Restitch auto-resolved/regenerated files: the restitched tip must pass
                            // a post-drift `FastVerify` before it may land.
                            let tree = commits
                                .get(&new_base)
                                .expect("new_base exists")
                                .apply_candidates(&candidates);
                            let tip = CommitSha(format!("regen-{batch_id}-on-{}", new_base.0));
                            commits.insert(tip.clone(), tree);
                            let follow = step(
                                &mut state,
                                Event::RestitchNeedsFastVerify {
                                    now,
                                    batch_id,
                                    new_base,
                                    tip_sha: tip,
                                    prs: merged_prs,
                                },
                                &cfg,
                            );
                            effects.extend(follow);
                        } else if new_base == main_sha {
                            let base_tree =
                                commits.get(&new_base).expect("new_base exists").clone();
                            let restitched_tree = base_tree.apply_candidates(&candidates);

                            // GOLDEN SAFETY INVARIANT #2: RestitchAndLand may ONLY land a verified code & docs tree!
                            assert!(
                                verified_code_trees.contains(&restitched_tree.code_entries),
                                "seed {seed}: UNTESTED CODE TREE LANDED via RestitchAndLand #{batch_id}! tree={:?}",
                                restitched_tree.code_entries
                            );
                            for (dk, dv) in &restitched_tree.docs_entries {
                                if dk.starts_with("docs:") {
                                    assert!(
                                        verified_docs_entries.contains(&(dk.clone(), dv.clone())),
                                        "seed {seed}: FastTrack entry ({dk}, {dv}) restitched without passing Fast profile!"
                                    );
                                }
                            }

                            let tip = CommitSha(format!("restitched-{batch_id}-on-{}", new_base.0));
                            commits.insert(tip.clone(), restitched_tree);
                            main_sha = tip.clone();
                            last_land_at = now;
                            accepted_since_refusal.values_mut().for_each(|v| *v = true);
                            for c in &candidates {
                                let p = c.number;
                                assert!(
                                    !rejected_prs.contains(&p),
                                    "seed {seed}: PR #{p} landed AFTER being rejected!"
                                );
                                if open_pool
                                    .get(&p)
                                    .is_some_and(|cur| cur.head_sha == c.head_sha)
                                    && let Some(removed) = open_pool.remove(&p)
                                {
                                    landed_prs.insert(p, removed.head_sha);
                                }
                            }
                            let follow = step(
                                &mut state,
                                Event::BatchLanded {
                                    now,
                                    batch_id,
                                    new_main_sha: tip,
                                    merged_prs,
                                },
                                &cfg,
                            );
                            effects.extend(follow);
                        } else {
                            let follow = step(
                                &mut state,
                                Event::BatchLandFailedNonFastForward {
                                    now,
                                    batch_id,
                                    observed_main_sha: main_sha.clone(),
                                    prs: merged_prs,
                                },
                                &cfg,
                            );
                            effects.extend(follow);
                        }
                    }
                    Effect::RejectPr {
                        pr,
                        head_sha,
                        reason,
                    } => {
                        assert!(
                            !landed_prs.contains_key(&pr),
                            "seed {seed}: PR #{pr} rejected ({reason:?}) AFTER landing!"
                        );
                        // ATTRIBUTION INVARIANT: only a PR whose own content explains the failure may be
                        // rejected; infra/policy faults (and misclassified-transient PRs) never are.
                        assert!(
                            rejectable.contains(&pr),
                            "seed {seed}: innocent PR #{pr} rejected ({reason:?}) (infra_only={infra_only})"
                        );
                        // EVIDENCE INVARIANT: a remote-refusal culprit is only rejected after another
                        // push landed since its first content-looking refusal (checked while the
                        // rejected SHA is still the PR's head: a later push resets the mirror).
                        if secret_prs.contains(&pr)
                            && !rejected_prs.contains(&pr)
                            && latest_expected_sha.get(&pr) == Some(&head_sha)
                        {
                            assert_eq!(
                                accepted_since_refusal.get(&pr),
                                Some(&true),
                                "seed {seed}: secret PR #{pr} rejected without evidence that the remote accepts other pushes"
                            );
                        }
                        rejected_prs.insert(pr);
                        // Chaos fault injection: forge `reject_pr` HTTP 502 -> PR stays open, retried later.
                        if chaos_budget > 0 && rng.chance(1, 4) {
                            chaos_budget -= 1;
                            let follow = step(
                                &mut state,
                                Event::PrRejectionFailed {
                                    pr,
                                    head_sha,
                                    reason,
                                },
                                &cfg,
                            );
                            effects.extend(follow);
                        } else {
                            open_pool.remove(&pr);
                            let follow = step(
                                &mut state,
                                Event::PrRejectionConfirmed { pr, head_sha },
                                &cfg,
                            );
                            effects.extend(follow);
                        }
                    }
                    Effect::Audit { .. } | Effect::FinalizeLandedPr { .. } => {}
                }
                if burst_only
                    && let Some(at) = recovered_at
                    && now >= at + 4 * 60
                {
                    // Pre-outage parks are capped at 2 min in burst-only seeds; once infra has
                    // recovered nothing may stay parked for setup failures (PRs held after an
                    // unattributed content-looking refusal carry a refusal count instead).
                    let parked: Vec<PrNumber> = state
                        .parked_prs
                        .keys()
                        .copied()
                        .filter(|p| {
                            state.is_parked(*p, now) && !state.remote_reject_counts.contains_key(p)
                        })
                        .collect();
                    assert!(
                        parked.is_empty(),
                        "seed {seed}: PRs {parked:?} still parked after infra recovered at {at} (now {now})"
                    );
                }
                if burst_only
                    && let Some(end) = outage_end
                    && now >= end + crate::setup_failure::OUTAGE_BENCH_MAX_SECS + 4 * 60
                {
                    // Outage benches are finite: even while a policy hold or `main-flake` cooldown
                    // keeps other PRs unschedulable, no PR stays held for setup failures.
                    let held: Vec<PrNumber> = state
                        .parked_prs
                        .keys()
                        .copied()
                        .filter(|p| {
                            state.is_parked(*p, now) && !state.remote_reject_counts.contains_key(p)
                        })
                        .collect();
                    assert!(
                        held.is_empty(),
                        "seed {seed}: PRs {held:?} still parked/benched {}s after the last outage ended at {end}",
                        now - end
                    );
                }
                assert_state_invariants(seed, &state, &never_land, &landed_prs);
                // Pause effect draining mid-flight with 1/3 probability so `SlotFinished`,
                // `SyncCandidates`, and `head_sha` mutations interleave WHILE `LandBatch`,
                // `AssembleBatch`, and `InspectMainDrift` effects are still pending!
                if !effects.is_empty()
                    && (!running_slots.is_empty() || !deferred_arrivals.is_empty())
                    && rng.chance(1, 3)
                {
                    break;
                }
            }

            now += 10;

            // Mid-flight `head_sha` mutation or external `main` drift during chaos phase!
            if chaos_budget > 0 && !open_pool.is_empty() && rng.chance(1, 8) {
                chaos_budget -= 1;
                // Rejected PRs awaiting a `reject_pr` retry keep their rejected SHA.
                let keys: Vec<PrNumber> = open_pool
                    .keys()
                    .copied()
                    .filter(|p| !rejected_prs.contains(p))
                    .collect();
                if keys.is_empty() {
                    continue;
                }
                let target_pr = keys[rng.range(keys.len())];
                if !never_land.contains(&target_pr)
                    && !secret_prs.contains(&target_pr)
                    && rng.chance(1, 5)
                {
                    // The author closes a clean PR (possibly while its batch is landing or a
                    // speculative child is stacked on it).
                    open_pool.remove(&target_pr);
                    closed_prs.insert(target_pr);
                } else if let Some(cand) = open_pool.get_mut(&target_pr) {
                    sha_mutation_seq += 1;
                    let new_sha = CommitSha(format!("sha-pr-{target_pr}-mut-{sha_mutation_seq}"));
                    cand.head_sha = new_sha.clone();
                    accepted_since_refusal.remove(&target_pr);
                    latest_expected_sha.insert(target_pr, new_sha);
                }
                let follow = step(
                    &mut state,
                    Event::SyncCandidates {
                        now,
                        main_sha: main_sha.clone(),
                        open_candidates: open_pool.values().cloned().collect(),
                    },
                    &cfg,
                );
                effects.extend(follow);
                continue;
            }

            // Release or drift an active `policy_held_lands` entry (never the frozen one while the
            // freeze lasts)!
            let frozen_now = frozen_batch.filter(|_| in_window(freeze_window, now));
            let held_ids: Vec<BatchId> = state
                .policy_held_lands
                .keys()
                .copied()
                .filter(|bid| Some(*bid) != frozen_now)
                .collect();
            if !held_ids.is_empty() && rng.chance(1, 2) {
                let bid = held_ids[rng.range(held_ids.len())];
                if chaos_budget > 0 && rng.chance(1, 3) {
                    // External code push to `main` while batch is held at `pre_land`!
                    chaos_budget -= 1;
                    main_version += 1;
                    if in_window(policy_window, now) {
                        external_advances_in_policy_window += 1;
                    }
                    let mut drifted_tree = commits.get(&main_sha).unwrap().clone();
                    drifted_tree
                        .code_entries
                        .insert(format!("ext:{main_version}"), "code".into());
                    verified_code_trees.insert(drifted_tree.code_entries.clone());
                    main_sha = CommitSha(format!("main-ext-v{main_version}"));
                    accepted_since_refusal.clear();
                    commits.insert(main_sha.clone(), drifted_tree);
                    ext_main_docs_only.insert(main_sha.clone(), false);
                    let follow = step(
                        &mut state,
                        Event::SyncCandidates {
                            now,
                            main_sha: main_sha.clone(),
                            open_candidates: open_pool.values().cloned().collect(),
                        },
                        &cfg,
                    );
                    effects.extend(follow);
                } else {
                    let follow = step(
                        &mut state,
                        Event::PolicyHoldReleased { now, batch_id: bid },
                        &cfg,
                    );
                    effects.extend(follow);
                }
                continue;
            }

            // Inject deferred P0 / late arrivals or occasional external `main` drift while arrivals remain.
            if let Some(late) = deferred_arrivals.pop() {
                open_pool.insert(late.number, late);
                if rng.chance(1, 2) {
                    main_version += 1;
                    if in_window(policy_window, now) {
                        external_advances_in_policy_window += 1;
                    }
                    let docs_only = rng.chance(1, 2);
                    let mut drifted_tree = commits.get(&main_sha).unwrap().clone();
                    if docs_only {
                        drifted_tree
                            .docs_entries
                            .insert(format!("ext-docs:{main_version}"), "1".into());
                    } else {
                        drifted_tree
                            .code_entries
                            .insert(format!("ext:{main_version}"), "code".into());
                        verified_code_trees.insert(drifted_tree.code_entries.clone());
                    }
                    main_sha = CommitSha(format!("main-ext-v{main_version}"));
                    accepted_since_refusal.clear();
                    commits.insert(main_sha.clone(), drifted_tree);
                    ext_main_docs_only.insert(main_sha.clone(), docs_only);
                }
                let follow = step(
                    &mut state,
                    Event::SyncCandidates {
                        now,
                        main_sha: main_sha.clone(),
                        open_candidates: open_pool.values().cloned().collect(),
                    },
                    &cfg,
                );
                effects.extend(follow);
                continue;
            }

            // Finish a RANDOM active slot run (out-of-order parent/child completions!).
            if !running_slots.is_empty() {
                let active_keys: Vec<SlotId> = running_slots.keys().copied().collect();
                let slot = active_keys[rng.range(active_keys.len())];
                let (batch_id, prs, attempt) = running_slots.remove(&slot).unwrap();
                let batch_meta = state.active_batches.get(&slot).cloned();
                let has_poison = prs.iter().any(|p| poison_prs.contains(p));

                let can_absorb_flake = batch_meta.as_ref().is_some_and(|b| {
                    attempt < cfg.max_flaky_retries
                        && !b.is_post_drift_verify
                        && (!b.is_bisect_shard || b.prs.len() == 1)
                });
                // Known `main-flake` failure: never bisects or rejects; branches stay queued.
                // In outage seeds one run finishing during the first outage reports a `main-flake`
                // with a cooldown, so held `Full` lanes overlap the outage bench.
                let injected_flake =
                    !has_poison && inject_outage_flake && in_window(outage_window, now);
                if injected_flake {
                    inject_outage_flake = false;
                }
                let main_flake =
                    injected_flake || (!has_poison && chaos_budget > 0 && rng.chance(1, 14));
                if main_flake && !injected_flake {
                    chaos_budget -= 1;
                }
                let transient_infra = !has_poison
                    && !main_flake
                    && chaos_budget > 0
                    && attempt == 0
                    && rng.chance(1, 12);
                if transient_infra {
                    chaos_budget -= 1;
                }
                let transient_flake = !has_poison
                    && !main_flake
                    && !transient_infra
                    && can_absorb_flake
                    && rng.chance(1, 5);
                let passed = !has_poison && !main_flake && !transient_infra && !transient_flake;

                if passed && let Some(b) = &batch_meta {
                    let tip_tree = commits
                        .get(&b.tip_sha)
                        .expect("running batch tip exists")
                        .clone();
                    if b.profile == RunProfile::Full || b.is_post_drift_verify {
                        verified_code_trees.insert(tip_tree.code_entries);
                    }
                    for (k, v) in tip_tree.docs_entries {
                        verified_docs_entries.insert((k, v));
                    }
                }

                let follow = step(
                    &mut state,
                    Event::SlotFinished {
                        now,
                        slot,
                        batch_id,
                        passed,
                        transient_infra_failure: transient_infra,
                        main_flake_only: main_flake,
                        main_flake_hold_secs: if injected_flake {
                            300
                        } else if main_flake && rng.chance(1, 2) {
                            45
                        } else {
                            0
                        },
                        log_tail: if has_poison {
                            "test broken ... FAILED".into()
                        } else if main_flake {
                            "main-flake: tests::known_trunk_flake FAILED".into()
                        } else if transient_infra {
                            "EX_TEMPFAIL".into()
                        } else if transient_flake {
                            "transient flake".into()
                        } else {
                            "ok".into()
                        },
                    },
                    &cfg,
                );
                effects.extend(follow);
                continue;
            }

            // Release any remaining policy holds once slots drain.
            if let Some(&bid) = held_ids.first() {
                let follow = step(
                    &mut state,
                    Event::PolicyHoldReleased { now, batch_id: bid },
                    &cfg,
                );
                effects.extend(follow);
                continue;
            }

            // Periodic sync tick to flush `batch_wait_secs` windows or retry after rolled-back effect
            // faults; also lets the reducer observe PRs closed by (possibly stale) rejections.
            if !open_pool.is_empty()
                || !state.candidates.is_empty()
                || !state.bisect_queue.is_empty()
                || !state.pending_rejections.is_empty()
            {
                now += 30;
                let follow = step(
                    &mut state,
                    Event::SyncCandidates {
                        now,
                        main_sha: main_sha.clone(),
                        open_candidates: open_pool.values().cloned().collect(),
                    },
                    &cfg,
                );
                effects.extend(follow);
                if !effects.is_empty()
                    || !running_slots.is_empty()
                    || !state.policy_held_lands.is_empty()
                {
                    continue;
                }
                // Idle tick: keep advancing time while backoffs, parks, `main-flake` holds, or
                // `reject_pr` retries still gate an open PR. Only `may_stay_open` PRs may remain.
                let only_waiting_left = state
                    .bisect_queue
                    .iter()
                    .flatten()
                    .chain(open_pool.keys())
                    .all(|p| may_stay_open(&state, now, *p, &stuck_prs, &secret_prs));
                if !only_waiting_left {
                    now += 60;
                    continue;
                }
            }

            if !effects.is_empty() {
                continue;
            }

            break;
        }

        // Liveness & exact partition invariants at end of trace:
        assert!(
            state.active_batches.is_empty()
                && state.assembling.is_empty()
                && state
                    .bisect_queue
                    .iter()
                    .flatten()
                    .all(|p| stuck_prs.contains(p)
                        && may_stay_open(&state, now, *p, &stuck_prs, &secret_prs))
                && state.landing_batches.is_empty()
                && state.policy_held_lands.is_empty(),
            "seed {seed}: queue did not quiesce cleanly: active={:?} asm={:?} bisect={:?} landing={:?} held={:?}",
            state.active_batches,
            state.assembling,
            state.bisect_queue,
            state.landing_batches,
            state.policy_held_lands,
        );
        let secret_waiting = secret_prs.difference(&rejected_prs).count();
        assert_eq!(
            landed_prs.len()
                + rejected_prs.len()
                + stuck_prs.len()
                + secret_waiting
                + closed_prs.len(),
            total_prs,
            "seed {seed}: every PR must land, be rejected, be parked-stuck, await refusal evidence, or be closed (landed={}, rejected={}, stuck={}, secret_waiting={secret_waiting}, closed={closed_prs:?}, total={})",
            landed_prs.len(),
            rejected_prs.len(),
            stuck_prs.len(),
            total_prs
        );
        assert!(
            state.pending_rejections.is_empty(),
            "seed {seed}: unretried rejections {:?}",
            state.pending_rejections
        );
        if infra_only {
            assert!(
                rejected_prs.is_empty(),
                "seed {seed}: infra/policy-only faults rejected {rejected_prs:?}"
            );
        }
        if let Some((start, end)) = policy_window {
            // A `P0` honors its lane's Policy backoff ladder (60s/180s/600s, restarted by an external
            // `main` advance) instead of re-running CI and re-pushing every cycle.
            let bound = 1 + 3 * (1 + external_advances_in_policy_window) + (end - start) / 600;
            for (pr, refusals) in &p0_policy_refusals {
                assert!(
                    *refusals <= bound,
                    "seed {seed}: P0 #{pr} pushed {refusals} times into a {}s repo-wide Policy refusal (bound {bound})",
                    end - start
                );
            }
        }
        if burst_only {
            assert!(
                last_land_at <= faults_end + BURST_LIVENESS_BOUND_SECS,
                "seed {seed}: last PR landed at {last_land_at}, more than {BURST_LIVENESS_BOUND_SECS}s after the infra faults ended at {faults_end}"
            );
        }

        let final_main_tree = commits.get(&main_sha).expect("final main tree exists");
        for idx in 1..=total_prs {
            let pr_num = idx as u64;
            if closed_prs.contains(&pr_num) {
                continue;
            }
            if secret_prs.contains(&pr_num) && !rejected_prs.contains(&pr_num) {
                assert!(
                    !landed_prs.contains_key(&pr_num)
                        && may_stay_open(&state, now, pr_num, &stuck_prs, &secret_prs),
                    "seed {seed}: secret PR #{pr_num} neither rejected nor waiting for refusal evidence"
                );
            } else if rejectable.contains(&pr_num) {
                assert!(
                    rejected_prs.contains(&pr_num) && !landed_prs.contains_key(&pr_num),
                    "seed {seed}: bad PR #{pr_num} was not rejected"
                );
            } else if stuck_prs.contains(&pr_num) {
                assert!(
                    !rejected_prs.contains(&pr_num)
                        && !landed_prs.contains_key(&pr_num)
                        && may_stay_open(&state, now, pr_num, &stuck_prs, &secret_prs),
                    "seed {seed}: misclassified-transient PR #{pr_num} must stay parked (or outage-held), never rejected"
                );
            } else {
                // 100% CLEAN-PR LIVENESS + LATEST HEAD SHA ON MAIN!
                let landed_sha = landed_prs.get(&pr_num).unwrap_or_else(|| {
                    panic!("seed {seed}: clean PR #{pr_num} failed to land (was falsely rejected or lost)!")
                });
                let expected_sha = &latest_expected_sha[&pr_num];
                assert_eq!(
                    landed_sha, expected_sha,
                    "seed {seed}: clean PR #{pr_num} landed stale SHA {landed_sha:?} instead of {expected_sha:?}"
                );
                let in_code = final_main_tree.code_entries.get(&format!("pr:{pr_num}"))
                    == Some(&expected_sha.0);
                let in_docs = final_main_tree.docs_entries.get(&format!("docs:{pr_num}"))
                    == Some(&expected_sha.0);
                assert!(
                    in_code || in_docs,
                    "seed {seed}: clean PR #{pr_num} missing from final main tree!"
                );
            }
        }
    }
}
