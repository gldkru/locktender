//! Shared fixtures for state machine tests: PR and event builders and a single-slot simulator.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::event::{Effect, Event};
use crate::reducer::step;
use crate::state::QueueState;
use crate::types::{
    BatchId, CandidatePr, CommitSha, PrNumber, Priority, QueueConfig, RunProfile, SlotId, UnixSecs,
};

pub(super) fn mk_pr(
    number: PrNumber,
    priority: Priority,
    files: usize,
    enqueued_at: UnixSecs,
) -> CandidatePr {
    CandidatePr {
        number,
        title: format!("PR #{number}"),
        head_sha: CommitSha(format!("sha-{number}")),
        priority,
        changed_files_count: files,
        enqueued_at,
        scope: None,
        author: None,
        is_fork: false,
    }
}

/// Deterministic harness for failure-path tests: each `AssembleBatch` fails via
/// `assemble_fail(prs) -> Some(is_permanent)` or includes every candidate (up to `max_prs`),
/// every run passes, and each land is refused via `land_refusal(prs) -> Some(detail)` or lands.
pub(super) struct Harness {
    pub(super) state: QueueState,
    pub(super) cfg: QueueConfig,
    pub(super) now: UnixSecs,
    pub(super) main: CommitSha,
    pub(super) open: BTreeMap<PrNumber, CandidatePr>,
    pub(super) landed: BTreeSet<PrNumber>,
    pub(super) log: Vec<Effect>,
    pub(super) assembly_failures: usize,
    /// `(prs, scope backoff seconds set by the refusal)` for each remote refusal.
    pub(super) refusals: Vec<(Vec<PrNumber>, u64)>,
    /// PRs whose tree makes `StartSlotRun` fail every time (e.g. checkout breaks on the runner).
    pub(super) start_fail: BTreeSet<PrNumber>,
    /// Runner backend down: every `StartSlotRun` fails.
    pub(super) start_outage: bool,
}

type AssembleFail<'a> = &'a dyn Fn(&[PrNumber]) -> Option<bool>;

type LandRefusal<'a> = &'a dyn Fn(&[PrNumber]) -> Option<String>;

impl Harness {
    pub(super) fn new(cfg: QueueConfig, prs: Vec<CandidatePr>) -> Self {
        Self {
            state: QueueState::default(),
            cfg,
            now: 100,
            main: "m0".into(),
            open: prs.into_iter().map(|p| (p.number, p)).collect(),
            landed: BTreeSet::new(),
            log: Vec::new(),
            assembly_failures: 0,
            refusals: Vec::new(),
            start_fail: BTreeSet::new(),
            start_outage: false,
        }
    }

    pub(super) fn audits(&self, kind: &str) -> usize {
        self.log
            .iter()
            .filter(|e| matches!(e, Effect::Audit { kind: k, .. } if k == kind))
            .count()
    }

    pub(super) fn rejected(&self) -> Vec<PrNumber> {
        self.log
            .iter()
            .filter_map(|e| match e {
                Effect::RejectPr { pr, .. } => Some(*pr),
                _ => None,
            })
            .collect()
    }

    pub(super) fn tick(
        &mut self,
        secs: u64,
        assemble_fail: AssembleFail,
        land_refusal: LandRefusal,
    ) {
        self.now += secs;
        let sync = Event::SyncCandidates {
            now: self.now,
            main_sha: self.main.clone(),
            open_candidates: self.open.values().cloned().collect(),
        };
        self.drive(sync, assemble_fail, land_refusal);
    }

    /// Another lane's push lands on the remote (moving `main`), with every follow-up processed.
    pub(super) fn land_elsewhere(
        &mut self,
        new_main: &str,
        assemble_fail: AssembleFail,
        land_refusal: LandRefusal,
    ) {
        self.main = new_main.into();
        let landed = Event::BatchLanded {
            now: self.now,
            batch_id: 900_000 + self.now,
            new_main_sha: self.main.clone(),
            merged_prs: vec![],
        };
        self.drive(landed, assemble_fail, land_refusal);
    }

    fn drive(&mut self, event: Event, assemble_fail: AssembleFail, land_refusal: LandRefusal) {
        let now = self.now;
        let mut queue: VecDeque<Effect> = step(&mut self.state, event, &self.cfg).into();
        while let Some(eff) = queue.pop_front() {
            self.log.push(eff.clone());
            let follow = match eff {
                Effect::AssembleBatch {
                    batch_id,
                    slot,
                    base_sha,
                    candidates,
                    max_prs,
                    profile,
                } => {
                    let prs: Vec<PrNumber> = candidates.iter().map(|c| c.number).collect();
                    if let Some(is_permanent) = assemble_fail(&prs) {
                        self.assembly_failures += 1;
                        step(
                            &mut self.state,
                            Event::BatchAssemblyFailed {
                                now,
                                slot,
                                batch_id,
                                is_permanent,
                            },
                            &self.cfg,
                        )
                    } else {
                        step(
                            &mut self.state,
                            Event::BatchAssembled {
                                now,
                                batch_id,
                                slot,
                                base_sha,
                                tip_sha: CommitSha(format!("tip-{batch_id}")),
                                included_prs: prs.into_iter().take(max_prs).collect(),
                                noop_prs: vec![],
                                rejected_conflicts: vec![],
                                profile,
                            },
                            &self.cfg,
                        )
                    }
                }
                Effect::StartSlotRun { slot, batch_id, .. } => {
                    let start_breaks = self.start_outage
                        || self
                            .state
                            .active_batches
                            .get(&slot)
                            .is_some_and(|b| b.prs.iter().any(|p| self.start_fail.contains(p)));
                    if start_breaks {
                        step(
                            &mut self.state,
                            Event::SlotStartFailed {
                                now,
                                slot,
                                batch_id,
                            },
                            &self.cfg,
                        )
                    } else {
                        let mut follow = step(
                            &mut self.state,
                            Event::SlotRunStarted {
                                now,
                                slot,
                                batch_id,
                            },
                            &self.cfg,
                        );
                        follow.extend(step(
                            &mut self.state,
                            Event::SlotFinished {
                                now,
                                slot,
                                batch_id,
                                passed: true,
                                transient_infra_failure: false,
                                main_flake_only: false,
                                main_flake_hold_secs: 0,
                                log_tail: "ok".into(),
                            },
                            &self.cfg,
                        ));
                        follow
                    }
                }
                Effect::LandBatch {
                    batch_id,
                    expected_base,
                    new_tip,
                    merged_prs,
                } => {
                    if let Some(detail) = land_refusal(&merged_prs) {
                        let follow = step(
                            &mut self.state,
                            Event::BatchLandRejectedByRemote {
                                now,
                                batch_id,
                                detail,
                            },
                            &self.cfg,
                        );
                        let backoff = self
                            .state
                            .scope_land_backoff_until
                            .values()
                            .max()
                            .map_or(0, |until| until.saturating_sub(now));
                        self.refusals.push((merged_prs, backoff));
                        follow
                    } else {
                        assert_eq!(
                            expected_base, self.main,
                            "single-slot harness never races main"
                        );
                        self.main = new_tip.clone();
                        for pr in &merged_prs {
                            self.open.remove(pr);
                            self.landed.insert(*pr);
                        }
                        step(
                            &mut self.state,
                            Event::BatchLanded {
                                now,
                                batch_id,
                                new_main_sha: new_tip,
                                merged_prs,
                            },
                            &self.cfg,
                        )
                    }
                }
                Effect::RejectPr { pr, .. } => {
                    self.open.remove(&pr);
                    Vec::new()
                }
                Effect::SettleNoopPrs { .. }
                | Effect::CancelSlotRun { .. }
                | Effect::FinalizeLandedPr { .. }
                | Effect::Audit { .. } => Vec::new(),
                other => panic!("unexpected effect in single-slot harness: {other:?}"),
            };
            queue.extend(follow);
        }
    }
}

pub(super) fn single_slot_cfg(max_batch_size: usize) -> QueueConfig {
    QueueConfig {
        max_batch_size,
        batch_slots: vec![0],
        fast_slot: None,
        batch_wait_secs: 0,
        ..QueueConfig::default()
    }
}

pub(super) fn sync_ev(now: UnixSecs, main: &str, open: &[CandidatePr]) -> Event {
    Event::SyncCandidates {
        now,
        main_sha: main.into(),
        open_candidates: open.to_vec(),
    }
}

pub(super) fn assembled_ev(
    now: UnixSecs,
    batch_id: BatchId,
    slot: SlotId,
    base: &str,
    prs: Vec<PrNumber>,
) -> Event {
    Event::BatchAssembled {
        now,
        batch_id,
        slot,
        base_sha: base.into(),
        tip_sha: CommitSha(format!("tip-{batch_id}")),
        included_prs: prs,
        noop_prs: vec![],
        rejected_conflicts: vec![],
        profile: RunProfile::Full,
    }
}

pub(super) fn finished_ev(now: UnixSecs, slot: SlotId, batch_id: BatchId, passed: bool) -> Event {
    Event::SlotFinished {
        now,
        slot,
        batch_id,
        passed,
        transient_infra_failure: false,
        main_flake_only: false,
        main_flake_hold_secs: 0,
        log_tail: "ok".into(),
    }
}

pub(super) fn assembled_ids(effs: &[Effect]) -> Vec<(BatchId, SlotId, Vec<PrNumber>)> {
    effs.iter()
        .filter_map(|e| match e {
            Effect::AssembleBatch {
                batch_id,
                slot,
                candidates,
                ..
            } => Some((
                *batch_id,
                *slot,
                candidates.iter().map(|c| c.number).collect(),
            )),
            _ => None,
        })
        .collect()
}
