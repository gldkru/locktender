//! Trust of slot runs whose tree contains fork PRs.

use std::collections::{BTreeMap, VecDeque};

use locktender_core::{
    BatchId, CandidatePr, Effect, MainUpdatePolicy, MergeStrategy, PrNumber, Priority, QueueConfig,
    QueueState, RunProfile, SlotId,
};
use locktender_forge::FakeForge;
use locktender_git::GitEngine;
use locktender_resources::sample_admission_host_snapshot;
use locktender_tui::StageLogConfig;
use tempfile::TempDir;

use super::fixtures::RecordingCi;
use crate::config::{FlakyConfig, OpenPrsSection, ResourcesConfig};
use crate::engine::{EngineSettings, Orchestrator};
use crate::store::SqliteStore;

#[tokio::test]
async fn slot_runs_are_trusted_only_when_no_fork_is_in_the_tested_tree() {
    let tmp = TempDir::new().unwrap();
    let git = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
    let ci = RecordingCi::default();
    let settings = EngineSettings {
        repo_slug: "corp/service".into(),
        target_branch: "main".into(),
        gate_context: "locktender/gate".into(),
        extra_fetch_refspecs: Vec::new(),
        merge_strategy: MergeStrategy::NoFf,
        queue: QueueConfig {
            max_batch_size: 4,
            batch_wait_secs: 0,
            aging_points_per_min: 2,
            monster_diff_files_threshold: 40,
            max_flaky_retries: 0,
            main_update_policy: MainUpdatePolicy::Smart,
            batch_slots: vec![0, 1],
            fast_slot: None,
            expected_full_run_secs: 30,
        },
        global_trigger_paths: Vec::new(),
        fast_track_paths: Vec::new(),
        conflict_resolvers: Vec::new(),
        regen_sandbox: None,
        supports_push_ci_skip: true,
        preserve_caches: Vec::new(),
        transient_infra_patterns: Vec::new(),
        scopes: BTreeMap::new(),
        resources: ResourcesConfig::default(),
        flaky: FlakyConfig::default(),
        telemetry: StageLogConfig::default(),
        open_prs: OpenPrsSection::default(),
        plugins: Vec::new(),
        advisor_cooldown_hours: 6,
    };
    let store = SqliteStore::open(&tmp.path().join("state.db")).unwrap();
    let forge = FakeForge::new("m0".into(), Vec::new());
    let mut orch = Orchestrator::new(
        QueueState::default(),
        settings,
        git.clone(),
        forge,
        ci.clone(),
        store,
    );
    orch.state.main_sha = Some("m0".into());
    let batch = |id: BatchId, slot: SlotId, base: &str, tip: &str, pr: PrNumber| {
        locktender_core::BatchRun {
            id,
            slot,
            base_sha: base.into(),
            tip_sha: tip.into(),
            prs: vec![pr],
            profile: RunProfile::Full,
            scope: None,
            retries_used: 0,
            started_at: 0,
            is_emergency: false,
            is_bisect_shard: false,
            is_post_drift_verify: false,
            speculative_parent: None,
            completed_waiting_for_parent: false,
            pending_drift: None,
            pending_drift_main: None,
            tested_shas: BTreeMap::new(),
        }
    };
    // Slot 0: fork PR #1 on main; slot 1: same-repo PR #2 stacked speculatively on #1's tip.
    orch.state
        .active_batches
        .insert(0, batch(1, 0, "m0", "tip-1", 1));
    orch.state
        .active_batches
        .insert(1, batch(2, 1, "tip-1", "tip-2", 2));
    for (n, is_fork) in [(1, true), (2, false)] {
        orch.state.candidates.insert(
            n,
            CandidatePr {
                number: n,
                title: format!("pr-{n}"),
                head_sha: format!("head-{n}").as_str().into(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 0,
                scope: None,
                author: None,
                is_fork,
            },
        );
    }
    let start = |slot: SlotId, batch_id: BatchId, base: &str, tip: &str| Effect::StartSlotRun {
        slot,
        batch_id,
        base_sha: base.into(),
        commit_sha: tip.into(),
        profile: RunProfile::Full,
        scope: None,
        attempt: 0,
    };
    let host = sample_admission_host_snapshot(tmp.path(), false);
    let mut queue = VecDeque::from([start(0, 1, "m0", "tip-1"), start(1, 2, "tip-1", "tip-2")]);
    orch.drain_effects(1_000, &host, &[], &mut queue).await;

    // Fork parent is now a trusted same-repo PR: both trees become trusted.
    orch.state.candidates.get_mut(&1).unwrap().is_fork = false;
    let mut queue = VecDeque::from([start(0, 1, "m0", "tip-1"), start(1, 2, "tip-1", "tip-2")]);
    orch.drain_effects(1_001, &host, &[], &mut queue).await;

    let trusted: Vec<(BatchId, bool)> =
        ci.0.lock()
            .unwrap()
            .iter()
            .map(|s| (s.batch_id, s.trusted))
            .collect();
    assert_eq!(
        trusted,
        vec![(1, false), (2, false), (1, true), (2, true)],
        "fork commits anywhere in the tested tree (incl. speculative parents) must mark CI untrusted"
    );
}
