//! A squashed PR is not recognized as merged by the forge, so Locktender has to close it, even
//! when closing fails or the daemon dies right after the push.

use std::path::Path;
use std::time::Duration;

use locktender_cli::config::AppConfig;
use locktender_cli::engine::Orchestrator;
use locktender_cli::store::SqliteStore;
use locktender_core::{CandidatePr, CommitSha, Event, MergeStrategy, Priority, QueueState, step};
use locktender_forge::FakeForge;
use locktender_git::GitEngine;
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use tempfile::TempDir;

use crate::fixture;

const PR: u64 = 1;

fn candidate(head: &str) -> CandidatePr {
    CandidatePr {
        number: PR,
        title: "feat one".into(),
        head_sha: CommitSha(head.to_owned()),
        priority: Priority::P2,
        changed_files_count: 1,
        enqueued_at: 0,
        scope: None,
        author: Some("alice".into()),
        is_fork: false,
    }
}

fn orchestrator(
    cfg: &AppConfig,
    root: &Path,
    state: QueueState,
    forge: FakeForge,
) -> Orchestrator<FakeForge, LocalSlotRunner> {
    let git = GitEngine::new(root.join("bare.git"), root.join("slots"));
    git.ensure_bare_repo(&cfg.repo.remote_url).unwrap();
    git.fetch_origin().unwrap();
    let ci = LocalSlotRunner::new(
        git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: root.join("logs"),
            full_cmd: cfg.runner.full_cmd.clone(),
            fast_cmd: cfg.runner.fast_cmd.clone(),
            timeout: Duration::from_secs(30),
            preserve_caches: Vec::new(),
            enforce_cgroup: false,
        },
    );
    let store = SqliteStore::open(&root.join("state.db")).unwrap();
    Orchestrator::new(state, cfg.to_engine_settings(), git, forge, ci, store)
}

#[tokio::test]
async fn failed_close_after_a_squash_landing_is_retried() {
    let tmp = TempDir::new().unwrap();
    let origin = fixture::origin(tmp.path());
    let root = tmp.path().join("root");
    let cfg: AppConfig =
        toml::from_str(&fixture::config(&origin.path, &root, "squash", "true")).unwrap();
    let forge = FakeForge::new(
        CommitSha(origin.main.clone()),
        vec![candidate(&origin.feature)],
    );
    forge.fail_next_finalizations(1);
    let mut orch = orchestrator(&cfg, &root, QueueState::default(), forge.clone());

    orch.tick(1_000, true).await.unwrap();
    for _ in 0..200 {
        if orch.store.read_counters().unwrap().prs_landed == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        orch.tick(1_001, false).await.unwrap();
    }
    let landed = fixture::git(&origin.path, &["rev-parse", "main"]);
    assert_ne!(landed, origin.main);
    assert!(forge.finalized().is_empty());

    forge.set_main_sha(CommitSha(landed));
    orch.tick(1_010, true).await.unwrap();
    assert!(forge.finalized().is_empty(), "still backing off");
    assert!(orch.is_idle(), "a landed PR must not be tested again");
    orch.tick(1_100, true).await.unwrap();
    assert_eq!(forge.finalized(), [PR]);
    assert!(orch.state.pending_finalizations.is_empty());
}

#[tokio::test]
async fn pr_landed_right_before_a_crash_is_closed_after_restart() {
    let tmp = TempDir::new().unwrap();
    let origin = fixture::origin(tmp.path());
    let root = tmp.path().join("root");
    let cfg: AppConfig =
        toml::from_str(&fixture::config(&origin.path, &root, "squash", "true")).unwrap();

    // The daemon recorded the landing, pushed, and died before learning the result.
    let work = tmp.path().join("work");
    fixture::git(&work, &["checkout", "main"]);
    fixture::git(&work, &["merge", "--squash", "feat/one"]);
    fixture::git(&work, &["commit", "-m", "feat one (#1)"]);
    fixture::git(&work, &["push", "origin", "main"]);
    let tip = CommitSha(fixture::git(&work, &["rev-parse", "HEAD"]));
    let mut state = QueueState::default();
    state.candidates.insert(PR, candidate(&origin.feature));
    let _ = step(
        &mut state,
        Event::LinearLandPrepared {
            batch_id: 1,
            new_tip: tip.clone(),
            strategy: MergeStrategy::Squash,
            prs: vec![PR],
        },
        &cfg.to_queue_config(),
    );
    let store = SqliteStore::open(&root.join("state.db")).unwrap();
    store.save_state(&state, 1_000).unwrap();
    let restored = store.load_for_daemon_boot(|_| false).unwrap();

    let forge = FakeForge::new(tip, vec![candidate(&origin.feature)]);
    let mut orch = orchestrator(&cfg, &root, restored, forge.clone());
    orch.tick(1_010, true).await.unwrap();
    assert_eq!(forge.finalized(), [PR]);
    assert!(orch.is_idle());
    assert!(forge.rejections().is_empty());
}
