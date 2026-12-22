//! Draining for a binary upgrade.

use std::collections::BTreeMap;
use std::time::Duration;

use locktender_core::{
    CandidatePr, CommitSha, MainUpdatePolicy, MergeStrategy, Priority, QueueConfig, QueueState,
};
use locktender_forge::FakeForge;
use locktender_git::GitEngine;
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use locktender_tui::StageLogConfig;
use tempfile::TempDir;

use crate::config::{FlakyConfig, OpenPrsSection, ResourcesConfig};
use crate::engine::{EngineSettings, Orchestrator};
use crate::store::SqliteStore;

#[tokio::test]
async fn draining_lets_the_running_batch_land_but_starts_nothing_new() {
    let tmp = TempDir::new().unwrap();
    let origin_dir = tmp.path().join("origin.git");
    let author_dir = tmp.path().join("author");
    let pf_root = tmp.path().join("pf");
    std::fs::create_dir_all(&author_dir).unwrap();

    let git_cmd = |cwd: &std::path::Path, args: &[&str]| -> String {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@local")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@local")
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };

    git_cmd(
        tmp.path(),
        &["init", "--bare", origin_dir.to_str().unwrap()],
    );
    git_cmd(&author_dir, &["init", "-b", "main"]);
    git_cmd(
        &author_dir,
        &["remote", "add", "origin", origin_dir.to_str().unwrap()],
    );
    std::fs::write(author_dir.join("lib.rs"), "pub fn ok() {}\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "init"]);
    let main_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "main"]);
    let mut cands = Vec::new();
    for (number, file) in [(1u64, "a.rs"), (2u64, "b.rs")] {
        git_cmd(
            &author_dir,
            &["checkout", "-q", "-B", file, main_sha.0.as_str()],
        );
        std::fs::write(author_dir.join(file), "pub fn f() {}\n").unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", file]);
        git_cmd(&author_dir, &["push", "origin", file]);
        cands.push(CandidatePr {
            number,
            title: file.into(),
            head_sha: CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"])),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 100 + number,
            scope: None,
            author: None,
            is_fork: false,
        });
    }

    let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
    git.fetch_origin().unwrap();
    let ci = LocalSlotRunner::new(
        git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: pf_root.join("logs"),
            full_cmd: "sleep 0.3".into(),
            fast_cmd: "true".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: Vec::new(),
            enforce_cgroup: false,
        },
    );
    let forge = FakeForge::new(main_sha.clone(), cands);
    let forge_hook = forge.clone();
    let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
    let settings = EngineSettings {
        repo_slug: "corp/drain".into(),
        target_branch: "main".into(),
        gate_context: "locktender/gate".into(),
        extra_fetch_refspecs: Vec::new(),
        merge_strategy: MergeStrategy::NoFf,
        queue: QueueConfig {
            max_batch_size: 1,
            batch_wait_secs: 0,
            aging_points_per_min: 2,
            monster_diff_files_threshold: 40,
            max_flaky_retries: 0,
            main_update_policy: MainUpdatePolicy::Smart,
            batch_slots: vec![0],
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
    let mut orch = Orchestrator::new(
        QueueState::default(),
        settings,
        git.clone(),
        forge,
        ci,
        store,
    )
    .with_on_landed_hook(move |prs, tip| {
        forge_hook.mark_merged(prs, tip.clone());
    });

    orch.tick(1_000, true).await.unwrap();
    assert!(
        !orch.is_idle(),
        "first PR must be running before the drain starts"
    );
    orch.set_draining(true);
    for _ in 0..150 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        orch.tick(1_010, true).await.unwrap();
        if orch.is_idle() {
            break;
        }
    }
    assert!(orch.is_idle());
    assert_eq!(orch.store.read_counters().unwrap().prs_landed, 1);
    // Several more drained ticks: the second PR waits, nothing assembles or runs.
    for t in 0..5 {
        orch.tick(1_020 + t, true).await.unwrap();
        assert!(orch.is_idle());
    }
    assert!(orch.state.candidates.contains_key(&2));

    orch.set_draining(false);
    for _ in 0..150 {
        orch.tick(1_100, true).await.unwrap();
        if orch.store.read_counters().unwrap().prs_landed == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(orch.store.read_counters().unwrap().prs_landed, 2);
}
