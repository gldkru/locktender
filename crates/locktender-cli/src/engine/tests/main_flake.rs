//! Main-flake detection holding unrelated batches.

use std::collections::BTreeMap;
use std::time::Duration;

use locktender_core::{
    CandidatePr, CommitSha, MainUpdatePolicy, MergeStrategy, Priority, QueueConfig, QueueState,
};
use locktender_forge::FakeForge;
use locktender_forge::plugins::{PluginErrorPolicy, PluginMode, PluginSpec};
use locktender_git::GitEngine;
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use locktender_tui::StageLogConfig;
use tempfile::TempDir;

use crate::config::{FlakyConfig, OpenPrsSection, ResourcesConfig};
use crate::engine::{EngineSettings, Orchestrator};
use crate::store::SqliteStore;

#[tokio::test]
async fn orchestrator_detects_main_flake_holds_unrelated_batch_without_bisect_or_reject_and_resolves_on_fix_land()
 {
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
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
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
    std::fs::create_dir_all(author_dir.join("tests/persistence_history")).unwrap();
    // `main` has a trunk defect (`BROKEN_MAIN` marker inside `tests/persistence_history/support.rs`)!
    std::fs::write(
        author_dir.join("tests/persistence_history/support.rs"),
        "BROKEN_MAIN\n",
    )
    .unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "init with broken main test"]);
    let main_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "main"]);

    // 3 completely unrelated clean branches + 1 fix branch touching `tests/persistence_history/support.rs`:
    let make_branch = |name: &str, path: &str, content: &str| -> CommitSha {
        git_cmd(&author_dir, &["checkout", "-B", name, main_sha.as_str()]);
        if let Some(parent) = author_dir.join(path).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(author_dir.join(path), content).unwrap();
        git_cmd(&author_dir, &["add", "."]);
        git_cmd(&author_dir, &["commit", "-m", name]);
        let sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
        git_cmd(&author_dir, &["push", "origin", name]);
        sha
    };

    let sha_upload = make_branch("feature/upload", "src/upload.rs", "pub fn up() {}\n");
    let sha_csv = make_branch("feature/csv", "src/csv.rs", "pub fn csv() {}\n");
    let sha_blob = make_branch("feature/blob", "src/blob.rs", "pub fn blob() {}\n");
    let sha_fix = make_branch(
        "fix/sqlite-concurrent-writes",
        "tests/persistence_history/support.rs",
        "FIXED_MAIN\n",
    );

    let captured_plugin_log = tmp.path().join("plugin_events.log");
    let plugin_recorder = tmp.path().join("record-plugin.sh");
    std::fs::write(
        &plugin_recorder,
        format!(
            "#!/usr/bin/env bash\ncat >> \"{}\"\necho '' >> \"{}\"\n",
            captured_plugin_log.display(),
            captured_plugin_log.display()
        ),
    )
    .unwrap();
    let ci_script = tmp.path().join("ci.sh");
    std::fs::write(
        &ci_script,
        "#!/usr/bin/env bash\n\
         if grep -q BROKEN_MAIN tests/persistence_history/support.rs; then\n\
           echo '---- persistence_history::concurrency::nodes_starting_together_seed_once stdout ----'\n\
           echo 'panicked at tests/persistence_history/support.rs:46:10: database is locked'\n\
           exit 1\n\
         fi\n\
         exit 0\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for p in [&plugin_recorder, &ci_script] {
            let mut perms = std::fs::metadata(p).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(p, perms).unwrap();
        }
    }

    let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
    git.fetch_origin().unwrap();
    let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
    let ci = LocalSlotRunner::new(
        git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: pf_root.join("logs"),
            full_cmd: ci_script.to_string_lossy().into_owned(),
            fast_cmd: ci_script.to_string_lossy().into_owned(),
            timeout: Duration::from_secs(10),
            preserve_caches: Vec::new(),
            enforce_cgroup: false,
        },
    );

    // Wave 1: PR #1 (`feature/upload`) fails alone -> count=1 (<2), rejected as single isolated failure.
    let forge = FakeForge::new(
        main_sha.clone(),
        vec![CandidatePr {
            number: 1,
            title: "feature/upload".into(),
            head_sha: sha_upload,
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 100,
            scope: None,
            author: None,
            is_fork: false,
        }],
    );
    let forge_hook = forge.clone();
    let settings = EngineSettings {
        repo_slug: "corp/app".into(),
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
        flaky: FlakyConfig {
            main_flake_enabled: true,
            main_flake_batch_threshold: 2,
            main_flake_retry_cooldown_secs: 300,
            main_flake_auto_quarantine: false,
            ..FlakyConfig::default()
        },
        telemetry: StageLogConfig::default(),
        open_prs: OpenPrsSection::default(),
        plugins: vec![PluginSpec {
            name: "recorder".into(),
            events: vec![
                "flaky.main_flake".into(),
                "flaky.main_flake_resolved".into(),
            ],
            mode: PluginMode::AsyncEvent,
            cmd: Some(plugin_recorder.to_string_lossy().into_owned()),
            webhook_url: None,
            headers: BTreeMap::new(),
            body_template: None,
            required_env: Vec::new(),
            env: BTreeMap::new(),
            timeout_secs: 5,
            on_error: PluginErrorPolicy::Warn,
        }],
        advisor_cooldown_hours: 6,
    };

    let mut orch = Orchestrator::new(
        QueueState::default(),
        settings,
        git.clone(),
        forge.clone(),
        ci,
        store,
    )
    .with_on_landed_hook(move |prs, tip| {
        forge_hook.mark_merged(prs, tip.clone());
    });

    orch.tick(1_000, true).await.unwrap();
    for _ in 0..150 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        orch.tick(1_005, false).await.unwrap();
        if orch.state.active_batches.is_empty() {
            break;
        }
    }
    assert_eq!(orch.store.read_counters().unwrap().prs_rejected_ci, 1);

    // Wave 2: Two unrelated branches `[feature/csv, feature/blob]` enter together!
    // When their batch fails on the SAME trunk test, `distinct_batches` hits 2 ->
    // `[locktender:main-flake]` fires, and NEITHER `feature/csv` NOR `feature/blob` is bisected or rejected!
    forge.set_open_prs(vec![
        CandidatePr {
            number: 2,
            title: "feature/csv".into(),
            head_sha: sha_csv.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 200,
            scope: None,
            author: None,
            is_fork: false,
        },
        CandidatePr {
            number: 3,
            title: "feature/blob".into(),
            head_sha: sha_blob.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 201,
            scope: None,
            author: None,
            is_fork: false,
        },
    ]);
    orch.tick(1_020, true).await.unwrap();
    for _ in 0..150 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        orch.tick(1_025, false).await.unwrap();
        if orch.state.active_batches.is_empty() {
            break;
        }
    }

    // Verify: ZERO extra rejections (still 1 from wave 1), ZERO bisection shards, BOTH #2 and #3 still queued!
    assert_eq!(orch.store.read_counters().unwrap().prs_rejected_ci, 1);
    assert!(orch.state.bisect_queue.is_empty());
    assert!(orch.state.candidates.contains_key(&2));
    assert!(orch.state.candidates.contains_key(&3));
    assert_eq!(orch.store.list_active_main_flakes().unwrap().len(), 1);
    orch.flush_plugins().await;
    let events_txt = std::fs::read_to_string(&captured_plugin_log).unwrap();
    assert!(events_txt.contains("[locktender:main-flake]"));
    assert!(events_txt.contains("database is locked"));

    // Wave 3: Fix branch #4 (`fix/sqlite-concurrent-writes`, touching `tests/persistence_history/support.rs`)
    // arrives -> breaks the hold immediately, packs `[#4, #2, #3]`, passes CI, lands all 3, and resolves main-flake!
    forge.set_open_prs(vec![
        CandidatePr {
            number: 2,
            title: "feature/csv".into(),
            head_sha: sha_csv.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 200,
            scope: None,
            author: None,
            is_fork: false,
        },
        CandidatePr {
            number: 3,
            title: "feature/blob".into(),
            head_sha: sha_blob.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 201,
            scope: None,
            author: None,
            is_fork: false,
        },
        CandidatePr {
            number: 4,
            title: "fix/sqlite-concurrent-writes".into(),
            head_sha: sha_fix.clone(),
            priority: Priority::P1,
            changed_files_count: 1,
            enqueued_at: 300,
            scope: None,
            author: None,
            is_fork: false,
        },
    ]);
    orch.tick(1_040, true).await.unwrap();
    for _ in 0..150 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        orch.tick(1_045, false).await.unwrap();
        if orch.state.active_batches.is_empty() {
            break;
        }
    }

    assert_eq!(orch.store.read_counters().unwrap().prs_landed, 3);
    assert!(orch.store.list_active_main_flakes().unwrap().is_empty());
    orch.flush_plugins().await;
    let events_after = std::fs::read_to_string(&captured_plugin_log).unwrap();
    assert!(events_after.contains("[locktender:main-flake-resolved]"));
}
