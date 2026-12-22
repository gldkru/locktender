//! Pre-land policy holds and the landing plugin event.

use std::collections::BTreeMap;
use std::path::PathBuf;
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
async fn orchestrator_holds_verified_batch_on_pre_land_freeze_and_delivers_orca_plugin_on_lift() {
    let tmp = TempDir::new().unwrap();
    let origin = tmp.path().join("origin.git");
    let work = tmp.path().join("work");
    let server_root = tmp.path().join("server");
    std::fs::create_dir_all(&work).unwrap();

    let run_git = |dir: &std::path::Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@localhost")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@localhost")
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };

    run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
    run_git(&work, &["init", "-b", "main"]);
    run_git(
        &work,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::write(work.join("app.rb"), "puts 'v1'\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "init"]);
    let main_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "main"]);

    run_git(&work, &["checkout", "-b", "feat-ruby"]);
    std::fs::write(work.join("feat.rb"), "puts 'feat'\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "feat"]);
    let pr_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "feat-ruby"]);

    let freeze_flag = tmp.path().join("deploy_freeze.flag");
    std::fs::write(&freeze_flag, "FROZEN\n").unwrap();

    let gate_script = tmp.path().join("freeze_gate.sh");
    std::fs::write(
        &gate_script,
        format!(
            "#!/bin/sh\ncat >/dev/null\nif [ -f \"{}\" ]; then\n  echo '{{\"allow\":false,\"reason\":\"friday deploy freeze\"}}'\nelse\n  echo '{{\"allow\":true}}'\nfi\n",
            freeze_flag.display()
        ),
    )
    .unwrap();

    let fake_orca_bin = tmp.path().join("fake-orca");
    let captured_orca_out = tmp.path().join("orca_msg.txt");
    std::fs::write(
        &fake_orca_bin,
        format!(
            "#!/bin/sh\n{{\n  printf 'ARGS:%s\\n' \"$*\"\n  cat\n}} > \"{}\"\n",
            captured_orca_out.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for p in [&gate_script, &fake_orca_bin] {
            let mut perms = std::fs::metadata(p).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(p, perms).unwrap();
        }
    }

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let orca_plugin_script = repo_root.join("plugins/orca/index.ts");

    let git = GitEngine::new(server_root.join("bare.git"), server_root.join("slots"));
    git.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
    git.fetch_origin().unwrap();

    let ci = LocalSlotRunner::new(
        git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: server_root.join("logs"),
            full_cmd: "echo '0 failures'".into(),
            fast_cmd: "true".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: Vec::new(),
            enforce_cgroup: false,
        },
    );
    let cand = CandidatePr {
        number: 1,
        title: "feat-ruby".into(),
        head_sha: pr_sha.clone(),
        priority: Priority::P1,
        changed_files_count: 1,
        enqueued_at: 100,
        scope: None,
        author: Some("alice".into()),
        is_fork: false,
    };
    let forge = FakeForge::new(main_sha.clone(), vec![cand]);
    let forge_hook = forge.clone();
    let store = SqliteStore::open(&server_root.join("state.db")).unwrap();

    let mut orca_env = BTreeMap::new();
    orca_env.insert("LOCKTENDER_ORCA_TO".into(), "run:coord_1".into());
    orca_env.insert(
        "LOCKTENDER_ORCA_BIN".into(),
        fake_orca_bin.to_string_lossy().into_owned(),
    );

    let settings = EngineSettings {
        repo_slug: "corp/ruby-app".into(),
        target_branch: "main".into(),
        gate_context: "locktender/gate".into(),
        extra_fetch_refspecs: Vec::new(),
        merge_strategy: MergeStrategy::NoFf,
        queue: QueueConfig {
            max_batch_size: 4,
            batch_wait_secs: 0,
            aging_points_per_min: 2,
            monster_diff_files_threshold: 40,
            max_flaky_retries: 1,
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
        plugins: vec![
            PluginSpec {
                name: "deploy-freeze".into(),
                events: vec!["pre_land".into()],
                mode: PluginMode::PolicyGate,
                cmd: Some(gate_script.to_string_lossy().into_owned()),
                webhook_url: None,
                headers: BTreeMap::new(),
                body_template: None,
                required_env: Vec::new(),
                env: BTreeMap::new(),
                timeout_secs: 5,
                on_error: PluginErrorPolicy::Deny,
            },
            PluginSpec {
                name: "orca-plugin".into(),
                events: vec!["batch.landed".into()],
                mode: PluginMode::AsyncEvent,
                cmd: Some(orca_plugin_script.to_string_lossy().into_owned()),
                webhook_url: None,
                headers: BTreeMap::new(),
                body_template: None,
                required_env: vec!["LOCKTENDER_ORCA_TO".into()],
                env: orca_env,
                timeout_secs: 5,
                on_error: PluginErrorPolicy::Warn,
            },
        ],
        advisor_cooldown_hours: 6,
    };

    let mut orch = Orchestrator::new(
        QueueState::default(),
        settings.clone(),
        git.clone(),
        forge.clone(),
        ci.clone(),
        store,
    )
    .with_on_landed_hook(move |prs, tip| {
        forge_hook.mark_merged(prs, tip.clone());
    });

    // Tick 1: starts slot run.
    orch.tick(1_000, true).await.unwrap();
    for _ in 0..150 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        orch.tick(1_005, false).await.unwrap();
        if orch.state.active_batches.is_empty() {
            break;
        }
    }

    // Batch finished green, but `deploy_freeze.flag` exists -> held persistently in `policy_held_lands`!
    assert_eq!(orch.state.policy_held_lands.len(), 1);
    git.fetch_origin().unwrap();
    assert_eq!(git.rev_parse("refs/remotes/origin/main").unwrap(), main_sha);
    assert_eq!(orch.store.read_counters().unwrap().full_runs_started, 1);
    assert!(!captured_orca_out.exists());

    // Simulate daemon restart from SQLite while frozen (`load_for_daemon_boot`):
    drop(orch);
    let reboot_store = SqliteStore::open(&server_root.join("state.db")).unwrap();
    let reboot_state = reboot_store.load_for_daemon_boot(|_| false).unwrap();
    assert_eq!(reboot_state.policy_held_lands.len(), 1);
    let forge_hook2 = forge.clone();
    let mut orch = Orchestrator::new(reboot_state, settings, git.clone(), forge, ci, reboot_store)
        .with_on_landed_hook(move |prs, tip| {
            forge_hook2.mark_merged(prs, tip.clone());
        });

    // Another sync tick while still frozen -> zero duplicate CI runs!
    orch.tick(1_010, true).await.unwrap();
    assert_eq!(orch.store.read_counters().unwrap().full_runs_started, 1);

    // Lift deploy freeze -> next sync tick lands immediately with 0 extra CI runs and fires `locktender-plugin-orca.sh`!
    std::fs::remove_file(&freeze_flag).unwrap();
    orch.tick(1_015, true).await.unwrap();
    orch.flush_plugins().await;

    git.fetch_origin().unwrap();
    let landed_main = git.rev_parse("refs/remotes/origin/main").unwrap();
    assert_ne!(landed_main, main_sha);
    assert!(git.is_ancestor(&pr_sha, &landed_main).unwrap());
    assert_eq!(orch.store.read_counters().unwrap().full_runs_started, 1);
    assert_eq!(orch.store.read_counters().unwrap().batches_landed, 1);

    let orca_delivered = std::fs::read_to_string(&captured_orca_out).unwrap();
    assert!(orca_delivered.contains("--to run:coord_1"));
    assert!(orca_delivered.contains("[locktender:landed]"));
    assert!(orca_delivered.contains("feat-ruby"));
}
