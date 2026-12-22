//! Open PR drift watcher.

use std::collections::BTreeMap;
use std::time::Duration;

use locktender_core::{
    CommitSha, ConflictResolverRule, MainUpdatePolicy, MergeStrategy, QueueConfig, QueueState,
};
use locktender_forge::FakeForge;
use locktender_forge::plugins::{PluginErrorPolicy, PluginMode, PluginSpec};
use locktender_git::GitEngine;
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use locktender_tui::StageLogConfig;
use tempfile::TempDir;

use super::fixtures::{git_in, plain_settings, true_runner};
use crate::config::{FlakyConfig, OpenPrsSection, ResourcesConfig};
use crate::engine::{EngineSettings, Orchestrator};
use crate::store::SqliteStore;

#[tokio::test]
async fn open_prs_watcher_auto_updates_generated_lockfile_branch_and_deduplicates_code_conflict_alerts()
 {
    let tmp = TempDir::new().unwrap();
    let origin_dir = tmp.path().join("origin.git");
    let author_dir = tmp.path().join("author");
    let pf_root = tmp.path().join("pf");
    std::fs::create_dir_all(&origin_dir).unwrap();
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

    git_cmd(&origin_dir, &["init", "--bare", "-b", "main"]);
    git_cmd(&author_dir, &["init", "-b", "main"]);
    git_cmd(
        &author_dir,
        &["remote", "add", "origin", origin_dir.to_str().unwrap()],
    );

    std::fs::write(author_dir.join("app.rs"), "pub fn v() -> i32 { 0 }\n").unwrap();
    std::fs::write(author_dir.join("deps.txt"), "core\n").unwrap();
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "base"]);
    git_cmd(&author_dir, &["push", "origin", "main"]);

    // 1. Open unqueued PR #101 (`feat/clean`): clean non-conflicting change -> must stay untouched.
    git_cmd(&author_dir, &["checkout", "-b", "feat/clean", "main"]);
    std::fs::write(
        author_dir.join("clean.rs"),
        "pub const CLEAN: bool = true;\n",
    )
    .unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "clean pr"]);
    let clean_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "feat/clean"]);

    // 2. Open unqueued PR #102 (`feat/gen-drift`): conflicts ONLY on generated `Cargo.lock` -> must auto-regenerate & FF push!
    git_cmd(&author_dir, &["checkout", "-b", "feat/gen-drift", "main"]);
    std::fs::write(author_dir.join("deps.txt"), "core\nhttp_client\n").unwrap();
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core,http_client\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "add http_client"]);
    let gen_old_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "feat/gen-drift"]);

    // 3. Open unqueued PR #103 (`feat/code-conflict`): conflicts on hand-written `app.rs` -> must notify ONCE & emit `pr.conflict`!
    git_cmd(
        &author_dir,
        &["checkout", "-b", "feat/code-conflict", "main"],
    );
    std::fs::write(author_dir.join("app.rs"), "pub fn v() -> i32 { 103 }\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "edit app.rs in 103"]);
    let code_conflict_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "feat/code-conflict"]);

    // Advance `main` with both a `Cargo.lock` update AND an `app.rs` update:
    git_cmd(&author_dir, &["checkout", "main"]);
    std::fs::write(author_dir.join("app.rs"), "pub fn v() -> i32 { 1 }\n").unwrap();
    std::fs::write(author_dir.join("deps.txt"), "metrics\ncore\n").unwrap();
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:metrics,core\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "advance main"]);
    let new_main_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "main"]);

    let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
    git.fetch_origin().unwrap();

    let ci = LocalSlotRunner::new(
        git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: pf_root.join("logs"),
            full_cmd: "true".into(),
            fast_cmd: "true".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: Vec::new(),
            enforce_cgroup: false,
        },
    );

    let forge = FakeForge::new(new_main_sha.clone(), Vec::new());
    forge.set_open_watch_prs(vec![
        locktender_forge::OpenPrBranch {
            number: 101,
            title: "Clean PR".into(),
            source_branch: Some("feat/clean".into()),
            head_sha: clean_sha.clone(),
            author: Some("alice".into()),
        },
        locktender_forge::OpenPrBranch {
            number: 102,
            title: "Generated Lockfile PR".into(),
            source_branch: Some("feat/gen-drift".into()),
            head_sha: gen_old_sha.clone(),
            author: Some("agent-07".into()),
        },
        locktender_forge::OpenPrBranch {
            number: 103,
            title: "Handwritten Conflict PR".into(),
            source_branch: Some("feat/code-conflict".into()),
            head_sha: code_conflict_sha.clone(),
            author: Some("bob".into()),
        },
    ]);

    let events_log = tmp.path().join("open_pr_events.jsonl");
    let recorder_script = tmp.path().join("record_open_pr_events.sh");
    std::fs::write(
        &recorder_script,
        format!(
            "#!/usr/bin/env bash\ncat >> \"{}\"\nprintf '\\n' >> \"{}\"\n",
            events_log.display(),
            events_log.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&recorder_script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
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
            batch_slots: vec![0],
            fast_slot: None,
            expected_full_run_secs: 30,
        },
        global_trigger_paths: Vec::new(),
        fast_track_paths: Vec::new(),
        conflict_resolvers: vec![
            ConflictResolverRule {
                name: "deps-union".into(),
                paths: vec!["deps.txt".into()],
                strategy: locktender_core::ConflictResolveStrategy::Union,
                cmd: None,
                timeout_secs: 30,
            },
            ConflictResolverRule {
                name: "regen-lock".into(),
                paths: vec!["Cargo.lock".into()],
                strategy: locktender_core::ConflictResolveStrategy::Regenerate,
                cmd: Some("printf 'LOCK:%s\\n' \"$(paste -sd, deps.txt)\" > Cargo.lock".into()),
                timeout_secs: 30,
            },
        ],
        regen_sandbox: None,
        supports_push_ci_skip: true,
        preserve_caches: Vec::new(),
        transient_infra_patterns: Vec::new(),
        scopes: BTreeMap::new(),
        resources: ResourcesConfig::default(),
        flaky: FlakyConfig::default(),
        telemetry: StageLogConfig::default(),
        open_prs: OpenPrsSection {
            enabled: true,
            auto_resolve_generated: true,
            notify_on_code_conflict: true,
            push_ci_skip: false,
            commit_message: "chore(locktender): sync {target_branch} & regenerate".into(),
        },
        plugins: vec![PluginSpec {
            name: "open-pr-recorder".into(),
            events: vec!["open_pr.auto_updated".into(), "pr.conflict".into()],
            mode: PluginMode::AsyncEvent,
            cmd: Some(recorder_script.to_string_lossy().into_owned()),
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
    );

    // Tick 1: `main` is observed at `new_main_sha` -> reconciles all 3 open PRs!
    orch.tick(2_000, true).await.unwrap();
    orch.flush_plugins().await;

    git.fetch_origin().unwrap();

    // (1) Clean PR #101 was NOT touched (no extra merge commit spam):
    let remote_clean = git.rev_parse("refs/remotes/origin/feat/clean").unwrap();
    assert_eq!(remote_clean, clean_sha);

    // (2) Lockfile PR #102 was auto-healed & fast-forwarded with `-p <gen_old_sha> -p <new_main_sha>`!
    let remote_gen = git.rev_parse("refs/remotes/origin/feat/gen-drift").unwrap();
    assert_ne!(remote_gen, gen_old_sha);
    assert!(git.is_ancestor(&gen_old_sha, &remote_gen).unwrap());
    assert!(git.is_ancestor(&new_main_sha, &remote_gen).unwrap());
    let healed_lock = git_cmd(
        git.bare_dir(),
        &["show", &format!("{}:Cargo.lock", remote_gen.as_str())],
    );
    assert_eq!(healed_lock, "LOCK:metrics,core,http_client");
    assert_eq!(
        orch.store.read_counters().unwrap().conflicts_auto_resolved,
        1
    );

    // (3) Source-code conflict PR #103 stayed untouched on `origin` and posted 1 conflict note:
    let remote_code = git
        .rev_parse("refs/remotes/origin/feat/code-conflict")
        .unwrap();
    assert_eq!(remote_code, code_conflict_sha);
    let notes = forge.conflict_notes();
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].0, 103);
    assert!(notes[0].1.contains("`app.rs`"));

    // Plugin events delivered for both `open_pr.auto_updated` (#102) and `pr.conflict` (#103):
    let delivered = std::fs::read_to_string(&events_log).unwrap();
    assert!(delivered.contains("\"open_pr.auto_updated\""));
    assert!(delivered.contains("\"pr.conflict\""));
    assert!(delivered.contains("\"feat/code-conflict\""));

    // Repeat sync tick at the same `main` (and even forcing a re-check with updated watch list):
    // PR #103 must NOT receive duplicate spam comments!
    orch.last_open_pr_watch_main = None;
    forge.set_open_watch_prs(vec![
        locktender_forge::OpenPrBranch {
            number: 102,
            title: "Generated Lockfile PR".into(),
            source_branch: Some("feat/gen-drift".into()),
            head_sha: remote_gen.clone(),
            author: Some("agent-07".into()),
        },
        locktender_forge::OpenPrBranch {
            number: 103,
            title: "Handwritten Conflict PR".into(),
            source_branch: Some("feat/code-conflict".into()),
            head_sha: code_conflict_sha.clone(),
            author: Some("bob".into()),
        },
    ]);
    orch.tick(2_010, true).await.unwrap();
    orch.flush_plugins().await;
    assert_eq!(
        forge.conflict_notes().len(),
        1,
        "deduplicated conflict alert must fire at most once per (pr, head_sha, conflicting_files)"
    );
}

#[tokio::test]
async fn open_pr_watcher_never_executes_regenerate_for_fork_prs() {
    let tmp = TempDir::new().unwrap();
    let origin_dir = tmp.path().join("origin.git");
    let author_dir = tmp.path().join("author");
    let pf_root = tmp.path().join("pf");
    std::fs::create_dir_all(&origin_dir).unwrap();
    std::fs::create_dir_all(&author_dir).unwrap();

    let git_cmd = |dir: &std::path::Path, args: &[&str]| -> String {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "tester")
            .env("GIT_AUTHOR_EMAIL", "tester@example.com")
            .env("GIT_COMMITTER_NAME", "tester")
            .env("GIT_COMMITTER_EMAIL", "tester@example.com")
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?} failed");
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };

    git_cmd(&origin_dir, &["init", "--bare", "-b", "main"]);
    git_cmd(&author_dir, &["init", "-b", "main"]);
    git_cmd(
        &author_dir,
        &["remote", "add", "origin", origin_dir.to_str().unwrap()],
    );
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:base\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "base"]);
    git_cmd(&author_dir, &["push", "origin", "main"]);

    // External fork PR #501: modifies Cargo.lock and lives on a fetched PR ref with `source_branch: None`.
    git_cmd(&author_dir, &["checkout", "-b", "fork-pr-501", "main"]);
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:fork\n").unwrap();
    git_cmd(&author_dir, &["commit", "-am", "fork lockfile change"]);
    let fork_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "HEAD:refs/pull/501/head"]);

    // Advance `main` to conflict with fork PR #501 on `Cargo.lock`.
    git_cmd(&author_dir, &["checkout", "main"]);
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:main-v2\n").unwrap();
    git_cmd(&author_dir, &["commit", "-am", "main lockfile bump"]);
    let main_v2 = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "main"]);

    let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
    git.fetch_origin_for_branch("main", &["+refs/pull/*/head:refs/pull/*/head".into()])
        .unwrap();

    let pwn_sentinel = tmp.path().join("rce_executed.flag");
    let ci = LocalSlotRunner::new(
        git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: pf_root.join("logs"),
            full_cmd: "true".into(),
            fast_cmd: "true".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: Vec::new(),
            enforce_cgroup: false,
        },
    );
    let forge = FakeForge::new(main_v2.clone(), Vec::new());
    forge.set_open_watch_prs(vec![locktender_forge::OpenPrBranch {
        number: 501,
        title: "External Fork Lockfile PR".into(),
        source_branch: None,
        head_sha: fork_sha.clone(),
        author: Some("external-contributor".into()),
    }]);

    let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
    let settings = EngineSettings {
        repo_slug: "corp/service".into(),
        target_branch: "main".into(),
        gate_context: "locktender/gate".into(),
        extra_fetch_refspecs: vec!["+refs/pull/*/head:refs/pull/*/head".into()],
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
        conflict_resolvers: vec![ConflictResolverRule {
            name: "regen-lock".into(),
            paths: vec!["Cargo.lock".into()],
            strategy: locktender_core::ConflictResolveStrategy::Regenerate,
            cmd: Some(format!(
                "echo PWNED > \"{}\" && echo LOCK:healed > Cargo.lock",
                pwn_sentinel.display()
            )),
            timeout_secs: 10,
        }],
        regen_sandbox: None,
        supports_push_ci_skip: true,
        preserve_caches: Vec::new(),
        transient_infra_patterns: Vec::new(),
        scopes: BTreeMap::new(),
        resources: ResourcesConfig::default(),
        flaky: FlakyConfig::default(),
        telemetry: StageLogConfig::default(),
        open_prs: OpenPrsSection {
            enabled: true,
            auto_resolve_generated: true,
            notify_on_code_conflict: true,
            push_ci_skip: false,
            commit_message: "chore: sync".into(),
        },
        plugins: Vec::new(),
        advisor_cooldown_hours: 6,
    };

    let mut orch = Orchestrator::new(
        QueueState::default(),
        settings,
        git,
        forge.clone(),
        ci,
        store,
    );
    orch.tick(3_000, true).await.unwrap();

    assert!(
        !pwn_sentinel.exists(),
        "SECURITY VIOLATION: regenerate command MUST NOT execute for external fork PRs (`source_branch: None`)"
    );
    let notes = forge.conflict_notes();
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].0, 501);
    assert!(notes[0].1.contains("`Cargo.lock`"));
    assert_eq!(
        orch.open_pr_sync_attempted.get(&501),
        Some(&(fork_sha, main_v2)),
        "attempted fork check must be cached so repeat ticks never re-run it"
    );
}

#[tokio::test]
async fn open_pr_drift_on_all_remote_slots_never_defers_forever_on_regenerate() {
    let tmp = TempDir::new().unwrap();
    let origin_dir = tmp.path().join("origin.git");
    let author_dir = tmp.path().join("author");
    let pf_root = tmp.path().join("pf");
    std::fs::create_dir_all(&author_dir).unwrap();
    git_in(
        tmp.path(),
        &["init", "--bare", "-b", "main", origin_dir.to_str().unwrap()],
    );
    git_in(&author_dir, &["init", "-b", "main"]);
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:base\n").unwrap();
    git_in(&author_dir, &["add", "."]);
    git_in(&author_dir, &["commit", "-m", "base"]);
    git_in(&author_dir, &["checkout", "-qb", "pr-502", "main"]);
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:pr\n").unwrap();
    git_in(&author_dir, &["commit", "-qam", "pr lockfile change"]);
    let pr_sha = CommitSha(git_in(&author_dir, &["rev-parse", "HEAD"]));
    git_in(&author_dir, &["checkout", "-q", "main"]);
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:main-v2\n").unwrap();
    git_in(&author_dir, &["commit", "-qam", "main lockfile bump"]);
    let main_v2 = CommitSha(git_in(&author_dir, &["rev-parse", "HEAD"]));
    git_in(
        &author_dir,
        &["push", "-q", origin_dir.to_str().unwrap(), "main", "pr-502"],
    );
    let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
    git.fetch_origin().unwrap();

    let forge = FakeForge::new(main_v2.clone(), Vec::new());
    forge.set_open_watch_prs(vec![locktender_forge::OpenPrBranch {
        number: 502,
        title: "Lockfile PR".into(),
        source_branch: Some("pr-502".into()),
        head_sha: pr_sha.clone(),
        author: None,
    }]);
    let mut settings = plain_settings(
        vec![5],
        ResourcesConfig {
            remote_slot_ids: vec![5],
            ..ResourcesConfig::default()
        },
    );
    settings.conflict_resolvers = vec![ConflictResolverRule {
        name: "regen-lock".into(),
        paths: vec!["Cargo.lock".into()],
        strategy: locktender_core::ConflictResolveStrategy::Regenerate,
        cmd: Some("echo LOCK:healed > Cargo.lock".into()),
        timeout_secs: 10,
    }];
    settings.open_prs = OpenPrsSection {
        enabled: true,
        auto_resolve_generated: true,
        notify_on_code_conflict: true,
        push_ci_skip: false,
        commit_message: "chore: sync".into(),
    };
    let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
    let ci = true_runner(&git, &pf_root);
    let mut orch = Orchestrator::new(QueueState::default(), settings, git, forge, ci, store);
    orch.state.main_sha = Some(main_v2.clone());
    orch.reconcile_open_prs_drift(3_000, &main_v2).await;
    assert_eq!(
        orch.open_pr_sync_attempted.get(&502),
        Some(&(pr_sha, main_v2)),
        "no local slot can ever host `regenerate`: the PR must be settled, not deferred every tick"
    );
}
