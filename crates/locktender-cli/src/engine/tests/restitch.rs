//! Restitching a passed batch onto an advanced `main`.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use locktender_core::{
    CandidatePr, CommitSha, ConflictResolverRule, Effect, Event, MainUpdatePolicy, MergeStrategy,
    PrNumber, Priority, QueueConfig, QueueState, RejectionReason, RunProfile, step,
};
use locktender_forge::FakeForge;
use locktender_git::GitEngine;
use locktender_resources::sample_admission_host_snapshot;
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use locktender_tui::StageLogConfig;
use tempfile::TempDir;

use super::fixtures::{git_in, plain_settings, true_runner};
use crate::config::{FlakyConfig, OpenPrsSection, ResourcesConfig};
use crate::engine::{EngineSettings, Orchestrator};
use crate::store::SqliteStore;

#[tokio::test]
async fn restitch_conflict_rejection_is_retried_when_the_forge_call_fails() {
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
    std::fs::write(author_dir.join("a.txt"), "base\n").unwrap();
    git_in(&author_dir, &["add", "."]);
    git_in(&author_dir, &["commit", "-m", "base"]);
    let base_sha = CommitSha(git_in(&author_dir, &["rev-parse", "HEAD"]));
    let mut heads = Vec::new();
    for n in [1, 2] {
        git_in(
            &author_dir,
            &["checkout", "-qB", &format!("pr-{n}"), base_sha.as_str()],
        );
        std::fs::write(author_dir.join("a.txt"), format!("pr {n}\n")).unwrap();
        git_in(&author_dir, &["commit", "-qam", &format!("pr {n}")]);
        heads.push(CommitSha(git_in(&author_dir, &["rev-parse", "HEAD"])));
    }
    git_in(
        &author_dir,
        &[
            "push",
            "-q",
            origin_dir.to_str().unwrap(),
            "main",
            "pr-1",
            "pr-2",
        ],
    );
    let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
    git.fetch_origin().unwrap();
    let cand = |number: PrNumber, head_sha: &CommitSha| CandidatePr {
        number,
        title: format!("pr-{number}"),
        head_sha: head_sha.clone(),
        priority: Priority::P2,
        changed_files_count: 1,
        enqueued_at: 100 + number,
        scope: None,
        author: None,
        is_fork: false,
    };
    let candidates = vec![cand(1, &heads[0]), cand(2, &heads[1])];
    let forge = FakeForge::new(base_sha.clone(), candidates.clone());
    let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
    let ci = true_runner(&git, &pf_root);
    let settings = plain_settings(vec![0], ResourcesConfig::default());
    let mut orch = Orchestrator::new(QueueState::default(), settings, git, forge, ci, store);
    orch.state.main_sha = Some(base_sha.clone());
    for c in &candidates {
        orch.state.candidates.insert(c.number, c.clone());
    }
    orch.state.landing_batches.insert(1, vec![1, 2]);

    // #2 conflicts with #1 during the restitch; its forge rejection call then fails.
    let mut queue = VecDeque::from([Effect::RestitchAndLand {
        batch_id: 1,
        new_base: base_sha.clone(),
        candidates: candidates.clone(),
    }]);
    let host = sample_admission_host_snapshot(orch.git.bare_dir(), false);
    orch.drain_effects(1_000, &host, &[], &mut queue).await;
    assert_eq!(
        orch.forge.rejections().len(),
        1,
        "rejected once, never re-assembled"
    );
    let _ = step(
        &mut orch.state,
        Event::PrRejectionFailed {
            pr: 2,
            head_sha: heads[1].clone(),
            reason: RejectionReason::MergeConflict {
                conflicting_files: vec!["a.txt".into()],
            },
        },
        &orch.settings.queue,
    );
    assert!(
        orch.state.pending_rejections.contains_key(&2),
        "a restitch-originated rejection must be queued for retry: {:?}",
        orch.state.settled_prs
    );
}

#[tokio::test]
async fn restitch_and_land_auto_resolves_lockfile_and_runs_fast_verify_before_landing() {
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
    std::fs::write(author_dir.join("README.md"), "docs v1\n").unwrap();
    std::fs::write(author_dir.join("deps.txt"), "core\n").unwrap();
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "base"]);
    let base_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "main"]);

    // PR #1 and PR #2 both modify `deps.txt` + `Cargo.lock` (auto-resolved via `union` + `regenerate`),
    // plus disjoint source files `a.rs` and `b.rs`.
    git_cmd(&author_dir, &["checkout", "-b", "pr-1", "main"]);
    std::fs::write(author_dir.join("a.rs"), "pub const A: i32 = 1;\n").unwrap();
    std::fs::write(author_dir.join("deps.txt"), "core\nalpha\n").unwrap();
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core,alpha\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "pr 1"]);
    let pr1_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "pr-1"]);

    git_cmd(&author_dir, &["checkout", "-b", "pr-2", "main"]);
    std::fs::write(author_dir.join("b.rs"), "pub const B: i32 = 2;\n").unwrap();
    std::fs::write(author_dir.join("deps.txt"), "core\nbeta\n").unwrap();
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core,beta\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "pr 2"]);
    let pr2_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "pr-2"]);

    let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
    git.fetch_origin().unwrap();

    // Barrier lets `full_cmd` pause while we advance `main` on `README.md`,
    // and `fast_cmd` records a marker proving `RestitchNeedsFastVerify` executed before landing!
    let release_full = tmp.path().join("release_full.flag");
    let fast_ran_marker = tmp.path().join("fast_verify_ran.flag");
    let ci = LocalSlotRunner::new(
        git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: pf_root.join("logs"),
            full_cmd: format!(
                "while [ ! -f \"{}\" ]; do sleep 0.05; done; grep -q 'LOCK:core,alpha,beta' Cargo.lock",
                release_full.display()
            ),
            fast_cmd: format!(
                "grep -q 'docs v2' README.md && grep -q 'LOCK:core,alpha,beta' Cargo.lock && echo FAST_OK > \"{}\"",
                fast_ran_marker.display()
            ),
            timeout: Duration::from_secs(15),
            preserve_caches: Vec::new(),
            enforce_cgroup: false,
        },
    );

    let forge = FakeForge::new(
        base_sha.clone(),
        vec![
            CandidatePr {
                number: 1,
                title: "pr-1".into(),
                head_sha: pr1_sha.clone(),
                priority: Priority::P2,
                changed_files_count: 3,
                enqueued_at: 100,
                scope: None,
                author: Some("alice".into()),
                is_fork: false,
            },
            CandidatePr {
                number: 2,
                title: "pr-2".into(),
                head_sha: pr2_sha.clone(),
                priority: Priority::P2,
                changed_files_count: 3,
                enqueued_at: 101,
                scope: None,
                author: Some("bob".into()),
                is_fork: false,
            },
        ],
    );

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
            fast_slot: Some(1),
            expected_full_run_secs: 30,
        },
        global_trigger_paths: Vec::new(),
        fast_track_paths: vec!["README.md".into()],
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
        open_prs: OpenPrsSection::default(),
        plugins: Vec::new(),
        advisor_cooldown_hours: 6,
    };

    let forge_hook = forge.clone();
    let mut orch = Orchestrator::new(
        QueueState::default(),
        settings,
        git.clone(),
        forge.clone(),
        ci,
        store,
    )
    .with_on_landed_hook(move |prs, new_main| {
        forge_hook.mark_merged(prs, new_main.clone());
    });

    // Tick 1: Assembles [PR #1, PR #2] (auto-resolving `Cargo.lock`) and starts `Full` CI on slot-0.
    orch.tick(1_000, true).await.unwrap();
    assert!(orch.state.active_batches.contains_key(&0));
    assert!(forge.rejections().is_empty());

    // Advance `main` on `README.md` (`fast_track_paths`) while slot-0 is running -> `RebaseAndLand`!
    git_cmd(&author_dir, &["checkout", "main"]);
    std::fs::write(author_dir.join("README.md"), "docs v2\n").unwrap();
    git_cmd(&author_dir, &["commit", "-am", "docs bump on main"]);
    let main_v2 = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    git_cmd(&author_dir, &["push", "origin", "main"]);
    forge.set_main_sha(main_v2.clone());

    // Tick 2: Observes `main_v2`, runs `InspectMainDrift`, sets `pending_drift = RebaseAndLand`.
    orch.tick(1_005, true).await.unwrap();
    assert_eq!(
        orch.state.active_batches[&0].pending_drift,
        Some(locktender_core::PendingDriftAction::RebaseAndLand)
    );

    // Release slot-0 `Full` CI -> triggers `RestitchAndLand` -> regenerates `Cargo.lock` onto `main_v2`
    // AND routes through `RestitchNeedsFastVerify` on `fast_slot` (slot-1) instead of rejecting PR #2!
    std::fs::write(&release_full, "go\n").unwrap();

    let mut landed = false;
    for step_i in 0..80 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        orch.tick(1_010 + step_i, step_i % 5 == 0).await.unwrap();
        if orch.store.read_counters().unwrap().prs_landed >= 2 {
            landed = true;
            break;
        }
    }
    assert!(
        landed,
        "both PR #1 and PR #2 must land after restitch auto-resolve + FastVerify; rejections={:?}",
        forge.rejections()
    );
    assert!(
        forge.rejections().is_empty(),
        "CI-passed PR #2 must NOT be falsely rejected during RestitchAndLand: {:?}",
        forge.rejections()
    );
    assert!(
        fast_ran_marker.exists(),
        "restitched regenerated tree MUST pass FastVerify before landing on main"
    );
    git.fetch_origin().unwrap();
    let landed_main = git.rev_parse("refs/remotes/origin/main").unwrap();
    assert!(git.is_ancestor(&main_v2, &landed_main).unwrap());
    assert!(git.is_ancestor(&pr1_sha, &landed_main).unwrap());
    assert!(git.is_ancestor(&pr2_sha, &landed_main).unwrap());
    let final_lock = git_cmd(
        git.bare_dir(),
        &["show", &format!("{}:Cargo.lock", landed_main.as_str())],
    );
    assert_eq!(final_lock, "LOCK:core,alpha,beta");
}

#[tokio::test]
async fn restitch_regenerate_with_all_slots_busy_retries_without_hidden_slot_or_rejection() {
    let tmp = TempDir::new().unwrap();
    let origin_dir = tmp.path().join("origin.git");
    let author_dir = tmp.path().join("author");
    let pf_root = tmp.path().join("pf");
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
    git_cmd(
        tmp.path(),
        &["init", "--bare", "-b", "main", origin_dir.to_str().unwrap()],
    );
    git_cmd(&author_dir, &["init", "-b", "main"]);
    std::fs::write(author_dir.join("Cargo.lock"), "LOCK:core\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "base"]);
    let base_sha = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));
    let mut heads = Vec::new();
    for (n, dep) in [(1, "alpha"), (2, "beta")] {
        git_cmd(
            &author_dir,
            &["checkout", "-qB", &format!("pr-{n}"), base_sha.as_str()],
        );
        std::fs::write(author_dir.join("Cargo.lock"), format!("LOCK:core,{dep}\n")).unwrap();
        git_cmd(&author_dir, &["commit", "-qam", &format!("pr {n}")]);
        heads.push(CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"])));
    }
    git_cmd(
        &author_dir,
        &[
            "push",
            "-q",
            origin_dir.to_str().unwrap(),
            "main",
            "pr-1",
            "pr-2",
        ],
    );

    let git = GitEngine::new(pf_root.join("bare.git"), pf_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap()).unwrap();
    git.fetch_origin().unwrap();
    let regen_ran = tmp.path().join("regen_ran.flag");
    let cand = |number: PrNumber, head_sha: &CommitSha| CandidatePr {
        number,
        title: format!("pr-{number}"),
        head_sha: head_sha.clone(),
        priority: Priority::P2,
        changed_files_count: 1,
        enqueued_at: 100 + number,
        scope: None,
        author: None,
        is_fork: false,
    };
    let candidates = vec![cand(1, &heads[0]), cand(2, &heads[1])];
    let forge = FakeForge::new(base_sha.clone(), candidates.clone());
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
        conflict_resolvers: vec![ConflictResolverRule {
            name: "regen-lock".into(),
            paths: vec!["Cargo.lock".into()],
            strategy: locktender_core::ConflictResolveStrategy::Regenerate,
            cmd: Some(format!(
                "touch \"{}\" && echo LOCK:core,alpha,beta > Cargo.lock",
                regen_ran.display()
            )),
            timeout_secs: 30,
        }],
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
    let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
    let mut orch = Orchestrator::new(
        QueueState::default(),
        settings,
        git.clone(),
        forge.clone(),
        ci,
        store,
    );

    // CI-passed batch #1 [PR 1, PR 2] is landing while its only slot already runs batch #9.
    orch.state.main_sha = Some(base_sha.clone());
    for c in &candidates {
        orch.state.candidates.insert(c.number, c.clone());
    }
    orch.state.landing_batches.insert(1, vec![1, 2]);
    orch.state.active_batches.insert(
        0,
        locktender_core::BatchRun {
            id: 9,
            slot: 0,
            base_sha: base_sha.clone(),
            tip_sha: "tip-9".into(),
            prs: vec![3],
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
        },
    );

    let host = sample_admission_host_snapshot(git.bare_dir(), false);
    let mut queue = VecDeque::from([Effect::RestitchAndLand {
        batch_id: 1,
        new_base: base_sha.clone(),
        candidates: candidates.clone(),
    }]);
    orch.drain_effects(1_000, &host, &[], &mut queue).await;

    assert!(
        !regen_ran.exists(),
        "regenerate must not run without an idle real slot"
    );
    let regen_dirs: Vec<String> = std::fs::read_dir(git.slots_dir())
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with("regen-"))
                .collect()
        })
        .unwrap_or_default();
    assert!(
        regen_dirs.is_empty(),
        "hidden regen worktree used: {regen_dirs:?}"
    );
    assert!(forge.rejections().is_empty(), "{:?}", forge.rejections());
    assert!(
        !orch.state.landing_batches.contains_key(&1),
        "landing must roll back for retry"
    );
    assert!(orch.state.candidates.contains_key(&1) && orch.state.candidates.contains_key(&2));
    assert_eq!(
        orch.state.active_batches.len(),
        1,
        "slot-0 batch #9 untouched"
    );
}
