//! Batch assembly: unfetched heads and `regenerate` with remote slots.

use std::collections::BTreeMap;
use std::time::Duration;

use locktender_core::{
    BatchId, CandidatePr, CommitSha, ConflictResolverRule, MainUpdatePolicy, MergeStrategy,
    PrNumber, Priority, QueueConfig, QueueState, SlotId,
};
use locktender_forge::FakeForge;
use locktender_git::GitEngine;
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use locktender_tui::StageLogConfig;
use tempfile::TempDir;

use super::fixtures::RecordingCi;
use crate::config::{FlakyConfig, OpenPrsSection, ResourcesConfig};
use crate::engine::{EngineSettings, Orchestrator};
use crate::store::SqliteStore;

#[tokio::test]
async fn orchestrator_recovers_from_unfetched_sha_race_without_false_conflict_or_wedged_slot() {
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

    // Create local commit `sha_unpushed` on `author_dir` WITHOUT pushing it to `origin` yet!
    git_cmd(&author_dir, &["checkout", "-b", "feat/race"]);
    std::fs::write(author_dir.join("feat.rs"), "pub fn race() {}\n").unwrap();
    git_cmd(&author_dir, &["add", "."]);
    git_cmd(&author_dir, &["commit", "-m", "feat race"]);
    let sha_unpushed = CommitSha(git_cmd(&author_dir, &["rev-parse", "HEAD"]));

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
    let cand = CandidatePr {
        number: 77,
        title: "feat/race".into(),
        head_sha: sha_unpushed.clone(),
        priority: Priority::P1,
        changed_files_count: 1,
        enqueued_at: 100,
        scope: None,
        author: None,
        is_fork: false,
    };
    let forge = FakeForge::new(main_sha.clone(), vec![cand]);
    let forge_hook = forge.clone();
    let store = SqliteStore::open(&pf_root.join("state.db")).unwrap();
    let settings = EngineSettings {
        repo_slug: "corp/race".into(),
        target_branch: "main".into(),
        gate_context: "locktender/gate".into(),
        extra_fetch_refspecs: Vec::new(),
        merge_strategy: MergeStrategy::NoFf,
        queue: QueueConfig {
            max_batch_size: 2,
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

    // Tick 1 while `sha_unpushed` is not in `origin` yet:
    // Must NOT return `Err`, must NOT falsely reject PR #77 as a merge conflict, and must roll back `assembling`!
    orch.tick(1_000, true).await.unwrap();
    assert!(orch.state.assembling.is_empty());
    assert_eq!(orch.store.read_counters().unwrap().prs_rejected_conflict, 0);
    assert!(orch.state.candidates.contains_key(&77));

    // Now push `feat/race` to `origin` -> next tick fetches, assembles, tests, and lands PR #77!
    git_cmd(&author_dir, &["push", "origin", "feat/race"]);
    orch.tick(1_005, true).await.unwrap();
    for _ in 0..150 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        orch.tick(1_010, false).await.unwrap();
        if orch.state.active_batches.is_empty() {
            break;
        }
    }

    assert_eq!(orch.store.read_counters().unwrap().prs_landed, 1);
    git.fetch_origin().unwrap();
    let tip = git.rev_parse("refs/remotes/origin/main").unwrap();
    assert!(git.is_ancestor(&sha_unpushed, &tip).unwrap());
}

struct RemoteAssemblyOutcome {
    regen_ran: bool,
    regen_dirs: Vec<String>,
    started: Vec<(SlotId, BatchId)>,
    rejected: Vec<PrNumber>,
}

/// One sync tick assembling two PRs with a `regenerate`-only lockfile conflict into a batch
/// on remote slot 5, with an optional local fast slot.
async fn assemble_on_remote_slot(fast_slot: Option<SlotId>) -> RemoteAssemblyOutcome {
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
    let forge = FakeForge::new(
        base_sha.clone(),
        vec![cand(1, &heads[0]), cand(2, &heads[1])],
    );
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
            batch_slots: vec![5],
            fast_slot,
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
        // Slot 5 lives on a remote node: this host has no local slot at all.
        resources: ResourcesConfig {
            remote_slot_ids: vec![5],
            ..ResourcesConfig::default()
        },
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
        ci.clone(),
        store,
    );

    orch.tick(1_000, true).await.unwrap();

    let started =
        ci.0.lock()
            .unwrap()
            .iter()
            .map(|s| (s.slot, s.batch_id))
            .collect();
    RemoteAssemblyOutcome {
        regen_ran: regen_ran.exists(),
        regen_dirs: std::fs::read_dir(git.slots_dir())
            .map(|rd| {
                rd.flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .filter(|n| n.starts_with("regen-"))
                    .collect()
            })
            .unwrap_or_default(),
        started,
        rejected: forge.rejections().iter().map(|(pr, _)| *pr).collect(),
    }
}

#[tokio::test]
async fn all_remote_slots_never_run_regenerate_and_never_wedge_assembly() {
    let out = assemble_on_remote_slot(None).await;
    assert!(
        !out.regen_ran,
        "regenerate must never borrow a remote slot id"
    );
    assert!(
        out.regen_dirs.is_empty(),
        "regen worktree for a remote slot: {:?}",
        out.regen_dirs
    );
    // No local slot can ever host `regenerate`: the conflict rejects normally instead of
    // failing assembly transiently forever, and the clean PR still runs.
    assert_eq!(
        out.started.len(),
        1,
        "clean PR must be dispatched: {:?}",
        out.started
    );
    assert_eq!(out.started[0].0, 5);
    assert_eq!(
        out.rejected,
        vec![2],
        "unresolvable lockfile conflict must reject PR 2"
    );
}

#[tokio::test]
async fn remote_batch_slot_borrows_an_idle_local_slot_for_regenerate() {
    let out = assemble_on_remote_slot(Some(0)).await;
    assert!(out.regen_ran);
    assert_eq!(
        out.regen_dirs,
        vec!["regen-0".to_owned()],
        "regenerate must run in a real local slot's worktree, never `regen-<remote id>`"
    );
    assert_eq!(out.started.len(), 1, "{:?}", out.started);
    assert_eq!(out.started[0].0, 5);
    assert!(out.rejected.is_empty(), "{:?}", out.rejected);
}
