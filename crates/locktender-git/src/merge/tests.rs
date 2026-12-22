use locktender_core::{CandidatePr, CommitSha, MergeStrategy, Priority, SlotWarmth};
use tempfile::TempDir;

use crate::engine::GitEngine;
use crate::remote::FastForwardOutcome;
use crate::test_fixture::run_git;

#[test]
fn builds_no_ff_chain_and_ejects_conflicting_pr_without_worktree() {
    let tmp = TempDir::new().unwrap();
    let origin = tmp.path().join("origin.git");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
    run_git(&work, &["init", "-b", "main"]);
    run_git(
        &work,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );

    std::fs::write(work.join("shared.txt"), "base-line\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "initial"]);
    let main_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "main"]);

    // PR #1 modifies shared.txt cleanly.
    run_git(&work, &["checkout", "-b", "pr-1", main_sha.as_str()]);
    std::fs::write(work.join("shared.txt"), "pr-1-line\n").unwrap();
    run_git(&work, &["commit", "-am", "pr 1"]);
    let pr1_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "pr-1"]);

    // PR #2 conflicts on shared.txt with PR #1.
    run_git(&work, &["checkout", "-b", "pr-2", main_sha.as_str()]);
    std::fs::write(work.join("shared.txt"), "pr-2-conflicting-line\n").unwrap();
    run_git(&work, &["commit", "-am", "pr 2"]);
    let pr2_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "pr-2"]);

    // PR #3 touches a distinct file and merges cleanly after PR #1!
    run_git(&work, &["checkout", "-b", "pr-3", main_sha.as_str()]);
    std::fs::write(work.join("feature.txt"), "pr-3-clean\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "pr 3"]);
    let pr3_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "pr-3"]);

    let mirror_bare = tmp.path().join("mirror.git");
    let engine = GitEngine::new(&mirror_bare, tmp.path().join("slots"));
    engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
    engine.fetch_origin().unwrap();

    let candidates = vec![
        CandidatePr {
            number: 1,
            title: "First".into(),
            head_sha: pr1_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 10,
            scope: None,
            author: None,
            is_fork: false,
        },
        CandidatePr {
            number: 2,
            title: "Conflicting".into(),
            head_sha: pr2_sha,
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 20,
            scope: None,
            author: None,
            is_fork: false,
        },
        CandidatePr {
            number: 3,
            title: "Third".into(),
            head_sha: pr3_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 30,
            scope: None,
            author: None,
            is_fork: false,
        },
    ];

    let res = engine
        .build_no_ff_chain_up_to(1, &main_sha, &candidates, 2)
        .unwrap();
    assert_eq!(res.included_prs, vec![1, 3]);
    assert!(res.noop_prs.is_empty());

    // Re-merging PR #1 onto `res.tip_sha` (which already contains PR #1's exact tree delta)
    // must be pruned as a no-op (`merged_tree == base_tree`) with zero extra merge commits!
    let noop_res = engine
        .build_no_ff_chain_up_to(99, &res.tip_sha, &[candidates[0].clone()], 2)
        .unwrap();
    assert!(noop_res.included_prs.is_empty());
    assert_eq!(noop_res.noop_prs, vec![1]);
    assert_eq!(noop_res.tip_sha, res.tip_sha);
    assert_eq!(res.rejected_conflicts.len(), 1);
    assert_eq!(res.rejected_conflicts[0].0, 2);
    assert_eq!(res.rejected_conflicts[0].1, vec!["shared.txt".to_string()]);
    assert!(engine.is_ancestor(&pr1_sha, &res.tip_sha).unwrap());
    assert!(engine.is_ancestor(&pr3_sha, &res.tip_sha).unwrap());

    // Before slot-0 exists or before `target/` is populated, slot warmth is objectively Cold.
    assert_eq!(
        engine.inspect_slot_warmth(0, &["target".into()]),
        SlotWarmth::Cold
    );

    // Prepare warm slot-0 with a preserved cache dir + stray untracked file.
    let slot0 = engine
        .prepare_slot_worktree(0, &res.tip_sha, &["target".into()])
        .unwrap();
    assert_eq!(
        engine.inspect_slot_warmth(0, &["target".into()]),
        SlotWarmth::Cold
    );
    assert_eq!(
        std::fs::read_to_string(slot0.join("feature.txt")).unwrap(),
        "pr-3-clean\n"
    );
    std::fs::create_dir_all(slot0.join("target")).unwrap();
    std::fs::write(slot0.join("target/warm.bin"), "cached").unwrap();
    assert_eq!(
        engine.inspect_slot_warmth(0, &["target".into()]),
        SlotWarmth::Warm
    );
    std::fs::write(slot0.join("stray.tmp"), "dirty").unwrap();

    // Re-checkout slot-0 back to main_sha: warm cache survives, stray file is cleaned!
    engine
        .prepare_slot_worktree(0, &main_sha, &["target".into()])
        .unwrap();
    assert!(slot0.join("target/warm.bin").exists());
    assert!(!slot0.join("stray.tmp").exists());

    // Atomic fast-forward succeeds when origin/main == main_sha.
    assert_eq!(
        engine
            .fast_forward_remote(&main_sha, &res.tip_sha, "main")
            .unwrap(),
        FastForwardOutcome::Updated
    );

    // If origin/main already advanced, a concurrent batch built on old `main_sha` is rejected atomically!
    let stale_batch = engine
        .build_no_ff_chain(2, &main_sha, &[candidates[2].clone()])
        .unwrap();
    let ff_res = engine
        .fast_forward_remote(&main_sha, &stale_batch.tip_sha, "main")
        .unwrap();
    assert!(matches!(
        ff_res,
        FastForwardOutcome::RejectedNonFastForward { .. }
    ));
}

#[test]
fn builds_squash_and_linear_rebase_chains_and_rolls_back_conflicts() {
    let tmp = TempDir::new().unwrap();
    let origin = tmp.path().join("origin.git");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
    run_git(&work, &["init", "-b", "main"]);
    run_git(
        &work,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );

    std::fs::write(work.join("base.txt"), "v0\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "init"]);
    let main_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "main"]);

    // PR #1: 2 distinct commits on `go_service.go`
    run_git(&work, &["checkout", "-b", "pr-1", main_sha.as_str()]);
    std::fs::write(work.join("go_service.go"), "package main\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "feat(go): add package"]);
    std::fs::write(work.join("go_service.go"), "package main\nfunc Run() {}\n").unwrap();
    run_git(&work, &["commit", "-am", "feat(go): add Run"]);
    let pr1_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "pr-1"]);

    // PR #2: 2 commits where the 2nd commit conflicts with PR #1 on `go_service.go`!
    run_git(&work, &["checkout", "-b", "pr-2", main_sha.as_str()]);
    std::fs::write(work.join("uncommitted_by_conflict.py"), "x = 1\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "feat(py): clean first commit"]);
    std::fs::write(work.join("go_service.go"), "package conflicting\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(
        &work,
        &["commit", "-m", "feat(go): conflicting second commit"],
    );
    let pr2_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "pr-2"]);

    // PR #3: 1 commit on `py_worker.py`
    run_git(&work, &["checkout", "-b", "pr-3", main_sha.as_str()]);
    std::fs::write(work.join("py_worker.py"), "def handle(): return True\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "feat(py): add worker"]);
    let pr3_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "pr-3"]);

    let engine = GitEngine::new(tmp.path().join("mirror.git"), tmp.path().join("slots"));
    engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
    engine.fetch_origin().unwrap();

    let candidates = vec![
        CandidatePr {
            number: 1,
            title: "Go Service".into(),
            head_sha: pr1_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 10,
            scope: None,
            author: None,
            is_fork: false,
        },
        CandidatePr {
            number: 2,
            title: "Conflicting Multi-Commit".into(),
            head_sha: pr2_sha,
            priority: Priority::P2,
            changed_files_count: 2,
            enqueued_at: 20,
            scope: None,
            author: None,
            is_fork: false,
        },
        CandidatePr {
            number: 3,
            title: "Python Worker".into(),
            head_sha: pr3_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: 30,
            scope: None,
            author: None,
            is_fork: false,
        },
    ];

    // 1. Squash strategy: produces exactly 2 linear single-parent commits (`main -> S1 -> S3`), zero merge commits!
    let sq = engine
        .build_batch_chain_up_to(10, &main_sha, &candidates, 4, MergeStrategy::Squash)
        .unwrap();
    assert_eq!(sq.included_prs, vec![1, 3]);
    assert_eq!(sq.rejected_conflicts.len(), 1);
    assert_eq!(sq.rejected_conflicts[0].0, 2);
    assert!(!engine.is_ancestor(&pr1_sha, &sq.tip_sha).unwrap());
    let sq_merges = engine
        .run_bare(&[
            "rev-list",
            "--merges",
            &format!("{}..{}", main_sha.as_str(), sq.tip_sha.as_str()),
        ])
        .unwrap();
    assert!(
        sq_merges.trim().is_empty(),
        "squash chain must have 0 merge commits"
    );
    let sq_count: usize = engine
        .run_bare(&[
            "rev-list",
            "--count",
            &format!("{}..{}", main_sha.as_str(), sq.tip_sha.as_str()),
        ])
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(sq_count, 2);

    // 2. Rebase strategy: replays PR #1's 2 commits + rolls back PR #2's partial 1st commit when its 2nd conflicts + replays PR #3's 1 commit = 3 linear commits!
    let rb = engine
        .build_batch_chain_up_to(11, &main_sha, &candidates, 4, MergeStrategy::Rebase)
        .unwrap();
    assert_eq!(rb.included_prs, vec![1, 3]);
    assert_eq!(rb.rejected_conflicts.len(), 1);
    assert_eq!(rb.rejected_conflicts[0].0, 2);
    let rb_count: usize = engine
        .run_bare(&[
            "rev-list",
            "--count",
            &format!("{}..{}", main_sha.as_str(), rb.tip_sha.as_str()),
        ])
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_eq!(rb_count, 3);
    let rb_files = engine.changed_files(&main_sha, &rb.tip_sha).unwrap();
    assert!(rb_files.contains("go_service.go"));
    assert!(rb_files.contains("py_worker.py"));
    assert!(
        !rb_files.contains("uncommitted_by_conflict.py"),
        "partial commit from conflicting PR #2 must be rolled back atomically"
    );
}
