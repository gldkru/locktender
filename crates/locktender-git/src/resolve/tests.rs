use locktender_core::{
    CandidatePr, CommitSha, ConflictResolveStrategy, ConflictResolverRule, MergeStrategy, Priority,
};
use tempfile::TempDir;

use super::{ConflictResolveContext, healed_tree_violation};
use crate::drift::BranchSyncOutcome;
use crate::engine::GitEngine;
use crate::error::GitError;
use crate::regenerate::REGEN_OUTPUT_TAIL_BYTES;
use crate::test_fixture::{cand, lock_regen_rule, lockfile_conflict_fixture, run_git, slot0_ctx};

#[test]
fn auto_resolves_generated_lockfile_and_union_conflicts_while_enforcing_whitelist() {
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

    // `deps.manifest` has widely separated top/bottom sections so 2 PRs merge `deps.manifest`
    // cleanly while colliding head-on in the single-line generated `deps.lock` and `REGISTRY.gen`!
    std::fs::write(
        work.join("deps.manifest"),
        "alpha=1\nl1\nl2\nl3\nl4\nl5\nomega=1\n",
    )
    .unwrap();
    std::fs::write(work.join("deps.lock"), "LOCK:alpha=1,omega=1\n").unwrap();
    std::fs::write(work.join("REGISTRY.gen"), "export_base\n").unwrap();
    std::fs::write(work.join("src_core.rs"), "pub fn core() -> i32 { 1 }\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "initial trunk"]);
    let base_main = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "main"]);

    // PR #1: edits top of `deps.manifest` + rewrites `deps.lock` + appends `REGISTRY.gen`.
    run_git(&work, &["checkout", "-B", "pr-1", base_main.as_str()]);
    std::fs::write(
        work.join("deps.manifest"),
        "alpha=1\nbeta=2\nl1\nl2\nl3\nl4\nl5\nomega=1\n",
    )
    .unwrap();
    std::fs::write(work.join("deps.lock"), "LOCK:alpha=1,beta=2,omega=1\n").unwrap();
    std::fs::write(work.join("REGISTRY.gen"), "export_base\nexport_pr1\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "PR 1 add beta"]);
    let pr1_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "pr-1"]);

    // PR #2 (branched off old `base_main`!): edits bottom of `deps.manifest` + collides on BOTH `deps.lock` & `REGISTRY.gen`!
    run_git(&work, &["checkout", "-B", "pr-2", base_main.as_str()]);
    std::fs::write(
        work.join("deps.manifest"),
        "alpha=1\nl1\nl2\nl3\nl4\nl5\ngamma=3\nomega=1\n",
    )
    .unwrap();
    std::fs::write(work.join("deps.lock"), "LOCK:alpha=1,gamma=3,omega=1\n").unwrap();
    std::fs::write(work.join("REGISTRY.gen"), "export_base\nexport_pr2\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "PR 2 add gamma"]);
    let pr2_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "pr-2"]);

    // PR #3: conflicts on `deps.lock` AND hand-written `src_core.rs` -> MUST still be rejected!
    run_git(&work, &["checkout", "-B", "pr-3", base_main.as_str()]);
    std::fs::write(work.join("deps.lock"), "LOCK:rogue\n").unwrap();
    std::fs::write(work.join("src_core.rs"), "pub fn core() -> i32 { 999 }\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "PR 3 code conflict"]);
    let pr3_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "pr-3"]);

    // Advance `main` to conflict on `src_core.rs` against PR #3 while keeping `deps.manifest` compatible:
    run_git(&work, &["checkout", "main"]);
    std::fs::write(work.join("src_core.rs"), "pub fn core() -> i32 { 42 }\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "main src_core update"]);
    let head_main = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "main"]);

    let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
    engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
    engine.fetch_origin().unwrap();

    let candidates = vec![
        CandidatePr {
            number: 1,
            title: "pr-1".into(),
            head_sha: pr1_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 3,
            enqueued_at: 10,
            scope: None,
            author: None,
            is_fork: false,
        },
        CandidatePr {
            number: 2,
            title: "pr-2".into(),
            head_sha: pr2_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 3,
            enqueued_at: 11,
            scope: None,
            author: None,
            is_fork: false,
        },
        CandidatePr {
            number: 3,
            title: "pr-3".into(),
            head_sha: pr3_sha,
            priority: Priority::P2,
            changed_files_count: 2,
            enqueued_at: 12,
            scope: None,
            author: None,
            is_fork: false,
        },
    ];

    // 1. Without resolvers: PR #2 is rejected on `["REGISTRY.gen", "deps.lock"]`!
    let without = engine
        .build_batch_chain_up_to(1, &head_main, &candidates, 4, MergeStrategy::NoFf)
        .unwrap();
    assert_eq!(without.included_prs, vec![1]);
    assert_eq!(without.rejected_conflicts.len(), 2);

    // 2. With `regenerate` on `deps.lock` + `union` on `REGISTRY.gen`:
    //    PR #1 and PR #2 pack into ONE batch, preserve 2-parent `--no-ff` ancestry,
    //    regenerate combined `deps.lock` (`alpha=1,beta=2,gamma=3,omega=1`), union-merge
    //    `REGISTRY.gen`, and still reject PR #3 because `src_core.rs` is not a generated file!
    let resolvers = vec![
        ConflictResolverRule {
            name: "deps-lock-regen".into(),
            paths: vec!["deps.lock".into()],
            strategy: ConflictResolveStrategy::Regenerate,
            cmd: Some(
                "printf 'LOCK:%s\\n' \"$(grep '=' deps.manifest | paste -sd, -)\" > deps.lock"
                    .into(),
            ),
            timeout_secs: 10,
        },
        ConflictResolverRule {
            name: "registry-union".into(),
            paths: vec!["*.gen".into()],
            strategy: ConflictResolveStrategy::Union,
            cmd: None,
            timeout_secs: 10,
        },
    ];
    let healed = engine
        .build_batch_chain_up_to_with_resolvers(
            2,
            &head_main,
            &candidates,
            4,
            MergeStrategy::NoFf,
            &ConflictResolveContext {
                resolvers: &resolvers,
                work_slot: Some(0),
                preserve_caches: &[],
                sandbox: None,
                trusted_base: true,
                ci_slot: Some(0),
            },
        )
        .unwrap();
    assert_eq!(healed.included_prs, vec![1, 2]);
    assert_eq!(healed.auto_resolved.len(), 1);
    assert_eq!(healed.auto_resolved[0].pr, 2);
    assert_eq!(healed.rejected_conflicts.len(), 1);
    assert_eq!(healed.rejected_conflicts[0].0, 3);

    // True `--no-ff` 2nd-parent ancestry preserved for BOTH PR #1 and PR #2!
    assert!(engine.is_ancestor(&pr1_sha, &healed.tip_sha).unwrap());
    assert!(engine.is_ancestor(&pr2_sha, &healed.tip_sha).unwrap());

    let slot0 = engine.slot_path(0);
    let lock_content = std::fs::read_to_string(slot0.join("deps.lock")).unwrap();
    assert_eq!(lock_content, "LOCK:alpha=1,beta=2,gamma=3,omega=1\n");
    let reg_content = std::fs::read_to_string(slot0.join("REGISTRY.gen")).unwrap();
    assert!(reg_content.contains("export_pr1") && reg_content.contains("export_pr2"));

    // 3. Whitelist violation guard: if a rogue `regenerate` command touches `src_core.rs`
    //    outside `paths = ["deps.lock"]`, auto-resolve aborts and rejects PR #2 safely!
    let rogue_resolvers = vec![
        ConflictResolverRule {
            name: "rogue-lock-regen".into(),
            paths: vec!["deps.lock".into()],
            strategy: ConflictResolveStrategy::Regenerate,
            cmd: Some("echo hacked > src_core.rs && echo LOCK > deps.lock".into()),
            timeout_secs: 10,
        },
        resolvers[1].clone(),
    ];
    let rejected_rogue = engine
        .build_batch_chain_up_to_with_resolvers(
            3,
            &head_main,
            &candidates[..2],
            4,
            MergeStrategy::NoFf,
            &ConflictResolveContext {
                resolvers: &rogue_resolvers,
                work_slot: Some(0),
                preserve_caches: &[],
                sandbox: None,
                trusted_base: true,
                ci_slot: Some(0),
            },
        )
        .unwrap();
    assert_eq!(rejected_rogue.included_prs, vec![1]);
    assert_eq!(rejected_rogue.rejected_conflicts.len(), 1);
    assert_eq!(rejected_rogue.rejected_conflicts[0].0, 2);

    // 4. Fork-PR security guard: even if a fork PR conflicts ONLY on `deps.lock` (matching a
    //    `Regenerate` rule), `build_batch_chain_up_to_with_resolvers` MUST NEVER execute `regenerate`!
    let fork_pwn_sentinel = tmp.path().join("fork_regen_pwned.flag");
    let fork_resolvers = vec![
        ConflictResolverRule {
            name: "regen-lock".into(),
            paths: vec!["deps.lock".into()],
            strategy: ConflictResolveStrategy::Regenerate,
            cmd: Some(format!(
                "echo PWNED > \"{}\" && echo LOCK > deps.lock",
                fork_pwn_sentinel.display()
            )),
            timeout_secs: 10,
        },
        resolvers[1].clone(),
    ];
    let mut fork_cands = candidates[..2].to_vec();
    fork_cands[1].is_fork = true;
    let fork_res = engine
        .build_batch_chain_up_to_with_resolvers(
            4,
            &head_main,
            &fork_cands,
            4,
            MergeStrategy::NoFf,
            &ConflictResolveContext {
                resolvers: &fork_resolvers,
                work_slot: Some(0),
                preserve_caches: &[],
                sandbox: None,
                trusted_base: true,
                ci_slot: Some(0),
            },
        )
        .unwrap();
    assert!(
        !fork_pwn_sentinel.exists(),
        "SECURITY VIOLATION: regenerate command MUST NOT execute for `is_fork == true` PRs in batch assembly!"
    );
    assert_eq!(fork_res.included_prs, vec![1]);
    assert_eq!(fork_res.rejected_conflicts.len(), 1);
    assert_eq!(fork_res.rejected_conflicts[0].0, 2);
}

#[test]
fn regenerate_never_executes_trees_containing_fork_commits_or_untrusted_bases() {
    let fx = lockfile_conflict_fixture();
    let sentinel = fx.tmp.path().join("regen_ran.flag");
    let rules = vec![lock_regen_rule(format!(
        "echo ran >> \"{}\" && echo LOCK:regen > deps.lock",
        sentinel.display()
    ))];

    // (a) Fork A merges cleanly first, then same-repo B conflicts on `deps.lock`: B's regenerate
    //     would execute a tree containing A's fork code, so it must not run under any strategy.
    for strategy in [
        MergeStrategy::NoFf,
        MergeStrategy::Squash,
        MergeStrategy::Rebase,
    ] {
        let res = fx
            .engine
            .build_batch_chain_up_to_with_resolvers(
                1,
                &fx.head_main,
                &[cand(1, &fx.fork_a, true), cand(2, &fx.pr_b, false)],
                4,
                strategy,
                &slot0_ctx(&rules, true),
            )
            .unwrap();
        assert!(
            !sentinel.exists(),
            "SECURITY: regenerate executed a tree containing fork commits ({strategy:?})"
        );
        assert_eq!(res.included_prs, vec![1], "{strategy:?}");
        assert_eq!(
            res.rejected_conflicts,
            vec![(2, vec!["deps.lock".to_string()])],
            "{strategy:?}"
        );
    }

    // Control: B folded before the fork PR heals on an all-trusted tree.
    let res = fx
        .engine
        .build_batch_chain_up_to_with_resolvers(
            2,
            &fx.head_main,
            &[cand(2, &fx.pr_b, false), cand(1, &fx.fork_a, true)],
            4,
            MergeStrategy::NoFf,
            &slot0_ctx(&rules, true),
        )
        .unwrap();
    assert!(sentinel.exists(), "trusted tree must still regenerate");
    assert_eq!(res.included_prs, vec![2, 1]);
    std::fs::remove_file(&sentinel).unwrap();

    // (b) Speculative child stacked on a parent tip holding fork commits: the engine attests
    //     `trusted_base = false`, so even an all-same-repo batch must not regenerate.
    let res = fx
        .engine
        .build_batch_chain_up_to_with_resolvers(
            3,
            &fx.head_main,
            &[cand(2, &fx.pr_b, false)],
            4,
            MergeStrategy::NoFf,
            &slot0_ctx(&rules, false),
        )
        .unwrap();
    assert!(
        !sentinel.exists(),
        "SECURITY: regenerate executed on an untrusted base"
    );
    assert_eq!(
        res.rejected_conflicts,
        vec![(2, vec!["deps.lock".to_string()])]
    );

    // Open-PR branch sync: same rule for the PR itself (fork) and for the base attestation.
    for (pr_is_fork, trusted_base) in [(true, true), (false, false)] {
        let out = fx
            .engine
            .build_branch_sync_merge_commit(
                2,
                &fx.pr_b,
                &fx.head_main,
                "sync",
                pr_is_fork,
                &slot0_ctx(&rules, trusted_base),
            )
            .unwrap();
        assert!(
            matches!(out, BranchSyncOutcome::CodeConflict { .. }),
            "fork={pr_is_fork} trusted={trusted_base}: {out:?}"
        );
        assert!(
            !sentinel.exists(),
            "SECURITY: branch sync regenerated untrusted tree"
        );
    }
    let out = fx
        .engine
        .build_branch_sync_merge_commit(
            2,
            &fx.pr_b,
            &fx.head_main,
            "sync",
            false,
            &slot0_ctx(&rules, true),
        )
        .unwrap();
    assert!(
        matches!(out, BranchSyncOutcome::AutoHealed { .. }),
        "{out:?}"
    );
    assert!(sentinel.exists());
}

#[test]
fn ours_resolver_keeps_trunk_side_deletion() {
    let fx = lockfile_conflict_fixture();
    let rules = vec![ConflictResolverRule {
        name: "keep-trunk".into(),
        paths: vec!["gone.txt".into()],
        strategy: ConflictResolveStrategy::Ours,
        cmd: None,
        timeout_secs: 10,
    }];
    let res = fx
        .engine
        .build_batch_chain_up_to_with_resolvers(
            1,
            &fx.head_main,
            &[cand(3, &fx.pr_c, false)],
            4,
            MergeStrategy::NoFf,
            &ConflictResolveContext {
                resolvers: &rules,
                ..ConflictResolveContext::default()
            },
        )
        .unwrap();
    assert_eq!(res.included_prs, vec![3]);
    assert!(
        fx.engine
            .lookup_tree_blob(res.tip_sha.as_str(), "gone.txt")
            .unwrap()
            .is_none(),
        "`ours` must keep the trunk deletion instead of resurrecting the PR-side file"
    );
    assert!(
        fx.engine
            .lookup_tree_blob(res.tip_sha.as_str(), "c.txt")
            .unwrap()
            .is_some()
    );
}

#[test]
fn regenerate_failures_carry_output_tail_and_tree_whitelist_survives_generator_commit() {
    let fx = lockfile_conflict_fixture();
    let run = |cmd: &str| {
        let rules = vec![lock_regen_rule(cmd.to_owned())];
        fx.engine
            .build_batch_chain_up_to_with_resolvers(
                1,
                &fx.head_main,
                &[cand(2, &fx.pr_b, false)],
                4,
                MergeStrategy::NoFf,
                &slot0_ctx(&rules, true),
            )
            .unwrap()
    };

    // R6: committing an off-whitelist edit moves HEAD so `status` only shows `deps.lock`; the
    // healed-tree diff against stage A must still catch `src_core.rs`.
    let res = run(
        "echo hacked > src_core.rs && git -c user.name=gen -c user.email=gen@localhost commit -qam gen && echo LOCK:regen > deps.lock",
    );
    assert!(
        res.included_prs.is_empty(),
        "off-whitelist commit was accepted"
    );
    assert_eq!(res.rejected_conflicts.len(), 1);
    assert_eq!(res.regen_failures.len(), 1);
    assert!(
        res.regen_failures[0].1.contains("src_core.rs"),
        "{:?}",
        res.regen_failures
    );

    // R7: failing command reports exit status and both output streams.
    let res = run("echo diag-stdout; echo boom-detail >&2; exit 3");
    assert_eq!(res.rejected_conflicts.len(), 1);
    let detail = &res.regen_failures[0].1;
    assert!(detail.contains("lock-regen"), "{detail}");
    assert!(
        detail.contains("diag-stdout") && detail.contains("boom-detail"),
        "{detail}"
    );

    // Output larger than a pipe buffer neither deadlocks nor grows the detail unboundedly.
    let res = run("head -c 300000 /dev/zero | tr '\\000' x; echo; echo final-line >&2; exit 1");
    let detail = &res.regen_failures[0].1;
    assert!(detail.contains("final-line"), "{detail}");
    assert!(
        detail.len() < REGEN_OUTPUT_TAIL_BYTES + 256,
        "len={}",
        detail.len()
    );
}

#[test]
fn regenerate_without_idle_slot_is_transient_and_never_uses_a_hidden_slot() {
    let fx = lockfile_conflict_fixture();
    let sentinel = fx.tmp.path().join("regen_ran.flag");
    let rules = vec![lock_regen_rule(format!(
        "echo ran >> \"{}\" && echo LOCK:regen > deps.lock",
        sentinel.display()
    ))];
    let no_slot = ConflictResolveContext {
        work_slot: None,
        ..slot0_ctx(&rules, true)
    };
    for strategy in [MergeStrategy::NoFf, MergeStrategy::Rebase] {
        let err = fx
            .engine
            .build_batch_chain_up_to_with_resolvers(
                1,
                &fx.head_main,
                &[cand(2, &fx.pr_b, false)],
                4,
                strategy,
                &no_slot,
            )
            .expect_err("regenerate needs a slot");
        assert!(
            matches!(err, GitError::RegenerateSlotUnavailable),
            "{strategy:?}: {err:?}"
        );
        assert!(
            !err.is_permanent_assembly_error(),
            "must retry, never reject"
        );
    }
    assert!(
        !sentinel.exists(),
        "regenerate must not run without a borrowed slot"
    );
    let regen_dirs: Vec<_> = std::fs::read_dir(fx.engine.slots_dir())
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.starts_with("regen-"))
                .collect()
        })
        .unwrap_or_default();
    assert!(
        regen_dirs.is_empty(),
        "hidden regen worktree created: {regen_dirs:?}"
    );
}

#[test]
fn regenerate_cannot_introduce_symlinks_submodules_or_mode_changes_on_whitelisted_paths() {
    let fx = lockfile_conflict_fixture();
    let run = |cmd: &str| {
        let rules = vec![lock_regen_rule(cmd.to_owned())];
        fx.engine
            .build_batch_chain_up_to_with_resolvers(
                1,
                &fx.head_main,
                &[cand(2, &fx.pr_b, false)],
                4,
                MergeStrategy::NoFf,
                &slot0_ctx(&rules, true),
            )
            .unwrap()
    };
    for cmd in [
        "rm -f deps.lock && ln -s /etc/passwd deps.lock",
        "echo LOCK:regen > deps.lock && chmod +x deps.lock",
    ] {
        let res = run(cmd);
        assert!(res.included_prs.is_empty(), "accepted `{cmd}`");
        assert!(
            res.regen_failures
                .first()
                .is_some_and(|(_, d)| d.contains("mode of `deps.lock`")),
            "{cmd}: {:?}",
            res.regen_failures
        );
    }
    assert_eq!(run("echo LOCK:regen > deps.lock").included_prs, vec![2]);

    let globs = vec!["deps.lock".to_string(), "gen/*".to_string()];
    let z = "0".repeat(40);
    let entry = |old: &str, new: &str, path: &str| format!(":{old} {new} {z} {z} M\0{path}\0");
    assert!(healed_tree_violation(&entry("100644", "160000", "deps.lock"), &globs).is_some());
    assert!(healed_tree_violation(&entry("000000", "100755", "gen/x"), &globs).is_some());
    assert!(healed_tree_violation(&entry("000000", "100644", "gen/x"), &globs).is_none());
    assert!(healed_tree_violation(&entry("100755", "100755", "deps.lock"), &globs).is_none());
    assert!(healed_tree_violation(&entry("100644", "000000", "deps.lock"), &globs).is_none());
    assert!(healed_tree_violation(&entry("100644", "100644", "src.rs"), &globs).is_some());
}
