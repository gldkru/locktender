use super::GitError;
use crate::test_fixture::{cand, lockfile_conflict_fixture, run_git};
use locktender_core::{CommitSha, MergeStrategy};

#[test]
fn merge_base_without_common_ancestor_is_permanent_but_fetch_races_stay_transient() {
    let failed = |cmd: &str, code: i32, stderr: &str| GitError::CommandFailed {
        cmd: cmd.into(),
        code: Some(code),
        stderr: stderr.into(),
    };
    assert!(
        failed("git --git-dir=/srv/bare.git merge-base aaa bbb", 1, "")
            .is_permanent_assembly_error()
    );
    assert!(
        !failed(
            "git --git-dir=/srv/bare.git merge-base aaa bbb",
            128,
            "fatal: Not a valid commit name bbb"
        )
        .is_permanent_assembly_error()
    );
    assert!(
        !failed("git --git-dir=/srv/bare.git merge-tree a b", 1, "").is_permanent_assembly_error()
    );
    assert!(
        !failed(
            "git merge-tree a b",
            1,
            "merge: deadbeef - not something we can merge"
        )
        .is_permanent_assembly_error()
    );
    assert!(
        !failed("git rev-parse x", 128, "fatal: bad object deadbeef").is_permanent_assembly_error()
    );

    // Real unrelated history under `rebase` (merge-base exits 1 with empty stderr).
    let fx = lockfile_conflict_fixture();
    run_git(&fx.work, &["checkout", "-q", "--orphan", "orphan"]);
    run_git(&fx.work, &["rm", "-rfq", "."]);
    std::fs::write(fx.work.join("o.txt"), "o\n").unwrap();
    run_git(&fx.work, &["add", "."]);
    run_git(&fx.work, &["commit", "-qm", "orphan"]);
    let orphan = CommitSha(run_git(&fx.work, &["rev-parse", "HEAD"]));
    run_git(
        &fx.work,
        &["push", "-q", fx.origin.to_str().unwrap(), "orphan"],
    );
    fx.engine.fetch_origin().unwrap();
    let err = fx
        .engine
        .build_batch_chain_up_to(
            1,
            &fx.head_main,
            &[cand(9, &orphan, false)],
            4,
            MergeStrategy::Rebase,
        )
        .expect_err("unrelated history cannot be rebased");
    assert!(err.is_permanent_assembly_error(), "{err:?}");
}
