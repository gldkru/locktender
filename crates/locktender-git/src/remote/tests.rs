use locktender_core::CommitSha;
use tempfile::TempDir;

use super::FastForwardOutcome;
use crate::engine::GitEngine;
use crate::error::GitError;
use crate::test_fixture::run_git;

#[test]
fn merge_tree_unknown_oid_errors_and_cas_push_rejects_rewound_target_branch() {
    let tmp = TempDir::new().unwrap();
    let origin = tmp.path().join("origin.git");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    run_git(
        tmp.path(),
        &[
            "init",
            "--bare",
            "--initial-branch=develop",
            origin.to_str().unwrap(),
        ],
    );
    run_git(&work, &["init", "--initial-branch=develop"]);
    run_git(&work, &["config", "user.name", "Test"]);
    run_git(&work, &["config", "user.email", "test@local"]);
    run_git(
        &work,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );

    std::fs::write(work.join("app.txt"), "v1\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "c1"]);
    let c1 = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));

    std::fs::write(work.join("app.txt"), "v2\n").unwrap();
    run_git(&work, &["commit", "-am", "c2"]);
    let c2 = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "develop"]);

    std::fs::write(work.join("app.txt"), "v3\n").unwrap();
    run_git(&work, &["commit", "-am", "c3"]);
    let c3 = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "HEAD:refs/heads/feat-3"]);

    let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
    engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
    engine.fetch_origin_for_branch("develop", &[]).unwrap();

    // 1. Custom `target_branch` (`develop`) mirrored onto `refs/heads/develop`:
    assert_eq!(engine.rev_parse("refs/heads/develop").unwrap(), c2);

    // 2. Unfetched / unknown SHA MUST return `Err(GitError::CommandFailed)`, NEVER `Conflicted`!
    let missing = CommitSha("deadbeefdeadbeefdeadbeefdeadbeefdeadbeef".into());
    let err = engine.check_merge_tree(&c2, &missing);
    assert!(
        matches!(err, Err(GitError::CommandFailed { .. })),
        "missing commit OID must return GitError::CommandFailed, got {err:?}"
    );

    // 3. True Atomic CAS: if an admin force-rewinds `origin/develop` backwards from `c2` to `c1`,
    //    `fast_forward_remote(expected_base = c2, new_tip = c3)` MUST reject (`stale info`)
    //    instead of silently re-introducing reverted `c2`!
    run_git(
        &work,
        &[
            "push",
            "--force",
            "origin",
            &format!("{}:refs/heads/develop", c1.as_str()),
        ],
    );
    let rewound_cas = engine.fast_forward_remote(&c2, &c3, "develop").unwrap();
    assert!(
        matches!(
            rewound_cas,
            FastForwardOutcome::RejectedNonFastForward { .. }
        ),
        "CAS push must reject when remote was rewound from expected_base c2 to c1, got {rewound_cas:?}"
    );
    assert_eq!(
        run_git(&origin, &["rev-parse", "refs/heads/develop"]),
        c1.as_str(),
        "origin/develop must remain at c1 after CAS rejection"
    );

    // Once expected_base matches `c1`, CAS fast-forward advances cleanly!
    let ok_cas = engine.fast_forward_remote(&c1, &c3, "develop").unwrap();
    assert_eq!(ok_cas, FastForwardOutcome::Updated);
}
