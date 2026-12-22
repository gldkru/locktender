//! Repository fixtures and builders shared by the test modules of this crate.

use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::TempDir;

use locktender_core::{
    CandidatePr, CommitSha, ConflictResolveStrategy, ConflictResolverRule, PrNumber, Priority,
};

use crate::engine::GitEngine;
use crate::resolve::ConflictResolveContext;

pub(super) fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        // Fixture repos must not pick up machine-wide config (CI images install git-lfs
        // system-wide, which turns the planted `filter=lfs` fixture into real LFS pushes).
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "test")
        .env("GIT_AUTHOR_EMAIL", "test@localhost")
        .env("GIT_COMMITTER_NAME", "test")
        .env("GIT_COMMITTER_EMAIL", "test@localhost")
        .args(args)
        .output()
        .expect("git invocation");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// `main` rewrote `deps.lock` and deleted `gone.txt` after `base`; open branches:
/// - `fork_a`: clean change to `a.txt` (from a fork),
/// - `pr_b`: same-repo change to `deps.lock` (conflicts with `main`),
/// - `pr_c`: edits `gone.txt` (modify/delete conflict with `main`) and adds `c.txt`.
pub(super) struct LockFixture {
    pub(super) tmp: TempDir,
    pub(super) work: PathBuf,
    pub(super) origin: PathBuf,
    pub(super) engine: GitEngine,
    pub(super) head_main: CommitSha,
    pub(super) fork_a: CommitSha,
    pub(super) pr_b: CommitSha,
    pub(super) pr_c: CommitSha,
}

pub(super) fn lockfile_conflict_fixture() -> LockFixture {
    let tmp = TempDir::new().unwrap();
    let origin = tmp.path().join("origin.git");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    run_git(
        tmp.path(),
        &[
            "init",
            "--bare",
            "--initial-branch=main",
            origin.to_str().unwrap(),
        ],
    );
    run_git(&work, &["init", "--initial-branch=main"]);
    run_git(
        &work,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );

    std::fs::write(work.join("deps.lock"), "LOCK:v0\n").unwrap();
    std::fs::write(work.join("a.txt"), "a0\n").unwrap();
    std::fs::write(work.join("src_core.rs"), "core0\n").unwrap();
    std::fs::write(work.join("gone.txt"), "keep\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "base"]);
    let base = run_git(&work, &["rev-parse", "HEAD"]);

    std::fs::write(work.join("deps.lock"), "LOCK:main\n").unwrap();
    run_git(&work, &["rm", "-q", "gone.txt"]);
    run_git(&work, &["commit", "-qam", "main: relock + drop gone.txt"]);
    let head_main = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "-q", "origin", "main"]);

    let branch = |name: &str, edit: &dyn Fn(&Path)| {
        run_git(&work, &["checkout", "-qB", name, &base]);
        edit(&work);
        run_git(&work, &["add", "-A"]);
        run_git(&work, &["commit", "-qm", name]);
        run_git(&work, &["push", "-q", "origin", name]);
        CommitSha(run_git(&work, &["rev-parse", "HEAD"]))
    };
    let fork_a = branch("fork-a", &|w| {
        std::fs::write(w.join("a.txt"), "a-fork\n").unwrap()
    });
    let pr_b = branch("pr-b", &|w| {
        std::fs::write(w.join("deps.lock"), "LOCK:b\n").unwrap()
    });
    let pr_c = branch("pr-c", &|w| {
        std::fs::write(w.join("gone.txt"), "edited by pr-c\n").unwrap();
        std::fs::write(w.join("c.txt"), "c\n").unwrap();
    });

    let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
    engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
    engine.fetch_origin().unwrap();
    LockFixture {
        tmp,
        work,
        origin,
        engine,
        head_main,
        fork_a,
        pr_b,
        pr_c,
    }
}

pub(super) fn cand(number: PrNumber, head_sha: &CommitSha, is_fork: bool) -> CandidatePr {
    CandidatePr {
        number,
        title: format!("pr-{number}"),
        head_sha: head_sha.clone(),
        priority: Priority::P2,
        changed_files_count: 1,
        enqueued_at: number,
        scope: None,
        author: None,
        is_fork,
    }
}

pub(super) fn lock_regen_rule(cmd: String) -> ConflictResolverRule {
    ConflictResolverRule {
        name: "lock-regen".into(),
        paths: vec!["deps.lock".into()],
        strategy: ConflictResolveStrategy::Regenerate,
        cmd: Some(cmd),
        timeout_secs: 10,
    }
}

pub(super) fn slot0_ctx(
    resolvers: &[ConflictResolverRule],
    trusted_base: bool,
) -> ConflictResolveContext<'_> {
    ConflictResolveContext {
        resolvers,
        work_slot: Some(0),
        ci_slot: Some(0),
        preserve_caches: &[],
        sandbox: None,
        trusted_base,
    }
}

pub(super) fn write_executable(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}
