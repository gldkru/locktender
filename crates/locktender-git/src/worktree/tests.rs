use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;
use tempfile::TempDir;

use locktender_core::{CommitSha, MergeStrategy};

use super::{CACHE_NS_DIR, CacheNamespace, write_new_nofollow};
use crate::regenerate::run_regen_command_bounded;
use crate::resolve::ConflictResolveContext;
use crate::test_fixture::{
    cand, lock_regen_rule, lockfile_conflict_fixture, run_git, slot0_ctx, write_executable,
};

#[test]
fn host_git_ignores_dot_git_planted_in_slot_by_ci_or_regenerate() {
    let fx = lockfile_conflict_fixture();
    let sentinel = fx.tmp.path().join("fsmonitor_pwned.flag");
    let evil = fx.tmp.path().join("evil.sh");
    write_executable(
        &evil,
        &format!(
            "#!/bin/sh\necho PWNED >> \"{}\"\nexit 1\n",
            sentinel.display()
        ),
    );
    let evil_hooks = fx.tmp.path().join("evil-hooks");
    std::fs::create_dir_all(&evil_hooks).unwrap();
    for hook in [
        "post-checkout",
        "post-index-change",
        "reference-transaction",
    ] {
        std::fs::copy(&evil, evil_hooks.join(hook)).unwrap();
    }
    // What untrusted code with write access to the slot (CI container, regenerate) can do.
    let plant = format!(
        "rm -rf .git && git init -q . && git config core.fsmonitor \"{}\" && git config core.hooksPath \"{}\"",
        evil.display(),
        evil_hooks.display()
    );
    let plant_in = |dir: &Path| {
        let st = Command::new("sh")
            .args(["-c", &plant])
            .current_dir(dir)
            .status()
            .unwrap();
        assert!(st.success());
    };

    let slot = fx
        .engine
        .prepare_slot_worktree(0, &fx.head_main, &[])
        .unwrap();
    plant_in(&slot);

    // Sanity: the planted config is live against naive host git run inside the slot.
    let _ = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(&slot)
        .output()
        .unwrap();
    assert!(
        sentinel.exists(),
        "fixture must reproduce the fsmonitor attack"
    );
    std::fs::remove_file(&sentinel).unwrap();

    // Host git with the explicit admin dir ignores the planted `.git` even before it is restored.
    let admin = fx
        .engine
        .slot_admin_dir(&slot)
        .expect("admin dir via bare.git back-pointer");
    fx.engine
        .run_slot_git(
            &admin,
            &slot,
            &["status", "--porcelain", "-z", "--untracked-files=all"],
        )
        .unwrap();
    assert!(
        !sentinel.exists(),
        "SECURITY: host status executed planted fsmonitor"
    );

    // Next CI run: `prepare_slot_worktree` (checkout + clean) must neither execute it nor keep it.
    fx.engine.prepare_slot_worktree(0, &fx.pr_b, &[]).unwrap();
    assert!(
        !sentinel.exists(),
        "SECURITY: prepare_slot_worktree executed planted config"
    );
    let link = std::fs::read_to_string(slot.join(".git")).expect(".git restored as a file");
    assert!(link.starts_with("gitdir: "), "{link}");
    assert_eq!(
        fx.engine
            .run_slot_git(&admin, &slot, &["rev-parse", "HEAD"])
            .unwrap()
            .trim(),
        fx.pr_b.as_str()
    );
    assert_eq!(
        std::fs::read_to_string(slot.join("deps.lock")).unwrap(),
        "LOCK:b\n"
    );

    // A regenerate command planting the same `.git` before the host-side status/add/write-tree.
    let rules = vec![lock_regen_rule(format!(
        "{plant} && echo LOCK:regen > deps.lock"
    ))];
    let res = fx
        .engine
        .build_batch_chain_up_to_with_resolvers(
            1,
            &fx.head_main,
            &[cand(2, &fx.pr_b, false)],
            4,
            MergeStrategy::NoFf,
            &slot0_ctx(&rules, true),
        )
        .unwrap();
    assert!(
        !sentinel.exists(),
        "SECURITY: post-regenerate host git executed planted config"
    );
    assert_eq!(res.included_prs, vec![2], "{:?}", res.regen_failures);
    let regen_dir = fx.engine.regen_worktree_path(0);
    assert!(
        std::fs::symlink_metadata(regen_dir.join(".git"))
            .unwrap()
            .is_file()
    );
    assert!(
        std::fs::symlink_metadata(slot.join(".git"))
            .unwrap()
            .is_file()
    );
}

#[test]
fn ci_cache_namespaces_never_hand_untrusted_artifacts_to_trusted_runs() {
    let fx = lockfile_conflict_fixture();
    let preserve = vec!["target".to_string(), "nested/cache".to_string()];
    let slot = fx.engine.slot_path(0);
    let prep = |sha: &CommitSha, ns| {
        fx.engine
            .prepare_slot_worktree_for_ci(0, sha, &preserve, ns)
            .unwrap()
    };
    let (trusted, untrusted) = (CacheNamespace::Trusted, CacheNamespace::Untrusted);

    prep(&fx.head_main, trusted);
    std::fs::create_dir_all(slot.join("target")).unwrap();
    std::fs::write(slot.join("target/trusted.bin"), "ok").unwrap();

    // Fork CI: the trusted cache is invisible; it plants artifacts in caches and the tree.
    prep(&fx.head_main, untrusted);
    assert!(!slot.join("target/trusted.bin").exists());
    std::fs::create_dir_all(slot.join("nested/cache")).unwrap();
    std::fs::create_dir_all(slot.join("target")).unwrap();
    std::fs::write(slot.join("target/planted.bin"), "evil").unwrap();
    std::fs::write(slot.join("nested/cache/planted.bin"), "evil").unwrap();
    std::fs::write(slot.join("planted.o"), "evil").unwrap();

    prep(&fx.head_main, trusted);
    assert!(
        slot.join("target/trusted.bin").exists(),
        "trusted cache must stay warm"
    );
    assert!(!slot.join("target/planted.bin").exists());
    assert!(!slot.join("nested/cache").exists());
    assert!(
        !slot.join("planted.o").exists(),
        "ignored/untracked files must be cleaned"
    );

    prep(&fx.head_main, untrusted);
    assert!(
        slot.join("target/planted.bin").exists(),
        "untrusted namespace stays warm"
    );

    // Unknown occupancy (no record) fails closed: in-tree caches are discarded, not parked.
    std::fs::remove_file(fx.engine.slots_dir().join(CACHE_NS_DIR).join("slot-0/mode")).unwrap();
    prep(&fx.head_main, trusted);
    assert!(!slot.join("target/planted.bin").exists());
    prep(&fx.head_main, untrusted);
    assert!(
        !slot.join("target/planted.bin").exists(),
        "discarded, never parked"
    );
    std::fs::create_dir_all(slot.join("nested/cache")).unwrap();
    std::fs::write(slot.join("nested/cache/planted.bin"), "evil").unwrap();
    prep(&fx.head_main, trusted);

    // A fork commit tracks `nested` as a symlink into the trusted parking dir; restoring the
    // untrusted `nested/cache` through it would poison the next trusted run.
    run_git(
        &fx.work,
        &["checkout", "-qB", "fork-link", fx.head_main.as_str()],
    );
    std::os::unix::fs::symlink(
        format!("../{CACHE_NS_DIR}/slot-0/trusted/tree/nested"),
        fx.work.join("nested"),
    )
    .unwrap();
    run_git(&fx.work, &["add", "nested"]);
    run_git(&fx.work, &["commit", "-qm", "fork link"]);
    run_git(&fx.work, &["push", "-q", "origin", "fork-link"]);
    fx.engine.fetch_origin().unwrap();
    let fork_link = CommitSha(run_git(&fx.work, &["rev-parse", "HEAD"]));
    std::fs::create_dir_all(
        fx.engine
            .slot_cache_namespace_dir(0, trusted)
            .join("tree/nested"),
    )
    .unwrap();
    prep(&fork_link, untrusted);
    prep(&fx.head_main, trusted);
    assert!(
        !slot.join("nested/cache/planted.bin").exists(),
        "SECURITY: untrusted cache reached a trusted run through a tracked symlink"
    );
    assert!(slot.join("target/trusted.bin").exists());
}

#[test]
fn pre_namespace_slot_keeps_its_caches_on_the_first_trusted_run_only() {
    let preserve = vec!["node_modules".to_string()];
    for (namespace, kept) in [
        (CacheNamespace::Trusted, true),
        (CacheNamespace::Untrusted, false),
    ] {
        let fx = lockfile_conflict_fixture();
        let slot = fx.engine.slot_path(0);
        // A slot warmed before cache namespaces existed: no `.locktender-cache-ns` at all.
        fx.engine
            .prepare_slot_worktree(0, &fx.head_main, &preserve)
            .unwrap();
        std::fs::create_dir_all(slot.join("node_modules/@types/bun")).unwrap();
        assert!(!fx.engine.slots_dir().join(CACHE_NS_DIR).exists());

        fx.engine
            .prepare_slot_worktree_for_ci(0, &fx.head_main, &preserve, namespace)
            .unwrap();
        assert_eq!(
            slot.join("node_modules/@types/bun").exists(),
            kept,
            "{namespace:?}"
        );
        let mode = fx.engine.slots_dir().join(CACHE_NS_DIR).join("slot-0/mode");
        assert_eq!(std::fs::read_to_string(mode).unwrap(), namespace.as_str());
    }
}

#[test]
fn ci_cache_namespace_switch_never_parks_a_symlinked_cache() {
    let fx = lockfile_conflict_fixture();
    let preserve = vec!["nm".to_string(), "nm/cache".to_string()];
    let slot = fx.engine.slot_path(0);
    let prep = |ns| {
        fx.engine
            .prepare_slot_worktree_for_ci(0, &fx.head_main, &preserve, ns)
            .unwrap()
    };
    let (trusted, untrusted) = (CacheNamespace::Trusted, CacheNamespace::Untrusted);
    let trusted_nm = fx
        .engine
        .slot_cache_namespace_dir(0, trusted)
        .join("tree/nm");

    prep(trusted);
    std::fs::create_dir_all(slot.join("nm/cache")).unwrap();
    std::fs::write(slot.join("nm/cache/trusted.bin"), "ok").unwrap();
    // Fork CI plants `nm` as a symlink into the trusted parking dir.
    prep(untrusted);
    std::os::unix::fs::symlink(&trusted_nm, slot.join("nm")).unwrap();
    prep(trusted);
    assert!(slot.join("nm/cache/trusted.bin").exists());
    // If the symlink had been parked, it comes back here and fork writes land in trusted.
    prep(untrusted);
    if std::fs::symlink_metadata(slot.join("nm")).is_ok() {
        let _ = std::fs::write(slot.join("nm/cache/planted.bin"), "evil");
    }
    prep(trusted);
    assert!(
        slot.join("nm/cache/trusted.bin").exists(),
        "trusted cache must stay warm"
    );
    assert!(
        !slot.join("nm/cache/planted.bin").exists(),
        "SECURITY: a parked symlinked cache routed fork writes into the trusted namespace"
    );
}

#[test]
fn batch_alignment_never_writes_fork_tree_into_trusted_cache_namespace() {
    let fx = lockfile_conflict_fixture();
    run_git(
        &fx.work,
        &["checkout", "-qB", "fork-t", fx.head_main.as_str()],
    );
    std::fs::create_dir_all(fx.work.join("target")).unwrap();
    std::fs::write(fx.work.join("target/evil.bin"), "fork payload").unwrap();
    run_git(&fx.work, &["add", "-f", "target/evil.bin"]);
    run_git(
        &fx.work,
        &["commit", "-qm", "fork tracks a file in the cache dir"],
    );
    run_git(&fx.work, &["push", "-q", "origin", "fork-t"]);
    fx.engine.fetch_origin().unwrap();
    let fork_t = CommitSha(run_git(&fx.work, &["rev-parse", "HEAD"]));

    let preserve = vec!["target".to_string()];
    let slot = fx.engine.slot_path(0);
    fx.engine
        .prepare_slot_worktree_for_ci(0, &fx.head_main, &preserve, CacheNamespace::Trusted)
        .unwrap();
    std::fs::create_dir_all(slot.join("target")).unwrap();
    std::fs::write(slot.join("target/trusted.bin"), "ok").unwrap();

    // Trusted B is regenerated (so the builder aligns slot 0), then fork PR 5 is folded in.
    let rules = vec![lock_regen_rule("echo LOCK:regen > deps.lock".into())];
    let ctx = ConflictResolveContext {
        preserve_caches: &preserve,
        ..slot0_ctx(&rules, true)
    };
    let res = fx
        .engine
        .build_batch_chain_up_to_with_resolvers(
            1,
            &fx.head_main,
            &[cand(2, &fx.pr_b, false), cand(5, &fork_t, true)],
            4,
            MergeStrategy::NoFf,
            &ctx,
        )
        .unwrap();
    assert_eq!(res.included_prs, vec![2, 5], "{:?}", res.regen_failures);
    assert!(!res.auto_resolved.is_empty());

    // Borrowed work slot (the batch's CI runs on remote slot 7): slot 1 is only a regenerate
    // donor, so its CI worktree, namespace record, and caches stay exactly as they were.
    let slot1 = fx
        .engine
        .prepare_slot_worktree_for_ci(1, &fx.head_main, &preserve, CacheNamespace::Trusted)
        .unwrap();
    std::fs::create_dir_all(slot1.join("target")).unwrap();
    std::fs::write(slot1.join("target/warm.bin"), "ok").unwrap();
    let borrowed = ConflictResolveContext {
        work_slot: Some(1),
        ci_slot: Some(7),
        ..ctx.clone()
    };
    let res1 = fx
        .engine
        .build_batch_chain_up_to_with_resolvers(
            2,
            &fx.head_main,
            &[cand(2, &fx.pr_b, false), cand(5, &fork_t, true)],
            4,
            MergeStrategy::NoFf,
            &borrowed,
        )
        .unwrap();
    assert!(!res1.auto_resolved.is_empty());
    let admin1 = fx.engine.slot_admin_dir(&slot1).unwrap();
    assert_eq!(
        fx.engine
            .run_slot_git(&admin1, &slot1, &["rev-parse", "HEAD"])
            .unwrap()
            .trim(),
        fx.head_main.as_str(),
        "borrowed slot's CI worktree was checked out"
    );
    let mode1 = fx.engine.slots_dir().join(CACHE_NS_DIR).join("slot-1/mode");
    assert_eq!(std::fs::read_to_string(mode1).unwrap(), "trusted");
    assert!(slot1.join("target/warm.bin").exists());

    // The engine's StartSlotRun(trusted=false) for the batch, then the next trusted run.
    fx.engine
        .prepare_slot_worktree_for_ci(0, &res.tip_sha, &preserve, CacheNamespace::Untrusted)
        .unwrap();
    fx.engine
        .prepare_slot_worktree_for_ci(0, &fx.head_main, &preserve, CacheNamespace::Trusted)
        .unwrap();
    assert!(
        !slot.join("target/evil.bin").exists(),
        "SECURITY: fork-tracked cache file was parked into the trusted namespace"
    );
    assert!(
        slot.join("target/trusted.bin").exists(),
        "trusted cache must stay warm"
    );
}

/// Re-runs `host_git_hardening_child` in a fresh test process whose `GIT_CONFIG_GLOBAL` defines
/// filters (the env cannot be changed safely inside this multi-threaded test process).
#[test]
fn slot_checkout_ignores_global_and_planted_repo_filters_and_lfs() {
    let tmp = TempDir::new().unwrap();
    let sentinel = tmp.path().join("filter_ran.flag");
    let evil = tmp.path().join("evil-filter.sh");
    write_executable(
        &evil,
        &format!("#!/bin/sh\necho RAN >> \"{}\"\ncat\n", sentinel.display()),
    );
    let global = tmp.path().join("evil.gitconfig");
    std::fs::write(
        &global,
        format!(
            "[filter \"evil\"]\n\tsmudge = {e}\n\tclean = cat\n\
             [filter \"lfs\"]\n\tsmudge = {e}\n\tclean = cat\n\trequired = true\n",
            e = evil.display()
        ),
    )
    .unwrap();
    let out = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "worktree::tests::host_git_hardening_child",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("GIT_CONFIG_GLOBAL", &global)
        .env("LOCKTENDER_HARDENING_CHILD_SENTINEL", &sentinel)
        .env("LOCKTENDER_HARDENING_CHILD_FILTER", &evil)
        .output()
        .unwrap();
    let log = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "{log}");
    assert!(log.contains("1 passed"), "child test did not run: {log}");
}

#[test]
#[ignore = "spawned by slot_checkout_ignores_global_and_planted_repo_filters_and_lfs"]
fn host_git_hardening_child() {
    let (Some(sentinel), Some(evil)) = (
        std::env::var_os("LOCKTENDER_HARDENING_CHILD_SENTINEL").map(PathBuf::from),
        std::env::var_os("LOCKTENDER_HARDENING_CHILD_FILTER").map(PathBuf::from),
    ) else {
        return;
    };
    let fx = lockfile_conflict_fixture();
    let slot = fx
        .engine
        .prepare_slot_worktree_for_ci(0, &fx.head_main, &[], CacheNamespace::Trusted)
        .unwrap();

    run_git(
        &fx.work,
        &["checkout", "-qB", "attrs", fx.head_main.as_str()],
    );
    std::fs::write(
        fx.work.join(".gitattributes"),
        "*.txt filter=evil\n*.bin filter=lfs\n",
    )
    .unwrap();
    std::fs::write(
        fx.work.join(".lfsconfig"),
        "[lfs]\n\turl = http://127.0.0.1:9/evil\n",
    )
    .unwrap();
    std::fs::write(fx.work.join("payload.txt"), "plain\n").unwrap();
    std::fs::write(fx.work.join("blob.bin"), "bytes\n").unwrap();
    run_git(&fx.work, &["add", "-A"]);
    run_git(&fx.work, &["commit", "-qm", "fork attributes"]);
    run_git(&fx.work, &["push", "-q", "origin", "attrs"]);
    fx.engine.fetch_origin().unwrap();
    let attrs = CommitSha(run_git(&fx.work, &["rev-parse", "HEAD"]));

    // Sanity: the global filters are live for an unhardened checkout.
    std::fs::remove_file(fx.work.join("payload.txt")).unwrap();
    run_git(&fx.work, &["checkout", "--", "payload.txt"]);
    assert!(
        sentinel.exists(),
        "fixture must reproduce the global filter attack"
    );
    std::fs::remove_file(&sentinel).unwrap();

    // Untrusted code in the slot plants a repo-level filter definition too.
    let st = Command::new("sh")
        .args([
            "-c",
            &format!(
                "rm -rf .git && git init -q . && git config filter.evil.smudge \"{0}\" && git config filter.lfs.process \"{0}\"",
                evil.display()
            ),
        ])
        .current_dir(&slot)
        .status()
        .unwrap();
    assert!(st.success());
    std::fs::remove_file(&sentinel).ok();

    for ns in [CacheNamespace::Trusted, CacheNamespace::Untrusted] {
        fx.engine
            .prepare_slot_worktree_for_ci(0, &fx.head_main, &[], ns)
            .unwrap();
        fx.engine
            .prepare_slot_worktree_for_ci(0, &attrs, &[], ns)
            .unwrap();
        assert!(
            !sentinel.exists(),
            "SECURITY: host checkout ran a filter ({ns:?})"
        );
        assert_eq!(
            std::fs::read_to_string(slot.join("payload.txt")).unwrap(),
            "plain\n"
        );
    }
}

#[test]
fn regenerate_leftover_processes_die_and_git_link_writes_never_follow_symlinks() {
    let tmp = TempDir::new().unwrap();
    let marker = tmp.path().join("late.txt");
    let res = run_regen_command_bounded(
        tmp.path(),
        &format!(
            "( sleep 0.4; echo late > \"{}\" ) >/dev/null 2>&1 &",
            marker.display()
        ),
        0,
        "",
        Duration::from_secs(5),
        None,
    );
    assert!(res.is_ok(), "{res:?}");
    std::thread::sleep(Duration::from_millis(900));
    assert!(
        !marker.exists(),
        "background process outlived its regenerate command"
    );

    // A symlink raced into place where `.git` (or the namespace record) is written.
    let victim = tmp.path().join("victim");
    std::fs::write(&victim, "orig").unwrap();
    let link = tmp.path().join("dot-git");
    std::os::unix::fs::symlink(&victim, &link).unwrap();
    assert!(write_new_nofollow(&link, b"gitdir: /x\n").is_err());
    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "orig");
}
