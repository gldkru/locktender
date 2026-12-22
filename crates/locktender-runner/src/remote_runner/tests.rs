use super::transport::run_remote_shell_bounded;
use super::*;
use crate::local_runner::LocalSlotRunnerConfig;
use locktender_core::{CandidatePr, CommitSha, MergeStrategy, Priority, SlotWarmth};
use tempfile::TempDir;

fn git_exec(dir: &std::path::Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .current_dir(dir)
        // Fixture repos must not pick up machine-wide config (CI images install git-lfs
        // system-wide, which turns the planted `filter=lfs` fixture into real LFS pushes).
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_NAME", "dev")
        .env("GIT_AUTHOR_EMAIL", "dev@localhost")
        .env("GIT_COMMITTER_NAME", "dev")
        .env("GIT_COMMITTER_EMAIL", "dev@localhost")
        .args(args)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// Coordinator + `local` remote worker on slot 10 with `preserve_caches = [".venv"]`.
struct RemoteHarness {
    tmp: TempDir,
    author: PathBuf,
    origin: PathBuf,
    coord_git: GitEngine,
    main_sha: CommitSha,
    cluster: ClusterSlotRunner,
}

impl RemoteHarness {
    fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let author = tmp.path().join("author");
        std::fs::create_dir_all(&author).unwrap();
        git_exec(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        git_exec(&author, &["init", "-b", "main"]);
        std::fs::write(author.join("app.py"), "x = 1\n").unwrap();
        git_exec(&author, &["add", "."]);
        git_exec(&author, &["commit", "-m", "init"]);
        let main_sha = CommitSha(git_exec(&author, &["rev-parse", "HEAD"]));
        git_exec(&author, &["push", origin.to_str().unwrap(), "main"]);

        let coord_git = GitEngine::new(
            tmp.path().join("coord/bare.git"),
            tmp.path().join("coord/slots"),
        );
        coord_git
            .ensure_bare_repo(origin.to_str().unwrap())
            .unwrap();
        coord_git.fetch_origin().unwrap();
        let logs_dir = tmp.path().join("coord/logs");
        let local = LocalSlotRunner::new(
            coord_git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: logs_dir.clone(),
                full_cmd: "true".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: vec![".venv".into()],
                enforce_cgroup: false,
            },
        );
        let cluster = ClusterSlotRunner::new(
            coord_git.clone(),
            local,
            RemoteRunnerSharedConfig {
                logs_dir,
                full_cmd: "true".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: vec![".venv".into()],
            },
            vec![RemoteSlotNodeConfig {
                slot: 10,
                ssh_host: "local".into(),
                remote_root: tmp.path().join("worker"),
                enforce_cgroup: false,
            }],
        );
        Self {
            tmp,
            author,
            origin,
            coord_git,
            main_sha,
            cluster,
        }
    }

    fn worker_root(&self) -> PathBuf {
        self.tmp.path().join("worker")
    }

    /// Commits `files` on a new `branch` off `main` and fetches it into the coordinator.
    fn branch_commit(&self, branch: &str, files: &[(&str, &str)]) -> CommitSha {
        git_exec(
            &self.author,
            &["checkout", "-qB", branch, self.main_sha.as_str()],
        );
        for (path, body) in files {
            let p = self.author.join(path);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, body).unwrap();
        }
        git_exec(&self.author, &["add", "-f", "-A"]);
        git_exec(&self.author, &["commit", "-qm", branch]);
        git_exec(
            &self.author,
            &["push", "-q", self.origin.to_str().unwrap(), branch],
        );
        self.coord_git.fetch_origin().unwrap();
        CommitSha(git_exec(&self.author, &["rev-parse", "HEAD"]))
    }

    async fn run(
        &self,
        batch_id: BatchId,
        sha: &CommitSha,
        trusted: bool,
        cmd: &str,
    ) -> (bool, String) {
        let spec = SlotRunSpec {
            slot: 10,
            batch_id,
            base_sha: self.main_sha.clone(),
            commit_sha: sha.clone(),
            profile: RunProfile::Full,
            scope: None,
            cmd_override: Some(cmd.into()),
            attempt: 0,
            warmth: SlotWarmth::Warm,
            allocated_cores: None,
            allocated_ram_mb: None,
            quarantined_tests: vec![],
            trusted,
        };
        self.cluster.start_slot(spec).await.unwrap();
        loop {
            match self.cluster.poll_slot(10).await.unwrap() {
                SlotPollOutcome::Finished {
                    passed, log_tail, ..
                } => return (passed, log_tail),
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    }
}

#[tokio::test]
async fn remote_trusted_run_never_sees_artifacts_planted_by_untrusted_run() {
    let h = RemoteHarness::new();
    let sha = h.main_sha.clone();
    let (ok, log) = h
        .run(1, &sha, true, "mkdir -p .venv && echo ok > .venv/trusted")
        .await;
    assert!(ok, "{log}");
    let (ok, log) = h
            .run(
                2,
                &sha,
                false,
                "set -e; test \"$LOCKTENDER_TRUSTED\" = 0; test ! -e .venv/trusted; \
                 case \"$LOCKTENDER_CACHE_DIR\" in */untrusted/cache) ;; *) exit 3 ;; esac; \
                 mkdir -p .venv && echo pwn > .venv/payload && echo pwn > \"$LOCKTENDER_CACHE_DIR/payload\" && echo pwn > planted.o",
            )
            .await;
    assert!(ok, "{log}");
    let (ok, log) = h
        .run(
            3,
            &sha,
            true,
            "set -e; test -f .venv/trusted; test ! -e .venv/payload; test ! -e planted.o; \
                 test ! -e \"$LOCKTENDER_CACHE_DIR/payload\"; echo TRUSTED_CLEAN",
        )
        .await;
    assert!(
        ok && log.contains("TRUSTED_CLEAN"),
        "remote trusted run saw untrusted artifacts: {log}"
    );
}

#[tokio::test]
async fn remote_namespace_switch_parks_trusted_caches_before_checking_out_fork_tree() {
    let h = RemoteHarness::new();
    let main = h.main_sha.clone();
    // The fork commit tracks a file inside the preserved cache dir.
    let fork = h.branch_commit("fork", &[(".venv/evil", "fork payload\n")]);
    let (ok, log) = h
        .run(1, &main, true, "mkdir -p .venv && echo ok > .venv/trusted")
        .await;
    assert!(ok, "{log}");
    let (ok, log) = h.run(2, &fork, false, "true").await;
    assert!(ok, "{log}");
    let (ok, log) = h
        .run(
            3,
            &main,
            true,
            "set -e; test -f .venv/trusted; test ! -e .venv/evil; echo TRUSTED_CLEAN",
        )
        .await;
    assert!(
        ok && log.contains("TRUSTED_CLEAN"),
        "SECURITY: fork-tracked cache file was parked into the remote trusted namespace: {log}"
    );
}

#[tokio::test]
async fn remote_namespace_switch_never_parks_a_symlinked_cache() {
    let h = RemoteHarness::new();
    let main = h.main_sha.clone();
    let trusted_venv = h.worker_root().join(format!(
        "slots/{}/slot-10/trusted/tree/.venv",
        locktender_git::CACHE_NS_DIR
    ));
    let (ok, log) = h
        .run(1, &main, true, "mkdir -p .venv && echo ok > .venv/trusted")
        .await;
    assert!(ok, "{log}");
    let plant = format!("rm -rf .venv && ln -s '{}' .venv", trusted_venv.display());
    let (ok, log) = h.run(2, &main, false, &plant).await;
    assert!(ok, "{log}");
    let (ok, log) = h.run(3, &main, true, "test -f .venv/trusted").await;
    assert!(ok, "{log}");
    // Had the symlink been parked, it is back here and routes fork writes into trusted.
    let (ok, log) = h
        .run(
            4,
            &main,
            false,
            "if [ -L .venv ]; then echo pwn > .venv/payload; fi; true",
        )
        .await;
    assert!(ok, "{log}");
    let (ok, log) = h
        .run(
            5,
            &main,
            true,
            "set -e; test -f .venv/trusted; test ! -e .venv/payload; echo TRUSTED_CLEAN",
        )
        .await;
    assert!(
        ok && log.contains("TRUSTED_CLEAN"),
        "SECURITY: a parked symlinked cache routed fork writes into the remote trusted namespace: {log}"
    );
}

#[tokio::test]
async fn remote_failing_command_leaves_no_pgid_file_and_control_shell_times_out() {
    let h = RemoteHarness::new();
    let main = h.main_sha.clone();
    let (ok, log) = h.run(1, &main, true, "exit 3").await;
    assert!(!ok, "{log}");
    let leaked: Vec<_> = std::fs::read_dir(h.worker_root())
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".pgid"))
        .collect();
    assert!(leaked.is_empty(), "pgid files leaked: {leaked:?}");

    let started = Instant::now();
    let pid_file = h.worker_root().join("control-child.pid");
    let script = format!("sleep 30 & echo $! > '{}'; wait\n", pid_file.display());
    let res = run_remote_shell_bounded("local", &script, Duration::from_millis(300)).await;
    assert!(res.is_err());
    let child = std::fs::read_to_string(&pid_file).unwrap();
    let alive = || {
        let out = std::process::Command::new("ps")
            .args(["-o", "stat=", "-p", child.trim()])
            .output()
            .unwrap();
        let stat = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        !stat.is_empty() && !stat.starts_with('Z')
    };
    while alive() {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "control shell left its child running"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "{:?}",
        started.elapsed()
    );
}

/// Re-runs `remote_git_hardening_child` in a fresh test process whose `GIT_CONFIG_GLOBAL`
/// defines a smudge filter (the env cannot be changed safely inside this test process).
#[test]
fn remote_slot_checkout_ignores_global_git_filters() {
    let tmp = TempDir::new().unwrap();
    let sentinel = tmp.path().join("filter_ran.flag");
    let evil = tmp.path().join("evil-filter.sh");
    std::fs::write(
        &evil,
        format!("#!/bin/sh\necho RAN >> \"{}\"\ncat\n", sentinel.display()),
    )
    .unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&evil, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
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
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "remote_runner::tests::remote_git_hardening_child",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("GIT_CONFIG_GLOBAL", &global)
        .env("LOCKTENDER_HARDENING_CHILD_SENTINEL", &sentinel)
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

#[tokio::test]
#[ignore = "spawned by remote_slot_checkout_ignores_global_git_filters"]
async fn remote_git_hardening_child() {
    let Some(sentinel) = std::env::var_os("LOCKTENDER_HARDENING_CHILD_SENTINEL").map(PathBuf::from)
    else {
        return;
    };
    let h = RemoteHarness::new();
    let main = h.main_sha.clone();
    let (ok, log) = h.run(1, &main, true, "true").await;
    assert!(ok, "{log}");
    let attrs = h.branch_commit(
        "attrs",
        &[
            (".gitattributes", "*.txt filter=evil\n*.bin filter=lfs\n"),
            (".lfsconfig", "[lfs]\n\turl = http://127.0.0.1:9/evil\n"),
            ("payload.txt", "plain\n"),
            ("blob.bin", "bytes\n"),
        ],
    );
    // Sanity: the global filters are live for an unhardened checkout.
    std::fs::remove_file(h.author.join("payload.txt")).unwrap();
    git_exec(&h.author, &["checkout", "--", "payload.txt"]);
    assert!(
        sentinel.exists(),
        "fixture must reproduce the global filter attack"
    );
    std::fs::remove_file(&sentinel).unwrap();

    // Same namespace (plain checkout), then a namespace switch onto main and back.
    for (batch, trusted) in [(2, true), (4, false)] {
        let (ok, log) = h
            .run(batch, &attrs, trusted, "grep -qx plain payload.txt")
            .await;
        assert!(ok, "{log}");
        assert!(
            !sentinel.exists(),
            "SECURITY: worker checkout ran a global filter"
        );
        let (ok, log) = h.run(batch + 1, &main, !trusted, "true").await;
        assert!(ok, "{log}");
    }
    assert!(
        !sentinel.exists(),
        "SECURITY: worker checkout ran a global filter"
    );
}

#[tokio::test]
async fn cluster_runner_pushes_unpushed_batch_delta_warms_remote_cache_and_fetches_junit() {
    let tmp = TempDir::new().unwrap();
    let origin = tmp.path().join("origin.git");
    let author = tmp.path().join("author");
    std::fs::create_dir_all(&author).unwrap();

    let git_exec = |dir: &std::path::Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "dev")
            .env("GIT_AUTHOR_EMAIL", "dev@localhost")
            .env("GIT_COMMITTER_NAME", "dev")
            .env("GIT_COMMITTER_EMAIL", "dev@localhost")
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };

    git_exec(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
    git_exec(&author, &["init", "-b", "main"]);
    git_exec(
        &author,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::write(author.join("app.py"), "def add(a, b): return a + b\n").unwrap();
    git_exec(&author, &["add", "."]);
    git_exec(&author, &["commit", "-m", "init"]);
    let main_sha = CommitSha(git_exec(&author, &["rev-parse", "HEAD"]));
    git_exec(&author, &["push", "origin", "main"]);

    git_exec(&author, &["checkout", "-b", "feat/py"]);
    std::fs::write(author.join("feature.py"), "READY = True\n").unwrap();
    git_exec(&author, &["add", "."]);
    git_exec(&author, &["commit", "-m", "feat"]);
    let pr_sha = CommitSha(git_exec(&author, &["rev-parse", "HEAD"]));
    git_exec(&author, &["push", "origin", "feat/py"]);

    let coord_git = GitEngine::new(
        tmp.path().join("coord/bare.git"),
        tmp.path().join("coord/slots"),
    );
    coord_git
        .ensure_bare_repo(origin.to_str().unwrap())
        .unwrap();
    coord_git.fetch_origin().unwrap();

    // Build an UNPUSHED batch commit in `coord/bare.git` (does NOT exist on `origin`!):
    let chain = coord_git
        .build_batch_chain(
            42,
            &main_sha,
            &[CandidatePr {
                number: 1,
                title: "feat/py".into(),
                head_sha: pr_sha,
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 1,
                scope: None,
                author: None,
                is_fork: false,
            }],
            MergeStrategy::Squash,
        )
        .unwrap();

    let logs_dir = tmp.path().join("coord/logs");
    let full_cmd = "test -f feature.py && mkdir -p .venv && echo cached > .venv/marker && printf '<testsuite><testcase classname=\"py\" name=\"t_ok\"/></testsuite>' > \"$LOCKTENDER_JUNIT_PATH\" && echo REMOTE_PASS".to_owned();
    let local = LocalSlotRunner::new(
        coord_git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: logs_dir.clone(),
            full_cmd: full_cmd.clone(),
            fast_cmd: "echo FAST".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: vec![".venv".into()],
            enforce_cgroup: false,
        },
    );
    let worker_root = tmp.path().join("remote-worker-node");
    let cluster = ClusterSlotRunner::new(
        coord_git,
        local,
        RemoteRunnerSharedConfig {
            logs_dir,
            full_cmd,
            fast_cmd: "echo FAST".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: vec![".venv".into()],
        },
        vec![RemoteSlotNodeConfig {
            slot: 10,
            ssh_host: "local".into(),
            remote_root: worker_root.clone(),
            enforce_cgroup: false,
        }],
    );

    // Run 1 on remote slot 10: should detect Cold start, transfer unpushed commit, populate `.venv`, and fetch JUnit XML!
    let spec = SlotRunSpec {
        slot: 10,
        batch_id: 42,
        base_sha: main_sha,
        commit_sha: chain.tip_sha,
        profile: RunProfile::Full,
        scope: None,
        cmd_override: None,
        attempt: 0,
        warmth: SlotWarmth::Cold,
        allocated_cores: Some(4),
        allocated_ram_mb: Some(4096),
        quarantined_tests: vec![],
        trusted: true,
    };
    cluster.start_slot(spec.clone()).await.unwrap();
    let m1 = loop {
        match cluster.poll_slot(10).await.unwrap() {
            SlotPollOutcome::Finished {
                passed,
                log_tail,
                metrics,
                ..
            } => {
                assert!(passed, "remote run failed: {log_tail}");
                assert!(log_tail.contains("REMOTE_PASS"));
                break metrics.unwrap();
            }
            _ => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    };
    assert_eq!(m1.warmth, SlotWarmth::Cold);
    assert!(
        m1.junit_path
            .as_deref()
            .is_some_and(|p| std::path::Path::new(p).exists())
    );

    // Untrusted CI code replaces the worker slot's `.git` with a repo whose `core.fsmonitor`
    // runs a payload; the next prepare must neither execute it nor fall back to a re-clone.
    let worker_slot = worker_root.join("slots/slot-10");
    let pwned = tmp.path().join("remote_fsmonitor_pwned.flag");
    let evil = tmp.path().join("evil-fsmonitor.sh");
    std::fs::write(
        &evil,
        format!("#!/bin/sh\necho PWNED >> \"{}\"\nexit 1\n", pwned.display()),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&evil, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let plant = std::process::Command::new("sh")
            .args([
                "-c",
                &format!(
                    "rm -rf .git && git init -q . && git config core.fsmonitor \"{}\" && echo keep > .venv/keep",
                    evil.display()
                ),
            ])
            .current_dir(&worker_slot)
            .status()
            .unwrap();
    assert!(plant.success());

    // Run 2 on remote slot 10: `.venv` survived on worker node -> detected as Warm!
    let mut spec2 = spec;
    spec2.batch_id = 43;
    cluster.start_slot(spec2).await.unwrap();
    let m2 = loop {
        match cluster.poll_slot(10).await.unwrap() {
            SlotPollOutcome::Finished {
                passed, metrics, ..
            } => {
                assert!(passed);
                break metrics.unwrap();
            }
            _ => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    };
    assert_eq!(m2.warmth, SlotWarmth::Warm);
    assert!(
        !pwned.exists(),
        "SECURITY: remote slot git executed planted fsmonitor"
    );
    assert!(
        worker_slot.join(".venv/keep").exists(),
        "slot must be reused via its admin dir, not re-cloned"
    );
    let link = std::fs::read_to_string(worker_slot.join(".git")).unwrap();
    assert!(link.starts_with("gitdir: "), "{link}");
}
