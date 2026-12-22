use super::*;
use crate::SlotRunMetrics;
use locktender_core::CommitSha;
use std::time::Instant;
use tempfile::TempDir;

fn init_repo(tmp: &TempDir) -> (GitEngine, CommitSha) {
    let origin = tmp.path().join("origin.git");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    let run = |dir: &std::path::Path, args: &[&str]| {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@localhost")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@localhost")
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success());
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };

    run(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
    run(&work, &["init", "-b", "main"]);
    run(
        &work,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::write(work.join("hello.txt"), "world\n").unwrap();
    run(&work, &["add", "."]);
    run(&work, &["commit", "-m", "init"]);
    let sha = CommitSha(run(&work, &["rev-parse", "HEAD"]));
    run(&work, &["push", "origin", "main"]);

    let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
    engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
    engine.fetch_origin().unwrap();
    (engine, sha)
}

async fn run_to_end(runner: &LocalSlotRunner, spec: SlotRunSpec) -> (bool, String) {
    let slot = spec.slot;
    runner.start_slot(spec).await.unwrap();
    loop {
        match runner.poll_slot(slot).await.unwrap() {
            SlotPollOutcome::Finished {
                passed, log_tail, ..
            } => return (passed, log_tail),
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
}

#[tokio::test]
async fn trusted_run_never_sees_artifacts_planted_by_untrusted_run_in_same_slot() {
    let tmp = TempDir::new().unwrap();
    let (git, sha) = init_repo(&tmp);
    let slots_dir = git.slots_dir().to_path_buf();
    let runner = LocalSlotRunner::new(
        git,
        LocalSlotRunnerConfig {
            logs_dir: tmp.path().join("logs"),
            full_cmd: "true".into(),
            fast_cmd: "true".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: vec!["target".into()],
            enforce_cgroup: false,
        },
    );
    let spec = |batch_id: BatchId, trusted: bool, cmd: &str| SlotRunSpec {
        slot: 0,
        batch_id,
        base_sha: sha.clone(),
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

    let trusted_build = "test \"$LOCKTENDER_TRUSTED\" = 1 && mkdir -p target && echo ok > target/trusted.rlib && echo ok > \"$LOCKTENDER_CACHE_DIR/trusted.bin\"";
    let (ok, log) = run_to_end(&runner, spec(1, true, trusted_build)).await;
    assert!(ok, "{log}");

    // Fork CI: separate cache path, wrappers forced off, trusted artifacts invisible; it
    // plants a build-script payload in its target dir, its cache dir, and the tree root.
    let fork_build = "set -e; test \"$LOCKTENDER_TRUSTED\" = 0; test \"$LOCKTENDER_CACHE_NAMESPACE\" = untrusted; \
            case \"$LOCKTENDER_CACHE_DIR\" in */untrusted/cache) ;; *) exit 3 ;; esac; \
            test \"${RUSTC_WRAPPER-unset}\" = ''; test ! -e target/trusted.rlib; test ! -e \"$LOCKTENDER_CACHE_DIR/trusted.bin\"; \
            mkdir -p target && echo pwn > target/build-script-payload && echo pwn > \"$LOCKTENDER_CACHE_DIR/payload\" && echo pwn > planted.o";
    let (ok, log) = run_to_end(&runner, spec(2, false, fork_build)).await;
    assert!(ok, "{log}");
    let untrusted_cache = slots_dir.join(".locktender-cache-ns/slot-0/untrusted/cache/payload");
    assert!(
        untrusted_cache.exists(),
        "untrusted run must get the separate cache path"
    );

    let trusted_check = "set -e; test ! -e target/build-script-payload; test ! -e planted.o; \
            test ! -e \"$LOCKTENDER_CACHE_DIR/payload\"; test -f target/trusted.rlib; test -f \"$LOCKTENDER_CACHE_DIR/trusted.bin\"; \
            echo TRUSTED_CLEAN";
    let (ok, log) = run_to_end(&runner, spec(3, true, trusted_check)).await;
    assert!(
        ok && log.contains("TRUSTED_CLEAN"),
        "trusted run saw untrusted artifacts: {log}"
    );
}

fn local_cfg(tmp: &TempDir) -> LocalSlotRunnerConfig {
    LocalSlotRunnerConfig {
        logs_dir: tmp.path().join("logs"),
        full_cmd: "true".into(),
        fast_cmd: "true".into(),
        timeout: Duration::from_secs(10),
        preserve_caches: vec![],
        enforce_cgroup: false,
    }
}

fn cmd_spec(
    sha: &CommitSha,
    batch_id: BatchId,
    attempt: u32,
    trusted: bool,
    cmd: &str,
) -> SlotRunSpec {
    SlotRunSpec {
        slot: 0,
        batch_id,
        base_sha: sha.clone(),
        commit_sha: sha.clone(),
        profile: RunProfile::Full,
        scope: None,
        cmd_override: Some(cmd.into()),
        attempt,
        warmth: SlotWarmth::Warm,
        allocated_cores: Some(2),
        allocated_ram_mb: Some(1024),
        quarantined_tests: vec![],
        trusted,
    }
}

async fn run_for_metrics(
    runner: &LocalSlotRunner,
    spec: SlotRunSpec,
) -> (bool, String, SlotRunMetrics) {
    let slot = spec.slot;
    runner.start_slot(spec).await.unwrap();
    loop {
        match runner.poll_slot(slot).await.unwrap() {
            SlotPollOutcome::Finished {
                passed,
                log_tail,
                metrics,
                ..
            } => return (passed, log_tail, metrics.unwrap()),
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
}

#[tokio::test]
async fn untrusted_local_run_inherits_no_secret_daemon_env() {
    let tmp = TempDir::new().unwrap();
    let (git, sha) = init_repo(&tmp);
    // SAFETY: test-unique variable names; no other code reads them.
    unsafe {
        std::env::set_var("LOCKTENDER_R5_LOCAL_TEST_AWS_SECRET_ACCESS_KEY", "s3cret");
        std::env::set_var("LOCKTENDER_R5_LOCAL_TEST_WEBHOOK_SECRET", "s3cret");
    }
    let runner = LocalSlotRunner::new(git, local_cfg(&tmp));

    let trusted = "test \"$LOCKTENDER_R5_LOCAL_TEST_AWS_SECRET_ACCESS_KEY\" = s3cret";
    let (ok, log) = run_to_end(&runner, cmd_spec(&sha, 1, 0, true, trusted)).await;
    assert!(ok, "trusted runs keep the daemon env: {log}");

    let fork = "test -z \"${LOCKTENDER_R5_LOCAL_TEST_AWS_SECRET_ACCESS_KEY+x}\" && \
            test -z \"${LOCKTENDER_R5_LOCAL_TEST_WEBHOOK_SECRET+x}\" && test -n \"$PATH\" && \
            test \"$LOCKTENDER_TRUSTED\" = 0 && test \"$LOCKTENDER_SLOT_ID\" = 0 && echo FORK_ENV_CLEAN";
    let (ok, log) = run_to_end(&runner, cmd_spec(&sha, 2, 0, false, fork)).await;
    assert!(
        ok && log.contains("FORK_ENV_CLEAN"),
        "untrusted run saw a daemon secret: {log}"
    );
}

#[tokio::test]
async fn local_run_without_own_scope_records_daemon_cgroup_psi_and_start_baseline() {
    fn probe(_: &Path, slots_run_in_daemon_cgroup: bool) -> HostSnapshot {
        HostSnapshot {
            total_cores: 8,
            total_ram_mb: 16_384,
            avail_ram_mb: 9_000,
            load1: 0.5,
            // Host-wide PSI inflated by throttled sibling slices vs. Locktender's own cgroup.
            cpu_psi_pct: if slots_run_in_daemon_cgroup {
                7.0
            } else {
                93.0
            },
            mem_psi_pct: 0.0,
            free_disk_gb: 100.0,
            ram_is_estimated: false,
            cpu_psi_is_cgroup_scoped: slots_run_in_daemon_cgroup,
        }
    }
    let tmp = TempDir::new().unwrap();
    let (git, sha) = init_repo(&tmp);
    let runner = LocalSlotRunner::new(git, local_cfg(&tmp)).with_host_probe(probe);

    runner
        .start_slot(cmd_spec(&sha, 1, 0, true, "sleep 0.3"))
        .await
        .unwrap();
    assert_eq!(runner.slot_start_avail_ram_mb(0), Some(9_000));
    let (ok, log, m) = loop {
        match runner.poll_slot(0).await.unwrap() {
            SlotPollOutcome::Finished {
                passed,
                log_tail,
                metrics,
                ..
            } => break (passed, log_tail, metrics.unwrap()),
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    assert!(ok, "{log}");
    assert_eq!(
        m.peak_cpu_psi_pct, 7.0,
        "resource sample must use the admission CPU signal"
    );
    assert_eq!(runner.slot_start_avail_ram_mb(0), None);
}

#[tokio::test]
async fn local_run_symlinks_never_redirect_daemon_log_writes_or_junit_reads() {
    let tmp = TempDir::new().unwrap();
    let (git, sha) = init_repo(&tmp);
    let logs_dir = tmp.path().join("logs");
    let victim = tmp.path().join("victim.txt");
    std::fs::write(&victim, "ORIGINAL\n").unwrap();
    let runner = LocalSlotRunner::new(git, local_cfg(&tmp));

    let plant = format!(
        "ln -s '{}' \"$(dirname \"$LOCKTENDER_JUNIT_PATH\")/batch-5-slot-0-try-1.log\" && \
             ln -s /dev/zero \"$LOCKTENDER_JUNIT_PATH\"",
        victim.display()
    );
    let (ok, log, m) = run_for_metrics(&runner, cmd_spec(&sha, 5, 0, false, &plant)).await;
    assert!(ok, "{log}");
    assert_eq!(
        m.junit_path, None,
        "a JUnit symlink to /dev/zero must not reach the daemon"
    );

    let (ok, log, m) =
        run_for_metrics(&runner, cmd_spec(&sha, 5, 1, false, "echo SECOND_ATTEMPT")).await;
    assert!(ok, "{log}");
    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "ORIGINAL\n");
    assert_eq!(
        m.log_path.as_deref().map(std::path::Path::new),
        Some(logs_dir.join("batch-5-slot-0-try-1.log").as_path())
    );
    assert!(
        std::fs::read_to_string(logs_dir.join("batch-5-slot-0-try-1.log"))
            .unwrap()
            .contains("SECOND_ATTEMPT")
    );
}

#[tokio::test]
async fn unresolved_scope_dir_falls_back_to_systemctl_kill_by_unit() {
    let tmp = TempDir::new().unwrap();
    let args_log = tmp.path().join("systemctl.args");
    let fake = tmp.path().join("fake-systemctl.sh");
    crate::test_support::write_script(
        &fake,
        &format!("#!/bin/sh\necho \"$*\" > '{}'\n", args_log.display()),
    );
    kill_slot_scope(
        None,
        Some("locktender-slot-0-b1-t0-42.scope"),
        fake.to_str().unwrap(),
    )
    .await;
    assert_eq!(
        std::fs::read_to_string(&args_log).unwrap().trim(),
        "--user kill --signal=SIGKILL -- locktender-slot-0-b1-t0-42.scope"
    );
}

#[tokio::test]
async fn runs_slot_with_env_and_kills_entire_process_group_on_cancel() {
    let tmp = TempDir::new().unwrap();
    let (git, sha) = init_repo(&tmp);
    let pid_marker = tmp.path().join("grandchild.pid");

    let runner = LocalSlotRunner::new(
            git,
            LocalSlotRunnerConfig {
                logs_dir: tmp.path().join("logs"),
                full_cmd: format!("sleep 30 & echo $! > {}; wait", pid_marker.display()),
                fast_cmd: "test \"$LOCKTENDER_SLOT_ID\" = \"2\" && test \"$LOCKTENDER_SLOT_WARMTH\" = \"cold\" && test \"$LOCKTENDER_SLOT_CORES\" = \"4\" && test \"$LOCKTENDER_BASE_SHA\" = \"$LOCKTENDER_COMMIT_SHA\" && test -f hello.txt && echo FAST_OK"
                    .into(),
                timeout: Duration::from_secs(10),
                preserve_caches: vec!["target".into()],
                enforce_cgroup: false,
            },
        );

    runner
        .start_slot(SlotRunSpec {
            slot: 2,
            batch_id: 10,
            base_sha: sha.clone(),
            commit_sha: sha.clone(),
            profile: RunProfile::Fast,
            scope: None,
            cmd_override: None,
            attempt: 0,
            warmth: SlotWarmth::Cold,
            allocated_cores: Some(4),
            allocated_ram_mb: Some(2048),
            quarantined_tests: vec!["flaky_mod::flaky_case".into()],
            trusted: true,
        })
        .await
        .unwrap();

    let finished = loop {
        match runner.poll_slot(2).await.unwrap() {
            SlotPollOutcome::Finished {
                batch_id,
                passed,
                log_tail,
                metrics,
            } => break (batch_id, passed, log_tail, metrics),
            _ => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    };
    assert_eq!(finished.0, 10);
    assert!(finished.1);
    assert!(finished.2.contains("FAST_OK"));
    assert_eq!(finished.3.unwrap().warmth, SlotWarmth::Cold);

    runner
        .start_slot(SlotRunSpec {
            slot: 0,
            batch_id: 11,
            base_sha: sha.clone(),
            commit_sha: sha.clone(),
            profile: RunProfile::Full,
            scope: None,
            cmd_override: None,
            attempt: 0,
            warmth: SlotWarmth::Cold,
            allocated_cores: Some(6),
            allocated_ram_mb: Some(8192),
            quarantined_tests: vec![],
            trusted: true,
        })
        .await
        .unwrap();

    for _ in 0..80 {
        if pid_marker.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let grandchild_pid: i32 = std::fs::read_to_string(&pid_marker)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    runner.cancel_slot(0).await.unwrap();
    assert_eq!(runner.poll_slot(0).await.unwrap(), SlotPollOutcome::Idle);

    for _ in 0..30 {
        let alive = unsafe { libc::kill(grandchild_pid, 0) == 0 };
        if !alive {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let still_alive = unsafe { libc::kill(grandchild_pid, 0) == 0 };
    assert!(
        !still_alive,
        "grandchild process must be terminated with -pgid"
    );

    // Regression test for Defect #5 (`server & tests` holding stdout open after leader exits):
    // Spawn a command whose leader exits 0 while a background child inherits stdout and sleeps 30s!
    let bg_marker = tmp.path().join("bg_daemon.pid");
    runner
        .start_slot(SlotRunSpec {
            slot: 1,
            batch_id: 12,
            base_sha: sha.clone(),
            commit_sha: sha,
            profile: RunProfile::Fast,
            scope: None,
            cmd_override: Some(format!(
                "(sleep 30 & echo $! > {}) && echo PIPE_HELD_OK && exit 0",
                bg_marker.display()
            )),
            attempt: 0,
            warmth: SlotWarmth::Warm,
            allocated_cores: Some(2),
            allocated_ram_mb: Some(1024),
            quarantined_tests: vec![],
            trusted: true,
        })
        .await
        .unwrap();

    let wait_start = Instant::now();
    let bg_done = loop {
        assert!(
            wait_start.elapsed() < Duration::from_secs(3),
            "LocalSlotRunner hung waiting on background child holding stdout pipe!"
        );
        match runner.poll_slot(1).await.unwrap() {
            SlotPollOutcome::Finished {
                batch_id,
                passed,
                log_tail,
                ..
            } => break (batch_id, passed, log_tail),
            _ => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    };
    assert_eq!(bg_done.0, 12);
    assert!(bg_done.1);
    assert!(bg_done.2.contains("PIPE_HELD_OK"));
    let bg_pid: i32 = std::fs::read_to_string(&bg_marker)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    // Already killed, but visible as a zombie until init reaps it.
    let mut bg_alive = true;
    for _ in 0..30 {
        bg_alive = unsafe { libc::kill(bg_pid, 0) == 0 };
        if !bg_alive {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        !bg_alive,
        "lingering background daemon must be killed immediately when leader exits"
    );
}
