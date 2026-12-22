use super::*;
use locktender_core::CommitSha;
use tempfile::TempDir;

#[test]
fn parses_docker_stats_mem_usage_units_accurately() {
    assert_eq!(parse_docker_mem_usage_mb("1.5GiB / 8GiB"), Some(1536));
    assert_eq!(parse_docker_mem_usage_mb("420.2MiB / 4GiB"), Some(420));
    assert_eq!(parse_docker_mem_usage_mb("2048KiB / 1GiB"), Some(2));
    assert_eq!(parse_docker_mem_usage_mb(""), None);
}

fn init_repo(tmp: &TempDir) -> (GitEngine, CommitSha) {
    let origin = tmp.path().join("origin.git");
    let work = tmp.path().join("work");
    std::fs::create_dir_all(&work).unwrap();

    let run_git = |dir: &std::path::Path, args: &[&str]| {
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

    run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
    run_git(&work, &["init", "-b", "main"]);
    run_git(
        &work,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::write(work.join("main.go"), "package main\n").unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "init"]);
    let sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "main"]);

    let git = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
    git.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
    git.fetch_origin().unwrap();
    (git, sha)
}

struct FakeDocker {
    bin: PathBuf,
    run_log: PathBuf,
    rm_log: PathBuf,
}

/// Fake `docker` CLI: logs `run`/`rm` argv, answers `stats` with `stats_body`, and executes
/// `run` commands on the host with the `/workspace` and `/locktender-logs` mounts mapped back.
fn write_fake_docker(tmp: &TempDir, stats_body: &str) -> FakeDocker {
    let rm_log = tmp.path().join("docker_rm.log");
    let run_log = tmp.path().join("docker_run.log");
    let fake_docker = tmp.path().join("fake-docker.sh");
    std::fs::write(
        &fake_docker,
        format!(
            "#!/bin/sh\nset -eu\n\
                 SUB=\"$1\"; shift\n\
                 if [ \"$SUB\" = \"ps\" ]; then\n\
                   if printf '%s' \"$*\" | grep -q 'locktender.slot=0'; then\n\
                     echo \"locktender_my_go_repo_slot_0_orphan_prev_daemon\"\n\
                   fi\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$SUB\" = \"rm\" ]; then\n\
                   echo \"rm $*\" >> \"{}\"\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$SUB\" = \"stats\" ]; then\n\
                   {stats_body}\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$SUB\" = \"run\" ]; then\n\
                   echo \"run $*\" >> \"{}\"\n\
                   WORK_HOST=\"\"\n\
                   LOGS_HOST=\"\"\n\
                   while [ $# -gt 0 ]; do\n\
                     case \"$1\" in\n\
                       -v)\n\
                         SPEC=\"$2\"; shift 2;\n\
                         SRC=$(printf '%s' \"$SPEC\" | cut -d: -f1)\n\
                         DST=$(printf '%s' \"$SPEC\" | cut -d: -f2)\n\
                         if [ \"$DST\" = \"/workspace\" ]; then WORK_HOST=\"$SRC\"; fi\n\
                         if [ \"$DST\" = \"/locktender-logs\" ]; then LOGS_HOST=\"$SRC\"; fi\n\
                         ;;\n\
                       -e)\n\
                         export \"$2\"; shift 2 ;;\n\
                       --name|--label|--user|-w|--network)\n\
                         shift 2 ;;\n\
                       --*)\n\
                         shift ;;\n\
                       *)\n\
                         break ;;\n\
                     esac\n\
                   done\n\
                   shift # image name\n\
                   if [ -n \"${{LOCKTENDER_JUNIT_PATH:-}}\" ] && [ -n \"$LOGS_HOST\" ]; then\n\
                     BASE_J=$(basename \"$LOCKTENDER_JUNIT_PATH\")\n\
                     export LOCKTENDER_JUNIT_PATH=\"$LOGS_HOST/$BASE_J\"\n\
                   fi\n\
                   cd \"$WORK_HOST\"\n\
                   exec \"$@\"\n\
                 fi\n",
            rm_log.display(),
            run_log.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(&fake_docker).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&fake_docker, perms).unwrap();
    }
    FakeDocker {
        bin: fake_docker,
        run_log,
        rm_log,
    }
}

fn runner_cfg(fake: &FakeDocker, logs_dir: PathBuf, full_cmd: &str) -> DockerSlotRunnerConfig {
    DockerSlotRunnerConfig {
        namespace: "my-go-repo".into(),
        docker_bin: fake.bin.to_string_lossy().into_owned(),
        image: "golang:1.23".into(),
        workdir: "/workspace".into(),
        cache_mount: Some("/cache".into()),
        shm_size: Some("2g".into()),
        network: None,
        map_host_user: true,
        extra_args: vec![],
        env_passthrough: vec![],
        logs_dir,
        full_cmd: full_cmd.into(),
        fast_cmd: "sleep 30".into(),
        timeout: Duration::from_secs(10),
        preserve_caches: vec![],
    }
}

fn full_spec(
    sha: &CommitSha,
    batch_id: BatchId,
    attempt: u32,
    trusted: bool,
    cmd: Option<&str>,
) -> SlotRunSpec {
    SlotRunSpec {
        slot: 0,
        batch_id,
        base_sha: sha.clone(),
        commit_sha: sha.clone(),
        profile: RunProfile::Full,
        scope: None,
        cmd_override: cmd.map(str::to_owned),
        attempt,
        warmth: SlotWarmth::Warm,
        allocated_cores: Some(2),
        allocated_ram_mb: Some(1024),
        quarantined_tests: vec![],
        trusted,
    }
}

async fn run_to_end(
    runner: &DockerSlotRunner,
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
async fn untrusted_container_cannot_redirect_daemon_writes_via_planted_symlinks() {
    let tmp = TempDir::new().unwrap();
    let (git, sha) = init_repo(&tmp);
    let fake = write_fake_docker(&tmp, "echo \"1.5GiB / 4GiB\"");
    let logs_dir = tmp.path().join("logs");
    let victim = tmp.path().join("authorized_keys");
    std::fs::write(&victim, "ORIGINAL\n").unwrap();
    let runner = DockerSlotRunner::new(git, runner_cfg(&fake, logs_dir.clone(), "true"));

    // Fork CI plants symlinks wherever its JUnit dir is writable: the daemon's next-attempt
    // log name -> host file, and its own JUnit report -> `/dev/zero`.
    let plant = format!(
        "D=$(dirname \"$LOCKTENDER_JUNIT_PATH\"); ln -s '{v}' \"$D/batch-7-slot-0-try-1.log\"; \
             ln -s '{v}' \"$D/batch-7-slot-0-try-1.junit.xml\"; ln -s /dev/zero \"$LOCKTENDER_JUNIT_PATH\"; echo PLANTED",
        v = victim.display()
    );
    let (ok, log, m) = run_to_end(&runner, full_spec(&sha, 7, 0, false, Some(&plant))).await;
    assert!(ok && log.contains("PLANTED"), "{log}");
    assert_eq!(
        m.junit_path, None,
        "a symlinked JUnit report must never be handed to the daemon"
    );

    let (ok, log, _) = run_to_end(
        &runner,
        full_spec(&sha, 7, 1, false, Some("echo SECOND_ATTEMPT")),
    )
    .await;
    assert!(ok, "{log}");
    assert_eq!(std::fs::read_to_string(&victim).unwrap(), "ORIGINAL\n");
    let next_log = logs_dir.join("batch-7-slot-0-try-1.log");
    assert!(
        !std::fs::symlink_metadata(&next_log)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(
        std::fs::read_to_string(&next_log)
            .unwrap()
            .contains("SECOND_ATTEMPT")
    );
    let leftovers: Vec<_> = std::fs::read_dir(&logs_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("run-"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "per-run JUnit dirs must be removed after the run"
    );
}

#[tokio::test]
async fn untrusted_container_gets_no_secret_env_passthrough() {
    let tmp = TempDir::new().unwrap();
    let (git, sha) = init_repo(&tmp);
    let fake = write_fake_docker(&tmp, "echo \"1.5GiB / 4GiB\"");
    // SAFETY: test-unique variable names; no other code reads them.
    unsafe {
        std::env::set_var("LOCKTENDER_R5_DOCKER_TEST_NPM_TOKEN", "s3cret");
        std::env::set_var("LC_PF_R5_DOCKER_TEST", "C");
    }
    let mut cfg = runner_cfg(&fake, tmp.path().join("logs"), "true");
    cfg.env_passthrough = vec![
        "LOCKTENDER_R5_DOCKER_TEST_NPM_TOKEN".into(),
        "LC_PF_R5_DOCKER_TEST".into(),
    ];
    let runner = DockerSlotRunner::new(git, cfg);

    assert!(
        run_to_end(&runner, full_spec(&sha, 1, 0, true, None))
            .await
            .0
    );
    assert!(
        run_to_end(&runner, full_spec(&sha, 2, 0, false, None))
            .await
            .0
    );
    let runs: Vec<String> = std::fs::read_to_string(&fake.run_log)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(runs.len(), 2);
    assert!(
        runs[0].contains("-e LOCKTENDER_R5_DOCKER_TEST_NPM_TOKEN "),
        "{}",
        runs[0]
    );
    assert!(
        !runs[1].contains("LOCKTENDER_R5_DOCKER_TEST_NPM_TOKEN"),
        "{}",
        runs[1]
    );
    assert!(runs[1].contains("-e LC_PF_R5_DOCKER_TEST "), "{}", runs[1]);
}

#[tokio::test]
async fn hung_docker_stats_cannot_stall_slot_timeout() {
    let tmp = TempDir::new().unwrap();
    let (git, sha) = init_repo(&tmp);
    let fake = write_fake_docker(&tmp, "exec sleep 30");
    let mut cfg = runner_cfg(&fake, tmp.path().join("logs"), "exec sleep 30");
    cfg.timeout = Duration::from_millis(300);
    let mut runner = DockerSlotRunner::new(git, cfg);
    runner.stats_timeout = Duration::from_millis(200);

    let started = Instant::now();
    let (passed, log, _) = tokio::time::timeout(
        Duration::from_secs(8),
        run_to_end(&runner, full_spec(&sha, 1, 0, true, None)),
    )
    .await
    .expect("a wedged `docker stats` must not block the slot timeout");
    assert!(!passed);
    assert!(log.contains("timed out"), "{log}");
    assert!(started.elapsed() < Duration::from_secs(8));
}

#[tokio::test]
async fn docker_slot_runner_mounts_volumes_tracks_warmth_stats_junit_and_removes_on_cancel() {
    let tmp = TempDir::new().unwrap();
    let (git, sha) = init_repo(&tmp);
    let fake = write_fake_docker(&tmp, "echo \"1.5GiB / 4GiB\"");
    let (run_log, rm_log) = (fake.run_log.clone(), fake.rm_log.clone());
    let runner = DockerSlotRunner::new(
        git,
        runner_cfg(
            &fake,
            tmp.path().join("logs"),
            "test -f main.go && test \"$LOCKTENDER_CACHE_DIR\" = \"/cache\" && printf '<testsuite><testcase classname=\"go\" name=\"TestMain\"/></testsuite>' > \"$LOCKTENDER_JUNIT_PATH\" && echo DOCKER_OK",
        ),
    );

    // 1. First Full run: Cold -> emits JUnit XML directly through `/locktender-logs` mount and marks Docker volume warm!
    let spec1 = SlotRunSpec {
        slot: 0,
        batch_id: 1,
        base_sha: sha.clone(),
        commit_sha: sha.clone(),
        profile: RunProfile::Full,
        scope: Some("go_api".into()),
        cmd_override: None,
        attempt: 0,
        warmth: SlotWarmth::Cold,
        allocated_cores: Some(4),
        allocated_ram_mb: Some(4096),
        quarantined_tests: vec![],
        trusted: true,
    };
    runner.start_slot(spec1.clone()).await.unwrap();
    let m1 = loop {
        match runner.poll_slot(0).await.unwrap() {
            SlotPollOutcome::Finished {
                passed,
                log_tail,
                metrics,
                ..
            } => {
                assert!(passed, "docker run failed: {log_tail}");
                assert!(log_tail.contains("DOCKER_OK"));
                break metrics.unwrap();
            }
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    assert_eq!(m1.warmth, SlotWarmth::Cold);
    assert!(
        m1.junit_path
            .as_deref()
            .is_some_and(|p| std::path::Path::new(p).exists())
    );

    // 2. Second Full run: per-slot Docker cache volume is now Warm!
    let mut spec2 = spec1;
    spec2.batch_id = 2;
    runner.start_slot(spec2.clone()).await.unwrap();
    let m2 = loop {
        match runner.poll_slot(0).await.unwrap() {
            SlotPollOutcome::Finished {
                passed, metrics, ..
            } => {
                assert!(passed);
                break metrics.unwrap();
            }
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    assert_eq!(m2.warmth, SlotWarmth::Warm);

    // 2b. Untrusted (fork) Full run on the same slot: its own volume + warm marker, wrappers off.
    let mut spec_fork = spec2.clone();
    spec_fork.batch_id = 20;
    spec_fork.trusted = false;
    runner.start_slot(spec_fork).await.unwrap();
    let m_fork = loop {
        match runner.poll_slot(0).await.unwrap() {
            SlotPollOutcome::Finished {
                passed, metrics, ..
            } => {
                assert!(passed);
                break metrics.unwrap();
            }
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    };
    assert_eq!(
        m_fork.warmth,
        SlotWarmth::Cold,
        "untrusted runs never reuse the trusted volume"
    );
    let runs: Vec<String> = std::fs::read_to_string(&run_log)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(runs.len(), 3);
    assert!(
        runs[..2]
            .iter()
            .all(|r| r.contains("locktender_cache_my_go_repo_trusted_slot_0:/cache"))
    );
    assert!(
        runs[..2].iter().all(|r| !r.contains("untrusted")),
        "{runs:?}"
    );
    assert!(
        runs[2].contains("locktender_cache_my_go_repo_untrusted_slot_0:/cache"),
        "{}",
        runs[2]
    );
    assert!(!runs[2].contains("_trusted_slot_0"), "{}", runs[2]);
    assert!(runs[2].contains("-e RUSTC_WRAPPER= "), "{}", runs[2]);
    assert!(runs[2].contains("LOCKTENDER_TRUSTED=0"), "{}", runs[2]);

    // 3. Cancel active container on slot 1 -> must explicitly execute `docker rm -f locktender_my_go_repo_slot_1`!
    runner
        .start_slot(SlotRunSpec {
            slot: 1,
            batch_id: 3,
            base_sha: sha.clone(),
            commit_sha: sha,
            profile: RunProfile::Fast,
            scope: None,
            cmd_override: None,
            attempt: 0,
            warmth: SlotWarmth::Warm,
            allocated_cores: Some(2),
            allocated_ram_mb: Some(1024),
            quarantined_tests: vec![],
            trusted: true,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    runner.cancel_slot(1).await.unwrap();
    let rm_entries = std::fs::read_to_string(&rm_log).unwrap();
    assert!(rm_entries.contains("rm -f locktender_my_go_repo_slot_1"));
    assert!(
        rm_entries.contains("rm -f locktender_my_go_repo_slot_0_orphan_prev_daemon"),
        "label-based orphan cleanup must reap containers left by a previous daemon crash"
    );
}
