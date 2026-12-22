use std::time::Duration;
use tempfile::TempDir;

use locktender_core::CommitSha;

use super::{
    ContainerSandboxConfig, RegenSandbox, is_allowed_regen_env_key, run_regen_command_bounded,
};
use crate::engine::GitEngine;
use crate::remote::FastForwardOutcome;
use crate::test_fixture::run_git;

#[test]
fn remote_policy_rejection_is_classified_and_regen_scrubs_secret_env() {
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
    run_git(&work, &["push", "origin", "main"]);

    std::fs::write(work.join("app.txt"), "v2\n").unwrap();
    run_git(&work, &["commit", "-am", "c2"]);
    let c2 = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "HEAD:refs/heads/feat"]);

    // Install a rejecting `pre-receive` hook simulating a protected-branch policy failure.
    let hook_path = origin.join("hooks/pre-receive");
    std::fs::write(
        &hook_path,
        "#!/bin/sh\necho 'protected branch rule denied push' >&2\nexit 1\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(&hook_path).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&hook_path, perms).unwrap();
    }

    let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
    engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
    engine.fetch_origin_for_branch("main", &[]).unwrap();

    let outcome = engine.fast_forward_remote(&c1, &c2, "main").unwrap();
    assert!(
        matches!(outcome, FastForwardOutcome::RejectedByRemotePolicy { ref detail } if detail.contains("remote rejected")),
        "pre-receive rejection must classify as RejectedByRemotePolicy, got {outcome:?}"
    );

    // Verify strict allowlist strips tokens, `SSH_AUTH_SOCK`, and arbitrary host vars from regenerate.
    assert!(!is_allowed_regen_env_key("FORGE_API_TOKEN"));
    assert!(!is_allowed_regen_env_key("SSH_AUTH_SOCK"));
    assert!(!is_allowed_regen_env_key("WEBHOOK_SECRET"));
    assert!(!is_allowed_regen_env_key("CUSTOM_INTERNAL_VAR"));
    assert!(is_allowed_regen_env_key("PATH"));
    assert!(is_allowed_regen_env_key("CARGO_HOME"));
    assert!(is_allowed_regen_env_key("SCCACHE_SERVER_PORT"));

    let leak_file = tmp.path().join("leaked_env.txt");
    // SAFETY: unique test-only env variable names not read by other tests.
    unsafe {
        std::env::set_var("LOCKTENDER_REGEN_UNIT_TEST_TOKEN", "super-secret-value");
        std::env::set_var(
            "LOCKTENDER_REGEN_UNIT_TEST_CUSTOM",
            "should-also-be-cleared",
        );
    }
    let ok = run_regen_command_bounded(
        tmp.path(),
        &format!(
            "printf '%s|%s|%s' \"${{LOCKTENDER_REGEN_UNIT_TEST_TOKEN:-}}\" \"${{LOCKTENDER_REGEN_UNIT_TEST_CUSTOM:-}}\" \"${{SSH_AUTH_SOCK:-}}\" > \"{}\"",
            leak_file.display()
        ),
        0,
        "deps.lock",
        Duration::from_secs(5),
        None,
    );
    unsafe {
        std::env::remove_var("LOCKTENDER_REGEN_UNIT_TEST_TOKEN");
        std::env::remove_var("LOCKTENDER_REGEN_UNIT_TEST_CUSTOM");
    }
    assert!(ok.is_ok(), "host regenerate failed: {ok:?}");
    let captured = std::fs::read_to_string(&leak_file).unwrap();
    assert_eq!(
        captured, "||",
        "host regenerate allowlist must strip tokens, custom vars, and SSH_AUTH_SOCK"
    );

    // Verify `ContainerSandboxConfig` dispatches regenerate through the configured container binary!
    let fake_ctr = tmp.path().join("fake-ctr.sh");
    let ctr_args_log = tmp.path().join("ctr_args.txt");
    std::fs::write(
        &fake_ctr,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{}\"\nexit 0\n",
            ctr_args_log.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_ctr, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let sb = RegenSandbox::Container(ContainerSandboxConfig {
        bin: fake_ctr.to_string_lossy().into_owned(),
        image: "ci-image:latest".into(),
        workdir: "/workspace".into(),
        namespace: "demo".into(),
        cache_mount: Some("/cache".into()),
        network: Some("none".into()),
        map_host_user: true,
        extra_args: vec![],
    });
    assert!(
        run_regen_command_bounded(
            tmp.path(),
            "echo regen",
            2,
            "deps.lock",
            Duration::from_secs(5),
            Some(&sb),
        )
        .is_ok()
    );
    let args_txt = std::fs::read_to_string(&ctr_args_log).unwrap();
    assert!(args_txt.contains("ci-image:latest"));
    assert!(args_txt.contains("locktender.kind=regenerate"));
    assert!(args_txt.contains("--network"));
    // CI orphan reaping filters `label=locktender.slot=<slot>` (exact match): a regenerate
    // container of slot 2 must carry a distinct value so slot-2 CI cleanup never kills it.
    assert!(
        args_txt.lines().any(|l| l == "locktender.slot=regen-2"),
        "{args_txt}"
    );
    assert!(
        !args_txt.lines().any(|l| l == "locktender.slot=2"),
        "{args_txt}"
    );
    assert!(
        args_txt.contains("locktender_regen_cache_demo_slot_2:/cache"),
        "{args_txt}"
    );
}
