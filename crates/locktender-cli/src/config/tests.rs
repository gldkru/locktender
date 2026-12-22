//! Tests of config loading and of the repository conventions it relies on.

use std::path::PathBuf;

use super::*;

#[test]
fn example_toml_parses_cleanly() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("locktender.example.toml");
    let cfg = AppConfig::from_file(&root).expect("locktender.example.toml must stay valid");
    assert_eq!(cfg.queue.max_batch_size, 6);
    assert_eq!(cfg.runner.batch_slots, vec![0, 1]);
    assert_eq!(cfg.runner.fast_slot, Some(2));
    assert!(cfg.runner.resources.enabled);
    assert_eq!(cfg.runner.resources.max_batch_slots, 3);
    assert_eq!(cfg.runner.resources.max_concurrent_cold_slots, 1);
    assert!(cfg.flaky.enabled);
    assert_eq!(cfg.flaky.quarantine_threshold, 2);
}

#[test]
fn parses_external_forge_external_ci_and_plugins_cleanly() {
    let tmp = tempfile::TempDir::new().unwrap();
    let cfg_path = tmp.path().join("ext.toml");
    std::fs::write(
        &cfg_path,
        r#"
[repo]
forge = "external"
owner = "corp"
name = "monorepo"
target_branch = "main"
remote_url = "/tmp/bare.git"
poll_interval_secs = 10
gate_context = "locktender/gate"

[repo.external_forge]
fetch_refspecs = ["+refs/merge-requests/*/head:refs/remotes/origin/mr/*"]
list_prs_cmd = "./plugins/external-forge-gitlab/list-mrs.ts"
reject_pr_cmd = "./plugins/external-forge-gitlab/reject-mr.ts"

[storage]
root_dir = "/tmp/pf"

[queue]
max_batch_size = 4
batch_wait_secs = 5
aging_points_per_min = 2
monster_diff_files_threshold = 40
max_flaky_retries = 1
main_update_policy = "smart"

[labels]
p0 = "mq:p0"
p1 = "mq:p1"
ready = "mq:ready"
low = "mq:low"
fast = "mq:fast"
rejected = "mq:rejected"

[runner]
backend = "external_ci"
batch_slots = [0, 1]
fast_slot = 2
full_cmd = "unused"
fast_cmd = "unused"
timeout_mins = 30

[runner.external]
push_staging_ref = "refs/heads/locktender-ci/slot-{slot}"
start_cmd = "./plugins/external-ci-jenkins/start.ts"
poll_cmd = "./plugins/external-ci-jenkins/poll.ts"

[flaky]
custom_failure_prefixes = ["FAIL_SPEC:"]

[[plugins]]
name = "claude-fixer"
events = ["pr.rejected", "flaky.quarantined"]
cmd = "./plugins/agent-cli/index.ts"

[[plugins]]
name = "orca-plugin"
events = ["batch.landed", "pr.rejected", "flaky.quarantined", "config.advice", "plugin.ping"]
cmd = "./plugins/orca/index.ts"
required_env = ["LOCKTENDER_ORCA_TO"]
env = { LOCKTENDER_ORCA_TO = "run:run_abc" }

[[plugins]]
name = "team-webhook"
events = ["pr.conflict"]
webhook_url = "https://hooks.example.test/notify"
headers = { Authorization = "Bearer ${HOOK_SECRET}" }
body_template = '{"text":"{{subject}}\\n{{markdown_body}}"}'
required_env = ["HOOK_SECRET"]
env = { HOOK_SECRET = "test-secret" }
"#,
    )
    .unwrap();

    let cfg = AppConfig::from_file(&cfg_path).unwrap();
    assert_eq!(cfg.repo.forge, "external");
    assert_eq!(cfg.runner.backend, "external_ci");
    assert_eq!(cfg.flaky.custom_failure_prefixes, vec!["FAIL_SPEC:"]);
    assert_eq!(cfg.plugins.len(), 3);
    assert_eq!(cfg.plugins[0].name, "claude-fixer");
    assert_eq!(cfg.plugins[1].name, "orca-plugin");
    assert_eq!(
        cfg.plugins[2]
            .headers
            .get("Authorization")
            .map(String::as_str),
        Some("Bearer ${HOOK_SECRET}")
    );
    assert!(cfg.plugins[2].body_template.is_some());

    // Missing `required_env` MUST fail fast at `AppConfig::from_file` (`locktender check-config`)!
    let bad_cfg_path = tmp.path().join("missing_env.toml");
    let raw_ok = std::fs::read_to_string(&cfg_path).unwrap();
    std::fs::write(
        &bad_cfg_path,
        raw_ok.replace("HOOK_SECRET = \"test-secret\"", "OTHER = \"1\""),
    )
    .unwrap();
    let err = AppConfig::from_file(&bad_cfg_path).unwrap_err();
    assert!(
        err.to_string().contains("HOOK_SECRET"),
        "expected missing required_env error, got: {err}"
    );
}

#[test]
fn host_mode_regenerate_isolation_is_checked_without_blocking_daemon_load() {
    let tmp = tempfile::TempDir::new().unwrap();
    let base = r#"
[repo]
forge = "git"
owner = "corp"
name = "svc"
target_branch = "main"
remote_url = "/tmp/origin.git"
poll_interval_secs = 10
gate_context = "locktender/gate"

[storage]
root_dir = "/tmp/pf"

[queue]
max_batch_size = 4
batch_wait_secs = 5
aging_points_per_min = 2
monster_diff_files_threshold = 40
max_flaky_retries = 1
main_update_policy = "smart"

[[queue.conflict_resolvers]]
name = "lock"
paths = ["Cargo.lock"]
strategy = "regenerate"
cmd = "cargo generate-lockfile"

[labels]
p0 = "p0"
p1 = "p1"
ready = "ready"
low = "low"
fast = "fast"
rejected = "rejected"

[runner]
backend = "local_slots"
batch_slots = [0]
full_cmd = "true"
fast_cmd = "true"
timeout_mins = 30
"#;
    let load = |name: &str, toml: &str| {
        let p = tmp.path().join(name);
        std::fs::write(&p, toml).unwrap();
        AppConfig::from_file(&p)
    };

    // Production shape (`local_slots` + regenerate, no sandbox, no `[open_prs]`):
    // loads fine (daemon + hot reload unaffected), check-config only warns.
    let cfg = load("warn.toml", base).unwrap();
    assert!(matches!(
        &cfg.regenerate_isolation_finding(),
        Some(ConfigFinding::Warning(m)) if m.contains("docker_slots")
    ));

    let with_open_prs = format!("{base}\n[open_prs]\nenabled = true\n");
    let cfg = load("err.toml", &with_open_prs).unwrap();
    assert!(matches!(
        cfg.regenerate_isolation_finding(),
        Some(ConfigFinding::Error(_))
    ));

    let no_regen = base.replace("strategy = \"regenerate\"", "strategy = \"ours\"");
    assert_eq!(
        load("ours.toml", &no_regen)
            .unwrap()
            .regenerate_isolation_finding(),
        None
    );

    // Supported profile (local_slots + forge git + host regenerate) is not experimental.
    assert!(
        !base.contains("forge = \"github\""),
        "fixture must stay on the git forge"
    );
    assert_eq!(
        load("tier1.toml", base)
            .unwrap()
            .tier2_experimental_finding(),
        None
    );
    let docker = format!(
        "{}\n[runner.docker]\nimage = \"ci:1\"\n",
        base.replace("backend = \"local_slots\"", "backend = \"docker_slots\"")
    );
    let msg = load("docker.toml", &docker)
        .unwrap()
        .tier2_experimental_finding()
        .expect("docker_slots warns");
    assert!(
        msg.starts_with("experimental (Tier 2): backend = \"docker_slots\""),
        "{msg}"
    );
}

fn strip_cfg_test_and_comments(raw: &str) -> String {
    // Only an inline test module ends the runtime code; `#[cfg(test)] mod foo;` may stand anywhere.
    let before_tests = raw.split("#[cfg(test)]\nmod tests {").next().unwrap_or(raw);
    before_tests
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Collects production sources; files named `tests.rs` and directories named `tests` are skipped.
fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                if entry.file_name() != "tests" {
                    collect_rs_files(&p, out);
                }
            } else if p.extension().and_then(|s| s.to_str()) == Some("rs")
                && entry.file_name() != "tests.rs"
            {
                out.push(p);
            }
        }
    }
}

#[test]
fn core_crates_enforce_strict_vendor_neutral_boundaries() {
    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();

    // 1. Pure domain & presentation crates (`locktender-core`, `locktender-flaky`, `locktender-resources`, `locktender-git`, `locktender-tui`)
    //    must NEVER depend on network/DB/async/adapter crates or contain vendor/project literals.
    let pure_crates = [
        "locktender-core",
        "locktender-flaky",
        "locktender-resources",
        "locktender-git",
        "locktender-tui",
    ];
    let forbidden_deps = [
        "reqwest",
        "rustls",
        "rusqlite",
        "tokio",
        "clap",
        "locktender-forge",
        "locktender-runner",
        "locktender-cli",
    ];
    let forbidden_core_vendors = [
        "orca",
        "claude",
        "codex",
        "agy",
        "github",
        "gitlab",
        "jenkins",
        "teamcity",
        "buildkite",
        "slack",
        "telegram",
    ];

    for crate_name in pure_crates {
        let crate_dir = workspace_root.join("crates").join(crate_name);
        let cargo_toml =
            std::fs::read_to_string(crate_dir.join("Cargo.toml")).expect("read Cargo.toml");
        for dep in forbidden_deps {
            assert!(
                !cargo_toml.contains(dep),
                "boundary violation: pure crate `{crate_name}` Cargo.toml must not depend on `{dep}`"
            );
        }

        let mut rs_files = Vec::new();
        collect_rs_files(&crate_dir.join("src"), &mut rs_files);
        assert!(!rs_files.is_empty());
        for file in rs_files {
            let raw = std::fs::read_to_string(&file).expect("read .rs");
            // Allow serde backward-compat alias attribute while scanning all runtime code:
            let cleaned =
                strip_cfg_test_and_comments(&raw).replace("alias = \"orca_notified_at\"", "");
            let lower = cleaned.to_ascii_lowercase();
            for vendor in forbidden_core_vendors {
                assert!(
                    !lower.contains(vendor),
                    "vendor leak in pure crate `{crate_name}` ({}): found `{vendor}`",
                    file.display()
                );
            }
        }
    }

    // 2. Across ALL 8 workspace crates (including `locktender-runner`, `locktender-forge`, `locktender-cli`),
    //    zero agent-harness vendor runtime coupling (`orca`, `claude`, `codex`, `agy`) is allowed.
    let all_crates = [
        "locktender-core",
        "locktender-flaky",
        "locktender-resources",
        "locktender-git",
        "locktender-tui",
        "locktender-runner",
        "locktender-forge",
        "locktender-cli",
    ];
    let forbidden_agent_vendors = ["orca", "claude", "codex", "agy"];
    for crate_name in all_crates {
        let mut rs_files = Vec::new();
        collect_rs_files(
            &workspace_root.join("crates").join(crate_name).join("src"),
            &mut rs_files,
        );
        for file in rs_files {
            let raw = std::fs::read_to_string(&file).expect("read .rs");
            let cleaned = strip_cfg_test_and_comments(&raw)
                .replace("alias = \"orca_notified_at\"", "")
                .replace("orca_notified_at", "");
            let lower = cleaned.to_ascii_lowercase();
            for agent_vendor in forbidden_agent_vendors {
                assert!(
                    !lower.contains(agent_vendor),
                    "agent-vendor coupling in `{crate_name}` ({}): found `{agent_vendor}`",
                    file.display()
                );
            }
            // 3. Crate self-containment: no crate may escape its own `CARGO_MANIFEST_DIR` via `../../..` in `include_str!` / `include_bytes!`.
            assert!(
                !cleaned.contains("include_str!(\"../../")
                    && !cleaned.contains("include_bytes!(\"../../"),
                "crate boundary escape in `{crate_name}` ({}): `include_str!`/`include_bytes!` must stay inside `{crate_name}`",
                file.display()
            );
        }
    }
}

#[test]
fn plugins_follow_per_plugin_directory_and_readme_convention() {
    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let plugins_dir = workspace_root.join("plugins");
    assert!(
        plugins_dir.is_dir(),
        "expected plugins/ directory at repo root"
    );

    let mut plugin_dirs = 0usize;
    for entry in std::fs::read_dir(&plugins_dir).expect("read plugins/") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        if path.is_file() {
            assert_eq!(
                name,
                "README.md",
                "loose file `{}` in plugins/ root violates per-plugin directory rule: place each plugin in `plugins/<name>/` with its own `README.md`",
                path.display()
            );
            continue;
        }
        if path.is_dir() {
            plugin_dirs += 1;
            let readme = path.join("README.md");
            assert!(
                readme.is_file(),
                "plugin directory `{}` is missing required `README.md`",
                path.display()
            );
            let readme_text = std::fs::read_to_string(&readme).expect("read plugin README.md");
            assert!(
                !readme_text.trim().is_empty(),
                "plugin `{}` has an empty `README.md`",
                path.display()
            );
            let non_readme_files = std::fs::read_dir(&path)
                .expect("read plugin subdir")
                .flatten()
                .filter(|e| e.file_name().to_string_lossy() != "README.md")
                .count();
            assert!(
                non_readme_files > 0,
                "plugin directory `{}` must contain at least one plugin file alongside `README.md`",
                path.display()
            );
        }
    }
    assert!(
        plugin_dirs >= 5,
        "expected at least 5 plugin subdirectories under plugins/, found {plugin_dirs}"
    );
}
