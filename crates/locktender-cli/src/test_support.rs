//! Fixtures shared by tests: git origins with a pushed branch and project/host configs.

use std::path::{Path, PathBuf};

use locktender_core::CommitSha;

use crate::config::{AppConfig, DaemonConfig};

pub fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "alice")
        .env("GIT_AUTHOR_EMAIL", "alice@corp.local")
        .env("GIT_COMMITTER_NAME", "alice")
        .env("GIT_COMMITTER_EMAIL", "alice@corp.local")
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

/// Bare origin `<name>.git` with `main` and a pushed `feat/one`; returns the origin and its sha.
pub fn origin_with_branch(tmp: &Path, name: &str) -> (PathBuf, CommitSha) {
    let origin = tmp.join(format!("{name}.git"));
    let work = tmp.join(format!("work-{name}"));
    std::fs::create_dir_all(&work).unwrap();
    run_git(tmp, &["init", "--bare", origin.to_str().unwrap()]);
    run_git(&work, &["init", "-b", "main"]);
    run_git(
        &work,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    std::fs::write(work.join("README.md"), format!("# {name}\n")).unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "init"]);
    run_git(&work, &["push", "origin", "main"]);
    run_git(&work, &["checkout", "-b", "feat/one"]);
    std::fs::write(work.join("mod.txt"), format!("{name}-v2\n")).unwrap();
    run_git(&work, &["add", "."]);
    run_git(&work, &["commit", "-m", "feat one"]);
    let sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
    run_git(&work, &["push", "origin", "feat/one"]);
    (origin, sha)
}

/// Project file for `corp/<name>`: `git` forge, own `root_dir`, batch slot `slot`, fast slot `slot + 1`.
pub fn project_toml(name: &str, origin: &Path, root: &Path, slot: u32, full_cmd: &str) -> String {
    format!(
        r#"
[repo]
forge = "git"
owner = "corp"
name = "{name}"
target_branch = "main"
remote_url = "{}"
poll_interval_secs = 2
gate_context = "locktender/gate"

[storage]
root_dir = "{}"

[queue]
max_batch_size = 4
batch_wait_secs = 0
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
backend = "local_slots"
batch_slots = [{slot}]
fast_slot = {}
full_cmd = "{full_cmd}"
fast_cmd = "echo FAST"
timeout_mins = 5

[runner.resources]
enabled = true
max_cores = 4
max_ram_gb = 6.0
reserve_ram_gb = 1.0
min_free_disk_gb = 0.1

[runner.resources.full]
min_cores = 3
min_ram_gb = 1.0
"#,
        origin.display(),
        root.display(),
        slot + 1
    )
}

/// Host config `host.toml` including the directory `projects/` (created empty).
pub fn host_with_projects_dir(tmp: &Path) -> (PathBuf, PathBuf) {
    let host = tmp.join("host.toml");
    let dir = tmp.join("projects");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(&host, "include_configs = [\"projects\"]\n").unwrap();
    (host, dir)
}

/// Host config with `corp/repo-alpha` (slots 0/1) and `corp/repo-beta` (slots 10/11), each
/// with a pushed `feat/one`. Returns the loaded project configs, origins and `feat/one` shas.
pub fn two_repo_setup(tmp: &Path) -> (Vec<AppConfig>, Vec<PathBuf>, Vec<CommitSha>) {
    let (host, dir) = host_with_projects_dir(tmp);
    let mut origins = Vec::new();
    let mut shas = Vec::new();
    for (name, slot, cmd) in [
        ("repo-alpha", 0, "echo ALPHA_OK"),
        ("repo-beta", 10, "echo BETA_OK"),
    ] {
        let (origin, sha) = origin_with_branch(tmp, name);
        let root = tmp.join(format!("locktender-{name}"));
        std::fs::write(
            dir.join(format!("{name}.toml")),
            project_toml(name, &origin, &root, slot, cmd),
        )
        .unwrap();
        origins.push(origin);
        shas.push(sha);
    }
    let loaded = DaemonConfig::load(&host).unwrap().load_projects();
    assert!(loaded.errors.is_empty(), "{:?}", loaded.errors);
    assert_eq!(loaded.projects.len(), 2);
    (loaded.projects, origins, shas)
}
