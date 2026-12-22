//! A git origin with a feature branch, and a project config for it.

use std::path::{Path, PathBuf};
use std::process::Command;

pub fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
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

pub struct Origin {
    pub path: PathBuf,
    pub main: String,
    pub feature: String,
}

/// Bare `origin.git` with `main` and one commit on `feat/one`.
pub fn origin(tmp: &Path) -> Origin {
    let path = tmp.join("origin.git");
    let work = tmp.join("work");
    std::fs::create_dir_all(&work).unwrap();
    git(tmp, &["init", "--bare", path.to_str().unwrap()]);
    git(&work, &["init", "-b", "main"]);
    git(&work, &["remote", "add", "origin", path.to_str().unwrap()]);
    std::fs::write(work.join("README.md"), "# app\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "init"]);
    let main = git(&work, &["rev-parse", "HEAD"]);
    git(&work, &["checkout", "-b", "feat/one"]);
    std::fs::write(work.join("feature.txt"), "feature\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "feat one"]);
    let feature = git(&work, &["rev-parse", "HEAD"]);
    git(&work, &["push", "origin", "main", "feat/one"]);
    Origin {
        path,
        main,
        feature,
    }
}

pub fn config(origin: &Path, root: &Path, merge_strategy: &str, full_cmd: &str) -> String {
    format!(
        r#"
[repo]
forge = "git"
owner = "corp"
name = "app"
target_branch = "main"
remote_url = {origin:?}
poll_interval_secs = 2
gate_context = "locktender/gate"

[storage]
root_dir = {root:?}

[queue]
max_batch_size = 4
batch_wait_secs = 0
aging_points_per_min = 2
monster_diff_files_threshold = 40
max_flaky_retries = 0
main_update_policy = "smart"
merge_strategy = "{merge_strategy}"

[labels]
p0 = "mq:p0"
p1 = "mq:p1"
ready = "mq:ready"
low = "mq:low"
fast = "mq:fast"
rejected = "mq:rejected"

[runner]
backend = "local_slots"
batch_slots = [0]
full_cmd = {full_cmd:?}
fast_cmd = "true"
timeout_mins = 5
"#
    )
}
