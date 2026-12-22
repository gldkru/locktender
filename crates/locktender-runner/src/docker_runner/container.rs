//! Helpers around the `docker` CLI and the per-run directory shared with a container.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use locktender_core::SlotId;
use tokio::process::Command;

pub(super) fn sanitize_docker_token(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect::<String>()
        .trim_matches('_')
        .to_owned()
}

/// Parses the active memory portion of `docker stats --no-stream --format "{{.MemUsage}}"`
/// (e.g. `"1.5GiB / 8GiB"`, `"420.5MiB / 4GiB"`, `"850MB / 4GB"`, `"512KiB / 1GiB"`) into MiB.
pub fn parse_docker_mem_usage_mb(raw: &str) -> Option<u64> {
    let used_part = raw.split('/').next()?.trim();
    if used_part.is_empty() {
        return None;
    }
    let split_idx = used_part
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(used_part.len());
    let num: f64 = used_part[..split_idx].trim().parse().ok()?;
    let unit = used_part[split_idx..].trim().to_ascii_lowercase();
    let mb = match unit.as_str() {
        "gib" | "gb" | "g" => num * 1024.0,
        "mib" | "mb" | "m" | "" => num,
        "kib" | "kb" | "k" => num / 1024.0,
        "b" => num / (1024.0 * 1024.0),
        "tib" | "tb" | "t" => num * 1024.0 * 1024.0,
        _ => return None,
    };
    Some(mb.max(0.0).round() as u64)
}

#[cfg(unix)]
pub(super) fn current_uid_gid_spec() -> Option<String> {
    // SAFETY: `geteuid` and `getegid` are thread-safe POSIX syscalls with no memory arguments.
    unsafe {
        let uid = libc::geteuid();
        let gid = libc::getegid();
        Some(format!("{uid}:{gid}"))
    }
}

#[cfg(not(unix))]
pub(super) fn current_uid_gid_spec() -> Option<String> {
    None
}

pub(super) async fn force_remove_container(docker_bin: &str, container_name: &str) {
    let _ = Command::new(docker_bin)
        .args(["rm", "-f", container_name])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await;
}

/// Removes any orphan containers left behind by a prior crashed/restarted daemon for `(namespace, slot)`
/// using Docker labels (`locktender.namespace` + `locktender.slot`) so unique `run_id` container names
/// never strand containers across daemon restarts.
pub(super) async fn remove_slot_containers_by_label(
    docker_bin: &str,
    namespace: &str,
    slot: SlotId,
) {
    let out = Command::new(docker_bin)
        .args([
            "ps",
            "-aq",
            "--filter",
            &format!("label=locktender.namespace={namespace}"),
            "--filter",
            &format!("label=locktender.slot={slot}"),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .await;
    if let Ok(o) = out
        && o.status.success()
    {
        for line in String::from_utf8_lossy(&o.stdout).lines() {
            let id = line.trim();
            if !id.is_empty() {
                force_remove_container(docker_bin, id).await;
            }
        }
    }
}

/// Creates the per-run directory bind-mounted into the container: fresh (a stale one from a
/// previous daemon life is removed first) and private to the daemon user.
pub(super) fn create_private_run_dir(dir: &Path) -> std::io::Result<()> {
    let _ = std::fs::remove_dir_all(dir);
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)
}

/// Copies the container-written JUnit report into the daemon-owned `dst` (outside every mount).
pub(super) fn ingest_container_junit(src: &Path, dst: &Path) -> bool {
    let Some(xml) = crate::read_untrusted_junit(src) else {
        return false;
    };
    crate::create_log_file_nofollow(dst)
        .and_then(|mut f| std::io::Write::write_all(&mut f, &xml))
        .is_ok()
}

pub(super) async fn query_container_rss_mb(
    docker_bin: &str,
    container_name: &str,
    timeout: Duration,
) -> Option<u64> {
    let mut cmd = Command::new(docker_bin);
    cmd.args([
        "stats",
        "--no-stream",
        "--format",
        "{{.MemUsage}}",
        container_name,
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    let out = tokio::time::timeout(timeout, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    parse_docker_mem_usage_mb(String::from_utf8_lossy(&out.stdout).trim())
}
