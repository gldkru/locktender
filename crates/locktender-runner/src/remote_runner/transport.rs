//! SSH transport to remote slot workers (`"local"` runs the same scripts in a local shell).

use std::process::Stdio;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use super::RemoteSlotNodeConfig;
use super::script::cleanup_script;
use crate::AdapterError;
use crate::process_group::GroupKillGuard;

/// Upper bound for one short control script (`init`, cleanup, JUnit fetch) on a worker: a hung
/// `ssh` must never stall the slot's task.
const REMOTE_SHELL_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) async fn run_remote_shell(ssh_host: &str, script: &str) -> Result<String, AdapterError> {
    run_remote_shell_bounded(ssh_host, script, REMOTE_SHELL_TIMEOUT).await
}

/// Runs `script` on `ssh_host`, killing the transport and its local children if it has not
/// finished within `timeout`.
pub(super) async fn run_remote_shell_bounded(
    ssh_host: &str,
    script: &str,
    timeout: Duration,
) -> Result<String, AdapterError> {
    tokio::time::timeout(timeout, run_remote_shell_unbounded(ssh_host, script))
        .await
        .map_err(|_| {
            AdapterError::Runner(format!(
                "remote command on `{ssh_host}` timed out after {timeout:?}"
            ))
        })?
}

async fn run_remote_shell_unbounded(ssh_host: &str, script: &str) -> Result<String, AdapterError> {
    let mut cmd = if ssh_host == "local" {
        let mut c = Command::new("/bin/sh");
        c.arg("-s");
        c
    } else {
        let mut c = Command::new("ssh");
        c.args([
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            ssh_host,
            "/bin/sh -s",
        ]);
        c
    };
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    cmd.process_group(0);

    let mut child = cmd.spawn().map_err(|e| {
        AdapterError::Runner(format!("remote shell spawn failed ({ssh_host}): {e}"))
    })?;
    let group = GroupKillGuard::new(child.id());
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(script.as_bytes())
            .await
            .map_err(|e| AdapterError::Runner(format!("remote stdin write failed: {e}")))?;
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| AdapterError::Runner(format!("remote shell wait failed: {e}")))?;
    group.disarm();
    if !out.status.success() {
        return Err(AdapterError::Runner(format!(
            "remote command on `{ssh_host}` exited {:?}: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

pub(super) async fn stop_remote_slot_processes(
    node: &RemoteSlotNodeConfig,
    unit_name: &str,
    pgid_file: &str,
) {
    let cleanup_script = cleanup_script(node, unit_name, pgid_file);
    let _ = run_remote_shell(&node.ssh_host, &cleanup_script).await;
}

/// Long-lived shell reading the execution script of one run from its stdin.
pub(super) fn exec_transport(ssh_host: &str) -> Command {
    let mut transport = if ssh_host == "local" {
        let mut c = Command::new("/bin/sh");
        c.arg("-s");
        c
    } else {
        let mut c = Command::new("ssh");
        c.args([
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            ssh_host,
            "/bin/sh -s",
        ]);
        c
    };
    transport
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    transport.process_group(0);
    transport.kill_on_drop(true);
    transport
}
