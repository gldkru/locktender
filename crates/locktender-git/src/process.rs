//! Spawning host `git` commands: hardened local ones, and network ones bounded by a deadline.

use std::io::Read;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::GitError;

/// Environment of every local (non-network) host `git` command: no `/etc/gitconfig` or
/// `~/.gitconfig` (whose filter/driver/LFS definitions a fork's `.gitattributes` could trigger),
/// no prompts, and no LFS smudge network fetches with host credentials. Shared verbatim with the
/// `remote_slots` worker script.
pub const HOST_GIT_ENV: &[(&str, &str)] = &[
    ("GIT_CONFIG_NOSYSTEM", "1"),
    ("GIT_CONFIG_GLOBAL", "/dev/null"),
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GIT_LFS_SKIP_SMUDGE", "1"),
];

/// `-c` overrides of every local host `git` command, so content written into a slot by CI or
/// `regenerate` code (hooks, fsmonitor, filters, submodules, transports) never executes on the host.
/// Paired with an explicit `--git-dir`/`--work-tree`, the worktree's own `.git` entry is never
/// consulted. Shared verbatim with the `remote_slots` worker script.
pub const HOST_GIT_CONFIG: &[&str] = &[
    "core.fsmonitor=false",
    "core.hooksPath=/dev/null",
    "core.untrackedCache=false",
    "core.sshCommand=",
    "filter.lfs.process=",
    "filter.lfs.smudge=",
    "filter.lfs.clean=",
    "filter.lfs.required=false",
    "submodule.recurse=false",
    "diff.external=",
    "protocol.allow=never",
    "advice.detachedHead=false",
];

/// Default deadline of one fetch or push.
pub const DEFAULT_NETWORK_TIMEOUT: Duration = Duration::from_secs(300);
/// Wait for the output pipes after `git` itself exited: a background helper it left behind (e.g.
/// an SSH `ControlPersist` master) may hold them open for much longer.
const PIPE_DRAIN_GRACE: Duration = Duration::from_secs(1);
const MAX_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Limits of a network `git` command: a deadline, and a flag that aborts it early on shutdown.
#[derive(Debug, Clone)]
pub struct NetworkLimits {
    pub timeout: Duration,
    pub cancel: Arc<AtomicBool>,
}

impl Default for NetworkLimits {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_NETWORK_TIMEOUT,
            cancel: Arc::default(),
        }
    }
}

/// A local host `git` command hardened with [`HOST_GIT_ENV`] and [`HOST_GIT_CONFIG`].
pub(crate) fn local_git() -> Command {
    let mut cmd = Command::new("git");
    cmd.envs(HOST_GIT_ENV.iter().copied());
    for kv in HOST_GIT_CONFIG {
        cmd.arg("-c").arg(kv);
    }
    cmd
}

/// A host `git` command that talks to a remote (clone/fetch/push). It keeps system/global config
/// (credential helpers, `core.sshCommand`, `insteadOf`) so authentication works as configured, but
/// never prompts, never runs LFS filters, and never recurses into submodules. Run it with
/// [`run_network_git`].
pub fn network_git() -> Command {
    let mut cmd = Command::new("git");
    cmd.env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_LFS_SKIP_SMUDGE", "1")
        .args([
            "-c",
            "submodule.recurse=false",
            "-c",
            "fetch.recurseSubmodules=false",
        ]);
    cmd
}

/// Runs a prepared `git` command, returning stdout or a `CommandFailed` carrying trimmed stderr.
pub(crate) fn run_git_output(mut cmd: Command, cmd_desc: String) -> Result<String, GitError> {
    let output = cmd.output().map_err(|source| GitError::Io {
        cmd: cmd_desc.clone(),
        source,
    })?;
    stdout_or_failure(&output, cmd_desc)
}

pub(crate) fn stdout_or_failure(output: &Output, cmd: String) -> Result<String, GitError> {
    if !output.status.success() {
        return Err(GitError::CommandFailed {
            cmd,
            code: output.status.code(),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        });
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Sends SIGKILL to the process group led by `pid`.
pub(crate) fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    {
        let _ = Command::new("kill")
            .args(["-KILL", "--", &format!("-{pid}")])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
    #[cfg(not(unix))]
    let _ = pid;
}

/// Runs a [`network_git`] command in its own process group (so its `ssh` dies with it) and kills
/// the group once `limits` are exceeded. Blocking: call it off the async runtime.
pub fn run_network_git(
    mut cmd: Command,
    cmd_desc: &str,
    limits: &NetworkLimits,
) -> Result<Output, GitError> {
    let io_err = |source| GitError::Io {
        cmd: cmd_desc.to_owned(),
        source,
    };
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let started = Instant::now();
    let mut child = cmd.spawn().map_err(io_err)?;
    let stdout = PipeCapture::start(child.stdout.take());
    let stderr = PipeCapture::start(child.stderr.take());

    let mut poll = Duration::from_millis(1);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {}
            Err(source) => {
                kill_and_reap(&mut child);
                return Err(io_err(source));
            }
        }
        if limits.cancel.load(Ordering::Relaxed) {
            kill_and_reap(&mut child);
            return Err(GitError::Cancelled {
                cmd: cmd_desc.to_owned(),
            });
        }
        if started.elapsed() >= limits.timeout {
            kill_and_reap(&mut child);
            return Err(GitError::TimedOut {
                cmd: cmd_desc.to_owned(),
                secs: limits.timeout.as_secs(),
            });
        }
        std::thread::sleep(poll);
        poll = (poll * 2).min(MAX_POLL_INTERVAL);
    };
    let drain_until = Instant::now() + PIPE_DRAIN_GRACE;
    Ok(Output {
        status,
        stdout: stdout.finish(drain_until),
        stderr: stderr.finish(drain_until),
    })
}

fn kill_and_reap(child: &mut Child) {
    kill_process_group(child.id());
    let _ = child.kill();
    let _ = child.wait();
}

struct PipeCapture {
    buf: Arc<Mutex<Vec<u8>>>,
    eof: Receiver<()>,
}

impl PipeCapture {
    fn start(pipe: Option<impl Read + Send + 'static>) -> Self {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let (tx, eof) = channel();
        if let Some(mut pipe) = pipe {
            let sink = Arc::clone(&buf);
            std::thread::spawn(move || {
                let mut chunk = [0u8; 8192];
                while let Ok(n) = pipe.read(&mut chunk) {
                    if n == 0 {
                        break;
                    }
                    sink.lock()
                        .expect("pipe buffer")
                        .extend_from_slice(&chunk[..n]);
                }
                let _ = tx.send(());
            });
        }
        Self { buf, eof }
    }

    /// Everything read by EOF, or by `deadline` if something still holds the pipe open.
    fn finish(self, deadline: Instant) -> Vec<u8> {
        let _ = self
            .eof
            .recv_timeout(deadline.saturating_duration_since(Instant::now()));
        std::mem::take(&mut *self.buf.lock().expect("pipe buffer"))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn sh(script: &str) -> Command {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", script]);
        cmd
    }

    fn limits(timeout: Duration) -> NetworkLimits {
        NetworkLimits {
            timeout,
            ..NetworkLimits::default()
        }
    }

    fn alive(pid: &str) -> bool {
        // A zombie awaiting its reaper is dead for our purposes.
        let out = Command::new("ps")
            .args(["-o", "stat=", "-p", pid])
            .output()
            .unwrap();
        let stat = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        !stat.is_empty() && !stat.starts_with('Z')
    }

    #[test]
    fn deadline_kills_the_command_and_its_helpers() {
        let tmp = tempfile::TempDir::new().unwrap();
        let pid_file = tmp.path().join("pid");
        let script = format!("sleep 60 & echo $! > {}; wait", pid_file.display());
        let started = Instant::now();
        let err = run_network_git(
            sh(&script),
            "git fetch",
            &limits(Duration::from_millis(500)),
        )
        .unwrap_err();
        assert!(matches!(err, GitError::TimedOut { .. }), "{err}");
        assert!(!err.is_permanent_assembly_error());
        assert!(started.elapsed() < Duration::from_secs(10));
        let helper = std::fs::read_to_string(&pid_file).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert!(!alive(helper.trim()), "helper outlived the deadline");
    }

    #[test]
    fn cancel_aborts_a_running_command() {
        let limits = limits(Duration::from_secs(60));
        let cancel = Arc::clone(&limits.cancel);
        let canceller = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            cancel.store(true, Ordering::Relaxed);
        });
        let started = Instant::now();
        let err = run_network_git(sh("sleep 60"), "git push", &limits).unwrap_err();
        canceller.join().unwrap();
        assert!(matches!(err, GitError::Cancelled { .. }), "{err}");
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn helper_holding_the_pipes_does_not_block_a_finished_command() {
        let started = Instant::now();
        let out = run_network_git(
            sh("echo done; echo warn >&2; sleep 5 &"),
            "git fetch",
            &limits(Duration::from_secs(60)),
        )
        .unwrap();
        assert!(out.status.success());
        assert_eq!(out.stdout, b"done\n");
        assert_eq!(out.stderr, b"warn\n");
        assert!(started.elapsed() < Duration::from_secs(4));
    }
}
