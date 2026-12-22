//! Daemon side of slot supervisors (`RFC 0009`): starting, polling, stopping and re-attaching runs
//! that live in their own process. Everything here blocks for at most a few seconds.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Seek, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use locktender_core::SlotId;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use super::request::RunRequest;
use super::supervise::FinishedRun;
use crate::process_group::signal_process_group;
use crate::{POSIX_EX_TEMPFAIL, SlotRunMetrics};

/// Lock in the project's `root_dir`, next to the runs directory, held by the daemon using it.
pub const DAEMON_LOCK_FILE: &str = "daemon.lock";
/// Version of the files in the runs directory.
pub(super) const FORMAT: u32 = 1;
/// How long a supervisor may take to tear its run down before it is killed.
const STOP_TIMEOUT: Duration = Duration::from_secs(8);
/// How long a supervisor may take to report the process it spawned.
const STARTED_TIMEOUT: Duration = Duration::from_secs(2);

/// Runs slot commands under supervisor processes that outlive the daemon.
#[derive(Debug, Clone)]
pub struct DetachedConfig {
    /// Binary providing the `slot-supervisor` command.
    pub supervisor_exe: PathBuf,
    pub runs_dir: PathBuf,
}

/// Files of the current run of one slot.
#[derive(Debug, Clone)]
pub(super) struct RunFiles {
    dir: PathBuf,
    slot: SlotId,
}

impl RunFiles {
    pub(super) fn new(dir: &Path, slot: SlotId) -> Self {
        Self {
            dir: dir.to_path_buf(),
            slot,
        }
    }

    /// The request, locked for as long as the supervisor lives.
    fn request(&self) -> PathBuf {
        self.dir.join(format!("slot-{}.json", self.slot))
    }

    fn started(&self) -> PathBuf {
        self.dir.join(format!("slot-{}.started.json", self.slot))
    }

    pub(super) fn rss(&self) -> PathBuf {
        self.dir.join(format!("slot-{}.rss", self.slot))
    }

    fn result(&self) -> PathBuf {
        self.dir.join(format!("slot-{}.result.json", self.slot))
    }

    fn supervisor_alive(&self) -> bool {
        is_locked(&self.request())
    }

    fn remove(&self) {
        for path in [self.request(), self.started(), self.rss(), self.result()] {
            let _ = std::fs::remove_file(path);
        }
    }

    pub(super) fn write_started(&self, started: &Started) -> std::io::Result<()> {
        write_atomically(&self.started(), started)
    }

    pub(super) fn write_result(&self, result: &FinishedRun) -> std::io::Result<()> {
        write_atomically(&self.result(), result)
    }
}

/// Written by the supervisor once the command runs. Fields keep their meaning in every format, so
/// any daemon can stop any run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Started {
    pub(super) pid: u32,
    pub(super) pgid: Option<u32>,
    pub(super) scope_unit: Option<String>,
}

fn write_atomically<T: Serialize>(path: &Path, value: &T) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(value)?)?;
    std::fs::rename(&tmp, path)
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Option<T> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

/// Whether another open file holds the exclusive lock on `path`.
pub(super) fn is_locked(path: &Path) -> bool {
    File::open(path).is_ok_and(|f| matches!(f.try_lock_shared(), Err(TryLockError::WouldBlock)))
}

pub(super) enum DetachedPoll {
    Running,
    Finished(FinishedRun),
}

/// One run executed by a supervisor process.
#[derive(Debug, Clone)]
pub(super) struct DetachedRun {
    files: RunFiles,
    pub(super) request: RunRequest,
    /// Supervisor pid if it is a child of this process and must be reaped by it.
    child_pid: Option<u32>,
}

impl DetachedRun {
    /// Starts a supervisor for `request`. The previous run of the slot must be over.
    pub(super) fn spawn(cfg: &DetachedConfig, request: RunRequest) -> std::io::Result<Self> {
        std::fs::create_dir_all(&cfg.runs_dir)?;
        let files = RunFiles::new(&cfg.runs_dir, request.spec.slot);
        if files.supervisor_alive() {
            return Err(std::io::Error::other(
                "the previous run of this slot is still alive",
            ));
        }
        files.remove();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(files.request())?;
        file.try_lock()?;
        file.write_all(&serde_json::to_vec(&request)?)?;
        file.rewind()?;
        let mut cmd = Command::new(&cfg.supervisor_exe);
        cmd.arg("slot-supervisor")
            .arg(&cfg.runs_dir)
            // The lock belongs to the open file, so it now lasts as long as the supervisor.
            .stdin(Stdio::from(file))
            .stdout(Stdio::null());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            // Ctrl-C in the daemon's terminal reaches the run through the daemon only.
            cmd.process_group(0);
        }
        let child = cmd.spawn()?;
        Ok(Self {
            files,
            request,
            child_pid: Some(child.id()),
        })
    }

    /// Runs found in `runs_dir`, running or finished. Runs that ended without a result or were
    /// written in an unknown format are stopped and dropped.
    pub(super) fn attach_all(runs_dir: &Path) -> Vec<Self> {
        let mut runs = Vec::new();
        for files in all_run_files(runs_dir) {
            let request = read_json::<RunRequest>(&files.request())
                .filter(|r| r.format == FORMAT && r.spec.slot == files.slot);
            let alive = files.supervisor_alive();
            match request {
                Some(request) if alive || files.result().exists() => {
                    let child_pid = read_json::<Started>(&files.started())
                        .map(|s| s.pid)
                        .filter(|&pid| alive && is_running_child(pid));
                    runs.push(Self {
                        files,
                        request,
                        child_pid,
                    });
                }
                _ => {
                    stop(&files, false);
                    files.remove();
                }
            }
        }
        runs
    }

    pub(super) fn poll(&self) -> DetachedPoll {
        if self.files.supervisor_alive() {
            return DetachedPoll::Running;
        }
        self.reap();
        DetachedPoll::Finished(
            read_json(&self.files.result()).unwrap_or_else(|| self.finish_lost_run()),
        )
    }

    pub(super) fn live_rss_mb(&self) -> u64 {
        std::fs::read_to_string(self.files.rss())
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    }

    /// Ends the run and forgets it.
    pub(super) fn stop(&self) {
        stop(&self.files, false);
        self.reap();
        self.files.remove();
    }

    fn reap(&self) {
        #[cfg(unix)]
        if let Some(pid) = self.child_pid {
            // SAFETY: `waitpid` on our own child, which released its lock by exiting; without a
            // status pointer. Fails harmlessly if it was reaped before.
            unsafe {
                libc::waitpid(pid as libc::pid_t, std::ptr::null_mut(), 0);
            }
        }
    }

    /// The supervisor was killed: cleans up after it and reports an infrastructure failure.
    fn finish_lost_run(&self) -> FinishedRun {
        stop(&self.files, true);
        let host = &self.request.baseline_host;
        FinishedRun {
            passed: false,
            log_tail: "[locktender] slot supervisor was killed before the run finished\n".into(),
            metrics: SlotRunMetrics {
                warmth: self.request.warmth,
                duration_secs: 0,
                peak_pgid_rss_mb: 0,
                baseline_host_used_ram_mb: host.used_ram_mb(),
                peak_host_used_ram_mb: host.used_ram_mb(),
                peak_load1: host.load1,
                peak_cpu_psi_pct: host.cpu_psi_pct,
                allocated_cores: self
                    .request
                    .spec
                    .allocated_cores
                    .unwrap_or(host.total_cores),
                log_path: Some(self.request.log_path.to_string_lossy().into_owned()),
                junit_path: None,
                exit_code: Some(POSIX_EX_TEMPFAIL),
            },
        }
    }
}

fn all_run_files(runs_dir: &Path) -> Vec<RunFiles> {
    std::fs::read_dir(runs_dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            let slot = name.strip_prefix("slot-")?.strip_suffix(".json")?;
            Some(RunFiles::new(runs_dir, slot.parse().ok()?))
        })
        .collect()
}

/// Stops every run in `runs_dir`: for a project that no longer uses supervised slots.
pub fn stop_detached_runs(runs_dir: &Path) {
    for files in all_run_files(runs_dir) {
        stop(&files, false);
        files.remove();
    }
}

/// Makes the supervisor, if alive, tear its run down; kills what a dead one left behind.
/// `watched`: the run was alive a moment ago as far as this process knows.
fn stop(files: &RunFiles, watched: bool) {
    let trust_group = files.supervisor_alive() || watched;
    if !files.supervisor_alive() && files.result().exists() {
        return;
    }
    let mut started = read_json::<Started>(&files.started());
    let begun = Instant::now();
    while started.is_none() && files.supervisor_alive() && begun.elapsed() < STARTED_TIMEOUT {
        std::thread::sleep(Duration::from_millis(20));
        started = read_json(&files.started());
    }
    let Some(started) = started else { return };
    #[cfg(unix)]
    {
        if files.supervisor_alive() {
            signal_pid(started.pid, libc::SIGTERM);
            let begun = Instant::now();
            while files.supervisor_alive() && begun.elapsed() < STOP_TIMEOUT {
                std::thread::sleep(Duration::from_millis(20));
            }
            if !files.supervisor_alive() {
                return;
            }
            signal_pid(started.pid, libc::SIGKILL);
        }
        // Reached only if the supervisor could not clean up. If it died long ago, its group id may
        // belong to someone else by now.
        if let Some(pgid) = started.pgid
            && (trust_group || group_runs_slot(pgid, files.slot))
        {
            signal_process_group(pgid, libc::SIGKILL);
        }
    }
    if let Some(unit) = started.scope_unit {
        let _ = Command::new("systemctl")
            .args(["--user", "kill", "--signal=SIGKILL", "--", &unit])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

#[cfg(unix)]
fn signal_pid(pid: u32, signal: libc::c_int) {
    if pid > 1 {
        // SAFETY: plain signal to a process known to be alive through its lock.
        unsafe {
            libc::kill(pid as libc::pid_t, signal);
        }
    }
}

/// `true` if `pid` is a child of this process that has not exited.
#[cfg(unix)]
fn is_running_child(pid: u32) -> bool {
    // SAFETY: non-blocking `waitpid` without a status pointer; fails for foreign processes.
    pid > 1
        && unsafe { libc::waitpid(pid as libc::pid_t, std::ptr::null_mut(), libc::WNOHANG) } == 0
}

#[cfg(not(unix))]
fn is_running_child(_pid: u32) -> bool {
    false
}

/// Whether a process of group `pgid` was started for `slot`, judging by its environment. Always
/// `false` where `/proc` does not tell.
#[cfg(unix)]
fn group_runs_slot(pgid: u32, slot: SlotId) -> bool {
    let marker = format!("LOCKTENDER_SLOT_ID={slot}");
    let Ok(procs) = std::fs::read_dir("/proc") else {
        return false;
    };
    procs.flatten().any(|entry| {
        let pid = entry
            .file_name()
            .to_str()
            .and_then(|name| name.parse::<libc::pid_t>().ok());
        // SAFETY: `getpgid` only reads the group of an arbitrary pid.
        pid.is_some_and(|pid| unsafe { libc::getpgid(pid) } == pgid as libc::pid_t)
            && std::fs::read(entry.path().join("environ"))
                .is_ok_and(|env| env.split(|&b| b == 0).any(|var| var == marker.as_bytes()))
    })
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::os::unix::process::CommandExt;

    use super::*;

    fn sleeper(slot: &str) -> std::process::Child {
        Command::new("sleep")
            .arg("30")
            .env("LOCKTENDER_SLOT_ID", slot)
            .process_group(0)
            .spawn()
            .unwrap()
    }

    fn leave_record(runs_dir: &Path, request: &str, pgid: u32) {
        std::fs::write(runs_dir.join("slot-0.json"), request).unwrap();
        let started = Started {
            pid: pgid,
            pgid: Some(pgid),
            scope_unit: None,
        };
        write_atomically(&runs_dir.join("slot-0.started.json"), &started).unwrap();
    }

    #[test]
    fn record_of_a_dead_supervisor_kills_its_own_leftovers_only() {
        let tmp = tempfile::TempDir::new().unwrap();
        // The recorded group id was taken over by a process of another slot.
        let mut foreign = sleeper("1");
        leave_record(tmp.path(), "{}", foreign.id());
        assert!(DetachedRun::attach_all(tmp.path()).is_empty());
        std::thread::sleep(Duration::from_millis(100));
        assert!(foreign.try_wait().unwrap().is_none(), "killed a stranger");
        foreign.kill().unwrap();
        foreign.wait().unwrap();

        let mut leftover = sleeper("0");
        // `exec` of the child sets its environment slightly after `spawn` returns.
        std::thread::sleep(Duration::from_millis(100));
        leave_record(tmp.path(), "{}", leftover.id());
        assert!(DetachedRun::attach_all(tmp.path()).is_empty());
        assert!(!leftover.wait().unwrap().success());
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
    }

    #[test]
    fn living_run_of_an_unknown_format_is_stopped() {
        let tmp = tempfile::TempDir::new().unwrap();
        let request = tmp.path().join("slot-0.json");
        std::fs::write(&request, r#"{"format": 999}"#).unwrap();
        let lock = File::open(&request).unwrap();
        lock.try_lock().unwrap();
        let mut supervisor = Command::new("sleep")
            .arg("30")
            .stdin(Stdio::from(lock))
            .process_group(0)
            .spawn()
            .unwrap();
        let started = Started {
            pid: supervisor.id(),
            pgid: None,
            scope_unit: None,
        };
        write_atomically(&tmp.path().join("slot-0.started.json"), &started).unwrap();
        assert!(DetachedRun::attach_all(tmp.path()).is_empty());
        assert!(!supervisor.wait().unwrap().success());
    }
}
