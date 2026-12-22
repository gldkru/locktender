//! In-place binary upgrades for `locktender daemon` without interrupting a running CI slot.
//!
//! The daemon remembers the identity of its own executable. When a new binary is installed
//! at that path (atomic rename), it waits until the file has been stable for a few seconds,
//! gates it with `<new binary> check-config --config <cfg>`, then drains: no new slot runs
//! start, everything else (polling, landing, syncing) continues. Runs under a slot supervisor
//! (`RFC 0009`) are not waited for. Once nothing else runs, the daemon replaces itself with the new
//! binary ([`replace_process`]), which attaches to the supervised runs. A drain that outlives
//! [`DRAIN_DEADLINE`] ends anyway: the interrupted batch is requeued on startup.

use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant, SystemTime};

/// Exit status of a daemon that could not replace itself with a newly installed binary and relies
/// on the service manager to start it.
/// Non-zero so `Restart=on-failure` units restart it too.
pub const UPGRADE_EXIT_CODE: i32 = 75;

/// How long a new binary must stay unchanged before it is gated (guards half-written copies).
pub const STABLE_FOR: Duration = Duration::from_secs(5);

/// Longest drain before the daemon restarts anyway (one full run plus a flaky retry).
pub const DRAIN_DEADLINE: Duration = Duration::from_secs(60 * 60);

const GATE_TIMEOUT: Duration = Duration::from_secs(120);

/// Identity of an executable file: a new install always changes at least one field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fingerprint {
    dev: u64,
    ino: u64,
    len: u64,
    mtime: Option<SystemTime>,
}

impl Fingerprint {
    pub fn of(path: &Path) -> Option<Self> {
        let meta = std::fs::metadata(path).ok()?;
        #[cfg(unix)]
        let (dev, ino) = {
            use std::os::unix::fs::MetadataExt;
            (meta.dev(), meta.ino())
        };
        #[cfg(not(unix))]
        let (dev, ino) = (0, 0);
        Some(Self {
            dev,
            ino,
            len: meta.len(),
            mtime: meta.modified().ok(),
        })
    }
}

/// What the daemon loop must do after [`UpgradeWatcher::poll`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpgradeStep {
    /// Nothing to do; scheduling stays as it is.
    None,
    /// A stable new binary awaits validation: run [`gate_binary`], then report the verdict.
    Gate(Fingerprint),
    /// Validated binary installed: stop starting new slot runs.
    StartDrain,
    /// Drain was cancelled (the running binary is back, or a newer binary is unvalidated).
    StopDrain,
    /// Nothing left to wait for (or drain deadline passed): switch to the new binary.
    Exit { forced: bool },
}

/// Pure upgrade state machine; the caller supplies the file fingerprint and the clock.
#[derive(Debug)]
pub struct UpgradeWatcher {
    exe: PathBuf,
    running: Option<Fingerprint>,
    /// Latest differing fingerprint and when it was first seen in its current form.
    candidate: Option<(Fingerprint, Instant)>,
    gate_requested: bool,
    rejected: Option<Fingerprint>,
    /// Fingerprint that passed the gate and the instant the drain began.
    draining: Option<(Fingerprint, Instant)>,
}

impl UpgradeWatcher {
    /// Watches the executable of the current process; `None` if it cannot be resolved.
    pub fn for_current_exe() -> Option<Self> {
        let exe = std::env::current_exe().ok()?;
        let running = Fingerprint::of(&exe);
        Some(Self::new(exe, running))
    }

    pub fn new(exe: PathBuf, running: Option<Fingerprint>) -> Self {
        Self {
            exe,
            running,
            candidate: None,
            gate_requested: false,
            rejected: None,
            draining: None,
        }
    }

    pub fn exe(&self) -> &Path {
        &self.exe
    }

    pub fn is_draining(&self) -> bool {
        self.draining.is_some()
    }

    /// One observation. `current` is the executable's fingerprint now (`None` while missing,
    /// e.g. between unlink and create); `idle` is true when a restart would interrupt nothing.
    pub fn poll(&mut self, current: Option<Fingerprint>, idle: bool, now: Instant) -> UpgradeStep {
        let Some(current) = current else {
            return UpgradeStep::None;
        };
        if self.running.as_ref() == Some(&current) {
            // Reverted to the running binary: nothing to upgrade to.
            self.candidate = None;
            self.gate_requested = false;
            return if self.draining.take().is_some() {
                UpgradeStep::StopDrain
            } else {
                UpgradeStep::None
            };
        }
        if let Some((gated, since)) = &self.draining {
            if *gated == current {
                return if idle {
                    UpgradeStep::Exit { forced: false }
                } else if now.duration_since(*since) >= DRAIN_DEADLINE {
                    UpgradeStep::Exit { forced: true }
                } else {
                    UpgradeStep::None
                };
            }
            // Replaced again mid-drain: the newer binary must pass the gate first.
            self.draining = None;
            self.observe_candidate(current, now);
            return UpgradeStep::StopDrain;
        }
        if self.rejected.as_ref() == Some(&current) {
            return UpgradeStep::None;
        }
        self.observe_candidate(current, now);
        match &self.candidate {
            Some((fp, seen)) if !self.gate_requested && now.duration_since(*seen) >= STABLE_FOR => {
                self.gate_requested = true;
                UpgradeStep::Gate(fp.clone())
            }
            _ => UpgradeStep::None,
        }
    }

    /// Verdict of [`gate_binary`] for the fingerprint returned in [`UpgradeStep::Gate`].
    pub fn gate_result(&mut self, fp: Fingerprint, passed: bool, now: Instant) -> UpgradeStep {
        self.gate_requested = false;
        if self.candidate.as_ref().map(|(c, _)| c) != Some(&fp) {
            // The file changed while it was being validated; the new one is gated later.
            return UpgradeStep::None;
        }
        self.candidate = None;
        if passed {
            self.draining = Some((fp, now));
            UpgradeStep::StartDrain
        } else {
            self.rejected = Some(fp);
            UpgradeStep::None
        }
    }

    fn observe_candidate(&mut self, current: Fingerprint, now: Instant) {
        if self.candidate.as_ref().map(|(c, _)| c) != Some(&current) {
            self.candidate = Some((current, now));
            self.gate_requested = false;
        }
    }
}

/// Runs `<exe> check-config --config <config>`; `Ok(())` when the new binary starts and
/// accepts the live configuration, otherwise the reason.
pub async fn gate_binary(exe: &Path, config: &Path) -> Result<(), String> {
    let child = tokio::process::Command::new(exe)
        .arg("check-config")
        .arg("--config")
        .arg(config)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(GATE_TIMEOUT, child).await {
        Err(_) => Err(format!("timed out after {}s", GATE_TIMEOUT.as_secs())),
        Ok(Err(err)) => Err(format!("cannot execute: {err}")),
        Ok(Ok(out)) if out.status.success() => Ok(()),
        Ok(Ok(out)) => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            let stdout = String::from_utf8_lossy(&out.stdout);
            let msg = if stderr.trim().is_empty() {
                stdout
            } else {
                stderr
            };
            Err(format!("{}: {}", out.status, msg.trim()))
        }
    }
}

/// Continues as `exe` with the arguments, environment and pid of this process. If that fails, exits
/// with [`UPGRADE_EXIT_CODE`] so that the service manager starts the new binary.
pub fn replace_process(exe: &Path) -> ! {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let err = std::process::Command::new(exe)
            .args(std::env::args_os().skip(1))
            .exec();
        eprintln!("[locktender] cannot replace the process, exiting to be restarted: {err}");
    }
    #[cfg(not(unix))]
    let _ = exe;
    std::process::exit(UPGRADE_EXIT_CODE)
}

/// Reaps children that ended while the previous binary was being replaced by this one. Must run
/// before this process starts any child.
pub fn reap_inherited_children() {
    #[cfg(unix)]
    // SAFETY: non-blocking `waitpid` without a status pointer; nobody else waits for children yet.
    unsafe {
        while libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) > 0 {}
    }
}

/// Build identity printed by `--version` and at daemon start: crate version plus the commit
/// passed at build time via `LOCKTENDER_BUILD_COMMIT` (deploy builds run without `.git`).
pub fn build_version() -> &'static str {
    static VERSION: LazyLock<String> =
        LazyLock::new(|| match option_env!("LOCKTENDER_BUILD_COMMIT") {
            Some(commit) if !commit.is_empty() => {
                format!("{} ({commit})", env!("CARGO_PKG_VERSION"))
            }
            _ => env!("CARGO_PKG_VERSION").to_owned(),
        });
    VERSION.as_str()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fp(ino: u64) -> Fingerprint {
        Fingerprint {
            dev: 1,
            ino,
            len: 100,
            mtime: None,
        }
    }

    fn watcher() -> (UpgradeWatcher, Instant) {
        (
            UpgradeWatcher::new(PathBuf::from("/bin/pf"), Some(fp(1))),
            Instant::now(),
        )
    }

    #[test]
    fn new_binary_is_gated_only_after_it_stays_unchanged() {
        let (mut w, t0) = watcher();
        assert_eq!(w.poll(Some(fp(1)), false, t0), UpgradeStep::None);
        assert_eq!(w.poll(Some(fp(2)), false, t0), UpgradeStep::None);
        // Rewritten again before it settled: the stability clock restarts.
        assert_eq!(
            w.poll(Some(fp(3)), false, t0 + Duration::from_secs(4)),
            UpgradeStep::None
        );
        assert_eq!(
            w.poll(Some(fp(3)), false, t0 + Duration::from_secs(8)),
            UpgradeStep::None
        );
        assert_eq!(
            w.poll(Some(fp(3)), false, t0 + Duration::from_secs(9)),
            UpgradeStep::Gate(fp(3))
        );
        // Gate in flight: never requested twice.
        assert_eq!(
            w.poll(Some(fp(3)), false, t0 + Duration::from_secs(10)),
            UpgradeStep::None
        );
    }

    #[test]
    fn drain_waits_for_idle_then_exits() {
        let (mut w, t0) = watcher();
        w.poll(Some(fp(2)), false, t0);
        let t1 = t0 + STABLE_FOR;
        assert_eq!(w.poll(Some(fp(2)), false, t1), UpgradeStep::Gate(fp(2)));
        assert_eq!(w.gate_result(fp(2), true, t1), UpgradeStep::StartDrain);
        assert!(w.is_draining());
        assert_eq!(
            w.poll(Some(fp(2)), false, t1 + Duration::from_secs(600)),
            UpgradeStep::None
        );
        assert_eq!(
            w.poll(Some(fp(2)), true, t1 + Duration::from_secs(601)),
            UpgradeStep::Exit { forced: false }
        );
    }

    #[test]
    fn drain_past_deadline_exits_even_while_busy() {
        let (mut w, t0) = watcher();
        w.poll(Some(fp(2)), false, t0);
        w.poll(Some(fp(2)), false, t0 + STABLE_FOR);
        w.gate_result(fp(2), true, t0 + STABLE_FOR);
        assert_eq!(
            w.poll(Some(fp(2)), false, t0 + STABLE_FOR + DRAIN_DEADLINE),
            UpgradeStep::Exit { forced: true }
        );
    }

    #[test]
    fn rejected_binary_never_drains_until_replaced() {
        let (mut w, t0) = watcher();
        w.poll(Some(fp(2)), true, t0);
        let t1 = t0 + STABLE_FOR;
        assert_eq!(w.poll(Some(fp(2)), true, t1), UpgradeStep::Gate(fp(2)));
        assert_eq!(w.gate_result(fp(2), false, t1), UpgradeStep::None);
        assert!(!w.is_draining());
        assert_eq!(
            w.poll(Some(fp(2)), true, t1 + Duration::from_secs(60)),
            UpgradeStep::None
        );
        // A fixed binary is installed: it is gated afresh.
        let t2 = t1 + Duration::from_secs(61);
        w.poll(Some(fp(4)), true, t2);
        assert_eq!(
            w.poll(Some(fp(4)), true, t2 + STABLE_FOR),
            UpgradeStep::Gate(fp(4))
        );
    }

    #[test]
    fn replacement_mid_drain_stops_the_drain_until_the_newer_binary_passes() {
        let (mut w, t0) = watcher();
        w.poll(Some(fp(2)), false, t0);
        w.poll(Some(fp(2)), false, t0 + STABLE_FOR);
        w.gate_result(fp(2), true, t0 + STABLE_FOR);
        let t1 = t0 + Duration::from_secs(30);
        assert_eq!(w.poll(Some(fp(3)), true, t1), UpgradeStep::StopDrain);
        assert!(!w.is_draining());
        // Idle, but the newer binary is not validated yet: no exit.
        assert_eq!(
            w.poll(Some(fp(3)), true, t1 + Duration::from_secs(1)),
            UpgradeStep::None
        );
        assert_eq!(
            w.poll(Some(fp(3)), true, t1 + STABLE_FOR),
            UpgradeStep::Gate(fp(3))
        );
        // A gate verdict for a stale fingerprint is ignored.
        assert_eq!(
            w.gate_result(fp(2), true, t1 + STABLE_FOR),
            UpgradeStep::None
        );
        assert!(!w.is_draining());
    }

    #[test]
    fn restoring_the_running_binary_cancels_the_drain() {
        let (mut w, t0) = watcher();
        w.poll(Some(fp(2)), false, t0);
        w.poll(Some(fp(2)), false, t0 + STABLE_FOR);
        w.gate_result(fp(2), true, t0 + STABLE_FOR);
        assert_eq!(
            w.poll(Some(fp(1)), true, t0 + Duration::from_secs(20)),
            UpgradeStep::StopDrain
        );
        assert_eq!(
            w.poll(None, true, t0 + Duration::from_secs(21)),
            UpgradeStep::None
        );
    }
}
