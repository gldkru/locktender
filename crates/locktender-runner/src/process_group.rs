//! Signalling whole POSIX process groups, so helpers of a killed command die with it.

/// Sends `signal` to the group led by `pgid`, a child spawned with `process_group(0)`.
#[cfg(unix)]
pub(crate) fn signal_process_group(pgid: u32, signal: libc::c_int) {
    if pgid > 1 {
        // SAFETY: Sending a signal to negative `pgid` targets the POSIX process group
        // created via `Command::process_group(0)` where `pgid == child_pid`.
        unsafe {
            let _ = libc::kill(-(pgid as libc::pid_t), signal);
        }
    }
}

#[cfg(not(unix))]
pub(crate) fn signal_process_group(_pgid: u32, _signal: i32) {}

/// Kills the group on drop unless disarmed: covers timeouts and aborted tasks, where tokio's
/// `kill_on_drop` reaches only the direct child.
pub(crate) struct GroupKillGuard(Option<u32>);

impl GroupKillGuard {
    pub(crate) fn new(pgid: Option<u32>) -> Self {
        Self(pgid)
    }

    pub(crate) fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for GroupKillGuard {
    fn drop(&mut self) {
        if let Some(_pgid) = self.0 {
            #[cfg(unix)]
            signal_process_group(_pgid, libc::SIGKILL);
        }
    }
}
