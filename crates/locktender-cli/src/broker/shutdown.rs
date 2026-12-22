//! Termination signals of the daemon, observed even while a reconcile pass is in progress.

use std::pin::pin;
use std::time::Duration;

/// How long a pass may finish after a signal. Dropping it afterwards equals a crash at that
/// point, which boot recovery handles; it must fit systemd's `TimeoutStopSec`.
const PASS_GRACE: Duration = Duration::from_secs(5);

/// SIGTERM (`systemctl stop`) and SIGINT (Ctrl-C).
pub(super) struct ShutdownSignal {
    #[cfg(unix)]
    term: tokio::signal::unix::Signal,
    #[cfg(unix)]
    int: tokio::signal::unix::Signal,
}

impl ShutdownSignal {
    /// From here on the signals no longer kill the process.
    #[cfg(unix)]
    pub fn install() -> std::io::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            term: signal(SignalKind::terminate())?,
            int: signal(SignalKind::interrupt())?,
        })
    }

    #[cfg(not(unix))]
    pub fn install() -> std::io::Result<Self> {
        Ok(Self {})
    }

    #[cfg(unix)]
    pub async fn recv(&mut self) {
        tokio::select! {
            _ = self.term.recv() => {}
            _ = self.int.recv() => {}
        }
    }

    #[cfg(not(unix))]
    pub async fn recv(&mut self) {
        let _ = tokio::signal::ctrl_c().await;
    }

    /// Runs `pass`; `None` means a signal arrived, and the pass got [`PASS_GRACE`] to finish.
    pub async fn guard<T>(&mut self, pass: impl Future<Output = T>) -> Option<T> {
        let mut pass = pin!(pass);
        tokio::select! {
            out = &mut pass => Some(out),
            () = self.recv() => {
                let _ = tokio::time::timeout(PASS_GRACE, pass).await;
                None
            }
        }
    }
}
