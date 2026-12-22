//! The slot supervisor process (`RFC 0009`): executes the run request it gets as stdin and
//! publishes the result as a file, whether or not the daemon is still there.

use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use locktender_resources::host_probe::sample_admission_host_snapshot;
use tokio::sync::oneshot;

use super::detached::{DAEMON_LOCK_FILE, RunFiles, Started, is_locked};
use super::request::RunRequest;
use super::supervise::SlotSupervisor;
use crate::process_group::GroupKillGuard;

/// A run without a daemon is given up after this time.
const ORPHAN_GRACE: Duration = Duration::from_secs(10 * 60);
const ORPHAN_CHECK_EVERY: Duration = Duration::from_secs(15);

/// Entry point of `locktender slot-supervisor <runs_dir>`.
pub async fn run_slot_supervisor(runs_dir: &Path) -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut raw = String::new();
    // The daemon locked this file; stdin stays open, and so locked, until this process ends.
    std::io::stdin().read_to_string(&mut raw)?;
    let request: RunRequest = serde_json::from_str(&raw)?;
    let files = RunFiles::new(runs_dir, request.spec.slot);

    // Installed before anything is spawned: from here on SIGTERM tears the run down.
    let mut term = signal(SignalKind::terminate())?;
    let (child, sink) = request.spawn()?;
    let pgid = child.id();
    let mut rss_file = std::fs::File::create(files.rss())?;
    let guard = GroupKillGuard::new(pgid);
    files.write_started(&Started {
        pid: std::process::id(),
        pgid,
        scope_unit: request.scope_unit(),
    })?;
    guard.disarm();

    let supervisor = SlotSupervisor::new(&request, pgid, sample_admission_host_snapshot, sink);
    let live_rss_mb = Arc::clone(&supervisor.live_rss_mb);
    let (cancel_tx, cancel_rx) = oneshot::channel();
    let mut cancel_tx = Some(cancel_tx);
    let run = supervisor.run(child, cancel_rx);
    tokio::pin!(run);
    let daemon_lock = runs_dir.with_file_name(DAEMON_LOCK_FILE);
    let orphaned = wait_until_orphaned(&daemon_lock, ORPHAN_GRACE, ORPHAN_CHECK_EVERY);
    tokio::pin!(orphaned);
    let mut rss_tick = tokio::time::interval(Duration::from_secs(1));

    let finished = loop {
        tokio::select! {
            finished = &mut run => break finished,
            _ = term.recv() => {
                cancel_tx.take();
            }
            () = &mut orphaned, if cancel_tx.is_some() => {
                eprintln!(
                    "[locktender] no daemon for {}s: cancelling the run on slot-{}",
                    ORPHAN_GRACE.as_secs(),
                    request.spec.slot
                );
                cancel_tx.take();
            }
            _ = rss_tick.tick() => write_rss(&mut rss_file, live_rss_mb.load(Ordering::Relaxed)),
        }
    };
    match finished {
        Some(result) => files.write_result(&result),
        None => Ok(()),
    }
}

/// Overwrites the value in place; the fixed width leaves no remains of a longer one.
fn write_rss(file: &mut std::fs::File, mb: u64) {
    use std::io::Seek;
    let _ = file.rewind();
    let _ = file.write_all(format!("{mb:<20}").as_bytes());
}

/// Returns once `daemon_lock` was free at every check for `grace`.
async fn wait_until_orphaned(daemon_lock: &Path, grace: Duration, every: Duration) {
    let mut free_since: Option<Instant> = None;
    loop {
        tokio::time::sleep(every).await;
        if is_locked(daemon_lock) {
            free_since = None;
        } else if free_since.get_or_insert_with(Instant::now).elapsed() >= grace {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn run_is_orphaned_only_after_the_daemon_was_gone_for_the_whole_grace() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join(DAEMON_LOCK_FILE);
        let (grace, every) = (Duration::from_millis(100), Duration::from_millis(5));
        let daemon = std::fs::File::create(&path).unwrap();
        daemon.try_lock().unwrap();
        let wait = wait_until_orphaned(&path, grace, every);
        tokio::pin!(wait);
        assert!(
            tokio::time::timeout(grace * 3, &mut wait).await.is_err(),
            "daemon is alive"
        );
        drop(daemon);
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("daemon is gone");
    }
}
