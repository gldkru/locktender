//! `systemctl stop` sends SIGTERM: the daemon must take its slot processes down with it.

use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

use crate::fixture;

const BIN: &str = env!("CARGO_BIN_EXE_locktender");

fn wait_for<T>(what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
    let started = Instant::now();
    loop {
        if let Some(value) = probe() {
            return value;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "timed out: {what}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn alive(pid: &str) -> bool {
    let out = Command::new("ps")
        .args(["-o", "stat=", "-p", pid])
        .output()
        .unwrap();
    let stat = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    !stat.is_empty() && !stat.starts_with('Z')
}

struct Daemon(Child);

impl Daemon {
    fn start(config: &Path) -> Self {
        let child = Command::new(BIN)
            .args(["daemon", "--config"])
            .arg(config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        Self(child)
    }

    fn terminate(&mut self) -> ExitStatus {
        let pid = self.0.id().to_string();
        assert!(
            Command::new("kill")
                .args(["-TERM", &pid])
                .status()
                .unwrap()
                .success()
        );
        wait_for("daemon exit", || self.0.try_wait().unwrap())
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn sigterm_stops_running_slots_and_exits_cleanly() {
    let tmp = TempDir::new().unwrap();
    let origin = fixture::origin(tmp.path());
    let pid_file = tmp.path().join("slot.pid");
    let config = tmp.path().join("locktender.toml");
    let slot_cmd = format!("sleep 300 & echo $! > {}; wait", pid_file.display());
    std::fs::write(
        &config,
        fixture::config(&origin.path, &tmp.path().join("root"), "no_ff", &slot_cmd),
    )
    .unwrap();
    let enqueued = Command::new(BIN)
        .args(["enqueue", "--branch", "feat/one", "--config"])
        .arg(&config)
        .output()
        .unwrap();
    assert!(
        enqueued.status.success(),
        "{}",
        String::from_utf8_lossy(&enqueued.stderr)
    );

    let mut daemon = Daemon::start(&config);
    let slot_pid = wait_for("slot start", || {
        std::fs::read_to_string(&pid_file)
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    });
    assert!(alive(&slot_pid));

    let status = daemon.terminate();
    assert!(status.success(), "{status}");
    assert!(!alive(&slot_pid), "slot process outlived the daemon");
}
