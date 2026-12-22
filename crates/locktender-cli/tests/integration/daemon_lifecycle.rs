//! Slot runs across the end of the daemon: stopped by SIGTERM (`systemctl stop`), continued after
//! a crash or an upgrade.

use std::path::{Path, PathBuf};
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
            started.elapsed() < Duration::from_secs(30),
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
        Self::start_binary(Path::new(BIN), config)
    }

    fn start_binary(exe: &Path, config: &Path) -> Self {
        let child = Command::new(exe)
            .args(["daemon", "--config"])
            .arg(config)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        Self(child)
    }

    fn crash(mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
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
        // SIGTERM first: only a daemon that stops by itself takes its runs down.
        let pid = self.0.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        let started = Instant::now();
        while matches!(self.0.try_wait(), Ok(None)) && started.elapsed() < Duration::from_secs(10) {
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A project with one queued branch whose slot command records its pid and waits for `go`.
struct Scene {
    tmp: TempDir,
    origin: fixture::Origin,
    config: PathBuf,
}

impl Scene {
    fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let origin = fixture::origin(tmp.path());
        let config = tmp.path().join("locktender.toml");
        let dir = tmp.path().display();
        // A file, because `systemd-run` would expand `$$` on a command line.
        let script = tmp.path().join("slot.sh");
        std::fs::write(
            &script,
            format!(
                "echo $$ >> {dir}/pids; while [ ! -e {dir}/go ]; do sleep 0.1; done; echo done\n"
            ),
        )
        .unwrap();
        let slot_cmd = format!("exec sh {}", script.display());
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
        Self {
            tmp,
            origin,
            config,
        }
    }

    /// Pids of the slot command, one per started run.
    fn runs(&self) -> Vec<String> {
        std::fs::read_to_string(self.tmp.path().join("pids"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn wait_for_run(&self, count: usize) -> String {
        wait_for("slot start", || self.runs().get(count - 1).cloned())
    }

    /// Pid of the supervisor of the current run.
    fn supervisor(&self) -> String {
        let path = self.tmp.path().join("root/runs/slot-0.started.json");
        wait_for("supervisor report", || {
            let raw = std::fs::read(&path).ok()?;
            let started: serde_json::Value = serde_json::from_slice(&raw).ok()?;
            Some(started["pid"].to_string())
        })
    }

    fn let_run_pass_and_land(&self) {
        std::fs::write(self.tmp.path().join("go"), "").unwrap();
        wait_for("landing", || {
            (fixture::git(&self.origin.path, &["rev-parse", "main"]) != self.origin.main)
                .then_some(())
        });
    }
}

/// Copies the binary with a child process: a descriptor open for writing here could leak into a
/// parallel fork and make the copy fail to start with `ETXTBSY`.
fn install(to: &Path) {
    let copied = Command::new("cp").arg(BIN).arg(to).status().unwrap();
    assert!(copied.success());
}

fn kill_9(pid: &str) {
    assert!(
        Command::new("kill")
            .args(["-KILL", pid])
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn sigterm_stops_running_slots_and_exits_cleanly() {
    let scene = Scene::new();
    let mut daemon = Daemon::start(&scene.config);
    let slot_pid = scene.wait_for_run(1);
    let supervisor = scene.supervisor();
    assert!(alive(&slot_pid));

    let status = daemon.terminate();
    assert!(status.success(), "{status}");
    assert!(!alive(&slot_pid), "slot process outlived the daemon");
    assert!(!alive(&supervisor), "supervisor outlived the daemon");
}

#[test]
fn run_continues_after_the_daemon_was_killed() {
    let scene = Scene::new();
    let daemon = Daemon::start(&scene.config);
    let slot_pid = scene.wait_for_run(1);
    // Give the tick that started the run time to save its state.
    std::thread::sleep(Duration::from_secs(1));
    daemon.crash();
    assert!(alive(&slot_pid));

    let _daemon = Daemon::start(&scene.config);
    std::thread::sleep(Duration::from_secs(2));
    scene.let_run_pass_and_land();
    assert_eq!(scene.runs(), [slot_pid], "the run was started again");
}

#[test]
fn run_that_finished_without_a_daemon_still_lands() {
    let scene = Scene::new();
    let daemon = Daemon::start(&scene.config);
    let slot_pid = scene.wait_for_run(1);
    let supervisor = scene.supervisor();
    std::thread::sleep(Duration::from_secs(1));
    daemon.crash();
    std::fs::write(scene.tmp.path().join("go"), "").unwrap();
    wait_for("end of the run", || (!alive(&supervisor)).then_some(()));

    let _daemon = Daemon::start(&scene.config);
    scene.let_run_pass_and_land();
    assert_eq!(scene.runs(), [slot_pid], "the run was started again");
}

#[test]
fn killed_supervisor_is_cleaned_up_and_the_run_retried() {
    let scene = Scene::new();
    let _daemon = Daemon::start(&scene.config);
    let first = scene.wait_for_run(1);
    kill_9(&scene.supervisor());
    scene.wait_for_run(2);
    assert!(!alive(&first), "the first run was left behind");
    scene.let_run_pass_and_land();
}

#[test]
fn second_daemon_does_not_touch_the_runs_of_the_first() {
    let scene = Scene::new();
    let _daemon = Daemon::start(&scene.config);
    let slot_pid = scene.wait_for_run(1);
    let mut second = Daemon::start(&scene.config);
    std::thread::sleep(Duration::from_secs(3));
    second.terminate();
    assert!(alive(&slot_pid));
    assert_eq!(scene.runs().len(), 1);
}

#[test]
fn upgrade_keeps_the_pid_and_the_run() {
    let scene = Scene::new();
    let exe = scene.tmp.path().join("locktender");
    install(&exe);
    let mut daemon = Daemon::start_binary(&exe, &scene.config);
    let slot_pid = scene.wait_for_run(1);

    let new = scene.tmp.path().join("locktender.new");
    install(&new);
    std::fs::rename(&new, &exe).unwrap();
    let proc_exe = PathBuf::from(format!("/proc/{}/exe", daemon.0.id()));
    if cfg!(target_os = "linux") {
        // The link reads "... (deleted)" until the process runs the installed file.
        wait_for("upgrade", || {
            (std::fs::read_link(&proc_exe).ok()? == exe).then_some(())
        });
    } else {
        std::thread::sleep(Duration::from_secs(12));
    }
    assert!(alive(&slot_pid), "the upgrade interrupted the run");
    assert!(daemon.0.try_wait().unwrap().is_none(), "the pid changed");
    scene.let_run_pass_and_land();
    assert_eq!(scene.runs(), [slot_pid], "the run was started again");
    assert!(daemon.terminate().success());
}
