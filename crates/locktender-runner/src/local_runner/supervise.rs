//! Supervision of one spawned local run: resource sampling, exit / timeout / cancel handling,
//! process-group and scope teardown. Runs inside the daemon or in a slot supervisor process.

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{BatchId, SlotId, SlotWarmth};
use locktender_resources::host_probe::{
    HostSnapshot, kill_cgroup_scope, resolve_pid_cgroup_scope_dir, sample_cgroup_memory_mb,
    sample_pgid_rss_mb,
};
use serde::{Deserialize, Serialize};
use tokio::process::{Child, Command};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::HostProbe;
use super::request::RunRequest;
use crate::log_sink::{LiveLogSink, pump_stream_to_sink};
#[cfg(unix)]
use crate::process_group::signal_process_group;
use crate::{SlotPollOutcome, SlotRunMetrics};

const PUMP_DRAIN_TIMEOUT: Duration = Duration::from_millis(1500);

/// Kills every process of a slot's transient `.scope` (including `setsid` escapees). When the
/// scope's cgroup dir was never resolved (a sub-second run exits before the first sample sees
/// `systemd-run` move into its scope), falls back to `systemctl --user kill` by unit name.
pub(super) async fn kill_slot_scope(
    scope_dir: Option<PathBuf>,
    scope_unit: Option<&str>,
    systemctl_bin: &str,
) {
    if let Some(dir) = scope_dir {
        kill_cgroup_scope(&dir);
    } else if let Some(unit) = scope_unit {
        let mut cmd = Command::new(systemctl_bin);
        cmd.args(["--user", "kill", "--signal=SIGKILL", "--", unit])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), cmd.status()).await;
    }
}

/// Result of a run that was not cancelled.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct FinishedRun {
    pub(super) passed: bool,
    pub(super) log_tail: String,
    pub(super) metrics: SlotRunMetrics,
}

impl FinishedRun {
    pub(super) fn into_outcome(self, batch_id: BatchId) -> SlotPollOutcome {
        SlotPollOutcome::Finished {
            batch_id,
            passed: self.passed,
            log_tail: self.log_tail,
            metrics: Some(self.metrics),
        }
    }
}

enum Outcome {
    Exited(std::io::Result<std::process::ExitStatus>),
    TimedOut,
    Cancelled,
}

/// Everything the background task of one run needs besides the child itself.
pub(super) struct SlotSupervisor {
    slot: SlotId,
    timeout: Duration,
    slot_dir: PathBuf,
    pgid: Option<u32>,
    use_cgroup_scope: bool,
    pub(super) cgroup_scope_dir: Arc<Mutex<Option<PathBuf>>>,
    scope_unit: Option<String>,
    host_probe: HostProbe,
    pub(super) live_rss_mb: Arc<AtomicU64>,
    sink: Arc<Mutex<LiveLogSink>>,
    log_path: String,
    junit_path: PathBuf,
    effective_warmth: SlotWarmth,
    allocated_cores: u32,
    started_instant: Instant,
    peak_pgid_rss_mb: u64,
    peak_host_used_ram_mb: u64,
    peak_load1: f64,
    peak_cpu_psi_pct: f64,
    baseline_host: HostSnapshot,
}

impl SlotSupervisor {
    /// Supervisor of the run described by `req` whose command was just spawned as `pgid`.
    pub(super) fn new(
        req: &RunRequest,
        pgid: Option<u32>,
        host_probe: HostProbe,
        sink: Arc<Mutex<LiveLogSink>>,
    ) -> Self {
        let baseline_host = req.baseline_host.clone();
        Self {
            slot: req.spec.slot,
            timeout: req.timeout,
            slot_dir: req.slot_dir.clone(),
            pgid,
            use_cgroup_scope: req.scope_name.is_some(),
            cgroup_scope_dir: Arc::default(),
            scope_unit: req.scope_unit(),
            host_probe,
            live_rss_mb: Arc::default(),
            sink,
            log_path: req.log_path.to_string_lossy().into_owned(),
            junit_path: req.junit_path.clone(),
            effective_warmth: req.warmth,
            allocated_cores: req
                .spec
                .allocated_cores
                .unwrap_or(baseline_host.total_cores),
            started_instant: Instant::now(),
            peak_pgid_rss_mb: 0,
            peak_host_used_ram_mb: baseline_host.used_ram_mb(),
            peak_load1: baseline_host.load1,
            peak_cpu_psi_pct: baseline_host.cpu_psi_pct,
            baseline_host,
        }
    }

    /// Drives the run to its end; `None` if it was cancelled.
    pub(super) async fn run(
        mut self,
        mut child: Child,
        mut cancel_rx: oneshot::Receiver<()>,
    ) -> Option<FinishedRun> {
        let out_pump = child.stdout.take().map(|out| {
            let s = Arc::clone(&self.sink);
            tokio::spawn(async move { pump_stream_to_sink(out, s).await })
        });
        let err_pump = child.stderr.take().map(|err| {
            let s = Arc::clone(&self.sink);
            tokio::spawn(async move { pump_stream_to_sink(err, s).await })
        });

        self.sample_once();
        let outcome = self.wait_for_outcome(&mut child, &mut cancel_rx).await;
        self.sample_once();

        match outcome {
            Outcome::Cancelled => {
                self.kill_and_reap(&mut child, out_pump, err_pump).await;
                None
            }
            Outcome::TimedOut => {
                self.kill_and_reap(&mut child, out_pump, err_pump).await;

                let footer = format!(
                    "\n[locktender] slot {} timed out after {:?}\n",
                    self.slot, self.timeout
                );
                let tail = self
                    .sink
                    .lock()
                    .map(|mut g| g.finish_tail(Some(&footer)))
                    .unwrap_or_else(|_| footer);

                Some(self.finished(false, tail, None))
            }
            Outcome::Exited(res) => {
                let exit_code = res.as_ref().ok().and_then(std::process::ExitStatus::code);
                let passed = res.as_ref().is_ok_and(std::process::ExitStatus::success);
                // Reap any lingering background daemons (`server & tests`) left inside the slot's
                // process group / cgroup scope so they neither leak RAM nor hold stdout/stderr open!
                self.terminate_processes(Duration::from_millis(50)).await;
                crate::drain_pump_bounded(out_pump, PUMP_DRAIN_TIMEOUT).await;
                crate::drain_pump_bounded(err_pump, PUMP_DRAIN_TIMEOUT).await;
                let tail = self
                    .sink
                    .lock()
                    .map(|mut g| g.finish_tail(None))
                    .unwrap_or_default();

                Some(self.finished(passed, tail, exit_code))
            }
        }
    }

    async fn wait_for_outcome(
        &mut self,
        child: &mut Child,
        cancel_rx: &mut oneshot::Receiver<()>,
    ) -> Outcome {
        let timeout_sleep = tokio::time::sleep(self.timeout);
        tokio::pin!(timeout_sleep);
        let mut sample_tick = tokio::time::interval(Duration::from_secs(1));
        sample_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                status = child.wait() => break Outcome::Exited(status),
                _ = &mut timeout_sleep => break Outcome::TimedOut,
                _ = &mut *cancel_rx => break Outcome::Cancelled,
                _ = sample_tick.tick() => {
                    self.sample_once();
                }
            }
        }
    }

    /// Samples the run's memory and the host load, updating the live value and the peaks.
    fn sample_once(&mut self) {
        if let Some(pid) = self.pgid {
            let mut sampled_from_cgroup = false;
            if self.use_cgroup_scope {
                let resolved = {
                    let mut cg_guard = self.cgroup_scope_dir.lock().expect("cgroup mutex");
                    if cg_guard.is_none()
                        && let Some(unit) = self.scope_unit.as_deref()
                    {
                        *cg_guard = resolve_pid_cgroup_scope_dir(pid, unit);
                    }
                    cg_guard.clone()
                };
                if let Some(ref scope_dir) = resolved
                    && let Some((cur_mb, peak_opt)) = sample_cgroup_memory_mb(scope_dir)
                {
                    self.live_rss_mb.store(cur_mb, Ordering::Relaxed);
                    self.peak_pgid_rss_mb =
                        self.peak_pgid_rss_mb.max(cur_mb).max(peak_opt.unwrap_or(0));
                    sampled_from_cgroup = true;
                }
            }
            if !sampled_from_cgroup {
                let rss = sample_pgid_rss_mb(pid);
                self.live_rss_mb.store(rss, Ordering::Relaxed);
                self.peak_pgid_rss_mb = self.peak_pgid_rss_mb.max(rss);
            }
        }
        let snap = (self.host_probe)(&self.slot_dir, !self.use_cgroup_scope);
        self.peak_host_used_ram_mb = self.peak_host_used_ram_mb.max(snap.used_ram_mb());
        self.peak_load1 = self.peak_load1.max(snap.load1);
        self.peak_cpu_psi_pct = self.peak_cpu_psi_pct.max(snap.cpu_psi_pct);
    }

    /// SIGTERM, `grace`, SIGKILL to the process group, then kills whatever is left in the scope.
    async fn terminate_processes(&self, grace: Duration) {
        if let Some(pid) = self.pgid {
            #[cfg(unix)]
            signal_process_group(pid, libc::SIGTERM);
            tokio::time::sleep(grace).await;
            #[cfg(unix)]
            signal_process_group(pid, libc::SIGKILL);
        }
        let dir = self.cgroup_scope_dir.lock().ok().and_then(|g| g.clone());
        kill_slot_scope(dir, self.scope_unit.as_deref(), "systemctl").await;
    }

    async fn kill_and_reap(
        &self,
        child: &mut Child,
        out_pump: Option<JoinHandle<()>>,
        err_pump: Option<JoinHandle<()>>,
    ) {
        self.terminate_processes(Duration::from_millis(150)).await;
        let _ = child.kill().await;
        let _ = child.wait().await;
        crate::drain_pump_bounded(out_pump, PUMP_DRAIN_TIMEOUT).await;
        crate::drain_pump_bounded(err_pump, PUMP_DRAIN_TIMEOUT).await;
    }

    fn finished(&self, passed: bool, log_tail: String, exit_code: Option<i32>) -> FinishedRun {
        FinishedRun {
            passed,
            log_tail,
            metrics: self.build_metrics(exit_code),
        }
    }

    fn build_metrics(&self, code: Option<i32>) -> SlotRunMetrics {
        SlotRunMetrics {
            warmth: self.effective_warmth,
            duration_secs: self.started_instant.elapsed().as_secs(),
            peak_pgid_rss_mb: self.peak_pgid_rss_mb,
            baseline_host_used_ram_mb: self.baseline_host.used_ram_mb(),
            peak_host_used_ram_mb: self.peak_host_used_ram_mb,
            peak_load1: self.peak_load1,
            peak_cpu_psi_pct: self.peak_cpu_psi_pct,
            allocated_cores: self.allocated_cores,
            log_path: Some(self.log_path.clone()),
            junit_path: crate::open_untrusted_junit(&self.junit_path)
                .is_some()
                .then(|| self.junit_path.to_string_lossy().into_owned()),
            exit_code: code,
        }
    }
}
