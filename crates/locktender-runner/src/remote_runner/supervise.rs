//! Supervision of one remote run: exit / timeout / cancel handling, JUnit retrieval and recording
//! of the outcome.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{SlotId, SlotWarmth};
use tokio::process::Child;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::script::{MAX_REMOTE_JUNIT_BYTES, fetch_junit_script};
use super::transport::{run_remote_shell, stop_remote_slot_processes};
use super::{RemoteSlotEntry, RemoteSlotNodeConfig};
use crate::log_sink::{LiveLogSink, pump_stream_to_sink};
use crate::{SlotRunMetrics, SlotRunSpec};

const PUMP_DRAIN_TIMEOUT: Duration = Duration::from_millis(1500);

enum Outcome {
    Exited(std::io::Result<std::process::ExitStatus>),
    TimedOut,
    Cancelled,
}

/// Everything the background task of one run needs besides the transport child itself.
pub(super) struct RemoteSupervisor {
    pub(super) node: RemoteSlotNodeConfig,
    pub(super) spec: SlotRunSpec,
    pub(super) run_id: u64,
    pub(super) states: Arc<Mutex<BTreeMap<SlotId, RemoteSlotEntry>>>,
    pub(super) timeout: Duration,
    pub(super) unit_name: String,
    pub(super) pgid_file: String,
    pub(super) remote_junit: String,
    pub(super) local_junit_path: PathBuf,
    pub(super) log_path: PathBuf,
    pub(super) sink: Arc<Mutex<LiveLogSink>>,
    pub(super) allocated_cores: u32,
    pub(super) started_instant: Instant,
}

impl RemoteSupervisor {
    /// Drives the run to its end and records the result, unless it was cancelled or replaced.
    pub(super) async fn run(self, mut child: Child, mut cancel_rx: oneshot::Receiver<()>) {
        let out_pump = child.stdout.take().map(|out| {
            let s = Arc::clone(&self.sink);
            tokio::spawn(async move { pump_stream_to_sink(out, s).await })
        });
        let err_pump = child.stderr.take().map(|err| {
            let s = Arc::clone(&self.sink);
            tokio::spawn(async move { pump_stream_to_sink(err, s).await })
        });

        match self.wait_for_outcome(&mut child, &mut cancel_rx).await {
            Outcome::Cancelled => self.stop_and_reap(&mut child, out_pump, err_pump).await,
            Outcome::TimedOut => {
                self.stop_and_reap(&mut child, out_pump, err_pump).await;
                let footer = format!(
                    "\n[locktender] remote slot {} ({}) timed out after {:?}\n",
                    self.spec.slot, self.node.ssh_host, self.timeout
                );
                let tail = self
                    .sink
                    .lock()
                    .map(|mut g| g.finish_tail(Some(&footer)))
                    .unwrap_or(footer);
                self.record_finished(false, tail, self.spec.warmth, None, None);
            }
            Outcome::Exited(res) => {
                let exit_code = res.as_ref().ok().and_then(std::process::ExitStatus::code);
                let passed = res.as_ref().is_ok_and(std::process::ExitStatus::success);
                crate::drain_pump_bounded(out_pump, PUMP_DRAIN_TIMEOUT).await;
                crate::drain_pump_bounded(err_pump, PUMP_DRAIN_TIMEOUT).await;
                let tail = self
                    .sink
                    .lock()
                    .map(|mut g| g.finish_tail(None))
                    .unwrap_or_default();

                let fetched_junit = self.fetch_junit().await;
                let detected_warmth = self.detect_warmth();
                self.record_finished(passed, tail, detected_warmth, fetched_junit, exit_code);
            }
        }
    }

    async fn wait_for_outcome(
        &self,
        child: &mut Child,
        cancel_rx: &mut oneshot::Receiver<()>,
    ) -> Outcome {
        let timeout_sleep = tokio::time::sleep(self.timeout);
        tokio::pin!(timeout_sleep);
        tokio::select! {
            st = child.wait() => Outcome::Exited(st),
            _ = &mut timeout_sleep => Outcome::TimedOut,
            _ = cancel_rx => Outcome::Cancelled,
        }
    }

    async fn stop_and_reap(
        &self,
        child: &mut Child,
        out_pump: Option<JoinHandle<()>>,
        err_pump: Option<JoinHandle<()>>,
    ) {
        let _ = child.kill().await;
        stop_remote_slot_processes(&self.node, &self.unit_name, &self.pgid_file).await;
        let _ = child.wait().await;
        crate::drain_pump_bounded(out_pump, PUMP_DRAIN_TIMEOUT).await;
        crate::drain_pump_bounded(err_pump, PUMP_DRAIN_TIMEOUT).await;
    }

    /// Pull JUnit XML back if the remote test runner emitted one.
    async fn fetch_junit(&self) -> Option<String> {
        let fetch_junit_script = fetch_junit_script(&self.remote_junit);
        match run_remote_shell(&self.node.ssh_host, &fetch_junit_script).await {
            Ok(xml) if xml.len() as u64 > MAX_REMOTE_JUNIT_BYTES => {
                eprintln!(
                    "[locktender] remote slot {} JUnit report exceeds {MAX_REMOTE_JUNIT_BYTES} bytes; ignored",
                    self.spec.slot
                );
                None
            }
            Ok(xml) if !xml.trim().is_empty() => {
                let _ = std::fs::write(&self.local_junit_path, &xml);
                Some(self.local_junit_path.to_string_lossy().into_owned())
            }
            _ => None,
        }
    }

    /// Cache warmth the execution script reported in the log.
    fn detect_warmth(&self) -> SlotWarmth {
        std::fs::read_to_string(&self.log_path)
            .ok()
            .and_then(|txt| {
                if txt.contains("[locktender:remote-warmth] warm") {
                    Some(SlotWarmth::Warm)
                } else if txt.contains("[locktender:remote-warmth] cold") {
                    Some(SlotWarmth::Cold)
                } else {
                    None
                }
            })
            .unwrap_or(self.spec.warmth)
    }

    /// Publishes the result if the slot still belongs to this run.
    fn record_finished(
        &self,
        passed: bool,
        log_tail: String,
        warmth: SlotWarmth,
        junit_path: Option<String>,
        exit_code: Option<i32>,
    ) {
        let mut guard = self.states.lock().expect("remote_states mutex");
        if matches!(
            guard.get(&self.spec.slot),
            Some(RemoteSlotEntry::Running { run_id: cur_run, .. }) if *cur_run == self.run_id
        ) {
            guard.insert(
                self.spec.slot,
                RemoteSlotEntry::Finished {
                    batch_id: self.spec.batch_id,
                    passed,
                    log_tail,
                    metrics: Some(SlotRunMetrics {
                        warmth,
                        duration_secs: self.started_instant.elapsed().as_secs(),
                        peak_pgid_rss_mb: 0,
                        baseline_host_used_ram_mb: 0,
                        peak_host_used_ram_mb: 0,
                        peak_load1: 0.0,
                        peak_cpu_psi_pct: 0.0,
                        allocated_cores: self.allocated_cores,
                        log_path: Some(self.log_path.to_string_lossy().into_owned()),
                        junit_path,
                        exit_code,
                    }),
                },
            );
        }
    }
}
