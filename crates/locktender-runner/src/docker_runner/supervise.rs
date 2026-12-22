//! Supervision of one running container: resource sampling, exit / timeout / cancel handling and
//! recording of the outcome.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth};
use locktender_resources::host_probe::{HostSnapshot, sample_host_snapshot};
use tokio::process::Child;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::DockerSlotEntry;
use super::container::{force_remove_container, ingest_container_junit, query_container_rss_mb};
use crate::SlotRunMetrics;
use crate::log_sink::{LiveLogSink, pump_stream_to_sink};

const PUMP_DRAIN_TIMEOUT: Duration = Duration::from_millis(1500);

enum Outcome {
    Exited(std::io::Result<std::process::ExitStatus>),
    TimedOut,
    Cancelled,
}

/// Everything the background task of one run needs besides the `docker run` child itself.
pub(super) struct ContainerSupervisor {
    pub(super) slot: SlotId,
    pub(super) batch_id: BatchId,
    pub(super) run_id: u64,
    pub(super) profile: RunProfile,
    pub(super) slots: Arc<Mutex<BTreeMap<SlotId, DockerSlotEntry>>>,
    pub(super) timeout: Duration,
    pub(super) stats_timeout: Duration,
    pub(super) docker_bin: String,
    pub(super) container_name: String,
    pub(super) slot_dir: PathBuf,
    pub(super) run_dir: PathBuf,
    pub(super) run_junit_path: PathBuf,
    pub(super) host_junit_path: PathBuf,
    pub(super) has_cache_volume: bool,
    pub(super) warm_marker: PathBuf,
    pub(super) live_rss_mb: Arc<AtomicU64>,
    pub(super) sink: Arc<Mutex<LiveLogSink>>,
    pub(super) log_path: String,
    pub(super) effective_warmth: SlotWarmth,
    pub(super) allocated_cores: u32,
    pub(super) started_instant: Instant,
    pub(super) peak_container_rss_mb: u64,
    pub(super) peak_host_used_ram_mb: u64,
    pub(super) peak_load1: f64,
    pub(super) peak_cpu_psi_pct: f64,
    pub(super) baseline_host: HostSnapshot,
}

impl ContainerSupervisor {
    /// Drives the run to its end and records the result, unless it was cancelled or replaced.
    pub(super) async fn run(mut self, mut child: Child, mut cancel_rx: oneshot::Receiver<()>) {
        let out_pump = child.stdout.take().map(|out| {
            let s = Arc::clone(&self.sink);
            tokio::spawn(async move { pump_stream_to_sink(out, s).await })
        });
        let err_pump = child.stderr.take().map(|err| {
            let s = Arc::clone(&self.sink);
            tokio::spawn(async move { pump_stream_to_sink(err, s).await })
        });

        let outcome = self.wait_for_outcome(&mut child, &mut cancel_rx).await;
        self.sample_host();

        match outcome {
            Outcome::Cancelled => self.remove_and_reap(&mut child, out_pump, err_pump).await,
            Outcome::TimedOut => {
                self.remove_and_reap(&mut child, out_pump, err_pump).await;
                let footer = format!(
                    "\n[locktender] docker slot {} (`{}`) timed out after {:?}\n",
                    self.slot, self.container_name, self.timeout
                );
                let tail = self
                    .sink
                    .lock()
                    .map(|mut g| g.finish_tail(Some(&footer)))
                    .unwrap_or(footer);
                self.record_finished(false, tail, None);
            }
            Outcome::Exited(res) => {
                let exit_code = res.as_ref().ok().and_then(std::process::ExitStatus::code);
                let passed = res.as_ref().is_ok_and(std::process::ExitStatus::success);
                if passed && self.has_cache_volume && self.profile == RunProfile::Full {
                    let _ = std::fs::write(&self.warm_marker, b"warm\n");
                }
                crate::drain_pump_bounded(out_pump, PUMP_DRAIN_TIMEOUT).await;
                crate::drain_pump_bounded(err_pump, PUMP_DRAIN_TIMEOUT).await;
                let tail = self
                    .sink
                    .lock()
                    .map(|mut g| g.finish_tail(None))
                    .unwrap_or_default();
                self.record_finished(passed, tail, exit_code);
            }
        }
        let _ = std::fs::remove_dir_all(&self.run_dir);
    }

    async fn wait_for_outcome(
        &mut self,
        child: &mut Child,
        cancel_rx: &mut oneshot::Receiver<()>,
    ) -> Outcome {
        let timeout_sleep = tokio::time::sleep(self.timeout);
        tokio::pin!(timeout_sleep);
        let mut sample_tick = tokio::time::interval(Duration::from_secs(2));
        sample_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                status = child.wait() => break Outcome::Exited(status),
                _ = &mut timeout_sleep => break Outcome::TimedOut,
                _ = &mut *cancel_rx => break Outcome::Cancelled,
                _ = sample_tick.tick() => {
                    self.sample_container_rss().await;
                    self.sample_host();
                }
            }
        }
    }

    async fn sample_container_rss(&mut self) {
        if let Some(rss) =
            query_container_rss_mb(&self.docker_bin, &self.container_name, self.stats_timeout).await
        {
            self.live_rss_mb.store(rss, Ordering::Relaxed);
            self.peak_container_rss_mb = self.peak_container_rss_mb.max(rss);
        }
    }

    fn sample_host(&mut self) {
        let snap = sample_host_snapshot(&self.slot_dir);
        self.peak_host_used_ram_mb = self.peak_host_used_ram_mb.max(snap.used_ram_mb());
        self.peak_load1 = self.peak_load1.max(snap.load1);
        self.peak_cpu_psi_pct = self.peak_cpu_psi_pct.max(snap.cpu_psi_pct);
    }

    async fn remove_and_reap(
        &self,
        child: &mut Child,
        out_pump: Option<JoinHandle<()>>,
        err_pump: Option<JoinHandle<()>>,
    ) {
        force_remove_container(&self.docker_bin, &self.container_name).await;
        let _ = child.kill().await;
        let _ = child.wait().await;
        crate::drain_pump_bounded(out_pump, PUMP_DRAIN_TIMEOUT).await;
        crate::drain_pump_bounded(err_pump, PUMP_DRAIN_TIMEOUT).await;
    }

    // Only called once the container is gone (`--rm` exit or `docker rm -f`).
    fn build_metrics(&self, code: Option<i32>) -> SlotRunMetrics {
        SlotRunMetrics {
            warmth: self.effective_warmth,
            duration_secs: self.started_instant.elapsed().as_secs(),
            peak_pgid_rss_mb: self.peak_container_rss_mb,
            baseline_host_used_ram_mb: self.baseline_host.used_ram_mb(),
            peak_host_used_ram_mb: self.peak_host_used_ram_mb,
            peak_load1: self.peak_load1,
            peak_cpu_psi_pct: self.peak_cpu_psi_pct,
            allocated_cores: self.allocated_cores,
            log_path: Some(self.log_path.clone()),
            junit_path: ingest_container_junit(&self.run_junit_path, &self.host_junit_path)
                .then(|| self.host_junit_path.to_string_lossy().into_owned()),
            exit_code: code,
        }
    }

    /// Ingests the run's JUnit report, then publishes the result if the slot still belongs to it.
    fn record_finished(&self, passed: bool, log_tail: String, exit_code: Option<i32>) {
        let metrics = self.build_metrics(exit_code);
        let mut guard = self.slots.lock().expect("docker slots mutex");
        if matches!(
            guard.get(&self.slot),
            Some(DockerSlotEntry::Running { run_id, batch_id, .. })
                if *run_id == self.run_id && *batch_id == self.batch_id
        ) {
            guard.insert(
                self.slot,
                DockerSlotEntry::Finished {
                    batch_id: self.batch_id,
                    passed,
                    log_tail,
                    metrics: Some(metrics),
                },
            );
        }
    }
}
