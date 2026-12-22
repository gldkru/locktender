//! Native Containerized Slot Runner (`DockerSlotRunner`, `backend = "docker_slots"`).
//!
//! Executes each warm worktree slot inside a dedicated Docker / rootless-Podman container:
//! - Mounts `slots/slot-<id>` into `workdir` (`/workspace`) and a persistent per-slot named
//!   volume (`locktender_cache_<ns>_{trusted,untrusted}_slot_<id>`, by the run's trust) into `cache_mount`
//!   (`/cache`).
//! - Mounts only a fresh daemon-created per-run directory (`logs/run-slot-<id>-r<run>`, `0700`) at
//!   `/locktender-logs` for `LOCKTENDER_JUNIT_PATH`; the daemon copies the report out (regular file only,
//!   size-capped, `O_NOFOLLOW`) into `logs/`, which the container never sees.
//! - Untrusted runs inherit only [`crate::is_untrusted_safe_env`] names from `env_passthrough`.
//! - Passes `--cpus`, `--memory`, `--shm-size`, `--init`, and `--user <uid>:<gid>` (preventing
//!   `root`-owned build files from breaking host `git clean -ffdx`).
//! - Samples true container memory inside `dockerd` via `docker stats --no-stream` so Cold/Warm
//!   SQLite calibration reflects actual container RSS rather than the 25 MiB `docker` CLI client.
//! - Guarantees zero orphan containers on `P0` preemption or timeout via `docker rm -f`.

mod command;
mod container;
mod supervise;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth};
use locktender_git::{CacheNamespace, GitEngine};
use tokio::sync::oneshot;

use crate::external_ci::ExternalCiBackend;
use crate::local_runner::LocalSlotRunner;
use crate::log_sink::{LiveLogSink, RING_CAPACITY_BYTES};
use crate::{AdapterError, CiBackend, SlotPollOutcome, SlotRunMetrics, SlotRunSpec};
use locktender_resources::host_probe::sample_host_snapshot;

use command::ContainerRun;
pub use container::parse_docker_mem_usage_mb;
use container::{
    create_private_run_dir, force_remove_container, remove_slot_containers_by_label,
    sanitize_docker_token,
};
use supervise::ContainerSupervisor;

/// Polymorphic local/external slot dispatcher supporting host process groups (`backend = "local_slots"`),
/// Docker/Podman CI containers (`backend = "docker_slots"`), and pluggable external CI orchestrators
/// such as Jenkins, TeamCity, Buildkite, or GitLab CI (`backend = "external_ci"`).
#[derive(Clone)]
pub enum LocalSlotBackend {
    Host(LocalSlotRunner),
    Docker(DockerSlotRunner),
    External(ExternalCiBackend),
}

impl CiBackend for LocalSlotBackend {
    async fn start_slot(&self, spec: SlotRunSpec) -> Result<(), AdapterError> {
        match self {
            Self::Host(r) => r.start_slot(spec).await,
            Self::Docker(r) => r.start_slot(spec).await,
            Self::External(r) => r.start_slot(spec).await,
        }
    }

    async fn poll_slot(&self, slot: SlotId) -> Result<SlotPollOutcome, AdapterError> {
        match self {
            Self::Host(r) => r.poll_slot(slot).await,
            Self::Docker(r) => r.poll_slot(slot).await,
            Self::External(r) => r.poll_slot(slot).await,
        }
    }

    fn live_slot_rss_mb(&self, slot: SlotId) -> u64 {
        match self {
            Self::Host(r) => r.live_slot_rss_mb(slot),
            Self::Docker(r) => r.live_slot_rss_mb(slot),
            Self::External(r) => r.live_slot_rss_mb(slot),
        }
    }

    fn attached_runs(&self) -> Vec<SlotRunSpec> {
        match self {
            Self::Host(r) => r.attached_runs(),
            Self::Docker(_) | Self::External(_) => Vec::new(),
        }
    }

    fn drop_attached_run(&self, slot: SlotId) {
        if let Self::Host(r) = self {
            r.drop_attached_run(slot);
        }
    }

    fn outlives_daemon(&self, slot: SlotId) -> bool {
        matches!(self, Self::Host(r) if r.outlives_daemon(slot))
    }

    fn slot_start_avail_ram_mb(&self, slot: SlotId) -> Option<u64> {
        match self {
            Self::Host(r) => r.slot_start_avail_ram_mb(slot),
            Self::Docker(r) => r.slot_start_avail_ram_mb(slot),
            Self::External(r) => r.slot_start_avail_ram_mb(slot),
        }
    }

    async fn cancel_slot(&self, slot: SlotId) -> Result<(), AdapterError> {
        match self {
            Self::Host(r) => r.cancel_slot(slot).await,
            Self::Docker(r) => r.cancel_slot(slot).await,
            Self::External(r) => r.cancel_slot(slot).await,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DockerSlotRunnerConfig {
    pub namespace: String,
    pub docker_bin: String,
    pub image: String,
    pub workdir: String,
    pub cache_mount: Option<String>,
    pub shm_size: Option<String>,
    pub network: Option<String>,
    pub map_host_user: bool,
    pub extra_args: Vec<String>,
    pub env_passthrough: Vec<String>,
    pub logs_dir: PathBuf,
    pub full_cmd: String,
    pub fast_cmd: String,
    pub timeout: Duration,
    pub preserve_caches: Vec<String>,
}

static DOCKER_RUN_SEQ: AtomicU64 = AtomicU64::new(1);

/// Upper bound for one `docker stats --no-stream` sample (it normally takes ~1-2 s); a wedged
/// `dockerd` must not stall the slot's timeout / cancel handling.
const DOCKER_STATS_TIMEOUT: Duration = Duration::from_secs(5);

enum DockerSlotEntry {
    Running {
        run_id: u64,
        batch_id: BatchId,
        container_name: String,
        live_rss_mb: Arc<AtomicU64>,
        start_avail_ram_mb: u64,
        cancel_tx: Option<oneshot::Sender<()>>,
        join_handle: Option<tokio::task::JoinHandle<()>>,
    },
    Finished {
        batch_id: BatchId,
        passed: bool,
        log_tail: String,
        metrics: Option<SlotRunMetrics>,
    },
}

#[derive(Clone)]
pub struct DockerSlotRunner {
    git: GitEngine,
    cfg: Arc<DockerSlotRunnerConfig>,
    slots: Arc<Mutex<BTreeMap<SlotId, DockerSlotEntry>>>,
    stats_timeout: Duration,
}

impl DockerSlotRunner {
    pub fn new(git: GitEngine, mut cfg: DockerSlotRunnerConfig) -> Self {
        cfg.namespace = sanitize_docker_token(&cfg.namespace);
        if cfg.namespace.is_empty() {
            cfg.namespace = "repo".into();
        }
        Self {
            git,
            cfg: Arc::new(cfg),
            slots: Arc::new(Mutex::new(BTreeMap::new())),
            stats_timeout: DOCKER_STATS_TIMEOUT,
        }
    }

    fn container_name(&self, slot: SlotId, run_id: u64) -> String {
        format!("locktender_{}_slot_{slot}_r{run_id}", self.cfg.namespace)
    }

    /// Per-(slot, trust namespace) volume: untrusted (fork) CI never mounts the volume trusted CI reads.
    fn cache_volume_name(&self, slot: SlotId, namespace: CacheNamespace) -> String {
        format!(
            "locktender_cache_{}_{}_slot_{slot}",
            self.cfg.namespace,
            namespace.as_str()
        )
    }

    fn volume_warm_marker(&self, slot: SlotId, namespace: CacheNamespace) -> PathBuf {
        self.git.slots_dir().join(format!(
            ".docker-volume-warm-{}-slot-{slot}",
            namespace.as_str()
        ))
    }

    /// Checks out the tested commit in the slot's worktree and derives the cache warmth from the
    /// volume marker and the disk.
    async fn prepare_worktree(
        &self,
        spec: &SlotRunSpec,
        namespace: CacheNamespace,
    ) -> Result<(PathBuf, SlotWarmth), AdapterError> {
        let git = self.git.clone();
        let preserve = self.cfg.preserve_caches.clone();
        let sha = spec.commit_sha.clone();
        let slot_id = spec.slot;
        let warm_marker = self.volume_warm_marker(slot_id, namespace);
        let has_cache_volume = self.cfg.cache_mount.is_some();

        let (slot_dir, detected_warmth) = tokio::task::spawn_blocking(move || {
            let dir = git.prepare_slot_worktree_for_ci(slot_id, &sha, &preserve, namespace)?;
            let disk_warmth = git.inspect_slot_warmth(slot_id, &preserve);
            let warmth = if has_cache_volume {
                if warm_marker.exists() || (!preserve.is_empty() && disk_warmth == SlotWarmth::Warm)
                {
                    SlotWarmth::Warm
                } else {
                    SlotWarmth::Cold
                }
            } else {
                disk_warmth
            };
            Ok::<(PathBuf, SlotWarmth), locktender_git::GitError>((dir, warmth))
        })
        .await
        .map_err(|e| AdapterError::Runner(format!("worktree join error: {e}")))?
        .map_err(|e| AdapterError::Runner(format!("prepare_slot_worktree failed: {e}")))?;

        let effective_warmth = if detected_warmth == SlotWarmth::Cold {
            SlotWarmth::Cold
        } else {
            SlotWarmth::Warm
        };
        Ok((slot_dir, effective_warmth))
    }

    fn command_line(&self, spec: &SlotRunSpec) -> String {
        spec.cmd_override
            .clone()
            .unwrap_or_else(|| match spec.profile {
                RunProfile::Full => self.cfg.full_cmd.clone(),
                RunProfile::Fast => self.cfg.fast_cmd.clone(),
            })
    }

    /// Creates the log of this try, points the batch's `latest` symlink at it and returns the log
    /// path with the sink writing to it.
    fn open_run_log(&self, spec: &SlotRunSpec) -> (String, Arc<Mutex<LiveLogSink>>) {
        let try_filename = format!(
            "batch-{}-slot-{}-try-{}.log",
            spec.batch_id, spec.slot, spec.attempt
        );
        let log_path = self.cfg.logs_dir.join(&try_filename);
        let latest_link = self
            .cfg
            .logs_dir
            .join(format!("batch-{}-slot-{}.log", spec.batch_id, spec.slot));
        let _ = std::fs::remove_file(&latest_link);
        #[cfg(unix)]
        {
            let _ = std::os::unix::fs::symlink(&try_filename, &latest_link);
        }
        let _ = std::fs::remove_file(&log_path);
        let log_file = crate::create_log_file_nofollow(&log_path).ok();
        let log_path_str = log_path.to_string_lossy().into_owned();
        let sink = Arc::new(Mutex::new(LiveLogSink::new(log_file, RING_CAPACITY_BYTES)));
        (log_path_str, sink)
    }
}

impl CiBackend for DockerSlotRunner {
    async fn start_slot(&self, spec: SlotRunSpec) -> Result<(), AdapterError> {
        let _ = self.cancel_slot(spec.slot).await;

        let namespace = CacheNamespace::from_trusted(spec.trusted);
        let (slot_dir, effective_warmth) = self.prepare_worktree(&spec, namespace).await?;

        std::fs::create_dir_all(&self.cfg.logs_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir logs_dir failed: {e}")))?;

        // Reap any orphan containers from a previous crashed daemon via Docker labels before launching!
        remove_slot_containers_by_label(&self.cfg.docker_bin, &self.cfg.namespace, spec.slot).await;
        let my_run_id = DOCKER_RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        let container_name = self.container_name(spec.slot, my_run_id);
        force_remove_container(&self.cfg.docker_bin, &container_name).await;

        let cmd_str = self.command_line(&spec);

        // The container's only host-writable mount besides the worktree: a fresh private per-run
        // dir. Daemon logs and the ingested JUnit live in `logs_dir`, out of the container's reach.
        let run_dir = self
            .cfg
            .logs_dir
            .join(format!("run-slot-{}-r{my_run_id}", spec.slot));
        create_private_run_dir(&run_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir run dir failed: {e}")))?;
        let junit_filename = format!(
            "batch-{}-slot-{}-try-{}.junit.xml",
            spec.batch_id, spec.slot, spec.attempt
        );
        let run_junit_path = run_dir.join(&junit_filename);
        let host_junit_path = self.cfg.logs_dir.join(&junit_filename);
        let _ = std::fs::remove_file(&host_junit_path);
        let container_junit_path = format!("/locktender-logs/{junit_filename}");

        let started_instant = Instant::now();
        let baseline_host = sample_host_snapshot(&slot_dir);
        let allocated_cores = spec.allocated_cores.unwrap_or(baseline_host.total_cores);

        let mut cmd = self.build_run_command(
            &spec,
            &ContainerRun {
                container_name: &container_name,
                slot_dir: &slot_dir,
                run_dir: &run_dir,
                container_junit_path: &container_junit_path,
                cmd_str: &cmd_str,
                namespace,
                effective_warmth,
            },
        );
        let child = cmd.spawn().map_err(|e| {
            let _ = std::fs::remove_dir_all(&run_dir);
            AdapterError::Runner(format!(
                "failed to spawn `{}` container `{}`: {e}",
                self.cfg.docker_bin, self.cfg.image
            ))
        })?;

        let live_rss_mb = Arc::new(AtomicU64::new(0));
        let (cancel_tx, cancel_rx) = oneshot::channel::<()>();

        {
            let mut guard = self.slots.lock().expect("docker slots mutex");
            guard.insert(
                spec.slot,
                DockerSlotEntry::Running {
                    run_id: my_run_id,
                    batch_id: spec.batch_id,
                    container_name: container_name.clone(),
                    live_rss_mb: Arc::clone(&live_rss_mb),
                    start_avail_ram_mb: baseline_host.avail_ram_mb,
                    cancel_tx: Some(cancel_tx),
                    join_handle: None,
                },
            );
        }

        let (log_path, sink) = self.open_run_log(&spec);
        let supervisor = ContainerSupervisor {
            slot: spec.slot,
            batch_id: spec.batch_id,
            run_id: my_run_id,
            profile: spec.profile,
            slots: Arc::clone(&self.slots),
            timeout: self.cfg.timeout,
            stats_timeout: self.stats_timeout,
            docker_bin: self.cfg.docker_bin.clone(),
            container_name,
            slot_dir,
            run_dir,
            run_junit_path,
            host_junit_path,
            has_cache_volume: self.cfg.cache_mount.is_some(),
            warm_marker: self.volume_warm_marker(spec.slot, namespace),
            live_rss_mb,
            sink,
            log_path,
            effective_warmth,
            allocated_cores,
            started_instant,
            peak_container_rss_mb: 0,
            peak_host_used_ram_mb: baseline_host.used_ram_mb(),
            peak_load1: baseline_host.load1,
            peak_cpu_psi_pct: baseline_host.cpu_psi_pct,
            baseline_host,
        };
        let handle = tokio::spawn(supervisor.run(child, cancel_rx));

        {
            let mut guard = self.slots.lock().expect("docker slots mutex");
            if let Some(DockerSlotEntry::Running {
                run_id,
                join_handle,
                ..
            }) = guard.get_mut(&spec.slot)
                && *run_id == my_run_id
            {
                *join_handle = Some(handle);
            }
        }

        Ok(())
    }

    async fn poll_slot(&self, slot: SlotId) -> Result<SlotPollOutcome, AdapterError> {
        let mut guard = self.slots.lock().expect("docker slots mutex");
        match guard.get(&slot) {
            None => Ok(SlotPollOutcome::Idle),
            Some(DockerSlotEntry::Running { batch_id, .. }) => Ok(SlotPollOutcome::Running {
                batch_id: *batch_id,
            }),
            Some(DockerSlotEntry::Finished { .. }) => {
                let Some(DockerSlotEntry::Finished {
                    batch_id,
                    passed,
                    log_tail,
                    metrics,
                }) = guard.remove(&slot)
                else {
                    unreachable!()
                };
                Ok(SlotPollOutcome::Finished {
                    batch_id,
                    passed,
                    log_tail,
                    metrics,
                })
            }
        }
    }

    fn live_slot_rss_mb(&self, slot: SlotId) -> u64 {
        let guard = self.slots.lock().expect("docker slots mutex");
        match guard.get(&slot) {
            Some(DockerSlotEntry::Running { live_rss_mb, .. }) => {
                live_rss_mb.load(Ordering::Relaxed)
            }
            _ => 0,
        }
    }

    fn slot_start_avail_ram_mb(&self, slot: SlotId) -> Option<u64> {
        let guard = self.slots.lock().expect("docker slots mutex");
        match guard.get(&slot) {
            Some(DockerSlotEntry::Running {
                start_avail_ram_mb, ..
            }) => Some(*start_avail_ram_mb),
            _ => None,
        }
    }

    async fn cancel_slot(&self, slot: SlotId) -> Result<(), AdapterError> {
        let removed = {
            let mut guard = self.slots.lock().expect("docker slots mutex");
            guard.remove(&slot)
        };
        if let Some(DockerSlotEntry::Running {
            container_name,
            mut cancel_tx,
            mut join_handle,
            ..
        }) = removed
        {
            if let Some(tx) = cancel_tx.take() {
                let _ = tx.send(());
            }
            force_remove_container(&self.cfg.docker_bin, &container_name).await;
            // Wait for the spawned container monitor task to finish tearing down the container
            // and draining streams before `start_slot` cleans the bind-mounted worktree (G4/G7).
            if let Some(handle) = join_handle.take() {
                let mut handle = handle;
                if tokio::time::timeout(Duration::from_secs(5), &mut handle)
                    .await
                    .is_err()
                {
                    handle.abort();
                    force_remove_container(&self.cfg.docker_bin, &container_name).await;
                }
            }
        } else {
            remove_slot_containers_by_label(&self.cfg.docker_bin, &self.cfg.namespace, slot).await;
        }
        Ok(())
    }
}
