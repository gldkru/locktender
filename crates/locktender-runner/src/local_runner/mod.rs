//! Warm worktree slot execution backend (`LocalSlotRunner`, `RFC 0003` Section 2).
//!
//! Manages persistent `slots/slot-<id>` worktrees, injects `LOCKTENDER_SLOT_ID`,
//! streams stdout/stderr directly to disk while retaining only an $O(1)$ 8 KB ring-buffer tail
//! in RAM, and kills the entire POSIX process group (`-pgid`) on preemption/cancellation.

mod command;
mod supervise;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth};
use locktender_git::{CacheNamespace, GitEngine};
use tokio::sync::oneshot;

use crate::log_sink::{LiveLogSink, RING_CAPACITY_BYTES};
use crate::{AdapterError, CiBackend, SlotPollOutcome, SlotRunMetrics, SlotRunSpec};
pub use locktender_resources::host_probe::systemd_user_scope_available;
use locktender_resources::host_probe::{HostSnapshot, sample_admission_host_snapshot};

#[cfg(unix)]
use crate::process_group::signal_process_group;
use command::{RunContext, build_command, configure_command, scope_unit_name};
use supervise::{SlotSupervisor, kill_slot_scope};

#[derive(Debug, Clone)]
pub struct LocalSlotRunnerConfig {
    pub logs_dir: PathBuf,
    pub full_cmd: String,
    pub fast_cmd: String,
    pub timeout: Duration,
    pub preserve_caches: Vec<String>,
    pub enforce_cgroup: bool,
}

enum SlotEntry {
    Running {
        run_id: u64,
        batch_id: BatchId,
        pgid: Option<u32>,
        cgroup_scope_dir: Arc<Mutex<Option<PathBuf>>>,
        /// `<unit>.scope` of the `systemd-run --user --scope` wrapper, if any.
        scope_unit: Option<String>,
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

static LOCAL_RUN_SEQ: AtomicU64 = AtomicU64::new(1);

/// `(disk_path, slots_run_in_daemon_cgroup) -> HostSnapshot`.
type HostProbe = fn(&Path, bool) -> HostSnapshot;

#[derive(Clone)]
pub struct LocalSlotRunner {
    git: GitEngine,
    cfg: LocalSlotRunnerConfig,
    slots: Arc<Mutex<BTreeMap<SlotId, SlotEntry>>>,
    host_probe: HostProbe,
}

impl LocalSlotRunner {
    pub fn new(git: GitEngine, cfg: LocalSlotRunnerConfig) -> Self {
        Self {
            git,
            cfg,
            slots: Arc::new(Mutex::new(BTreeMap::new())),
            host_probe: sample_admission_host_snapshot,
        }
    }

    #[cfg(test)]
    fn with_host_probe(mut self, probe: HostProbe) -> Self {
        self.host_probe = probe;
        self
    }

    /// Checks out the tested commit in the slot's worktree and reports the cache warmth found there.
    async fn prepare_worktree(
        &self,
        spec: &SlotRunSpec,
        namespace: CacheNamespace,
    ) -> Result<(PathBuf, SlotWarmth), AdapterError> {
        let git = self.git.clone();
        let preserve = self.cfg.preserve_caches.clone();
        let sha = spec.commit_sha.clone();
        let slot_id = spec.slot;

        let (slot_dir, detected_warmth) = tokio::task::spawn_blocking(move || {
            let dir = git.prepare_slot_worktree_for_ci(slot_id, &sha, &preserve, namespace)?;
            let warmth = git.inspect_slot_warmth(slot_id, &preserve);
            Ok::<(PathBuf, SlotWarmth), locktender_git::GitError>((dir, warmth))
        })
        .await
        .map_err(|e| AdapterError::Runner(format!("worktree join error: {e}")))?
        .map_err(|e| AdapterError::Runner(format!("prepare_slot_worktree failed: {e}")))?;

        // Prefer physical disk truth if either caller or disk saw Cold cache state.
        let effective_warmth =
            if detected_warmth == SlotWarmth::Cold || spec.warmth == SlotWarmth::Cold {
                detected_warmth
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

impl CiBackend for LocalSlotRunner {
    async fn start_slot(&self, spec: SlotRunSpec) -> Result<(), AdapterError> {
        let _ = self.cancel_slot(spec.slot).await;

        let namespace = CacheNamespace::from_trusted(spec.trusted);
        let cache_dir = self
            .git
            .slot_cache_namespace_dir(spec.slot, namespace)
            .join("cache");
        let (slot_dir, effective_warmth) = self.prepare_worktree(&spec, namespace).await?;

        std::fs::create_dir_all(&self.cfg.logs_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir logs_dir failed: {e}")))?;
        std::fs::create_dir_all(&cache_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir cache namespace failed: {e}")))?;

        let cmd_str = self.command_line(&spec);
        let use_cgroup_scope = self.cfg.enforce_cgroup
            && (spec.allocated_cores.is_some() || spec.allocated_ram_mb.is_some())
            && systemd_user_scope_available();
        let unit_name = use_cgroup_scope.then(|| scope_unit_name(&spec));
        let scope_unit = unit_name.as_ref().map(|u| format!("{u}.scope"));
        let mut cmd = build_command(&spec, &cmd_str, unit_name.as_deref());

        let junit_path = self.cfg.logs_dir.join(format!(
            "batch-{}-slot-{}-try-{}.junit.xml",
            spec.batch_id, spec.slot, spec.attempt
        ));
        let _ = std::fs::remove_file(&junit_path);
        let junit_path_str = junit_path.to_string_lossy().into_owned();
        configure_command(
            &mut cmd,
            &spec,
            &RunContext {
                slot_dir: &slot_dir,
                cache_dir: &cache_dir,
                junit_path: &junit_path_str,
                namespace,
                effective_warmth,
                use_cgroup_scope,
            },
        );

        let started_instant = Instant::now();
        // Without a dedicated scope the run inherits the daemon's cgroup, so (like admission) its
        // CPU pressure is the daemon cgroup's PSI, not host PSI inflated by throttled siblings.
        let baseline_host = (self.host_probe)(&slot_dir, !use_cgroup_scope);
        let allocated_cores = spec.allocated_cores.unwrap_or(baseline_host.total_cores);

        let child = cmd
            .spawn()
            .map_err(|e| AdapterError::Runner(format!("failed to spawn `{cmd_str}`: {e}")))?;

        let pgid = child.id();
        let cgroup_scope_dir: Arc<Mutex<Option<PathBuf>>> = Arc::new(Mutex::new(None));
        let live_rss_mb = Arc::new(AtomicU64::new(0));
        let (cancel_tx, cancel_rx) = oneshot::channel::<()>();

        let run_id = LOCAL_RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        {
            let mut guard = self.slots.lock().expect("slots mutex");
            guard.insert(
                spec.slot,
                SlotEntry::Running {
                    run_id,
                    batch_id: spec.batch_id,
                    pgid,
                    cgroup_scope_dir: Arc::clone(&cgroup_scope_dir),
                    scope_unit: scope_unit.clone(),
                    live_rss_mb: Arc::clone(&live_rss_mb),
                    start_avail_ram_mb: baseline_host.avail_ram_mb,
                    cancel_tx: Some(cancel_tx),
                    join_handle: None,
                },
            );
        }

        let (log_path, sink) = self.open_run_log(&spec);
        let supervisor = SlotSupervisor {
            slot: spec.slot,
            batch_id: spec.batch_id,
            run_id,
            slots: Arc::clone(&self.slots),
            timeout: self.cfg.timeout,
            slot_dir,
            pgid,
            use_cgroup_scope,
            cgroup_scope_dir,
            scope_unit,
            host_probe: self.host_probe,
            live_rss_mb,
            sink,
            log_path,
            junit_path,
            effective_warmth,
            allocated_cores,
            started_instant,
            peak_pgid_rss_mb: 0,
            peak_host_used_ram_mb: baseline_host.used_ram_mb(),
            peak_load1: baseline_host.load1,
            peak_cpu_psi_pct: baseline_host.cpu_psi_pct,
            baseline_host,
        };
        let handle = tokio::spawn(supervisor.run(child, cancel_rx));

        {
            let mut guard = self.slots.lock().expect("slots mutex");
            if let Some(SlotEntry::Running {
                run_id: cur_run,
                join_handle,
                ..
            }) = guard.get_mut(&spec.slot)
                && *cur_run == run_id
            {
                *join_handle = Some(handle);
            }
        }

        Ok(())
    }

    async fn poll_slot(&self, slot: SlotId) -> Result<SlotPollOutcome, AdapterError> {
        let mut guard = self.slots.lock().expect("slots mutex");
        match guard.get(&slot) {
            None => Ok(SlotPollOutcome::Idle),
            Some(SlotEntry::Running { batch_id, .. }) => Ok(SlotPollOutcome::Running {
                batch_id: *batch_id,
            }),
            Some(SlotEntry::Finished { .. }) => {
                let Some(SlotEntry::Finished {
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
        let guard = self.slots.lock().expect("slots mutex");
        match guard.get(&slot) {
            Some(SlotEntry::Running { live_rss_mb, .. }) => live_rss_mb.load(Ordering::Relaxed),
            _ => 0,
        }
    }

    fn slot_start_avail_ram_mb(&self, slot: SlotId) -> Option<u64> {
        let guard = self.slots.lock().expect("slots mutex");
        match guard.get(&slot) {
            Some(SlotEntry::Running {
                start_avail_ram_mb, ..
            }) => Some(*start_avail_ram_mb),
            _ => None,
        }
    }

    async fn cancel_slot(&self, slot: SlotId) -> Result<(), AdapterError> {
        let removed = {
            let mut guard = self.slots.lock().expect("slots mutex");
            guard.remove(&slot)
        };
        if let Some(SlotEntry::Running {
            pgid,
            cgroup_scope_dir,
            scope_unit,
            mut cancel_tx,
            mut join_handle,
            ..
        }) = removed
        {
            if let Some(pid) = pgid {
                #[cfg(unix)]
                signal_process_group(pid, libc::SIGTERM);
            }
            let dir = cgroup_scope_dir.lock().ok().and_then(|g| g.clone());
            kill_slot_scope(dir, scope_unit.as_deref(), "systemctl").await;
            if let Some(tx) = cancel_tx.take() {
                let _ = tx.send(());
            }
            // Wait for the spawned runner task to finish reaping `-pgid` and draining pipes
            // before returning, so a subsequent `start_slot` never runs `git clean` on a live process!
            if let Some(mut handle) = join_handle.take()
                && tokio::time::timeout(Duration::from_secs(5), &mut handle)
                    .await
                    .is_err()
            {
                if let Some(pid) = pgid {
                    #[cfg(unix)]
                    signal_process_group(pid, libc::SIGKILL);
                }
                handle.abort();
            }
        }
        Ok(())
    }
}
