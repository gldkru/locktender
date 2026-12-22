//! Warm worktree slot execution backend (`LocalSlotRunner`, `RFC 0003` Section 2).
//!
//! Manages persistent `slots/slot-<id>` worktrees, injects `LOCKTENDER_SLOT_ID`,
//! streams stdout/stderr directly to disk while retaining only an $O(1)$ 8 KB ring-buffer tail
//! in RAM, and kills the entire POSIX process group (`-pgid`) on preemption/cancellation.

mod command;
mod detached;
mod request;
mod supervise;
#[cfg(unix)]
mod supervisor_process;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth};
use locktender_git::{CacheNamespace, GitEngine};
use tokio::sync::oneshot;

use crate::{AdapterError, CiBackend, SlotPollOutcome, SlotRunSpec};
pub use locktender_resources::host_probe::systemd_user_scope_available;
use locktender_resources::host_probe::{HostSnapshot, sample_admission_host_snapshot};

#[cfg(unix)]
use crate::process_group::signal_process_group;
use command::scope_unit_name;
pub use detached::{DAEMON_LOCK_FILE, DetachedConfig, stop_detached_runs};
use detached::{DetachedPoll, DetachedRun};
use request::RunRequest;
use supervise::{FinishedRun, SlotSupervisor, kill_slot_scope};
#[cfg(unix)]
pub use supervisor_process::run_slot_supervisor;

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
    /// Supervised by a process of its own.
    Detached(Box<DetachedRun>),
    Finished {
        batch_id: BatchId,
        result: FinishedRun,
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
    detached: Option<DetachedConfig>,
}

impl LocalSlotRunner {
    pub fn new(git: GitEngine, cfg: LocalSlotRunnerConfig) -> Self {
        Self {
            git,
            cfg,
            slots: Arc::new(Mutex::new(BTreeMap::new())),
            host_probe: sample_admission_host_snapshot,
            detached: None,
        }
    }

    /// Runs every slot command under a supervisor process that outlives this one, and attaches to
    /// the runs an earlier process left. Blocks while it stops unusable ones.
    #[must_use]
    pub fn with_supervisors(mut self, cfg: DetachedConfig) -> Self {
        {
            let mut guard = self.slots.lock().expect("slots mutex");
            for run in DetachedRun::attach_all(&cfg.runs_dir) {
                guard.insert(run.request.spec.slot, SlotEntry::Detached(Box::new(run)));
            }
        }
        self.detached = Some(cfg);
        self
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

    /// Supervises the run on a task of this process.
    fn start_in_process(&self, request: &RunRequest) -> std::io::Result<()> {
        let (child, sink) = request.spawn()?;
        let pgid = child.id();
        let supervisor = SlotSupervisor::new(request, pgid, self.host_probe, sink);
        let (cancel_tx, cancel_rx) = oneshot::channel::<()>();
        let run_id = LOCAL_RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        let (slot, batch_id) = (request.spec.slot, request.spec.batch_id);

        let mut guard = self.slots.lock().expect("slots mutex");
        guard.insert(
            slot,
            SlotEntry::Running {
                run_id,
                batch_id,
                pgid,
                cgroup_scope_dir: Arc::clone(&supervisor.cgroup_scope_dir),
                scope_unit: request.scope_unit(),
                live_rss_mb: Arc::clone(&supervisor.live_rss_mb),
                start_avail_ram_mb: request.baseline_host.avail_ram_mb,
                cancel_tx: Some(cancel_tx),
                join_handle: None,
            },
        );
        let slots = Arc::clone(&self.slots);
        // The task cannot publish its result before the lock is released below.
        let handle = tokio::spawn(async move {
            let Some(result) = supervisor.run(child, cancel_rx).await else {
                return;
            };
            let mut guard = slots.lock().expect("slots mutex");
            // Publish the result only if the slot still belongs to this run.
            if matches!(
                guard.get(&slot),
                Some(SlotEntry::Running { run_id: cur_run, .. }) if *cur_run == run_id
            ) {
                guard.insert(slot, SlotEntry::Finished { batch_id, result });
            }
        });
        if let Some(SlotEntry::Running { join_handle, .. }) = guard.get_mut(&slot) {
            *join_handle = Some(handle);
        }
        Ok(())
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

        let use_cgroup_scope = self.cfg.enforce_cgroup
            && (spec.allocated_cores.is_some() || spec.allocated_ram_mb.is_some())
            && systemd_user_scope_available();
        let run_name = format!(
            "batch-{}-slot-{}-try-{}",
            spec.batch_id, spec.slot, spec.attempt
        );
        let junit_path = self.cfg.logs_dir.join(format!("{run_name}.junit.xml"));
        let _ = std::fs::remove_file(&junit_path);
        let request = RunRequest {
            format: detached::FORMAT,
            command: self.command_line(&spec),
            log_path: self.cfg.logs_dir.join(format!("{run_name}.log")),
            junit_path,
            timeout: self.cfg.timeout,
            warmth: effective_warmth,
            scope_name: use_cgroup_scope.then(|| scope_unit_name(&spec)),
            // Without a dedicated scope the run inherits the daemon's cgroup, so (like admission)
            // its CPU pressure is the daemon cgroup's PSI, not host PSI inflated by throttled
            // siblings.
            baseline_host: (self.host_probe)(&slot_dir, !use_cgroup_scope),
            slot_dir,
            cache_dir,
            spec,
        };
        let started = match &self.detached {
            Some(cfg) => DetachedRun::spawn(cfg, request.clone()).map(|run| {
                let mut guard = self.slots.lock().expect("slots mutex");
                guard.insert(request.spec.slot, SlotEntry::Detached(Box::new(run)));
            }),
            None => self.start_in_process(&request),
        };
        started.map_err(|e| {
            AdapterError::Runner(format!("failed to spawn `{}`: {e}", request.command))
        })
    }

    async fn poll_slot(&self, slot: SlotId) -> Result<SlotPollOutcome, AdapterError> {
        let mut guard = self.slots.lock().expect("slots mutex");
        match guard.get(&slot) {
            None => Ok(SlotPollOutcome::Idle),
            Some(SlotEntry::Running { batch_id, .. }) => Ok(SlotPollOutcome::Running {
                batch_id: *batch_id,
            }),
            Some(SlotEntry::Detached(run)) => {
                let batch_id = run.request.spec.batch_id;
                match run.poll() {
                    DetachedPoll::Running => Ok(SlotPollOutcome::Running { batch_id }),
                    DetachedPoll::Finished(result) => {
                        // Its files stay until the next run of the slot, for a daemon that dies
                        // before it has saved what this result led to.
                        guard.remove(&slot);
                        Ok(result.into_outcome(batch_id))
                    }
                }
            }
            Some(SlotEntry::Finished { .. }) => {
                let Some(SlotEntry::Finished { batch_id, result }) = guard.remove(&slot) else {
                    unreachable!()
                };
                Ok(result.into_outcome(batch_id))
            }
        }
    }

    fn live_slot_rss_mb(&self, slot: SlotId) -> u64 {
        let guard = self.slots.lock().expect("slots mutex");
        match guard.get(&slot) {
            Some(SlotEntry::Running { live_rss_mb, .. }) => live_rss_mb.load(Ordering::Relaxed),
            Some(SlotEntry::Detached(run)) => run.live_rss_mb(),
            _ => 0,
        }
    }

    fn slot_start_avail_ram_mb(&self, slot: SlotId) -> Option<u64> {
        let guard = self.slots.lock().expect("slots mutex");
        match guard.get(&slot) {
            Some(SlotEntry::Running {
                start_avail_ram_mb, ..
            }) => Some(*start_avail_ram_mb),
            Some(SlotEntry::Detached(run)) => Some(run.request.baseline_host.avail_ram_mb),
            _ => None,
        }
    }

    fn attached_runs(&self) -> Vec<SlotRunSpec> {
        let guard = self.slots.lock().expect("slots mutex");
        guard
            .values()
            .filter_map(|entry| match entry {
                SlotEntry::Detached(run) => Some(run.request.spec.clone()),
                _ => None,
            })
            .collect()
    }

    fn drop_attached_run(&self, slot: SlotId) {
        let mut guard = self.slots.lock().expect("slots mutex");
        if matches!(guard.get(&slot), Some(SlotEntry::Detached(_)))
            && let Some(SlotEntry::Detached(run)) = guard.remove(&slot)
        {
            drop(guard);
            run.stop();
        }
    }

    fn outlives_daemon(&self, slot: SlotId) -> bool {
        let guard = self.slots.lock().expect("slots mutex");
        matches!(guard.get(&slot), Some(SlotEntry::Detached(_)))
    }

    async fn cancel_slot(&self, slot: SlotId) -> Result<(), AdapterError> {
        let removed = {
            let mut guard = self.slots.lock().expect("slots mutex");
            guard.remove(&slot)
        };
        if let Some(SlotEntry::Detached(run)) = removed {
            return tokio::task::spawn_blocking(move || run.stop())
                .await
                .map_err(|e| AdapterError::Runner(format!("stopping slot-{slot}: {e}")));
        }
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
