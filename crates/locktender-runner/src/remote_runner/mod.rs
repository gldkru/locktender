//! Multi-host distributed warm-slot execution backend (`ClusterSlotRunner`, `RFC 0006` Section 4).
//!
//! Combines `LocalSlotRunner` with zero or more remote SSH warm-slot workers (`[[runner.remote_slots]]`).
//! Assembled batch commits are pushed directly from coordinator `bare.git` to `<worker>/bare.git`
//! (`refs/locktender/slot-<id>`) without polluting GitHub/GitLab with temporary branches, and remote
//! process groups / transient systemd scopes are explicitly terminated on cancellation or timeout.

mod script;
mod supervise;
#[cfg(test)]
mod tests;
mod transport;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{BatchId, RunProfile, SlotId};
use locktender_git::GitEngine;
use tokio::io::AsyncWriteExt;
use tokio::sync::oneshot;

use crate::local_runner::LocalSlotRunner;
use crate::log_sink::{LiveLogSink, RING_CAPACITY_BYTES};
use crate::{AdapterError, CiBackend, SlotPollOutcome, SlotRunMetrics, SlotRunSpec};

use script::{ExecScriptContext, exec_script, init_script};
use supervise::RemoteSupervisor;
use transport::{exec_transport, run_remote_shell, stop_remote_slot_processes};

#[derive(Debug, Clone)]
pub struct RemoteSlotNodeConfig {
    pub slot: SlotId,
    /// Target SSH destination (e.g. `"ci-worker-2"` or `"orca@10.0.0.12"`).
    /// Setting `"local"` executes the exact remote worker protocol in a separate local directory
    /// for offline integration testing and single-machine multi-disk demos.
    pub ssh_host: String,
    pub remote_root: PathBuf,
    pub enforce_cgroup: bool,
}

#[derive(Debug, Clone)]
pub struct RemoteRunnerSharedConfig {
    pub logs_dir: PathBuf,
    pub full_cmd: String,
    pub fast_cmd: String,
    pub timeout: Duration,
    pub preserve_caches: Vec<String>,
}

enum RemoteSlotEntry {
    Running {
        run_id: u64,
        batch_id: BatchId,
        unit_name: String,
        pgid_file: String,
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

static REMOTE_RUN_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
pub struct ClusterSlotRunner<L = LocalSlotRunner> {
    coordinator_git: GitEngine,
    local: L,
    shared: RemoteRunnerSharedConfig,
    remote_configs: BTreeMap<SlotId, RemoteSlotNodeConfig>,
    remote_states: Arc<Mutex<BTreeMap<SlotId, RemoteSlotEntry>>>,
}

impl<L> ClusterSlotRunner<L> {
    pub fn new(
        coordinator_git: GitEngine,
        local: L,
        shared: RemoteRunnerSharedConfig,
        remote_nodes: Vec<RemoteSlotNodeConfig>,
    ) -> Self {
        let mut remote_configs = BTreeMap::new();
        for node in remote_nodes {
            remote_configs.insert(node.slot, node);
        }
        Self {
            coordinator_git,
            local,
            shared,
            remote_configs,
            remote_states: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    pub fn is_remote_slot(&self, slot: SlotId) -> bool {
        self.remote_configs.contains_key(&slot)
    }
}

impl<L: CiBackend> ClusterSlotRunner<L> {
    /// Pushes `commit_sha` and `base_sha` from coordinator `bare.git` to the worker's `bare.git`.
    async fn push_commits(
        &self,
        node: &RemoteSlotNodeConfig,
        spec: &SlotRunSpec,
        remote_bare: &str,
    ) -> Result<(), AdapterError> {
        let coord_bare = self.coordinator_git.bare_dir().to_path_buf();
        let push_target = if node.ssh_host == "local" {
            remote_bare.to_owned()
        } else {
            format!("{}:{remote_bare}", node.ssh_host)
        };
        let slot_ref = format!(
            "+{}:refs/locktender/slot-{}",
            spec.commit_sha.as_str(),
            spec.slot
        );
        let base_ref = format!(
            "+{}:refs/locktender/base-{}",
            spec.base_sha.as_str(),
            spec.slot
        );
        let limits = self.coordinator_git.network_limits().clone();
        tokio::task::spawn_blocking(move || {
            let mut cmd = locktender_git::network_git();
            cmd.arg("--git-dir").arg(&coord_bare).args([
                "push",
                "--quiet",
                &push_target,
                &slot_ref,
                &base_ref,
            ]);
            let out = locktender_git::run_network_git(cmd, "git push to worker", &limits)
                .map_err(|e| AdapterError::Runner(e.to_string()))?;
            if !out.status.success() {
                return Err(AdapterError::Runner(format!(
                    "git push to remote slot failed: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )));
            }
            Ok::<(), AdapterError>(())
        })
        .await
        .map_err(|e| AdapterError::Runner(format!("push join failed: {e}")))?
    }

    fn command_line(&self, spec: &SlotRunSpec) -> String {
        spec.cmd_override
            .clone()
            .unwrap_or_else(|| match spec.profile {
                RunProfile::Full => self.shared.full_cmd.clone(),
                RunProfile::Fast => self.shared.fast_cmd.clone(),
            })
    }

    /// Creates the log of this try, points the batch's `latest` symlink at it and clears a stale
    /// JUnit report. Returns the log path, the JUnit path and the sink writing to the log.
    fn open_run_log(&self, spec: &SlotRunSpec) -> (PathBuf, PathBuf, Arc<Mutex<LiveLogSink>>) {
        let try_filename = format!(
            "batch-{}-slot-{}-try-{}.log",
            spec.batch_id, spec.slot, spec.attempt
        );
        let log_path = self.shared.logs_dir.join(&try_filename);
        let latest_link = self
            .shared
            .logs_dir
            .join(format!("batch-{}-slot-{}.log", spec.batch_id, spec.slot));
        let _ = std::fs::remove_file(&latest_link);
        #[cfg(unix)]
        {
            let _ = std::os::unix::fs::symlink(&try_filename, &latest_link);
        }
        let local_junit_path = self.shared.logs_dir.join(format!(
            "batch-{}-slot-{}-try-{}.junit.xml",
            spec.batch_id, spec.slot, spec.attempt
        ));
        let _ = std::fs::remove_file(&local_junit_path);

        let log_file = std::fs::File::create(&log_path).ok();
        let sink = Arc::new(Mutex::new(LiveLogSink::new(log_file, RING_CAPACITY_BYTES)));
        (log_path, local_junit_path, sink)
    }

    async fn start_remote_slot(
        &self,
        node: RemoteSlotNodeConfig,
        spec: SlotRunSpec,
    ) -> Result<(), AdapterError> {
        let _ = self.cancel_slot(spec.slot).await;

        let remote_root_str = node.remote_root.to_string_lossy().into_owned();
        let remote_bare = format!("{remote_root_str}/bare.git");

        // 1. Ensure remote `bare.git` exists before pushing delta objects.
        run_remote_shell(&node.ssh_host, &init_script(&remote_root_str)).await?;

        // 2. Push `commit_sha` and `base_sha` directly from coordinator `bare.git` -> remote `bare.git`.
        self.push_commits(&node, &spec, &remote_bare).await?;

        // 3. Build remote worktree checkout + cache-preserving execution script.
        std::fs::create_dir_all(&self.shared.logs_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir logs_dir failed: {e}")))?;

        let cmd_str = self.command_line(&spec);
        let run_id = REMOTE_RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        let pgid_file = format!("{remote_root_str}/slot-{}-r{run_id}.pgid", spec.slot);
        let remote_junit = format!(
            "{remote_root_str}/batch-{}-slot-{}-try-{}.junit.xml",
            spec.batch_id, spec.slot, spec.attempt
        );

        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos());
        let unit_name = format!(
            "locktender-rslot-{}-b{}-t{}-r{run_id}-{}",
            spec.slot, spec.batch_id, spec.attempt, nonce
        );

        let cores_val = spec.allocated_cores.unwrap_or(4);
        let exec_script = exec_script(
            &spec,
            &ExecScriptContext {
                remote_root: &remote_root_str,
                pgid_file: &pgid_file,
                remote_junit: &remote_junit,
                unit_name: &unit_name,
                cmd_str: &cmd_str,
                preserve_caches: &self.shared.preserve_caches,
                enforce_cgroup: node.enforce_cgroup,
                cores_val,
            },
        );

        let mut transport = exec_transport(&node.ssh_host);
        let started_instant = Instant::now();
        let mut child = transport.spawn().map_err(|e| {
            AdapterError::Runner(format!(
                "failed to spawn remote runner ({}): {e}",
                node.ssh_host
            ))
        })?;

        if let Some(mut stdin) = child.stdin.take() {
            stdin
                .write_all(exec_script.as_bytes())
                .await
                .map_err(|e| AdapterError::Runner(format!("remote script send failed: {e}")))?;
        }

        let (cancel_tx, cancel_rx) = oneshot::channel::<()>();
        {
            let mut guard = self.remote_states.lock().expect("remote_states mutex");
            guard.insert(
                spec.slot,
                RemoteSlotEntry::Running {
                    run_id,
                    batch_id: spec.batch_id,
                    unit_name: unit_name.clone(),
                    pgid_file: pgid_file.clone(),
                    cancel_tx: Some(cancel_tx),
                    join_handle: None,
                },
            );
        }

        let (log_path, local_junit_path, sink) = self.open_run_log(&spec);
        let slot = spec.slot;
        let supervisor = RemoteSupervisor {
            node,
            spec,
            run_id,
            states: Arc::clone(&self.remote_states),
            timeout: self.shared.timeout,
            unit_name,
            pgid_file,
            remote_junit,
            local_junit_path,
            log_path,
            sink,
            allocated_cores: cores_val,
            started_instant,
        };
        let handle = tokio::spawn(supervisor.run(child, cancel_rx));

        {
            let mut guard = self.remote_states.lock().expect("remote_states mutex");
            if let Some(RemoteSlotEntry::Running {
                run_id: cur_run,
                join_handle,
                ..
            }) = guard.get_mut(&slot)
                && *cur_run == run_id
            {
                *join_handle = Some(handle);
            }
        }

        Ok(())
    }
}

impl<L: CiBackend> CiBackend for ClusterSlotRunner<L> {
    async fn start_slot(&self, spec: SlotRunSpec) -> Result<(), AdapterError> {
        if let Some(node) = self.remote_configs.get(&spec.slot).cloned() {
            self.start_remote_slot(node, spec).await
        } else {
            self.local.start_slot(spec).await
        }
    }

    async fn poll_slot(&self, slot: SlotId) -> Result<SlotPollOutcome, AdapterError> {
        if self.remote_configs.contains_key(&slot) {
            let mut guard = self.remote_states.lock().expect("remote_states mutex");
            match guard.get(&slot) {
                None => Ok(SlotPollOutcome::Idle),
                Some(RemoteSlotEntry::Running { batch_id, .. }) => Ok(SlotPollOutcome::Running {
                    batch_id: *batch_id,
                }),
                Some(RemoteSlotEntry::Finished { .. }) => {
                    let Some(RemoteSlotEntry::Finished {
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
        } else {
            self.local.poll_slot(slot).await
        }
    }

    fn live_slot_rss_mb(&self, slot: SlotId) -> u64 {
        if self.remote_configs.contains_key(&slot) {
            0
        } else {
            self.local.live_slot_rss_mb(slot)
        }
    }

    fn attached_runs(&self) -> Vec<SlotRunSpec> {
        self.local.attached_runs()
    }

    fn drop_attached_run(&self, slot: SlotId) {
        self.local.drop_attached_run(slot);
    }

    fn outlives_daemon(&self, slot: SlotId) -> bool {
        !self.remote_configs.contains_key(&slot) && self.local.outlives_daemon(slot)
    }

    fn slot_start_avail_ram_mb(&self, slot: SlotId) -> Option<u64> {
        if self.remote_configs.contains_key(&slot) {
            None
        } else {
            self.local.slot_start_avail_ram_mb(slot)
        }
    }

    async fn cancel_slot(&self, slot: SlotId) -> Result<(), AdapterError> {
        if let Some(node) = self.remote_configs.get(&slot).cloned() {
            let removed = {
                let mut guard = self.remote_states.lock().expect("remote_states mutex");
                guard.remove(&slot)
            };
            if let Some(RemoteSlotEntry::Running {
                unit_name,
                pgid_file,
                mut cancel_tx,
                mut join_handle,
                ..
            }) = removed
            {
                if let Some(tx) = cancel_tx.take() {
                    let _ = tx.send(());
                }
                if let Some(mut handle) = join_handle.take()
                    && tokio::time::timeout(Duration::from_secs(5), &mut handle)
                        .await
                        .is_err()
                {
                    handle.abort();
                    stop_remote_slot_processes(&node, &unit_name, &pgid_file).await;
                }
            }
            Ok(())
        } else {
            self.local.cancel_slot(slot).await
        }
    }
}
