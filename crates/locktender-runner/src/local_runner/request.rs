//! Everything needed to execute one local slot run, in the daemon or in a slot supervisor process.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use locktender_core::SlotWarmth;
use locktender_git::CacheNamespace;
use locktender_resources::HostSnapshot;
use serde::{Deserialize, Serialize};
use tokio::process::Child;

use super::command::{RunContext, build_command, configure_command};
use crate::SlotRunSpec;
use crate::log_sink::{LiveLogSink, RING_CAPACITY_BYTES};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct RunRequest {
    pub(super) format: u32,
    pub(super) spec: SlotRunSpec,
    /// Shell command line of the run.
    pub(super) command: String,
    pub(super) slot_dir: PathBuf,
    pub(super) cache_dir: PathBuf,
    pub(super) log_path: PathBuf,
    pub(super) junit_path: PathBuf,
    pub(super) timeout: Duration,
    pub(super) warmth: SlotWarmth,
    /// Transient systemd scope to run in, without the `.scope` suffix.
    pub(super) scope_name: Option<String>,
    /// Host load right before the start.
    pub(super) baseline_host: HostSnapshot,
}

impl RunRequest {
    pub(super) fn scope_unit(&self) -> Option<String> {
        self.scope_name.as_ref().map(|name| format!("{name}.scope"))
    }

    /// Spawns the command and opens the log its output goes to.
    pub(super) fn spawn(&self) -> std::io::Result<(Child, Arc<Mutex<LiveLogSink>>)> {
        let mut cmd = build_command(&self.spec, &self.command, self.scope_name.as_deref());
        configure_command(
            &mut cmd,
            &self.spec,
            &RunContext {
                slot_dir: &self.slot_dir,
                cache_dir: &self.cache_dir,
                junit_path: &self.junit_path.to_string_lossy(),
                namespace: CacheNamespace::from_trusted(self.spec.trusted),
                effective_warmth: self.warmth,
                use_cgroup_scope: self.scope_name.is_some(),
            },
        );
        let child = cmd.spawn()?;
        Ok((child, self.open_log()))
    }

    /// Creates the log of this try and points the batch's `latest` symlink at it.
    fn open_log(&self) -> Arc<Mutex<LiveLogSink>> {
        #[cfg(unix)]
        if let Some(name) = self.log_path.file_name() {
            let latest = self.log_path.with_file_name(format!(
                "batch-{}-slot-{}.log",
                self.spec.batch_id, self.spec.slot
            ));
            let _ = std::fs::remove_file(&latest);
            let _ = std::os::unix::fs::symlink(name, &latest);
        }
        let _ = std::fs::remove_file(&self.log_path);
        let file = crate::create_log_file_nofollow(&self.log_path).ok();
        Arc::new(Mutex::new(LiveLogSink::new(file, RING_CAPACITY_BYTES)))
    }
}
