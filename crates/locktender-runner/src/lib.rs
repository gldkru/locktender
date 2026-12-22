//! `CiBackend` execution seam and warm-slot runner implementations (`RFC 0003`, `RFC 0004`, `RFC 0006`, `RFC 0008`).
//!
//! - `local_runner::LocalSlotRunner`: Host `git worktree` warm slots (`slot-0..N`), POSIX `-pgid`
//!   cancellation, 8 KB ring-buffer log sink, and rootless Linux `cgroup v2` scopes.
//! - `docker_runner::DockerSlotRunner`: Native `docker run` warm-volume container slots + `docker stats` RSS.
//! - `remote_runner::ClusterSlotRunner`: Distributed multi-node SSH warm-slot workers.
//! - `external_ci::ExternalCiBackend`: Pluggable Jenkins / TeamCity / Buildkite / GitLab CI orchestrator hooks.

pub mod docker_runner;
pub mod external_ci;
pub mod local_runner;
mod log_sink;
mod process_group;
pub mod remote_runner;
#[cfg(test)]
mod test_support;

use std::future::Future;
use std::io::Read;
use std::path::Path;

pub use locktender_core::AdapterError;
use locktender_core::{BatchId, CommitSha, RunProfile, SlotId, SlotWarmth};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotRunSpec {
    pub slot: SlotId,
    pub batch_id: BatchId,
    pub base_sha: CommitSha,
    pub commit_sha: CommitSha,
    pub profile: RunProfile,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub cmd_override: Option<String>,
    pub attempt: u32,
    pub warmth: SlotWarmth,
    pub allocated_cores: Option<u32>,
    pub allocated_ram_mb: Option<u64>,
    pub quarantined_tests: Vec<String>,
    /// Every commit in the tested tree is trusted (no fork PR anywhere in the batch or its
    /// speculative ancestry). Untrusted runs get a separate build-cache namespace and never touch
    /// the warm caches trusted runs read (`locktender_git::CacheNamespace`). Defaults to `false` so a
    /// request without provenance fails closed.
    #[serde(default)]
    pub trusted: bool,
}

/// The only daemon env vars an untrusted (fork) run may inherit: non-secret terminal / locale / CI
/// markers. Everything else (forge tokens, `LOCKTENDER_WEBHOOK_SECRET`, `NPM_TOKEN`, `AWS_*`,
/// sccache credentials, shared `CARGO_TARGET_DIR`, ...) is dropped; the `LOCKTENDER_*` run
/// variables are set by Locktender itself.
pub(crate) fn is_untrusted_safe_env(key: &str) -> bool {
    matches!(key, "CI" | "TERM" | "LANG" | "LANGUAGE" | "TZ" | "NO_COLOR") || key.starts_with("LC_")
}

/// Additional non-secret daemon env an untrusted *host* (`local_slots`) run needs to execute at
/// all: process basics, the `systemd-run --user` bus, and toolchain install locations.
pub(crate) const UNTRUSTED_HOST_PROCESS_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "TMPDIR",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
    "CARGO_HOME",
    "RUSTUP_HOME",
    "GOROOT",
    "GOPATH",
    "JAVA_HOME",
    "PNPM_HOME",
    "BUN_INSTALL",
];

/// Upper bound for a CI-written JUnit report the daemon ingests.
pub(crate) const JUNIT_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// Opens (creating/truncating) a daemon-written log file without following a symlink planted at
/// `path`.
pub(crate) fn create_log_file_nofollow(path: &Path) -> std::io::Result<std::fs::File> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    opts.open(path)
}

/// Opens a CI-written JUnit report only if `path` itself is a regular file (no symlink, FIFO or
/// device such as `/dev/zero`) of at most `JUNIT_MAX_BYTES`; returns it with its size.
pub(crate) fn open_untrusted_junit(path: &Path) -> Option<(std::fs::File, u64)> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // `O_NONBLOCK`: opening a planted FIFO must not block the daemon.
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = opts.open(path).ok()?;
    let meta = file.metadata().ok()?;
    (meta.is_file() && meta.len() <= JUNIT_MAX_BYTES).then_some((file, meta.len()))
}

/// Reads a JUnit report accepted by [`open_untrusted_junit`], never more than `JUNIT_MAX_BYTES`.
pub(crate) fn read_untrusted_junit(path: &Path) -> Option<Vec<u8>> {
    let (file, len) = open_untrusted_junit(path)?;
    let mut buf = Vec::with_capacity(len as usize);
    file.take(JUNIT_MAX_BYTES + 1).read_to_end(&mut buf).ok()?;
    (buf.len() as u64 <= JUNIT_MAX_BYTES).then_some(buf)
}

/// Set (empty) for untrusted runs: an empty `RUSTC_WRAPPER` / `RUSTC_WORKSPACE_WRAPPER` overrides
/// `build.rustc-wrapper` from a repo's `.cargo/config.toml`, so a cooperating build never writes
/// into the shared sccache. Adversarial fork code can still reach a host-local cache server; only
/// a network-isolated `docker_slots` container closes that.
pub(crate) const UNTRUSTED_CACHE_ENV_OVERRIDES: &[(&str, &str)] =
    &[("RUSTC_WRAPPER", ""), ("RUSTC_WORKSPACE_WRAPPER", "")];

/// POSIX `sysexits.h` `EX_TEMPFAIL` exit status signaling a transient infrastructure/environment
/// failure (e.g. database/container daemon startup/teardown timeout) eligible for an extra retry.
pub const POSIX_EX_TEMPFAIL: i32 = 75;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SlotRunMetrics {
    pub warmth: SlotWarmth,
    pub duration_secs: u64,
    pub peak_pgid_rss_mb: u64,
    pub baseline_host_used_ram_mb: u64,
    pub peak_host_used_ram_mb: u64,
    pub peak_load1: f64,
    pub peak_cpu_psi_pct: f64,
    pub allocated_cores: u32,
    pub log_path: Option<String>,
    #[serde(default)]
    pub junit_path: Option<String>,
    #[serde(default)]
    pub exit_code: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SlotPollOutcome {
    Idle,
    Running {
        batch_id: BatchId,
    },
    Finished {
        batch_id: BatchId,
        passed: bool,
        log_tail: String,
        metrics: Option<SlotRunMetrics>,
    },
}

/// Execution backend seam (`LocalSlotRunner`, `DockerSlotRunner`, `ClusterSlotRunner`, `ExternalCiBackend`).
pub trait CiBackend: Send + Sync {
    fn start_slot(
        &self,
        spec: SlotRunSpec,
    ) -> impl Future<Output = Result<(), AdapterError>> + Send;

    fn poll_slot(
        &self,
        slot: SlotId,
    ) -> impl Future<Output = Result<SlotPollOutcome, AdapterError>> + Send;

    fn cancel_slot(&self, slot: SlotId) -> impl Future<Output = Result<(), AdapterError>> + Send;

    /// Runs started by an earlier daemon process that this backend took over, running or finished.
    fn attached_runs(&self) -> Vec<SlotRunSpec> {
        Vec::new()
    }

    /// Stops and forgets a run listed by [`Self::attached_runs`]. May block for a few seconds.
    fn drop_attached_run(&self, _slot: SlotId) {}

    /// Whether the current run of `slot` continues without this process and can be attached to.
    fn outlives_daemon(&self, _slot: SlotId) -> bool {
        false
    }

    /// Returns the most recently sampled resident memory (MiB) of `slot`'s active process group / container.
    fn live_slot_rss_mb(&self, _slot: SlotId) -> u64 {
        0
    }

    /// Host `avail_ram_mb` sampled when `slot`'s running local run started (`None` when idle,
    /// remote, or unknown); lets admission tell booted external sidecars from booting ones.
    fn slot_start_avail_ram_mb(&self, _slot: SlotId) -> Option<u64> {
        None
    }
}

/// Awaits a log-stream pump task with a hard timeout, aborting the task if an escaped grandchild
/// still holds the write-end pipe open after process-group termination.
pub(crate) async fn drain_pump_bounded(
    pump: Option<tokio::task::JoinHandle<()>>,
    timeout: std::time::Duration,
) {
    if let Some(mut handle) = pump
        && tokio::time::timeout(timeout, &mut handle).await.is_err()
    {
        handle.abort();
    }
}
