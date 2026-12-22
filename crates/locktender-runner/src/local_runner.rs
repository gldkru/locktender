//! Warm worktree slot execution backend (`LocalSlotRunner`, `RFC 0003` Section 2).
//!
//! Manages persistent `slots/slot-<id>` worktrees, injects `LOCKTENDER_SLOT_ID`,
//! streams stdout/stderr directly to disk while retaining only an $O(1)$ 8 KB ring-buffer tail
//! in RAM, and kills the entire POSIX process group (`-pgid`) on preemption/cancellation.

use std::collections::{BTreeMap, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth};
use locktender_git::{CacheNamespace, GitEngine};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::oneshot;

use crate::{AdapterError, CiBackend, SlotPollOutcome, SlotRunMetrics, SlotRunSpec};
pub use locktender_resources::host_probe::systemd_user_scope_available;
use locktender_resources::host_probe::{
    HostSnapshot, kill_cgroup_scope, resolve_pid_cgroup_scope_dir, sample_admission_host_snapshot,
    sample_cgroup_memory_mb, sample_pgid_rss_mb,
};

pub(crate) const RING_CAPACITY_BYTES: usize = 8192;
pub(crate) const TAIL_MAX_LINES: usize = 80;
pub(crate) const TAIL_MAX_BYTES: usize = 6144;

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

/// Fixed-capacity byte ring buffer paired with live disk streaming so multi-gigabyte
/// test logs never grow `locktender` daemon memory beyond a few kilobytes.
pub(crate) struct LiveLogSink {
    file: Option<std::fs::File>,
    ring: VecDeque<u8>,
    cap: usize,
}

impl LiveLogSink {
    pub(crate) fn new(file: Option<std::fs::File>, cap: usize) -> Self {
        Self {
            file,
            ring: VecDeque::with_capacity(cap),
            cap,
        }
    }

    pub(crate) fn push_bytes(&mut self, chunk: &[u8]) {
        if let Some(f) = &mut self.file {
            let _ = f.write_all(chunk);
        }
        if chunk.len() >= self.cap {
            self.ring.clear();
            self.ring.extend(&chunk[chunk.len() - self.cap..]);
            return;
        }
        let overflow = (self.ring.len() + chunk.len()).saturating_sub(self.cap);
        if overflow > 0 {
            self.ring.drain(..overflow);
        }
        self.ring.extend(chunk);
    }

    pub(crate) fn finish_tail(&mut self, extra_footer: Option<&str>) -> String {
        if let Some(footer) = extra_footer {
            self.push_bytes(footer.as_bytes());
        }
        if let Some(f) = &mut self.file {
            let _ = f.flush();
        }
        let contiguous: Vec<u8> = self.ring.iter().copied().collect();
        let text = String::from_utf8_lossy(&contiguous);
        extract_log_tail(&text, TAIL_MAX_LINES, TAIL_MAX_BYTES)
    }
}

pub(crate) async fn pump_stream_to_sink<R: AsyncRead + Unpin>(
    mut reader: R,
    sink: Arc<Mutex<LiveLogSink>>,
) {
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if let Ok(mut guard) = sink.lock() {
                    guard.push_bytes(&buf[..n]);
                }
            }
        }
    }
}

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
}

/// Kills every process of a slot's transient `.scope` (including `setsid` escapees). When the
/// scope's cgroup dir was never resolved (a sub-second run exits before the first sample sees
/// `systemd-run` move into its scope), falls back to `systemctl --user kill` by unit name.
async fn kill_slot_scope(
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

#[cfg(unix)]
fn signal_process_group(pgid: u32, signal: libc::c_int) {
    if pgid > 1 {
        // SAFETY: Sending a signal to negative `pgid` targets the POSIX process group
        // created via `Command::process_group(0)` where `pgid == child_pid`.
        unsafe {
            let _ = libc::kill(-(pgid as libc::pid_t), signal);
        }
    }
}

#[cfg(not(unix))]
fn signal_process_group(_pgid: u32, _signal: i32) {}

fn extract_log_tail(raw: &str, max_lines: usize, max_bytes: usize) -> String {
    let lines: Vec<&str> = raw.lines().collect();
    let start = lines.len().saturating_sub(max_lines);
    let mut joined = lines[start..].join("\n");
    if joined.len() > max_bytes {
        let cut = joined.len() - max_bytes;
        let boundary = joined
            .char_indices()
            .map(|(idx, _)| idx)
            .find(|&idx| idx >= cut)
            .unwrap_or(0);
        joined = joined[boundary..].to_owned();
    }
    joined
}

impl CiBackend for LocalSlotRunner {
    async fn start_slot(&self, spec: SlotRunSpec) -> Result<(), AdapterError> {
        let _ = self.cancel_slot(spec.slot).await;

        let git = self.git.clone();
        let preserve = self.cfg.preserve_caches.clone();
        let sha = spec.commit_sha.clone();
        let slot_id = spec.slot;
        let namespace = CacheNamespace::from_trusted(spec.trusted);
        let cache_dir = self
            .git
            .slot_cache_namespace_dir(slot_id, namespace)
            .join("cache");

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

        std::fs::create_dir_all(&self.cfg.logs_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir logs_dir failed: {e}")))?;
        std::fs::create_dir_all(&cache_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir cache namespace failed: {e}")))?;

        let cmd_str = spec
            .cmd_override
            .clone()
            .unwrap_or_else(|| match spec.profile {
                RunProfile::Full => self.cfg.full_cmd.clone(),
                RunProfile::Fast => self.cfg.fast_cmd.clone(),
            });
        let scope_label = spec.scope.as_deref().unwrap_or("global");
        let profile_label = match spec.profile {
            RunProfile::Full => "full",
            RunProfile::Fast => "fast",
        };

        let use_cgroup_scope = self.cfg.enforce_cgroup
            && (spec.allocated_cores.is_some() || spec.allocated_ram_mb.is_some())
            && systemd_user_scope_available();

        let unit_name = use_cgroup_scope.then(|| {
            let nonce = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.subsec_nanos());
            format!(
                "locktender-slot-{}-b{}-t{}-{}",
                spec.slot, spec.batch_id, spec.attempt, nonce
            )
        });
        let scope_unit = unit_name.as_ref().map(|u| format!("{u}.scope"));
        let mut cmd = if let Some(unit_name) = &unit_name {
            let mut c = Command::new("systemd-run");
            c.args(["--user", "--quiet", "--scope", "--collect"])
                .arg(format!("--unit={unit_name}"));
            if let Some(cores) = spec.allocated_cores {
                let quota_pct = cores.max(1).saturating_mul(100);
                c.arg("-p").arg(format!("CPUQuota={quota_pct}%"));
            }
            if let Some(ram_mb) = spec.allocated_ram_mb {
                let max_mb = ram_mb.max(256);
                let high_mb = ((max_mb as f64) * 0.90).round() as u64;
                c.arg("-p").arg(format!("MemoryHigh={}M", high_mb.max(192)));
                c.arg("-p").arg(format!("MemoryMax={max_mb}M"));
            }
            c.args(["--", "/bin/sh", "-c", &cmd_str]);
            c
        } else {
            let mut c = Command::new("/bin/sh");
            c.arg("-c").arg(&cmd_str);
            c
        };

        let junit_path = self.cfg.logs_dir.join(format!(
            "batch-{}-slot-{}-try-{}.junit.xml",
            spec.batch_id, spec.slot, spec.attempt
        ));
        let _ = std::fs::remove_file(&junit_path);
        let junit_path_str = junit_path.to_string_lossy().into_owned();
        let docker_project = format!("locktender_slot_{}", spec.slot);

        if !spec.trusted {
            // Before the `LOCKTENDER_*` vars below: `env_clear` also drops explicitly set ones.
            cmd.env_clear();
            for (key, val) in std::env::vars_os() {
                if key.to_str().is_some_and(|k| {
                    crate::is_untrusted_safe_env(k)
                        || crate::UNTRUSTED_HOST_PROCESS_ENV.contains(&k)
                }) {
                    cmd.env(key, val);
                }
            }
            cmd.envs(crate::UNTRUSTED_CACHE_ENV_OVERRIDES.iter().copied());
        }
        cmd.current_dir(&slot_dir)
            .env("LOCKTENDER_SLOT_ID", spec.slot.to_string())
            .env("LOCKTENDER_BATCH_ID", spec.batch_id.to_string())
            .env("LOCKTENDER_PROFILE", profile_label)
            .env("LOCKTENDER_SCOPE", scope_label)
            .env("LOCKTENDER_BASE_SHA", spec.base_sha.as_str())
            .env("LOCKTENDER_COMMIT_SHA", spec.commit_sha.as_str())
            .env("LOCKTENDER_ATTEMPT", spec.attempt.to_string())
            .env("LOCKTENDER_SLOT_WARMTH", effective_warmth.as_str())
            .env("LOCKTENDER_JUNIT_PATH", &junit_path_str)
            .env("LOCKTENDER_DOCKER_PROJECT", &docker_project)
            .env(
                "LOCKTENDER_CGROUP_ENFORCED",
                if use_cgroup_scope { "1" } else { "0" },
            )
            .env(
                "LOCKTENDER_QUARANTINED_TESTS",
                spec.quarantined_tests.join("\n"),
            )
            .env("LOCKTENDER_TRUSTED", if spec.trusted { "1" } else { "0" })
            .env("LOCKTENDER_CACHE_NAMESPACE", namespace.as_str())
            .env("LOCKTENDER_CACHE_DIR", &cache_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        if let Some(cores) = spec.allocated_cores {
            cmd.env("LOCKTENDER_SLOT_CORES", cores.to_string());
        }
        if let Some(ram_mb) = spec.allocated_ram_mb {
            cmd.env("LOCKTENDER_SLOT_RAM_MB", ram_mb.to_string());
        }

        #[cfg(unix)]
        cmd.process_group(0);
        cmd.kill_on_drop(true);

        let started_instant = Instant::now();
        // Without a dedicated scope the run inherits the daemon's cgroup, so (like admission) its
        // CPU pressure is the daemon cgroup's PSI, not host PSI inflated by throttled siblings.
        let slots_run_in_daemon_cgroup = !use_cgroup_scope;
        let host_probe = self.host_probe;
        let baseline_host = host_probe(&slot_dir, slots_run_in_daemon_cgroup);
        let allocated_cores = spec.allocated_cores.unwrap_or(baseline_host.total_cores);

        let mut child = cmd
            .spawn()
            .map_err(|e| AdapterError::Runner(format!("failed to spawn `{cmd_str}`: {e}")))?;

        let pgid = child.id();
        let cgroup_scope_dir: Arc<Mutex<Option<PathBuf>>> = Arc::new(Mutex::new(None));
        let live_rss_mb = Arc::new(AtomicU64::new(0));
        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();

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

        let slots_ref = Arc::clone(&self.slots);
        let timeout_dur = self.cfg.timeout;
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

        let handle = tokio::spawn(async move {
            let out_pump = child.stdout.take().map(|out| {
                let s = Arc::clone(&sink);
                tokio::spawn(async move { pump_stream_to_sink(out, s).await })
            });
            let err_pump = child.stderr.take().map(|err| {
                let s = Arc::clone(&sink);
                tokio::spawn(async move { pump_stream_to_sink(err, s).await })
            });

            let mut peak_pgid_rss_mb: u64 = 0;
            let mut peak_host_used_ram_mb: u64 = baseline_host.used_ram_mb();
            let mut peak_load1: f64 = baseline_host.load1;
            let mut peak_cpu_psi_pct: f64 = baseline_host.cpu_psi_pct;

            let mut sample_once = || {
                if let Some(pid) = pgid {
                    let mut sampled_from_cgroup = false;
                    if use_cgroup_scope {
                        let resolved = {
                            let mut cg_guard = cgroup_scope_dir.lock().expect("cgroup mutex");
                            if cg_guard.is_none()
                                && let Some(unit) = scope_unit.as_deref()
                            {
                                *cg_guard = resolve_pid_cgroup_scope_dir(pid, unit);
                            }
                            cg_guard.clone()
                        };
                        if let Some(ref scope_dir) = resolved
                            && let Some((cur_mb, peak_opt)) = sample_cgroup_memory_mb(scope_dir)
                        {
                            live_rss_mb.store(cur_mb, Ordering::Relaxed);
                            peak_pgid_rss_mb =
                                peak_pgid_rss_mb.max(cur_mb).max(peak_opt.unwrap_or(0));
                            sampled_from_cgroup = true;
                        }
                    }
                    if !sampled_from_cgroup {
                        let rss = sample_pgid_rss_mb(pid);
                        live_rss_mb.store(rss, Ordering::Relaxed);
                        peak_pgid_rss_mb = peak_pgid_rss_mb.max(rss);
                    }
                }
                let snap = host_probe(&slot_dir, slots_run_in_daemon_cgroup);
                peak_host_used_ram_mb = peak_host_used_ram_mb.max(snap.used_ram_mb());
                peak_load1 = peak_load1.max(snap.load1);
                peak_cpu_psi_pct = peak_cpu_psi_pct.max(snap.cpu_psi_pct);
            };
            sample_once();

            enum Outcome {
                Exited(std::io::Result<std::process::ExitStatus>),
                TimedOut,
                Cancelled,
            }

            let timeout_sleep = tokio::time::sleep(timeout_dur);
            tokio::pin!(timeout_sleep);
            let mut sample_tick = tokio::time::interval(Duration::from_secs(1));
            sample_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            let wait_outcome = loop {
                tokio::select! {
                    status = child.wait() => break Outcome::Exited(status),
                    _ = &mut timeout_sleep => break Outcome::TimedOut,
                    _ = &mut cancel_rx => break Outcome::Cancelled,
                    _ = sample_tick.tick() => {
                        sample_once();
                    }
                }
            };
            sample_once();
            let build_metrics = |lp: &str, code: Option<i32>| SlotRunMetrics {
                warmth: effective_warmth,
                duration_secs: started_instant.elapsed().as_secs(),
                peak_pgid_rss_mb,
                baseline_host_used_ram_mb: baseline_host.used_ram_mb(),
                peak_host_used_ram_mb,
                peak_load1,
                peak_cpu_psi_pct,
                allocated_cores,
                log_path: Some(lp.to_owned()),
                junit_path: crate::open_untrusted_junit(&junit_path)
                    .is_some()
                    .then(|| junit_path_str.clone()),
                exit_code: code,
            };

            let kill_scope_if_any = || {
                let dir = cgroup_scope_dir.lock().ok().and_then(|g| g.clone());
                kill_slot_scope(dir, scope_unit.as_deref(), "systemctl")
            };

            let pump_drain_timeout = Duration::from_millis(1500);
            match wait_outcome {
                Outcome::Cancelled => {
                    if let Some(pid) = pgid {
                        #[cfg(unix)]
                        signal_process_group(pid, libc::SIGTERM);
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        #[cfg(unix)]
                        signal_process_group(pid, libc::SIGKILL);
                    }
                    kill_scope_if_any().await;
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    crate::drain_pump_bounded(out_pump, pump_drain_timeout).await;
                    crate::drain_pump_bounded(err_pump, pump_drain_timeout).await;
                }
                Outcome::TimedOut => {
                    if let Some(pid) = pgid {
                        #[cfg(unix)]
                        signal_process_group(pid, libc::SIGTERM);
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        #[cfg(unix)]
                        signal_process_group(pid, libc::SIGKILL);
                    }
                    kill_scope_if_any().await;
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    crate::drain_pump_bounded(out_pump, pump_drain_timeout).await;
                    crate::drain_pump_bounded(err_pump, pump_drain_timeout).await;

                    let footer = format!(
                        "\n[locktender] slot {} timed out after {:?}\n",
                        spec.slot, timeout_dur
                    );
                    let tail = sink
                        .lock()
                        .map(|mut g| g.finish_tail(Some(&footer)))
                        .unwrap_or_else(|_| footer);

                    let mut guard = slots_ref.lock().expect("slots mutex");
                    if matches!(
                        guard.get(&spec.slot),
                        Some(SlotEntry::Running { run_id: cur_run, .. }) if *cur_run == run_id
                    ) {
                        guard.insert(
                            spec.slot,
                            SlotEntry::Finished {
                                batch_id: spec.batch_id,
                                passed: false,
                                log_tail: tail,
                                metrics: Some(build_metrics(&log_path_str, None)),
                            },
                        );
                    }
                }
                Outcome::Exited(res) => {
                    let exit_code = res.as_ref().ok().and_then(std::process::ExitStatus::code);
                    let passed = res.as_ref().is_ok_and(std::process::ExitStatus::success);
                    // Reap any lingering background daemons (`server & tests`) left inside the slot's
                    // process group / cgroup scope so they neither leak RAM nor hold stdout/stderr open!
                    if let Some(pid) = pgid {
                        #[cfg(unix)]
                        signal_process_group(pid, libc::SIGTERM);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        #[cfg(unix)]
                        signal_process_group(pid, libc::SIGKILL);
                    }
                    kill_scope_if_any().await;
                    crate::drain_pump_bounded(out_pump, pump_drain_timeout).await;
                    crate::drain_pump_bounded(err_pump, pump_drain_timeout).await;
                    let tail = sink
                        .lock()
                        .map(|mut g| g.finish_tail(None))
                        .unwrap_or_default();

                    let mut guard = slots_ref.lock().expect("slots mutex");
                    if matches!(
                        guard.get(&spec.slot),
                        Some(SlotEntry::Running { run_id: cur_run, .. }) if *cur_run == run_id
                    ) {
                        guard.insert(
                            spec.slot,
                            SlotEntry::Finished {
                                batch_id: spec.batch_id,
                                passed,
                                log_tail: tail,
                                metrics: Some(build_metrics(&log_path_str, exit_code)),
                            },
                        );
                    }
                }
            }
        });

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

#[cfg(test)]
mod tests {
    use super::*;
    use locktender_core::CommitSha;
    use tempfile::TempDir;

    fn init_repo(tmp: &TempDir) -> (GitEngine, CommitSha) {
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();

        let run = |dir: &std::path::Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "test")
                .env("GIT_AUTHOR_EMAIL", "test@localhost")
                .env("GIT_COMMITTER_NAME", "test")
                .env("GIT_COMMITTER_EMAIL", "test@localhost")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        run(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        run(&work, &["init", "-b", "main"]);
        run(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        std::fs::write(work.join("hello.txt"), "world\n").unwrap();
        run(&work, &["add", "."]);
        run(&work, &["commit", "-m", "init"]);
        let sha = CommitSha(run(&work, &["rev-parse", "HEAD"]));
        run(&work, &["push", "origin", "main"]);

        let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
        engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        engine.fetch_origin().unwrap();
        (engine, sha)
    }

    async fn run_to_end(runner: &LocalSlotRunner, spec: SlotRunSpec) -> (bool, String) {
        let slot = spec.slot;
        runner.start_slot(spec).await.unwrap();
        loop {
            match runner.poll_slot(slot).await.unwrap() {
                SlotPollOutcome::Finished {
                    passed, log_tail, ..
                } => return (passed, log_tail),
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    }

    #[tokio::test]
    async fn trusted_run_never_sees_artifacts_planted_by_untrusted_run_in_same_slot() {
        let tmp = TempDir::new().unwrap();
        let (git, sha) = init_repo(&tmp);
        let slots_dir = git.slots_dir().to_path_buf();
        let runner = LocalSlotRunner::new(
            git,
            LocalSlotRunnerConfig {
                logs_dir: tmp.path().join("logs"),
                full_cmd: "true".into(),
                fast_cmd: "true".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: vec!["target".into()],
                enforce_cgroup: false,
            },
        );
        let spec = |batch_id: BatchId, trusted: bool, cmd: &str| SlotRunSpec {
            slot: 0,
            batch_id,
            base_sha: sha.clone(),
            commit_sha: sha.clone(),
            profile: RunProfile::Full,
            scope: None,
            cmd_override: Some(cmd.into()),
            attempt: 0,
            warmth: SlotWarmth::Warm,
            allocated_cores: None,
            allocated_ram_mb: None,
            quarantined_tests: vec![],
            trusted,
        };

        let trusted_build = "test \"$LOCKTENDER_TRUSTED\" = 1 && mkdir -p target && echo ok > target/trusted.rlib && echo ok > \"$LOCKTENDER_CACHE_DIR/trusted.bin\"";
        let (ok, log) = run_to_end(&runner, spec(1, true, trusted_build)).await;
        assert!(ok, "{log}");

        // Fork CI: separate cache path, wrappers forced off, trusted artifacts invisible; it
        // plants a build-script payload in its target dir, its cache dir, and the tree root.
        let fork_build = "set -e; test \"$LOCKTENDER_TRUSTED\" = 0; test \"$LOCKTENDER_CACHE_NAMESPACE\" = untrusted; \
            case \"$LOCKTENDER_CACHE_DIR\" in */untrusted/cache) ;; *) exit 3 ;; esac; \
            test \"${RUSTC_WRAPPER-unset}\" = ''; test ! -e target/trusted.rlib; test ! -e \"$LOCKTENDER_CACHE_DIR/trusted.bin\"; \
            mkdir -p target && echo pwn > target/build-script-payload && echo pwn > \"$LOCKTENDER_CACHE_DIR/payload\" && echo pwn > planted.o";
        let (ok, log) = run_to_end(&runner, spec(2, false, fork_build)).await;
        assert!(ok, "{log}");
        let untrusted_cache = slots_dir.join(".locktender-cache-ns/slot-0/untrusted/cache/payload");
        assert!(
            untrusted_cache.exists(),
            "untrusted run must get the separate cache path"
        );

        let trusted_check = "set -e; test ! -e target/build-script-payload; test ! -e planted.o; \
            test ! -e \"$LOCKTENDER_CACHE_DIR/payload\"; test -f target/trusted.rlib; test -f \"$LOCKTENDER_CACHE_DIR/trusted.bin\"; \
            echo TRUSTED_CLEAN";
        let (ok, log) = run_to_end(&runner, spec(3, true, trusted_check)).await;
        assert!(
            ok && log.contains("TRUSTED_CLEAN"),
            "trusted run saw untrusted artifacts: {log}"
        );
    }

    fn local_cfg(tmp: &TempDir) -> LocalSlotRunnerConfig {
        LocalSlotRunnerConfig {
            logs_dir: tmp.path().join("logs"),
            full_cmd: "true".into(),
            fast_cmd: "true".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: vec![],
            enforce_cgroup: false,
        }
    }

    fn cmd_spec(
        sha: &CommitSha,
        batch_id: BatchId,
        attempt: u32,
        trusted: bool,
        cmd: &str,
    ) -> SlotRunSpec {
        SlotRunSpec {
            slot: 0,
            batch_id,
            base_sha: sha.clone(),
            commit_sha: sha.clone(),
            profile: RunProfile::Full,
            scope: None,
            cmd_override: Some(cmd.into()),
            attempt,
            warmth: SlotWarmth::Warm,
            allocated_cores: Some(2),
            allocated_ram_mb: Some(1024),
            quarantined_tests: vec![],
            trusted,
        }
    }

    async fn run_for_metrics(
        runner: &LocalSlotRunner,
        spec: SlotRunSpec,
    ) -> (bool, String, SlotRunMetrics) {
        let slot = spec.slot;
        runner.start_slot(spec).await.unwrap();
        loop {
            match runner.poll_slot(slot).await.unwrap() {
                SlotPollOutcome::Finished {
                    passed,
                    log_tail,
                    metrics,
                    ..
                } => return (passed, log_tail, metrics.unwrap()),
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    }

    #[tokio::test]
    async fn untrusted_local_run_inherits_no_secret_daemon_env() {
        let tmp = TempDir::new().unwrap();
        let (git, sha) = init_repo(&tmp);
        // SAFETY: test-unique variable names; no other code reads them.
        unsafe {
            std::env::set_var("LOCKTENDER_R5_LOCAL_TEST_AWS_SECRET_ACCESS_KEY", "s3cret");
            std::env::set_var("LOCKTENDER_R5_LOCAL_TEST_WEBHOOK_SECRET", "s3cret");
        }
        let runner = LocalSlotRunner::new(git, local_cfg(&tmp));

        let trusted = "test \"$LOCKTENDER_R5_LOCAL_TEST_AWS_SECRET_ACCESS_KEY\" = s3cret";
        let (ok, log) = run_to_end(&runner, cmd_spec(&sha, 1, 0, true, trusted)).await;
        assert!(ok, "trusted runs keep the daemon env: {log}");

        let fork = "test -z \"${LOCKTENDER_R5_LOCAL_TEST_AWS_SECRET_ACCESS_KEY+x}\" && \
            test -z \"${LOCKTENDER_R5_LOCAL_TEST_WEBHOOK_SECRET+x}\" && test -n \"$PATH\" && \
            test \"$LOCKTENDER_TRUSTED\" = 0 && test \"$LOCKTENDER_SLOT_ID\" = 0 && echo FORK_ENV_CLEAN";
        let (ok, log) = run_to_end(&runner, cmd_spec(&sha, 2, 0, false, fork)).await;
        assert!(
            ok && log.contains("FORK_ENV_CLEAN"),
            "untrusted run saw a daemon secret: {log}"
        );
    }

    #[tokio::test]
    async fn local_run_without_own_scope_records_daemon_cgroup_psi_and_start_baseline() {
        fn probe(_: &Path, slots_run_in_daemon_cgroup: bool) -> HostSnapshot {
            HostSnapshot {
                total_cores: 8,
                total_ram_mb: 16_384,
                avail_ram_mb: 9_000,
                load1: 0.5,
                // Host-wide PSI inflated by throttled sibling slices vs. Locktender's own cgroup.
                cpu_psi_pct: if slots_run_in_daemon_cgroup {
                    7.0
                } else {
                    93.0
                },
                mem_psi_pct: 0.0,
                free_disk_gb: 100.0,
                ram_is_estimated: false,
                cpu_psi_is_cgroup_scoped: slots_run_in_daemon_cgroup,
            }
        }
        let tmp = TempDir::new().unwrap();
        let (git, sha) = init_repo(&tmp);
        let runner = LocalSlotRunner::new(git, local_cfg(&tmp)).with_host_probe(probe);

        runner
            .start_slot(cmd_spec(&sha, 1, 0, true, "sleep 0.3"))
            .await
            .unwrap();
        assert_eq!(runner.slot_start_avail_ram_mb(0), Some(9_000));
        let (ok, log, m) = loop {
            match runner.poll_slot(0).await.unwrap() {
                SlotPollOutcome::Finished {
                    passed,
                    log_tail,
                    metrics,
                    ..
                } => break (passed, log_tail, metrics.unwrap()),
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        };
        assert!(ok, "{log}");
        assert_eq!(
            m.peak_cpu_psi_pct, 7.0,
            "resource sample must use the admission CPU signal"
        );
        assert_eq!(runner.slot_start_avail_ram_mb(0), None);
    }

    #[tokio::test]
    async fn local_run_symlinks_never_redirect_daemon_log_writes_or_junit_reads() {
        let tmp = TempDir::new().unwrap();
        let (git, sha) = init_repo(&tmp);
        let logs_dir = tmp.path().join("logs");
        let victim = tmp.path().join("victim.txt");
        std::fs::write(&victim, "ORIGINAL\n").unwrap();
        let runner = LocalSlotRunner::new(git, local_cfg(&tmp));

        let plant = format!(
            "ln -s '{}' \"$(dirname \"$LOCKTENDER_JUNIT_PATH\")/batch-5-slot-0-try-1.log\" && \
             ln -s /dev/zero \"$LOCKTENDER_JUNIT_PATH\"",
            victim.display()
        );
        let (ok, log, m) = run_for_metrics(&runner, cmd_spec(&sha, 5, 0, false, &plant)).await;
        assert!(ok, "{log}");
        assert_eq!(
            m.junit_path, None,
            "a JUnit symlink to /dev/zero must not reach the daemon"
        );

        let (ok, log, m) =
            run_for_metrics(&runner, cmd_spec(&sha, 5, 1, false, "echo SECOND_ATTEMPT")).await;
        assert!(ok, "{log}");
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "ORIGINAL\n");
        assert_eq!(
            m.log_path.as_deref().map(std::path::Path::new),
            Some(logs_dir.join("batch-5-slot-0-try-1.log").as_path())
        );
        assert!(
            std::fs::read_to_string(logs_dir.join("batch-5-slot-0-try-1.log"))
                .unwrap()
                .contains("SECOND_ATTEMPT")
        );
    }

    #[tokio::test]
    async fn unresolved_scope_dir_falls_back_to_systemctl_kill_by_unit() {
        let tmp = TempDir::new().unwrap();
        let args_log = tmp.path().join("systemctl.args");
        let fake = tmp.path().join("fake-systemctl.sh");
        std::fs::write(
            &fake,
            format!("#!/bin/sh\necho \"$*\" > '{}'\n", args_log.display()),
        )
        .unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        kill_slot_scope(
            None,
            Some("locktender-slot-0-b1-t0-42.scope"),
            fake.to_str().unwrap(),
        )
        .await;
        assert_eq!(
            std::fs::read_to_string(&args_log).unwrap().trim(),
            "--user kill --signal=SIGKILL -- locktender-slot-0-b1-t0-42.scope"
        );
    }

    #[test]
    fn ring_sink_caps_memory_under_large_streams_and_preserves_tail() {
        let mut sink = LiveLogSink::new(None, 512);
        for i in 0..10_000 {
            sink.push_bytes(format!("noisy compiler line {i}\n").as_bytes());
        }
        assert!(sink.ring.len() <= 512);
        let tail = sink.finish_tail(None);
        assert!(tail.contains("noisy compiler line 9999"));
    }

    #[tokio::test]
    async fn runs_slot_with_env_and_kills_entire_process_group_on_cancel() {
        let tmp = TempDir::new().unwrap();
        let (git, sha) = init_repo(&tmp);
        let pid_marker = tmp.path().join("grandchild.pid");

        let runner = LocalSlotRunner::new(
            git,
            LocalSlotRunnerConfig {
                logs_dir: tmp.path().join("logs"),
                full_cmd: format!("sleep 30 & echo $! > {}; wait", pid_marker.display()),
                fast_cmd: "test \"$LOCKTENDER_SLOT_ID\" = \"2\" && test \"$LOCKTENDER_SLOT_WARMTH\" = \"cold\" && test \"$LOCKTENDER_SLOT_CORES\" = \"4\" && test \"$LOCKTENDER_BASE_SHA\" = \"$LOCKTENDER_COMMIT_SHA\" && test -f hello.txt && echo FAST_OK"
                    .into(),
                timeout: Duration::from_secs(10),
                preserve_caches: vec!["target".into()],
                enforce_cgroup: false,
            },
        );

        runner
            .start_slot(SlotRunSpec {
                slot: 2,
                batch_id: 10,
                base_sha: sha.clone(),
                commit_sha: sha.clone(),
                profile: RunProfile::Fast,
                scope: None,
                cmd_override: None,
                attempt: 0,
                warmth: SlotWarmth::Cold,
                allocated_cores: Some(4),
                allocated_ram_mb: Some(2048),
                quarantined_tests: vec!["flaky_mod::flaky_case".into()],
                trusted: true,
            })
            .await
            .unwrap();

        let finished = loop {
            match runner.poll_slot(2).await.unwrap() {
                SlotPollOutcome::Finished {
                    batch_id,
                    passed,
                    log_tail,
                    metrics,
                } => break (batch_id, passed, log_tail, metrics),
                _ => tokio::time::sleep(Duration::from_millis(25)).await,
            }
        };
        assert_eq!(finished.0, 10);
        assert!(finished.1);
        assert!(finished.2.contains("FAST_OK"));
        assert_eq!(finished.3.unwrap().warmth, SlotWarmth::Cold);

        runner
            .start_slot(SlotRunSpec {
                slot: 0,
                batch_id: 11,
                base_sha: sha.clone(),
                commit_sha: sha.clone(),
                profile: RunProfile::Full,
                scope: None,
                cmd_override: None,
                attempt: 0,
                warmth: SlotWarmth::Cold,
                allocated_cores: Some(6),
                allocated_ram_mb: Some(8192),
                quarantined_tests: vec![],
                trusted: true,
            })
            .await
            .unwrap();

        for _ in 0..80 {
            if pid_marker.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let grandchild_pid: i32 = std::fs::read_to_string(&pid_marker)
            .unwrap()
            .trim()
            .parse()
            .unwrap();

        runner.cancel_slot(0).await.unwrap();
        assert_eq!(runner.poll_slot(0).await.unwrap(), SlotPollOutcome::Idle);

        for _ in 0..30 {
            let alive = unsafe { libc::kill(grandchild_pid, 0) == 0 };
            if !alive {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let still_alive = unsafe { libc::kill(grandchild_pid, 0) == 0 };
        assert!(
            !still_alive,
            "grandchild process must be terminated with -pgid"
        );

        // Regression test for Defect #5 (`server & tests` holding stdout open after leader exits):
        // Spawn a command whose leader exits 0 while a background child inherits stdout and sleeps 30s!
        let bg_marker = tmp.path().join("bg_daemon.pid");
        runner
            .start_slot(SlotRunSpec {
                slot: 1,
                batch_id: 12,
                base_sha: sha.clone(),
                commit_sha: sha,
                profile: RunProfile::Fast,
                scope: None,
                cmd_override: Some(format!(
                    "(sleep 30 & echo $! > {}) && echo PIPE_HELD_OK && exit 0",
                    bg_marker.display()
                )),
                attempt: 0,
                warmth: SlotWarmth::Warm,
                allocated_cores: Some(2),
                allocated_ram_mb: Some(1024),
                quarantined_tests: vec![],
                trusted: true,
            })
            .await
            .unwrap();

        let wait_start = Instant::now();
        let bg_done = loop {
            assert!(
                wait_start.elapsed() < Duration::from_secs(3),
                "LocalSlotRunner hung waiting on background child holding stdout pipe!"
            );
            match runner.poll_slot(1).await.unwrap() {
                SlotPollOutcome::Finished {
                    batch_id,
                    passed,
                    log_tail,
                    ..
                } => break (batch_id, passed, log_tail),
                _ => tokio::time::sleep(Duration::from_millis(25)).await,
            }
        };
        assert_eq!(bg_done.0, 12);
        assert!(bg_done.1);
        assert!(bg_done.2.contains("PIPE_HELD_OK"));
        let bg_pid: i32 = std::fs::read_to_string(&bg_marker)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let bg_alive = unsafe { libc::kill(bg_pid, 0) == 0 };
        assert!(
            !bg_alive,
            "lingering background daemon must be killed immediately when leader exits"
        );
    }
}
