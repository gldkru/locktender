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

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth};
use locktender_git::{CacheNamespace, GitEngine};
use tokio::process::Command;
use tokio::sync::oneshot;

use crate::external_ci::ExternalCiBackend;
use crate::local_runner::{LiveLogSink, LocalSlotRunner, RING_CAPACITY_BYTES, pump_stream_to_sink};
use crate::{AdapterError, CiBackend, SlotPollOutcome, SlotRunMetrics, SlotRunSpec};
use locktender_resources::host_probe::sample_host_snapshot;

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
}

fn sanitize_docker_token(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect::<String>()
        .trim_matches('_')
        .to_owned()
}

/// Parses the active memory portion of `docker stats --no-stream --format "{{.MemUsage}}"`
/// (e.g. `"1.5GiB / 8GiB"`, `"420.5MiB / 4GiB"`, `"850MB / 4GB"`, `"512KiB / 1GiB"`) into MiB.
pub fn parse_docker_mem_usage_mb(raw: &str) -> Option<u64> {
    let used_part = raw.split('/').next()?.trim();
    if used_part.is_empty() {
        return None;
    }
    let split_idx = used_part
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(used_part.len());
    let num: f64 = used_part[..split_idx].trim().parse().ok()?;
    let unit = used_part[split_idx..].trim().to_ascii_lowercase();
    let mb = match unit.as_str() {
        "gib" | "gb" | "g" => num * 1024.0,
        "mib" | "mb" | "m" | "" => num,
        "kib" | "kb" | "k" => num / 1024.0,
        "b" => num / (1024.0 * 1024.0),
        "tib" | "tb" | "t" => num * 1024.0 * 1024.0,
        _ => return None,
    };
    Some(mb.max(0.0).round() as u64)
}

#[cfg(unix)]
fn current_uid_gid_spec() -> Option<String> {
    // SAFETY: `geteuid` and `getegid` are thread-safe POSIX syscalls with no memory arguments.
    unsafe {
        let uid = libc::geteuid();
        let gid = libc::getegid();
        Some(format!("{uid}:{gid}"))
    }
}

#[cfg(not(unix))]
fn current_uid_gid_spec() -> Option<String> {
    None
}

async fn force_remove_container(docker_bin: &str, container_name: &str) {
    let _ = Command::new(docker_bin)
        .args(["rm", "-f", container_name])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await;
}

/// Removes any orphan containers left behind by a prior crashed/restarted daemon for `(namespace, slot)`
/// using Docker labels (`locktender.namespace` + `locktender.slot`) so unique `run_id` container names
/// never strand containers across daemon restarts.
async fn remove_slot_containers_by_label(docker_bin: &str, namespace: &str, slot: SlotId) {
    let out = Command::new(docker_bin)
        .args([
            "ps",
            "-aq",
            "--filter",
            &format!("label=locktender.namespace={namespace}"),
            "--filter",
            &format!("label=locktender.slot={slot}"),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()
        .await;
    if let Ok(o) = out
        && o.status.success()
    {
        for line in String::from_utf8_lossy(&o.stdout).lines() {
            let id = line.trim();
            if !id.is_empty() {
                force_remove_container(docker_bin, id).await;
            }
        }
    }
}

/// Creates the per-run directory bind-mounted into the container: fresh (a stale one from a
/// previous daemon life is removed first) and private to the daemon user.
fn create_private_run_dir(dir: &Path) -> std::io::Result<()> {
    let _ = std::fs::remove_dir_all(dir);
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)
}

/// Copies the container-written JUnit report into the daemon-owned `dst` (outside every mount).
fn ingest_container_junit(src: &Path, dst: &Path) -> bool {
    let Some(xml) = crate::read_untrusted_junit(src) else {
        return false;
    };
    crate::create_log_file_nofollow(dst)
        .and_then(|mut f| std::io::Write::write_all(&mut f, &xml))
        .is_ok()
}

async fn query_container_rss_mb(
    docker_bin: &str,
    container_name: &str,
    timeout: Duration,
) -> Option<u64> {
    let mut cmd = Command::new(docker_bin);
    cmd.args([
        "stats",
        "--no-stream",
        "--format",
        "{{.MemUsage}}",
        container_name,
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    let out = tokio::time::timeout(timeout, cmd.output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    parse_docker_mem_usage_mb(String::from_utf8_lossy(&out.stdout).trim())
}

impl CiBackend for DockerSlotRunner {
    async fn start_slot(&self, spec: SlotRunSpec) -> Result<(), AdapterError> {
        let _ = self.cancel_slot(spec.slot).await;

        let git = self.git.clone();
        let preserve = self.cfg.preserve_caches.clone();
        let sha = spec.commit_sha.clone();
        let slot_id = spec.slot;
        let namespace = CacheNamespace::from_trusted(spec.trusted);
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

        std::fs::create_dir_all(&self.cfg.logs_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir logs_dir failed: {e}")))?;

        // Reap any orphan containers from a previous crashed daemon via Docker labels before launching!
        remove_slot_containers_by_label(&self.cfg.docker_bin, &self.cfg.namespace, spec.slot).await;
        let my_run_id = DOCKER_RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        let container_name = self.container_name(spec.slot, my_run_id);
        force_remove_container(&self.cfg.docker_bin, &container_name).await;

        let cmd_str = spec
            .cmd_override
            .clone()
            .unwrap_or_else(|| match spec.profile {
                RunProfile::Full => self.cfg.full_cmd.clone(),
                RunProfile::Fast => self.cfg.fast_cmd.clone(),
            });
        let profile_label = match spec.profile {
            RunProfile::Full => "full",
            RunProfile::Fast => "fast",
        };
        let scope_label = spec.scope.as_deref().unwrap_or("global");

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
        let host_junit_str = host_junit_path.to_string_lossy().into_owned();
        let container_junit_path = format!("/locktender-logs/{junit_filename}");

        let started_instant = Instant::now();
        let baseline_host = sample_host_snapshot(&slot_dir);
        let allocated_cores = spec.allocated_cores.unwrap_or(baseline_host.total_cores);

        let mut cmd = Command::new(&self.cfg.docker_bin);
        cmd.args(["run", "--rm", "--init", "--name", &container_name])
            .args([
                "--label",
                &format!("locktender.slot={}", spec.slot),
                "--label",
                &format!("locktender.namespace={}", self.cfg.namespace),
            ]);

        if self.cfg.map_host_user
            && let Some(ug) = current_uid_gid_spec()
        {
            cmd.args(["--user", &ug]);
        }
        if let Some(cores) = spec.allocated_cores {
            cmd.arg(format!("--cpus={}", cores.max(1)));
        }
        if let Some(ram_mb) = spec.allocated_ram_mb {
            cmd.arg(format!("--memory={}m", ram_mb.max(256)));
        }
        if let Some(ref shm) = self.cfg.shm_size
            && !shm.trim().is_empty()
        {
            cmd.arg(format!("--shm-size={}", shm.trim()));
        }
        if let Some(ref net) = self.cfg.network
            && !net.trim().is_empty()
        {
            cmd.args(["--network", net.trim()]);
        }

        // Bind-mount prepared slot worktree & the per-run JUnit dir, plus optional warm named volume.
        cmd.arg("-v")
            .arg(format!("{}:{}", slot_dir.display(), self.cfg.workdir))
            .arg("-v")
            .arg(format!("{}:/locktender-logs", run_dir.display()))
            .args(["-w", &self.cfg.workdir]);

        if let Some(ref cache_dir) = self.cfg.cache_mount
            && !cache_dir.trim().is_empty()
        {
            let vol = self.cache_volume_name(spec.slot, namespace);
            cmd.arg("-v").arg(format!("{vol}:{}", cache_dir.trim()));
            cmd.arg("-e")
                .arg(format!("LOCKTENDER_CACHE_DIR={}", cache_dir.trim()));
        }

        for extra in &self.cfg.extra_args {
            cmd.arg(extra);
        }
        for var_name in &self.cfg.env_passthrough {
            if !spec.trusted && !crate::is_untrusted_safe_env(var_name) {
                continue;
            }
            if let Ok(val) = std::env::var(var_name) {
                // Pass `-e VAR_NAME` (without `=VALUE` in CLI argv) and inject the secret via
                // the `docker` client's process environment so secrets never leak in host `ps`.
                cmd.arg("-e").arg(var_name).env(var_name, val);
            }
        }

        cmd.arg("-e")
            .arg(format!("LOCKTENDER_SLOT_ID={}", spec.slot))
            .arg("-e")
            .arg(format!("LOCKTENDER_BATCH_ID={}", spec.batch_id))
            .arg("-e")
            .arg(format!("LOCKTENDER_PROFILE={profile_label}"))
            .arg("-e")
            .arg(format!("LOCKTENDER_SCOPE={scope_label}"))
            .arg("-e")
            .arg(format!("LOCKTENDER_BASE_SHA={}", spec.base_sha.as_str()))
            .arg("-e")
            .arg(format!(
                "LOCKTENDER_COMMIT_SHA={}",
                spec.commit_sha.as_str()
            ))
            .arg("-e")
            .arg(format!("LOCKTENDER_ATTEMPT={}", spec.attempt))
            .arg("-e")
            .arg(format!(
                "LOCKTENDER_SLOT_WARMTH={}",
                effective_warmth.as_str()
            ))
            .arg("-e")
            .arg(format!("LOCKTENDER_JUNIT_PATH={container_junit_path}"))
            .arg("-e")
            .arg(format!(
                "LOCKTENDER_DOCKER_PROJECT=locktender_slot_{}",
                spec.slot
            ))
            .arg("-e")
            .arg("LOCKTENDER_CGROUP_ENFORCED=1")
            .arg("-e")
            .arg(format!("LOCKTENDER_TRUSTED={}", u8::from(spec.trusted)))
            .arg("-e")
            .arg(format!("LOCKTENDER_CACHE_NAMESPACE={}", namespace.as_str()))
            .arg("-e")
            .arg(format!(
                "LOCKTENDER_QUARANTINED_TESTS={}",
                spec.quarantined_tests.join("\n")
            ));

        if let Some(cores) = spec.allocated_cores {
            cmd.arg("-e").arg(format!("LOCKTENDER_SLOT_CORES={cores}"));
        }
        if let Some(ram_mb) = spec.allocated_ram_mb {
            cmd.arg("-e")
                .arg(format!("LOCKTENDER_SLOT_RAM_MB={ram_mb}"));
        }
        if !spec.trusted {
            // Also overrides wrapper `ENV`s baked into the image.
            for (k, v) in crate::UNTRUSTED_CACHE_ENV_OVERRIDES {
                cmd.arg("-e").arg(format!("{k}={v}"));
            }
        }

        cmd.arg(&self.cfg.image)
            .args(["/bin/sh", "-c", &cmd_str])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        #[cfg(unix)]
        cmd.process_group(0);
        cmd.kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|e| {
            let _ = std::fs::remove_dir_all(&run_dir);
            AdapterError::Runner(format!(
                "failed to spawn `{}` container `{}`: {e}",
                self.cfg.docker_bin, self.cfg.image
            ))
        })?;

        let live_rss_mb = Arc::new(AtomicU64::new(0));
        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();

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

        let slots_ref = Arc::clone(&self.slots);
        let timeout_dur = self.cfg.timeout;
        let stats_timeout = self.stats_timeout;
        let docker_bin = self.cfg.docker_bin.clone();
        let warm_marker_after = self.volume_warm_marker(spec.slot, namespace);

        let handle = tokio::spawn(async move {
            let out_pump = child.stdout.take().map(|out| {
                let s = Arc::clone(&sink);
                tokio::spawn(async move { pump_stream_to_sink(out, s).await })
            });
            let err_pump = child.stderr.take().map(|err| {
                let s = Arc::clone(&sink);
                tokio::spawn(async move { pump_stream_to_sink(err, s).await })
            });

            let mut peak_container_rss_mb: u64 = 0;
            let mut peak_host_used_ram_mb: u64 = baseline_host.used_ram_mb();
            let mut peak_load1: f64 = baseline_host.load1;
            let mut peak_cpu_psi_pct: f64 = baseline_host.cpu_psi_pct;

            enum Outcome {
                Exited(std::io::Result<std::process::ExitStatus>),
                TimedOut,
                Cancelled,
            }

            let timeout_sleep = tokio::time::sleep(timeout_dur);
            tokio::pin!(timeout_sleep);
            let mut sample_tick = tokio::time::interval(Duration::from_secs(2));
            sample_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            let wait_outcome = loop {
                tokio::select! {
                    status = child.wait() => break Outcome::Exited(status),
                    _ = &mut timeout_sleep => break Outcome::TimedOut,
                    _ = &mut cancel_rx => break Outcome::Cancelled,
                    _ = sample_tick.tick() => {
                        if let Some(rss) =
                            query_container_rss_mb(&docker_bin, &container_name, stats_timeout).await
                        {
                            live_rss_mb.store(rss, Ordering::Relaxed);
                            peak_container_rss_mb = peak_container_rss_mb.max(rss);
                        }
                        let snap = sample_host_snapshot(&slot_dir);
                        peak_host_used_ram_mb = peak_host_used_ram_mb.max(snap.used_ram_mb());
                        peak_load1 = peak_load1.max(snap.load1);
                        peak_cpu_psi_pct = peak_cpu_psi_pct.max(snap.cpu_psi_pct);
                    }
                }
            };

            let snap = sample_host_snapshot(&slot_dir);
            peak_host_used_ram_mb = peak_host_used_ram_mb.max(snap.used_ram_mb());
            peak_load1 = peak_load1.max(snap.load1);
            peak_cpu_psi_pct = peak_cpu_psi_pct.max(snap.cpu_psi_pct);

            // Only called once the container is gone (`--rm` exit or `docker rm -f`).
            let build_metrics = |lp: &str, code: Option<i32>| SlotRunMetrics {
                warmth: effective_warmth,
                duration_secs: started_instant.elapsed().as_secs(),
                peak_pgid_rss_mb: peak_container_rss_mb,
                baseline_host_used_ram_mb: baseline_host.used_ram_mb(),
                peak_host_used_ram_mb,
                peak_load1,
                peak_cpu_psi_pct,
                allocated_cores,
                log_path: Some(lp.to_owned()),
                junit_path: ingest_container_junit(&run_junit_path, &host_junit_path)
                    .then(|| host_junit_str.clone()),
                exit_code: code,
            };

            let pump_drain_timeout = Duration::from_millis(1500);
            match wait_outcome {
                Outcome::Cancelled => {
                    force_remove_container(&docker_bin, &container_name).await;
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    crate::drain_pump_bounded(out_pump, pump_drain_timeout).await;
                    crate::drain_pump_bounded(err_pump, pump_drain_timeout).await;
                }
                Outcome::TimedOut => {
                    force_remove_container(&docker_bin, &container_name).await;
                    let _ = child.kill().await;
                    let _ = child.wait().await;
                    crate::drain_pump_bounded(out_pump, pump_drain_timeout).await;
                    crate::drain_pump_bounded(err_pump, pump_drain_timeout).await;
                    let footer = format!(
                        "\n[locktender] docker slot {} (`{}`) timed out after {:?}\n",
                        spec.slot, container_name, timeout_dur
                    );
                    let tail = sink
                        .lock()
                        .map(|mut g| g.finish_tail(Some(&footer)))
                        .unwrap_or(footer);
                    let metrics = build_metrics(&log_path_str, None);
                    let mut guard = slots_ref.lock().expect("docker slots mutex");
                    if matches!(
                        guard.get(&spec.slot),
                        Some(DockerSlotEntry::Running { run_id, batch_id, .. })
                            if *run_id == my_run_id && *batch_id == spec.batch_id
                    ) {
                        guard.insert(
                            spec.slot,
                            DockerSlotEntry::Finished {
                                batch_id: spec.batch_id,
                                passed: false,
                                log_tail: tail,
                                metrics: Some(metrics),
                            },
                        );
                    }
                }
                Outcome::Exited(res) => {
                    let exit_code = res.as_ref().ok().and_then(std::process::ExitStatus::code);
                    let passed = res.as_ref().is_ok_and(std::process::ExitStatus::success);
                    if passed && has_cache_volume && spec.profile == RunProfile::Full {
                        let _ = std::fs::write(&warm_marker_after, b"warm\n");
                    }
                    crate::drain_pump_bounded(out_pump, pump_drain_timeout).await;
                    crate::drain_pump_bounded(err_pump, pump_drain_timeout).await;
                    let tail = sink
                        .lock()
                        .map(|mut g| g.finish_tail(None))
                        .unwrap_or_default();
                    let metrics = build_metrics(&log_path_str, exit_code);
                    let mut guard = slots_ref.lock().expect("docker slots mutex");
                    if matches!(
                        guard.get(&spec.slot),
                        Some(DockerSlotEntry::Running { run_id, batch_id, .. })
                            if *run_id == my_run_id && *batch_id == spec.batch_id
                    ) {
                        guard.insert(
                            spec.slot,
                            DockerSlotEntry::Finished {
                                batch_id: spec.batch_id,
                                passed,
                                log_tail: tail,
                                metrics: Some(metrics),
                            },
                        );
                    }
                }
            }
            let _ = std::fs::remove_dir_all(&run_dir);
        });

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

#[cfg(test)]
mod tests {
    use super::*;
    use locktender_core::CommitSha;
    use tempfile::TempDir;

    #[test]
    fn parses_docker_stats_mem_usage_units_accurately() {
        assert_eq!(parse_docker_mem_usage_mb("1.5GiB / 8GiB"), Some(1536));
        assert_eq!(parse_docker_mem_usage_mb("420.2MiB / 4GiB"), Some(420));
        assert_eq!(parse_docker_mem_usage_mb("2048KiB / 1GiB"), Some(2));
        assert_eq!(parse_docker_mem_usage_mb(""), None);
    }

    fn init_repo(tmp: &TempDir) -> (GitEngine, CommitSha) {
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();

        let run_git = |dir: &std::path::Path, args: &[&str]| {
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

        run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        std::fs::write(work.join("main.go"), "package main\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "init"]);
        let sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "main"]);

        let git = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
        git.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        git.fetch_origin().unwrap();
        (git, sha)
    }

    struct FakeDocker {
        bin: PathBuf,
        run_log: PathBuf,
        rm_log: PathBuf,
    }

    /// Fake `docker` CLI: logs `run`/`rm` argv, answers `stats` with `stats_body`, and executes
    /// `run` commands on the host with the `/workspace` and `/locktender-logs` mounts mapped back.
    fn write_fake_docker(tmp: &TempDir, stats_body: &str) -> FakeDocker {
        let rm_log = tmp.path().join("docker_rm.log");
        let run_log = tmp.path().join("docker_run.log");
        let fake_docker = tmp.path().join("fake-docker.sh");
        std::fs::write(
            &fake_docker,
            format!(
                "#!/bin/sh\nset -eu\n\
                 SUB=\"$1\"; shift\n\
                 if [ \"$SUB\" = \"ps\" ]; then\n\
                   if printf '%s' \"$*\" | grep -q 'locktender.slot=0'; then\n\
                     echo \"locktender_my_go_repo_slot_0_orphan_prev_daemon\"\n\
                   fi\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$SUB\" = \"rm\" ]; then\n\
                   echo \"rm $*\" >> \"{}\"\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$SUB\" = \"stats\" ]; then\n\
                   {stats_body}\n\
                   exit 0\n\
                 fi\n\
                 if [ \"$SUB\" = \"run\" ]; then\n\
                   echo \"run $*\" >> \"{}\"\n\
                   WORK_HOST=\"\"\n\
                   LOGS_HOST=\"\"\n\
                   while [ $# -gt 0 ]; do\n\
                     case \"$1\" in\n\
                       -v)\n\
                         SPEC=\"$2\"; shift 2;\n\
                         SRC=$(printf '%s' \"$SPEC\" | cut -d: -f1)\n\
                         DST=$(printf '%s' \"$SPEC\" | cut -d: -f2)\n\
                         if [ \"$DST\" = \"/workspace\" ]; then WORK_HOST=\"$SRC\"; fi\n\
                         if [ \"$DST\" = \"/locktender-logs\" ]; then LOGS_HOST=\"$SRC\"; fi\n\
                         ;;\n\
                       -e)\n\
                         export \"$2\"; shift 2 ;;\n\
                       --name|--label|--user|-w|--network)\n\
                         shift 2 ;;\n\
                       --*)\n\
                         shift ;;\n\
                       *)\n\
                         break ;;\n\
                     esac\n\
                   done\n\
                   shift # image name\n\
                   if [ -n \"${{LOCKTENDER_JUNIT_PATH:-}}\" ] && [ -n \"$LOGS_HOST\" ]; then\n\
                     BASE_J=$(basename \"$LOCKTENDER_JUNIT_PATH\")\n\
                     export LOCKTENDER_JUNIT_PATH=\"$LOGS_HOST/$BASE_J\"\n\
                   fi\n\
                   cd \"$WORK_HOST\"\n\
                   exec \"$@\"\n\
                 fi\n",
                rm_log.display(),
                run_log.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&fake_docker).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&fake_docker, perms).unwrap();
        }
        FakeDocker {
            bin: fake_docker,
            run_log,
            rm_log,
        }
    }

    fn runner_cfg(fake: &FakeDocker, logs_dir: PathBuf, full_cmd: &str) -> DockerSlotRunnerConfig {
        DockerSlotRunnerConfig {
            namespace: "my-go-repo".into(),
            docker_bin: fake.bin.to_string_lossy().into_owned(),
            image: "golang:1.23".into(),
            workdir: "/workspace".into(),
            cache_mount: Some("/cache".into()),
            shm_size: Some("2g".into()),
            network: None,
            map_host_user: true,
            extra_args: vec![],
            env_passthrough: vec![],
            logs_dir,
            full_cmd: full_cmd.into(),
            fast_cmd: "sleep 30".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: vec![],
        }
    }

    fn full_spec(
        sha: &CommitSha,
        batch_id: BatchId,
        attempt: u32,
        trusted: bool,
        cmd: Option<&str>,
    ) -> SlotRunSpec {
        SlotRunSpec {
            slot: 0,
            batch_id,
            base_sha: sha.clone(),
            commit_sha: sha.clone(),
            profile: RunProfile::Full,
            scope: None,
            cmd_override: cmd.map(str::to_owned),
            attempt,
            warmth: SlotWarmth::Warm,
            allocated_cores: Some(2),
            allocated_ram_mb: Some(1024),
            quarantined_tests: vec![],
            trusted,
        }
    }

    async fn run_to_end(
        runner: &DockerSlotRunner,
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
    async fn untrusted_container_cannot_redirect_daemon_writes_via_planted_symlinks() {
        let tmp = TempDir::new().unwrap();
        let (git, sha) = init_repo(&tmp);
        let fake = write_fake_docker(&tmp, "echo \"1.5GiB / 4GiB\"");
        let logs_dir = tmp.path().join("logs");
        let victim = tmp.path().join("authorized_keys");
        std::fs::write(&victim, "ORIGINAL\n").unwrap();
        let runner = DockerSlotRunner::new(git, runner_cfg(&fake, logs_dir.clone(), "true"));

        // Fork CI plants symlinks wherever its JUnit dir is writable: the daemon's next-attempt
        // log name -> host file, and its own JUnit report -> `/dev/zero`.
        let plant = format!(
            "D=$(dirname \"$LOCKTENDER_JUNIT_PATH\"); ln -s '{v}' \"$D/batch-7-slot-0-try-1.log\"; \
             ln -s '{v}' \"$D/batch-7-slot-0-try-1.junit.xml\"; ln -s /dev/zero \"$LOCKTENDER_JUNIT_PATH\"; echo PLANTED",
            v = victim.display()
        );
        let (ok, log, m) = run_to_end(&runner, full_spec(&sha, 7, 0, false, Some(&plant))).await;
        assert!(ok && log.contains("PLANTED"), "{log}");
        assert_eq!(
            m.junit_path, None,
            "a symlinked JUnit report must never be handed to the daemon"
        );

        let (ok, log, _) = run_to_end(
            &runner,
            full_spec(&sha, 7, 1, false, Some("echo SECOND_ATTEMPT")),
        )
        .await;
        assert!(ok, "{log}");
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "ORIGINAL\n");
        let next_log = logs_dir.join("batch-7-slot-0-try-1.log");
        assert!(
            !std::fs::symlink_metadata(&next_log)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(
            std::fs::read_to_string(&next_log)
                .unwrap()
                .contains("SECOND_ATTEMPT")
        );
        let leftovers: Vec<_> = std::fs::read_dir(&logs_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().starts_with("run-"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "per-run JUnit dirs must be removed after the run"
        );
    }

    #[tokio::test]
    async fn untrusted_container_gets_no_secret_env_passthrough() {
        let tmp = TempDir::new().unwrap();
        let (git, sha) = init_repo(&tmp);
        let fake = write_fake_docker(&tmp, "echo \"1.5GiB / 4GiB\"");
        // SAFETY: test-unique variable names; no other code reads them.
        unsafe {
            std::env::set_var("LOCKTENDER_R5_DOCKER_TEST_NPM_TOKEN", "s3cret");
            std::env::set_var("LC_PF_R5_DOCKER_TEST", "C");
        }
        let mut cfg = runner_cfg(&fake, tmp.path().join("logs"), "true");
        cfg.env_passthrough = vec![
            "LOCKTENDER_R5_DOCKER_TEST_NPM_TOKEN".into(),
            "LC_PF_R5_DOCKER_TEST".into(),
        ];
        let runner = DockerSlotRunner::new(git, cfg);

        assert!(
            run_to_end(&runner, full_spec(&sha, 1, 0, true, None))
                .await
                .0
        );
        assert!(
            run_to_end(&runner, full_spec(&sha, 2, 0, false, None))
                .await
                .0
        );
        let runs: Vec<String> = std::fs::read_to_string(&fake.run_log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(runs.len(), 2);
        assert!(
            runs[0].contains("-e LOCKTENDER_R5_DOCKER_TEST_NPM_TOKEN "),
            "{}",
            runs[0]
        );
        assert!(
            !runs[1].contains("LOCKTENDER_R5_DOCKER_TEST_NPM_TOKEN"),
            "{}",
            runs[1]
        );
        assert!(runs[1].contains("-e LC_PF_R5_DOCKER_TEST "), "{}", runs[1]);
    }

    #[tokio::test]
    async fn hung_docker_stats_cannot_stall_slot_timeout() {
        let tmp = TempDir::new().unwrap();
        let (git, sha) = init_repo(&tmp);
        let fake = write_fake_docker(&tmp, "exec sleep 30");
        let mut cfg = runner_cfg(&fake, tmp.path().join("logs"), "exec sleep 30");
        cfg.timeout = Duration::from_millis(300);
        let mut runner = DockerSlotRunner::new(git, cfg);
        runner.stats_timeout = Duration::from_millis(200);

        let started = Instant::now();
        let (passed, log, _) = tokio::time::timeout(
            Duration::from_secs(8),
            run_to_end(&runner, full_spec(&sha, 1, 0, true, None)),
        )
        .await
        .expect("a wedged `docker stats` must not block the slot timeout");
        assert!(!passed);
        assert!(log.contains("timed out"), "{log}");
        assert!(started.elapsed() < Duration::from_secs(8));
    }

    #[tokio::test]
    async fn docker_slot_runner_mounts_volumes_tracks_warmth_stats_junit_and_removes_on_cancel() {
        let tmp = TempDir::new().unwrap();
        let (git, sha) = init_repo(&tmp);
        let fake = write_fake_docker(&tmp, "echo \"1.5GiB / 4GiB\"");
        let (run_log, rm_log) = (fake.run_log.clone(), fake.rm_log.clone());
        let runner = DockerSlotRunner::new(
            git,
            runner_cfg(
                &fake,
                tmp.path().join("logs"),
                "test -f main.go && test \"$LOCKTENDER_CACHE_DIR\" = \"/cache\" && printf '<testsuite><testcase classname=\"go\" name=\"TestMain\"/></testsuite>' > \"$LOCKTENDER_JUNIT_PATH\" && echo DOCKER_OK",
            ),
        );

        // 1. First Full run: Cold -> emits JUnit XML directly through `/locktender-logs` mount and marks Docker volume warm!
        let spec1 = SlotRunSpec {
            slot: 0,
            batch_id: 1,
            base_sha: sha.clone(),
            commit_sha: sha.clone(),
            profile: RunProfile::Full,
            scope: Some("go_api".into()),
            cmd_override: None,
            attempt: 0,
            warmth: SlotWarmth::Cold,
            allocated_cores: Some(4),
            allocated_ram_mb: Some(4096),
            quarantined_tests: vec![],
            trusted: true,
        };
        runner.start_slot(spec1.clone()).await.unwrap();
        let m1 = loop {
            match runner.poll_slot(0).await.unwrap() {
                SlotPollOutcome::Finished {
                    passed,
                    log_tail,
                    metrics,
                    ..
                } => {
                    assert!(passed, "docker run failed: {log_tail}");
                    assert!(log_tail.contains("DOCKER_OK"));
                    break metrics.unwrap();
                }
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        };
        assert_eq!(m1.warmth, SlotWarmth::Cold);
        assert!(
            m1.junit_path
                .as_deref()
                .is_some_and(|p| std::path::Path::new(p).exists())
        );

        // 2. Second Full run: per-slot Docker cache volume is now Warm!
        let mut spec2 = spec1;
        spec2.batch_id = 2;
        runner.start_slot(spec2.clone()).await.unwrap();
        let m2 = loop {
            match runner.poll_slot(0).await.unwrap() {
                SlotPollOutcome::Finished {
                    passed, metrics, ..
                } => {
                    assert!(passed);
                    break metrics.unwrap();
                }
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        };
        assert_eq!(m2.warmth, SlotWarmth::Warm);

        // 2b. Untrusted (fork) Full run on the same slot: its own volume + warm marker, wrappers off.
        let mut spec_fork = spec2.clone();
        spec_fork.batch_id = 20;
        spec_fork.trusted = false;
        runner.start_slot(spec_fork).await.unwrap();
        let m_fork = loop {
            match runner.poll_slot(0).await.unwrap() {
                SlotPollOutcome::Finished {
                    passed, metrics, ..
                } => {
                    assert!(passed);
                    break metrics.unwrap();
                }
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        };
        assert_eq!(
            m_fork.warmth,
            SlotWarmth::Cold,
            "untrusted runs never reuse the trusted volume"
        );
        let runs: Vec<String> = std::fs::read_to_string(&run_log)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        assert_eq!(runs.len(), 3);
        assert!(
            runs[..2]
                .iter()
                .all(|r| r.contains("locktender_cache_my_go_repo_trusted_slot_0:/cache"))
        );
        assert!(
            runs[..2].iter().all(|r| !r.contains("untrusted")),
            "{runs:?}"
        );
        assert!(
            runs[2].contains("locktender_cache_my_go_repo_untrusted_slot_0:/cache"),
            "{}",
            runs[2]
        );
        assert!(!runs[2].contains("_trusted_slot_0"), "{}", runs[2]);
        assert!(runs[2].contains("-e RUSTC_WRAPPER= "), "{}", runs[2]);
        assert!(runs[2].contains("LOCKTENDER_TRUSTED=0"), "{}", runs[2]);

        // 3. Cancel active container on slot 1 -> must explicitly execute `docker rm -f locktender_my_go_repo_slot_1`!
        runner
            .start_slot(SlotRunSpec {
                slot: 1,
                batch_id: 3,
                base_sha: sha.clone(),
                commit_sha: sha,
                profile: RunProfile::Fast,
                scope: None,
                cmd_override: None,
                attempt: 0,
                warmth: SlotWarmth::Warm,
                allocated_cores: Some(2),
                allocated_ram_mb: Some(1024),
                quarantined_tests: vec![],
                trusted: true,
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        runner.cancel_slot(1).await.unwrap();
        let rm_entries = std::fs::read_to_string(&rm_log).unwrap();
        assert!(rm_entries.contains("rm -f locktender_my_go_repo_slot_1"));
        assert!(
            rm_entries.contains("rm -f locktender_my_go_repo_slot_0_orphan_prev_daemon"),
            "label-based orphan cleanup must reap containers left by a previous daemon crash"
        );
    }
}
