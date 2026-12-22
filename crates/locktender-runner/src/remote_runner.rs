//! Multi-host distributed warm-slot execution backend (`ClusterSlotRunner`, `RFC 0006` Section 4).
//!
//! Combines `LocalSlotRunner` with zero or more remote SSH warm-slot workers (`[[runner.remote_slots]]`).
//! Assembled batch commits are pushed directly from coordinator `bare.git` to `<worker>/bare.git`
//! (`refs/locktender/slot-<id>`) without polluting GitHub/GitLab with temporary branches, and remote
//! process groups / transient systemd scopes are explicitly terminated on cancellation or timeout.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth};
use locktender_git::{CacheNamespace, GitEngine};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::oneshot;

use crate::local_runner::{LiveLogSink, LocalSlotRunner, RING_CAPACITY_BYTES, pump_stream_to_sink};
use crate::{AdapterError, CiBackend, SlotPollOutcome, SlotRunMetrics, SlotRunSpec};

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

fn shell_single_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\"'\"'"))
}

/// `env … git -c …` prefix applying the same hardening as the coordinator's local host git
/// ([`locktender_git::HOST_GIT_ENV`], [`locktender_git::HOST_GIT_CONFIG`]) to every git command the worker script
/// runs against its `bare.git` and slot worktrees.
fn host_git_shell() -> String {
    let mut s = String::from("env");
    for (k, v) in locktender_git::HOST_GIT_ENV {
        s.push(' ');
        s.push_str(&shell_single_quote(&format!("{k}={v}")));
    }
    s.push_str(" git");
    for kv in locktender_git::HOST_GIT_CONFIG {
        s.push_str(" -c ");
        s.push_str(&shell_single_quote(kv));
    }
    s
}

/// Upper bound for one short control script (`init`, cleanup, JUnit fetch) on a worker: a hung
/// `ssh` must never stall the slot's task.
const REMOTE_SHELL_TIMEOUT: Duration = Duration::from_secs(60);

/// Largest JUnit XML pulled back from a worker; anything larger is dropped, never buffered.
const MAX_REMOTE_JUNIT_BYTES: u64 = 16 * 1024 * 1024;

async fn run_remote_shell(ssh_host: &str, script: &str) -> Result<String, AdapterError> {
    run_remote_shell_bounded(ssh_host, script, REMOTE_SHELL_TIMEOUT).await
}

/// Runs `script` on `ssh_host`, killing the transport if it has not finished within `timeout`.
async fn run_remote_shell_bounded(
    ssh_host: &str,
    script: &str,
    timeout: Duration,
) -> Result<String, AdapterError> {
    tokio::time::timeout(timeout, run_remote_shell_unbounded(ssh_host, script))
        .await
        .map_err(|_| {
            AdapterError::Runner(format!(
                "remote command on `{ssh_host}` timed out after {timeout:?}"
            ))
        })?
}

async fn run_remote_shell_unbounded(ssh_host: &str, script: &str) -> Result<String, AdapterError> {
    let mut cmd = if ssh_host == "local" {
        let mut c = Command::new("/bin/sh");
        c.arg("-s");
        c
    } else {
        let mut c = Command::new("ssh");
        c.args([
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            ssh_host,
            "/bin/sh -s",
        ]);
        c
    };
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd.spawn().map_err(|e| {
        AdapterError::Runner(format!("remote shell spawn failed ({ssh_host}): {e}"))
    })?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(script.as_bytes())
            .await
            .map_err(|e| AdapterError::Runner(format!("remote stdin write failed: {e}")))?;
    }
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| AdapterError::Runner(format!("remote shell wait failed: {e}")))?;
    if !out.status.success() {
        return Err(AdapterError::Runner(format!(
            "remote command on `{ssh_host}` exited {:?}: {}",
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

async fn stop_remote_slot_processes(node: &RemoteSlotNodeConfig, unit_name: &str, pgid_file: &str) {
    let root_q = shell_single_quote(&node.remote_root.to_string_lossy());
    let unit_q = shell_single_quote(&format!("{unit_name}.scope"));
    let pgid_q = shell_single_quote(pgid_file);
    let cleanup_script = format!(
        "set +e\n\
         mkdir -p {root_q} 2>/dev/null\n\
         if command -v systemctl >/dev/null 2>&1; then systemctl --user stop {unit_q} >/dev/null 2>&1; fi\n\
         if [ -f {pgid_q} ]; then\n\
           PG=$(cat {pgid_q} 2>/dev/null | tr -d '[:space:]')\n\
           if [ -n \"$PG\" ] && [ \"$PG\" -gt 1 ] 2>/dev/null; then\n\
             kill -TERM -\"$PG\" >/dev/null 2>&1 || kill -TERM \"$PG\" >/dev/null 2>&1\n\
             sleep 0.15\n\
             kill -KILL -\"$PG\" >/dev/null 2>&1 || kill -KILL \"$PG\" >/dev/null 2>&1\n\
           fi\n\
           rm -f {pgid_q}\n\
         fi\n"
    );
    let _ = run_remote_shell(&node.ssh_host, &cleanup_script).await;
}

impl<L: CiBackend> ClusterSlotRunner<L> {
    async fn start_remote_slot(
        &self,
        node: RemoteSlotNodeConfig,
        spec: SlotRunSpec,
    ) -> Result<(), AdapterError> {
        let _ = self.cancel_slot(spec.slot).await;

        let remote_root_str = node.remote_root.to_string_lossy().into_owned();
        let remote_bare = format!("{remote_root_str}/bare.git");
        let remote_bare_q = shell_single_quote(&remote_bare);
        let remote_slots_q = shell_single_quote(&format!("{remote_root_str}/slots"));

        // 1. Ensure remote `bare.git` exists before pushing delta objects.
        let init_script = format!(
            "set -eu\n\
             mkdir -p {remote_slots_q}\n\
             if [ ! -f {remote_bare_q}/HEAD ]; then {host_git} init --bare --quiet {remote_bare_q}; fi\n",
            host_git = host_git_shell(),
        );
        run_remote_shell(&node.ssh_host, &init_script).await?;

        // 2. Push `commit_sha` and `base_sha` directly from coordinator `bare.git` -> remote `bare.git`.
        let coord_bare = self.coordinator_git.bare_dir().to_path_buf();
        let push_target = if node.ssh_host == "local" {
            remote_bare.clone()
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
        .map_err(|e| AdapterError::Runner(format!("push join failed: {e}")))??;

        // 3. Build remote worktree checkout + cache-preserving execution script.
        std::fs::create_dir_all(&self.shared.logs_dir)
            .map_err(|e| AdapterError::Runner(format!("mkdir logs_dir failed: {e}")))?;

        let cmd_str = spec
            .cmd_override
            .clone()
            .unwrap_or_else(|| match spec.profile {
                RunProfile::Full => self.shared.full_cmd.clone(),
                RunProfile::Fast => self.shared.fast_cmd.clone(),
            });
        let scope_q = shell_single_quote(spec.scope.as_deref().unwrap_or("global"));
        let profile_label = match spec.profile {
            RunProfile::Full => "full",
            RunProfile::Fast => "fast",
        };
        let run_id = REMOTE_RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        let slot_dir = format!("{remote_root_str}/slots/slot-{}", spec.slot);
        let slot_dir_q = shell_single_quote(&slot_dir);
        let pgid_file = format!("{remote_root_str}/slot-{}-r{run_id}.pgid", spec.slot);
        let pgid_file_q = shell_single_quote(&pgid_file);
        let remote_junit = format!(
            "{remote_root_str}/batch-{}-slot-{}-try-{}.junit.xml",
            spec.batch_id, spec.slot, spec.attempt
        );
        let remote_junit_q = shell_single_quote(&remote_junit);

        let primary_cache = self
            .shared
            .preserve_caches
            .first()
            .cloned()
            .unwrap_or_default();
        let primary_cache_check = if primary_cache.is_empty() {
            format!("[ -e {slot_dir_q}/.git ]")
        } else {
            let pc_q = shell_single_quote(&format!("{slot_dir}/{primary_cache}"));
            format!(
                "[ -e {slot_dir_q}/.git ] && [ -d {pc_q} ] && [ -n \"$(ls -A {pc_q} 2>/dev/null)\" ]"
            )
        };

        let clean_excludes = self
            .shared
            .preserve_caches
            .iter()
            .map(|c| format!("-e {}", shell_single_quote(c)))
            .collect::<Vec<_>>()
            .join(" ");
        let caches_q = self
            .shared
            .preserve_caches
            .iter()
            .map(|c| shell_single_quote(c))
            .collect::<Vec<_>>()
            .join(" ");
        // Same layout as `GitEngine::prepare_slot_worktree_for_ci` (see `locktender_git::CACHE_NS_DIR`).
        let namespace = CacheNamespace::from_trusted(spec.trusted);
        let ns_root_q = shell_single_quote(&format!(
            "{remote_root_str}/slots/{}/slot-{}",
            locktender_git::CACHE_NS_DIR,
            spec.slot
        ));
        let untrusted_env = if spec.trusted {
            String::new()
        } else {
            let overrides = crate::UNTRUSTED_CACHE_ENV_OVERRIDES
                .iter()
                .map(|(k, v)| format!("export {k}={}\n", shell_single_quote(v)))
                .collect::<String>();
            format!(
                "for v in $(env | sed -n 's/^\\(SCCACHE_[A-Za-z0-9_]*\\)=.*/\\1/p'); do unset \"$v\"; done\n\
                 unset CARGO_TARGET_DIR CARGO_BUILD_TARGET_DIR CARGO_BUILD_RUSTC_WRAPPER CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER\n\
                 {overrides}"
            )
        };

        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos());
        let unit_name = format!(
            "locktender-rslot-{}-b{}-t{}-r{run_id}-{}",
            spec.slot, spec.batch_id, spec.attempt, nonce
        );

        let cores_val = spec.allocated_cores.unwrap_or(4);
        let ram_val = spec.allocated_ram_mb.unwrap_or(4096);
        let q_tests_q = shell_single_quote(&spec.quarantined_tests.join("\n"));
        let user_cmd_q = shell_single_quote(&cmd_str);
        let sha_q = shell_single_quote(spec.commit_sha.as_str());
        let base_q = shell_single_quote(spec.base_sha.as_str());

        let cgroup_prefix = if node.enforce_cgroup {
            let quota_pct = cores_val.max(1).saturating_mul(100);
            let max_mb = ram_val.max(256);
            let high_mb = ((max_mb as f64) * 0.90).round() as u64;
            format!(
                "if command -v systemd-run >/dev/null 2>&1 && systemd-run --user --quiet --scope --collect -- /bin/true >/dev/null 2>&1; then \
                   export LOCKTENDER_CGROUP_ENFORCED=1; \
                   systemd-run --user --quiet --scope --collect --unit={} -p CPUQuota={quota_pct}% -p MemoryHigh={}M -p MemoryMax={max_mb}M -- /bin/sh -c {user_cmd_q}; \
                   exit $?; \
                 fi; ",
                shell_single_quote(&unit_name),
                high_mb.max(192),
            )
        } else {
            String::new()
        };

        // Trust namespaces: when the namespace occupying the worktree (`$NS/mode`, outside it)
        // differs from `WANT`, then BEFORE anything of the new tree is checked out its caches are
        // parked under `$NS/<occupant>/tree` (discarded if unknown) and `git clean -ffdx` runs with
        // no excludes; after the checkout `WANT`'s parked caches move back in. Caches whose parent
        // resolves outside the worktree (planted/tracked symlinks) are never moved, and their
        // parent dirs are created without following symlinks (`mkparents`).
        let exec_script = format!(
            "set -eu\n\
             NS={ns_root_q}\n\
             WANT={want}\n\
             mkdir -p \"$NS/$WANT/cache\"\n\
             CUR=$(cat \"$NS/mode\" 2>/dev/null || true)\n\
             case \"$CUR\" in trusted|untrusted) ;; *) CUR=unknown ;; esac\n\
             if [ \"$CUR\" != \"$WANT\" ]; then rm -f \"$NS/mode\"; fi\n\
             if {primary_cache_check}; then WARMTH=warm; else WARMTH=cold; fi\n\
             inside() {{ P=$(cd \"$(dirname \"$1\")\" 2>/dev/null && pwd -P) || return 1; case \"$P/\" in \"$SLOT_REAL\"/*) return 0 ;; esac; return 1; }}\n\
             mkparents() {{ M=\"$SLOT_REAL\"; R=$(dirname \"$1\"); [ \"$R\" = . ] && return 0; OIFS=$IFS; IFS=/; set -f; for part in $R; do [ -n \"$part\" ] || continue; M=\"$M/$part\"; if [ -L \"$M\" ] || {{ [ -e \"$M\" ] && [ ! -d \"$M\" ]; }}; then IFS=$OIFS; set +f; return 1; fi; [ -d \"$M\" ] || mkdir \"$M\" || {{ IFS=$OIFS; set +f; return 1; }}; done; IFS=$OIFS; set +f; return 0; }}\n\
             ADMIN=\"\"\n\
             if [ -d {slot_dir_q} ] && [ ! -L {slot_dir_q} ]; then\n\
               SLOT_REAL=$(cd {slot_dir_q} && pwd -P)\n\
               for d in {remote_bare_q}/worktrees/*; do\n\
                 if [ -f \"$d/gitdir\" ] && [ \"$(cat \"$d/gitdir\")\" = \"$SLOT_REAL/.git\" ]; then ADMIN=$(cd \"$d\" && pwd -P); fi\n\
               done\n\
             fi\n\
             hg() {{ {host_git} \"$@\"; }}\n\
             g() {{ hg --git-dir=\"$ADMIN\" --work-tree={slot_dir_q} \"$@\"; }}\n\
             if [ -z \"$ADMIN\" ]; then\n\
               rm -rf {slot_dir_q}\n\
               hg --git-dir={remote_bare_q} worktree prune >/dev/null 2>&1 || true\n\
               hg --git-dir={remote_bare_q} worktree add --quiet --detach --force {slot_dir_q} {sha_q}\n\
             else\n\
               rm -rf {slot_dir_q}/.git\n\
               ( set -C; printf 'gitdir: %s\\n' \"$ADMIN\" > {slot_dir_q}/.git )\n\
               cd {slot_dir_q}\n\
               if [ \"$CUR\" != \"$WANT\" ]; then\n\
                 if [ \"$CUR\" != unknown ]; then\n\
                   for c in {caches_q}; do\n\
                     if inside \"$SLOT_REAL/$c\" && [ -e \"$SLOT_REAL/$c\" ] && [ ! -L \"$SLOT_REAL/$c\" ]; then\n\
                       rm -rf \"$NS/$CUR/tree/$c\"; mkdir -p \"$(dirname \"$NS/$CUR/tree/$c\")\"; mv \"$SLOT_REAL/$c\" \"$NS/$CUR/tree/$c\"\n\
                     fi\n\
                   done\n\
                 fi\n\
                 g clean -ffdx -q\n\
               fi\n\
               HEAD_NOW=$(g rev-parse HEAD 2>/dev/null || true)\n\
               if [ \"$HEAD_NOW\" != {sha_q} ]; then\n\
                 g checkout --quiet --detach --force {sha_q}\n\
               else\n\
                 g checkout --quiet -- . || true\n\
               fi\n\
               if [ \"$CUR\" = \"$WANT\" ]; then\n\
                 g clean -ffdx -q {clean_excludes}\n\
               else\n\
                 g clean -ffdx -q\n\
               fi\n\
             fi\n\
             SLOT_REAL=$(cd {slot_dir_q} && pwd -P)\n\
             if [ \"$CUR\" != \"$WANT\" ]; then\n\
               for c in {caches_q}; do\n\
                 if [ -e \"$NS/$WANT/tree/$c\" ] || [ -L \"$NS/$WANT/tree/$c\" ]; then\n\
                   if mkparents \"$c\" && inside \"$SLOT_REAL/$c\" && [ ! -e \"$SLOT_REAL/$c\" ] && [ ! -L \"$SLOT_REAL/$c\" ]; then mv \"$NS/$WANT/tree/$c\" \"$SLOT_REAL/$c\"; fi\n\
                 fi\n\
               done\n\
               if {primary_cache_check}; then WARMTH=warm; else WARMTH=cold; fi\n\
             fi\n\
             rm -f \"$NS/mode\"\n\
             ( set -C; printf '%s' \"$WANT\" > \"$NS/mode\" )\n\
             echo \"[locktender:remote-warmth] $WARMTH\"\n\
             rm -f {remote_junit_q}\n\
             cd {slot_dir_q}\n\
             {untrusted_env}\
             export LOCKTENDER_TRUSTED={trusted_flag}\n\
             export LOCKTENDER_CACHE_NAMESPACE=$WANT\n\
             export LOCKTENDER_CACHE_DIR=\"$NS/$WANT/cache\"\n\
             export LOCKTENDER_SLOT_ID={slot}\n\
             export LOCKTENDER_BATCH_ID={batch}\n\
             export LOCKTENDER_PROFILE={profile_label}\n\
             export LOCKTENDER_SCOPE={scope_q}\n\
             export LOCKTENDER_BASE_SHA={base_q}\n\
             export LOCKTENDER_COMMIT_SHA={sha_q}\n\
             export LOCKTENDER_ATTEMPT={attempt}\n\
             export LOCKTENDER_SLOT_WARMTH=\"$WARMTH\"\n\
             export LOCKTENDER_SLOT_CORES={cores_val}\n\
             export LOCKTENDER_SLOT_RAM_MB={ram_val}\n\
             export LOCKTENDER_JUNIT_PATH={remote_junit_q}\n\
             export LOCKTENDER_DOCKER_PROJECT=locktender_slot_{slot}\n\
             export LOCKTENDER_CGROUP_ENFORCED=0\n\
             export LOCKTENDER_QUARANTINED_TESTS={q_tests_q}\n\
             LOCKTENDER_PGID_FILE={pgid_file_q}\n\
             echo $$ > \"$LOCKTENDER_PGID_FILE\"\n\
             trap 'rm -f \"$LOCKTENDER_PGID_FILE\"' EXIT\n\
             set +e\n\
             {cgroup_prefix}/bin/sh -c {user_cmd_q}\n\
             exit $?\n",
            host_git = host_git_shell(),
            slot = spec.slot,
            batch = spec.batch_id,
            attempt = spec.attempt,
            want = namespace.as_str(),
            trusted_flag = u8::from(spec.trusted),
        );

        let mut transport = if node.ssh_host == "local" {
            let mut c = Command::new("/bin/sh");
            c.arg("-s");
            c
        } else {
            let mut c = Command::new("ssh");
            c.args([
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=10",
                &node.ssh_host,
                "/bin/sh -s",
            ]);
            c
        };
        transport
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        transport.process_group(0);
        transport.kill_on_drop(true);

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

        let (cancel_tx, mut cancel_rx) = oneshot::channel::<()>();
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
        let log_path_str = log_path.to_string_lossy().into_owned();
        let sink = Arc::new(Mutex::new(LiveLogSink::new(log_file, RING_CAPACITY_BYTES)));
        let states_ref = Arc::clone(&self.remote_states);
        let timeout_dur = self.shared.timeout;

        let pgid_file_task = pgid_file.clone();
        let handle = tokio::spawn(async move {
            let out_pump = child.stdout.take().map(|out| {
                let s = Arc::clone(&sink);
                tokio::spawn(async move { pump_stream_to_sink(out, s).await })
            });
            let err_pump = child.stderr.take().map(|err| {
                let s = Arc::clone(&sink);
                tokio::spawn(async move { pump_stream_to_sink(err, s).await })
            });

            enum Outcome {
                Exited(std::io::Result<std::process::ExitStatus>),
                TimedOut,
                Cancelled,
            }

            let timeout_sleep = tokio::time::sleep(timeout_dur);
            tokio::pin!(timeout_sleep);
            let outcome = tokio::select! {
                st = child.wait() => Outcome::Exited(st),
                _ = &mut timeout_sleep => Outcome::TimedOut,
                _ = &mut cancel_rx => Outcome::Cancelled,
            };

            let pump_drain_timeout = Duration::from_millis(1500);
            match outcome {
                Outcome::Cancelled => {
                    let _ = child.kill().await;
                    stop_remote_slot_processes(&node, &unit_name, &pgid_file_task).await;
                    let _ = child.wait().await;
                    crate::drain_pump_bounded(out_pump, pump_drain_timeout).await;
                    crate::drain_pump_bounded(err_pump, pump_drain_timeout).await;
                }
                Outcome::TimedOut => {
                    let _ = child.kill().await;
                    stop_remote_slot_processes(&node, &unit_name, &pgid_file_task).await;
                    let _ = child.wait().await;
                    crate::drain_pump_bounded(out_pump, pump_drain_timeout).await;
                    crate::drain_pump_bounded(err_pump, pump_drain_timeout).await;
                    let footer = format!(
                        "\n[locktender] remote slot {} ({}) timed out after {:?}\n",
                        spec.slot, node.ssh_host, timeout_dur
                    );
                    let tail = sink
                        .lock()
                        .map(|mut g| g.finish_tail(Some(&footer)))
                        .unwrap_or(footer);
                    let mut guard = states_ref.lock().expect("remote_states mutex");
                    if matches!(
                        guard.get(&spec.slot),
                        Some(RemoteSlotEntry::Running { run_id: cur_run, .. }) if *cur_run == run_id
                    ) {
                        guard.insert(
                            spec.slot,
                            RemoteSlotEntry::Finished {
                                batch_id: spec.batch_id,
                                passed: false,
                                log_tail: tail,
                                metrics: Some(SlotRunMetrics {
                                    warmth: spec.warmth,
                                    duration_secs: started_instant.elapsed().as_secs(),
                                    peak_pgid_rss_mb: 0,
                                    baseline_host_used_ram_mb: 0,
                                    peak_host_used_ram_mb: 0,
                                    peak_load1: 0.0,
                                    peak_cpu_psi_pct: 0.0,
                                    allocated_cores: cores_val,
                                    log_path: Some(log_path_str),
                                    junit_path: None,
                                    exit_code: None,
                                }),
                            },
                        );
                    }
                }
                Outcome::Exited(res) => {
                    let exit_code = res.as_ref().ok().and_then(std::process::ExitStatus::code);
                    let passed = res.as_ref().is_ok_and(std::process::ExitStatus::success);
                    crate::drain_pump_bounded(out_pump, pump_drain_timeout).await;
                    crate::drain_pump_bounded(err_pump, pump_drain_timeout).await;
                    let tail = sink
                        .lock()
                        .map(|mut g| g.finish_tail(None))
                        .unwrap_or_default();

                    // Pull JUnit XML back if the remote test runner emitted one.
                    // Regular files only (never a symlink to `/dev/zero` or a host file), read at
                    // most one byte past the cap so an oversized report is detected, not buffered.
                    let fetch_junit_script = format!(
                        "if [ -f {remote_junit_q} ] && [ ! -L {remote_junit_q} ]; then head -c {} {remote_junit_q}; fi; rm -f {remote_junit_q}\n",
                        MAX_REMOTE_JUNIT_BYTES + 1
                    );
                    let fetched_junit = match run_remote_shell(&node.ssh_host, &fetch_junit_script)
                        .await
                    {
                        Ok(xml) if xml.len() as u64 > MAX_REMOTE_JUNIT_BYTES => {
                            eprintln!(
                                "[locktender] remote slot {} JUnit report exceeds {MAX_REMOTE_JUNIT_BYTES} bytes; ignored",
                                spec.slot
                            );
                            None
                        }
                        Ok(xml) if !xml.trim().is_empty() => {
                            let _ = std::fs::write(&local_junit_path, &xml);
                            Some(local_junit_path.to_string_lossy().into_owned())
                        }
                        _ => None,
                    };

                    let detected_warmth = std::fs::read_to_string(&log_path)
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
                        .unwrap_or(spec.warmth);

                    let mut guard = states_ref.lock().expect("remote_states mutex");
                    if matches!(
                        guard.get(&spec.slot),
                        Some(RemoteSlotEntry::Running { run_id: cur_run, .. }) if *cur_run == run_id
                    ) {
                        guard.insert(
                            spec.slot,
                            RemoteSlotEntry::Finished {
                                batch_id: spec.batch_id,
                                passed,
                                log_tail: tail,
                                metrics: Some(SlotRunMetrics {
                                    warmth: detected_warmth,
                                    duration_secs: started_instant.elapsed().as_secs(),
                                    peak_pgid_rss_mb: 0,
                                    baseline_host_used_ram_mb: 0,
                                    peak_host_used_ram_mb: 0,
                                    peak_load1: 0.0,
                                    peak_cpu_psi_pct: 0.0,
                                    allocated_cores: cores_val,
                                    log_path: Some(log_path_str),
                                    junit_path: fetched_junit,
                                    exit_code,
                                }),
                            },
                        );
                    }
                }
            }
        });

        {
            let mut guard = self.remote_states.lock().expect("remote_states mutex");
            if let Some(RemoteSlotEntry::Running {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local_runner::LocalSlotRunnerConfig;
    use locktender_core::{CandidatePr, CommitSha, MergeStrategy, Priority};
    use tempfile::TempDir;

    fn git_exec(dir: &std::path::Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .current_dir(dir)
            // Fixture repos must not pick up machine-wide config (CI images install git-lfs
            // system-wide, which turns the planted `filter=lfs` fixture into real LFS pushes).
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "dev")
            .env("GIT_AUTHOR_EMAIL", "dev@localhost")
            .env("GIT_COMMITTER_NAME", "dev")
            .env("GIT_COMMITTER_EMAIL", "dev@localhost")
            .args(args)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    /// Coordinator + `local` remote worker on slot 10 with `preserve_caches = [".venv"]`.
    struct RemoteHarness {
        tmp: TempDir,
        author: PathBuf,
        origin: PathBuf,
        coord_git: GitEngine,
        main_sha: CommitSha,
        cluster: ClusterSlotRunner,
    }

    impl RemoteHarness {
        fn new() -> Self {
            let tmp = TempDir::new().unwrap();
            let origin = tmp.path().join("origin.git");
            let author = tmp.path().join("author");
            std::fs::create_dir_all(&author).unwrap();
            git_exec(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
            git_exec(&author, &["init", "-b", "main"]);
            std::fs::write(author.join("app.py"), "x = 1\n").unwrap();
            git_exec(&author, &["add", "."]);
            git_exec(&author, &["commit", "-m", "init"]);
            let main_sha = CommitSha(git_exec(&author, &["rev-parse", "HEAD"]));
            git_exec(&author, &["push", origin.to_str().unwrap(), "main"]);

            let coord_git = GitEngine::new(
                tmp.path().join("coord/bare.git"),
                tmp.path().join("coord/slots"),
            );
            coord_git
                .ensure_bare_repo(origin.to_str().unwrap())
                .unwrap();
            coord_git.fetch_origin().unwrap();
            let logs_dir = tmp.path().join("coord/logs");
            let local = LocalSlotRunner::new(
                coord_git.clone(),
                LocalSlotRunnerConfig {
                    logs_dir: logs_dir.clone(),
                    full_cmd: "true".into(),
                    fast_cmd: "true".into(),
                    timeout: Duration::from_secs(10),
                    preserve_caches: vec![".venv".into()],
                    enforce_cgroup: false,
                },
            );
            let cluster = ClusterSlotRunner::new(
                coord_git.clone(),
                local,
                RemoteRunnerSharedConfig {
                    logs_dir,
                    full_cmd: "true".into(),
                    fast_cmd: "true".into(),
                    timeout: Duration::from_secs(10),
                    preserve_caches: vec![".venv".into()],
                },
                vec![RemoteSlotNodeConfig {
                    slot: 10,
                    ssh_host: "local".into(),
                    remote_root: tmp.path().join("worker"),
                    enforce_cgroup: false,
                }],
            );
            Self {
                tmp,
                author,
                origin,
                coord_git,
                main_sha,
                cluster,
            }
        }

        fn worker_root(&self) -> PathBuf {
            self.tmp.path().join("worker")
        }

        /// Commits `files` on a new `branch` off `main` and fetches it into the coordinator.
        fn branch_commit(&self, branch: &str, files: &[(&str, &str)]) -> CommitSha {
            git_exec(
                &self.author,
                &["checkout", "-qB", branch, self.main_sha.as_str()],
            );
            for (path, body) in files {
                let p = self.author.join(path);
                std::fs::create_dir_all(p.parent().unwrap()).unwrap();
                std::fs::write(p, body).unwrap();
            }
            git_exec(&self.author, &["add", "-f", "-A"]);
            git_exec(&self.author, &["commit", "-qm", branch]);
            git_exec(
                &self.author,
                &["push", "-q", self.origin.to_str().unwrap(), branch],
            );
            self.coord_git.fetch_origin().unwrap();
            CommitSha(git_exec(&self.author, &["rev-parse", "HEAD"]))
        }

        async fn run(
            &self,
            batch_id: BatchId,
            sha: &CommitSha,
            trusted: bool,
            cmd: &str,
        ) -> (bool, String) {
            let spec = SlotRunSpec {
                slot: 10,
                batch_id,
                base_sha: self.main_sha.clone(),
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
            self.cluster.start_slot(spec).await.unwrap();
            loop {
                match self.cluster.poll_slot(10).await.unwrap() {
                    SlotPollOutcome::Finished {
                        passed, log_tail, ..
                    } => return (passed, log_tail),
                    _ => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        }
    }

    #[tokio::test]
    async fn remote_trusted_run_never_sees_artifacts_planted_by_untrusted_run() {
        let h = RemoteHarness::new();
        let sha = h.main_sha.clone();
        let (ok, log) = h
            .run(1, &sha, true, "mkdir -p .venv && echo ok > .venv/trusted")
            .await;
        assert!(ok, "{log}");
        let (ok, log) = h
            .run(
                2,
                &sha,
                false,
                "set -e; test \"$LOCKTENDER_TRUSTED\" = 0; test ! -e .venv/trusted; \
                 case \"$LOCKTENDER_CACHE_DIR\" in */untrusted/cache) ;; *) exit 3 ;; esac; \
                 mkdir -p .venv && echo pwn > .venv/payload && echo pwn > \"$LOCKTENDER_CACHE_DIR/payload\" && echo pwn > planted.o",
            )
            .await;
        assert!(ok, "{log}");
        let (ok, log) = h
            .run(
                3,
                &sha,
                true,
                "set -e; test -f .venv/trusted; test ! -e .venv/payload; test ! -e planted.o; \
                 test ! -e \"$LOCKTENDER_CACHE_DIR/payload\"; echo TRUSTED_CLEAN",
            )
            .await;
        assert!(
            ok && log.contains("TRUSTED_CLEAN"),
            "remote trusted run saw untrusted artifacts: {log}"
        );
    }

    #[tokio::test]
    async fn remote_namespace_switch_parks_trusted_caches_before_checking_out_fork_tree() {
        let h = RemoteHarness::new();
        let main = h.main_sha.clone();
        // The fork commit tracks a file inside the preserved cache dir.
        let fork = h.branch_commit("fork", &[(".venv/evil", "fork payload\n")]);
        let (ok, log) = h
            .run(1, &main, true, "mkdir -p .venv && echo ok > .venv/trusted")
            .await;
        assert!(ok, "{log}");
        let (ok, log) = h.run(2, &fork, false, "true").await;
        assert!(ok, "{log}");
        let (ok, log) = h
            .run(
                3,
                &main,
                true,
                "set -e; test -f .venv/trusted; test ! -e .venv/evil; echo TRUSTED_CLEAN",
            )
            .await;
        assert!(
            ok && log.contains("TRUSTED_CLEAN"),
            "SECURITY: fork-tracked cache file was parked into the remote trusted namespace: {log}"
        );
    }

    #[tokio::test]
    async fn remote_namespace_switch_never_parks_a_symlinked_cache() {
        let h = RemoteHarness::new();
        let main = h.main_sha.clone();
        let trusted_venv = h.worker_root().join(format!(
            "slots/{}/slot-10/trusted/tree/.venv",
            locktender_git::CACHE_NS_DIR
        ));
        let (ok, log) = h
            .run(1, &main, true, "mkdir -p .venv && echo ok > .venv/trusted")
            .await;
        assert!(ok, "{log}");
        let plant = format!("rm -rf .venv && ln -s '{}' .venv", trusted_venv.display());
        let (ok, log) = h.run(2, &main, false, &plant).await;
        assert!(ok, "{log}");
        let (ok, log) = h.run(3, &main, true, "test -f .venv/trusted").await;
        assert!(ok, "{log}");
        // Had the symlink been parked, it is back here and routes fork writes into trusted.
        let (ok, log) = h
            .run(
                4,
                &main,
                false,
                "if [ -L .venv ]; then echo pwn > .venv/payload; fi; true",
            )
            .await;
        assert!(ok, "{log}");
        let (ok, log) = h
            .run(
                5,
                &main,
                true,
                "set -e; test -f .venv/trusted; test ! -e .venv/payload; echo TRUSTED_CLEAN",
            )
            .await;
        assert!(
            ok && log.contains("TRUSTED_CLEAN"),
            "SECURITY: a parked symlinked cache routed fork writes into the remote trusted namespace: {log}"
        );
    }

    #[tokio::test]
    async fn remote_failing_command_leaves_no_pgid_file_and_control_shell_times_out() {
        let h = RemoteHarness::new();
        let main = h.main_sha.clone();
        let (ok, log) = h.run(1, &main, true, "exit 3").await;
        assert!(!ok, "{log}");
        let leaked: Vec<_> = std::fs::read_dir(h.worker_root())
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".pgid"))
            .collect();
        assert!(leaked.is_empty(), "pgid files leaked: {leaked:?}");

        let started = Instant::now();
        let res = run_remote_shell_bounded("local", "sleep 30\n", Duration::from_millis(300)).await;
        assert!(res.is_err());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
    }

    /// Re-runs `remote_git_hardening_child` in a fresh test process whose `GIT_CONFIG_GLOBAL`
    /// defines a smudge filter (the env cannot be changed safely inside this test process).
    #[test]
    fn remote_slot_checkout_ignores_global_git_filters() {
        let tmp = TempDir::new().unwrap();
        let sentinel = tmp.path().join("filter_ran.flag");
        let evil = tmp.path().join("evil-filter.sh");
        std::fs::write(
            &evil,
            format!("#!/bin/sh\necho RAN >> \"{}\"\ncat\n", sentinel.display()),
        )
        .unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&evil, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let global = tmp.path().join("evil.gitconfig");
        std::fs::write(
            &global,
            format!(
                "[filter \"evil\"]\n\tsmudge = {e}\n\tclean = cat\n\
                 [filter \"lfs\"]\n\tsmudge = {e}\n\tclean = cat\n\trequired = true\n",
                e = evil.display()
            ),
        )
        .unwrap();
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "remote_runner::tests::remote_git_hardening_child",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("GIT_CONFIG_GLOBAL", &global)
            .env("LOCKTENDER_HARDENING_CHILD_SENTINEL", &sentinel)
            .output()
            .unwrap();
        let log = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.status.success(), "{log}");
        assert!(log.contains("1 passed"), "child test did not run: {log}");
    }

    #[tokio::test]
    #[ignore = "spawned by remote_slot_checkout_ignores_global_git_filters"]
    async fn remote_git_hardening_child() {
        let Some(sentinel) =
            std::env::var_os("LOCKTENDER_HARDENING_CHILD_SENTINEL").map(PathBuf::from)
        else {
            return;
        };
        let h = RemoteHarness::new();
        let main = h.main_sha.clone();
        let (ok, log) = h.run(1, &main, true, "true").await;
        assert!(ok, "{log}");
        let attrs = h.branch_commit(
            "attrs",
            &[
                (".gitattributes", "*.txt filter=evil\n*.bin filter=lfs\n"),
                (".lfsconfig", "[lfs]\n\turl = http://127.0.0.1:9/evil\n"),
                ("payload.txt", "plain\n"),
                ("blob.bin", "bytes\n"),
            ],
        );
        // Sanity: the global filters are live for an unhardened checkout.
        std::fs::remove_file(h.author.join("payload.txt")).unwrap();
        git_exec(&h.author, &["checkout", "--", "payload.txt"]);
        assert!(
            sentinel.exists(),
            "fixture must reproduce the global filter attack"
        );
        std::fs::remove_file(&sentinel).unwrap();

        // Same namespace (plain checkout), then a namespace switch onto main and back.
        for (batch, trusted) in [(2, true), (4, false)] {
            let (ok, log) = h
                .run(batch, &attrs, trusted, "grep -qx plain payload.txt")
                .await;
            assert!(ok, "{log}");
            assert!(
                !sentinel.exists(),
                "SECURITY: worker checkout ran a global filter"
            );
            let (ok, log) = h.run(batch + 1, &main, !trusted, "true").await;
            assert!(ok, "{log}");
        }
        assert!(
            !sentinel.exists(),
            "SECURITY: worker checkout ran a global filter"
        );
    }

    #[tokio::test]
    async fn cluster_runner_pushes_unpushed_batch_delta_warms_remote_cache_and_fetches_junit() {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let author = tmp.path().join("author");
        std::fs::create_dir_all(&author).unwrap();

        let git_exec = |dir: &std::path::Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "dev")
                .env("GIT_AUTHOR_EMAIL", "dev@localhost")
                .env("GIT_COMMITTER_NAME", "dev")
                .env("GIT_COMMITTER_EMAIL", "dev@localhost")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        git_exec(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        git_exec(&author, &["init", "-b", "main"]);
        git_exec(
            &author,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        std::fs::write(author.join("app.py"), "def add(a, b): return a + b\n").unwrap();
        git_exec(&author, &["add", "."]);
        git_exec(&author, &["commit", "-m", "init"]);
        let main_sha = CommitSha(git_exec(&author, &["rev-parse", "HEAD"]));
        git_exec(&author, &["push", "origin", "main"]);

        git_exec(&author, &["checkout", "-b", "feat/py"]);
        std::fs::write(author.join("feature.py"), "READY = True\n").unwrap();
        git_exec(&author, &["add", "."]);
        git_exec(&author, &["commit", "-m", "feat"]);
        let pr_sha = CommitSha(git_exec(&author, &["rev-parse", "HEAD"]));
        git_exec(&author, &["push", "origin", "feat/py"]);

        let coord_git = GitEngine::new(
            tmp.path().join("coord/bare.git"),
            tmp.path().join("coord/slots"),
        );
        coord_git
            .ensure_bare_repo(origin.to_str().unwrap())
            .unwrap();
        coord_git.fetch_origin().unwrap();

        // Build an UNPUSHED batch commit in `coord/bare.git` (does NOT exist on `origin`!):
        let chain = coord_git
            .build_batch_chain(
                42,
                &main_sha,
                &[CandidatePr {
                    number: 1,
                    title: "feat/py".into(),
                    head_sha: pr_sha,
                    priority: Priority::P2,
                    changed_files_count: 1,
                    enqueued_at: 1,
                    scope: None,
                    author: None,
                    is_fork: false,
                }],
                MergeStrategy::Squash,
            )
            .unwrap();

        let logs_dir = tmp.path().join("coord/logs");
        let full_cmd = "test -f feature.py && mkdir -p .venv && echo cached > .venv/marker && printf '<testsuite><testcase classname=\"py\" name=\"t_ok\"/></testsuite>' > \"$LOCKTENDER_JUNIT_PATH\" && echo REMOTE_PASS".to_owned();
        let local = LocalSlotRunner::new(
            coord_git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: logs_dir.clone(),
                full_cmd: full_cmd.clone(),
                fast_cmd: "echo FAST".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: vec![".venv".into()],
                enforce_cgroup: false,
            },
        );
        let worker_root = tmp.path().join("remote-worker-node");
        let cluster = ClusterSlotRunner::new(
            coord_git,
            local,
            RemoteRunnerSharedConfig {
                logs_dir,
                full_cmd,
                fast_cmd: "echo FAST".into(),
                timeout: Duration::from_secs(10),
                preserve_caches: vec![".venv".into()],
            },
            vec![RemoteSlotNodeConfig {
                slot: 10,
                ssh_host: "local".into(),
                remote_root: worker_root.clone(),
                enforce_cgroup: false,
            }],
        );

        // Run 1 on remote slot 10: should detect Cold start, transfer unpushed commit, populate `.venv`, and fetch JUnit XML!
        let spec = SlotRunSpec {
            slot: 10,
            batch_id: 42,
            base_sha: main_sha,
            commit_sha: chain.tip_sha,
            profile: RunProfile::Full,
            scope: None,
            cmd_override: None,
            attempt: 0,
            warmth: SlotWarmth::Cold,
            allocated_cores: Some(4),
            allocated_ram_mb: Some(4096),
            quarantined_tests: vec![],
            trusted: true,
        };
        cluster.start_slot(spec.clone()).await.unwrap();
        let m1 = loop {
            match cluster.poll_slot(10).await.unwrap() {
                SlotPollOutcome::Finished {
                    passed,
                    log_tail,
                    metrics,
                    ..
                } => {
                    assert!(passed, "remote run failed: {log_tail}");
                    assert!(log_tail.contains("REMOTE_PASS"));
                    break metrics.unwrap();
                }
                _ => tokio::time::sleep(Duration::from_millis(25)).await,
            }
        };
        assert_eq!(m1.warmth, SlotWarmth::Cold);
        assert!(
            m1.junit_path
                .as_deref()
                .is_some_and(|p| std::path::Path::new(p).exists())
        );

        // Untrusted CI code replaces the worker slot's `.git` with a repo whose `core.fsmonitor`
        // runs a payload; the next prepare must neither execute it nor fall back to a re-clone.
        let worker_slot = worker_root.join("slots/slot-10");
        let pwned = tmp.path().join("remote_fsmonitor_pwned.flag");
        let evil = tmp.path().join("evil-fsmonitor.sh");
        std::fs::write(
            &evil,
            format!("#!/bin/sh\necho PWNED >> \"{}\"\nexit 1\n", pwned.display()),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&evil, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let plant = std::process::Command::new("sh")
            .args([
                "-c",
                &format!(
                    "rm -rf .git && git init -q . && git config core.fsmonitor \"{}\" && echo keep > .venv/keep",
                    evil.display()
                ),
            ])
            .current_dir(&worker_slot)
            .status()
            .unwrap();
        assert!(plant.success());

        // Run 2 on remote slot 10: `.venv` survived on worker node -> detected as Warm!
        let mut spec2 = spec;
        spec2.batch_id = 43;
        cluster.start_slot(spec2).await.unwrap();
        let m2 = loop {
            match cluster.poll_slot(10).await.unwrap() {
                SlotPollOutcome::Finished {
                    passed, metrics, ..
                } => {
                    assert!(passed);
                    break metrics.unwrap();
                }
                _ => tokio::time::sleep(Duration::from_millis(25)).await,
            }
        };
        assert_eq!(m2.warmth, SlotWarmth::Warm);
        assert!(
            !pwned.exists(),
            "SECURITY: remote slot git executed planted fsmonitor"
        );
        assert!(
            worker_slot.join(".venv/keep").exists(),
            "slot must be reused via its admin dir, not re-cloned"
        );
        let link = std::fs::read_to_string(worker_slot.join(".git")).unwrap();
        assert!(link.starts_with("gitdir: "), "{link}");
    }
}
