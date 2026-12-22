//! Bounded execution of `regenerate` commands, in a container or as a host process with a
//! scrubbed environment.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use locktender_core::SlotId;

use crate::engine::RESOLVE_SEQ;
use crate::process::kill_process_group;

/// Optional container sandbox configuration used to execute `Regenerate` conflict resolvers
/// inside an isolated OCI container (no host `/proc/$PPID/environ`, no `SSH_AUTH_SOCK`, no forge tokens).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerSandboxConfig {
    pub bin: String,
    pub image: String,
    pub workdir: String,
    pub namespace: String,
    pub cache_mount: Option<String>,
    pub network: Option<String>,
    pub map_host_user: bool,
    pub extra_args: Vec<String>,
}

/// How `Regenerate` commands are isolated from the daemon (`None` in [`ConflictResolveContext`](crate::ConflictResolveContext)
/// = host mode as the daemon's own uid with a scrubbed environment only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegenSandbox {
    /// OCI container (`backend = "docker_slots"`): only the `regen-<slot>` worktree is mounted.
    Container(ContainerSandboxConfig),
}

/// Bytes of combined `regenerate` stdout/stderr retained for failure diagnostics.
pub(super) const REGEN_OUTPUT_TAIL_BYTES: usize = 4096;

fn is_allowed_regen_env_key(key: &str) -> bool {
    // Strict allowlist for host-mode `regenerate` commands: drops `SSH_AUTH_SOCK`, forge tokens,
    // webhook secrets, cloud keys, and any unknown host credential by default (`env_clear()`).
    // `HOME`/`XDG_CONFIG_HOME`/`XDG_DATA_HOME` are excluded: they locate `~/.git-credentials`,
    // `gh` tokens, and `.npmrc` auth (`HOME` is replaced by a fresh empty directory instead).
    const EXACT_ALLOW: &[&str] = &[
        "PATH",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "TEMP",
        "TMP",
        "LANG",
        "TERM",
        "NO_COLOR",
        "CI",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "RUSTC_WRAPPER",
        "GOPATH",
        "GOMODCACHE",
        "GOCACHE",
        "NPM_CONFIG_CACHE",
        "PNPM_HOME",
        "BUN_INSTALL",
        "XDG_CACHE_HOME",
    ];
    // Prefix-allowed families never pass credential-bearing members
    // (e.g. `SCCACHE_AZURE_CONNECTION_STRING`, `SCCACHE_REDIS_PASSWORD`).
    const SECRET_MARKERS: &[&str] = &[
        "KEY",
        "SECRET",
        "TOKEN",
        "PASSWORD",
        "CREDENTIAL",
        "CONNECTION_STRING",
        "AUTH",
        "REDIS",
    ];
    if EXACT_ALLOW
        .iter()
        .any(|allowed| key.eq_ignore_ascii_case(allowed))
    {
        return true;
    }
    let upper = key.to_ascii_uppercase();
    (upper.starts_with("LC_") || upper.starts_with("SCCACHE_"))
        && !SECRET_MARKERS.iter().any(|m| upper.contains(m))
}

/// Command-scope git config for every host-mode `regenerate` run: no system/global config, no
/// prompts, no credential helper (incl. `bare.git` config), and an unusable `origin` push URL so
/// the generator cannot push with host credentials.
const REGEN_GIT_ENV: &[(&str, &str)] = &[
    ("GIT_CONFIG_NOSYSTEM", "1"),
    ("GIT_CONFIG_GLOBAL", "/dev/null"),
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GIT_CONFIG_COUNT", "2"),
    ("GIT_CONFIG_KEY_0", "credential.helper"),
    ("GIT_CONFIG_VALUE_0", ""),
    ("GIT_CONFIG_KEY_1", "remote.origin.pushurl"),
    (
        "GIT_CONFIG_VALUE_1",
        "locktender-regenerate-push-disabled://",
    ),
];

/// Builds the host-mode `regenerate` command. Host mode is NOT a sandbox (it runs as the daemon's
/// own uid: `/proc/$PPID/environ`, absolute credential paths): `private_home` plus the env
/// allowlist only stop tools from picking up host credentials automatically.
fn host_regen_command(
    slot_dir: &Path,
    cmd_str: &str,
    slot_id: SlotId,
    conflict_files_env: &str,
    private_home: &Path,
) -> Command {
    let slot_env = [
        ("LOCKTENDER_SLOT_ID", slot_id.to_string()),
        ("LOCKTENDER_CONFLICT_FILES", conflict_files_env.to_owned()),
    ];
    let mut c = Command::new("sh");
    c.env_clear();
    for (k, v) in std::env::vars_os() {
        if k.to_str().is_some_and(is_allowed_regen_env_key) {
            c.env(&k, &v);
        }
    }
    // rustup/cargo default to `$HOME/.rustup` / `$HOME/.cargo`: pin them so swapping `HOME`
    // keeps toolchains resolvable.
    if let Some(real_home) = std::env::var_os("HOME").map(PathBuf::from) {
        for (key, sub) in [("RUSTUP_HOME", ".rustup"), ("CARGO_HOME", ".cargo")] {
            if std::env::var_os(key).is_none() && real_home.join(sub).is_dir() {
                c.env(key, real_home.join(sub));
            }
        }
    }
    c.env("HOME", private_home)
        .envs(REGEN_GIT_ENV.iter().copied())
        .envs(slot_env.iter().map(|(k, v)| (*k, v.as_str())))
        .arg("-c")
        .arg(cmd_str)
        .current_dir(slot_dir);
    c
}

/// Creates a fresh, private, empty directory used as `HOME` for one host-mode `regenerate` run so
/// tools never auto-load `~/.git-credentials`, `~/.config/gh`, `~/.npmrc`, or `~/.netrc`.
fn create_regen_home() -> std::io::Result<PathBuf> {
    let seq = RESOLVE_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "locktender-regen-home-{}-{seq}",
        std::process::id()
    ));
    // `create_dir` (not `_all`) fails on any pre-existing entry, including a planted symlink.
    std::fs::create_dir(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(dir)
}

/// Bounded tail of a child's combined stdout/stderr, drained by background reader threads so a
/// chatty command never blocks on a full pipe.
struct OutputTail {
    buf: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    readers: Vec<std::thread::JoinHandle<()>>,
}

impl OutputTail {
    fn capture(child: &mut std::process::Child) -> Self {
        let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut readers = Vec::with_capacity(2);
        if let Some(out) = child.stdout.take() {
            readers.push(spawn_tail_reader(out, std::sync::Arc::clone(&buf)));
        }
        if let Some(err) = child.stderr.take() {
            readers.push(spawn_tail_reader(err, std::sync::Arc::clone(&buf)));
        }
        Self { buf, readers }
    }

    /// Renders the retained tail after giving the pipes a short grace period to drain (a detached
    /// grandchild may hold them open indefinitely; its reader thread is then left to finish alone).
    fn finish(self) -> String {
        let grace = Instant::now() + Duration::from_millis(500);
        while self.readers.iter().any(|r| !r.is_finished()) && Instant::now() < grace {
            std::thread::sleep(Duration::from_millis(10));
        }
        let bytes = self.buf.lock().map(|b| b.clone()).unwrap_or_default();
        let text = String::from_utf8_lossy(&bytes);
        let text = text.trim();
        if text.is_empty() {
            "(no output)".to_owned()
        } else {
            text.to_owned()
        }
    }
}

fn spawn_tail_reader(
    mut src: impl std::io::Read + Send + 'static,
    sink: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut chunk = [0u8; 4096];
        while let Ok(n) = src.read(&mut chunk) {
            if n == 0 {
                break;
            }
            let Ok(mut tail) = sink.lock() else {
                break;
            };
            tail.extend_from_slice(&chunk[..n]);
            if tail.len() > REGEN_OUTPUT_TAIL_BYTES {
                let excess = tail.len() - REGEN_OUTPUT_TAIL_BYTES;
                tail.drain(..excess);
            }
        }
    })
}

#[cfg(unix)]
fn owner_uid_gid_spec(path: &Path) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path).ok()?;
    Some(format!("{}:{}", meta.uid(), meta.gid()))
}

#[cfg(not(unix))]
fn owner_uid_gid_spec(_path: &Path) -> Option<String> {
    None
}

/// Runs one `regenerate` command (host or container sandbox) bounded by
/// `timeout`. Returns `Err(detail)` with the exit status or timeout plus a bounded tail of its
/// combined output.
pub(super) fn run_regen_command_bounded(
    slot_dir: &Path,
    cmd_str: &str,
    slot_id: SlotId,
    conflict_files_env: &str,
    timeout: Duration,
    sandbox: Option<&RegenSandbox>,
) -> Result<(), String> {
    let mut container: Option<(&str, String)> = None;
    let mut regen_home: Option<PathBuf> = None;
    let mut cmd = if let Some(RegenSandbox::Container(sb)) = sandbox {
        reap_orphan_regen_containers_once(sb);
        let seq = RESOLVE_SEQ.fetch_add(1, Ordering::Relaxed);
        // pid + start time keep names unique across daemon restarts (a crashed daemon's orphan
        // named `..._r1` must never collide with the next process's first container).
        let cname = format!(
            "locktender_{}_regen_{slot_id}_{}_{}_r{seq}",
            sb.namespace,
            std::process::id(),
            process_start_nanos()
        );
        container = Some((sb.bin.as_str(), cname.clone()));
        let mut c = Command::new(&sb.bin);
        c.args(["run", "--rm", "--init", "--name", &cname]).args([
            // `regen-<slot>`, never the bare slot id: CI's label-based orphan reaping
            // (`locktender.slot=<slot>`) must not kill a regenerate container of the same slot.
            "--label",
            &format!("locktender.slot=regen-{slot_id}"),
            "--label",
            &format!("locktender.namespace={}", sb.namespace),
            "--label",
            "locktender.kind=regenerate",
        ]);
        if sb.map_host_user
            && let Some(ug) = owner_uid_gid_spec(slot_dir)
        {
            c.args(["--user", &ug]);
        }
        if let Some(ref net) = sb.network
            && !net.trim().is_empty()
        {
            c.args(["--network", net.trim()]);
        }
        c.arg("-v")
            .arg(format!("{}:{}", slot_dir.display(), sb.workdir))
            .args(["-w", &sb.workdir]);
        if let Some(ref cache_dir) = sb.cache_mount
            && !cache_dir.trim().is_empty()
        {
            // Dedicated volume: CI containers (which run fork code) never mount it, so it cannot be
            // pre-poisoned with packages/registry entries that a trusted `regenerate` would consume.
            let vol = format!("locktender_regen_cache_{}_slot_{slot_id}", sb.namespace);
            c.arg("-v").arg(format!("{vol}:{}", cache_dir.trim()));
            c.arg("-e")
                .arg(format!("LOCKTENDER_CACHE_DIR={}", cache_dir.trim()));
        }
        for (flag, value) in default_regen_container_limits() {
            if !sb
                .extra_args
                .iter()
                .any(|a| a == flag || a.starts_with(&format!("{flag}=")))
            {
                c.arg(format!("{flag}={value}"));
            }
        }
        for extra in &sb.extra_args {
            c.arg(extra);
        }
        c.arg("-e")
            .arg(format!("LOCKTENDER_SLOT_ID={slot_id}"))
            .arg("-e")
            .arg(format!("LOCKTENDER_CONFLICT_FILES={conflict_files_env}"))
            .arg(&sb.image)
            .args(["/bin/sh", "-c", cmd_str]);
        c
    } else {
        let home =
            create_regen_home().map_err(|e| format!("failed to create private HOME: {e}"))?;
        let c = host_regen_command(slot_dir, cmd_str, slot_id, conflict_files_env, &home);
        regen_home = Some(home);
        c
    };

    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let result = wait_regen_child(cmd, timeout, container.as_ref());
    if let Some(home) = regen_home {
        let _ = std::fs::remove_dir_all(home);
    }
    result
}

/// Default `--cpus`/`--memory`/`--pids-limit` of a `regenerate` container; each is skipped when
/// `extra_args` already sets that flag. `--cpus` never exceeds the host's CPU count (docker rejects
/// larger values).
fn default_regen_container_limits() -> [(&'static str, String); 3] {
    let cpus = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .min(4);
    [
        ("--cpus", cpus.to_string()),
        ("--memory", "8g".to_owned()),
        ("--pids-limit", "4096".to_owned()),
    ]
}

/// Nanoseconds since the epoch at first use: a per-process token for container names.
fn process_start_nanos() -> u128 {
    static START: std::sync::LazyLock<u128> = std::sync::LazyLock::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    });
    *START
}

/// Before this process starts its first `regenerate` container in `sb.namespace`, removes every
/// container left in that namespace by a previous (crashed or killed) daemon: they still hold the
/// `regen-<slot>` worktree mount and would keep writing into it.
fn reap_orphan_regen_containers_once(sb: &ContainerSandboxConfig) {
    static REAPED: std::sync::Mutex<BTreeSet<(String, String)>> =
        std::sync::Mutex::new(BTreeSet::new());
    let key = (sb.bin.clone(), sb.namespace.clone());
    let Ok(mut reaped) = REAPED.lock() else {
        return;
    };
    if !reaped.insert(key) {
        return;
    }
    let Ok(out) = Command::new(&sb.bin)
        .args([
            "ps",
            "-aq",
            "--filter",
            "label=locktender.kind=regenerate",
            "--filter",
            &format!("label=locktender.namespace={}", sb.namespace),
        ])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    else {
        return;
    };
    let ids: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .map(ToOwned::to_owned)
        .collect();
    if out.status.success() && !ids.is_empty() {
        let _ = Command::new(&sb.bin)
            .args(["rm", "-f"])
            .args(&ids)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

/// `container` = `(bin, name)` to `rm -f` on abort. Whatever the outcome, the
/// child's process group is killed once it has exited, so a background process it left behind
/// cannot keep writing into the worktree (e.g. racing `restore_slot_git_link`).
fn wait_regen_child(
    mut cmd: Command,
    timeout: Duration,
    container: Option<&(&str, String)>,
) -> Result<(), String> {
    let mut child = cmd.spawn().map_err(|e| format!("failed to spawn: {e}"))?;
    let tail = OutputTail::capture(&mut child);
    let pid = child.id();
    let deadline = Instant::now() + timeout;
    let abort = |child: &mut std::process::Child| {
        if let Some((bin, cname)) = container {
            let _ = Command::new(bin)
                .args(["rm", "-f", cname])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        kill_process_group(pid);
        let _ = child.kill();
        let _ = child.wait();
    };
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                kill_process_group(pid);
                if status.success() {
                    return Ok(());
                }
                return Err(format!(
                    "exited with {status}; output tail:\n{}",
                    tail.finish()
                ));
            }
            Ok(None) if Instant::now() >= deadline => {
                abort(&mut child);
                return Err(format!(
                    "timed out after {}s; output tail:\n{}",
                    timeout.as_secs(),
                    tail.finish()
                ));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => {
                abort(&mut child);
                return Err(format!("wait failed: {e}; output tail:\n{}", tail.finish()));
            }
        }
    }
}

#[cfg(test)]
mod tests;
