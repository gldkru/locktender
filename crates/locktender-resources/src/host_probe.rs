//! Lightweight zero-dependency host resource & process-group (`pgid`) telemetry probes (`RFC 0004`).
//!
//! Reads Linux `/proc/meminfo`, `/proc/pressure/{cpu,memory}`, `/proc/[pid]/stat`, `getloadavg`,
//! and `statvfs` directly in-process with zero child subprocesses.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Probes once per process whether rootless Linux `systemd-run --user --scope` is operational.
pub fn systemd_user_scope_available() -> bool {
    #[cfg(target_os = "linux")]
    {
        static AVAILABLE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *AVAILABLE.get_or_init(|| {
            std::process::Command::new("systemd-run")
                .args([
                    "--user",
                    "--quiet",
                    "--scope",
                    "--collect",
                    "--",
                    "/bin/true",
                ])
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .is_ok_and(|s| s.success())
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HostSnapshot {
    pub total_cores: u32,
    pub total_ram_mb: u64,
    pub avail_ram_mb: u64,
    pub load1: f64,
    pub cpu_psi_pct: f64,
    pub mem_psi_pct: f64,
    pub free_disk_gb: f64,
    #[serde(default)]
    pub ram_is_estimated: bool,
    /// `true` when `cpu_psi_pct` was read from Locktender's own non-root Linux cgroup v2
    /// `cpu.pressure` (so throttled lower-weight sibling slices' `load1` must not hold slots).
    #[serde(default)]
    pub cpu_psi_is_cgroup_scoped: bool,
}

impl HostSnapshot {
    pub fn used_ram_mb(&self) -> u64 {
        self.total_ram_mb.saturating_sub(self.avail_ram_mb)
    }
}

/// Parses `MemTotal` and `MemAvailable` (in MiB) from Linux `/proc/meminfo` text.
pub fn parse_linux_meminfo_mb(text: &str) -> Option<(u64, u64)> {
    let mut total_kb: Option<u64> = None;
    let mut avail_kb: Option<u64> = None;
    let mut free_kb: u64 = 0;
    let mut cached_kb: u64 = 0;

    for line in text.lines() {
        let mut parts = line.split_whitespace();
        let Some(key) = parts.next() else {
            continue;
        };
        let Some(val) = parts.next().and_then(|v| v.parse::<u64>().ok()) else {
            continue;
        };
        match key {
            "MemTotal:" => total_kb = Some(val),
            "MemAvailable:" => avail_kb = Some(val),
            "MemFree:" => free_kb = val,
            "Cached:" | "Buffers:" => cached_kb = cached_kb.saturating_add(val),
            _ => {}
        }
        if total_kb.is_some() && avail_kb.is_some() {
            break;
        }
    }

    let total = total_kb?;
    let avail = avail_kb.unwrap_or_else(|| free_kb.saturating_add(cached_kb));
    Some((total / 1024, avail.min(total) / 1024))
}

/// Parses `some avg10=<pct>` from Linux `/proc/pressure/cpu` or `/proc/pressure/memory`.
pub fn parse_linux_psi_some_avg10(text: &str) -> Option<f64> {
    for line in text.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with("some ") {
            continue;
        }
        for token in trimmed.split_whitespace() {
            if let Some(val) = token.strip_prefix("avg10=")
                && let Ok(parsed) = val.parse::<f64>()
            {
                return Some(parsed.max(0.0));
            }
        }
    }
    None
}

/// Extracts `(pgrp, rss_pages)` from a single Linux `/proc/[pid]/stat` record.
pub fn parse_proc_stat_pgrp_and_rss_pages(stat_line: &str) -> Option<(u32, u64)> {
    let close_paren = stat_line.rfind(')')?;
    let rest = stat_line.get(close_paren + 1..)?.trim();
    let mut fields = rest.split_whitespace();
    // Fields after `(comm)`: 0=state(3), 1=ppid(4), 2=pgrp(5), ..., 21=rss(24).
    let pgrp = fields.nth(2)?.parse::<u32>().ok()?;
    let rss_pages = fields.nth(18)?.parse::<i64>().ok()?.max(0) as u64;
    Some((pgrp, rss_pages))
}

/// Parses macOS `vm_stat` output (`page size of N bytes`, `Pages free`, `Pages inactive`,
/// `Pages speculative`, `Pages purgeable`) into reclaimable available RAM (MiB).
pub fn parse_macos_vm_stat_avail_mb(text: &str, total_mb: u64) -> Option<u64> {
    let mut page_bytes = page_size_bytes();
    let mut reclaimable_pages: u64 = 0;
    let mut saw_any = false;

    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(idx) = trimmed.find("page size of ") {
            let after = &trimmed[idx + "page size of ".len()..];
            if let Some(num) = after
                .split_whitespace()
                .next()
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|&n| n >= 4096)
            {
                page_bytes = num;
            }
            continue;
        }
        let Some((label, raw_val)) = trimmed.split_once(':') else {
            continue;
        };
        if matches!(
            label.trim(),
            "Pages free" | "Pages inactive" | "Pages speculative" | "Pages purgeable"
        ) && let Some(pages) = raw_val
            .trim()
            .trim_end_matches('.')
            .parse::<u64>()
            .ok()
        {
            reclaimable_pages = reclaimable_pages.saturating_add(pages);
            saw_any = true;
        }
    }

    if !saw_any {
        return None;
    }
    let avail_mb = reclaimable_pages.saturating_mul(page_bytes) / (1024 * 1024);
    Some(avail_mb.min(total_mb))
}

/// Sums resident memory (in KiB) for `target_pgid` from `ps -axo pgid=,rss=` output.
pub fn parse_ps_pgid_rss_kb(text: &str, target_pgid: u32) -> u64 {
    let mut total_kb: u64 = 0;
    for line in text.lines() {
        let mut cols = line.split_whitespace();
        let Some(pg) = cols.next().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        let Some(rss_kb) = cols.next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        if pg == target_pgid {
            total_kb = total_kb.saturating_add(rss_kb);
        }
    }
    total_kb
}

/// Extracts the Linux cgroup v2 directory (`/sys/fs/cgroup<rel_path>`) from `/proc/self/cgroup`
/// when running inside a non-root cgroup v2 slice/service (returns `None` for root `/` or v1).
pub fn parse_self_cgroup_v2_dir(cgroup_file_text: &str) -> Option<PathBuf> {
    for line in cgroup_file_text.lines() {
        let Some(rel_path) = line.trim().strip_prefix("0::") else {
            continue;
        };
        let trimmed = rel_path.trim();
        if trimmed.is_empty() || trimmed == "/" {
            return None;
        }
        return Some(PathBuf::from(format!("/sys/fs/cgroup{trimmed}")));
    }
    None
}

/// Picks the CPU pressure signal for admission. The daemon's own cgroup v2 `cpu.pressure` is the
/// sole CPU signal (host `load1` ignored) ONLY when slots are known to run inside that same
/// cgroup; slots in separate `systemd-run` scopes or Docker cgroups would not show up there, so
/// host-wide PSI (+ `load1`) is used instead. Returns `(psi_pct, is_cgroup_scoped)`.
pub fn select_cpu_psi(
    self_cgroup_psi: Option<f64>,
    host_psi: f64,
    slots_run_in_daemon_cgroup: bool,
) -> (f64, bool) {
    match self_cgroup_psi {
        Some(val) if slots_run_in_daemon_cgroup => (val, true),
        _ => (host_psi, false),
    }
}

fn read_linux_cpu_psi_pct(slots_run_in_daemon_cgroup: bool) -> (f64, bool) {
    let self_cgroup_psi = if slots_run_in_daemon_cgroup {
        std::fs::read_to_string("/proc/self/cgroup")
            .ok()
            .and_then(|t| parse_self_cgroup_v2_dir(&t))
            .and_then(|dir| std::fs::read_to_string(dir.join("cpu.pressure")).ok())
            .and_then(|raw| parse_linux_psi_some_avg10(&raw))
    } else {
        None
    };
    let host = std::fs::read_to_string("/proc/pressure/cpu")
        .ok()
        .and_then(|s| parse_linux_psi_some_avg10(&s))
        .unwrap_or(0.0);
    select_cpu_psi(self_cgroup_psi, host, slots_run_in_daemon_cgroup)
}

fn read_linux_mem_psi_pct() -> f64 {
    let host = std::fs::read_to_string("/proc/pressure/memory")
        .ok()
        .and_then(|s| parse_linux_psi_some_avg10(&s))
        .unwrap_or(0.0);
    let self_cg = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|t| parse_self_cgroup_v2_dir(&t))
        .and_then(|dir| std::fs::read_to_string(dir.join("memory.pressure")).ok())
        .and_then(|raw| parse_linux_psi_some_avg10(&raw))
        .unwrap_or(0.0);
    host.max(self_cg)
}

/// Samples current host CPU, RAM, PSI pressure, load average, and free disk space on `disk_path`
/// using host-wide CPU signals (PSI + `load1`).
pub fn sample_host_snapshot(disk_path: &Path) -> HostSnapshot {
    sample_admission_host_snapshot(disk_path, false)
}

/// Like [`sample_host_snapshot`], but when `slots_run_in_daemon_cgroup` (local backend without
/// `enforce_cgroup`, so slot processes inherit the daemon's cgroup) the daemon's own cgroup v2
/// `cpu.pressure` becomes the sole CPU signal.
pub fn sample_admission_host_snapshot(disk_path: &Path, slots_run_in_daemon_cgroup: bool) -> HostSnapshot {
    let total_cores = std::thread::available_parallelism()
        .map(|n| n.get() as u32)
        .unwrap_or(4)
        .max(1);

    let (total_ram_mb, avail_ram_mb, ram_is_estimated) = read_host_memory_mb();
    let load1 = read_load1();
    let (cpu_psi_pct, cpu_psi_is_cgroup_scoped) =
        read_linux_cpu_psi_pct(slots_run_in_daemon_cgroup);
    let mem_psi_pct = read_linux_mem_psi_pct();
    let free_disk_gb = read_free_disk_gb(disk_path);

    HostSnapshot {
        total_cores,
        total_ram_mb,
        avail_ram_mb,
        load1,
        cpu_psi_pct,
        mem_psi_pct,
        free_disk_gb,
        ram_is_estimated,
        cpu_psi_is_cgroup_scoped,
    }
}

/// Sums resident memory (in MiB) across all live processes belonging to POSIX process group `pgid`.
pub fn sample_pgid_rss_mb(pgid: u32) -> u64 {
    if pgid <= 1 {
        return 0;
    }
    if let Ok(entries) = std::fs::read_dir("/proc") {
        let page_bytes = page_size_bytes();
        let mut total_pages: u64 = 0;

        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if !name_str.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            };
            let stat_path = entry.path().join("stat");
            if let Ok(raw) = std::fs::read_to_string(stat_path)
                && let Some((proc_pgrp, rss_pages)) = parse_proc_stat_pgrp_and_rss_pages(&raw)
                && proc_pgrp == pgid
            {
                total_pages = total_pages.saturating_add(rss_pages);
            }
        }

        return total_pages.saturating_mul(page_bytes) / (1024 * 1024);
    }

    #[cfg(target_os = "macos")]
    {
        if let Ok(out) = std::process::Command::new("ps")
            .args(["-axo", "pgid=,rss="])
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output()
            && out.status.success()
        {
            let text = String::from_utf8_lossy(&out.stdout);
            return parse_ps_pgid_rss_kb(&text, pgid) / 1024;
        }
    }

    0
}

/// Parses the cgroup v2 directory of the transient `expected_unit` (e.g.
/// `locktender-slot-0-b1-t0-42.scope`) from Linux `/proc/[pid]/cgroup` content. Any other unit
/// (`locktender.service`, a login `session-42.scope`) is rejected: its `cgroup.kill` would take
/// down the daemon or the operator's session.
pub fn parse_cgroup_v2_scope_dir(proc_cgroup_text: &str, expected_unit: &str) -> Option<PathBuf> {
    for line in proc_cgroup_text.lines() {
        let Some(rel) = line.trim().strip_prefix("0::") else {
            continue;
        };
        let rel = rel.trim();
        if rel.starts_with('/')
            && rel.rsplit('/').next() == Some(expected_unit)
            && !rel.contains("..")
        {
            return Some(PathBuf::from(format!("/sys/fs/cgroup{rel}")));
        }
    }
    None
}

/// Resolves the filesystem cgroup v2 directory for `pid` if it runs inside `expected_unit`.
pub fn resolve_pid_cgroup_scope_dir(pid: u32, expected_unit: &str) -> Option<PathBuf> {
    if pid <= 1 {
        return None;
    }
    let raw = std::fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    let dir = parse_cgroup_v2_scope_dir(&raw, expected_unit)?;
    dir.exists().then_some(dir)
}

/// Reads `(memory.current_mb, Option<memory.peak_mb>)` from a per-slot cgroup v2 `.scope` directory,
/// accurately accounting for detached (`setsid`) descendants such as Playwright/Chromium browsers.
pub fn sample_cgroup_memory_mb(scope_dir: &Path) -> Option<(u64, Option<u64>)> {
    if !scope_dir.to_string_lossy().ends_with(".scope") {
        return None;
    }
    let current_bytes = std::fs::read_to_string(scope_dir.join("memory.current"))
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()?;
    let peak_mb = std::fs::read_to_string(scope_dir.join("memory.peak"))
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|b| b / (1024 * 1024));
    Some((current_bytes / (1024 * 1024), peak_mb))
}

/// Atomically kills every process inside a dedicated transient `.scope` cgroup (including
/// detached `setsid` browser/daemon children) via Linux cgroup v2 `cgroup.kill`.
pub fn kill_cgroup_scope(scope_dir: &Path) {
    if scope_dir.to_string_lossy().ends_with(".scope") {
        let _ = std::fs::write(scope_dir.join("cgroup.kill"), "1\n");
    }
}

#[cfg(unix)]
fn page_size_bytes() -> u64 {
    // SAFETY: `sysconf(_SC_PAGESIZE)` has no memory hazards.
    let sz = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if sz > 0 { sz as u64 } else { 4096 }
}

#[cfg(not(unix))]
fn page_size_bytes() -> u64 {
    4096
}

fn read_host_memory_mb() -> (u64, u64, bool) {
    if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo")
        && let Some((total, avail)) = parse_linux_meminfo_mb(&meminfo)
    {
        return (total, avail, false);
    }

    #[cfg(target_os = "macos")]
    {
        // SAFETY: Querying 64-bit `hw.memsize` via `sysctlbyname`.
        unsafe {
            let mut memsize: u64 = 0;
            let mut len = std::mem::size_of::<u64>();
            let name = c"hw.memsize";
            if libc::sysctlbyname(
                name.as_ptr(),
                (&raw mut memsize).cast(),
                &raw mut len,
                std::ptr::null_mut(),
                0,
            ) == 0
                && memsize > 0
            {
                let total_mb = memsize / (1024 * 1024);
                if let Ok(out) = std::process::Command::new("vm_stat")
                    .stdin(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .output()
                    && out.status.success()
                {
                    let text = String::from_utf8_lossy(&out.stdout);
                    if let Some(avail_mb) = parse_macos_vm_stat_avail_mb(&text, total_mb) {
                        return (total_mb, avail_mb, false);
                    }
                }
                return (total_mb, (total_mb * 7) / 10, true);
            }
        }
    }

    (16_384, 12_288, true)
}

#[cfg(unix)]
fn read_load1() -> f64 {
    let mut avg = [0.0f64; 1];
    // SAFETY: `getloadavg` writes at most 1 `c_double` into `avg`.
    let n = unsafe { libc::getloadavg(avg.as_mut_ptr(), 1) };
    if n >= 1 && avg[0].is_finite() && avg[0] >= 0.0 {
        avg[0]
    } else {
        0.0
    }
}

#[cfg(not(unix))]
fn read_load1() -> f64 {
    0.0
}

#[cfg(unix)]
fn read_free_disk_gb(path: &Path) -> f64 {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let probe = if path.exists() {
        path.to_path_buf()
    } else {
        path.parent()
            .filter(|p| p.exists())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("/"))
    };
    let Ok(c_path) = CString::new(probe.as_os_str().as_bytes()) else {
        return 100.0;
    };
    // SAFETY: `statvfs` initializes `stat` on return code 0.
    unsafe {
        let mut stat: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(c_path.as_ptr(), &mut stat) == 0 {
            let frsize = if stat.f_frsize > 0 {
                stat.f_frsize as f64
            } else {
                stat.f_bsize as f64
            };
            let bytes = (stat.f_bavail as f64) * frsize;
            (bytes / (1024.0 * 1024.0 * 1024.0)).max(0.0)
        } else {
            100.0
        }
    }
}

#[cfg(not(unix))]
fn read_free_disk_gb(_path: &Path) -> f64 {
    100.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_cgroup_cpu_psi_is_sole_signal_only_when_slots_share_daemon_cgroup() {
        // Slots in separate systemd-run scopes / Docker: host-wide PSI, not scoped (load1 applies).
        assert_eq!(select_cpu_psi(Some(1.0), 40.0, false), (40.0, false));
        // Local backend without enforce_cgroup: daemon cgroup PSI is authoritative.
        assert_eq!(select_cpu_psi(Some(1.0), 40.0, true), (1.0, true));
        // No readable self cgroup PSI: fall back to host-wide.
        assert_eq!(select_cpu_psi(None, 40.0, true), (40.0, false));
    }

    #[test]
    fn parses_linux_meminfo_psi_and_proc_stat_cleanly() {
        let meminfo = "\
MemTotal:       32768000 kB
MemFree:         2048000 kB
MemAvailable:   24576000 kB
Buffers:          512000 kB
Cached:         20000000 kB
";
        assert_eq!(parse_linux_meminfo_mb(meminfo), Some((32_000, 24_000)));

        let psi = "\
some avg10=14.25 avg60=8.10 avg300=3.02 total=918273
full avg10=1.20 avg60=0.40 avg300=0.10 total=12345
";
        assert_eq!(parse_linux_psi_some_avg10(psi), Some(14.25));

        // Realistic `/proc/[pid]/stat` with spaces and parens inside comm!
        let stat = "4123 (rustc (worker)) R 4100 4099 4099 0 -1 4194304 1200 0 0 0 450 30 0 0 20 0 4 0 98123 1073741824 65536 18446744073709551615";
        assert_eq!(
            parse_proc_stat_pgrp_and_rss_pages(stat),
            Some((4099, 65_536))
        );

        let host = sample_host_snapshot(Path::new("."));
        assert!(host.total_cores >= 1);
        assert!(host.total_ram_mb >= 512);
        assert!(host.free_disk_gb > 0.0);

        assert_eq!(
            parse_cgroup_v2_scope_dir(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/locktender-slot-0-b15-t0-1.scope\n",
                "locktender-slot-0-b15-t0-1.scope"
            ),
            Some(PathBuf::from(
                "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice/locktender-slot-0-b15-t0-1.scope"
            ))
        );
        assert_eq!(
            parse_cgroup_v2_scope_dir(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/locktender.service\n",
                "locktender-slot-0-b15-t0-1.scope"
            ),
            None
        );
        // Slot never entered its scope (e.g. `systemd-run` fell back): the daemon's login session
        // scope must never be selected, or slot exit would `cgroup.kill` the operator's session.
        assert_eq!(
            parse_cgroup_v2_scope_dir(
                "0::/user.slice/user-1000.slice/session-42.scope\n",
                "locktender-slot-0-b15-t0-1.scope"
            ),
            None
        );
        assert_eq!(
            parse_self_cgroup_v2_dir(
                "0::/user.slice/user-1000.slice/user@1000.service/locktender.slice/locktender.service\n"
            ),
            Some(PathBuf::from(
                "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/locktender.slice/locktender.service"
            ))
        );
        assert_eq!(parse_self_cgroup_v2_dir("0::/\n"), None);

        let vm_stat = "\
Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pages free:                              131072.
Pages active:                            262144.
Pages inactive:                          131072.
Pages speculative:                        65536.
Pages throttled:                              0.
Pages wired down:                        196608.
Pages purgeable:                          65536.
";
        // (131072 + 131072 + 65536 + 65536) * 16384 bytes = 393216 * 16 KiB = 6144 MiB
        assert_eq!(parse_macos_vm_stat_avail_mb(vm_stat, 32_768), Some(6144));
        assert_eq!(
            parse_ps_pgid_rss_kb("  4100  204800\n  4100  102400\n  9999  512000\n", 4100),
            307_200
        );
    }
}
