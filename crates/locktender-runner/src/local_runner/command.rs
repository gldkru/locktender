//! Command line, transient systemd scope and environment of one local slot run.

use std::path::Path;
use std::process::Stdio;

use locktender_core::{RunProfile, SlotWarmth};
use locktender_git::CacheNamespace;
use tokio::process::Command;

use crate::SlotRunSpec;

/// Unique transient unit name (without the `.scope` suffix) for one run.
pub(super) fn scope_unit_name(spec: &SlotRunSpec) -> String {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    format!(
        "locktender-slot-{}-b{}-t{}-{}",
        spec.slot, spec.batch_id, spec.attempt, nonce
    )
}

/// `/bin/sh -c <cmd_str>`, wrapped in a resource-limited `systemd-run --scope` when `unit_name` is set.
pub(super) fn build_command(spec: &SlotRunSpec, cmd_str: &str, unit_name: Option<&str>) -> Command {
    if let Some(unit_name) = unit_name {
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
        c.args(["--", "/bin/sh", "-c", cmd_str]);
        c
    } else {
        let mut c = Command::new("/bin/sh");
        c.arg("-c").arg(cmd_str);
        c
    }
}

/// Values exported to the run besides those taken from its [`SlotRunSpec`].
pub(super) struct RunContext<'a> {
    pub(super) slot_dir: &'a Path,
    pub(super) cache_dir: &'a Path,
    pub(super) junit_path: &'a str,
    pub(super) namespace: CacheNamespace,
    pub(super) effective_warmth: SlotWarmth,
    pub(super) use_cgroup_scope: bool,
}

/// Sets the working directory, environment, stdio and process group of the run.
pub(super) fn configure_command(cmd: &mut Command, spec: &SlotRunSpec, run: &RunContext<'_>) {
    let scope_label = spec.scope.as_deref().unwrap_or("global");
    let profile_label = match spec.profile {
        RunProfile::Full => "full",
        RunProfile::Fast => "fast",
    };
    let docker_project = format!("locktender_slot_{}", spec.slot);

    if !spec.trusted {
        // Before the `LOCKTENDER_*` vars below: `env_clear` also drops explicitly set ones.
        cmd.env_clear();
        for (key, val) in std::env::vars_os() {
            if key.to_str().is_some_and(|k| {
                crate::is_untrusted_safe_env(k) || crate::UNTRUSTED_HOST_PROCESS_ENV.contains(&k)
            }) {
                cmd.env(key, val);
            }
        }
        cmd.envs(crate::UNTRUSTED_CACHE_ENV_OVERRIDES.iter().copied());
    }
    cmd.current_dir(run.slot_dir)
        .env("LOCKTENDER_SLOT_ID", spec.slot.to_string())
        .env("LOCKTENDER_BATCH_ID", spec.batch_id.to_string())
        .env("LOCKTENDER_PROFILE", profile_label)
        .env("LOCKTENDER_SCOPE", scope_label)
        .env("LOCKTENDER_BASE_SHA", spec.base_sha.as_str())
        .env("LOCKTENDER_COMMIT_SHA", spec.commit_sha.as_str())
        .env("LOCKTENDER_ATTEMPT", spec.attempt.to_string())
        .env("LOCKTENDER_SLOT_WARMTH", run.effective_warmth.as_str())
        .env("LOCKTENDER_JUNIT_PATH", run.junit_path)
        .env("LOCKTENDER_DOCKER_PROJECT", &docker_project)
        .env(
            "LOCKTENDER_CGROUP_ENFORCED",
            if run.use_cgroup_scope { "1" } else { "0" },
        )
        .env(
            "LOCKTENDER_QUARANTINED_TESTS",
            spec.quarantined_tests.join("\n"),
        )
        .env("LOCKTENDER_TRUSTED", if spec.trusted { "1" } else { "0" })
        .env("LOCKTENDER_CACHE_NAMESPACE", run.namespace.as_str())
        .env("LOCKTENDER_CACHE_DIR", run.cache_dir)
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
}
