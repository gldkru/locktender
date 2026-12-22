//! `docker run` command line of one container slot run.

use std::path::Path;
use std::process::Stdio;

use locktender_core::{RunProfile, SlotWarmth};
use locktender_git::CacheNamespace;
use tokio::process::Command;

use super::DockerSlotRunner;
use super::container::current_uid_gid_spec;
use crate::SlotRunSpec;

/// Values of the container command line besides those taken from the run's [`SlotRunSpec`].
pub(super) struct ContainerRun<'a> {
    pub(super) container_name: &'a str,
    pub(super) slot_dir: &'a Path,
    pub(super) run_dir: &'a Path,
    pub(super) container_junit_path: &'a str,
    pub(super) cmd_str: &'a str,
    pub(super) namespace: CacheNamespace,
    pub(super) effective_warmth: SlotWarmth,
}

impl DockerSlotRunner {
    pub(super) fn build_run_command(&self, spec: &SlotRunSpec, run: &ContainerRun<'_>) -> Command {
        let mut cmd = Command::new(&self.cfg.docker_bin);
        cmd.args(["run", "--rm", "--init", "--name", run.container_name])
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
            .arg(format!("{}:{}", run.slot_dir.display(), self.cfg.workdir))
            .arg("-v")
            .arg(format!("{}:/locktender-logs", run.run_dir.display()))
            .args(["-w", &self.cfg.workdir]);

        if let Some(ref cache_dir) = self.cfg.cache_mount
            && !cache_dir.trim().is_empty()
        {
            let vol = self.cache_volume_name(spec.slot, run.namespace);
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

        append_run_env(&mut cmd, spec, run);

        cmd.arg(&self.cfg.image)
            .args(["/bin/sh", "-c", run.cmd_str])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        #[cfg(unix)]
        cmd.process_group(0);
        cmd.kill_on_drop(true);
        cmd
    }
}

/// Appends the `-e LOCKTENDER_*` variables (and cache overrides of untrusted runs).
fn append_run_env(cmd: &mut Command, spec: &SlotRunSpec, run: &ContainerRun<'_>) {
    let profile_label = match spec.profile {
        RunProfile::Full => "full",
        RunProfile::Fast => "fast",
    };
    let scope_label = spec.scope.as_deref().unwrap_or("global");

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
            run.effective_warmth.as_str()
        ))
        .arg("-e")
        .arg(format!(
            "LOCKTENDER_JUNIT_PATH={}",
            run.container_junit_path
        ))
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
        .arg(format!(
            "LOCKTENDER_CACHE_NAMESPACE={}",
            run.namespace.as_str()
        ))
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
}
