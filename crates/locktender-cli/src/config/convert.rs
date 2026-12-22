//! Conversions from the parsed config into the settings types of the queue, forge, engine and runner.

use locktender_core::QueueConfig;
use locktender_forge::LabelMapping;
use locktender_runner::remote_runner::RemoteSlotNodeConfig;

use super::{AppConfig, RemoteSlotSection};
use crate::engine::EngineSettings;

impl RemoteSlotSection {
    pub fn to_node_config(&self) -> RemoteSlotNodeConfig {
        RemoteSlotNodeConfig {
            slot: self.slot,
            ssh_host: self.ssh_host.clone(),
            remote_root: self.remote_root.clone(),
            enforce_cgroup: self.enforce_cgroup,
        }
    }
}

impl AppConfig {
    pub fn to_queue_config(&self) -> QueueConfig {
        QueueConfig {
            max_batch_size: self.queue.max_batch_size,
            batch_wait_secs: self.queue.batch_wait_secs,
            aging_points_per_min: self.queue.aging_points_per_min,
            monster_diff_files_threshold: self.queue.monster_diff_files_threshold,
            max_flaky_retries: self.queue.max_flaky_retries,
            main_update_policy: self.queue.main_update_policy,
            batch_slots: self.runner.batch_slots.clone(),
            fast_slot: self.runner.fast_slot,
            expected_full_run_secs: (self.runner.timeout_mins * 60) / 2,
        }
    }

    pub fn to_label_mapping(&self) -> LabelMapping {
        LabelMapping {
            p0: self.labels.p0.clone(),
            p1: self.labels.p1.clone(),
            ready: self.labels.ready.clone(),
            low: self.labels.low.clone(),
            fast: self.labels.fast.clone(),
            rejected: self.labels.rejected.clone(),
        }
    }

    pub fn to_engine_settings(&self) -> EngineSettings {
        let extra_fetch_refspecs = if self.repo.forge.eq_ignore_ascii_case("external") {
            self.repo.external_forge.fetch_refspecs.clone()
        } else if self.repo.forge.eq_ignore_ascii_case("github") {
            vec!["+refs/pull/*/head:refs/remotes/origin/pr/*".to_string()]
        } else if self.repo.forge.eq_ignore_ascii_case("gitlab") {
            vec!["+refs/merge-requests/*/head:refs/remotes/origin/mr/*".to_string()]
        } else {
            Vec::new()
        };
        let regen_sandbox = if self.runner.backend.eq_ignore_ascii_case("docker_slots")
            && !self.runner.docker.image.trim().is_empty()
        {
            let ns: String = format!("{}_{}", self.repo.owner, self.repo.name)
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() {
                        c.to_ascii_lowercase()
                    } else {
                        '_'
                    }
                })
                .collect::<String>()
                .trim_matches('_')
                .to_owned();
            Some(locktender_git::RegenSandbox::Container(
                locktender_git::ContainerSandboxConfig {
                    bin: self.runner.docker.docker_bin.clone(),
                    image: self.runner.docker.image.clone(),
                    workdir: self.runner.docker.workdir.clone(),
                    namespace: if ns.is_empty() { "repo".into() } else { ns },
                    cache_mount: self.runner.docker.cache_mount.clone(),
                    network: self.runner.docker.network.clone(),
                    map_host_user: self.runner.docker.map_host_user,
                    extra_args: self.runner.docker.extra_args.clone(),
                },
            ))
        } else {
            None
        };
        let supports_push_ci_skip = !self.repo.forge.eq_ignore_ascii_case("github");
        EngineSettings {
            repo_slug: format!("{}/{}", self.repo.owner, self.repo.name),
            target_branch: self.repo.target_branch.clone(),
            gate_context: self.repo.gate_context.clone(),
            extra_fetch_refspecs,
            merge_strategy: self.queue.merge_strategy,
            queue: self.to_queue_config(),
            global_trigger_paths: self.queue.global_trigger_paths.clone(),
            fast_track_paths: self.queue.fast_track_paths.clone(),
            conflict_resolvers: self.queue.conflict_resolvers.clone(),
            regen_sandbox,
            supports_push_ci_skip,
            preserve_caches: self.runner.preserve_caches.clone(),
            transient_infra_patterns: self.runner.transient_infra_patterns.clone(),
            scopes: self.scopes.clone(),
            resources: self.runner.resources.clone(),
            flaky: self.flaky.clone(),
            telemetry: self.telemetry.clone(),
            open_prs: self.open_prs.clone(),
            plugins: self.plugins.clone(),
            advisor_cooldown_hours: self.runner.resources.advisor_cooldown_hours.max(1),
        }
    }
}
