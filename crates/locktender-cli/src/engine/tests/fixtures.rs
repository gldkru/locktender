//! Fixtures shared by the orchestrator tests: a git helper, settings, runners.

use std::collections::BTreeMap;
use std::time::Duration;

use locktender_core::{MainUpdatePolicy, MergeStrategy, QueueConfig, SlotId};
use locktender_git::GitEngine;
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use locktender_runner::{CiBackend, SlotPollOutcome, SlotRunSpec};
use locktender_tui::StageLogConfig;

use crate::config::{FlakyConfig, OpenPrsSection, ResourcesConfig};
use crate::engine::EngineSettings;

pub(super) fn git_in(dir: &std::path::Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "tester")
        .env("GIT_AUTHOR_EMAIL", "tester@example.com")
        .env("GIT_COMMITTER_NAME", "tester")
        .env("GIT_COMMITTER_EMAIL", "tester@example.com")
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?} failed");
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

pub(super) fn plain_settings(
    batch_slots: Vec<SlotId>,
    resources: ResourcesConfig,
) -> EngineSettings {
    EngineSettings {
        repo_slug: "corp/service".into(),
        target_branch: "main".into(),
        gate_context: "locktender/gate".into(),
        extra_fetch_refspecs: Vec::new(),
        merge_strategy: MergeStrategy::NoFf,
        queue: QueueConfig {
            max_batch_size: 4,
            batch_wait_secs: 0,
            aging_points_per_min: 2,
            monster_diff_files_threshold: 40,
            max_flaky_retries: 0,
            main_update_policy: MainUpdatePolicy::Smart,
            batch_slots,
            fast_slot: None,
            expected_full_run_secs: 30,
        },
        global_trigger_paths: Vec::new(),
        fast_track_paths: Vec::new(),
        conflict_resolvers: Vec::new(),
        regen_sandbox: None,
        supports_push_ci_skip: true,
        preserve_caches: Vec::new(),
        transient_infra_patterns: Vec::new(),
        scopes: BTreeMap::new(),
        resources,
        flaky: FlakyConfig::default(),
        telemetry: StageLogConfig::default(),
        open_prs: OpenPrsSection::default(),
        plugins: Vec::new(),
        advisor_cooldown_hours: 6,
    }
}

pub(super) fn true_runner(git: &GitEngine, pf_root: &std::path::Path) -> LocalSlotRunner {
    LocalSlotRunner::new(
        git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: pf_root.join("logs"),
            full_cmd: "true".into(),
            fast_cmd: "true".into(),
            timeout: Duration::from_secs(10),
            preserve_caches: Vec::new(),
            enforce_cgroup: false,
        },
    )
}

#[derive(Clone, Default)]
pub(super) struct RecordingCi(pub(super) std::sync::Arc<std::sync::Mutex<Vec<SlotRunSpec>>>);

impl CiBackend for RecordingCi {
    async fn start_slot(&self, spec: SlotRunSpec) -> Result<(), locktender_runner::AdapterError> {
        self.0.lock().unwrap().push(spec);
        Ok(())
    }
    async fn poll_slot(
        &self,
        _slot: SlotId,
    ) -> Result<SlotPollOutcome, locktender_runner::AdapterError> {
        Ok(SlotPollOutcome::Idle)
    }
    async fn cancel_slot(&self, _slot: SlotId) -> Result<(), locktender_runner::AdapterError> {
        Ok(())
    }
}
