//! One repository queue inside the broker: forge, runner and orchestrator wiring, sync backoff.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use anyhow::Context;
use locktender_forge::external_forge::{ExternalForge, ExternalForgeConfig};
use locktender_forge::github::{GitHubForge, GitHubForgeConfig};
use locktender_forge::gitlab::{GitLabForge, GitLabForgeConfig};
use locktender_forge::ratelimit::RateLimiter;
use locktender_git::{GitEngine, GitError, NetworkLimits};
use locktender_runner::docker_runner::{
    DockerSlotRunner, DockerSlotRunnerConfig, LocalSlotBackend,
};
use locktender_runner::external_ci::{ExternalCiBackend, ExternalCiConfig};
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use locktender_runner::remote_runner::{ClusterSlotRunner, RemoteRunnerSharedConfig};

use crate::config::AppConfig;
use crate::engine::Orchestrator;
use crate::git_forge::{GitBranchForge, RuntimeForge};
use crate::retention::RetentionJob;
use crate::store::{SqliteStore, unix_now};

pub type RuntimeOrchestrator = Orchestrator<RuntimeForge, ClusterSlotRunner<LocalSlotBackend>>;

/// Longest pause between remote syncs of a repo whose syncs keep failing.
const MAX_SYNC_ERROR_BACKOFF: Duration = Duration::from_secs(300);
/// A fetch taking longer continues in the background while other repos are served.
const FETCH_GRACE: Duration = Duration::from_secs(3);
const RETENTION_EVERY: Duration = Duration::from_secs(60 * 60);

/// Remote fetch of one repo as seen by the current pass.
pub(super) enum FetchStep {
    /// Still running: the repo must not be ticked, its refs are changing.
    Running,
    NotNeeded,
    Done(anyhow::Result<()>),
}

pub struct ManagedRepoInstance {
    pub slug: String,
    pub root_dir: PathBuf,
    pub poll_every: Duration,
    /// Earliest regular remote sync; set after every attempt (stretched by forge rate-limit
    /// hints and the error backoff), so a failing or throttled repo never resyncs every tick.
    pub next_sync_at: Instant,
    /// Consecutive failed sync attempts (drives the exponential error backoff).
    pub consecutive_sync_failures: u32,
    /// Forge REST budget; stretches `poll_every` while the forge asks callers to slow down.
    pub rate_limit: Option<RateLimiter>,
    /// [`AppConfig::restart_key`] the instance was built from.
    pub restart_key: String,
    /// Removed from the project set (or changed beyond hot settings): drains, then is released.
    pub retiring: bool,
    pub orch: RuntimeOrchestrator,
    /// Fetch that outlived [`FETCH_GRACE`].
    fetch: Option<tokio::task::JoinHandle<Result<(), GitError>>>,
    retention: RetentionJob,
    next_retention_at: Instant,
    retention_task: Option<tokio::task::JoinHandle<()>>,
}

impl ManagedRepoInstance {
    /// Starts a fetch when `due`, or picks up the one already running.
    pub(super) async fn advance_fetch(&mut self, due: bool) -> FetchStep {
        // Only a fresh fetch is worth waiting for; a slow one is just polled on each pass.
        let (mut task, grace) = match self.fetch.take() {
            Some(task) => (task, Duration::ZERO),
            None if due => (self.orch.spawn_fetch(), FETCH_GRACE),
            None => return FetchStep::NotNeeded,
        };
        match tokio::time::timeout(grace, &mut task).await {
            Ok(Ok(res)) => FetchStep::Done(res.map_err(anyhow::Error::from)),
            Ok(Err(join_err)) => FetchStep::Done(Err(join_err.into())),
            Err(_) => {
                self.fetch = Some(task);
                FetchStep::Running
            }
        }
    }

    pub(super) fn is_fetching(&self) -> bool {
        self.fetch.is_some()
    }

    /// Deletes expired logs and telemetry in the background, once per [`RETENTION_EVERY`].
    pub(super) fn run_retention_if_due(&mut self, now: Instant) {
        if now < self.next_retention_at
            || self
                .retention_task
                .as_ref()
                .is_some_and(|t| !t.is_finished())
        {
            return;
        }
        self.next_retention_at = now + RETENTION_EVERY;
        let job = self.retention.clone();
        let slug = self.slug.clone();
        self.retention_task = Some(tokio::task::spawn_blocking(move || {
            match job.run(std::time::SystemTime::now()) {
                Ok(r) if r.log_files > 0 || r.rows > 0 => println!(
                    "[locktender:{slug}] retention: deleted {} log file(s) ({} MiB) and {} telemetry row(s)",
                    r.log_files,
                    r.log_bytes >> 20,
                    r.rows
                ),
                Ok(_) => {}
                Err(err) => eprintln!("[locktender:{slug}] retention failed: {err:#}"),
            }
        }));
    }

    /// Whether this tick should sync with the remote. A webhook pulls the next poll forward,
    /// but never into a rate-limit block, a forge slow-down request, or an error backoff.
    pub(super) fn sync_due(&self, now: Instant, webhook: bool) -> bool {
        let limiter = self.rate_limit.as_ref();
        if limiter.and_then(RateLimiter::blocked_for).is_some() {
            // Every forge call would fail fast anyway; don't fetch just to hit the block.
            return false;
        }
        if now >= self.next_sync_at {
            return true;
        }
        webhook
            && self.consecutive_sync_failures == 0
            && limiter.and_then(RateLimiter::poll_backoff).is_none()
    }

    pub(super) fn record_sync_attempt(&mut self, now: Instant, ok: bool) {
        self.consecutive_sync_failures = if ok {
            0
        } else {
            self.consecutive_sync_failures.saturating_add(1)
        };
        let error_backoff = match self.consecutive_sync_failures {
            0 => Duration::ZERO,
            n => self
                .poll_every
                .saturating_mul(1 << n.min(8))
                .min(MAX_SYNC_ERROR_BACKOFF),
        };
        let forge_hint = self
            .rate_limit
            .as_ref()
            .and_then(RateLimiter::poll_backoff)
            .unwrap_or_default();
        let delay = self.poll_every.max(forge_hint).max(error_backoff);
        self.next_sync_at = now.checked_add(delay).unwrap_or(now);
    }
}

pub fn build_repo_instance(
    cfg: &AppConfig,
    github_api_base: &str,
) -> anyhow::Result<ManagedRepoInstance> {
    build_cancellable(cfg, github_api_base, Arc::default())
}

/// [`build_repo_instance`] whose clone, fetches and pushes stop once `cancel` is set.
pub(super) fn build_cancellable(
    cfg: &AppConfig,
    github_api_base: &str,
    cancel: Arc<AtomicBool>,
) -> anyhow::Result<ManagedRepoInstance> {
    let git = GitEngine::new(
        cfg.storage.root_dir.join("bare.git"),
        cfg.storage.root_dir.join("slots"),
    )
    .with_network_limits(NetworkLimits {
        timeout: Duration::from_secs(cfg.repo.git_timeout_secs),
        cancel,
    });
    git.ensure_bare_repo(&cfg.repo.remote_url)?;
    let forge = build_forge(cfg, &git, github_api_base)?;
    assemble_repo_instance(cfg, git, forge)
}

fn build_forge(
    cfg: &AppConfig,
    git: &GitEngine,
    github_api_base: &str,
) -> anyhow::Result<RuntimeForge> {
    let db_path = cfg.storage.root_dir.join("state.db");
    let slug = cfg.slug();
    Ok(match cfg.repo.forge.to_ascii_lowercase().as_str() {
        "git" => RuntimeForge::Git(GitBranchForge::new(
            git.clone(),
            db_path.clone(),
            cfg.repo.target_branch.clone(),
        )),
        "gitlab" => {
            let token = std::env::var("GITLAB_TOKEN").context(
                "GITLAB_TOKEN environment variable is required for `forge = \"gitlab\"`",
            )?;
            let api_base = cfg
                .repo
                .gitlab_api_base
                .clone()
                .unwrap_or_else(|| "https://gitlab.com/api/v4".into());
            let project_id = cfg
                .repo
                .gitlab_project_id
                .clone()
                .unwrap_or_else(|| slug.clone());
            RuntimeForge::GitLab(GitLabForge::new(GitLabForgeConfig {
                api_base,
                project_id,
                target_branch: cfg.repo.target_branch.clone(),
                token,
                labels: cfg.to_label_mapping(),
            })?)
        }
        "external" => RuntimeForge::External(ExternalForge::new(
            git.clone(),
            ExternalForgeConfig {
                repo_slug: slug.clone(),
                target_branch: cfg.repo.target_branch.clone(),
                labels: cfg.to_label_mapping(),
                list_prs_cmd: cfg.repo.external_forge.list_prs_cmd.clone(),
                list_open_prs_cmd: cfg.repo.external_forge.list_open_prs_cmd.clone(),
                set_status_cmd: cfg.repo.external_forge.set_status_cmd.clone(),
                reject_pr_cmd: cfg.repo.external_forge.reject_pr_cmd.clone(),
                comment_pr_cmd: cfg.repo.external_forge.comment_pr_cmd.clone(),
                finalize_pr_cmd: cfg.repo.external_forge.finalize_pr_cmd.clone(),
                hook_timeout_secs: cfg.repo.external_forge.hook_timeout_secs,
                env: cfg.repo.external_forge.env.clone(),
            },
        )),
        _ => {
            let token = std::env::var("GITHUB_TOKEN").context(
                "GITHUB_TOKEN environment variable is required for `forge = \"github\"`",
            )?;
            RuntimeForge::GitHub(GitHubForge::new(GitHubForgeConfig {
                api_base: github_api_base.to_owned(),
                owner: cfg.repo.owner.clone(),
                repo: cfg.repo.name.clone(),
                target_branch: cfg.repo.target_branch.clone(),
                token,
                labels: cfg.to_label_mapping(),
            })?)
        }
    })
}

/// Wires the runner, store and orchestrator of one repo around an already built forge.
pub(super) fn assemble_repo_instance(
    cfg: &AppConfig,
    git: GitEngine,
    forge: RuntimeForge,
) -> anyhow::Result<ManagedRepoInstance> {
    let db_path = cfg.storage.root_dir.join("state.db");
    let is_git_forge = matches!(forge, RuntimeForge::Git(_));
    let slug = cfg.slug();
    let rate_limit = match &forge {
        RuntimeForge::GitHub(f) => Some(f.rate_limiter()),
        RuntimeForge::GitLab(f) => Some(f.rate_limiter()),
        RuntimeForge::Git(_) | RuntimeForge::External(_) => None,
    };

    let logs_dir = cfg.storage.root_dir.join("logs");
    let slot_timeout = Duration::from_secs(cfg.runner.timeout_mins.max(1) * 60);
    let local_ci = match cfg.runner.backend.as_str() {
        "docker_slots" => LocalSlotBackend::Docker(DockerSlotRunner::new(
            git.clone(),
            DockerSlotRunnerConfig {
                namespace: format!("{}_{}", cfg.repo.owner, cfg.repo.name),
                docker_bin: cfg.runner.docker.docker_bin.clone(),
                image: cfg.runner.docker.image.clone(),
                workdir: cfg.runner.docker.workdir.clone(),
                cache_mount: cfg.runner.docker.cache_mount.clone(),
                shm_size: cfg.runner.docker.shm_size.clone(),
                network: cfg.runner.docker.network.clone(),
                map_host_user: cfg.runner.docker.map_host_user,
                extra_args: cfg.runner.docker.extra_args.clone(),
                env_passthrough: cfg.runner.docker.env_passthrough.clone(),
                logs_dir: logs_dir.clone(),
                full_cmd: cfg.runner.full_cmd.clone(),
                fast_cmd: cfg.runner.fast_cmd.clone(),
                timeout: slot_timeout,
                preserve_caches: cfg.runner.preserve_caches.clone(),
            },
        )),
        "external_ci" => LocalSlotBackend::External(ExternalCiBackend::new(
            git.clone(),
            ExternalCiConfig {
                push_staging_ref: cfg.runner.external.push_staging_ref.clone(),
                cleanup_staging_ref: cfg.runner.external.cleanup_staging_ref,
                poll_interval_secs: cfg.runner.external.poll_interval_secs,
                hook_timeout_secs: cfg.runner.external.hook_timeout_secs,
                start_cmd: cfg.runner.external.start_cmd.clone(),
                poll_cmd: cfg.runner.external.poll_cmd.clone(),
                cancel_cmd: cfg.runner.external.cancel_cmd.clone(),
                env: cfg.runner.external.env.clone(),
                logs_dir: logs_dir.clone(),
                run_timeout: slot_timeout,
            },
        )),
        _ => LocalSlotBackend::Host(LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: logs_dir.clone(),
                full_cmd: cfg.runner.full_cmd.clone(),
                fast_cmd: cfg.runner.fast_cmd.clone(),
                timeout: slot_timeout,
                preserve_caches: cfg.runner.preserve_caches.clone(),
                enforce_cgroup: cfg.runner.resources.enforce_cgroup,
            },
        )),
    };

    let ci = ClusterSlotRunner::new(
        git.clone(),
        local_ci,
        RemoteRunnerSharedConfig {
            logs_dir,
            full_cmd: cfg.runner.full_cmd.clone(),
            fast_cmd: cfg.runner.fast_cmd.clone(),
            timeout: slot_timeout,
            preserve_caches: cfg.runner.preserve_caches.clone(),
        },
        cfg.runner
            .remote_slots
            .iter()
            .map(|r| r.to_node_config())
            .collect(),
    );

    let store = SqliteStore::open(&db_path)?;
    let restored = store.load_for_daemon_boot()?;
    let settings = cfg.to_engine_settings();

    let db_for_land_hook = db_path.clone();
    let mut orch = Orchestrator::new(restored, settings, git, forge, ci, store);
    if is_git_forge {
        orch = orch.with_on_landed_hook(move |merged_ids, new_tip| {
            if let Ok(s) = SqliteStore::open(&db_for_land_hook) {
                let _ = s.mark_branches_merged(merged_ids, new_tip, unix_now());
            }
        });
    }

    Ok(ManagedRepoInstance {
        slug,
        root_dir: cfg.storage.root_dir.clone(),
        poll_every: Duration::from_secs(cfg.repo.poll_interval_secs.max(2)),
        next_sync_at: Instant::now(),
        consecutive_sync_failures: 0,
        rate_limit,
        restart_key: cfg.restart_key(),
        retiring: false,
        orch,
        fetch: None,
        retention: RetentionJob::new(cfg),
        next_retention_at: Instant::now(),
        retention_task: None,
    })
}
