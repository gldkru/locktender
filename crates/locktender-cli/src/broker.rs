//! Single-Daemon Multi-Repository Shared Runner Broker & Webhook Loop (`[[repos]]` / `include_configs`).
//!
//! Hosts 1..N independent repository queues (`QueueState`, `bare.git`, `state.db`, warm `slots/`)
//! inside a single `locktender daemon` process arbitrated by live cross-repo CPU/RAM reservation accounting,
//! priority-aware fair round-robin scheduling, `mtime` config hot-reload, and `<10 ms` HTTP webhooks.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Context;
use locktender_core::UnixSecs;
use locktender_forge::external_forge::{ExternalForge, ExternalForgeConfig};
use locktender_forge::github::{GitHubForge, GitHubForgeConfig};
use locktender_forge::gitlab::{GitLabForge, GitLabForgeConfig};
use locktender_forge::ratelimit::RateLimiter;
use locktender_forge::webhooks::{WebhookWakeEvent, spawn_webhook_listener_with_policy};
use locktender_git::GitEngine;
use locktender_runner::CiBackend;
use locktender_runner::docker_runner::{DockerSlotRunner, DockerSlotRunnerConfig, LocalSlotBackend};
use locktender_runner::external_ci::{ExternalCiBackend, ExternalCiConfig};
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use locktender_runner::remote_runner::{ClusterSlotRunner, RemoteRunnerSharedConfig};

use crate::config::AppConfig;
use crate::engine::Orchestrator;
use crate::git_forge::{GitBranchForge, RuntimeForge};
use crate::store::{SqliteStore, unix_now};
use crate::upgrade::{Fingerprint, UpgradeStep, UpgradeWatcher, build_version, gate_binary};

/// Why [`run_daemon`] returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DaemonExit {
    /// Ctrl-C / SIGINT.
    Shutdown,
    /// A validated new binary is installed and nothing is running: restart on it.
    Upgrade,
}

pub type RuntimeOrchestrator = Orchestrator<RuntimeForge, ClusterSlotRunner<LocalSlotBackend>>;

/// Longest pause between remote syncs of a repo whose syncs keep failing.
const MAX_SYNC_ERROR_BACKOFF: Duration = Duration::from_secs(300);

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
    pub orch: RuntimeOrchestrator,
}

impl ManagedRepoInstance {
    /// Whether this tick should sync with the remote. A webhook pulls the next poll forward,
    /// but never into a rate-limit block, a forge slow-down request, or an error backoff.
    fn sync_due(&self, now: Instant, webhook: bool) -> bool {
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

    fn record_sync_attempt(&mut self, now: Instant, ok: bool) {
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

/// Coalesces webhook wakeups: a webhook only marks its repo hint dirty, and each hint gets at
/// most one webhook-triggered sync per debounce window (leading edge immediately, the rest
/// coalesced into one trailing sync once the window elapses). Only hints naming a managed repo
/// (or `*`) are tracked, so unauthenticated webhook traffic cannot grow its state.
#[derive(Debug)]
pub struct WebhookDebouncer {
    window: Duration,
    /// Lowercase slugs of managed repos plus `*`.
    known: BTreeSet<String>,
    last_sync: BTreeMap<String, Instant>,
    dirty: BTreeSet<String>,
}

impl WebhookDebouncer {
    pub fn new<'a>(window: Duration, repo_slugs: impl IntoIterator<Item = &'a str>) -> Self {
        let mut known: BTreeSet<String> =
            repo_slugs.into_iter().map(str::to_ascii_lowercase).collect();
        known.insert("*".to_owned());
        Self {
            window,
            known,
            last_sync: BTreeMap::new(),
            dirty: BTreeSet::new(),
        }
    }

    pub fn set_window(&mut self, window: Duration) {
        self.window = window;
    }

    /// Marks a (lowercase) hint dirty; hints naming no managed repo are dropped.
    pub fn mark_dirty(&mut self, hint: String) {
        if self.known.contains(&hint) {
            self.dirty.insert(hint);
        }
    }

    /// Dirty hints whose window has elapsed at `now`; they are recorded as synced at `now`.
    pub fn take_due(&mut self, now: Instant) -> Vec<String> {
        let due: Vec<String> = self
            .dirty
            .iter()
            .filter(|h| {
                self.last_sync
                    .get(*h)
                    .is_none_or(|prev| now.saturating_duration_since(*prev) >= self.window)
            })
            .cloned()
            .collect();
        for h in &due {
            self.dirty.remove(h);
            self.last_sync.insert(h.clone(), now);
        }
        due
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Wake {
    Tick,
    Webhook(String),
}

fn slot_ticker(period: Duration) -> tokio::time::Interval {
    let mut ticker = tokio::time::interval(period);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker
}

/// Next daemon wakeup. The ticker lives across calls, so webhook traffic never postpones ticks.
async fn next_wake(
    ticker: &mut tokio::time::Interval,
    webhook_rx: &mut Option<tokio::sync::mpsc::UnboundedReceiver<WebhookWakeEvent>>,
) -> Wake {
    loop {
        tokio::select! {
            _ = ticker.tick() => return Wake::Tick,
            ev = async {
                match webhook_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => match ev {
                Some(ev) => {
                    return Wake::Webhook(
                        ev.repo_hint.as_deref().unwrap_or("*").to_ascii_lowercase(),
                    );
                }
                None => *webhook_rx = None,
            },
        }
    }
}

pub fn build_repo_instance(
    cfg: &AppConfig,
    github_api_base: &str,
) -> anyhow::Result<ManagedRepoInstance> {
    let git = GitEngine::new(
        cfg.storage.root_dir.join("bare.git"),
        cfg.storage.root_dir.join("slots"),
    );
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
    let slug = format!("{}/{}", cfg.repo.owner, cfg.repo.name);
    Ok(match cfg.repo.forge.to_ascii_lowercase().as_str() {
        "git" => RuntimeForge::Git(GitBranchForge::new(
            git.clone(),
            db_path.clone(),
            cfg.repo.target_branch.clone(),
        )),
        "gitlab" => {
            let token = std::env::var("GITLAB_TOKEN")
                .context("GITLAB_TOKEN environment variable is required for `forge = \"gitlab\"`")?;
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
            let token = std::env::var("GITHUB_TOKEN")
                .context("GITHUB_TOKEN environment variable is required for `forge = \"github\"`")?;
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
fn assemble_repo_instance(
    cfg: &AppConfig,
    git: GitEngine,
    forge: RuntimeForge,
) -> anyhow::Result<ManagedRepoInstance> {
    let db_path = cfg.storage.root_dir.join("state.db");
    let is_git_forge = matches!(forge, RuntimeForge::Git(_));
    let slug = format!("{}/{}", cfg.repo.owner, cfg.repo.name);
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
        orch,
    })
}

pub struct MultiRepoBroker {
    pub instances: Vec<ManagedRepoInstance>,
    round_robin_cursor: usize,
}

impl MultiRepoBroker {
    pub fn new(instances: Vec<ManagedRepoInstance>) -> Self {
        Self {
            instances,
            round_robin_cursor: 0,
        }
    }

    fn scheduling_order(&self, now: UnixSecs) -> Vec<usize> {
        let n = self.instances.len();
        let mut indices: Vec<usize> = (0..n).collect();
        let cursor = self.round_robin_cursor;

        indices.sort_by(|&a, &b| {
            let wait_a = self.instances[a]
                .orch
                .state
                .ordered_waiting(now, self.instances[a].orch.settings.queue.aging_points_per_min);
            let wait_b = self.instances[b]
                .orch
                .state
                .ordered_waiting(now, self.instances[b].orch.settings.queue.aging_points_per_min);

            let p0_a = wait_a.first().is_some_and(|c| c.priority.is_emergency());
            let p0_b = wait_b.first().is_some_and(|c| c.priority.is_emergency());
            let score_a = wait_a.first().map_or(i64::MIN, |c| {
                c.priority.effective_score(
                    c.enqueued_at,
                    now,
                    self.instances[a].orch.settings.queue.aging_points_per_min,
                )
            });
            let score_b = wait_b.first().map_or(i64::MIN, |c| {
                c.priority.effective_score(
                    c.enqueued_at,
                    now,
                    self.instances[b].orch.settings.queue.aging_points_per_min,
                )
            });
            let rr_a = (a + n - (cursor % n.max(1))) % n.max(1);
            let rr_b = (b + n - (cursor % n.max(1))) % n.max(1);

            p0_b.cmp(&p0_a)
                .then_with(|| score_b.cmp(&score_a))
                .then_with(|| rr_a.cmp(&rr_b))
        });

        indices
    }

    fn peer_resources_excluding(&self, target_idx: usize) -> (u32, u64) {
        let mut cores = 0u32;
        let mut ram_mb = 0u64;
        for (idx, inst) in self.instances.iter().enumerate() {
            if idx == target_idx {
                continue;
            }
            let (c, r) = inst.orch.active_reserved_resources();
            cores = cores.saturating_add(c);
            ram_mb = ram_mb.saturating_add(r);
        }
        (cores, ram_mb)
    }

    /// One reconcile pass over every repo. `webhook_hints` are all webhook hints due this pass
    /// (lowercase slugs or `*`): matching repos sync in this same pass, so any number of dirty
    /// repos costs a single pass. `mono` is the monotonic clock used for sync scheduling.
    pub async fn tick_all(&mut self, now: UnixSecs, mono: Instant, webhook_hints: &[String]) {
        if self.instances.is_empty() {
            return;
        }
        let webhook_all = webhook_hints.iter().any(|h| h == "*");
        let order = self.scheduling_order(now);
        for idx in order {
            let (peer_cores, peer_ram_mb) = self.peer_resources_excluding(idx);
            let inst = &mut self.instances[idx];
            inst.orch.set_peer_reserved_resources(peer_cores, peer_ram_mb);

            let matches_webhook = webhook_all
                || webhook_hints
                    .iter()
                    .any(|hint| inst.slug.eq_ignore_ascii_case(hint));
            let do_sync = inst.sync_due(mono, matches_webhook);
            let started = Instant::now();
            let res = inst.orch.tick(now, do_sync).await;
            if do_sync {
                // Anchor the next sync at the end of this (possibly slow) tick, so its backoff
                // is not already in the past.
                inst.record_sync_attempt(mono + started.elapsed(), res.is_ok());
            }
            if let Err(err) = res {
                eprintln!("[locktender:{}] reconcile tick error: {err:#}", inst.slug);
            }
        }
        self.round_robin_cursor = self.round_robin_cursor.wrapping_add(1);
    }

    pub fn set_draining(&mut self, draining: bool) {
        for inst in &mut self.instances {
            inst.orch.set_draining(draining);
        }
    }

    pub fn is_idle(&self) -> bool {
        self.instances.iter().all(|inst| inst.orch.is_idle())
    }

    pub async fn shutdown_all(&self) {
        for inst in &self.instances {
            for s in inst.orch.all_slots() {
                let _ = CiBackend::cancel_slot(&inst.orch.ci, s).await;
            }
            inst.orch.flush_plugins().await;
        }
    }

    /// Applies hot-reloaded configurations matched by `root_dir` (falling back to `slug`),
    /// never by positional array index so reordering `[[repos]]` cannot cross-wire settings.
    pub fn apply_hot_reload(&mut self, updated_cfgs: &[AppConfig]) -> usize {
        let mut applied = 0usize;
        for inst in &mut self.instances {
            let matched = updated_cfgs
                .iter()
                .find(|rc| rc.storage.root_dir == inst.root_dir)
                .or_else(|| {
                    updated_cfgs.iter().find(|rc| {
                        format!("{}/{}", rc.repo.owner, rc.repo.name)
                            .eq_ignore_ascii_case(&inst.slug)
                    })
                });
            if let Some(new_rc) = matched {
                inst.poll_every = Duration::from_secs(new_rc.repo.poll_interval_secs.max(2));
                inst.orch
                    .apply_hot_reloaded_settings(new_rc.to_engine_settings());
                applied += 1;
            }
        }
        applied
    }
}

fn snapshot_config_mtimes(primary_path: &Path, cfg: &AppConfig) -> Vec<(PathBuf, Option<SystemTime>)> {
    let base_dir = primary_path.parent().unwrap_or_else(|| Path::new("."));
    let mut paths = vec![primary_path.to_path_buf()];
    for inc in &cfg.include_configs {
        paths.push(if inc.is_absolute() {
            inc.clone()
        } else {
            base_dir.join(inc)
        });
    }
    paths
        .into_iter()
        .map(|p| {
            let mtime = std::fs::metadata(&p).and_then(|m| m.modified()).ok();
            (p, mtime)
        })
        .collect()
}

pub async fn run_daemon(config_path: &Path, github_api_base: &str) -> anyhow::Result<DaemonExit> {
    let primary_cfg = AppConfig::from_file(config_path)?;
    let repo_configs = primary_cfg.expand_repo_configs(config_path)?;

    let mut instances = Vec::with_capacity(repo_configs.len());
    for rc in &repo_configs {
        instances.push(build_repo_instance(rc, github_api_base)?);
    }
    let mut broker = MultiRepoBroker::new(instances);

    let mut webhook_rx = if primary_cfg.webhooks.enabled {
        let secret = std::env::var(&primary_cfg.webhooks.secret_env)
            .ok()
            .filter(|s| !s.trim().is_empty());
        let (addr, rx, _handle) = spawn_webhook_listener_with_policy(
            &primary_cfg.webhooks.bind,
            secret,
            primary_cfg.webhooks.allow_unsigned,
        )
        .await
        .with_context(|| {
            format!(
                "failed to bind `[webhooks] bind = {:?}` (secret_env = {:?})",
                primary_cfg.webhooks.bind, primary_cfg.webhooks.secret_env
            )
        })?;
        println!(
            "locktender webhook listener online: http://{addr} (/webhooks/github, /webhooks/gitlab, /healthz)"
        );
        Some(rx)
    } else {
        None
    };

    let slugs: Vec<&str> = broker.instances.iter().map(|i| i.slug.as_str()).collect();
    println!(
        "locktender daemon online ({}): managing {} repo(s) {:?} (webhooks={})",
        build_version(),
        broker.instances.len(),
        slugs,
        primary_cfg.webhooks.enabled
    );
    let mut upgrade = UpgradeWatcher::for_current_exe();
    if upgrade.is_none() {
        eprintln!("[locktender] cannot resolve own executable: in-place upgrades disabled");
    }
    let mut gate_task: Option<(Fingerprint, tokio::task::JoinHandle<Result<(), String>>)> = None;

    let mut ticker = slot_ticker(Duration::from_secs(1));
    let mut debouncer = WebhookDebouncer::new(
        Duration::from_millis(primary_cfg.webhooks.debounce_ms),
        broker.instances.iter().map(|i| i.slug.as_str()),
    );
    let mut watched_cfg_snapshot = snapshot_config_mtimes(config_path, &primary_cfg);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!("locktender shutting down cleanly: cancelling active warm slots...");
                broker.shutdown_all().await;
                return Ok(DaemonExit::Shutdown);
            }
            wake = next_wake(&mut ticker, &mut webhook_rx) => {
                if let Wake::Webhook(hint_key) = wake {
                    debouncer.mark_dirty(hint_key);
                    let due = debouncer.take_due(Instant::now());
                    if !due.is_empty() {
                        broker.tick_all(unix_now(), Instant::now(), &due).await;
                    }
                    continue;
                }
                let cur_snapshot: Vec<(PathBuf, Option<SystemTime>)> = watched_cfg_snapshot
                    .iter()
                    .map(|(p, _)| (p.clone(), std::fs::metadata(p).and_then(|m| m.modified()).ok()))
                    .collect();
                if cur_snapshot != watched_cfg_snapshot {
                    match AppConfig::from_file(config_path).and_then(|c| {
                        let expanded = c.expand_repo_configs(config_path)?;
                        Ok((c, expanded))
                    }) {
                        Ok((new_primary, updated_cfgs)) => {
                            debouncer.set_window(Duration::from_millis(new_primary.webhooks.debounce_ms));
                            watched_cfg_snapshot = snapshot_config_mtimes(config_path, &new_primary);
                            let applied = broker.apply_hot_reload(&updated_cfgs);
                            println!(
                                "[locktender] hot-reloaded config {} across {}/{} repo(s)",
                                config_path.display(),
                                applied,
                                broker.instances.len()
                            );
                        }
                        Err(err) => {
                            watched_cfg_snapshot = cur_snapshot;
                            eprintln!(
                                "[locktender] ignoring invalid hot-reload config {}: {err:#}",
                                config_path.display()
                            );
                        }
                    }
                }

                // Flush coalesced webhook wakeups whose debounce window has elapsed.
                let ready_hints = debouncer.take_due(Instant::now());
                broker.tick_all(unix_now(), Instant::now(), &ready_hints).await;

                let Some(watcher) = upgrade.as_mut() else {
                    continue;
                };
                let mut steps = Vec::with_capacity(2);
                if gate_task.as_ref().is_some_and(|(_, task)| task.is_finished())
                    && let Some((fp, task)) = gate_task.take()
                {
                    let verdict = task.await.unwrap_or_else(|err| Err(err.to_string()));
                    match &verdict {
                        Ok(()) => println!(
                            "[locktender] new binary {} passed check-config",
                            watcher.exe().display()
                        ),
                        Err(reason) => eprintln!(
                            "[locktender] new binary {} rejected, staying on {}: {reason}",
                            watcher.exe().display(),
                            build_version()
                        ),
                    }
                    steps.push(watcher.gate_result(fp, verdict.is_ok(), Instant::now()));
                }
                steps.push(watcher.poll(
                    Fingerprint::of(watcher.exe()),
                    broker.is_idle(),
                    Instant::now(),
                ));
                for step in steps {
                    match step {
                        UpgradeStep::None => {}
                        UpgradeStep::Gate(fp) => {
                            let exe = watcher.exe().to_path_buf();
                            let cfg = config_path.to_path_buf();
                            gate_task = Some((
                                fp,
                                tokio::spawn(async move { gate_binary(&exe, &cfg).await }),
                            ));
                        }
                        UpgradeStep::StartDrain => {
                            println!(
                                "[locktender] draining for upgrade: no new slot runs; restarting once idle"
                            );
                            broker.set_draining(true);
                        }
                        UpgradeStep::StopDrain => {
                            println!("[locktender] upgrade drain cancelled: binary changed again");
                            broker.set_draining(false);
                        }
                        UpgradeStep::Exit { forced } => {
                            println!(
                                "[locktender] restarting on new binary ({}): leaving {}",
                                if forced { "drain deadline passed, cancelling active slots" } else { "idle" },
                                build_version()
                            );
                            broker.shutdown_all().await;
                            return Ok(DaemonExit::Upgrade);
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use locktender_core::{CommitSha, Priority};
    use tempfile::TempDir;

    #[test]
    fn webhook_burst_within_window_triggers_exactly_one_sync_then_one_trailing() {
        let window = Duration::from_secs(2);
        let mut d = WebhookDebouncer::new(window, ["Acme/App", "acme/other"]);
        let t0 = Instant::now();
        let mut syncs = Vec::new();
        for i in 0..20u64 {
            let at = t0 + Duration::from_millis(i * 50);
            d.mark_dirty("acme/app".into());
            syncs.extend(d.take_due(at).into_iter().map(|h| (h, at)));
        }
        assert_eq!(syncs, vec![("acme/app".to_owned(), t0)]);
        // Still inside the window: the coalesced burst waits.
        assert!(d.take_due(t0 + Duration::from_millis(1_999)).is_empty());
        // Window elapsed: one trailing sync for the whole burst, then nothing.
        assert_eq!(d.take_due(t0 + window), vec!["acme/app".to_owned()]);
        assert!(d.take_due(t0 + window * 5).is_empty());
        // Other repos are debounced independently.
        d.mark_dirty("acme/other".into());
        assert_eq!(d.take_due(t0 + window), vec!["acme/other".to_owned()]);
    }

    #[tokio::test]
    async fn webhook_flood_never_postpones_regular_ticks() {
        let period = Duration::from_millis(50);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let flood = tokio::spawn(async move {
            loop {
                if tx
                    .send(WebhookWakeEvent {
                        repo_hint: Some("Acme/App".into()),
                        source: "github".into(),
                    })
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let mut rx = Some(rx);
        let mut ticker = slot_ticker(period);
        let mut d = WebhookDebouncer::new(Duration::from_secs(2), ["acme/app"]);
        let (mut ticks, mut syncs) = (0, 0);
        let started = Instant::now();
        while started.elapsed() < Duration::from_millis(600) {
            match next_wake(&mut ticker, &mut rx).await {
                Wake::Tick => ticks += 1,
                Wake::Webhook(hint) => {
                    assert_eq!(hint, "acme/app");
                    d.mark_dirty(hint);
                    syncs += d.take_due(Instant::now()).len();
                }
            }
        }
        drop(rx);
        flood.abort();
        assert!(ticks >= 8, "ticks starved by webhook flood: {ticks}");
        assert_eq!(syncs, 1, "one webhook-triggered sync per debounce window");
    }

    #[test]
    fn webhook_debouncer_ignores_hints_for_unmanaged_repos() {
        let mut d = WebhookDebouncer::new(Duration::from_secs(2), ["Acme/App"]);
        let t0 = Instant::now();
        for i in 0..1_000 {
            d.mark_dirty(format!("attacker/repo-{i}"));
        }
        assert!(d.take_due(t0).is_empty(), "unknown repos must never trigger a sync");
        assert!(d.dirty.is_empty() && d.last_sync.is_empty(), "state must stay bounded");
        d.mark_dirty("acme/app".into());
        d.mark_dirty("*".into());
        assert_eq!(d.take_due(t0), vec!["*".to_owned(), "acme/app".to_owned()]);
    }

    /// Two `git`-forge repos (`corp/repo-alpha`, `corp/repo-beta`), each with a pushed
    /// `feat/one` branch. Returns the expanded configs, origin paths and `feat/one` shas.
    fn two_repo_setup(tmp: &Path) -> (Vec<AppConfig>, Vec<PathBuf>, Vec<CommitSha>) {
        let run_git = |dir: &Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "alice")
                .env("GIT_AUTHOR_EMAIL", "alice@corp.local")
                .env("GIT_COMMITTER_NAME", "alice")
                .env("GIT_COMMITTER_EMAIL", "alice@corp.local")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        let mut origins = Vec::new();
        let mut pr_shas = Vec::new();

        for name in ["repo-alpha", "repo-beta"] {
            let origin = tmp.join(format!("{name}.git"));
            let work = tmp.join(format!("work-{name}"));
            std::fs::create_dir_all(&work).unwrap();
            run_git(tmp, &["init", "--bare", origin.to_str().unwrap()]);
            run_git(&work, &["init", "-b", "main"]);
            run_git(&work, &["remote", "add", "origin", origin.to_str().unwrap()]);
            std::fs::write(work.join("README.md"), format!("# {name}\n")).unwrap();
            run_git(&work, &["add", "."]);
            run_git(&work, &["commit", "-m", "init"]);
            run_git(&work, &["push", "origin", "main"]);

            run_git(&work, &["checkout", "-b", "feat/one"]);
            std::fs::write(work.join("mod.txt"), format!("{name}-v2\n")).unwrap();
            run_git(&work, &["add", "."]);
            run_git(&work, &["commit", "-m", "feat one"]);
            let sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
            run_git(&work, &["push", "origin", "feat/one"]);

            origins.push(origin);
            pr_shas.push(sha);
        }

        let root_a = tmp.join("locktender-a");
        let root_b = tmp.join("locktender-b");
        let cfg_path = tmp.join("broker.toml");
        std::fs::write(
            &cfg_path,
            format!(
                r#"
[repo]
forge = "git"
owner = "corp"
name = "repo-alpha"
target_branch = "main"
remote_url = "{}"
poll_interval_secs = 2
gate_context = "locktender/gate"

[storage]
root_dir = "{}"

[queue]
max_batch_size = 4
batch_wait_secs = 0
aging_points_per_min = 2
monster_diff_files_threshold = 40
max_flaky_retries = 1
main_update_policy = "smart"

[labels]
p0 = "mq:p0"
p1 = "mq:p1"
ready = "mq:ready"
low = "mq:low"
fast = "mq:fast"
rejected = "mq:rejected"

[runner]
backend = "local_slots"
batch_slots = [0]
fast_slot = 1
full_cmd = "echo ALPHA_OK"
fast_cmd = "echo ALPHA_FAST"
timeout_mins = 5

[runner.resources]
enabled = true
max_cores = 4
max_ram_gb = 6.0
reserve_ram_gb = 1.0
min_free_disk_gb = 0.1

[runner.resources.full]
min_cores = 3
min_ram_gb = 1.0

[[repos]]
forge = "git"
owner = "corp"
name = "repo-beta"
remote_url = "{}"
root_dir = "{}"
batch_slots = [10]
fast_slot = 11
full_cmd = "echo BETA_OK"
min_cores = 3
min_ram_gb = 1.0
"#,
                origins[0].display(),
                root_a.display(),
                origins[1].display(),
                root_b.display()
            ),
        )
        .unwrap();

        let primary = AppConfig::from_file(&cfg_path).unwrap();
        let expanded = primary.expand_repo_configs(&cfg_path).unwrap();
        assert_eq!(expanded.len(), 2);
        (expanded, origins, pr_shas)
    }

    fn landed(inst: &ManagedRepoInstance) -> bool {
        inst.orch.store.read_counters().unwrap().prs_landed == 1
    }

    #[tokio::test]
    async fn failing_repo_sync_backs_off_while_other_repos_keep_landing() {
        let tmp = TempDir::new().unwrap();
        let (expanded, origins, _) = two_repo_setup(tmp.path());
        let mut instances = Vec::new();
        for rc in &expanded {
            instances.push(build_repo_instance(rc, "https://api.github.com").unwrap());
        }
        for inst in &instances {
            inst.orch
                .store
                .enqueue_branch_with_author("feat/one", Priority::P2, Some("alice"), 100)
                .unwrap();
        }
        // repo-beta's remote disappears: every sync of it fails from now on.
        std::fs::remove_dir_all(&origins[1]).unwrap();

        let mut broker = MultiRepoBroker::new(instances);
        let t0 = Instant::now();
        let mut now = 1_000u64;
        let mut secs = 0u64;
        while secs < 30 || !landed(&broker.instances[0]) {
            assert!(secs < 120, "repo-alpha never landed while repo-beta was failing");
            broker
                .tick_all(now, t0 + Duration::from_secs(secs), &[])
                .await;
            now += 1;
            secs += 1;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let beta = &broker.instances[1];
        // One-second ticks over >=30s; exponential backoff from 2x poll_every (4s, 8s, 16s, ...)
        // allows only a handful of attempts instead of one per tick.
        assert!(
            (1..=5).contains(&beta.consecutive_sync_failures),
            "failing repo resynced {} times",
            beta.consecutive_sync_failures
        );
        assert!(beta.next_sync_at > t0 + Duration::from_secs(secs));
    }

    #[tokio::test]
    async fn webhooks_never_sync_a_repo_inside_a_rate_limit_block() {
        let tmp = TempDir::new().unwrap();
        let (expanded, _, _) = two_repo_setup(tmp.path());
        let cfg = &expanded[0];

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut requests = 0usize;
            while let Ok(Ok((mut sock, _))) =
                tokio::time::timeout(Duration::from_secs(2), listener.accept()).await
            {
                requests += 1;
                let mut buf = vec![0u8; 8192];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 30\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                    )
                    .await;
            }
            requests
        });

        let git = GitEngine::new(
            cfg.storage.root_dir.join("bare.git"),
            cfg.storage.root_dir.join("slots"),
        );
        git.ensure_bare_repo(&cfg.repo.remote_url).unwrap();
        let forge = RuntimeForge::GitHub(
            GitHubForge::new(GitHubForgeConfig {
                api_base: format!("http://{addr}"),
                owner: cfg.repo.owner.clone(),
                repo: cfg.repo.name.clone(),
                target_branch: cfg.repo.target_branch.clone(),
                token: "ghp_test".into(),
                labels: cfg.to_label_mapping(),
            })
            .unwrap(),
        );
        let mut broker =
            MultiRepoBroker::new(vec![assemble_repo_instance(cfg, git, forge).unwrap()]);
        let t0 = Instant::now();
        let hints = ["corp/repo-alpha".to_owned()];
        broker.tick_all(1_000, t0, &[]).await;
        assert_eq!(broker.instances[0].consecutive_sync_failures, 1);
        assert!(broker.instances[0].rate_limit.as_ref().unwrap().blocked_for().is_some());

        // Webhooks keep arriving (and the regular poll comes due) while the 30s block lasts.
        for secs in 1..=10 {
            let mono = t0 + Duration::from_secs(secs);
            broker.tick_all(1_000 + secs, mono, &hints).await;
            broker.tick_all(1_000 + secs, mono, &["*".to_owned()]).await;
        }
        assert_eq!(
            broker.instances[0].consecutive_sync_failures, 1,
            "a webhook must not trigger a sync into an active rate-limit block"
        );
        assert_eq!(server.await.unwrap(), 1, "only the first sync may reach the forge");
    }

    #[tokio::test]
    async fn multi_repo_broker_shares_host_budget_and_lands_independent_repos_cleanly() {
        let tmp = TempDir::new().unwrap();
        let (expanded, _, pr_shas) = two_repo_setup(tmp.path());
        let mut instances = Vec::new();
        for rc in &expanded {
            instances.push(build_repo_instance(rc, "https://api.github.com").unwrap());
        }
        // Enqueue 1 branch in repo-alpha and 1 P0 branch in repo-beta!
        instances[0]
            .orch
            .store
            .enqueue_branch_with_author("feat/one", Priority::P2, Some("alice"), 100)
            .unwrap();
        instances[1]
            .orch
            .store
            .enqueue_branch_with_author("feat/one", Priority::P0, Some("agent/orca"), 100)
            .unwrap();

        let mut broker = MultiRepoBroker::new(instances);
        let mut now = 1_000u64;
        let t0 = Instant::now();
        for i in 0..40 {
            broker
                .tick_all(now, t0 + Duration::from_secs(2 * i), &["*".to_owned()])
                .await;
            now += 2;
            tokio::time::sleep(Duration::from_millis(20)).await;
            if landed(&broker.instances[0]) && landed(&broker.instances[1]) {
                break;
            }
        }

        for (i, expected_sha) in pr_shas.iter().enumerate() {
            let git = &broker.instances[i].orch.git;
            git.fetch_origin().unwrap();
            let tip = git.rev_parse("refs/remotes/origin/main").unwrap();
            assert!(git.is_ancestor(expected_sha, &tip).unwrap());
        }

        // Reordered hot-reload check: swapping repo order in `updated_cfgs` must match by `root_dir`, NOT `.zip()` index!
        let mut swapped = expanded.clone();
        swapped.swap(0, 1);
        swapped[0].runner.full_cmd = "echo BETA_UPDATED".into(); // swapped[0] is repo-beta!
        swapped[1].runner.full_cmd = "echo ALPHA_UPDATED".into(); // swapped[1] is repo-alpha!
        assert_eq!(broker.apply_hot_reload(&swapped), 2);
        assert_eq!(broker.instances[0].slug, "corp/repo-alpha");
        assert_eq!(broker.instances[1].slug, "corp/repo-beta");
        assert_eq!(broker.instances[0].orch.settings.queue.batch_slots, vec![0]);
        assert_eq!(broker.instances[1].orch.settings.queue.batch_slots, vec![10]);
    }
}
