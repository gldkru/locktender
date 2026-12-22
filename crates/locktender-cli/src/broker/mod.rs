//! Single-daemon broker over a live set of projects (a host config's `include_configs`) & webhook loop.
//!
//! Hosts 0..N independent repository queues (`QueueState`, `bare.git`, `state.db`, warm `slots/`)
//! inside a single `locktender daemon` process arbitrated by live cross-repo CPU/RAM reservation accounting,
//! priority-aware fair round-robin scheduling and `<10 ms` HTTP webhooks. Config files are watched by
//! `mtime`: projects are added, drained and released, or rebuilt without restarting the daemon.

mod daemon;
mod instance;
mod shutdown;
mod webhooks;

pub use daemon::run_daemon;
pub use instance::{ManagedRepoInstance, RuntimeOrchestrator, build_repo_instance};
pub use webhooks::WebhookDebouncer;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use locktender_core::{SlotId, UnixSecs};
use locktender_runner::CiBackend;

use crate::config::AppConfig;
use crate::engine::RemoteSync;
use instance::{BuildContext, FetchStep, build_with};

/// Why [`run_daemon`] returned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonExit {
    /// SIGTERM, or Ctrl-C / SIGINT.
    Shutdown,
    /// A validated new binary is installed at this path and can take over.
    Upgrade(PathBuf),
}

/// Pause before retrying a project whose instance failed to build (e.g. an unreachable remote).
const BUILD_RETRY: Duration = Duration::from_secs(60);
/// A project build (its first clone) taking longer continues in the background.
const BUILD_GRACE: Duration = Duration::from_secs(5);

struct PendingBuild {
    cfg: AppConfig,
    task: tokio::task::JoinHandle<anyhow::Result<ManagedRepoInstance>>,
}

pub struct MultiRepoBroker {
    pub instances: Vec<ManagedRepoInstance>,
    round_robin_cursor: usize,
    /// Projects the daemon should run; [`Self::reconcile`] converges `instances` towards it.
    desired: Vec<AppConfig>,
    /// Earliest rebuild of a desired project (by `root_dir`) whose last build failed.
    build_retry_at: BTreeMap<PathBuf, Instant>,
    /// Builds that outlived [`BUILD_GRACE`]; they hold their `root_dir` and slots.
    building: Vec<PendingBuild>,
    /// Shared by the instances built here.
    build: BuildContext,
    /// Draining for a binary upgrade: no instance (including new ones) starts slot runs.
    upgrade_draining: bool,
}

impl MultiRepoBroker {
    /// A broker running `instances` as they are; [`Self::set_desired`] makes the set live.
    pub fn new(instances: Vec<ManagedRepoInstance>) -> Self {
        Self {
            instances,
            round_robin_cursor: 0,
            desired: Vec::new(),
            build_retry_at: BTreeMap::new(),
            building: Vec::new(),
            build: BuildContext {
                github_api_base: "https://api.github.com".into(),
                ..BuildContext::default()
            },
            upgrade_draining: false,
        }
    }

    /// An empty broker whose projects come from [`Self::set_desired`].
    pub fn with_github_api_base(github_api_base: &str) -> Self {
        let mut broker = Self::new(Vec::new());
        broker.build.github_api_base = github_api_base.to_owned();
        broker
    }

    /// Runs local slot commands under supervisors started from `exe`, which outlive this process.
    #[must_use]
    pub fn with_supervisor_exe(mut self, exe: Option<PathBuf>) -> Self {
        self.build.supervisor_exe = exe;
        self
    }

    /// Sets the projects to run (disjoint `root_dir`s and slots, see [`ProjectSet`]). Running
    /// projects whose [`AppConfig::restart_key`] is unchanged take the new hot settings now;
    /// removed or structurally changed projects start draining. [`Self::reconcile`] does the rest.
    pub fn set_desired(&mut self, desired: Vec<AppConfig>) {
        for inst in &mut self.instances {
            match desired.iter().find(|c| c.storage.root_dir == inst.root_dir) {
                Some(cfg) if cfg.restart_key() == inst.restart_key => {
                    inst.poll_every = Duration::from_secs(cfg.repo.poll_interval_secs.max(2));
                    inst.orch
                        .apply_hot_reloaded_settings(cfg.to_engine_settings());
                    if inst.retiring {
                        println!(
                            "[locktender:{}] back in the project set: resuming",
                            inst.slug
                        );
                        inst.retiring = false;
                        inst.orch.set_draining(self.upgrade_draining);
                    }
                }
                Some(_) if !inst.retiring => {
                    println!(
                        "[locktender:{}] config changed beyond hot settings: draining, then rebuilding",
                        inst.slug
                    );
                    inst.retiring = true;
                    inst.orch.set_draining(true);
                }
                None if !inst.retiring => {
                    println!(
                        "[locktender:{}] removed from the project set: draining, then releasing",
                        inst.slug
                    );
                    inst.retiring = true;
                    inst.orch.set_draining(true);
                }
                _ => {}
            }
        }
        self.desired = desired;
        self.build_retry_at.clear();
    }

    /// Releases drained retiring instances, then starts desired projects whose `root_dir` and
    /// slots no running or draining instance holds. Returns whether the instance set changed.
    pub async fn reconcile(&mut self, mono: Instant) -> bool {
        let mut changed = false;
        let mut i = 0;
        while i < self.instances.len() {
            if self.instances[i].retiring
                && self.instances[i].orch.is_idle()
                && !self.instances[i].is_fetching()
            {
                let inst = self.instances.remove(i);
                for s in inst.orch.all_slots() {
                    let _ = CiBackend::cancel_slot(&inst.orch.ci, s).await;
                }
                inst.orch.flush_plugins().await;
                println!("[locktender:{}] released", inst.slug);
                changed = true;
            } else {
                i += 1;
            }
        }

        for build in std::mem::take(&mut self.building) {
            changed |= self.advance_build(build, Duration::ZERO, mono).await;
        }

        for cfg in self.desired.clone() {
            let root = &cfg.storage.root_dir;
            if self.build_retry_at.get(root).is_some_and(|at| mono < *at) {
                continue;
            }
            let slots = cfg.claimed_slots();
            let occupied = self.instances.iter().any(|inst| {
                inst.root_dir == *root || inst.orch.all_slots().iter().any(|s| slots.contains(s))
            }) || self.building.iter().any(|b| {
                b.cfg.storage.root_dir == *root
                    || b.cfg.claimed_slots().iter().any(|s| slots.contains(s))
            });
            if occupied {
                continue;
            }
            let (task_cfg, ctx) = (cfg.clone(), self.build.clone());
            let task = tokio::task::spawn_blocking(move || build_with(&task_cfg, &ctx));
            let build = PendingBuild { cfg, task };
            changed |= self.advance_build(build, BUILD_GRACE, mono).await;
        }
        changed
    }

    /// Waits up to `grace` for `build`, then adopts the finished instance or keeps it pending.
    /// Returns whether an instance was added.
    async fn advance_build(
        &mut self,
        mut build: PendingBuild,
        grace: Duration,
        mono: Instant,
    ) -> bool {
        let res = match tokio::time::timeout(grace, &mut build.task).await {
            Ok(joined) => joined.unwrap_or_else(|err| Err(err.into())),
            Err(_) => {
                if !grace.is_zero() {
                    println!(
                        "[locktender:{}] still cloning, continuing in the background",
                        build.cfg.slug()
                    );
                }
                self.building.push(build);
                return false;
            }
        };
        let cfg = &build.cfg;
        let root = &cfg.storage.root_dir;
        match res {
            Ok(mut inst) => {
                // The project may have been removed or changed while it was cloning.
                let wanted = self.desired.iter().find(|c| c.storage.root_dir == *root);
                match wanted.filter(|c| c.restart_key() == inst.restart_key) {
                    Some(current) => {
                        inst.orch
                            .apply_hot_reloaded_settings(current.to_engine_settings());
                    }
                    None => return false,
                }
                inst.orch.set_draining(self.upgrade_draining);
                println!(
                    "[locktender:{}] online: root={} slots={:?}",
                    inst.slug,
                    root.display(),
                    cfg.claimed_slots()
                );
                self.build_retry_at.remove(root);
                self.instances.push(inst);
                true
            }
            Err(err) => {
                eprintln!(
                    "[locktender:{}] cannot start, retrying in {}s: {err:#}",
                    cfg.slug(),
                    BUILD_RETRY.as_secs()
                );
                self.build_retry_at.insert(root.clone(), mono + BUILD_RETRY);
                false
            }
        }
    }

    fn scheduling_order(&self, now: UnixSecs) -> Vec<usize> {
        let n = self.instances.len();
        let mut indices: Vec<usize> = (0..n).collect();
        let cursor = self.round_robin_cursor;

        indices.sort_by(|&a, &b| {
            let wait_a = self.instances[a].orch.state.ordered_waiting(
                now,
                self.instances[a].orch.settings.queue.aging_points_per_min,
            );
            let wait_b = self.instances[b].orch.state.ordered_waiting(
                now,
                self.instances[b].orch.settings.queue.aging_points_per_min,
            );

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
            inst.orch
                .set_peer_reserved_resources(peer_cores, peer_ram_mb);

            let matches_webhook = webhook_all
                || webhook_hints
                    .iter()
                    .any(|hint| inst.slug.eq_ignore_ascii_case(hint));
            inst.run_retention_if_due(mono);
            let sync_due = inst.sync_due(mono, matches_webhook);
            let started = Instant::now();
            let (sync, fetch_err) = match inst.advance_fetch(sync_due).await {
                // One unreachable remote must not hold up the other repos.
                FetchStep::Running => continue,
                FetchStep::NotNeeded => (RemoteSync::Skip, None),
                FetchStep::Done(Ok(())) => (RemoteSync::Fetched, None),
                FetchStep::Done(Err(err)) => (RemoteSync::Skip, Some(err)),
            };
            let do_sync = sync == RemoteSync::Fetched || fetch_err.is_some();
            let ticked = inst.orch.tick_with(now, sync).await;
            let res = fetch_err.map_or(Ok(()), Err).and(ticked);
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
        self.upgrade_draining = draining;
        for inst in &mut self.instances {
            inst.orch.set_draining(draining || inst.retiring);
        }
    }

    /// Nothing runs that another process could not take over.
    pub fn can_hand_over(&self) -> bool {
        self.building.is_empty()
            && self
                .instances
                .iter()
                .all(|inst| inst.orch.can_hand_over() && !inst.is_fetching())
    }

    /// Stops everything.
    pub async fn shutdown_all(&self) {
        self.stop_slots(|_, _| true).await;
    }

    /// Stops everything except the runs the next process can attach to.
    pub async fn shutdown_for_handover(&self) {
        self.stop_slots(|inst, slot| !inst.orch.ci.outlives_daemon(slot))
            .await;
    }

    async fn stop_slots(&self, stops: impl Fn(&ManagedRepoInstance, SlotId) -> bool) {
        self.build.cancel.store(true, Ordering::Relaxed);
        for inst in &self.instances {
            inst.orch.git.cancel_network();
            for s in inst.orch.all_slots() {
                if !stops(inst, s) {
                    continue;
                }
                let _ = CiBackend::cancel_slot(&inst.orch.ci, s).await;
            }
            inst.orch.flush_plugins().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::instance::assemble_repo_instance;
    use super::*;
    use crate::config::{DaemonConfig, ProjectSet};
    use crate::git_forge::RuntimeForge;
    use crate::test_support::{
        host_with_projects_dir, origin_with_branch, project_toml, run_git, two_repo_setup,
    };
    use locktender_core::Priority;
    use locktender_forge::github::{GitHubForge, GitHubForgeConfig};
    use locktender_git::GitEngine;
    use tempfile::TempDir;

    fn landed(inst: &ManagedRepoInstance) -> bool {
        inst.orch.store.read_counters().unwrap().prs_landed == 1
    }

    /// Ticks the broker (reconciling the project set like the daemon loop) until `done` or ~60s.
    async fn tick_until(
        broker: &mut MultiRepoBroker,
        now: &mut u64,
        mut done: impl FnMut(&MultiRepoBroker) -> bool,
    ) {
        let t0 = Instant::now();
        for i in 0..600u64 {
            if done(broker) {
                return;
            }
            broker.reconcile(t0 + Duration::from_secs(i)).await;
            broker
                .tick_all(*now, t0 + Duration::from_secs(i), &["*".to_owned()])
                .await;
            *now += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("condition not reached");
    }

    #[tokio::test]
    async fn host_config_adds_a_project_live_and_drains_a_removed_one_before_releasing_it() {
        let tmp = TempDir::new().unwrap();
        let (host, dir) = host_with_projects_dir(tmp.path());
        let root = DaemonConfig::load(&host).unwrap();
        let mut set = ProjectSet::default();
        let mut broker = MultiRepoBroker::with_github_api_base("https://api.github.com");
        broker.set_desired(set.refresh(&root).projects);
        assert!(
            !broker.reconcile(Instant::now()).await,
            "an empty host runs nothing"
        );

        // Adding a project file brings the project online.
        let (origin, sha) = origin_with_branch(tmp.path(), "repo-alpha");
        let file = dir.join("alpha.toml");
        std::fs::write(
            &file,
            project_toml(
                "repo-alpha",
                &origin,
                &tmp.path().join("lt-alpha"),
                0,
                "sleep 2 && echo OK",
            ),
        )
        .unwrap();
        broker.set_desired(set.refresh(&root).projects);
        assert!(broker.reconcile(Instant::now()).await);
        assert_eq!(broker.instances.len(), 1);
        broker.instances[0]
            .orch
            .store
            .enqueue_branch_with_author("feat/one", Priority::P2, Some("alice"), 100)
            .unwrap();

        // Remove it while its batch runs: the batch still lands, then the project is released.
        let mut now = 1_000u64;
        tick_until(&mut broker, &mut now, |b| !b.instances[0].orch.is_idle()).await;
        std::fs::remove_file(&file).unwrap();
        broker.set_desired(set.refresh(&root).projects);
        assert!(broker.instances[0].retiring);
        let mut landed_before_release = false;
        tick_until(&mut broker, &mut now, |b| {
            if let Some(inst) = b.instances.first() {
                landed_before_release |= landed(inst);
            }
            b.instances.is_empty()
        })
        .await;
        assert!(
            landed_before_release,
            "the running batch must land before release"
        );

        let git = GitEngine::new(
            tmp.path().join("lt-alpha/bare.git"),
            tmp.path().join("lt-alpha/slots"),
        );
        git.fetch_origin().unwrap();
        let tip = git.rev_parse("refs/remotes/origin/main").unwrap();
        assert!(git.is_ancestor(&sha, &tip).unwrap());
    }

    #[tokio::test]
    async fn structural_config_change_rebuilds_the_project_hot_change_keeps_it() {
        let tmp = TempDir::new().unwrap();
        let (configs, _, _) = two_repo_setup(tmp.path());
        let mut broker = MultiRepoBroker::with_github_api_base("https://api.github.com");
        broker.set_desired(configs.clone());
        broker.reconcile(Instant::now()).await;
        assert_eq!(broker.instances.len(), 2);

        // Hot change, delivered in a different order: matched by root_dir, applied in place.
        let mut hot = configs.clone();
        hot.swap(0, 1);
        hot[1].queue.max_batch_size = 3; // repo-alpha
        broker.set_desired(hot.clone());
        assert!(broker.instances.iter().all(|i| !i.retiring));
        assert_eq!(broker.instances[0].slug, "corp/repo-alpha");
        assert_eq!(broker.instances[0].orch.settings.queue.max_batch_size, 3);
        assert_eq!(
            broker.instances[1].orch.settings.queue.batch_slots,
            vec![10]
        );

        // A new gate command cannot apply live: alpha drains and, being idle, is rebuilt at once.
        let mut structural = hot;
        structural[1].runner.full_cmd = "echo ALPHA_V2".into();
        broker.set_desired(structural.clone());
        assert!(broker.instances[0].retiring);
        assert!(!broker.instances[1].retiring);
        assert!(broker.reconcile(Instant::now()).await);
        assert_eq!(broker.instances.len(), 2);
        let alpha = broker
            .instances
            .iter()
            .find(|i| i.slug == "corp/repo-alpha")
            .unwrap();
        assert!(!alpha.retiring);
        assert_eq!(alpha.restart_key, structural[1].restart_key());
    }

    #[tokio::test]
    async fn new_project_waits_for_slots_held_by_a_draining_one() {
        let tmp = TempDir::new().unwrap();
        let (_, origins, _) = two_repo_setup(tmp.path());
        let alpha: AppConfig = toml::from_str(&project_toml(
            "repo-alpha",
            &origins[0],
            &tmp.path().join("lt-alpha"),
            0,
            "sleep 2 && echo OK",
        ))
        .unwrap();
        let mut broker = MultiRepoBroker::with_github_api_base("https://api.github.com");
        broker.set_desired(vec![alpha]);
        broker.reconcile(Instant::now()).await;
        broker.instances[0]
            .orch
            .store
            .enqueue_branch_with_author("feat/one", Priority::P2, Some("alice"), 100)
            .unwrap();
        let mut now = 1_000u64;
        tick_until(&mut broker, &mut now, |b| !b.instances[0].orch.is_idle()).await;

        // gamma replaces alpha and reuses its slots.
        let gamma: AppConfig = toml::from_str(&project_toml(
            "repo-gamma",
            &origins[1],
            &tmp.path().join("lt-gamma"),
            0,
            "echo GAMMA",
        ))
        .unwrap();
        broker.set_desired(vec![gamma]);
        broker.reconcile(Instant::now()).await;
        let slugs: Vec<&str> = broker.instances.iter().map(|i| i.slug.as_str()).collect();
        assert_eq!(slugs, ["corp/repo-alpha"], "gamma must wait for slot 0");

        // Once alpha's batch lands, alpha is released and gamma takes the slots.
        tick_until(&mut broker, &mut now, |b| {
            b.instances.iter().any(|i| i.slug == "corp/repo-gamma")
        })
        .await;
        let slugs: Vec<&str> = broker.instances.iter().map(|i| i.slug.as_str()).collect();
        assert_eq!(slugs, ["corp/repo-gamma"]);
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
            assert!(
                secs < 120,
                "repo-alpha never landed while repo-beta was failing"
            );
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
    async fn hanging_remote_of_one_repo_does_not_stall_the_others_or_shutdown() {
        let tmp = TempDir::new().unwrap();
        let (expanded, _, _) = two_repo_setup(tmp.path());
        let instances: Vec<_> = expanded
            .iter()
            .map(|rc| build_repo_instance(rc, "https://api.github.com").unwrap())
            .collect();
        instances[0]
            .orch
            .store
            .enqueue_branch_with_author("feat/one", Priority::P2, Some("alice"), 100)
            .unwrap();
        // repo-beta's SSH transport accepts the connection and never answers.
        let beta_bare = instances[1].orch.git.bare_dir().to_path_buf();
        run_git(&beta_bare, &["config", "core.sshCommand", "sleep 600 #"]);
        run_git(
            &beta_bare,
            &[
                "remote",
                "set-url",
                "origin",
                "ssh://git@unreachable/beta.git",
            ],
        );

        let mut broker = MultiRepoBroker::new(instances);
        let t0 = Instant::now();
        let mut now = 1_000u64;
        while !landed(&broker.instances[0]) {
            assert!(
                t0.elapsed() < Duration::from_secs(20),
                "repo-alpha is stalled by repo-beta"
            );
            broker
                .tick_all(now, Instant::now(), &["*".to_owned()])
                .await;
            now += 1;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(broker.instances[1].is_fetching());

        broker.shutdown_all().await;
        let stopping = Instant::now();
        while matches!(
            broker.instances[1].advance_fetch(false).await,
            FetchStep::Running
        ) {
            assert!(
                stopping.elapsed() < Duration::from_secs(5),
                "fetch outlived shutdown"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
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
            MultiRepoBroker::new(vec![assemble_repo_instance(cfg, git, forge, None).unwrap()]);
        let t0 = Instant::now();
        let hints = ["corp/repo-alpha".to_owned()];
        broker.tick_all(1_000, t0, &[]).await;
        assert_eq!(broker.instances[0].consecutive_sync_failures, 1);
        assert!(
            broker.instances[0]
                .rate_limit
                .as_ref()
                .unwrap()
                .blocked_for()
                .is_some()
        );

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
        assert_eq!(
            server.await.unwrap(),
            1,
            "only the first sync may reach the forge"
        );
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
    }
}
