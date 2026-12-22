//! `locktender daemon`: the reconcile loop over a live project set, config watching and in-place upgrades.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Context;
use locktender_forge::webhooks::spawn_webhook_listener_with_policy;

use super::shutdown::ShutdownSignal;
use super::webhooks::{Wake, WebhookDebouncer, next_wake, slot_ticker};
use super::{DaemonExit, MultiRepoBroker};
use crate::config::{DaemonConfig, ProjectSet};
use crate::store::unix_now;
use crate::upgrade::{Fingerprint, UpgradeStep, UpgradeWatcher, build_version, gate_binary};

/// `(path, mtime)` of every watched config path; any difference means reload.
fn snapshot_config_mtimes(root: &DaemonConfig) -> Vec<(PathBuf, Option<SystemTime>)> {
    root.watched_paths()
        .into_iter()
        .map(|p| {
            let mtime = std::fs::metadata(&p).and_then(|m| m.modified()).ok();
            (p, mtime)
        })
        .collect()
}

/// Reloads the project set and hands it to the broker, logging every per-project error.
fn refresh_projects(root: &DaemonConfig, projects: &mut ProjectSet, broker: &mut MultiRepoBroker) {
    let loaded = projects.refresh(root);
    for err in &loaded.errors {
        eprintln!("[locktender] project config error: {err}");
    }
    broker.set_desired(loaded.projects);
}

async fn shut_down(broker: &MultiRepoBroker) -> DaemonExit {
    println!("locktender shutting down cleanly: cancelling active warm slots...");
    broker.shutdown_all().await;
    DaemonExit::Shutdown
}

/// This very binary, also after another one was installed at its path.
fn supervisor_exe() -> Option<PathBuf> {
    if cfg!(target_os = "linux") {
        Some(PathBuf::from("/proc/self/exe"))
    } else if cfg!(unix) {
        std::env::current_exe().ok()
    } else {
        None
    }
}

pub async fn run_daemon(config_path: &Path, github_api_base: &str) -> anyhow::Result<DaemonExit> {
    let mut shutdown = ShutdownSignal::install().context("failed to install signal handlers")?;
    let mut root = DaemonConfig::load(config_path)?;
    let webhooks = root.webhooks()?;
    let mut projects = ProjectSet::default();
    let mut broker = MultiRepoBroker::with_github_api_base(github_api_base)
        .with_supervisor_exe(supervisor_exe());
    refresh_projects(&root, &mut projects, &mut broker);
    if shutdown
        .guard(broker.reconcile(Instant::now()))
        .await
        .is_none()
    {
        return Ok(shut_down(&broker).await);
    }

    let mut webhook_rx = if webhooks.enabled {
        let secret = std::env::var(&webhooks.secret_env)
            .ok()
            .filter(|s| !s.trim().is_empty());
        let (addr, rx, _handle) =
            spawn_webhook_listener_with_policy(&webhooks.bind, secret, webhooks.allow_unsigned)
                .await
                .with_context(|| {
                    format!(
                        "failed to bind `[webhooks] bind = {:?}` (secret_env = {:?})",
                        webhooks.bind, webhooks.secret_env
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
        webhooks.enabled
    );
    let mut upgrade = UpgradeWatcher::for_current_exe();
    if upgrade.is_none() {
        eprintln!("[locktender] cannot resolve own executable: in-place upgrades disabled");
    }
    let mut gate_task: Option<(Fingerprint, tokio::task::JoinHandle<Result<(), String>>)> = None;

    let mut ticker = slot_ticker(Duration::from_secs(1));
    let mut debouncer = WebhookDebouncer::new(
        Duration::from_millis(webhooks.debounce_ms),
        broker.instances.iter().map(|i| i.slug.as_str()),
    );
    let mut watched_cfg_snapshot = snapshot_config_mtimes(&root);

    loop {
        tokio::select! {
            () = shutdown.recv() => return Ok(shut_down(&broker).await),
            wake = next_wake(&mut ticker, &mut webhook_rx) => {
                if let Wake::Webhook(hint_key) = wake {
                    debouncer.mark_dirty(hint_key);
                    let due = debouncer.take_due(Instant::now());
                    if !due.is_empty() {
                        let pass = broker.tick_all(unix_now(), Instant::now(), &due);
                        if shutdown.guard(pass).await.is_none() {
                            return Ok(shut_down(&broker).await);
                        }
                    }
                    continue;
                }
                let cur_snapshot: Vec<(PathBuf, Option<SystemTime>)> = watched_cfg_snapshot
                    .iter()
                    .map(|(p, _)| (p.clone(), std::fs::metadata(p).and_then(|m| m.modified()).ok()))
                    .collect();
                if cur_snapshot != watched_cfg_snapshot {
                    // A broken root keeps the previous one; project files are reloaded either way.
                    match DaemonConfig::load(config_path)
                        .and_then(|r| r.webhooks().map(|w| (r, w)))
                    {
                        Ok((new_root, new_webhooks)) => {
                            debouncer.set_window(Duration::from_millis(new_webhooks.debounce_ms));
                            root = new_root;
                        }
                        Err(err) => eprintln!(
                            "[locktender] ignoring invalid config {}, keeping the previous one: {err:#}",
                            config_path.display()
                        ),
                    }
                    refresh_projects(&root, &mut projects, &mut broker);
                    watched_cfg_snapshot = snapshot_config_mtimes(&root);
                    println!(
                        "[locktender] reloaded config {}: {} project(s) desired",
                        config_path.display(),
                        broker.desired.len()
                    );
                }
                match shutdown.guard(broker.reconcile(Instant::now())).await {
                    Some(true) => {
                        debouncer.set_repos(broker.instances.iter().map(|i| i.slug.as_str()));
                    }
                    Some(false) => {}
                    None => return Ok(shut_down(&broker).await),
                }

                // Flush coalesced webhook wakeups whose debounce window has elapsed.
                let ready_hints = debouncer.take_due(Instant::now());
                let pass = broker.tick_all(unix_now(), Instant::now(), &ready_hints);
                if shutdown.guard(pass).await.is_none() {
                    return Ok(shut_down(&broker).await);
                }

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
                    broker.can_hand_over(),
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
                                "[locktender] upgrading: no new slot runs until the new binary takes over"
                            );
                            broker.set_draining(true);
                        }
                        UpgradeStep::StopDrain => {
                            println!("[locktender] upgrade drain cancelled: binary changed again");
                            broker.set_draining(false);
                        }
                        UpgradeStep::Exit { forced } => {
                            println!(
                                "[locktender] switching to the new binary{}: leaving {}",
                                if forced { " (deadline passed, cancelling runs that cannot be handed over)" } else { "" },
                                build_version()
                            );
                            broker.shutdown_for_handover().await;
                            return Ok(DaemonExit::Upgrade(watcher.exe().to_path_buf()));
                        }
                    }
                }
            }
        }
    }
}
