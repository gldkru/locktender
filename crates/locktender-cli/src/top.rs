//! Thin CLI adapter collecting SQLite / host snapshots and delegating rendering to `locktender-tui`.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use locktender_core::{QueueState, UnixSecs};
use locktender_flaky::FlakySummaryView;
use locktender_git::GitEngine;
use locktender_resources::{
    SlotDiskAndRss, candidate_batch_slot_pool, evaluate_admission, evaluate_config_advice,
    sample_host_snapshot, summarize_calibrations,
};
use locktender_tui::{
    AuditCounters, RepoTopView, build_active_slots_detail_with_config, build_host_view,
    render_top_frame,
};

use crate::config::{AppConfig, DaemonConfig};
use crate::store::{SqliteStore, unix_now};

pub fn render_top_snapshot(configs: &[AppConfig], now: UnixSecs) -> anyhow::Result<String> {
    let Some(first_cfg) = configs.first() else {
        return Ok("Locktender: no repositories configured.\n".into());
    };

    let host_snap = sample_host_snapshot(&first_cfg.storage.root_dir);
    let base_q = first_cfg.to_queue_config();
    let empty_state = QueueState::default();
    let host_admission = evaluate_admission(
        &base_q,
        &first_cfg.runner.resources,
        &host_snap,
        &[],
        &empty_state,
        &BTreeMap::new(),
    );
    let host_view = build_host_view(
        first_cfg.runner.resources.enabled,
        &host_snap,
        &host_admission,
    );

    let mut repo_views = Vec::with_capacity(configs.len());
    for cfg in configs {
        let slug = format!("{}/{}", cfg.repo.owner, cfg.repo.name);
        let db_path = cfg.storage.root_dir.join("state.db");
        let logs_dir = cfg.storage.root_dir.join("logs");
        let git = GitEngine::new(
            cfg.storage.root_dir.join("bare.git"),
            cfg.storage.root_dir.join("slots"),
        );

        if !db_path.exists() {
            repo_views.push(RepoTopView {
                slug,
                forge: cfg.repo.forge.clone(),
                backend: cfg.runner.backend.clone(),
                merge_strategy: cfg.queue.merge_strategy.as_str().to_owned(),
                initialized: false,
                main_sha: None,
                aging_points_per_min: cfg.queue.aging_points_per_min,
                admitted_slots: Vec::new(),
                candidate_pool: Vec::new(),
                throttle_reason: None,
                active_slots: Vec::new(),
                waiting: Vec::new(),
                calibrations: Vec::new(),
                advice: Vec::new(),
                flaky: FlakySummaryView::default(),
                counters: AuditCounters::default(),
            });
            continue;
        }

        let store = SqliteStore::open(&db_path)?;
        let state = store.load_state()?.unwrap_or_default();
        let counters = store.read_counters()?;
        let tickets = store.list_branch_tickets(None, 20)?;
        let calibrations = store.load_resource_calibrations()?;
        let pressure = store.load_telemetry_pressure_stats(
            cfg.runner
                .resources
                .effective_budget_cores(host_snap.total_cores),
            cfg.runner.resources.max_cpu_pressure_pct,
        )?;
        let advice =
            evaluate_config_advice(&cfg.runner.resources, &host_snap, &calibrations, &pressure);
        let flaky = store.flaky_summary(now)?;
        let waiting = state.ordered_waiting(now, cfg.queue.aging_points_per_min);

        let repo_q = cfg.to_queue_config();
        let max_pool = if cfg.runner.resources.enabled {
            cfg.runner
                .resources
                .max_batch_slots
                .max(repo_q.batch_slots.len())
        } else {
            repo_q.batch_slots.len().max(1)
        };
        let mut probe_slots =
            candidate_batch_slot_pool(&repo_q.batch_slots, repo_q.fast_slot, max_pool);
        if let Some(fs) = repo_q.fast_slot
            && !probe_slots.contains(&fs)
        {
            probe_slots.push(fs);
        }
        let mut slot_states = BTreeMap::new();
        for s in probe_slots {
            slot_states.insert(
                s,
                SlotDiskAndRss {
                    worktree_exists: git.slot_path(s).join(".git").exists(),
                    warmth: git.inspect_slot_warmth(s, &cfg.runner.preserve_caches),
                    live_rss_mb: 0,
                    start_avail_ram_mb: None,
                },
            );
        }
        let admission = evaluate_admission(
            &repo_q,
            &cfg.runner.resources,
            &host_snap,
            &calibrations,
            &state,
            &slot_states,
        );
        let active_slots = build_active_slots_detail_with_config(
            &state,
            &tickets,
            &logs_dir,
            &admission,
            &cfg.telemetry,
            now,
        );
        let cal_views = summarize_calibrations(&cfg.runner.resources, &calibrations);

        repo_views.push(RepoTopView {
            slug,
            forge: cfg.repo.forge.clone(),
            backend: cfg.runner.backend.clone(),
            merge_strategy: cfg.queue.merge_strategy.as_str().to_owned(),
            initialized: true,
            main_sha: state.main_sha.map(|s| s.0),
            aging_points_per_min: cfg.queue.aging_points_per_min,
            admitted_slots: admission.queue_config.batch_slots,
            candidate_pool: admission.candidate_pool,
            throttle_reason: admission.throttle_reason,
            active_slots,
            waiting,
            calibrations: cal_views,
            advice,
            flaky,
            counters,
        });
    }

    Ok(render_top_frame(&host_view, &repo_views, now))
}

pub async fn run_top_dashboard(
    config_path: &Path,
    interval_ms: u64,
    once: bool,
) -> anyhow::Result<()> {
    let loaded = DaemonConfig::load(config_path)?.load_projects();
    for err in &loaded.errors {
        eprintln!("[error] {err}");
    }
    let configs = loaded.projects;

    if once {
        print!("{}", render_top_snapshot(&configs, unix_now())?);
        return Ok(());
    }

    let refresh = Duration::from_millis(interval_ms.max(250));
    loop {
        let frame = render_top_snapshot(&configs, unix_now())?;
        print!("\x1b[2J\x1b[H{frame}\n(Press Ctrl-C to exit `locktender top`)\n");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                println!();
                break;
            }
            _ = tokio::time::sleep(refresh) => {}
        }
    }
    Ok(())
}
