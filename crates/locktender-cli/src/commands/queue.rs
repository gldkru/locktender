//! Queue commands: `enqueue`, `dequeue`, and `status`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::bail;
use locktender_core::Priority;
use locktender_git::GitEngine;
use locktender_resources::sample_host_snapshot;

use crate::cli::CliPriority;
use crate::config::load_project;
use crate::flaky::FlakySummaryView;
use crate::resources::{
    SlotDiskAndRss, candidate_batch_slot_pool, evaluate_admission, evaluate_config_advice,
    summarize_calibrations,
};
use crate::store::{AuditCounters, SqliteStore, unix_now};
use crate::telemetry::{StatusJsonPayload, build_active_slots_detail_with_config, build_host_view};

pub(crate) fn enqueue(
    config: PathBuf,
    repo: Option<String>,
    branch: Option<String>,
    pr: Option<u64>,
    head: Option<locktender_core::CommitSha>,
    priority: CliPriority,
    author: Option<String>,
) -> anyhow::Result<()> {
    let cfg = load_project(&config, repo.as_deref())?;
    let store = SqliteStore::open(&cfg.storage.root_dir.join("state.db"))?;
    let prio: Priority = priority.into();
    let now = unix_now();

    match (branch, pr) {
        (Some(br), None) => {
            let ticket_id =
                store.enqueue_branch_at(&br, prio, author.as_deref(), head.as_ref(), now)?;
            println!(
                "Enqueued branch `{br}` as ticket #{ticket_id} (priority={prio:?}, author={:?})",
                author
            );
        }
        (None, Some(pr_num)) => {
            store.set_priority_override(pr_num, prio, now)?;
            println!("Recorded priority override in state.db: PR #{pr_num} -> {prio:?}");
        }
        _ => {
            bail!(
                "specify exactly one of `--branch <name>` (for `forge = \"git\"`) or `--pr <number>` (for `forge = \"github\"` / `\"gitlab\"`)"
            );
        }
    }
    Ok(())
}

pub(crate) fn dequeue(config: PathBuf, repo: Option<String>, branch: String) -> anyhow::Result<()> {
    let cfg = load_project(&config, repo.as_deref())?;
    let store = SqliteStore::open(&cfg.storage.root_dir.join("state.db"))?;
    let removed = store.dequeue_branch(&branch)?;
    println!("Dequeue `{branch}`: removed={removed}");
    Ok(())
}

pub(crate) fn status(config: PathBuf, repo: Option<String>, json: bool) -> anyhow::Result<()> {
    let cfg = load_project(&config, repo.as_deref())?;
    let db_path = cfg.storage.root_dir.join("state.db");
    let logs_dir = cfg.storage.root_dir.join("logs");
    let git = GitEngine::new(
        cfg.storage.root_dir.join("bare.git"),
        cfg.storage.root_dir.join("slots"),
    );
    let now = unix_now();
    let host_snap = sample_host_snapshot(&cfg.storage.root_dir);
    let base_queue = cfg.to_queue_config();

    if !db_path.exists() {
        let cal_views = summarize_calibrations(&cfg.runner.resources, &[]);
        let empty_state = locktender_core::QueueState::default();
        let admission = evaluate_admission(
            &base_queue,
            &cfg.runner.resources,
            &host_snap,
            &[],
            &empty_state,
            &BTreeMap::new(),
        );
        let host_view = build_host_view(cfg.runner.resources.enabled, &host_snap, &admission);
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(&StatusJsonPayload {
                    now,
                    main_sha: None,
                    active_batches: Vec::new(),
                    active_slots_detail: Vec::new(),
                    waiting_queue: Vec::new(),
                    branch_tickets: Vec::new(),
                    host: Some(host_view),
                    calibration: cal_views,
                    advice: Vec::new(),
                    flaky: FlakySummaryView::default(),
                    counters: AuditCounters::default(),
                    equivalent_20m_runs: 0.0,
                })?
            );
        } else {
            println!("No state.db found yet at {}", db_path.display());
        }
        return Ok(());
    }
    let store = SqliteStore::open(&db_path)?;
    let state = store.load_state()?.unwrap_or_default();
    let counters = store.read_counters()?;
    let overrides = store.list_priority_overrides()?;
    let tickets = store.list_branch_tickets(None, 30)?;
    let calibrations = store.load_resource_calibrations()?;
    let pressure = store.load_telemetry_pressure_stats(
        cfg.runner
            .resources
            .effective_budget_cores(host_snap.total_cores),
        cfg.runner.resources.max_cpu_pressure_pct,
    )?;
    let advice =
        evaluate_config_advice(&cfg.runner.resources, &host_snap, &calibrations, &pressure);
    let flaky_view = store.flaky_summary(now)?;
    let waiting = state.ordered_waiting(now, cfg.queue.aging_points_per_min);

    let max_pool = if cfg.runner.resources.enabled {
        cfg.runner
            .resources
            .max_batch_slots
            .max(base_queue.batch_slots.len())
    } else {
        base_queue.batch_slots.len().max(1)
    };
    let mut probe_slots =
        candidate_batch_slot_pool(&base_queue.batch_slots, base_queue.fast_slot, max_pool);
    if let Some(fs) = base_queue.fast_slot
        && !probe_slots.contains(&fs)
    {
        probe_slots.push(fs);
    }
    for &s in state.active_batches.keys() {
        if !probe_slots.contains(&s) {
            probe_slots.push(s);
        }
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
        &base_queue,
        &cfg.runner.resources,
        &host_snap,
        &calibrations,
        &state,
        &slot_states,
    );
    let active_slots_detail = build_active_slots_detail_with_config(
        &state,
        &tickets,
        &logs_dir,
        &admission,
        &cfg.telemetry,
        now,
    );
    let host_view = build_host_view(cfg.runner.resources.enabled, &host_snap, &admission);
    let cal_views = summarize_calibrations(&cfg.runner.resources, &calibrations);

    if json {
        let payload = StatusJsonPayload {
            now,
            main_sha: state.main_sha.as_ref().map(|s| s.0.clone()),
            active_batches: state.active_batches.values().cloned().collect(),
            active_slots_detail,
            waiting_queue: waiting,
            branch_tickets: tickets,
            host: Some(host_view),
            calibration: cal_views,
            advice,
            flaky: flaky_view,
            equivalent_20m_runs: counters.equivalent_full_runs(),
            counters,
        };
        println!("{}", serde_json::to_string_pretty(&payload)?);
        return Ok(());
    }

    println!(
        "=== locktender status ({}/{} [forge={}]) ===",
        cfg.repo.owner, cfg.repo.name, cfg.repo.forge
    );
    println!(
        "main_sha: {}",
        state
            .main_sha
            .as_ref()
            .map(|s| s.as_str())
            .unwrap_or("<uninitialized>")
    );
    let cores_display = if host_view.budget_cores < host_view.total_cores {
        format!("{}(cap={})", host_view.total_cores, host_view.budget_cores)
    } else {
        host_view.total_cores.to_string()
    };
    let cgroup_tag = if host_view.cgroup_enforced {
        " [cgroup]"
    } else {
        ""
    };
    println!(
        "host: cores={} load1={:.2} psi_cpu={:.1}% ram={:.1}/{:.1} GiB free_disk={:.1} GiB slots={:?}/{:?}{}{}",
        cores_display,
        host_view.load1,
        host_view.cpu_psi_pct,
        host_view.used_ram_mb as f64 / 1024.0,
        host_view.total_ram_mb as f64 / 1024.0,
        host_view.free_disk_gb,
        host_view.admitted_batch_slots,
        host_view.candidate_batch_slots,
        cgroup_tag,
        host_view
            .throttle_reason
            .as_ref()
            .map_or_else(String::new, |r| format!(" [hold: {r}]"))
    );
    let sampled_cals: Vec<_> = cal_views.iter().filter(|c| c.samples > 0).collect();
    if !sampled_cals.is_empty() {
        println!("calibration (cold vs warm):");
        for c in sampled_cals {
            println!(
                "  {:?}/{:<4} samples={} p95_ram={:.1} GiB median_dur={}s -> min_req={}c/{:.1} GiB",
                c.profile,
                c.warmth.as_str(),
                c.samples,
                c.p95_ram_mb.unwrap_or(0) as f64 / 1024.0,
                c.median_duration_secs.unwrap_or(0),
                c.effective_min_cores,
                c.effective_min_ram_mb as f64 / 1024.0,
            );
        }
    }
    if !advice.is_empty() {
        println!("config_advisor ({}):", advice.len());
        for a in &advice {
            println!("  [{}] {}: {}", a.severity, a.code, a.summary);
        }
    }
    if flaky_view.quarantined_count > 0
        || flaky_view.observed_count > 0
        || flaky_view.saved_retries > 0
    {
        println!(
            "flaky_audit: quarantined={} observed={} saved_20m_retries={} active_quarantine={:?}",
            flaky_view.quarantined_count,
            flaky_view.observed_count,
            flaky_view.saved_retries,
            flaky_view.quarantined_tests,
        );
    }
    if !flaky_view.active_main_flakes.is_empty() {
        println!(
            "active_main_flakes ({}):",
            flaky_view.active_main_flakes.len()
        );
        for mf in &flaky_view.active_main_flakes {
            println!(
                "  [{}] {} (unrelated_batches={} ids={:?} branches={:?})",
                mf.status, mf.test_id, mf.distinct_batches, mf.batch_ids, mf.branches
            );
        }
    }
    println!("active_slots ({}):", active_slots_detail.len());
    for d in &active_slots_detail {
        let stage_str = d.stage.as_ref().map_or_else(
            || "starting".to_owned(),
            |st| format!("{}/{} {}", st.started_count, st.estimated_total, st.current),
        );
        let scope_tag = d
            .scope
            .as_deref()
            .map_or_else(String::new, |sc| format!(" [scope={sc}]"));
        println!(
            "  slot-{}: batch #{} [{}]{} {}s {:?} branches={:?} stage=\"{}\" retries={} spec_parent={:?}",
            d.slot,
            d.batch_id,
            d.warmth.as_str(),
            scope_tag,
            d.elapsed_secs,
            d.profile,
            d.branches,
            stage_str,
            d.retries_used,
            d.speculative_parent
        );
    }
    println!("waiting_queue ({}):", waiting.len());
    for pr in &waiting {
        let score =
            pr.priority
                .effective_score(pr.enqueued_at, now, cfg.queue.aging_points_per_min);
        println!(
            "  #{:<5} prio={:<10?} score={:<6} files={:<3} ref={}",
            pr.number, pr.priority, score, pr.changed_files_count, pr.title
        );
    }
    if !tickets.is_empty() {
        println!("recent_branch_tickets ({}):", tickets.len());
        for t in &tickets {
            if let Some(ref detail) = t.rejection_detail {
                let first_line = detail.lines().next().unwrap_or(detail);
                println!(
                    "  #{:<5} {:<10} prio={:<10?} branch={} ({})",
                    t.id, t.status, t.priority, t.branch, first_line
                );
            } else {
                println!(
                    "  #{:<5} {:<10} prio={:<10?} branch={}",
                    t.id, t.status, t.priority, t.branch
                );
            }
        }
    }
    if !overrides.is_empty() {
        println!("cli_overrides: {overrides:?}");
    }
    println!(
        "totals: batches_landed={} prs_landed={} auto_healed_conflicts={} rejected_conflict={} rejected_ci={} full_runs={} fast_runs={} equiv_20m_runs={:.2}",
        counters.batches_landed,
        counters.prs_landed,
        counters.conflicts_auto_resolved,
        counters.prs_rejected_conflict,
        counters.prs_rejected_ci,
        counters.full_runs_started,
        counters.fast_runs_started,
        counters.equivalent_full_runs(),
    );
    Ok(())
}
