//! Pure terminal dashboard renderer (`locktender top`) across single-repo and multi-repo broker deployments.

use std::fmt::Write as _;

use locktender_core::{CandidatePr, SlotId, UnixSecs};
use locktender_flaky::FlakySummaryView;
use locktender_resources::{CalibratedProfileView, ConfigAdvice};

use crate::telemetry::{ActiveSlotTelemetry, AuditCounters, HostResourceView};

pub struct RepoTopView {
    pub slug: String,
    pub forge: String,
    pub backend: String,
    pub merge_strategy: String,
    pub initialized: bool,
    pub main_sha: Option<String>,
    pub aging_points_per_min: u32,
    pub admitted_slots: Vec<SlotId>,
    pub candidate_pool: Vec<SlotId>,
    pub throttle_reason: Option<String>,
    pub active_slots: Vec<ActiveSlotTelemetry>,
    pub waiting: Vec<CandidatePr>,
    pub calibrations: Vec<CalibratedProfileView>,
    pub advice: Vec<ConfigAdvice>,
    pub flaky: FlakySummaryView,
    pub counters: AuditCounters,
}

pub fn ascii_bar(ratio: f64, width: usize) -> String {
    let clamped = ratio.clamp(0.0, 1.0);
    let filled = ((clamped * (width as f64)).round() as usize).min(width);
    let mut s = String::with_capacity(width + 2);
    s.push('[');
    for i in 0..width {
        s.push(if i < filled { '#' } else { '-' });
    }
    s.push(']');
    s
}

pub fn render_top_frame(
    host_view: &HostResourceView,
    repos: &[RepoTopView],
    now: UnixSecs,
) -> String {
    let mut out = String::with_capacity(4096);
    if repos.is_empty() {
        return "Locktender: no repositories configured.\n".into();
    }

    let cpu_ratio = (host_view.load1 / f64::from(host_view.budget_cores.max(1))).clamp(0.0, 1.0);
    let ram_ratio =
        (host_view.used_ram_mb as f64 / (host_view.total_ram_mb.max(1) as f64)).clamp(0.0, 1.0);

    let _ = writeln!(
        out,
        "================================================================================"
    );
    let _ = writeln!(
        out,
        " LOCKTENDER (`locktender top`)  |  repos={}  |  ts={}  |  cgroup={}",
        repos.len(),
        now,
        if host_view.cgroup_enforced {
            "ON"
        } else {
            "off"
        }
    );
    let _ = writeln!(
        out,
        " CPU {} load1={:.2}/{}c (cap={}c) psi_cpu={:.1}%",
        ascii_bar(cpu_ratio, 16),
        host_view.load1,
        host_view.total_cores,
        host_view.budget_cores,
        host_view.cpu_psi_pct
    );
    let _ = writeln!(
        out,
        " RAM {} {:.1}/{:.1} GiB (cap={:.1} GiB) psi_mem={:.1}% disk={:.1} GiB",
        ascii_bar(ram_ratio, 16),
        host_view.used_ram_mb as f64 / 1024.0,
        host_view.total_ram_mb as f64 / 1024.0,
        host_view.budget_ram_mb as f64 / 1024.0,
        host_view.mem_psi_pct,
        host_view.free_disk_gb
    );
    let _ = writeln!(
        out,
        "================================================================================"
    );

    for repo in repos {
        if !repo.initialized {
            let _ = writeln!(
                out,
                "\n--- {} [forge={} backend={} strategy={}] (awaiting first daemon boot) ---",
                repo.slug, repo.forge, repo.backend, repo.merge_strategy
            );
            continue;
        }

        let short_main = repo
            .main_sha
            .as_deref()
            .map(|s| &s[..s.len().min(8)])
            .unwrap_or("<uninit>");

        let _ = writeln!(
            out,
            "\n--- {} [forge={} backend={} main={short_main} admitted_slots={:?}/{:?}] ---",
            repo.slug, repo.forge, repo.backend, repo.admitted_slots, repo.candidate_pool
        );
        if let Some(ref hold) = repo.throttle_reason {
            let _ = writeln!(out, "  throttle_hold: {hold}");
        }

        let _ = writeln!(out, "  ACTIVE SLOTS ({}):", repo.active_slots.len());
        if repo.active_slots.is_empty() {
            let _ = writeln!(out, "    (idle)");
        } else {
            for d in &repo.active_slots {
                let (bar, stage_label) = match &d.stage {
                    Some(st) => {
                        let ratio = st.started_count as f64 / (st.estimated_total.max(1) as f64);
                        (
                            ascii_bar(ratio, 10),
                            format!("{}/{} {}", st.started_count, st.estimated_total, st.current),
                        )
                    }
                    None => (ascii_bar(0.05, 10), "starting".into()),
                };
                let scope_lbl = d.scope.as_deref().unwrap_or("global");
                let _ = writeln!(
                    out,
                    "    slot-{:<2} #{} [{:<4}|{}] {} {:>4}s {:<24} {:?}",
                    d.slot,
                    d.batch_id,
                    d.warmth.as_str(),
                    scope_lbl,
                    bar,
                    d.elapsed_secs,
                    stage_label,
                    d.branches
                );
            }
        }

        let _ = writeln!(out, "  WAITING QUEUE ({}):", repo.waiting.len());
        for pr in repo.waiting.iter().take(12) {
            let score = pr
                .priority
                .effective_score(pr.enqueued_at, now, repo.aging_points_per_min);
            let scope_lbl = pr.scope.as_deref().unwrap_or("global");
            let author_lbl = pr.author.as_deref().unwrap_or("-");
            let _ = writeln!(
                out,
                "    #{:<5} {:<9?} score={:<5} scope={:<8} @{} ({}f) {}",
                pr.number,
                pr.priority,
                score,
                scope_lbl,
                author_lbl,
                pr.changed_files_count,
                pr.title
            );
        }

        let sampled_cals: Vec<_> = repo.calibrations.iter().filter(|c| c.samples > 0).collect();
        if !sampled_cals.is_empty() {
            let summary: Vec<String> = sampled_cals
                .into_iter()
                .map(|c| {
                    format!(
                        "{:?}/{}:n={} p95={:.1}G med={}s",
                        c.profile,
                        c.warmth.as_str(),
                        c.samples,
                        c.p95_ram_mb.unwrap_or(0) as f64 / 1024.0,
                        c.median_duration_secs.unwrap_or(0)
                    )
                })
                .collect();
            let _ = writeln!(out, "  CALIBRATION : {}", summary.join(" | "));
        }
        if !repo.flaky.active_main_flakes.is_empty() {
            let _ = writeln!(
                out,
                "  MAIN-FLAKES ({}):",
                repo.flaky.active_main_flakes.len()
            );
            for mf in &repo.flaky.active_main_flakes {
                let _ = writeln!(
                    out,
                    "    [{:<11}] batches={} {:?} test={}",
                    mf.status, mf.distinct_batches, mf.batch_ids, mf.test_id
                );
            }
        }
        if !repo.advice.is_empty() {
            let codes: Vec<&str> = repo.advice.iter().map(|a| a.code.as_str()).collect();
            let _ = writeln!(out, "  ADVISOR     : {:?}", codes);
        }
        let _ = writeln!(
            out,
            "  TOTALS      : landed_prs={} batches={} auto_healed_conflicts={} rejected(conflict={},ci={}) flaky_quarantined={} saved_retries={} equiv_runs={:.2}",
            repo.counters.prs_landed,
            repo.counters.batches_landed,
            repo.counters.conflicts_auto_resolved,
            repo.counters.prs_rejected_conflict,
            repo.counters.prs_rejected_ci,
            repo.flaky.quarantined_count,
            repo.flaky.saved_retries,
            repo.counters.equivalent_full_runs()
        );
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use locktender_core::{CommitSha, Priority};

    #[test]
    fn renders_dashboard_bars_waiting_queue_and_totals() {
        let host = HostResourceView {
            elastic_enabled: true,
            total_cores: 16,
            budget_cores: 16,
            load1: 8.0,
            cpu_psi_pct: 2.5,
            mem_psi_pct: 0.0,
            total_ram_mb: 32_768,
            budget_ram_mb: 28_672,
            avail_ram_mb: 24_576,
            used_ram_mb: 8_192,
            free_disk_gb: 250.0,
            cgroup_enforced: true,
            admitted_batch_slots: vec![0, 1],
            candidate_batch_slots: vec![0, 1],
            fast_slot: Some(2),
            throttle_reason: None,
        };
        let repo = RepoTopView {
            slug: "corp/app".into(),
            forge: "gitlab".into(),
            backend: "docker_slots".into(),
            merge_strategy: "no_ff".into(),
            initialized: true,
            main_sha: Some("abcdef123456".into()),
            aging_points_per_min: 2,
            admitted_slots: vec![0, 1],
            candidate_pool: vec![0, 1],
            throttle_reason: None,
            active_slots: Vec::new(),
            waiting: vec![CandidatePr {
                number: 7,
                title: "feat/billing".into(),
                head_sha: CommitSha("1234".into()),
                priority: Priority::P1,
                changed_files_count: 4,
                enqueued_at: 1_000,
                scope: Some("billing".into()),
                author: Some("alice".into()),
                is_fork: false,
            }],
            calibrations: Vec::new(),
            advice: Vec::new(),
            flaky: FlakySummaryView::default(),
            counters: AuditCounters {
                batches_landed: 3,
                prs_landed: 11,
                ..AuditCounters::default()
            },
        };
        let frame = render_top_frame(&host, &[repo], 1_060);
        assert!(frame.contains("LOCKTENDER (`locktender top`)"));
        assert!(frame.contains("cgroup=ON"));
        assert!(frame.contains("corp/app [forge=gitlab backend=docker_slots main=abcdef12"));
        assert!(frame.contains("@alice"));
        assert!(frame.contains("landed_prs=11"));
    }
}
