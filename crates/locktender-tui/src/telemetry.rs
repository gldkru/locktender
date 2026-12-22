//! Live wave, stage progress, and host resource telemetry view models (`RFC 0004`).

use std::collections::BTreeMap;
use std::path::Path;

use locktender_core::{
    BatchId, BatchRun, CandidatePr, PrNumber, Priority, QueueState, RunProfile, SlotId, SlotWarmth,
    UnixSecs,
};
use locktender_flaky::FlakySummaryView;
pub use locktender_flaky::{shorten_stage_name, shorten_stage_name_with_aliases};
use locktender_resources::{AdmissionPlan, CalibratedProfileView, ConfigAdvice, HostSnapshot};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BranchTicket {
    pub id: PrNumber,
    pub branch: String,
    pub priority: Priority,
    pub status: String,
    /// New target tip once `merged`; otherwise empty.
    pub head_sha: Option<String>,
    /// The only branch head this ticket may land (`enqueue --head`).
    #[serde(default)]
    pub expected_head: Option<String>,
    pub rejection_detail: Option<String>,
    #[serde(default)]
    pub author: Option<String>,
    pub enqueued_at: UnixSecs,
    pub updated_at: UnixSecs,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AuditCounters {
    pub batches_landed: u64,
    pub prs_landed: u64,
    pub prs_rejected_conflict: u64,
    pub prs_rejected_ci: u64,
    #[serde(default)]
    pub conflicts_auto_resolved: u64,
    pub full_runs_started: u64,
    pub fast_runs_started: u64,
    pub slot_runs_cancelled: u64,
}

impl AuditCounters {
    /// Equivalent 20-minute full-suite runs (`full = 1.0`, `fast 1.5m = 0.075`).
    pub fn equivalent_full_runs(&self) -> f64 {
        (self.full_runs_started as f64) + (self.fast_runs_started as f64) * 0.075
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotStageProgress {
    pub current: String,
    pub raw_stage: String,
    pub started_count: usize,
    pub completed_count: usize,
    pub estimated_total: usize,
    pub failed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ActiveSlotTelemetry {
    pub slot: SlotId,
    pub batch_id: BatchId,
    pub profile: RunProfile,
    #[serde(default)]
    pub scope: Option<String>,
    pub warmth: SlotWarmth,
    pub allocated_cores: u32,
    pub allocated_ram_mb: u64,
    pub elapsed_secs: u64,
    pub expected_secs: Option<u64>,
    pub branches: Vec<String>,
    pub priorities: Vec<Priority>,
    pub retries_used: u32,
    pub is_emergency: bool,
    pub is_bisect_shard: bool,
    pub is_post_drift_verify: bool,
    pub speculative_parent: Option<BatchId>,
    pub completed_waiting_for_parent: bool,
    pub stage: Option<SlotStageProgress>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HostResourceView {
    pub elastic_enabled: bool,
    pub total_cores: u32,
    pub budget_cores: u32,
    pub load1: f64,
    pub cpu_psi_pct: f64,
    pub mem_psi_pct: f64,
    pub total_ram_mb: u64,
    pub budget_ram_mb: u64,
    pub avail_ram_mb: u64,
    pub used_ram_mb: u64,
    pub free_disk_gb: f64,
    pub cgroup_enforced: bool,
    pub admitted_batch_slots: Vec<SlotId>,
    pub candidate_batch_slots: Vec<SlotId>,
    pub fast_slot: Option<SlotId>,
    pub throttle_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusJsonPayload {
    pub now: UnixSecs,
    pub main_sha: Option<String>,
    pub active_batches: Vec<BatchRun>,
    pub active_slots_detail: Vec<ActiveSlotTelemetry>,
    pub waiting_queue: Vec<CandidatePr>,
    pub branch_tickets: Vec<BranchTicket>,
    pub host: Option<HostResourceView>,
    pub calibration: Vec<CalibratedProfileView>,
    pub advice: Vec<ConfigAdvice>,
    pub flaky: FlakySummaryView,
    pub counters: AuditCounters,
    pub equivalent_20m_runs: f64,
}

/// Configurable stage-marker log parser settings (`[telemetry]` in `locktender.toml`).
///
/// Defaults to vendor-neutral Locktender markers (`▶/✓/✗ [locktender:stage] `, `::group::`,
/// `=== STAGE:`, `==> `) while allowing any repository to plug in its own CI stage prefixes
/// and short label aliases via `locktender.toml` without touching Rust core crates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct StageLogConfig {
    pub expected_full_stages: usize,
    pub expected_fast_stages: usize,
    pub stage_start_prefixes: Vec<String>,
    pub stage_ok_prefixes: Vec<String>,
    pub stage_fail_prefixes: Vec<String>,
    pub stage_aliases: BTreeMap<String, String>,
}

impl Default for StageLogConfig {
    fn default() -> Self {
        Self {
            expected_full_stages: 1,
            expected_fast_stages: 1,
            stage_start_prefixes: vec!["▶ [locktender:stage] ".into()],
            stage_ok_prefixes: vec!["✓ [locktender:stage] ".into()],
            stage_fail_prefixes: vec!["✗ [locktender:stage] ".into()],
            stage_aliases: BTreeMap::new(),
        }
    }
}

fn strip_any_prefix<'a>(line: &'a str, prefixes: &[String]) -> Option<&'a str> {
    for pfx in prefixes {
        if !pfx.is_empty()
            && let Some(rest) = line.strip_prefix(pfx.as_str())
        {
            return Some(rest);
        }
    }
    None
}

/// Parses live stage markers (`[locktender:stage]`, `=== STAGE: ... ===`, `::group::`, `==> `)
/// using default vendor-neutral stage rules.
pub fn parse_slot_stage_from_log(log_text: &str, profile: RunProfile) -> Option<SlotStageProgress> {
    parse_slot_stage_from_log_with_config(log_text, profile, &StageLogConfig::default())
}

/// Parses live stage markers using repository-configured `[telemetry]` prefixes & aliases.
pub fn parse_slot_stage_from_log_with_config(
    log_text: &str,
    profile: RunProfile,
    cfg: &StageLogConfig,
) -> Option<SlotStageProgress> {
    if log_text.trim().is_empty() {
        return None;
    }

    let mut started_order: Vec<String> = Vec::new();
    let mut completed: Vec<String> = Vec::new();
    let mut failed_stage: Option<String> = None;

    for line in log_text.lines() {
        let trimmed = line.trim();
        if let Some(name) = strip_any_prefix(trimmed, &cfg.stage_start_prefixes) {
            let s = name.trim().to_owned();
            if !s.is_empty() && !started_order.contains(&s) {
                started_order.push(s);
            }
        } else if let Some(rest) = strip_any_prefix(trimmed, &cfg.stage_ok_prefixes) {
            let base = rest
                .rfind(" (")
                .map_or(rest, |idx| &rest[..idx])
                .trim()
                .to_owned();
            if !base.is_empty() {
                if !started_order.contains(&base) {
                    started_order.push(base.clone());
                }
                if !completed.contains(&base) {
                    completed.push(base);
                }
            }
        } else if let Some(rest) = strip_any_prefix(trimmed, &cfg.stage_fail_prefixes) {
            let base = rest
                .rfind(" (")
                .map_or(rest, |idx| &rest[..idx])
                .trim()
                .to_owned();
            if !base.is_empty() {
                if !started_order.contains(&base) {
                    started_order.push(base.clone());
                }
                failed_stage = Some(base);
            }
        } else if let Some(group_name) = trimmed
            .strip_prefix("::group::")
            .or_else(|| {
                trimmed
                    .strip_prefix("=== STAGE:")
                    .map(|s| s.trim_end_matches('='))
            })
            .or_else(|| trimmed.strip_prefix("==> "))
        {
            let clean = group_name.trim().to_owned();
            if !clean.is_empty() {
                if let Some(prev) = started_order.last().cloned()
                    && prev != clean
                    && !completed.contains(&prev)
                {
                    completed.push(prev);
                }
                if !started_order.contains(&clean) {
                    started_order.push(clean);
                }
            }
        } else if trimmed == "::endgroup::"
            && let Some(prev) = started_order.last().cloned()
            && !completed.contains(&prev)
        {
            completed.push(prev);
        }
    }

    if !started_order.is_empty() {
        let raw_current = failed_stage
            .clone()
            .or_else(|| {
                started_order
                    .iter()
                    .rev()
                    .find(|s| !completed.contains(s))
                    .cloned()
            })
            .or_else(|| started_order.last().cloned())
            .unwrap_or_else(|| "running".into());

        let default_total = match profile {
            RunProfile::Fast => cfg.expected_fast_stages.max(1),
            RunProfile::Full => cfg.expected_full_stages.max(1),
        };
        let estimated_total = default_total.max(started_order.len());
        return Some(SlotStageProgress {
            current: shorten_stage_name_with_aliases(&raw_current, &cfg.stage_aliases),
            raw_stage: raw_current,
            started_count: started_order.len(),
            completed_count: completed.len(),
            estimated_total,
            failed: failed_stage.is_some(),
        });
    }

    let last_line = log_text
        .lines()
        .rev()
        .map(str::trim)
        .find(|l| !l.is_empty())?;
    Some(SlotStageProgress {
        current: shorten_stage_name_with_aliases(last_line, &cfg.stage_aliases),
        raw_stage: last_line.to_owned(),
        started_count: 1,
        completed_count: 0,
        estimated_total: 1,
        failed: false,
    })
}

pub fn build_active_slots_detail(
    state: &QueueState,
    tickets: &[BranchTicket],
    logs_dir: &Path,
    admission: &AdmissionPlan,
    now: UnixSecs,
) -> Vec<ActiveSlotTelemetry> {
    build_active_slots_detail_with_config(
        state,
        tickets,
        logs_dir,
        admission,
        &StageLogConfig::default(),
        now,
    )
}

pub fn build_active_slots_detail_with_config(
    state: &QueueState,
    tickets: &[BranchTicket],
    logs_dir: &Path,
    admission: &AdmissionPlan,
    stage_cfg: &StageLogConfig,
    now: UnixSecs,
) -> Vec<ActiveSlotTelemetry> {
    let ticket_by_id: BTreeMap<u64, &BranchTicket> = tickets.iter().map(|t| (t.id, t)).collect();
    let mut details = Vec::with_capacity(state.active_batches.len());

    for (&slot, batch) in &state.active_batches {
        let quota = admission.quotas.get(&slot);
        let warmth = quota.map_or(SlotWarmth::Cold, |q| q.warmth);
        let allocated_cores = quota.map_or(1, |q| q.cores);
        let allocated_ram_mb = quota.map_or(0, |q| q.ram_mb);
        let expected_secs = quota.and_then(|q| q.expected_secs);

        let mut branches = Vec::with_capacity(batch.prs.len());
        let mut priorities = Vec::with_capacity(batch.prs.len());
        for &pr_id in &batch.prs {
            if let Some(cand) = state.candidates.get(&pr_id) {
                branches.push(cand.title.clone());
                priorities.push(cand.priority);
            } else if let Some(t) = ticket_by_id.get(&pr_id) {
                branches.push(t.branch.clone());
                priorities.push(t.priority);
            } else {
                branches.push(format!("#{pr_id}"));
            }
        }

        let log_path = logs_dir.join(format!("batch-{}-slot-{slot}.log", batch.id));
        let stage = std::fs::read_to_string(&log_path)
            .ok()
            .and_then(|raw| parse_slot_stage_from_log_with_config(&raw, batch.profile, stage_cfg));

        details.push(ActiveSlotTelemetry {
            slot,
            batch_id: batch.id,
            profile: batch.profile,
            scope: batch.scope.clone(),
            warmth,
            allocated_cores,
            allocated_ram_mb,
            elapsed_secs: now.saturating_sub(batch.started_at),
            expected_secs,
            branches,
            priorities,
            retries_used: batch.retries_used,
            is_emergency: batch.is_emergency,
            is_bisect_shard: batch.is_bisect_shard,
            is_post_drift_verify: batch.is_post_drift_verify,
            speculative_parent: batch.speculative_parent,
            completed_waiting_for_parent: batch.completed_waiting_for_parent,
            stage,
        });
    }

    details
}

pub fn build_host_view(
    elastic_enabled: bool,
    host: &HostSnapshot,
    admission: &AdmissionPlan,
) -> HostResourceView {
    HostResourceView {
        elastic_enabled,
        total_cores: host.total_cores,
        budget_cores: admission.budget_cores,
        load1: host.load1,
        cpu_psi_pct: host.cpu_psi_pct,
        mem_psi_pct: host.mem_psi_pct,
        total_ram_mb: host.total_ram_mb,
        budget_ram_mb: admission.budget_ram_mb,
        avail_ram_mb: host.avail_ram_mb,
        used_ram_mb: host.used_ram_mb(),
        free_disk_gb: host.free_disk_gb,
        cgroup_enforced: admission.cgroup_enforced,
        admitted_batch_slots: admission.queue_config.batch_slots.clone(),
        candidate_batch_slots: admission.candidate_pool.clone(),
        fast_slot: admission.queue_config.fast_slot,
        throttle_reason: admission.throttle_reason.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_stage_progress_aliases_and_failures() {
        let mut cfg = StageLogConfig {
            expected_full_stages: 8,
            ..StageLogConfig::default()
        };
        cfg.stage_aliases
            .insert("Database persistence".into(), "DB Suite".into());

        let log = "\
▶ [locktender:stage] Formatting & Lint
✓ [locktender:stage] Formatting & Lint (1.12s)
▶ [locktender:stage] Dependency Audit
✓ [locktender:stage] Dependency Audit (0.45s)
▶ [locktender:stage] Build & Unit Suite
✓ [locktender:stage] Build & Unit Suite (22.40s)
▶ [locktender:stage] Database persistence & migration checks
";
        let prog = parse_slot_stage_from_log_with_config(log, RunProfile::Full, &cfg).unwrap();
        assert_eq!(prog.current, "DB Suite");
        assert_eq!(prog.completed_count, 3);
        assert_eq!(prog.started_count, 4);
        assert_eq!(prog.estimated_total, 8);
        assert!(!prog.failed);

        let failed_log = format!(
            "{log}✗ [locktender:stage] Database persistence & migration checks (41.00s)\n"
        );
        let failed =
            parse_slot_stage_from_log_with_config(&failed_log, RunProfile::Full, &cfg).unwrap();
        assert!(failed.failed);
        assert_eq!(failed.current, "DB Suite");

        let poly_log = "\
=== STAGE: Go Vet & Build ===
ok  example.com/acme/api/cmd
=== STAGE: Go Integration Tests ===
";
        let poly_prog = parse_slot_stage_from_log(poly_log, RunProfile::Full).unwrap();
        assert_eq!(poly_prog.current, "Go Integration Tests");
        assert_eq!(poly_prog.completed_count, 1);
        assert_eq!(poly_prog.started_count, 2);
    }
}
