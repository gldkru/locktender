//! Starting CI runs on slots.

use std::collections::VecDeque;

use locktender_core::{BatchId, CommitSha, Effect, Event, RunProfile, SlotId, step};
use locktender_forge::plugins::{BatchStartedPayload, payload_json};
use locktender_forge::{Forge, GateStatus};
use locktender_runner::{CiBackend, SlotRunSpec};

use crate::engine::Orchestrator;
use crate::engine::effects::EffectContext;

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    /// Starts the CI run of `commit_sha` on `slot`, rolling the slot back if it cannot start.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_start_slot_run(
        &mut self,
        ctx: EffectContext<'_>,
        slot: SlotId,
        batch_id: BatchId,
        base_sha: CommitSha,
        commit_sha: CommitSha,
        profile: RunProfile,
        scope: Option<String>,
        attempt: u32,
        queue: &mut VecDeque<Effect>,
    ) {
        let EffectContext {
            now,
            host,
            calibrations,
        } = ctx;
        let plan = self.compute_admission(host, calibrations);
        let quota = plan.quotas.get(&slot).copied();
        let warmth = quota.map_or_else(
            || {
                self.git
                    .inspect_slot_warmth(slot, &self.settings.preserve_caches)
            },
            |q| q.warmth,
        );
        let cmd_override = if profile == RunProfile::Full {
            scope
                .as_ref()
                .and_then(|s| self.settings.scopes.get(s))
                .and_then(|sc| sc.cmd.clone())
        } else {
            None
        };
        let quarantined_tests = if self.settings.flaky.enabled {
            self.store
                .expire_and_list_active_quarantined(now)
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let scope_tag = scope.as_deref().unwrap_or("global");
        let _ = self
            .forge
            .set_gate_status(
                &commit_sha,
                &self.settings.gate_context,
                GateStatus::Pending,
                &format!(
                    "Locktender testing batch #{batch_id} on slot-{slot} [scope={scope_tag}] ({}, try {attempt})",
                    warmth.as_str()
                ),
            )
            .await;
        if let Err(err) = self
            .ci
            .start_slot(SlotRunSpec {
                slot,
                batch_id,
                base_sha,
                commit_sha: commit_sha.clone(),
                profile,
                scope: scope.clone(),
                cmd_override,
                attempt,
                warmth,
                allocated_cores: quota.map(|q| q.cores),
                allocated_ram_mb: quota.map(|q| q.ram_mb),
                quarantined_tests,
                // Same whole-tree trust as `Regenerate`: the batch tip is trusted only
                // if its PRs and every speculative ancestor are non-fork. Untrusted
                // runs get a separate cache namespace (fail closed on unknown tips).
                trusted: self.regenerate_base_trusted(&commit_sha),
            })
            .await
        {
            eprintln!("[locktender] StartSlotRun batch #{batch_id} on slot-{slot} failed: {err}");
            let _ = self.store.record_audit(
                now,
                "slot_start_failed",
                Some(batch_id),
                0,
                &format!("slot={slot} err={err}"),
            );
            let rollback = step(
                &mut self.state,
                Event::SlotStartFailed {
                    now,
                    slot,
                    batch_id,
                },
                &plan.queue_config,
            );
            queue.extend(rollback);
            return;
        }
        let audit_kind = match profile {
            RunProfile::Full => "slot_started_full",
            RunProfile::Fast => "slot_started_fast",
        };
        let _ = self.store.record_audit(
            now,
            audit_kind,
            Some(batch_id),
            1,
            &format!(
                "slot={slot} try={attempt} warmth={} sha={}",
                warmth.as_str(),
                commit_sha.as_str()
            ),
        );
        // A successful start proves setup infra works (ends any infra outage backoff).
        let started = step(
            &mut self.state,
            Event::SlotRunStarted {
                now,
                slot,
                batch_id,
            },
            &plan.queue_config,
        );
        queue.extend(started);
        if self.plugins.has_subscribers("batch.started") {
            let env = self.build_envelope(
                now,
                "batch.started",
                "low",
                format!("[locktender:started] batch #{batch_id} on slot-{slot} [scope={scope_tag}]"),
                format!(
                    "Locktender started batch #{batch_id} on `slot-{slot}` (`{scope_tag}`, `{}`, try {attempt}, sha `{}`).",
                    warmth.as_str(),
                    commit_sha.as_str()
                ),
                payload_json(&BatchStartedPayload {
                    batch_id,
                    slot,
                    scope: scope_tag,
                    profile,
                    warmth: warmth.as_str(),
                    attempt,
                    commit_sha: commit_sha.as_str(),
                }),
            );
            self.plugins.spawn_event(env);
        }
    }
}
