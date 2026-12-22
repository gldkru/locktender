//! Slots, their disk state, resource admission and resource config advice.

use std::collections::BTreeMap;

use locktender_core::{SlotId, UnixSecs};
use locktender_forge::Forge;
use locktender_forge::plugins::{ConfigAdviceItem, ConfigAdvicePayload, payload_json};
use locktender_resources::{HostSnapshot, sample_admission_host_snapshot};
use locktender_runner::CiBackend;

use crate::engine::Orchestrator;
use crate::resources::{
    AdmissionPlan, SlotDiskAndRss, candidate_batch_slot_pool, evaluate_admission,
    evaluate_config_advice,
};
use crate::store::ProfileCalibration;

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    pub fn all_slots(&self) -> Vec<SlotId> {
        let max_pool = if self.settings.resources.enabled {
            self.settings
                .resources
                .max_batch_slots
                .max(self.settings.queue.batch_slots.len())
        } else {
            self.settings.queue.batch_slots.len().max(1)
        };
        let mut slots = candidate_batch_slot_pool(
            &self.settings.queue.batch_slots,
            self.settings.queue.fast_slot,
            max_pool,
        );
        if let Some(fs) = self.settings.queue.fast_slot
            && !slots.contains(&fs)
        {
            slots.push(fs);
        }
        for &active_slot in self.state.active_batches.keys() {
            if !slots.contains(&active_slot) {
                slots.push(active_slot);
            }
        }
        slots
    }

    /// Returns `(reserved_cores, reserved_ram_mb)` actively occupied by this repo's running/assembling slots.
    pub fn active_reserved_resources(&self) -> (u32, u64) {
        if self.state.active_batches.is_empty() && self.state.assembling.is_empty() {
            return (0, 0);
        }
        let host = sample_admission_host_snapshot(
            self.git.bare_dir(),
            self.settings.resources.slots_run_in_daemon_cgroup,
        );
        let calibrations = self.store.load_resource_calibrations().unwrap_or_default();
        let plan = evaluate_admission(
            &self.settings.queue,
            &self.settings.resources,
            &host,
            &calibrations,
            &self.state,
            &self.build_slot_disk_states(),
        );
        if self.settings.resources.enabled {
            (plan.reserved_cores, plan.reserved_ram_mb)
        } else {
            let busy_count = (self.state.active_batches.len() + self.state.assembling.len()) as u32;
            let per_slot_cores = self.settings.resources.full.min_cores.max(1);
            let per_slot_ram_mb =
                ((self.settings.resources.full.min_ram_gb.max(0.5)) * 1024.0).round() as u64;
            (
                busy_count.saturating_mul(per_slot_cores),
                u64::from(busy_count).saturating_mul(per_slot_ram_mb),
            )
        }
    }

    fn build_slot_disk_states(&self) -> BTreeMap<SlotId, SlotDiskAndRss> {
        let mut slot_states = BTreeMap::new();
        for s in self.all_slots() {
            let worktree_exists = self.git.slot_path(s).join(".git").exists();
            let warmth = self
                .git
                .inspect_slot_warmth(s, &self.settings.preserve_caches);
            let live_rss_mb = self.ci.live_slot_rss_mb(s);
            slot_states.insert(
                s,
                SlotDiskAndRss {
                    worktree_exists,
                    warmth,
                    live_rss_mb,
                    start_avail_ram_mb: self.ci.slot_start_avail_ram_mb(s),
                },
            );
        }
        slot_states
    }

    pub fn compute_admission(
        &self,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
    ) -> AdmissionPlan {
        let mut plan = self.compute_resource_admission(host, calibrations);
        if self.draining {
            plan.queue_config.batch_slots.clear();
            plan.queue_config.fast_slot = None;
            plan.throttle_reason = Some("draining for binary upgrade".to_owned());
        }
        plan
    }

    fn compute_resource_admission(
        &self,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
    ) -> AdmissionPlan {
        let mut slot_states = self.build_slot_disk_states();
        let (peer_cores, peer_ram_mb) = self.peer_reserved_resources;
        if peer_cores == 0 && peer_ram_mb == 0 {
            return evaluate_admission(
                &self.settings.queue,
                &self.settings.resources,
                host,
                calibrations,
                &self.state,
                &slot_states,
            );
        }

        let mut eff_res = self.settings.resources.clone();
        let mut eff_host = host.clone();
        let base_budget_cores = eff_res.effective_budget_cores(host.total_cores);
        let base_budget_ram_mb = eff_res.effective_budget_ram_mb(host.total_ram_mb);
        let rem_cores = base_budget_cores.saturating_sub(peer_cores);
        let rem_ram_mb = base_budget_ram_mb.saturating_sub(peer_ram_mb);

        if rem_cores < eff_res.full.min_cores
            || (rem_ram_mb as f64) < (eff_res.full.min_ram_gb * 1024.0)
        {
            // Sibling repo(s) in MultiRepoBroker currently saturate the shared host budget:
            // yield new batch slots politely instead of force-admitting `min_batch_slots = 1`.
            eff_res.enabled = true;
            eff_res.min_batch_slots = 0;
        }
        eff_res.max_cores = Some(rem_cores.max(1));
        eff_res.max_ram_gb = Some((rem_ram_mb.max(512) as f64) / 1024.0);
        eff_host.avail_ram_mb = eff_host.avail_ram_mb.saturating_sub(peer_ram_mb);
        for st in slot_states.values_mut() {
            st.start_avail_ram_mb = st.start_avail_ram_mb.map(|b| b.saturating_sub(peer_ram_mb));
        }

        let mut plan = evaluate_admission(
            &self.settings.queue,
            &eff_res,
            &eff_host,
            calibrations,
            &self.state,
            &slot_states,
        );
        if rem_cores < eff_res.full.min_cores
            && self.state.active_batches.is_empty()
            && self.state.assembling.is_empty()
        {
            plan.queue_config.batch_slots.clear();
            plan.throttle_reason = Some(format!(
                "shared_broker_busy (peer_cores={peer_cores}/{base_budget_cores})"
            ));
        }
        plan
    }

    pub(super) async fn check_and_notify_config_advice(
        &self,
        now: UnixSecs,
        host: &HostSnapshot,
        calibrations: &[ProfileCalibration],
    ) {
        if !self.settings.resources.enabled || !self.plugins.has_subscribers("config.advice") {
            return;
        }
        let Ok(pressure) = self.store.load_telemetry_pressure_stats(
            self.settings
                .resources
                .effective_budget_cores(host.total_cores),
            self.settings.resources.max_cpu_pressure_pct,
        ) else {
            return;
        };
        let advice =
            evaluate_config_advice(&self.settings.resources, host, calibrations, &pressure);
        if advice.is_empty() {
            return;
        }
        let fingerprint: String = advice
            .iter()
            .map(|a| format!("{}:{}", a.code, a.recommended_toml.replace('\n', ";")))
            .collect::<Vec<_>>()
            .join("|");
        let cooldown_secs = self.settings.advisor_cooldown_hours.max(1) * 3600;
        if !self
            .store
            .should_emit_advisor_alert(&fingerprint, now, cooldown_secs)
            .unwrap_or(false)
        {
            return;
        }

        let codes: Vec<&str> = advice.iter().map(|a| a.code.as_str()).collect();
        let subject = format!(
            "[locktender:advisor] Resource config tuning suggested ({})",
            codes.join(", ")
        );
        let items: Vec<String> = advice
            .iter()
            .map(|a| {
                format!(
                    "- **[{}] `{}`:** {}\n```toml\n{}\n```",
                    a.severity, a.code, a.summary, a.recommended_toml
                )
            })
            .collect();
        let body = format!(
            "Locktender analyzed live slot telemetry (`resource_samples` + `flaky_events`) and detected a non-optimal `[runner.resources]` configuration:\n\n{}\n\nShould we apply this `[runner.resources]` update to `locktender.toml`?",
            items.join("\n\n")
        );

        let env = self.build_envelope(
            now,
            "config.advice",
            "normal",
            subject,
            body,
            payload_json(&ConfigAdvicePayload {
                advice: &advice
                    .iter()
                    .map(|a| ConfigAdviceItem {
                        code: &a.code,
                        severity: &a.severity,
                        summary: &a.summary,
                        recommended_toml: &a.recommended_toml,
                    })
                    .collect::<Vec<_>>(),
            }),
        );
        self.plugins.spawn_event(env);
        let _ = self.store.record_advisor_alert_sent(&fingerprint, now);
        let _ = self.store.record_audit(
            now,
            "plugin_notified_advisor",
            None,
            advice.len(),
            &codes.join(","),
        );
    }
}
