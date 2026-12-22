//! Plugin event envelopes and the PR labels they show.

use std::collections::BTreeMap;

use locktender_core::{BatchId, CommitSha, PrNumber, RejectionReason, UnixSecs};
use locktender_forge::Forge;
use locktender_forge::plugins::{
    BatchLandedPayload, FlakyQuarantinedPayload, MainFlakePayload, MainFlakeResolvedPayload,
    PluginEventEnvelope, PrRejectedPayload, payload_json,
};
use locktender_runner::CiBackend;

use crate::engine::Orchestrator;
use crate::flaky::{FlakyTestRecord, MainFlakeRecord};

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    pub(super) fn build_envelope(
        &self,
        now: UnixSecs,
        event: &str,
        priority: &str,
        subject: String,
        markdown_body: String,
        payload: serde_json::Value,
    ) -> PluginEventEnvelope {
        PluginEventEnvelope {
            schema_version: 1,
            event: event.to_owned(),
            timestamp: now,
            repo: self.settings.repo_slug.clone(),
            target_branch: self.settings.target_branch.clone(),
            priority: priority.to_owned(),
            subject,
            markdown_body,
            payload,
        }
    }

    pub(super) fn resolve_pr_labels(&self, prs: &[PrNumber]) -> Vec<String> {
        let ticket_map: BTreeMap<PrNumber, String> = self
            .store
            .list_branch_tickets(None, 200)
            .unwrap_or_default()
            .into_iter()
            .map(|t| (t.id, t.branch))
            .collect();

        prs.iter()
            .map(|id| {
                self.state
                    .candidates
                    .get(id)
                    .map(|c| c.title.clone())
                    .or_else(|| ticket_map.get(id).cloned())
                    .unwrap_or_else(|| format!("#{id}"))
            })
            .collect()
    }

    pub(super) async fn emit_plugin_main_flake(&self, now: UnixSecs, rec: &MainFlakeRecord) {
        if !self
            .plugins
            .has_any_subscribers(&["flaky.main_flake", "flaky.quarantined"])
        {
            return;
        }
        let batch_tags: Vec<String> = rec.batch_ids.iter().map(|b| format!("#{b}")).collect();
        let quarantine_line = if rec.status == "quarantined" {
            format!(
                "- temporary_quarantine: **ACTIVE** (`main_flake_auto_quarantine = true`, TTL {}h or until a branch touching this test lands; injected into `LOCKTENDER_QUARANTINED_TESTS`)",
                self.settings.flaky.main_flake_quarantine_ttl_hours
            )
        } else {
            format!(
                "- queue_protection: **HOLD WITHOUT BISECT/REJECT** (`main_flake_auto_quarantine = false`; branches failing solely on this test stay queued instead of being bisected or rejected; cooldown={}s)",
                self.settings.flaky.main_flake_retry_cooldown_secs
            )
        };
        let excerpt_block = rec
            .last_log_excerpt
            .as_deref()
            .map(|ex| format!("\nLast log excerpt:\n```text\n{ex}\n```"))
            .unwrap_or_default();
        let subject = format!(
            "[locktender:main-flake] {} failed in {} unrelated batches ({})",
            rec.test_id,
            rec.distinct_batches,
            batch_tags.join(", ")
        );
        let body = format!(
            "Locktender detected a `main` branch defect/flake failing across {} pairwise-disjoint unrelated batches:\n\
             - test: `{}`\n\
             - batches: {} (branches: {})\n\
             - last_log: {}\n\
             {quarantine_line}{excerpt_block}\n\n\
             Action for coordinator: dispatch a high-priority `fix/*` branch on `{}` (or clear manually via `locktender flaky resolve --test '{}'`).",
            rec.distinct_batches,
            rec.test_id,
            batch_tags.join(", "),
            rec.branches.join(", "),
            rec.last_log_path.as_deref().unwrap_or("<log_tail>"),
            self.settings.target_branch,
            rec.test_id,
        );
        let env = self.build_envelope(
            now,
            "flaky.main_flake",
            "high",
            subject,
            body,
            payload_json(&MainFlakePayload {
                test_id: &rec.test_id,
                status: &rec.status,
                distinct_batches: rec.distinct_batches,
                batch_ids: &rec.batch_ids,
                branches: &rec.branches,
                quarantined_until: rec.quarantined_until,
                last_log_excerpt: rec.last_log_excerpt.as_deref(),
                last_log_path: rec.last_log_path.as_deref(),
            }),
        );
        self.plugins
            .spawn_event_with_aliases(env, &["flaky.quarantined"]);
        let _ = self
            .store
            .mark_main_flake_notified(&rec.test_id, rec.distinct_batches);
        let _ = self.store.record_audit(
            now,
            "plugin_notified_main_flake",
            None,
            rec.distinct_batches,
            &rec.test_id,
        );
    }

    pub(super) async fn emit_plugin_main_flake_resolved(
        &self,
        now: UnixSecs,
        rec: &MainFlakeRecord,
        was_quarantined: bool,
        reason: &str,
    ) {
        if !self.plugins.has_any_subscribers(&[
            "flaky.main_flake_resolved",
            "flaky.main_flake",
            "flaky.quarantined",
        ]) {
            return;
        }
        let q_tag = if was_quarantined {
            " (temporary quarantine ended)"
        } else {
            ""
        };
        let subject = format!(
            "[locktender:main-flake-resolved] {}{q_tag}: {reason}",
            rec.test_id
        );
        let body = format!(
            "Locktender main-flake state updated for `{}`:\n\
             - previous_unrelated_batches: {}\n\
             - quarantine_ended: {}\n\
             - reason: {}",
            rec.test_id, rec.distinct_batches, was_quarantined, reason
        );
        let env = self.build_envelope(
            now,
            "flaky.main_flake_resolved",
            "normal",
            subject,
            body,
            payload_json(&MainFlakeResolvedPayload {
                test_id: &rec.test_id,
                distinct_batches: rec.distinct_batches,
                quarantine_ended: was_quarantined,
                reason,
            }),
        );
        self.plugins
            .spawn_event_with_aliases(env, &["flaky.main_flake", "flaky.quarantined"]);
        let _ = self.store.record_audit(
            now,
            "plugin_notified_main_flake_resolved",
            None,
            1,
            &rec.test_id,
        );
    }

    pub(super) async fn emit_plugin_quarantine(
        &self,
        now: UnixSecs,
        rec: &FlakyTestRecord,
        branches: &[String],
    ) {
        if !self.plugins.has_subscribers("flaky.quarantined") {
            return;
        }
        let subject = format!(
            "[locktender:quarantine] Flaky test quarantined: {}",
            rec.test_id
        );
        let body = format!(
            "Locktender auto-quarantined a recurring flaky test (`RFC 0005`):\n\
             - test: `{}`\n\
             - total_flakes: {} (reason: {})\n\
             - last_load1: {:.1} ({})\n\
             - batch_branches: {}\n\
             - try0_log: {}\n\
             - quarantine_ttl: {}h (defanged on unrelated branches; strict on branches modifying this test)\n\n\
             Action for coordinator: schedule a `fix/*` task to eliminate the race/timing flake, then run `locktender flaky resolve --test '{}'` once landed.",
            rec.test_id,
            rec.total_flakes,
            rec.reason.as_deref().unwrap_or("threshold_reached"),
            rec.last_load1,
            rec.last_warmth.as_str(),
            branches.join(", "),
            rec.last_log_path.as_deref().unwrap_or("<log_tail>"),
            self.settings.flaky.quarantine_ttl_hours,
            rec.test_id,
        );
        let env = self.build_envelope(
            now,
            "flaky.quarantined",
            "high",
            subject,
            body,
            payload_json(&FlakyQuarantinedPayload {
                test_id: &rec.test_id,
                total_flakes: rec.total_flakes,
                reason: rec.reason.as_deref(),
                last_load1: rec.last_load1,
                warmth: rec.last_warmth.as_str(),
                branches,
                log_path: rec.last_log_path.as_deref(),
                quarantine_ttl_hours: self.settings.flaky.quarantine_ttl_hours,
            }),
        );
        self.plugins.spawn_event(env);
        let _ = self.store.mark_flaky_plugin_notified(&rec.test_id, now);
        let _ = self
            .store
            .record_audit(now, "plugin_notified_quarantine", None, 1, &rec.test_id);
    }

    pub(super) async fn emit_plugin_rejection(
        &self,
        now: UnixSecs,
        pr: PrNumber,
        branch: &str,
        author: Option<&str>,
        reason: &RejectionReason,
    ) {
        let payload = PrRejectedPayload::new(pr, branch, author, reason);
        let primary_event = payload.event();
        let kind_label = payload.kind;
        if !self
            .plugins
            .has_any_subscribers(&[primary_event, "pr.rejected"])
        {
            return;
        }
        let detail = match reason {
            RejectionReason::MergeConflict { conflicting_files } => {
                format!("Conflicting files:\n- {}", conflicting_files.join("\n- "))
            }
            RejectionReason::CiFailed { log_tail } => {
                format!("Log tail:\n```text\n{}\n```", log_tail.trim())
            }
        };
        let author_tag = author.map_or_else(String::new, |a| format!(", author: @{a}"));
        let subject = format!("[locktender:rejected] {branch} ({kind_label})");
        let body = format!(
            "Locktender ejected `{branch}` (ticket #{pr}{author_tag}, reason: `{kind_label}`):\n\n{detail}"
        );
        let env = self.build_envelope(
            now,
            primary_event,
            "normal",
            subject,
            body,
            payload_json(&payload),
        );
        self.plugins.spawn_event_with_aliases(env, &["pr.rejected"]);
        let _ = self
            .store
            .record_audit(now, "plugin_notified_rejection", None, 1, branch);
    }

    pub(super) async fn emit_plugin_landed(
        &self,
        now: UnixSecs,
        batch_id: BatchId,
        new_tip: &CommitSha,
        prs: &[PrNumber],
        branches: &[String],
        quarantine_hits: &[String],
    ) {
        if !self.plugins.has_subscribers("batch.landed") {
            return;
        }
        let short_sha = &new_tip.as_str()[..new_tip.as_str().len().min(8)];
        let subject = format!(
            "[locktender:landed] batch #{batch_id} -> {} {short_sha} ({} branch(es))",
            self.settings.target_branch,
            branches.len()
        );
        let q_note = if quarantine_hits.is_empty() {
            String::new()
        } else {
            format!(
                "\nQuarantine defang hits (saved 20m retry): {}",
                quarantine_hits.join(", ")
            )
        };
        let body = format!(
            "Locktender landed batch #{batch_id} onto `{}` (`{}`):\n- {}{q_note}",
            self.settings.target_branch,
            new_tip.as_str(),
            branches.join("\n- ")
        );
        let env = self.build_envelope(
            now,
            "batch.landed",
            "normal",
            subject,
            body,
            payload_json(&BatchLandedPayload {
                batch_id,
                new_main_sha: new_tip.as_str(),
                prs,
                branches,
                quarantine_hits,
            }),
        );
        self.plugins.spawn_event(env);
        let _ = self.store.record_audit(
            now,
            "plugin_notified_landed",
            Some(batch_id),
            branches.len(),
            short_sha,
        );
    }
}
