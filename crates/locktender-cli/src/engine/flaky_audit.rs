//! Attributing failed and retried runs to flakes, main flakes or the batch itself.

use locktender_core::{SlotId, SlotWarmth, UnixSecs};
use locktender_forge::Forge;
use locktender_runner::CiBackend;

use crate::engine::{Orchestrator, PendingFailedAttempt};
use crate::flaky::{
    extract_audit_with_registry, extract_test_log_excerpt, is_quarantinable_test_id,
    pr_touches_failing_test,
};
use crate::run_log::read_run_log;
use crate::store::FlakeBatchContext;

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn audit_flaky_outcome(
        &mut self,
        now: UnixSecs,
        slot: SlotId,
        batch: &locktender_core::BatchRun,
        passed: bool,
        log_tail: &str,
        attempt_log_path: Option<String>,
        attempt_junit_path: Option<&str>,
        warmth: SlotWarmth,
        host_load1: f64,
    ) -> (bool, bool) {
        let full_log = attempt_log_path
            .as_deref()
            .and_then(|p| read_run_log(std::path::Path::new(p)).ok());
        let junit_xml = attempt_junit_path.and_then(|p| std::fs::read_to_string(p).ok());
        let log_source = full_log.as_deref().unwrap_or(log_tail);
        let audit =
            extract_audit_with_registry(junit_xml.as_deref(), log_source, &self.language_registry);
        let real_failures: Vec<String> = audit
            .failed_tests
            .iter()
            .filter(|id| is_quarantinable_test_id(id))
            .cloned()
            .collect();
        let has_real_test_failure = !real_failures.is_empty();
        let key = (batch.id, batch.tip_sha.clone());

        if !passed {
            let branches = self.resolve_pr_labels(&batch.prs);
            let batch_changed = self
                .git
                .changed_files(&batch.base_sha, &batch.tip_sha)
                .unwrap_or_default();
            let untouched_failures: Vec<(String, Option<String>)> = real_failures
                .iter()
                .filter(|tid| !pr_touches_failing_test(tid, &batch_changed))
                .map(|tid| (tid.clone(), extract_test_log_excerpt(log_source, tid)))
                .collect();

            let fail_ctx = FlakeBatchContext {
                batch_id: batch.id,
                slot_id: slot,
                profile: batch.profile,
                commit_sha: batch.tip_sha.0.clone(),
                branches,
                warmth,
                host_load1,
                log_path: attempt_log_path.clone(),
            };
            let mut main_flake_only = false;
            if let Ok((active_main_flakes, alertable)) =
                self.store.record_untouched_failures_and_detect_main_flakes(
                    now,
                    &self.settings.flaky,
                    &fail_ctx,
                    &untouched_failures,
                )
            {
                for mf in alertable {
                    self.emit_plugin_main_flake(now, &mf).await;
                }
                main_flake_only = self.settings.flaky.main_flake_enabled
                    && has_real_test_failure
                    && audit
                        .failed_tests
                        .iter()
                        .all(|id| is_quarantinable_test_id(id))
                    && untouched_failures.len() == real_failures.len()
                    && real_failures
                        .iter()
                        .all(|tid| active_main_flakes.contains(tid));
            }

            if batch.retries_used == 0 {
                self.pending_failed_attempts.insert(
                    key,
                    PendingFailedAttempt {
                        failed_tests: audit.failed_tests,
                        failed_stage: audit.failed_stage,
                        log_path: attempt_log_path,
                        host_load1,
                        warmth,
                    },
                );
            } else {
                // Failed retry on the exact same commit_sha -> deterministic bug (or main-flake), not a 1-off retry pass.
                self.pending_failed_attempts.remove(&key);
            }
            return (has_real_test_failure, main_flake_only);
        }

        let branches = self.resolve_pr_labels(&batch.prs);
        if batch.retries_used > 0
            && let Some(prev) = self.pending_failed_attempts.remove(&key)
            && !prev.failed_tests.is_empty()
        {
            let ctx = FlakeBatchContext {
                batch_id: batch.id,
                slot_id: slot,
                profile: batch.profile,
                commit_sha: batch.tip_sha.0.clone(),
                branches: branches.clone(),
                warmth: prev.warmth,
                host_load1: prev.host_load1,
                log_path: prev.log_path,
            };
            if let Ok(newly_quarantined) = self.store.record_proven_flakes(
                now,
                &self.settings.flaky,
                &ctx,
                &prev.failed_tests,
                prev.failed_stage.as_deref(),
            ) {
                for rec in newly_quarantined {
                    self.emit_plugin_quarantine(now, &rec, &branches).await;
                }
            }
        }

        if !audit.quarantine_hits.is_empty() {
            self.last_quarantine_hits_by_batch
                .insert(batch.id, audit.quarantine_hits.clone());
        }
        let pass_ctx = FlakeBatchContext {
            batch_id: batch.id,
            slot_id: slot,
            profile: batch.profile,
            commit_sha: batch.tip_sha.0.clone(),
            branches,
            warmth,
            host_load1,
            log_path: attempt_log_path,
        };
        let _ = self.store.record_quarantine_hits_and_clean_pass(
            now,
            &self.settings.flaky,
            &pass_ctx,
            &audit.quarantine_hits,
        );
        (has_real_test_failure, false)
    }
}
