//! Reacting to `main` advancing under an in-flight batch.

use std::collections::{BTreeSet, VecDeque};

use locktender_core::{BatchId, CandidatePr, CommitSha, Effect, Event, SlotId, step};
use locktender_forge::Forge;
use locktender_git::GitError;
use locktender_runner::CiBackend;

use crate::engine::Orchestrator;
use crate::engine::effects::EffectContext;
use crate::scopes::diff_touches_unscoped_shared_path;

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    /// Compares an in-flight batch with the advanced `main`; an analysis error means a rebuild.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_inspect_main_drift(
        &mut self,
        ctx: EffectContext<'_>,
        slot: SlotId,
        batch_id: BatchId,
        old_base: CommitSha,
        new_main: CommitSha,
        batch_tip: CommitSha,
        candidates: Vec<CandidatePr>,
        elapsed_ratio_pct: u8,
        queue: &mut VecDeque<Effect>,
    ) {
        let EffectContext {
            now,
            host,
            calibrations,
        } = ctx;
        let git_bg = self.git.clone();
        let old_bg = old_base.clone();
        let new_bg = new_main.clone();
        let tip_bg = batch_tip.clone();
        let cands_bg = candidates;
        let global_bg = self.settings.global_trigger_paths.clone();
        let fast_bg = self.settings.fast_track_paths.clone();
        let resolvers_bg = self.batch_conflict_resolvers();
        let drift_res = tokio::task::spawn_blocking(move || {
            git_bg.analyze_main_drift_with_resolvers(
                &old_bg,
                &new_bg,
                &tip_bg,
                &cands_bg,
                &global_bg,
                &fast_bg,
                &resolvers_bg,
                elapsed_ratio_pct,
            )
        })
        .await
        .map_err(|e| anyhow::anyhow!("InspectMainDrift worker panicked: {e}"))
        .and_then(|r| r.map_err(anyhow::Error::from));
        let mut input = match drift_res {
            Ok(inp) => inp,
            Err(err) => {
                eprintln!(
                    "[locktender] InspectMainDrift batch #{batch_id} on slot-{slot} error (falling back to conservative rebuild): {err:#}"
                );
                locktender_core::MainDriftInput {
                    has_git_conflict: false,
                    conflicting_prs: Vec::new(),
                    touched_global_trigger: true,
                    paths_overlap: true,
                    main_only_touched_fast_paths: false,
                    elapsed_ratio_pct,
                }
            }
        };
        // Symmetric shared-code semantic guard (`RFC 0007` Section 3.2):
        // If `[scopes.*]` is active and either `new_main` or the in-flight batch modified
        // an unscoped/shared path (e.g. `shared/proto.rs`), require clean re-verification
        // even when files have zero textual Git conflict.
        if !self.settings.scopes.is_empty() && !input.has_git_conflict {
            let main_diff = self.git.changed_files(&old_base, &new_main);
            let batch_diff = self.git.changed_files(&old_base, &batch_tip);
            if self.may_touch_shared_path(main_diff) || self.may_touch_shared_path(batch_diff) {
                input.touched_global_trigger = true;
            }
        }
        let plan = self.compute_admission(host, calibrations);
        let follow = step(
            &mut self.state,
            Event::MainDriftInspected {
                now,
                slot,
                batch_id,
                new_main,
                input,
            },
            &plan.queue_config,
        );
        queue.extend(follow);
    }

    /// Whether a drift diff reaches code outside every scope. A diff that could not be computed
    /// may, so it forces re-verification.
    fn may_touch_shared_path(&self, diff: Result<BTreeSet<String>, GitError>) -> bool {
        diff.map_or(true, |files| {
            diff_touches_unscoped_shared_path(
                &files,
                &self.settings.global_trigger_paths,
                &self.settings.fast_track_paths,
                &self.settings.scopes,
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use locktender_git::GitError;
    use tempfile::TempDir;

    use crate::broker::build_repo_instance;
    use crate::test_support::two_repo_setup;

    #[test]
    fn drift_diff_that_cannot_be_computed_forces_reverification() {
        let tmp = TempDir::new().unwrap();
        let (cfgs, _, _) = two_repo_setup(tmp.path());
        let inst = build_repo_instance(&cfgs[0], "https://api.github.com").unwrap();
        assert!(inst.orch.may_touch_shared_path(Err(GitError::EmptyOutput {
            cmd: "git diff".into()
        })));
    }
}
