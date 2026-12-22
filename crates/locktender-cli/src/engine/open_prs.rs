//! Open PR drift watcher: auto-updates generated files, alerts on code conflicts.

use locktender_core::{CommitSha, ConflictResolverRule, PrNumber, UnixSecs};
use locktender_forge::Forge;
use locktender_forge::plugins::{OpenPrAutoUpdatedPayload, OpenPrConflictPayload, payload_json};
use locktender_git::{BranchSyncOutcome, ConflictResolveContext, FastForwardOutcome};
use locktender_runner::CiBackend;

use crate::engine::Orchestrator;

impl<F: Forge, C: CiBackend> Orchestrator<F, C> {
    /// Proactive vendor-neutral open-PR/MR drift watcher (`[open_prs]`):
    /// Inspects open non-draft PRs/MRs in `bare.git` when `target_branch` advances, auto-regenerating
    /// & non-force CAS fast-forwarding branches whose conflicts are 100% covered by
    /// `[[queue.conflict_resolvers]]`, or posting deduplicated conflict alerts on source-code conflicts.
    pub(super) async fn reconcile_open_prs_drift(&mut self, now: UnixSecs, target_sha: &CommitSha) {
        let open_prs = match self.forge.list_open_prs_for_conflict_watch().await {
            Ok(list) => list,
            Err(err) => {
                eprintln!("[locktender] list_open_prs_for_conflict_watch error: {err}");
                return;
            }
        };

        let in_flight = self.state.prs_in_flight();
        let work_slot = self.all_slots().into_iter().find(|&s| {
            !self.state.is_slot_busy(s) && !self.settings.resources.remote_slot_ids.contains(&s)
        });
        let trusted_base = self.regenerate_base_trusted(target_sha);
        let active_resolvers: Vec<ConflictResolverRule> =
            if self.settings.open_prs.auto_resolve_generated {
                self.batch_conflict_resolvers()
            } else {
                Vec::new()
            };
        let commit_msg = self
            .settings
            .open_prs
            .commit_message
            .replace("{target_branch}", &self.settings.target_branch);

        const MAX_OPEN_PR_REGENS_PER_TICK: usize = 3;
        const MAX_OPEN_PR_TICK_BUDGET: std::time::Duration = std::time::Duration::from_secs(15);
        let open_pr_started = std::time::Instant::now();
        let mut deferred_for_slot = false;
        let mut regens_this_tick = 0usize;

        for open_pr in open_prs {
            if in_flight.contains(&open_pr.number)
                || self.state.candidates.contains_key(&open_pr.number)
            {
                continue;
            }
            if self.open_pr_sync_attempted.get(&open_pr.number)
                == Some(&(open_pr.head_sha.clone(), target_sha.clone()))
            {
                continue;
            }

            // Security boundary (external fork PRs): NEVER check out untrusted fork code into a host
            // worktree or run `regenerate` commands unless `source_branch` is an owned in-repo branch!
            // Fork PRs (`source_branch == None`) run strictly read-only `git merge-tree` with zero resolvers.
            let can_auto_heal =
                self.settings.open_prs.auto_resolve_generated && open_pr.source_branch.is_some();
            if can_auto_heal
                && (regens_this_tick >= MAX_OPEN_PR_REGENS_PER_TICK
                    || (regens_this_tick > 0
                        && open_pr_started.elapsed() >= MAX_OPEN_PR_TICK_BUDGET))
            {
                // Bound per-tick regenerate count AND wall-clock budget so MultiRepoBroker ticks
                // stay responsive; remaining open PRs resume on the next reconcile tick.
                deferred_for_slot = true;
                continue;
            }
            let resolvers_bg: Vec<ConflictResolverRule> = if can_auto_heal {
                active_resolvers.to_vec()
            } else {
                Vec::new()
            };
            let work_slot_bg = can_auto_heal.then_some(work_slot).flatten();
            let git_bg = self.git.clone();
            let preserve_bg = self.settings.preserve_caches.clone();
            let sandbox_bg = self.settings.regen_sandbox.clone();
            let pr_num = open_pr.number;
            let pr_head_bg = open_pr.head_sha.clone();
            let target_bg = target_sha.clone();
            let commit_msg_bg = commit_msg.clone();
            let pr_is_fork = open_pr.source_branch.is_none();

            let outcome = match tokio::task::spawn_blocking(move || {
                let ctx = ConflictResolveContext {
                    resolvers: &resolvers_bg,
                    work_slot: work_slot_bg,
                    ci_slot: None,
                    preserve_caches: &preserve_bg,
                    sandbox: sandbox_bg.as_ref(),
                    trusted_base,
                };
                git_bg.build_branch_sync_merge_commit(
                    pr_num,
                    &pr_head_bg,
                    &target_bg,
                    &commit_msg_bg,
                    pr_is_fork,
                    &ctx,
                )
            })
            .await
            {
                Ok(Ok(out)) => out,
                Ok(Err(_)) | Err(_) => {
                    if can_auto_heal {
                        regens_this_tick += 1;
                    }
                    self.record_open_pr_sync_attempted(
                        open_pr.number,
                        &open_pr.head_sha,
                        target_sha,
                    );
                    continue;
                }
            };

            if !matches!(outcome, BranchSyncOutcome::DeferredNeedWarmSlot) {
                self.record_open_pr_sync_attempted(open_pr.number, &open_pr.head_sha, target_sha);
            }
            if can_auto_heal
                && !matches!(
                    outcome,
                    BranchSyncOutcome::CleanOrUpToDate | BranchSyncOutcome::DeferredNeedWarmSlot
                )
            {
                regens_this_tick += 1;
            }

            match outcome {
                BranchSyncOutcome::CleanOrUpToDate => {}
                BranchSyncOutcome::DeferredNeedWarmSlot => {
                    deferred_for_slot = true;
                }
                BranchSyncOutcome::AutoHealed {
                    new_branch_tip,
                    healed_files,
                    used_resolvers,
                } => {
                    if can_auto_heal && let Some(ref branch) = open_pr.source_branch {
                        let git_push = self.git.clone();
                        let old_head_bg = open_pr.head_sha.clone();
                        let new_tip_bg = new_branch_tip.clone();
                        let branch_bg = branch.clone();
                        let push_ci_skip = self.settings.open_prs.push_ci_skip
                            && self.settings.supports_push_ci_skip;
                        let push_ok = tokio::task::spawn_blocking(move || {
                            git_push.push_branch_cas_fast_forward(
                                &old_head_bg,
                                &new_tip_bg,
                                &branch_bg,
                                push_ci_skip,
                            )
                        })
                        .await
                        .ok()
                        .and_then(Result::ok);
                        if matches!(push_ok, Some(FastForwardOutcome::Updated)) {
                            let _ = self.store.record_audit(
                                now,
                                "open_pr_auto_synced",
                                None,
                                1,
                                &format!(
                                    "pr=#{} branch={branch} resolvers=[{}] files=[{}]",
                                    open_pr.number,
                                    used_resolvers.join(","),
                                    healed_files.join(",")
                                ),
                            );
                            if self.plugins.has_subscribers("open_pr.auto_updated") {
                                let short_tip = &new_branch_tip.as_str()
                                    [..new_branch_tip.as_str().len().min(8)];
                                let env = self.build_envelope(
                                    now,
                                    "open_pr.auto_updated",
                                    "normal",
                                    format!(
                                        "[locktender:open-pr-synced] #{}: {branch} -> {short_tip}",
                                        open_pr.number
                                    ),
                                    format!(
                                        "Locktender merged `{}` into `{branch}` (#{}) and regenerated: {}",
                                        self.settings.target_branch,
                                        open_pr.number,
                                        healed_files.join(", ")
                                    ),
                                    payload_json(&OpenPrAutoUpdatedPayload {
                                        pr: open_pr.number,
                                        branch,
                                        author: open_pr.author.as_deref(),
                                        old_head_sha: open_pr.head_sha.as_str(),
                                        new_head_sha: new_branch_tip.as_str(),
                                        healed_files: &healed_files,
                                        resolvers: &used_resolvers,
                                    }),
                                );
                                self.plugins.spawn_event(env);
                            }
                        }
                    } else {
                        self.notify_open_pr_code_conflict(now, &open_pr, &healed_files)
                            .await;
                    }
                }
                BranchSyncOutcome::CodeConflict {
                    conflicting_files,
                    regen_failure,
                } => {
                    if let Some(detail) = regen_failure {
                        eprintln!(
                            "[locktender] open PR #{} regenerate failed: {detail}",
                            open_pr.number
                        );
                        let _ = self.store.record_audit(
                            now,
                            "open_pr_regenerate_failed",
                            None,
                            1,
                            &format!("pr=#{} {detail}", open_pr.number),
                        );
                    }
                    self.notify_open_pr_code_conflict(now, &open_pr, &conflicting_files)
                        .await;
                }
            }
        }

        self.last_open_pr_watch_main = Some(target_sha.clone());
        self.open_pr_watch_pending_slot = deferred_for_slot;
    }

    fn record_open_pr_sync_attempted(
        &mut self,
        pr: PrNumber,
        head_sha: &CommitSha,
        target_sha: &CommitSha,
    ) {
        if self.open_pr_sync_attempted.len() >= 1024
            && !self.open_pr_sync_attempted.contains_key(&pr)
        {
            self.open_pr_sync_attempted.clear();
        }
        self.open_pr_sync_attempted
            .insert(pr, (head_sha.clone(), target_sha.clone()));
    }

    async fn notify_open_pr_code_conflict(
        &self,
        now: UnixSecs,
        open_pr: &locktender_forge::OpenPrBranch,
        conflicting_files: &[String],
    ) {
        if !self.settings.open_prs.notify_on_code_conflict {
            return;
        }
        if self
            .store
            .is_open_pr_conflict_notified(open_pr.number, &open_pr.head_sha, conflicting_files)
            .unwrap_or(false)
        {
            return;
        }

        let files_md = conflicting_files
            .iter()
            .map(|f| format!("- `{f}`"))
            .collect::<Vec<_>>()
            .join("\n");
        let branch_label = open_pr
            .source_branch
            .as_deref()
            .unwrap_or(open_pr.title.as_str());
        let author = open_pr
            .author
            .clone()
            .or_else(|| self.git.commit_author_handle(&open_pr.head_sha));
        let comment = format!(
            "<!-- locktender:open-pr-conflict pr={} head={} -->\n\
             ### Locktender: Conflict with `{}` Detected\n\n\
             `{}` advanced and now conflicts with #{} (`{branch_label}`).\n\n\
             **Conflicting files:**\n{files_md}\n\n\
             Merge or rebase latest `{}` before adding a merge-queue label.",
            open_pr.number,
            open_pr.head_sha.as_str(),
            self.settings.target_branch,
            self.settings.target_branch,
            open_pr.number,
            self.settings.target_branch,
        );
        if let Err(err) = self
            .forge
            .notify_open_pr_conflict(open_pr.number, &comment)
            .await
        {
            eprintln!(
                "[locktender] notify_open_pr_conflict(#{}) failed (will retry): {err}",
                open_pr.number
            );
            return;
        }
        // Only record deduplication fingerprint AFTER successful delivery!
        let _ = self.store.record_open_pr_conflict_notified(
            open_pr.number,
            &open_pr.head_sha,
            conflicting_files,
            now,
        );
        let _ = self.store.record_audit(
            now,
            "open_pr_conflict_notified",
            None,
            conflicting_files.len(),
            &format!("pr=#{} branch={branch_label}", open_pr.number),
        );

        if self.plugins.has_subscribers("pr.conflict") {
            let author_tag = author
                .as_deref()
                .map_or_else(String::new, |a| format!(", author: @{a}"));
            let env = self.build_envelope(
                now,
                "pr.conflict",
                "normal",
                format!("[locktender:conflict] {branch_label} (#{})", open_pr.number),
                format!(
                    "Locktender detected an open PR/MR conflict on `{branch_label}` (#{}{author_tag}):\n\nConflicting files:\n{files_md}",
                    open_pr.number
                ),
                payload_json(&OpenPrConflictPayload::new(
                    open_pr.number,
                    branch_label,
                    author.as_deref(),
                    conflicting_files,
                )),
            );
            self.plugins.spawn_event(env);
        }
    }
}
