//! Pushes refused by the remote: classification, backoff and attribution to a culprit PR.

use serde::{Deserialize, Serialize};

use crate::batch::{cancel_speculative_children, reject_pr};
use crate::event::Effect;
use crate::lanes::{exp_backoff_secs, scope_backoff_key};
use crate::setup_failure::{PARK_BASE_SECS, hold_pr};
use crate::state::{ParkedPr, QueueState, RejectionReason};
use crate::types::{BatchId, CandidatePr, CommitSha, PrNumber, UnixSecs};

/// Park cap for a PR whose content-looking remote refusal could not be attributed (no evidence).
const REMOTE_UNATTRIBUTED_PARK_MAX_SECS: u64 = 10 * 60;
/// Per-scope backoff after consecutive `RemoteRejectKind::Policy` refusals.
const REMOTE_POLICY_BACKOFF_SECS: [u64; 3] = [60, 180, 600];
/// Scope backoff after a solo content-attributable refusal before the solo re-verify.
const REMOTE_CONTENT_BACKOFF_SECS: u64 = 60;
/// Solo content-attributable refusals (same `head_sha`) before the PR is rejected.
pub(super) const REMOTE_CONTENT_REJECT_THRESHOLD: u32 = 2;
/// Content-attributable refusal counts older than this are ignored.
const REMOTE_REJECT_COUNT_TTL_SECS: u64 = 24 * 60 * 60;

/// Attribution class of a `! [remote rejected]` push refusal (see [`classify_remote_rejection`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteRejectKind {
    /// The refusal names something inside the pushed commits (secret scanning / push protection,
    /// oversized files), so bisecting the batch isolates the PR that carries it.
    ContentAttributable,
    /// Repository-wide policy or infrastructure refusal (protected-branch hook, required status
    /// checks, ref lock contention, permissions, unknown text). Never attributed to any PR.
    Policy,
}

/// Classifies the remote's `! [remote rejected]` stderr. Only explicit per-content signals are
/// [`RemoteRejectKind::ContentAttributable`]; everything else (including unknown text) is
/// [`RemoteRejectKind::Policy`] so a repo-wide refusal can never reject innocent PRs.
///
/// Only server-authored text is inspected: `remote:` lines and the parenthesised reason of
/// `! [remote rejected] <src> -> <dst> (<reason>)` lines. Repository URLs (`To <url>`, `https://…`
/// tokens) and ref names (`refs/…`, the `<src> -> <dst>` part) are ignored, so a repository called
/// `secrets-service` or a branch called `fix-secret-rotation` never looks like content.
pub fn classify_remote_rejection(detail: &str) -> RemoteRejectKind {
    // Push protection / secret scanning (`GH009`, "Push cannot contain secrets", "Secrets
    // detected"), large-file refusals (`GH001`, "exceeds ... file size limit", "larger than the
    // allowed size").
    const CONTENT_PHRASES: &[&str] = &[
        "push protection",
        "push cannot contain secrets",
        "secret scanning",
        "secrets detected",
        "large files detected",
        "larger than the allowed size",
    ];
    const CONTENT_CODES: &[&str] = &["gh001", "gh009"];
    // `GH013` is a generic ruleset violation code: it names content only when no ref-level rule
    // (protected ref, PR-only, reviews, code owners, status checks, signatures, ...) is listed.
    const REF_POLICY_PHRASES: &[&str] = &[
        "protected ref",
        "protected branch",
        "pull request",
        "status check",
        "approving review",
        "review is required",
        "review required",
        "code owner",
        "codeowner",
        "verified signature",
        "signed",
        "merge commit",
        "merge queue",
        "required workflow",
        "linear history",
        "deployment",
        "being restricted",
        "hook declined",
        "lock ref",
        "failed to update ref",
        "permission",
        "denied",
        "not allowed",
    ];
    let mut text = String::with_capacity(detail.len());
    let mut codes: Vec<String> = Vec::new();
    for line in detail.lines() {
        let line = line.trim();
        let server_text = if line
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("remote:"))
        {
            &line[7..]
        } else if line.starts_with('!') {
            // `! [remote rejected] <src> -> <dst> (<reason>)`: ref names never contain spaces.
            match line
                .split_once("-> ")
                .and_then(|(_, dst)| dst.split_once(" ("))
            {
                Some((_, reason)) => reason,
                None => continue,
            }
        } else {
            continue;
        };
        for word in server_text.split_whitespace() {
            let bare = word.trim_matches(|c: char| !c.is_ascii_alphanumeric());
            if word.contains("://") || bare.starts_with("refs/") {
                continue;
            }
            if bare.len() == 5 && bare.get(..2).is_some_and(|p| p.eq_ignore_ascii_case("gh")) {
                codes.push(bare.to_ascii_lowercase());
            }
            text.extend(word.chars().map(|c| c.to_ascii_lowercase()));
            text.push(' ');
        }
    }
    let has = |phrase: &str| text.contains(phrase);
    let has_code = |code: &str| codes.iter().any(|c| c == code);
    let ruleset = has_code("gh013");
    if ruleset && REF_POLICY_PHRASES.iter().any(|p| has(p)) {
        return RemoteRejectKind::Policy;
    }
    if CONTENT_PHRASES.iter().any(|p| has(p))
        || CONTENT_CODES.iter().any(|c| has_code(c))
        || (has("exceeds") && has("file size limit"))
        || ruleset
    {
        return RemoteRejectKind::ContentAttributable;
    }
    RemoteRejectKind::Policy
}

pub(super) fn on_batch_land_rejected_by_remote(
    state: &mut QueueState,
    now: UnixSecs,
    batch_id: BatchId,
    detail: String,
    effects: &mut Vec<Effect>,
) {
    // A refusal for a batch that is no longer landing (watchdog-reaped, all PRs closed, or a
    // duplicate) carries no lane or PR to attribute it to: ignore it entirely.
    let Some(prs) = state.landing_batches.remove(&batch_id) else {
        return;
    };
    let saved_shas = state
        .landing_batch_shas
        .remove(&batch_id)
        .unwrap_or_default();
    state.landing_started_at.remove(&batch_id);
    state.policy_held_lands.remove(&batch_id);
    cancel_speculative_children(state, batch_id, effects);

    // The lane comes from the batch's still-open PRs; with all of them closed nothing will
    // retry this push, so there is nothing to back off.
    let open_prs: Vec<&CandidatePr> = prs
        .iter()
        .filter_map(|pr| state.candidates.get(pr))
        .collect();
    let Some(first) = open_prs.first() else {
        return;
    };
    let is_fast = open_prs.iter().all(|c| c.priority.uses_fast_profile());
    let sk = scope_backoff_key(first.scope.as_deref(), is_fast);
    // Only PRs still open at the pushed SHA are content evidence; a PR that pushed a new
    // head meanwhile simply re-queues with untested content.
    let active_prs: Vec<PrNumber> = open_prs
        .iter()
        .filter(|c| {
            saved_shas
                .get(&c.number)
                .is_none_or(|pushed| *pushed == c.head_sha)
        })
        .map(|c| c.number)
        .collect();

    if classify_remote_rejection(&detail) == RemoteRejectKind::Policy {
        // Repo-wide policy / infra refusal (hook declined, protected branch, ref lock, ...):
        // nothing attributes it to any PR -> never bisect, never count, never reject. Back off
        // only this scope (60s -> 180s -> 600s) until `main` advances or a push succeeds.
        let strikes = state
            .scope_land_backoff_strikes
            .entry(sk.clone())
            .or_insert(0);
        *strikes = strikes.saturating_add(1);
        let idx = (*strikes as usize - 1).min(REMOTE_POLICY_BACKOFF_SECS.len() - 1);
        state
            .scope_land_backoff_until
            .insert(sk, now.saturating_add(REMOTE_POLICY_BACKOFF_SECS[idx]));
        return;
    }
    if active_prs.is_empty() {
        return;
    }
    // Content-looking refusal: remember who was in it, so any later successful push proves
    // the remote accepts pushes without them (see `remote_accept_evidence`).
    for pr in &active_prs {
        state.remote_accept_evidence.entry(*pr).or_insert(false);
    }
    if active_prs.len() > 1 {
        // Content-attributable refusal (e.g. secret push protection on one PR): bisect so the
        // culprit is isolated while innocent siblings land. The halves are ordinary bisect
        // shards, so they honor any active scope backoff in `schedule_slots`.
        let mid = active_prs.len() / 2;
        let left = active_prs[..mid].to_vec();
        let right = active_prs[mid..].to_vec();
        state.bisect_queue.push_front(right);
        state.bisect_queue.push_front(left);
    } else {
        let pr = active_prs[0];
        let sha = saved_shas
            .get(&pr)
            .cloned()
            .or_else(|| state.candidates.get(&pr).map(|c| c.head_sha.clone()))
            .unwrap_or_else(|| CommitSha(String::new()));
        let fresh = state
            .remote_reject_at
            .get(&pr)
            .is_some_and(|&at| now.saturating_sub(at) <= REMOTE_REJECT_COUNT_TTL_SECS);
        let count = match state.remote_reject_counts.get(&pr) {
            Some((prev_sha, n)) if fresh && *prev_sha == sha => n.saturating_add(1),
            _ => 1,
        };
        let accepted_without_pr = state.remote_accept_evidence.get(&pr) == Some(&true);
        if count >= REMOTE_CONTENT_REJECT_THRESHOLD && accepted_without_pr {
            // Repeated content refusal on the same solo PR SHA while another push landed
            // since its previous refusal -> attribute & reject PR!
            state.remote_reject_counts.remove(&pr);
            state.remote_reject_at.remove(&pr);
            state.remote_accept_evidence.remove(&pr);
            reject_pr(
                state,
                pr,
                now,
                RejectionReason::CiFailed {
                    log_tail: format!("remote rejected pushed content: {detail}"),
                },
                effects,
            );
        } else if count >= REMOTE_CONTENT_REJECT_THRESHOLD {
            // Nothing has landed since this PR's previous refusal, so a repo-wide hook whose
            // message merely looks content-specific cannot be ruled out: never reject on that.
            // Keep the count and hold only this PR (60s doubling per refusal, capped at 10min;
            // even a `P0` waits) so the rest of its lane keeps landing and can produce that
            // evidence; the first push that lands releases it, and its next refusal rejects it.
            state.remote_reject_counts.insert(pr, (sha.clone(), count));
            state.remote_reject_at.insert(pr, now);
            state.remote_accept_evidence.insert(pr, false);
            let holds = count - (REMOTE_CONTENT_REJECT_THRESHOLD - 1);
            let wait = exp_backoff_secs(PARK_BASE_SECS, holds, REMOTE_UNATTRIBUTED_PARK_MAX_SECS);
            hold_pr(
                state,
                pr,
                ParkedPr {
                    head_sha: sha,
                    until: now.saturating_add(wait),
                    parks: holds,
                    solo_shard: true,
                },
            );
            effects.push(Effect::Audit {
                kind: "remote_content_rejection_unattributed".into(),
                prs: vec![pr],
                detail: format!(
                    "PR #{pr} refused {count}x by the remote with a content-looking message, but no other push has landed since its previous refusal; not rejecting, holding it {wait}s: {detail}"
                ),
            });
        } else {
            // First solo refusal: keep the PR isolated as a solo shard (so it is never
            // re-batched with innocent PRs) and back off this scope before re-verifying once.
            state.remote_reject_counts.insert(pr, (sha, count));
            state.remote_reject_at.insert(pr, now);
            // Evidence must be fresh: only a push landing after THIS refusal counts.
            state.remote_accept_evidence.insert(pr, false);
            state.bisect_queue.push_front(vec![pr]);
            state
                .scope_land_backoff_until
                .insert(sk, now.saturating_add(REMOTE_CONTENT_BACKOFF_SECS));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{REMOTE_REJECT_COUNT_TTL_SECS, RemoteRejectKind, classify_remote_rejection};
    use crate::event::Event;
    use crate::reducer::step;
    use crate::state::QueueState;
    use crate::test_support::{Harness, mk_pr, single_slot_cfg, sync_ev};
    use crate::types::{CandidatePr, PrNumber, Priority};

    #[test]
    fn classify_remote_rejection_only_attributes_explicit_content_signals() {
        for content in [
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - GITHUB PUSH PROTECTION\nremote: Push cannot contain secrets",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.",
            "remote: error: GH001: Large files detected. You may want to try Git Large File Storage",
            "remote: error: File big.bin is 120.00 MB; this exceeds GitHub's file size limit of 100.00 MB",
            "remote: GitLab: File \"dump.sql\" is larger than the allowed size of 10 MiB\n ! [remote rejected] main -> main (pre-receive hook declined)",
            "remote: GitLab: PUSH BLOCKED: Secrets detected in code changes\n ! [remote rejected] main -> main (pre-receive hook declined)",
            // Realistic push protection output, pushed to a repo/branch whose names say "secret".
            "To https://github.com/org/secrets-service.git\nremote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: Review all repository rules at https://github.com/org/secrets-service/rules?ref=refs%2Fheads%2Fmain\nremote: \nremote: - GITHUB PUSH PROTECTION\nremote:   —————————————————————————————————————————\nremote:     Resolve the following violations before pushing again\nremote: \nremote:     - Push cannot contain secrets\nremote: \nremote:      (?) Learn how to resolve a blocked push\nremote:      https://docs.github.com/code-security/secret-scanning/pushing-a-branch-blocked-by-push-protection\nremote: \nremote:      —— GitHub Personal Access Token ——————————————————————\nremote:        locations:\nremote:          - commit: 8728dbe67\nremote:            path: config/token.txt:4\n ! [remote rejected] fix-secret-rotation -> main (push declined due to repository rule violations)\nerror: failed to push some refs to 'https://github.com/org/secrets-service.git'",
            "remote: error: GH009: Secrets detected! This push failed.\n ! [remote rejected] main -> main (pre-receive hook declined)",
            // `locktender sim --infra-faults` repo-wide hook (crates/locktender-cli/src/sim.rs), as git reports it.
            "remote: secret scanning service unavailable: push protection blocked this push\nTo /tmp/pf-sim/origin.git\n ! [remote rejected] main -> main (pre-receive hook declined)\nerror: failed to push some refs to '/tmp/pf-sim/origin.git'",
            "remote: error: GH001: Large files detected. You may want to try Git Large File Storage - https://git-lfs.github.com.\n ! [remote rejected] main -> main (pre-receive hook declined)",
        ] {
            assert_eq!(
                classify_remote_rejection(content),
                RemoteRejectKind::ContentAttributable,
                "{content}"
            );
        }
        for policy in [
            " ! [remote rejected] main -> main (protected branch hook declined)",
            " ! [remote rejected] main -> main (pre-receive hook declined)",
            "remote: error: GH006: Protected branch update failed for refs/heads/main.\nremote: error: Required status check \"ci\" is expected.",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - Cannot update this protected ref.\nremote: - Changes must be made through a pull request.",
            " ! [remote rejected] main -> main (cannot lock ref 'refs/heads/main': is at abc but expected def)",
            " ! [remote rejected] main -> main (failed to update ref)",
            "remote: Permission to org/repo.git denied to bot.",
            "",
            "something nobody has seen before",
            // Repo URL / branch / ref names mentioning secrets are never content signals.
            "To https://github.com/org/secrets-service.git\n ! [remote rejected] main -> main (protected branch hook declined)\nerror: failed to push some refs to 'https://github.com/org/secrets-service.git'",
            "To git@example.com:org/secrets-service.git\n ! [remote rejected] fix-secret-rotation -> main (pre-receive hook declined)",
            "remote: error: GH006: Protected branch update failed for refs/heads/fix-secret-rotation.\n ! [remote rejected] fix-secret-rotation -> fix-secret-rotation (protected branch hook declined)",
            "remote: Permission to org/secrets-service.git denied to bot.\nfatal: unable to access 'https://example.com/org/secrets-service.git/': The requested URL returned error: 403",
            " ! [remote rejected] refs/heads/push-protection-docs -> main (failed to update ref)",
            "error: failed to push some refs to 'https://github.com/org/large-files-detected.git'",
            // GH013 listing ref-level ruleset rules (reviews, code owners, status checks, PR-only).
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: Review all repository rules at https://github.com/org/repo/rules?ref=refs%2Fheads%2Fmain\nremote: - Changes must be made through a pull request.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - At least 1 approving review is required by reviewers with write access.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - Waiting on code owner review from @org/platform.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - 2 of 2 required status checks are expected.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - Commits must have verified signatures.\n ! [remote rejected] main -> main (push declined due to repository rule violations)",
        ] {
            assert_eq!(
                classify_remote_rejection(policy),
                RemoteRejectKind::Policy,
                "{policy}"
            );
        }
    }

    #[test]
    fn content_remote_rejection_bisects_and_rejects_only_the_culprit() {
        let prs: Vec<CandidatePr> = (90..=93).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(4), prs);
        let gh013 = |prs: &[PrNumber]| {
            prs.contains(&92).then(|| {
            "remote: error: GH013: Repository rule violations found for refs/heads/main.\nremote: - GITHUB PUSH PROTECTION\nremote:   Push cannot contain secrets\n ! [remote rejected] main -> main (push declined due to repository rule violations)".to_owned()
        })
        };
        while !h.state.remote_reject_counts.contains_key(&92) {
            assert!(h.now < 10_000, "culprit #92 never isolated");
            h.tick(30, &|_| None, &gh013);
        }
        // Another lane landing between the culprit's solo refusals must not reset its evidence
        // (otherwise innocent bisect halves landing would keep the culprit spinning forever).
        let _ = step(
            &mut h.state,
            Event::BatchLanded {
                now: h.now,
                batch_id: 10_000,
                new_main_sha: "m-other-lane".into(),
                merged_prs: vec![],
            },
            &h.cfg,
        );
        h.main = "m-other-lane".into();
        for _ in 0..60 {
            if h.open.is_empty() {
                break;
            }
            h.tick(30, &|_| None, &gh013);
        }
        assert_eq!(h.rejected(), vec![92]);
        assert_eq!(h.landed, BTreeSet::from([90, 91, 93]));
        assert!(h.state.bisect_queue.is_empty());
        let solo_refusals = h.refusals.iter().filter(|(prs, _)| prs == &[92]).count();
        assert_eq!(
            solo_refusals, 2,
            "culprit must be rejected on its 2nd solo refusal"
        );
    }

    #[test]
    fn policy_remote_rejection_on_multi_pr_batch_never_bisects_or_rejects() {
        let prs: Vec<CandidatePr> = (80..=83).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(4), prs);
        let accept_assembly = |_: &[PrNumber]| None;
        let hook_declined = |_: &[PrNumber]| {
            Some("To origin\n ! [remote rejected] main -> main (pre-receive hook declined)\nerror: failed to push some refs to 'origin'".to_owned())
        };
        for _ in 0..120 {
            h.tick(60, &accept_assembly, &hook_declined);
        }
        assert!(
            h.refusals.len() >= 6,
            "expected repeated refusals, got {}",
            h.refusals.len()
        );
        assert!(
            h.rejected().is_empty(),
            "Policy refusals must never reject: {:?}",
            h.rejected()
        );
        assert!(
            h.refusals.iter().all(|(prs, _)| prs.len() == 4),
            "Policy refusals must never bisect: {:?}",
            h.refusals
        );
        let backoffs: Vec<u64> = h.refusals.iter().map(|(_, b)| *b).collect();
        assert_eq!(&backoffs[..4], &[60, 180, 600, 600]);
        assert!(h.state.bisect_queue.is_empty() && h.state.remote_reject_counts.is_empty());
        assert_eq!(h.state.candidates.len(), 4);

        // Once the hook is fixed, all 4 land together.
        for _ in 0..12 {
            h.tick(60, &accept_assembly, &|_| None);
        }
        assert_eq!(h.landed, (80..=83).collect::<BTreeSet<_>>());
        assert!(h.state.scope_land_backoff_strikes.is_empty());
    }

    #[test]
    fn content_refusal_evidence_expires_after_ttl_and_on_external_main_advance() {
        let gh013 = |_: &[PrNumber]| {
            Some(
                "remote: error: GH013: Repository rule violations found for refs/heads/main."
                    .to_owned(),
            )
        };
        let mut h = Harness::new(single_slot_cfg(4), vec![mk_pr(92, Priority::P2, 1, 10)]);
        let solo_refusals = |h: &Harness| h.refusals.len();

        h.tick(30, &|_| None, &gh013);
        assert_eq!(
            (solo_refusals(&h), h.state.remote_reject_counts[&92].1),
            (1, 1)
        );
        // Evidence older than 24h is ignored: the next refusal counts as the first again.
        h.tick(REMOTE_REJECT_COUNT_TTL_SECS + 1, &|_| None, &gh013);
        assert_eq!(solo_refusals(&h), 2);
        assert!(h.rejected().is_empty(), "stale evidence must not reject");

        // An external `main` advance resets the evidence as well.
        h.main = "m-external".into();
        h.tick(60, &|_| None, &gh013);
        assert!(
            h.rejected().is_empty(),
            "evidence must reset on external main advance"
        );
        // A 2nd refusal with no other push landed since cannot rule out a repo-wide hook.
        h.tick(60, &|_| None, &gh013);
        assert!(
            h.rejected().is_empty(),
            "no rejection without evidence that other pushes land"
        );
        assert_eq!(h.audits("remote_content_rejection_unattributed"), 1);
        // Once another push lands, the next refusal attributes it.
        h.land_elsewhere("m-other-lane", &|_| None, &gh013);
        assert_eq!(h.rejected(), vec![92]);
    }

    #[test]
    fn repo_wide_content_looking_refusal_never_rejects_without_evidence_that_other_pushes_land() {
        // A broken repo-wide hook refuses EVERY push with a message naming push protection.
        let scanner_down = |_: &[PrNumber]| {
            Some("remote: secret scanning service unavailable: push protection blocked this push\n ! [remote rejected] main -> main (pre-receive hook declined)".to_owned())
        };
        assert_eq!(
            classify_remote_rejection(&scanner_down(&[]).unwrap_or_default()),
            RemoteRejectKind::ContentAttributable
        );
        let prs: Vec<CandidatePr> = (100..=103).map(|n| mk_pr(n, Priority::P2, 1, n)).collect();
        let mut h = Harness::new(single_slot_cfg(4), prs);
        for _ in 0..240 {
            h.tick(60, &|_| None, &scanner_down);
        }
        let solo_refusals = h.refusals.iter().filter(|(prs, _)| prs.len() == 1).count();
        assert!(
            solo_refusals >= 8,
            "every PR must be refused solo repeatedly, got {solo_refusals}"
        );
        assert!(
            h.rejected().is_empty(),
            "repo-wide refusal rejected innocent PRs {:?}",
            h.rejected()
        );
        assert!(h.audits("remote_content_rejection_unattributed") >= 4);
        // Unattributed suspects are held with a growing (capped) backoff instead of spinning CI.
        assert!(h.state.parked_prs.values().any(|p| p.parks >= 4));
        assert!(
            h.refusals.len() < 120,
            "{} refusals in 4h",
            h.refusals.len()
        );

        // Hook fixed: everything lands.
        for _ in 0..30 {
            h.tick(60, &|_| None, &|_| None);
        }
        assert_eq!(h.landed, (100..=103).collect::<BTreeSet<_>>());
        assert!(
            h.state.remote_accept_evidence.is_empty() && h.state.remote_reject_counts.is_empty()
        );
    }

    #[test]
    fn remote_refusal_for_an_unknown_batch_backs_off_nothing() {
        let cfg = single_slot_cfg(4);
        let pr = mk_pr(1, Priority::P2, 1, 10);
        let mut state = QueueState::default();
        let _ = step(
            &mut state,
            sync_ev(20, "m0", std::slice::from_ref(&pr)),
            &cfg,
        );
        let _ = step(
            &mut state,
            Event::BatchLandRejectedByRemote {
                now: 21,
                batch_id: 999,
                detail: " ! [remote rejected] main -> main (protected branch hook declined)".into(),
            },
            &cfg,
        );
        assert!(
            state.scope_land_backoff_until.is_empty()
                && state.scope_land_backoff_strikes.is_empty()
        );
    }
}
