//! `locktender sim`: Local bare-git + warm-worktree battle simulator (`RFC 0003` Section 3).
//!
//! Spawns `N` synthetic agent branches on a real bare Git repository, runs real POSIX slot
//! subshells across `slot-0`, `slot-1`, and `slot-2`, injects physical conflicts, broken commits,
//! transient flaky test runs, and mid-flight `P0` emergencies, and verifies all trunk invariants.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use anyhow::ensure;
use locktender_core::{
    AdapterError, CandidatePr, CommitSha, MainUpdatePolicy, MergeStrategy, PrNumber, Priority,
    QueueConfig, QueueState, RejectionReason, SlotId,
};
use locktender_forge::{FakeForge, Forge};
use locktender_git::GitEngine;
use locktender_runner::local_runner::{LocalSlotRunner, LocalSlotRunnerConfig};
use locktender_runner::{CiBackend, SlotPollOutcome, SlotRunSpec};
use tempfile::TempDir;

use crate::config::{FlakyConfig, ProfileResourceReq, ResourcesConfig};
use crate::engine::{EngineSettings, Orchestrator};
use crate::scopes::ScopeConfig;
use crate::store::SqliteStore;

#[derive(Debug, Clone)]
pub struct SimParams {
    pub total_prs: usize,
    pub max_batch_size: usize,
    pub slot_sleep_ms: u64,
    pub enable_flaky: bool,
    pub p0_injections: usize,
    /// Inject 1 broken ("poison") PR every `broken_every` PRs (`0` disables broken PRs).
    pub broken_every: usize,
    /// Inject 1 conflicting PR every `conflict_every` PRs (`0` disables conflicts).
    pub conflict_every: usize,
    /// `--infra-faults`: a burst of runner start failures (infra outage) plus a window in which a
    /// repo-wide `pre-receive` hook refuses every push with a content-looking (names push protection)
    /// message. Neither may reject a PR, leave one parked, or keep a clean PR from landing.
    pub infra_faults: bool,
}

/// Ticks during which every `StartSlotRun` fails (`--infra-faults`).
const INFRA_OUTAGE_TICKS: Range<usize> = 3..40;
/// The origin `pre-receive` hook breaks at this tick (`--infra-faults`) ...
const REPO_HOOK_BREAKS_AT_TICK: usize = 30;
/// ... and refuses every push until bisection has isolated a PR whose solo push it refused this
/// many times (beyond the 2 that once sufficed to reject a PR for its content), or until
/// `REPO_HOOK_FIXED_BY_TICK` at the latest.
const REPO_HOOK_SOLO_REFUSALS: u32 = 3;
const REPO_HOOK_FIXED_BY_TICK: usize = 700;

/// Runner backend wrapper that fails every `start_slot` while `down` is set (`--infra-faults`).
struct InfraFaultRunner<C> {
    inner: C,
    down: Arc<AtomicBool>,
    refused_starts: Arc<AtomicU64>,
}

impl<C: CiBackend> CiBackend for InfraFaultRunner<C> {
    async fn start_slot(&self, spec: SlotRunSpec) -> Result<(), AdapterError> {
        if self.down.load(Ordering::Relaxed) {
            self.refused_starts.fetch_add(1, Ordering::Relaxed);
            return Err(AdapterError::Runner(
                "sim infra outage: runner backend unreachable".into(),
            ));
        }
        self.inner.start_slot(spec).await
    }

    async fn poll_slot(&self, slot: SlotId) -> Result<SlotPollOutcome, AdapterError> {
        self.inner.poll_slot(slot).await
    }

    async fn cancel_slot(&self, slot: SlotId) -> Result<(), AdapterError> {
        self.inner.cancel_slot(slot).await
    }

    fn live_slot_rss_mb(&self, slot: SlotId) -> u64 {
        self.inner.live_slot_rss_mb(slot)
    }

    fn slot_start_avail_ram_mb(&self, slot: SlotId) -> Option<u64> {
        self.inner.slot_start_avail_ram_mb(slot)
    }
}

#[derive(Debug, Clone)]
pub struct SimReport {
    pub total_prs: usize,
    pub landed_prs: usize,
    pub rejected_conflicts: usize,
    pub rejected_broken: usize,
    pub batches_landed: u64,
    pub full_runs_started: u64,
    pub fast_runs_started: u64,
    pub equivalent_full_runs: f64,
    pub wall_elapsed: Duration,
    /// `--infra-faults` only: runner starts refused during the simulated infra outage.
    pub infra_start_failures: u64,
    /// `--infra-faults` only: pushes refused by the broken repo-wide `pre-receive` hook.
    pub repo_hook_refusals: u64,
    /// `--infra-faults` only: most refusals the hook dealt one (bisected-to-solo) PR.
    pub max_refusals_per_pr: u32,
    /// `--infra-faults` only: whether the queue recognised the start-failure burst as an infra outage.
    pub infra_outage_detected: bool,
}

fn count_lines(path: &Path) -> u64 {
    std::fs::read_to_string(path).map_or(0, |s| s.lines().count() as u64)
}

fn run_git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "sim-agent")
        .env("GIT_AUTHOR_EMAIL", "agent@locktender.local")
        .env("GIT_COMMITTER_NAME", "sim-agent")
        .env("GIT_COMMITTER_EMAIL", "agent@locktender.local")
        .args(args)
        .output()
        .expect("git command failed to spawn");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

pub async fn run_battle_simulation(params: SimParams) -> anyhow::Result<SimReport> {
    let started = Instant::now();
    let tmp = TempDir::new()?;
    let origin_dir = tmp.path().join("origin.git");
    let author_work = tmp.path().join("author");
    let server2_root = tmp.path().join("server2");
    let flake_state_dir = tmp.path().join("flake-markers");
    std::fs::create_dir_all(&author_work)?;
    std::fs::create_dir_all(&flake_state_dir)?;

    run_git(
        tmp.path(),
        &["init", "--bare", origin_dir.to_str().unwrap()],
    );
    run_git(&author_work, &["init", "-b", "main"]);
    run_git(
        &author_work,
        &["remote", "add", "origin", origin_dir.to_str().unwrap()],
    );
    std::fs::create_dir_all(author_work.join("shared"))?;
    std::fs::create_dir_all(author_work.join("docs"))?;
    std::fs::create_dir_all(author_work.join("agents"))?;
    std::fs::write(author_work.join("shared/hotspot.txt"), "initial-hotspot\n")?;
    std::fs::write(author_work.join("docs/index.md"), "# Docs\n")?;
    std::fs::write(author_work.join("agents/.gitkeep"), "")?;
    run_git(&author_work, &["add", "."]);
    run_git(&author_work, &["commit", "-m", "initial trunk"]);
    let initial_main = CommitSha(run_git(&author_work, &["rev-parse", "HEAD"]));
    run_git(&author_work, &["push", "origin", "main"]);

    let mut initial_wave: Vec<CandidatePr> = Vec::new();
    let mut deferred_p0s: Vec<CandidatePr> = Vec::new();
    // Every PR editing `shared/hotspot.txt` (the owner #2 plus each conflicting PR) is mutually
    // exclusive: whichever the queue lands first wins and every other editor must be rejected.
    // Priorities (`P1` for `i % 7 == 0`) legitimately let a conflicting PR outrank #2.
    let mut hotspot_editors: Vec<(PrNumber, CommitSha)> = Vec::new();
    let mut expected_broken_prs = BTreeSet::new();
    let mut expected_clean_shas: Vec<(PrNumber, CommitSha)> = Vec::new();

    let p0_start_idx = params.total_prs.saturating_sub(params.p0_injections);

    for i in 1..=params.total_prs {
        let pr_num = i as u64;
        let branch = format!("agent-pr-{pr_num}");
        run_git(
            &author_work,
            &["checkout", "-q", "-B", &branch, initial_main.as_str()],
        );

        let is_deferred_p0 = i > p0_start_idx;
        let is_hotspot_owner = i == 2 && params.conflict_every > 0;
        let is_conflicting =
            !is_deferred_p0 && i > 2 && params.conflict_every > 0 && i % params.conflict_every == 0;
        let is_broken = !is_deferred_p0
            && !is_conflicting
            && params.broken_every > 0
            && i % params.broken_every == 0;
        let is_docs_only = !is_deferred_p0 && !is_conflicting && !is_broken && i % 8 == 0;

        if is_hotspot_owner {
            std::fs::write(author_work.join("shared/hotspot.txt"), "owned-by-pr-2\n")?;
        } else if is_conflicting {
            std::fs::write(
                author_work.join("shared/hotspot.txt"),
                format!("conflicting-edit-from-pr-{pr_num}\n"),
            )?;
        } else if is_broken {
            std::fs::write(
                author_work.join(format!("agents/pr_{pr_num}.poison")),
                format!("BROKEN_BY_PR_{pr_num}\n"),
            )?;
            expected_broken_prs.insert(pr_num);
        } else if is_docs_only {
            std::fs::write(
                author_work.join(format!("docs/agent_{pr_num}.md")),
                format!("Doc note from agent #{pr_num}\n"),
            )?;
        } else {
            std::fs::write(
                author_work.join(format!("agents/feature_{pr_num}.txt")),
                format!("clean feature #{pr_num}\n"),
            )?;
        }

        run_git(&author_work, &["add", "."]);
        run_git(
            &author_work,
            &["commit", "-q", "-m", &format!("Agent task #{pr_num}")],
        );
        let sha = CommitSha(run_git(&author_work, &["rev-parse", "HEAD"]));

        if is_hotspot_owner || is_conflicting {
            hotspot_editors.push((pr_num, sha.clone()));
        } else if !is_broken {
            expected_clean_shas.push((pr_num, sha.clone()));
        }

        let priority = if is_deferred_p0 {
            Priority::P0
        } else if i % 7 == 0 {
            Priority::P1
        } else if i % 10 == 0 {
            Priority::P3
        } else {
            Priority::P2
        };

        let cand = CandidatePr {
            number: pr_num,
            title: format!("Agent PR #{pr_num}"),
            head_sha: sha,
            priority,
            changed_files_count: 1,
            enqueued_at: 1_000 + pr_num,
            scope: None,
            author: Some(format!("agent-{pr_num}")),
            is_fork: false,
        };

        if is_deferred_p0 {
            deferred_p0s.push(cand);
        } else {
            initial_wave.push(cand);
        }
    }
    // Push all synthesized agent branches in a single pack transfer instead of N separate git-push forks!
    run_git(&author_work, &["push", "-q", "--all", "origin"]);

    // `--infra-faults`: a repo-wide `pre-receive` hook that, while `hook_broken` exists, refuses
    // EVERY push with a message that merely looks content-specific (names push protection).
    let hook_broken = tmp.path().join("repo-hook-broken");
    let hook_refusals_log = tmp.path().join("repo-hook-refusals.log");
    if params.infra_faults {
        let hook = origin_dir.join("hooks/pre-receive");
        std::fs::write(
            &hook,
            format!(
                "#!/bin/sh\nif [ -f \"{}\" ]; then\n  echo refused >> \"{}\"\n  echo \"secret scanning service unavailable: push protection blocked this push\" >&2\n  exit 1\nfi\nexit 0\n",
                hook_broken.display(),
                hook_refusals_log.display()
            ),
        )?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755))?;
        }
    }

    let scripts_dir = tmp.path().join("scripts");
    std::fs::create_dir_all(&scripts_dir)?;
    let full_script = scripts_dir.join("ci-full.sh");
    let fast_script = scripts_dir.join("ci-fast.sh");

    let sleep_full_sec = format!("{:.3}", (params.slot_sleep_ms as f64) / 1000.0);
    let sleep_fast_sec = format!("{:.3}", ((params.slot_sleep_ms / 4).max(5) as f64) / 1000.0);
    let flake_clause = if params.enable_flaky {
        format!(
            "if [ $((LOCKTENDER_BATCH_ID % 6)) -eq 3 ] && [ ! -f \"{}/b_${{LOCKTENDER_BATCH_ID}}\" ]; then \
               touch \"{}/b_${{LOCKTENDER_BATCH_ID}}\"; \
               echo \"TRANSIENT_FLAKE on batch ${{LOCKTENDER_BATCH_ID}} slot ${{LOCKTENDER_SLOT_ID}}\"; \
               exit 1; \
             fi",
            flake_state_dir.display(),
            flake_state_dir.display()
        )
    } else {
        String::new()
    };

    std::fs::write(
        &full_script,
        format!(
            "#!/bin/sh\nset -eu\nsleep {sleep_full_sec}\n\
             if ls agents/*.poison >/dev/null 2>&1; then\n\
               echo \"POISON_DETECTED:\" $(ls agents/*.poison)\n\
               exit 1\n\
             fi\n\
             {flake_clause}\n\
             echo \"FULL_PASS slot=${{LOCKTENDER_SLOT_ID}} batch=${{LOCKTENDER_BATCH_ID}}\"\n"
        ),
    )?;
    std::fs::write(
        &fast_script,
        format!(
            "#!/bin/sh\nset -eu\nsleep {sleep_fast_sec}\n\
             if ls agents/*.poison >/dev/null 2>&1; then\n\
               exit 1\n\
             fi\n\
             echo \"FAST_PASS slot=${{LOCKTENDER_SLOT_ID}} batch=${{LOCKTENDER_BATCH_ID}}\"\n"
        ),
    )?;

    let git = GitEngine::new(server2_root.join("bare.git"), server2_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap())?;
    git.fetch_origin()?;

    let runner_down = Arc::new(AtomicBool::new(false));
    let refused_starts = Arc::new(AtomicU64::new(0));
    let runner = InfraFaultRunner {
        inner: LocalSlotRunner::new(
            git.clone(),
            LocalSlotRunnerConfig {
                logs_dir: server2_root.join("logs"),
                full_cmd: format!("/bin/sh {}", full_script.display()),
                fast_cmd: format!("/bin/sh {}", fast_script.display()),
                timeout: Duration::from_secs(15),
                preserve_caches: vec!["target".into()],
                enforce_cgroup: false,
            },
        ),
        down: runner_down.clone(),
        refused_starts: refused_starts.clone(),
    };

    let forge = FakeForge::new(initial_main, initial_wave);
    let forge_for_hook = forge.clone();
    let store = SqliteStore::open(&server2_root.join("state.db"))?;

    let settings = EngineSettings {
        repo_slug: "sim/battle".into(),
        target_branch: "main".into(),
        gate_context: "locktender/gate".into(),
        extra_fetch_refspecs: Vec::new(),
        merge_strategy: MergeStrategy::NoFf,
        queue: QueueConfig {
            max_batch_size: params.max_batch_size,
            batch_wait_secs: 0,
            aging_points_per_min: 2,
            monster_diff_files_threshold: 40,
            max_flaky_retries: 1,
            main_update_policy: MainUpdatePolicy::Smart,
            batch_slots: vec![0, 1],
            fast_slot: Some(2),
            expected_full_run_secs: 60,
        },
        global_trigger_paths: vec!["Cargo.lock".into()],
        fast_track_paths: vec!["docs/**".into(), "*.md".into()],
        conflict_resolvers: Vec::new(),
        regen_sandbox: None,
        supports_push_ci_skip: true,
        preserve_caches: vec!["target".into()],
        transient_infra_patterns: Vec::new(),
        scopes: BTreeMap::new(),
        resources: ResourcesConfig::default(),
        flaky: FlakyConfig::default(),
        telemetry: locktender_tui::StageLogConfig::default(),
        open_prs: crate::config::OpenPrsSection::default(),
        plugins: Vec::new(),
        advisor_cooldown_hours: 6,
    };

    let mut orch = Orchestrator::new(
        QueueState::default(),
        settings,
        git.clone(),
        forge.clone(),
        runner,
        store,
    )
    .with_on_landed_hook(move |merged_prs, new_tip| {
        forge_for_hook.mark_merged(merged_prs, new_tip.clone());
    });

    let mut sim_clock: u64 = 2_000;
    let mut p0_injected = false;
    let mut infra_outage_detected = false;
    let mut max_refusals_per_pr = 0u32;

    for tick_idx in 0..1500 {
        if tick_idx == 2 && !p0_injected {
            for p0 in &deferred_p0s {
                forge.push_candidate(p0.clone());
            }
            p0_injected = true;
        }
        if params.infra_faults {
            runner_down.store(INFRA_OUTAGE_TICKS.contains(&tick_idx), Ordering::Relaxed);
            let hook_should_refuse = (REPO_HOOK_BREAKS_AT_TICK..REPO_HOOK_FIXED_BY_TICK)
                .contains(&tick_idx)
                && max_refusals_per_pr < REPO_HOOK_SOLO_REFUSALS;
            if hook_should_refuse && !hook_broken.exists() {
                std::fs::write(&hook_broken, "")?;
            } else if !hook_should_refuse && hook_broken.exists() {
                std::fs::remove_file(&hook_broken)?;
            }
        }

        orch.tick(sim_clock, tick_idx % 2 == 0).await?;
        infra_outage_detected |= orch.state.infra_outage.is_some();
        max_refusals_per_pr = orch
            .state
            .remote_reject_counts
            .values()
            .map(|(_, n)| *n)
            .fold(max_refusals_per_pr, u32::max);
        sim_clock += 5;

        let remaining_open = forge.list_queued_prs().await?.len();
        if p0_injected
            && remaining_open == 0
            && orch.state.active_batches.is_empty()
            && orch.state.assembling.is_empty()
            && orch.state.bisect_queue.is_empty()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(12)).await;
    }

    git.fetch_origin()?;
    let final_main = git.rev_parse("refs/remotes/origin/main")?;

    let verify_dir = tmp.path().join("verify-main");
    run_git(
        tmp.path(),
        &[
            "clone",
            "--branch",
            "main",
            origin_dir.to_str().unwrap(),
            verify_dir.to_str().unwrap(),
        ],
    );
    let agents_entries: Vec<_> = std::fs::read_dir(verify_dir.join("agents"))?
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    ensure!(
        !agents_entries.iter().any(|name| name.ends_with(".poison")),
        "TRUNK BROKEN: poison marker landed on main: {agents_entries:?}"
    );

    for (pr_num, pr_sha) in &expected_clean_shas {
        ensure!(
            git.is_ancestor(pr_sha, &final_main)?,
            "Clean PR #{pr_num} ({}) missing from origin/main ancestry!",
            pr_sha.as_str()
        );
    }

    let rejections = forge.rejections();
    let rejected_nums: BTreeSet<PrNumber> = rejections.iter().map(|(n, _)| *n).collect();
    for broken in &expected_broken_prs {
        ensure!(
            rejected_nums.contains(broken),
            "Broken PR #{broken} was not rejected!"
        );
    }
    let mut hotspot_landed = Vec::new();
    for (pr_num, pr_sha) in &hotspot_editors {
        if git.is_ancestor(pr_sha, &final_main)? {
            hotspot_landed.push(*pr_num);
        } else {
            ensure!(
                rejected_nums.contains(pr_num),
                "Conflicting hotspot PR #{pr_num} neither landed nor rejected!"
            );
        }
    }
    let expected_hotspot_landed = usize::from(!hotspot_editors.is_empty());
    ensure!(
        hotspot_landed.len() == expected_hotspot_landed,
        "Expected exactly {expected_hotspot_landed} hotspot editor on main, got {hotspot_landed:?}"
    );

    let expected_landed = expected_clean_shas.len() + expected_hotspot_landed;
    let counters = orch.store.read_counters()?;
    ensure!(
        counters.prs_landed as usize == expected_landed,
        "Landed count mismatch: {} vs expected {expected_landed}",
        counters.prs_landed,
    );

    let infra_start_failures = refused_starts.load(Ordering::Relaxed);
    let repo_hook_refusals = count_lines(&hook_refusals_log);
    if params.infra_faults {
        ensure!(
            infra_start_failures > 0 && max_refusals_per_pr >= REPO_HOOK_SOLO_REFUSALS,
            "infra faults never fired fully (start failures={infra_start_failures}, hook refusals={repo_hook_refusals}, max solo refusals of one PR={max_refusals_per_pr})"
        );
        ensure!(
            infra_outage_detected,
            "{infra_start_failures} runner start failures across PRs were never recognised as an infra outage"
        );
        let hotspot_nums: BTreeSet<PrNumber> = hotspot_editors.iter().map(|(n, _)| *n).collect();
        for (pr, reason) in &rejections {
            ensure!(
                expected_broken_prs.contains(pr) || hotspot_nums.contains(pr),
                "PR #{pr} rejected by infra faults: {reason:?}"
            );
            if let RejectionReason::CiFailed { log_tail } = reason {
                ensure!(
                    !log_tail.contains("remote rejected"),
                    "PR #{pr} rejected for the repo-wide hook refusal: {log_tail}"
                );
            }
        }
        ensure!(
            orch.state.infra_outage.is_none()
                && orch
                    .state
                    .parked_prs
                    .keys()
                    .all(|pr| !orch.state.is_parked(*pr, sim_clock)),
            "infra outage / parks still active after recovery: outage={:?} parked={:?}",
            orch.state.infra_outage,
            orch.state.parked_prs
        );
    }

    Ok(SimReport {
        total_prs: params.total_prs,
        landed_prs: counters.prs_landed as usize,
        rejected_conflicts: counters.prs_rejected_conflict as usize,
        rejected_broken: counters.prs_rejected_ci as usize,
        batches_landed: counters.batches_landed,
        full_runs_started: counters.full_runs_started,
        fast_runs_started: counters.fast_runs_started,
        equivalent_full_runs: counters.equivalent_full_runs(),
        wall_elapsed: started.elapsed(),
        infra_start_failures,
        repo_hook_refusals,
        max_refusals_per_pr,
        infra_outage_detected,
    })
}

#[derive(Debug, Clone)]
pub struct ScopedSimReport {
    pub total_prs: usize,
    pub landed_prs: usize,
    pub rejected_conflicts: usize,
    pub rejected_broken: usize,
    pub batches_landed: u64,
    pub scope_runs_by_lane: BTreeMap<String, usize>,
    pub slot_runs_cancelled: u64,
    pub proven_flakes_recorded: usize,
    pub wall_elapsed: Duration,
}

/// Runs a production-realistic polyglot monorepo simulation (`RFC 0007` Section 4) across
/// 3 disjoint scopes (`web`, `go_api`, `py_worker`), an unscoped `shared/` barrier, `docs/` fast-track,
/// a broken `web` PR (bisected strictly inside `web` with 0 cross-scope cancellations), a `go_api`
/// merge conflict, a `py_worker` JUnit XML transient flake, a broken cross-scope `shared` PR, and a `P0` hotfix.
pub async fn run_scoped_monorepo_demo(slot_sleep_ms: u64) -> anyhow::Result<ScopedSimReport> {
    let started = Instant::now();
    let tmp = TempDir::new()?;
    let origin_dir = tmp.path().join("origin.git");
    let author_work = tmp.path().join("author-work");
    let server2_root = tmp.path().join("server2");
    let flake_state_dir = tmp.path().join("flake-state");
    let exec_trace_path = tmp.path().join("exec_trace.log");
    std::fs::create_dir_all(&author_work)?;
    std::fs::create_dir_all(&flake_state_dir)?;

    run_git(
        tmp.path(),
        &["init", "--bare", origin_dir.to_str().unwrap()],
    );
    run_git(&author_work, &["init", "-b", "main"]);
    run_git(
        &author_work,
        &["remote", "add", "origin", origin_dir.to_str().unwrap()],
    );

    for rel_dir in [
        "apps/web",
        "e2e",
        "services/go-api",
        "services/py-worker",
        "shared",
        "docs",
    ] {
        std::fs::create_dir_all(author_work.join(rel_dir))?;
    }
    std::fs::write(
        author_work.join("apps/web/index.ts"),
        "export const v = 0;\n",
    )?;
    std::fs::write(
        author_work.join("services/go-api/router.go"),
        "package api\n// base\n",
    )?;
    std::fs::write(
        author_work.join("services/py-worker/worker.py"),
        "VERSION = 0\n",
    )?;
    std::fs::write(
        author_work.join("shared/schema.proto"),
        "syntax = \"proto3\";\n",
    )?;
    std::fs::write(author_work.join("docs/README.md"), "# Polyglot Monorepo\n")?;
    run_git(&author_work, &["add", "."]);
    run_git(
        &author_work,
        &["commit", "-q", "-m", "initial polyglot monorepo"],
    );
    let initial_main = CommitSha(run_git(&author_work, &["rev-parse", "HEAD"]));
    run_git(&author_work, &["push", "-q", "origin", "main"]);

    // Synthesize 20 realistic PRs covering every disjoint-scope & barrier edge case:
    //  1..=5   : `web` scope (#3 is broken `apps/web/pr_3.poison` -> triggers `web` retry + bisection!)
    //  6..=10  : `go_api` scope (#6 edits `router.go`, #8 conflicts on `router.go`!)
    //  11..=14 : `py_worker` scope (hits 1 transient JUnit XML flake on first batch -> passes retry!)
    //  15      : cross-scope (`apps/web/bridge.ts` + `services/go-api/bridge.go`) -> escalates to `global`!
    //  16      : unscoped shared (`shared/auth.proto`) -> escalates to `global`!
    //  17      : broken cross-scope (`shared/bad_17.poison` + `apps/web/bad_call.ts`) -> caught & rejected by `global`!
    //  18..=19 : `docs/**` -> routed to `FastTrack` on `fast_slot = 3`!
    //  20      : deferred mid-flight `P0` emergency hotfix (`services/go-api/hotfix_20.go`)!
    let total_prs = 20usize;
    let mut wave1_disjoint = Vec::new();
    let mut wave2_barrier_and_docs = Vec::new();
    let mut deferred_p0: Option<CandidatePr> = None;
    let mut expected_clean_shas: Vec<(PrNumber, CommitSha)> = Vec::new();
    let expected_broken_prs: BTreeSet<PrNumber> = BTreeSet::from([3, 17]);
    let expected_conflict_prs: BTreeSet<PrNumber> = BTreeSet::from([8]);

    for pr_num in 1..=(total_prs as u64) {
        let branch = format!("agent/pr-{pr_num}");
        run_git(
            &author_work,
            &["checkout", "-q", "-B", &branch, initial_main.as_str()],
        );

        let (title, priority) = match pr_num {
            3 => {
                std::fs::write(author_work.join("apps/web/pr_3.poison"), "BROKEN_WEB\n")?;
                ("feat(web): broken component #3".to_owned(), Priority::P2)
            }
            1 | 2 | 4 => {
                std::fs::write(
                    author_work.join(format!("apps/web/page_{pr_num}.tsx")),
                    format!("export const page{pr_num} = true;\n"),
                )?;
                (format!("feat(web): page #{pr_num}"), Priority::P2)
            }
            5 => {
                std::fs::write(
                    author_work.join("e2e/checkout.spec.ts"),
                    "export const e2e = true;\n",
                )?;
                ("test(web): e2e checkout #5".to_owned(), Priority::P2)
            }
            6 => {
                std::fs::write(
                    author_work.join("services/go-api/router.go"),
                    "package api\n// owned by PR #6\n",
                )?;
                ("feat(go): update router #6".to_owned(), Priority::P2)
            }
            8 => {
                std::fs::write(
                    author_work.join("services/go-api/router.go"),
                    "package api\n// conflicting edit from PR #8\n",
                )?;
                ("feat(go): conflicting router #8".to_owned(), Priority::P2)
            }
            7 | 9 | 10 => {
                std::fs::write(
                    author_work.join(format!("services/go-api/handler_{pr_num}.go")),
                    format!("package api\nfunc H{pr_num}() {{}}\n"),
                )?;
                (format!("feat(go): handler #{pr_num}"), Priority::P2)
            }
            11..=14 => {
                std::fs::write(
                    author_work.join(format!("services/py-worker/task_{pr_num}.py")),
                    format!(" def run_{pr_num}(): return {pr_num}\n"),
                )?;
                (format!("feat(py): worker task #{pr_num}"), Priority::P2)
            }
            15 => {
                std::fs::write(
                    author_work.join("apps/web/bridge.ts"),
                    "export const dto = 1;\n",
                )?;
                std::fs::write(
                    author_work.join("services/go-api/bridge.go"),
                    "package api\nconst Dto = 1\n",
                )?;
                (
                    "feat(cross): web + go_api contract #15".to_owned(),
                    Priority::P2,
                )
            }
            16 => {
                std::fs::write(
                    author_work.join("shared/auth.proto"),
                    "syntax = \"proto3\"; message Token {}\n",
                )?;
                ("feat(shared): auth proto #16".to_owned(), Priority::P2)
            }
            17 => {
                std::fs::write(author_work.join("shared/bad_17.poison"), "BROKEN_SHARED\n")?;
                std::fs::write(
                    author_work.join("apps/web/bad_call.ts"),
                    "export const x = 0;\n",
                )?;
                (
                    "feat(shared+web): broken cross-scope #17".to_owned(),
                    Priority::P2,
                )
            }
            18 | 19 => {
                std::fs::write(
                    author_work.join(format!("docs/rfc_note_{pr_num}.md")),
                    format!("# Note {pr_num}\n"),
                )?;
                (format!("docs: note #{pr_num}"), Priority::P2)
            }
            20 => {
                std::fs::write(
                    author_work.join("services/go-api/hotfix_20.go"),
                    "package api\nconst Hotfix = true\n",
                )?;
                ("fix(p0): emergency go hotfix #20".to_owned(), Priority::P0)
            }
            _ => unreachable!(),
        };

        run_git(&author_work, &["add", "."]);
        run_git(&author_work, &["commit", "-q", "-m", &title]);
        let sha = CommitSha(run_git(&author_work, &["rev-parse", "HEAD"]));

        if !expected_broken_prs.contains(&pr_num) && !expected_conflict_prs.contains(&pr_num) {
            expected_clean_shas.push((pr_num, sha.clone()));
        }

        let cand = CandidatePr {
            number: pr_num,
            title,
            head_sha: sha,
            priority,
            changed_files_count: 1,
            enqueued_at: 1_000 + pr_num,
            scope: None,
            author: Some(format!("agent-{pr_num}")),
            is_fork: false,
        };
        if pr_num == 20 {
            deferred_p0 = Some(cand);
        } else if (1..=4).contains(&pr_num) || (6..=14).contains(&pr_num) {
            // Wave 1: 4 `web` PRs (with broken #3), 5 `go_api` PRs (with conflict #8), 4 `py_worker` PRs (with flake).
            wave1_disjoint.push(cand);
        } else {
            // Wave 2: `e2e/` web #5, cross-scope #15, shared #16, broken shared+web #17, docs #18..19.
            wave2_barrier_and_docs.push(cand);
        }
    }
    run_git(&author_work, &["push", "-q", "--all", "origin"]);

    // Write per-scope & global test scripts that assert `$LOCKTENDER_SCOPE` and log executions!
    let scripts_dir = tmp.path().join("scripts");
    std::fs::create_dir_all(&scripts_dir)?;
    let sleep_sec = format!("{:.3}", (slot_sleep_ms.max(5) as f64) / 1000.0);
    let sleep_fast_sec = format!("{:.3}", ((slot_sleep_ms / 3).max(5) as f64) / 1000.0);

    let web_script = scripts_dir.join("ci-web.sh");
    std::fs::write(
        &web_script,
        format!(
            "#!/bin/sh\nset -eu\n\
             test \"$LOCKTENDER_SCOPE\" = \"web\"\n\
             echo \"web:${{LOCKTENDER_BATCH_ID}}:${{LOCKTENDER_SLOT_ID}}\" >> \"{}\"\n\
             echo \"=== STAGE: Playwright Web E2E ===\"\n\
             sleep {sleep_sec}\n\
             for p in apps/web/*.poison; do\n\
               if [ -e \"$p\" ]; then\n\
                 echo \"  1) [chromium] › e2e/web.spec.ts:18:3 › Web › broken component\"\n\
                 exit 1\n\
               fi\n\
             done\n",
            exec_trace_path.display()
        ),
    )?;

    let go_script = scripts_dir.join("ci-go.sh");
    std::fs::write(
        &go_script,
        format!(
            "#!/bin/sh\nset -eu\n\
             test \"$LOCKTENDER_SCOPE\" = \"go_api\"\n\
             echo \"go_api:${{LOCKTENDER_BATCH_ID}}:${{LOCKTENDER_SLOT_ID}}\" >> \"{}\"\n\
             echo \"=== STAGE: Go API Tests ===\"\n\
             sleep {sleep_sec}\n\
             for p in services/go-api/*.poison; do\n\
               if [ -e \"$p\" ]; then\n\
                 echo \"--- FAIL: TestGoRouter (0.02s)\"\n\
                 exit 1\n\
               fi\n\
             done\n",
            exec_trace_path.display()
        ),
    )?;

    let py_script = scripts_dir.join("ci-py.sh");
    std::fs::write(
        &py_script,
        format!(
            "#!/bin/sh\nset -eu\n\
             test \"$LOCKTENDER_SCOPE\" = \"py_worker\"\n\
             echo \"py_worker:${{LOCKTENDER_BATCH_ID}}:${{LOCKTENDER_SLOT_ID}}\" >> \"{}\"\n\
             echo \"=== STAGE: Pytest Worker ===\"\n\
             sleep {sleep_sec}\n\
             if [ ! -f \"{}/py_flaked_once\" ]; then\n\
               touch \"{}/py_flaked_once\"\n\
               printf '<testsuite><testcase classname=\"tests.py_worker\" name=\"test_transient_queue\"><failure message=\"timeout\"/></testcase></testsuite>' > \"$LOCKTENDER_JUNIT_PATH\"\n\
               exit 1\n\
             fi\n\
             for p in services/py-worker/*.poison; do\n\
               if [ -e \"$p\" ]; then exit 1; fi\n\
             done\n",
            exec_trace_path.display(),
            flake_state_dir.display(),
            flake_state_dir.display(),
        ),
    )?;

    let global_script = scripts_dir.join("ci-global.sh");
    std::fs::write(
        &global_script,
        format!(
            "#!/bin/sh\nset -eu\n\
             test \"$LOCKTENDER_SCOPE\" = \"global\"\n\
             echo \"global:${{LOCKTENDER_BATCH_ID}}:${{LOCKTENDER_SLOT_ID}}\" >> \"{}\"\n\
             echo \"=== STAGE: Full Monorepo Barrier Suite ===\"\n\
             sleep {sleep_sec}\n\
             for p in apps/web/*.poison services/go-api/*.poison services/py-worker/*.poison shared/*.poison; do\n\
               if [ -e \"$p\" ]; then\n\
                 exit 1\n\
               fi\n\
             done\n",
            exec_trace_path.display()
        ),
    )?;

    let fast_script = scripts_dir.join("ci-fast.sh");
    std::fs::write(
        &fast_script,
        format!(
            "#!/bin/sh\nset -eu\n\
             echo \"fast:${{LOCKTENDER_BATCH_ID}}:${{LOCKTENDER_SLOT_ID}}\" >> \"{}\"\n\
             sleep {sleep_fast_sec}\n",
            exec_trace_path.display()
        ),
    )?;

    let git = GitEngine::new(server2_root.join("bare.git"), server2_root.join("slots"));
    git.ensure_bare_repo(origin_dir.to_str().unwrap())?;
    git.fetch_origin()?;

    let runner = LocalSlotRunner::new(
        git.clone(),
        LocalSlotRunnerConfig {
            logs_dir: server2_root.join("logs"),
            full_cmd: format!("/bin/sh {}", global_script.display()),
            fast_cmd: format!("/bin/sh {}", fast_script.display()),
            timeout: Duration::from_secs(15),
            preserve_caches: vec![".cache".into()],
            enforce_cgroup: false,
        },
    );

    let mut scopes: BTreeMap<String, ScopeConfig> = BTreeMap::new();
    scopes.insert(
        "web".into(),
        ScopeConfig {
            paths: vec!["apps/web/**".into(), "e2e/**".into()],
            cmd: Some(format!("/bin/sh {}", web_script.display())),
            min_cores: Some(2),
            min_ram_gb: Some(1.0),
            sidecar_ram_gb: None,
        },
    );
    scopes.insert(
        "go_api".into(),
        ScopeConfig {
            paths: vec!["services/go-api/**".into()],
            cmd: Some(format!("/bin/sh {}", go_script.display())),
            min_cores: Some(2),
            min_ram_gb: Some(1.0),
            sidecar_ram_gb: None,
        },
    );
    scopes.insert(
        "py_worker".into(),
        ScopeConfig {
            paths: vec!["services/py-worker/**".into()],
            cmd: Some(format!("/bin/sh {}", py_script.display())),
            min_cores: Some(2),
            min_ram_gb: Some(1.0),
            sidecar_ram_gb: None,
        },
    );

    let fallback_full = ProfileResourceReq {
        min_cores: 4,
        min_ram_gb: 2.0,
        sidecar_ram_gb: 0.0,
    };
    let scope_profiles = scopes
        .iter()
        .map(|(k, v)| (k.clone(), v.to_profile_req(&fallback_full)))
        .collect();

    let forge = FakeForge::new(initial_main, wave1_disjoint);
    let forge_for_hook = forge.clone();
    let store = SqliteStore::open(&server2_root.join("state.db"))?;

    let settings = EngineSettings {
        repo_slug: "sim/monorepo".into(),
        target_branch: "main".into(),
        gate_context: "locktender/gate".into(),
        extra_fetch_refspecs: Vec::new(),
        merge_strategy: MergeStrategy::NoFf,
        queue: QueueConfig {
            max_batch_size: 4,
            batch_wait_secs: 0,
            aging_points_per_min: 2,
            monster_diff_files_threshold: 40,
            max_flaky_retries: 1,
            main_update_policy: MainUpdatePolicy::Smart,
            batch_slots: vec![0, 1, 2],
            fast_slot: Some(3),
            expected_full_run_secs: 60,
        },
        global_trigger_paths: vec!["Cargo.lock".into()],
        fast_track_paths: vec!["docs/**".into(), "*.md".into()],
        conflict_resolvers: Vec::new(),
        regen_sandbox: None,
        supports_push_ci_skip: true,
        preserve_caches: vec![".cache".into()],
        transient_infra_patterns: Vec::new(),
        scopes,
        resources: ResourcesConfig {
            enabled: false,
            max_batch_slots: 3,
            scope_profiles,
            full: fallback_full,
            ..ResourcesConfig::default()
        },
        flaky: FlakyConfig::default(),
        telemetry: locktender_tui::StageLogConfig::default(),
        open_prs: crate::config::OpenPrsSection::default(),
        plugins: Vec::new(),
        advisor_cooldown_hours: 6,
    };

    let mut orch = Orchestrator::new(
        QueueState::default(),
        settings,
        git.clone(),
        forge.clone(),
        runner,
        store,
    )
    .with_on_landed_hook(move |merged_prs, new_tip| {
        forge_for_hook.mark_merged(merged_prs, new_tip.clone());
    });

    let mut sim_clock: u64 = 2_000;
    let mut wave2_injected = false;
    let mut p0_injected = false;
    let mut wave1_cancellations: u64 = 0;

    for tick_idx in 0..1800 {
        orch.tick(sim_clock, tick_idx % 2 == 0).await?;
        sim_clock += 5;

        let remaining_open = forge.list_queued_prs().await?.len();
        let all_idle = remaining_open == 0
            && orch.state.active_batches.is_empty()
            && orch.state.assembling.is_empty()
            && orch.state.bisect_queue.is_empty();

        if !wave2_injected && all_idle {
            // Wave 1 complete (`web` bisected #3 while `go_api` and `py_worker` landed concurrently):
            // snapshot cancellations before Wave 2 injects `shared/` barrier & `P0` preemption!
            wave1_cancellations = orch.store.read_counters()?.slot_runs_cancelled;
            for pr in &wave2_barrier_and_docs {
                forge.push_candidate(pr.clone());
            }
            wave2_injected = true;
            continue;
        }

        if wave2_injected && !p0_injected {
            if let Some(ref p0) = deferred_p0 {
                forge.push_candidate(p0.clone());
            }
            p0_injected = true;
            continue;
        }

        if wave2_injected && p0_injected && all_idle {
            break;
        }
        tokio::time::sleep(Duration::from_millis(12)).await;
    }

    git.fetch_origin()?;
    let final_main = git.rev_parse("refs/remotes/origin/main")?;

    // 1. Verify zero `.poison` files exist anywhere on `origin/main`!
    let verify_dir = tmp.path().join("verify-main");
    run_git(
        tmp.path(),
        &[
            "clone",
            "--branch",
            "main",
            origin_dir.to_str().unwrap(),
            verify_dir.to_str().unwrap(),
        ],
    );
    for rel_dir in [
        "apps/web",
        "services/go-api",
        "services/py-worker",
        "shared",
    ] {
        let entries: Vec<String> = std::fs::read_dir(verify_dir.join(rel_dir))?
            .filter_map(Result::ok)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        ensure!(
            !entries.iter().any(|n| n.ends_with(".poison")),
            "TRUNK BROKEN in `{rel_dir}`: poison marker landed on main: {entries:?}"
        );
    }

    // 2. Verify all 17 clean PRs (including cross-scope #15, shared #16, docs #18..19, P0 #20) landed!
    for (pr_num, pr_sha) in &expected_clean_shas {
        ensure!(
            git.is_ancestor(pr_sha, &final_main)?,
            "Clean PR #{pr_num} missing from origin/main ancestry!"
        );
    }

    // 3. Verify exact culprit rejections (#3 web broken, #8 go_api conflict, #17 shared+web broken) and 0 false rejections!
    let rejections = forge.rejections();
    let rejected_nums: BTreeSet<PrNumber> = rejections.iter().map(|(n, _)| *n).collect();
    let expected_all_rejected: BTreeSet<PrNumber> = expected_broken_prs
        .union(&expected_conflict_prs)
        .copied()
        .collect();
    ensure!(
        rejected_nums == expected_all_rejected,
        "Rejected set mismatch: got {rejected_nums:?}, expected {expected_all_rejected:?}"
    );

    // 4. Verify per-scope command execution counts from `exec_trace.log`!
    let trace_raw = std::fs::read_to_string(&exec_trace_path).unwrap_or_default();
    let mut scope_runs_by_lane: BTreeMap<String, usize> = BTreeMap::new();
    for line in trace_raw.lines() {
        if let Some((lane, _)) = line.trim().split_once(':') {
            *scope_runs_by_lane.entry(lane.to_owned()).or_insert(0) += 1;
        }
    }
    for required_lane in ["web", "go_api", "py_worker", "global", "fast"] {
        ensure!(
            scope_runs_by_lane.get(required_lane).copied().unwrap_or(0) >= 1,
            "Expected lane `{required_lane}` to execute at least once, got {scope_runs_by_lane:?}"
        );
    }

    // 5. Verify zero cross-scope cancellations during Wave 1 (`web` failure + bisection never cancelled `go_api` or `py_worker`)!
    let counters = orch.store.read_counters()?;
    ensure!(
        wave1_cancellations == 0,
        "Expected 0 cross-scope cancellations during Wave 1 `web` bisection, got {wave1_cancellations}"
    );

    // 6. Verify JUnit XML Python transient flake was audited in `flaky_tests`!
    let flaky_rows = orch.store.list_flaky_tests(20)?;
    ensure!(
        flaky_rows
            .iter()
            .any(|r| r.test_id == "tests.py_worker::test_transient_queue"),
        "Expected JUnit XML Python flake to be audited in `flaky_tests`, got {flaky_rows:?}"
    );

    Ok(ScopedSimReport {
        total_prs,
        landed_prs: counters.prs_landed as usize,
        rejected_conflicts: counters.prs_rejected_conflict as usize,
        rejected_broken: counters.prs_rejected_ci as usize,
        batches_landed: counters.batches_landed,
        scope_runs_by_lane,
        slot_runs_cancelled: wave1_cancellations,
        proven_flakes_recorded: flaky_rows.len(),
        wall_elapsed: started.elapsed(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn battle_sim_20_agents_preserves_green_trunk_with_flakes_conflicts_and_p0() {
        let report = run_battle_simulation(SimParams {
            total_prs: 20,
            max_batch_size: 5,
            slot_sleep_ms: 25,
            enable_flaky: true,
            p0_injections: 2,
            broken_every: 9,
            conflict_every: 11,
            infra_faults: false,
        })
        .await
        .expect("20-agent battle simulation must pass all invariants");

        assert_eq!(
            report.landed_prs + report.rejected_conflicts + report.rejected_broken,
            20
        );
        assert!(report.rejected_conflicts >= 1);
        assert!(report.rejected_broken >= 2);
        assert!(report.batches_landed >= 2);
    }

    #[tokio::test]
    async fn battle_sim_infra_faults_reject_nothing_and_every_clean_pr_lands_after_recovery() {
        let report = run_battle_simulation(SimParams {
            total_prs: 20,
            max_batch_size: 5,
            slot_sleep_ms: 25,
            enable_flaky: false,
            p0_injections: 2,
            broken_every: 9,
            conflict_every: 11,
            infra_faults: true,
        })
        .await
        .expect("infra-fault battle simulation must pass all invariants");
        assert!(report.infra_start_failures > 0 && report.repo_hook_refusals > 0);
        assert!(report.infra_outage_detected);
        assert_eq!(
            report.landed_prs + report.rejected_conflicts + report.rejected_broken,
            20
        );
    }

    #[tokio::test]
    async fn battle_sim_disjoint_scopes_isolates_broken_module_and_escalates_cross_scope_prs() {
        let rep = run_scoped_monorepo_demo(20)
            .await
            .expect("scoped monorepo battle simulation must satisfy all invariants");
        assert_eq!(rep.total_prs, 20);
        assert_eq!(rep.landed_prs, 17);
        assert_eq!(rep.rejected_conflicts, 1);
        assert_eq!(rep.rejected_broken, 2);
        assert_eq!(rep.slot_runs_cancelled, 0);
        assert!(rep.proven_flakes_recorded >= 1);
    }
}
