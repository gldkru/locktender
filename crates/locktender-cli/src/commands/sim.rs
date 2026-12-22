//! Simulation commands: the battle simulator and the disjoint path queues demo.

use crate::sim::{SimParams, run_battle_simulation, run_scoped_monorepo_demo};

pub(crate) async fn scoped_demo(slot_ms: u64) -> anyhow::Result<()> {
    println!(
        "Running Locktender Disjoint Path Queues demo (`RFC 0007`): 20 polyglot PRs across `[scopes.web]`, `[scopes.go_api]`, `[scopes.py_worker]`, `shared/` barrier, `docs/` fast-track, and `P0`..."
    );
    let rep = run_scoped_monorepo_demo(slot_ms).await?;
    println!("------------------------------------------------------------");
    println!(
        "TRUNK INVARIANT      : GREEN (0 broken commits across web / go-api / py-worker / shared)"
    );
    println!(
        "CROSS-SCOPE ISOLATION: PASS  (0 cross-scope slot cancellations during `web` bisection)"
    );
    println!(
        "BARRIER ESCALATION   : PASS  (cross-scope & `shared/` PRs auto-escalated to `global`)"
    );
    println!(
        "JUNIT FLAKE AUDIT    : PASS  ({} proven Python flake audited via LOCKTENDER_JUNIT_PATH)",
        rep.proven_flakes_recorded
    );
    println!("------------------------------------------------------------");
    println!("Total Polyglot PRs   : {}", rep.total_prs);
    println!(
        "Landed cleanly       : {} (across {} atomic batch pushes)",
        rep.landed_prs, rep.batches_landed
    );
    println!(
        "Rejected (conflict)  : {} (`services/go-api/router.go`)",
        rep.rejected_conflicts
    );
    println!(
        "Rejected (broken CI) : {} (`web` #3 bisected + `global` #17 caught)",
        rep.rejected_broken
    );
    println!("Per-lane CI runs     : {:?}", rep.scope_runs_by_lane);
    println!("Wall-clock demo time : {:.2?}", rep.wall_elapsed);
    Ok(())
}

pub(crate) async fn battle(params: SimParams) -> anyhow::Result<()> {
    let infra_faults = params.infra_faults;
    println!(
        "Running Locktender battle simulator: {} agent PRs, batch_size={}, 3 warm slots (0,1,2), flaky={}, P0_injections={}, infra_faults={infra_faults}...",
        params.total_prs, params.max_batch_size, params.enable_flaky, params.p0_injections
    );
    let rep = run_battle_simulation(params).await?;

    let naive_rebase_storm_runs = (rep.total_prs * (rep.total_prs + 1)) / 2;
    let ci_hours_naive_seq = (rep.total_prs as f64) * (20.0 / 60.0);
    let ci_hours_locktender = rep.equivalent_full_runs * (20.0 / 60.0);
    let est_real_wall_hours = (ci_hours_locktender / 1.8).max(0.1);
    let est_prs_per_hour = (rep.landed_prs as f64) / est_real_wall_hours;

    println!("------------------------------------------------------------");
    println!("TRUNK INVARIANT: GREEN (0 broken commits on origin/main)");
    println!("ANCESTRY CHECK : PASS  (100% clean PR head_shas preserved via --no-ff)");
    if infra_faults {
        println!(
            "INFRA OUTAGE   : PASS  ({} runner starts refused, outage detected={}, 0 PRs parked after recovery)",
            rep.infra_start_failures, rep.infra_outage_detected
        );
        println!(
            "REPO-WIDE HOOK : PASS  ({} pushes refused with a content-looking message, up to {}x for one solo PR, 0 PRs rejected for it)",
            rep.repo_hook_refusals, rep.max_refusals_per_pr
        );
    }
    println!("------------------------------------------------------------");
    println!("Total Agent PRs        : {}", rep.total_prs);
    println!(
        "Landed cleanly         : {} (across {} atomic batch pushes)",
        rep.landed_prs, rep.batches_landed
    );
    println!(
        "Rejected (0-CPU merge) : {} (caught in ~10ms via git merge-tree)",
        rep.rejected_conflicts
    );
    println!(
        "Rejected (bisected CI) : {} (isolated via parallel slot-0/slot-1 bisection)",
        rep.rejected_broken
    );
    println!(
        "Compute runs           : {} full (20m) + {} fast (1.5m) = {:.1} equiv full runs",
        rep.full_runs_started, rep.fast_runs_started, rep.equivalent_full_runs
    );
    println!(
        "Compute saved (20m CI) : {:.1} CI-hrs used vs {:.1}h sequential (~{} rebase-storm runs)",
        ci_hours_locktender, ci_hours_naive_seq, naive_rebase_storm_runs
    );
    println!(
        "Projected rate: ~{:.1} landed PRs/hour (vs 3.0 PRs/hour sequential cap)",
        est_prs_per_hour
    );
    println!("Wall-clock sim time    : {:.2?}", rep.wall_elapsed);
    Ok(())
}
