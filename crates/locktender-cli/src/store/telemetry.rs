//! Audit log and lifetime counters, resource samples, calibrations, and pressure stats.

use locktender_core::{BatchId, RunProfile, SlotWarmth, UnixSecs};
use locktender_resources::{ProfileCalibration, ResourceSampleInput, TelemetryPressureStats};
use locktender_tui::AuditCounters;
use rusqlite::params;

use super::SqliteStore;

impl SqliteStore {
    pub fn record_audit(
        &self,
        now: UnixSecs,
        kind: &str,
        batch_id: Option<BatchId>,
        count_val: usize,
        details: &str,
    ) -> anyhow::Result<()> {
        let mut stmt = self.conn.prepare_cached(
            "INSERT INTO audit_log (ts, kind, batch_id, count_val, details)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )?;
        stmt.execute(params![
            now as i64,
            kind,
            batch_id.map(|b| b as i64),
            count_val as i64,
            details
        ])?;
        Ok(())
    }

    /// Deletes audit and resource rows older than `cutoff` and flaky events older than
    /// `flaky_cutoff`, returning how many. Lifetime counters survive in `audit_rollup`, and the
    /// newest samples of every calibration bucket are kept however old they are.
    pub fn prune_telemetry(
        &self,
        cutoff: UnixSecs,
        flaky_cutoff: UnixSecs,
    ) -> anyhow::Result<usize> {
        // Short transactions: the daemon writes to the same database meanwhile.
        const CHUNK: i64 = 5_000;
        let mut deleted = 0;
        loop {
            let tx = self.conn.unchecked_transaction()?;
            let last_id: Option<i64> = tx.query_row(
                "SELECT MAX(id) FROM (SELECT id FROM audit_log WHERE ts < ?1 ORDER BY id LIMIT ?2)",
                params![cutoff as i64, CHUNK],
                |row| row.get(0),
            )?;
            let Some(last_id) = last_id else { break };
            tx.execute(
                "INSERT INTO audit_rollup (kind, events, total)
                 SELECT kind, COUNT(*), COALESCE(SUM(count_val), 0) FROM audit_log
                 WHERE ts < ?1 AND id <= ?2 GROUP BY kind
                 ON CONFLICT(kind) DO UPDATE SET
                     events = events + excluded.events, total = total + excluded.total",
                params![cutoff as i64, last_id],
            )?;
            deleted += tx.execute(
                "DELETE FROM audit_log WHERE ts < ?1 AND id <= ?2",
                params![cutoff as i64, last_id],
            )?;
            tx.commit()?;
        }
        for (sql, cutoff) in [
            (
                "DELETE FROM resource_samples WHERE id IN (
                     SELECT id FROM (
                         SELECT id, ts, ROW_NUMBER() OVER (
                             PARTITION BY scope, profile, warmth, passed ORDER BY id DESC
                         ) AS newest
                         FROM resource_samples
                     ) WHERE newest > 50 AND ts < ?1 LIMIT ?2
                 )",
                cutoff,
            ),
            (
                "DELETE FROM flaky_events WHERE id IN (
                     SELECT id FROM flaky_events WHERE ts < ?1 LIMIT ?2
                 )",
                flaky_cutoff,
            ),
        ] {
            loop {
                let n = self.conn.execute(sql, params![cutoff as i64, CHUNK])?;
                deleted += n;
                if n < CHUNK as usize {
                    break;
                }
            }
        }
        Ok(deleted)
    }

    pub fn read_counters(&self) -> anyhow::Result<AuditCounters> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT kind, SUM(events), SUM(total) FROM (
                 SELECT kind, COUNT(*) AS events, COALESCE(SUM(count_val), 0) AS total
                 FROM audit_log GROUP BY kind
                 UNION ALL
                 SELECT kind, events, total FROM audit_rollup
             ) GROUP BY kind",
        )?;
        let rows = stmt.query_map([], |row| {
            let kind: String = row.get(0)?;
            let rows_cnt: i64 = row.get(1)?;
            let sum_val: i64 = row.get(2)?;
            Ok((kind, rows_cnt as u64, sum_val as u64))
        })?;

        let mut c = AuditCounters::default();
        for r in rows {
            let (kind, cnt, sum_val) = r?;
            match kind.as_str() {
                "batch_landed" => {
                    c.batches_landed = cnt;
                    c.prs_landed = sum_val;
                }
                "pr_rejected_conflict" => c.prs_rejected_conflict = cnt,
                "pr_rejected_ci" => c.prs_rejected_ci = cnt,
                "conflict_auto_resolved" | "open_pr_auto_synced" => {
                    c.conflicts_auto_resolved += sum_val;
                }
                "slot_started_full" | "slot_started" => c.full_runs_started += cnt,
                "slot_started_fast" => c.fast_runs_started += cnt,
                "slot_cancelled" => c.slot_runs_cancelled = cnt,
                _ => {}
            }
        }
        Ok(c)
    }

    pub fn record_resource_sample(&self, sample: &ResourceSampleInput) -> anyhow::Result<()> {
        let profile_str = match sample.profile {
            RunProfile::Full => "full",
            RunProfile::Fast => "fast",
        };
        let scope_str = sample.scope.as_deref().unwrap_or("");
        let mut stmt = self.conn.prepare_cached(
            "INSERT INTO resource_samples (
                 ts, batch_id, slot_id, profile, warmth, scope, passed, duration_secs,
                 peak_pgid_rss_mb, effective_peak_ram_mb, peak_load1, peak_cpu_psi_pct, allocated_cores
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        )?;
        stmt.execute(params![
            sample.ts as i64,
            sample.batch_id as i64,
            sample.slot_id as i64,
            profile_str,
            sample.warmth.as_str(),
            scope_str,
            i64::from(sample.passed),
            sample.duration_secs as i64,
            sample.peak_pgid_rss_mb as i64,
            sample.effective_peak_ram_mb as i64,
            sample.peak_load1,
            sample.peak_cpu_psi_pct,
            sample.allocated_cores as i64,
        ])?;
        Ok(())
    }

    /// Computes empirical `P95` RAM, median/P95 duration, and `P95` load strictly partitioned
    /// by `(scope, RunProfile, SlotWarmth)` over up to the 50 most recent completed green runs per bucket
    /// so lightweight scoped runs never pollute global `Full` calibration (F7).
    pub fn load_resource_calibrations(&self) -> anyhow::Result<Vec<ProfileCalibration>> {
        let mut scopes = Vec::new();
        {
            let mut scope_stmt = self.conn.prepare_cached(
                "SELECT DISTINCT scope FROM resource_samples WHERE passed = 1 ORDER BY scope ASC",
            )?;
            let rows = scope_stmt.query_map([], |row| row.get::<_, String>(0))?;
            for r in rows {
                scopes.push(r?);
            }
        }
        let mut out = Vec::new();
        for scope_str in scopes {
            let scope_opt = (!scope_str.is_empty()).then(|| scope_str.clone());
            for (profile, profile_str) in [(RunProfile::Full, "full"), (RunProfile::Fast, "fast")] {
                for warmth in [SlotWarmth::Cold, SlotWarmth::Warm] {
                    let mut stmt = self.conn.prepare_cached(
                        "SELECT duration_secs, effective_peak_ram_mb, peak_pgid_rss_mb, peak_load1
                         FROM resource_samples
                         WHERE scope = ?1 AND profile = ?2 AND warmth = ?3 AND passed = 1
                         ORDER BY id DESC
                         LIMIT 50",
                    )?;
                    let rows =
                        stmt.query_map(params![&scope_str, profile_str, warmth.as_str()], |row| {
                            let dur: i64 = row.get(0)?;
                            let ram: i64 = row.get(1)?;
                            let pgid_rss: i64 = row.get(2)?;
                            let load: f64 = row.get(3)?;
                            Ok((
                                dur.max(0) as u64,
                                ram.max(0) as u64,
                                pgid_rss.max(0) as u64,
                                load.max(0.0),
                            ))
                        })?;

                    let mut durs = Vec::new();
                    let mut rams = Vec::new();
                    let mut pgid_rams = Vec::new();
                    let mut loads = Vec::new();
                    for r in rows {
                        let (d, m, p, l) = r?;
                        durs.push(d);
                        rams.push(m);
                        pgid_rams.push(p);
                        loads.push(l);
                    }
                    if rams.is_empty() {
                        continue;
                    }
                    durs.sort_unstable();
                    rams.sort_unstable();
                    pgid_rams.sort_unstable();
                    loads.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

                    let samples = rams.len();
                    let p95_idx = ((samples * 95).div_ceil(100))
                        .saturating_sub(1)
                        .min(samples - 1);
                    let med_idx = samples / 2;

                    out.push(ProfileCalibration {
                        profile,
                        warmth,
                        scope: scope_opt.clone(),
                        samples,
                        p95_ram_mb: rams[p95_idx],
                        p95_pgid_rss_mb: pgid_rams[p95_idx],
                        median_duration_secs: durs[med_idx],
                        p95_duration_secs: durs[p95_idx],
                        p95_load1: loads[p95_idx],
                    });
                }
            }
        }
        Ok(out)
    }

    /// Aggregates recent `Full` slot run CPU load, PSI pressure, and high-load `try-0` failures
    /// (across both passed and failed attempts) so `ConfigAdvisor` detects oversubscription & under-utilization.
    pub fn load_telemetry_pressure_stats(
        &self,
        total_cores: u32,
        max_cpu_pressure_pct: f64,
    ) -> anyhow::Result<TelemetryPressureStats> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT passed, peak_load1, peak_cpu_psi_pct
             FROM resource_samples
             WHERE profile = 'full'
             ORDER BY id DESC
             LIMIT 20",
        )?;
        let rows = stmt.query_map([], |row| {
            let passed: i64 = row.get(0)?;
            let load1: f64 = row.get(1)?;
            let psi: f64 = row.get(2)?;
            Ok((passed != 0, load1.max(0.0), psi.max(0.0)))
        })?;

        let mut loads = Vec::new();
        let mut psis = Vec::new();
        let mut high_load_failed_runs = 0usize;
        let load_ceil = (total_cores.max(1) as f64) * 1.25;

        for r in rows {
            let (passed, l, p) = r?;
            if !passed && (l > load_ceil || p > max_cpu_pressure_pct) {
                high_load_failed_runs += 1;
            }
            loads.push(l);
            psis.push(p);
        }

        if loads.is_empty() {
            return Ok(TelemetryPressureStats::default());
        }

        loads.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        psis.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let n = loads.len();
        let p95_idx = ((n * 95).div_ceil(100)).saturating_sub(1).min(n - 1);

        let high_load_flakes: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM (
                 SELECT host_load1 FROM flaky_events
                 WHERE kind = 'proven_flake'
                 ORDER BY id DESC LIMIT 20
             ) WHERE host_load1 > ?1",
            params![total_cores.max(1) as f64],
            |r| r.get(0),
        )?;

        Ok(TelemetryPressureStats {
            recent_full_runs: n,
            p95_all_load1: loads[p95_idx],
            p95_all_cpu_psi_pct: psis[p95_idx],
            high_load_failed_runs,
            high_load_proven_flakes: high_load_flakes.max(0) as usize,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn pruning_keeps_lifetime_counters_and_calibration_samples() {
        let tmp = TempDir::new().unwrap();
        let store = SqliteStore::open(&tmp.path().join("state.db")).unwrap();
        for ts in [10, 20, 1_000] {
            store
                .record_audit(ts, "batch_landed", Some(ts), 3, "")
                .unwrap();
        }
        for ts in 1..=60 {
            store
                .record_resource_sample(&ResourceSampleInput {
                    ts,
                    batch_id: ts,
                    slot_id: 0,
                    profile: RunProfile::Full,
                    warmth: SlotWarmth::Warm,
                    scope: None,
                    passed: true,
                    duration_secs: 100 + ts,
                    peak_pgid_rss_mb: 1,
                    effective_peak_ram_mb: 1,
                    peak_load1: 1.0,
                    peak_cpu_psi_pct: 1.0,
                    allocated_cores: 1,
                })
                .unwrap();
        }
        let counters = || {
            let c = store.read_counters().unwrap();
            (c.batches_landed, c.prs_landed)
        };
        assert_eq!(counters(), (3, 9));
        let calibrations = store.load_resource_calibrations().unwrap();

        assert_eq!(store.prune_telemetry(500, 500).unwrap(), 2 + 10);
        assert_eq!(counters(), (3, 9));
        assert_eq!(store.load_resource_calibrations().unwrap(), calibrations);
        // A second pass merges into the rollup instead of replacing it.
        assert_eq!(store.prune_telemetry(2_000, 2_000).unwrap(), 1);
        assert_eq!(counters(), (3, 9));
    }
}
