//! Flaky test records, cross-batch main flakes, and their quarantine lifecycle.

use std::collections::BTreeSet;

use anyhow::Context;
use locktender_core::{BatchId, RunProfile, SlotId, SlotWarmth, UnixSecs};
use rusqlite::{OptionalExtension, params};

use super::SqliteStore;
use crate::config::FlakyConfig;
use crate::flaky::{
    FlakySummaryView, FlakyTestRecord, MainFlakeRecord, is_quarantinable_test_id,
    pr_touches_failing_test, select_pairwise_disjoint_batches,
};

#[derive(Debug, Clone)]
pub struct FlakeBatchContext {
    pub batch_id: BatchId,
    pub slot_id: SlotId,
    pub profile: RunProfile,
    pub commit_sha: String,
    pub branches: Vec<String>,
    pub warmth: SlotWarmth,
    pub host_load1: f64,
    pub log_path: Option<String>,
}

impl SqliteStore {
    fn map_flaky_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<FlakyTestRecord> {
        let warmth_raw: String = row.get(8)?;
        let warmth = if warmth_raw == "cold" {
            SlotWarmth::Cold
        } else {
            SlotWarmth::Warm
        };
        Ok(FlakyTestRecord {
            test_id: row.get(0)?,
            status: row.get(1)?,
            total_flakes: row.get::<_, i64>(2)?.max(0) as u64,
            quarantine_hits: row.get::<_, i64>(3)?.max(0) as u64,
            consecutive_clean_batches: row.get::<_, i64>(4)?.max(0) as u32,
            first_seen_at: row.get::<_, i64>(5)?.max(0) as UnixSecs,
            last_flake_at: row.get::<_, i64>(6)?.max(0) as UnixSecs,
            last_load1: row.get(7)?,
            last_warmth: warmth,
            last_log_path: row.get(9)?,
            quarantined_at: row.get::<_, Option<i64>>(10)?.map(|v| v.max(0) as UnixSecs),
            expires_at: row.get::<_, Option<i64>>(11)?.map(|v| v.max(0) as UnixSecs),
            reason: row.get(12)?,
            plugin_notified_at: row.get::<_, Option<i64>>(13)?.map(|v| v.max(0) as UnixSecs),
        })
    }

    pub fn get_flaky_test(&self, test_id: &str) -> anyhow::Result<Option<FlakyTestRecord>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT test_id, status, total_flakes, quarantine_hits, consecutive_clean_batches,
                    first_seen_at, last_flake_at, last_load1, last_warmth, last_log_path,
                    quarantined_at, expires_at, reason, plugin_notified_at
             FROM flaky_tests WHERE test_id = ?1",
        )?;
        Ok(stmt
            .query_row(params![test_id], Self::map_flaky_row)
            .optional()?)
    }

    pub fn list_flaky_tests(&self, limit: usize) -> anyhow::Result<Vec<FlakyTestRecord>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT test_id, status, total_flakes, quarantine_hits, consecutive_clean_batches,
                    first_seen_at, last_flake_at, last_load1, last_warmth, last_log_path,
                    quarantined_at, expires_at, reason, plugin_notified_at
             FROM flaky_tests
             ORDER BY CASE status WHEN 'quarantined' THEN 0 WHEN 'observed' THEN 1 ELSE 2 END ASC,
                      last_flake_at DESC
             LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit as i64], Self::map_flaky_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    fn map_main_flake_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<MainFlakeRecord> {
        let batch_ids_raw: String = row.get(3)?;
        let branches_raw: String = row.get(4)?;
        let batch_ids: Vec<BatchId> = serde_json::from_str(&batch_ids_raw).unwrap_or_default();
        let branches: Vec<String> = serde_json::from_str(&branches_raw).unwrap_or_default();
        Ok(MainFlakeRecord {
            test_id: row.get(0)?,
            status: row.get(1)?,
            distinct_batches: row.get::<_, i64>(2)?.max(0) as usize,
            batch_ids,
            branches,
            first_seen_at: row.get::<_, i64>(5)?.max(0) as UnixSecs,
            last_seen_at: row.get::<_, i64>(6)?.max(0) as UnixSecs,
            last_notified_count: row.get::<_, i64>(7)?.max(0) as usize,
            quarantined_until: row.get::<_, Option<i64>>(8)?.map(|v| v.max(0) as UnixSecs),
            last_log_excerpt: row.get(9)?,
            last_log_path: row.get(10)?,
            resolved_reason: row.get(11)?,
        })
    }

    pub fn get_main_flake(&self, test_id: &str) -> anyhow::Result<Option<MainFlakeRecord>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT test_id, status, distinct_batches, batch_ids_json, branches_json,
                    first_seen_at, last_seen_at, last_notified_count, quarantined_until,
                    last_log_excerpt, last_log_path, resolved_reason
             FROM main_flakes WHERE test_id = ?1",
        )?;
        Ok(stmt
            .query_row(params![test_id], Self::map_main_flake_row)
            .optional()?)
    }

    pub fn list_active_main_flakes(&self) -> anyhow::Result<Vec<MainFlakeRecord>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT test_id, status, distinct_batches, batch_ids_json, branches_json,
                    first_seen_at, last_seen_at, last_notified_count, quarantined_until,
                    last_log_excerpt, last_log_path, resolved_reason
             FROM main_flakes
             WHERE status IN ('active', 'quarantined')
             ORDER BY distinct_batches DESC, last_seen_at DESC",
        )?;
        let rows = stmt.query_map([], Self::map_main_flake_row)?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r?);
        }
        Ok(out)
    }

    /// Expires opt-in temporary `main-flake` quarantines whose TTL elapsed, returning every
    /// transitioned record so `Orchestrator` emits an explicit quarantine-end notification (never silent).
    pub fn expire_main_flake_quarantines(
        &self,
        now: UnixSecs,
    ) -> anyhow::Result<Vec<MainFlakeRecord>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT test_id, status, distinct_batches, batch_ids_json, branches_json,
                    first_seen_at, last_seen_at, last_notified_count, quarantined_until,
                    last_log_excerpt, last_log_path, resolved_reason
             FROM main_flakes
             WHERE status = 'quarantined' AND quarantined_until IS NOT NULL AND quarantined_until <= ?1",
        )?;
        let rows = stmt.query_map(params![now as i64], Self::map_main_flake_row)?;
        let mut expired = Vec::new();
        for r in rows {
            expired.push(r?);
        }
        if !expired.is_empty() {
            self.conn.execute(
                "UPDATE main_flakes
                 SET status = 'active', quarantined_until = NULL, resolved_reason = 'quarantine_ttl_expired'
                 WHERE status = 'quarantined' AND quarantined_until IS NOT NULL AND quarantined_until <= ?1",
                params![now as i64],
            )?;
        }
        Ok(expired)
    }

    /// Expires any `quarantined` rows whose TTL elapsed and returns the active quarantined test IDs
    /// (combining intra-SHA `flaky_tests` quarantines and opt-in `main_flakes` temporary quarantines).
    pub fn expire_and_list_active_quarantined(&self, now: UnixSecs) -> anyhow::Result<Vec<String>> {
        self.conn.execute(
            "UPDATE flaky_tests
             SET status = 'resolved', reason = 'ttl_expired', consecutive_clean_batches = 0
             WHERE status = 'quarantined' AND expires_at IS NOT NULL AND expires_at <= ?1",
            params![now as i64],
        )?;
        let mut set = BTreeSet::new();
        {
            let mut stmt = self.conn.prepare_cached(
                "SELECT test_id FROM flaky_tests WHERE status = 'quarantined' ORDER BY test_id ASC",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            for r in rows {
                let id = r?;
                if is_quarantinable_test_id(&id) {
                    set.insert(id);
                }
            }
        }
        {
            let mut stmt = self.conn.prepare_cached(
                "SELECT test_id FROM main_flakes
                 WHERE status = 'quarantined' AND (quarantined_until IS NULL OR quarantined_until > ?1)
                 ORDER BY test_id ASC",
            )?;
            let rows = stmt.query_map(params![now as i64], |row| row.get::<_, String>(0))?;
            for r in rows {
                let id = r?;
                if is_quarantinable_test_id(&id) {
                    set.insert(id);
                }
            }
        }
        Ok(set.into_iter().collect())
    }

    pub fn flaky_summary(&self, now: UnixSecs) -> anyhow::Result<FlakySummaryView> {
        let quarantined_tests = self.expire_and_list_active_quarantined(now)?;
        let active_main_flakes = self.list_active_main_flakes()?;
        let observed_count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM flaky_tests WHERE status = 'observed'",
            [],
            |r| r.get(0),
        )?;
        let saved_retries: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(quarantine_hits), 0) FROM flaky_tests",
            [],
            |r| r.get(0),
        )?;
        Ok(FlakySummaryView {
            quarantined_count: quarantined_tests.len(),
            observed_count: observed_count.max(0) as usize,
            saved_retries: saved_retries.max(0) as u64,
            quarantined_tests,
            active_main_flakes,
        })
    }

    /// Records untouched failed test IDs for a batch attempt, runs pairwise-disjoint cross-batch
    /// `main-flake` detection over `cfg.main_flake_window_hours`, and returns:
    /// `(all_active_main_flake_ids, main_flakes_whose_count_grew_and_need_notification)`.
    pub fn record_untouched_failures_and_detect_main_flakes(
        &self,
        now: UnixSecs,
        cfg: &FlakyConfig,
        ctx: &FlakeBatchContext,
        untouched_failures: &[(String, Option<String>)],
    ) -> anyhow::Result<(BTreeSet<String>, Vec<MainFlakeRecord>)> {
        let mut active_ids: BTreeSet<String> = self
            .list_active_main_flakes()?
            .into_iter()
            .map(|m| m.test_id)
            .collect();
        if !cfg.main_flake_enabled || ctx.branches.is_empty() {
            return Ok((active_ids, Vec::new()));
        }

        let branches_json = serde_json::to_string(&ctx.branches)?;
        let window_start = now.saturating_sub(cfg.main_flake_window_hours.max(1) * 3600);
        let threshold = cfg.main_flake_batch_threshold.max(2);
        let ttl_secs = cfg.main_flake_quarantine_ttl_hours.max(1) * 3600;
        let mut alertable = Vec::new();

        for (test_id, excerpt) in untouched_failures {
            if !is_quarantinable_test_id(test_id) {
                continue;
            }
            self.conn.execute(
                "INSERT INTO flaky_events (
                     ts, kind, test_id, stage, batch_id, slot_id, commit_sha, branches, warmth, host_load1, log_path, excerpt
                 ) VALUES (?1, 'untouched_batch_fail', ?2, NULL, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    now as i64,
                    test_id,
                    ctx.batch_id as i64,
                    ctx.slot_id as i64,
                    &ctx.commit_sha,
                    &branches_json,
                    ctx.warmth.as_str(),
                    ctx.host_load1,
                    ctx.log_path.as_deref(),
                    excerpt.as_deref(),
                ],
            )?;

            let mut stmt = self.conn.prepare_cached(
                "SELECT batch_id, branches FROM flaky_events
                 WHERE kind = 'untouched_batch_fail' AND test_id = ?1 AND ts >= ?2
                 ORDER BY id ASC",
            )?;
            let rows = stmt.query_map(params![test_id, window_start as i64], |r| {
                let bid: Option<i64> = r.get(0)?;
                let br_raw: String = r.get(1)?;
                Ok((bid.unwrap_or(0).max(0) as BatchId, br_raw))
            })?;
            let mut attempts = Vec::new();
            for r in rows {
                let (bid, br_raw) = r?;
                let parsed_branches: Vec<String> =
                    serde_json::from_str(&br_raw).unwrap_or_else(|_| {
                        br_raw
                            .split(',')
                            .map(|s| s.trim().to_owned())
                            .filter(|s| !s.is_empty())
                            .collect()
                    });
                attempts.push((bid, parsed_branches));
            }

            let disjoint = select_pairwise_disjoint_batches(&attempts);
            if disjoint.len() < threshold {
                continue;
            }

            let batch_ids: Vec<BatchId> = disjoint.iter().map(|(b, _)| *b).collect();
            let mut union_branches = Vec::new();
            for (_, brs) in &disjoint {
                for b in brs {
                    if !union_branches.contains(b) {
                        union_branches.push(b.clone());
                    }
                }
            }
            let existing = self.get_main_flake(test_id)?;
            let was_active = existing
                .as_ref()
                .is_some_and(|e| e.status == "active" || e.status == "quarantined");
            let was_quarantined = existing.as_ref().is_some_and(|e| e.status == "quarantined");
            let prev_notified = if was_active {
                existing.as_ref().map_or(0, |e| e.last_notified_count)
            } else {
                0
            };
            let first_seen = if was_active {
                existing.as_ref().map_or(now, |e| e.first_seen_at)
            } else {
                now
            };
            let next_status = if cfg.main_flake_auto_quarantine || was_quarantined {
                "quarantined"
            } else {
                "active"
            };
            let q_until = if cfg.main_flake_auto_quarantine && !was_quarantined {
                Some((now + ttl_secs) as i64)
            } else if was_quarantined {
                existing
                    .as_ref()
                    .and_then(|e| e.quarantined_until.map(|v| v as i64))
            } else {
                None
            };

            self.conn.execute(
                "INSERT INTO main_flakes (
                     test_id, status, distinct_batches, batch_ids_json, branches_json,
                     first_seen_at, last_seen_at, last_notified_count, quarantined_until,
                     last_log_excerpt, last_log_path, resolved_reason
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, NULL)
                 ON CONFLICT(test_id) DO UPDATE SET
                     status = excluded.status,
                     distinct_batches = excluded.distinct_batches,
                     batch_ids_json = excluded.batch_ids_json,
                     branches_json = excluded.branches_json,
                     first_seen_at = excluded.first_seen_at,
                     last_seen_at = excluded.last_seen_at,
                     last_notified_count = excluded.last_notified_count,
                     quarantined_until = excluded.quarantined_until,
                     last_log_excerpt = COALESCE(excluded.last_log_excerpt, main_flakes.last_log_excerpt),
                     last_log_path = COALESCE(excluded.last_log_path, main_flakes.last_log_path),
                     resolved_reason = NULL",
                params![
                    test_id,
                    next_status,
                    disjoint.len() as i64,
                    serde_json::to_string(&batch_ids)?,
                    serde_json::to_string(&union_branches)?,
                    first_seen as i64,
                    now as i64,
                    prev_notified as i64,
                    q_until,
                    excerpt.as_deref(),
                    ctx.log_path.as_deref(),
                ],
            )?;

            active_ids.insert(test_id.clone());
            if disjoint.len() > prev_notified
                && let Some(rec) = self.get_main_flake(test_id)?
            {
                alertable.push(rec);
            }
        }

        Ok((active_ids, alertable))
    }

    pub fn mark_main_flake_notified(
        &self,
        test_id: &str,
        notified_count: usize,
    ) -> anyhow::Result<()> {
        self.conn.execute(
            "UPDATE main_flakes
             SET last_notified_count = MAX(last_notified_count, ?1)
             WHERE test_id = ?2",
            params![notified_count as i64, test_id],
        )?;
        Ok(())
    }

    /// Resolves any active or temporarily quarantined `main-flake`s whose test files or module paths
    /// were modified by a newly landed batch diff, returning `(resolved_record, was_quarantined)`
    /// so `Orchestrator` emits explicit resolution / quarantine-end notifications.
    pub fn resolve_main_flakes_touched_by_diff(
        &self,
        now: UnixSecs,
        changed_files: &BTreeSet<String>,
        landed_branches: &[String],
    ) -> anyhow::Result<Vec<(MainFlakeRecord, bool)>> {
        if changed_files.is_empty() {
            return Ok(Vec::new());
        }
        let active = self.list_active_main_flakes()?;
        let mut resolved_out = Vec::new();
        let reason = format!("fix landed in {}", landed_branches.join(", "));
        for mut mf in active {
            if pr_touches_failing_test(&mf.test_id, changed_files) {
                let was_quarantined = mf.status == "quarantined";
                self.conn.execute(
                    "UPDATE main_flakes
                     SET status = 'resolved', quarantined_until = NULL, resolved_reason = ?1, last_seen_at = ?2
                     WHERE test_id = ?3",
                    params![&reason, now as i64, &mf.test_id],
                )?;
                // Also clear past untouched_batch_fail events before `now` so a future regression starts clean!
                let _ = self.conn.execute(
                    "DELETE FROM flaky_events WHERE kind = 'untouched_batch_fail' AND test_id = ?1",
                    params![&mf.test_id],
                );
                let _ = self.conn.execute(
                    "UPDATE flaky_tests SET status = 'resolved', reason = ?1, expires_at = NULL WHERE test_id = ?2",
                    params![&reason, &mf.test_id],
                );
                mf.status = "resolved".into();
                mf.quarantined_until = None;
                mf.resolved_reason = Some(reason.clone());
                resolved_out.push((mf, was_quarantined));
            }
        }
        Ok(resolved_out)
    }

    /// Records proven flakes (`attempt 0 FAIL` + `attempt >= 1 PASS` on identical `commit_sha`)
    /// and returns any tests that newly crossed `quarantine_threshold` into `quarantined`.
    pub fn record_proven_flakes(
        &self,
        now: UnixSecs,
        cfg: &FlakyConfig,
        ctx: &FlakeBatchContext,
        failed_tests: &[String],
        stage: Option<&str>,
    ) -> anyhow::Result<Vec<FlakyTestRecord>> {
        let _ = self.expire_and_list_active_quarantined(now)?;
        let branches_str = ctx.branches.join(", ");
        let window_start = now.saturating_sub(cfg.window_hours.max(1) * 3600);
        let ttl_secs = cfg.quarantine_ttl_hours.max(1) * 3600;
        let threshold = cfg.quarantine_threshold.max(1);
        let mut newly_quarantined = Vec::new();

        for test_id in failed_tests {
            self.conn.execute(
                "INSERT INTO flaky_events (
                     ts, kind, test_id, stage, batch_id, slot_id, commit_sha, branches, warmth, host_load1, log_path
                 ) VALUES (?1, 'proven_flake', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    now as i64,
                    test_id,
                    stage,
                    ctx.batch_id as i64,
                    ctx.slot_id as i64,
                    &ctx.commit_sha,
                    &branches_str,
                    ctx.warmth.as_str(),
                    ctx.host_load1,
                    ctx.log_path.as_deref(),
                ],
            )?;

            let window_flakes: i64 = self.conn.query_row(
                "SELECT COUNT(*) FROM flaky_events
                 WHERE test_id = ?1 AND kind IN ('proven_flake', 'quarantine_hit') AND ts >= ?2",
                params![test_id, window_start as i64],
                |r| r.get(0),
            )?;

            let existing = self.get_flaky_test(test_id)?;
            let was_quarantined = existing.as_ref().is_some_and(|e| e.status == "quarantined");

            let should_quarantine = cfg.enabled
                && is_quarantinable_test_id(test_id)
                && (window_flakes as u32) >= threshold;

            let next_status = if was_quarantined || should_quarantine {
                "quarantined"
            } else {
                "observed"
            };
            let q_at = if !was_quarantined && should_quarantine {
                Some(now as i64)
            } else {
                existing
                    .as_ref()
                    .and_then(|e| e.quarantined_at.map(|v| v as i64))
            };
            let exp_at = if !was_quarantined && should_quarantine {
                Some((now + ttl_secs) as i64)
            } else {
                existing
                    .as_ref()
                    .and_then(|e| e.expires_at.map(|v| v as i64))
            };
            let reason = if !was_quarantined && should_quarantine {
                Some(format!(
                    "auto: {} proven flakes in {}h (load1={:.1}, {})",
                    window_flakes,
                    cfg.window_hours,
                    ctx.host_load1,
                    ctx.warmth.as_str()
                ))
            } else {
                existing.as_ref().and_then(|e| e.reason.clone())
            };
            let plugin_notified = if !was_quarantined && should_quarantine {
                None
            } else {
                existing
                    .as_ref()
                    .and_then(|e| e.plugin_notified_at.map(|v| v as i64))
            };

            self.conn.execute(
                "INSERT INTO flaky_tests (
                     test_id, status, total_flakes, quarantine_hits, consecutive_clean_batches,
                     first_seen_at, last_flake_at, last_load1, last_warmth, last_log_path,
                     quarantined_at, expires_at, reason, plugin_notified_at
                 ) VALUES (?1, ?2, 1, 0, 0, ?3, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT(test_id) DO UPDATE SET
                     status = excluded.status,
                     total_flakes = flaky_tests.total_flakes + 1,
                     consecutive_clean_batches = 0,
                     last_flake_at = excluded.last_flake_at,
                     last_load1 = excluded.last_load1,
                     last_warmth = excluded.last_warmth,
                     last_log_path = COALESCE(excluded.last_log_path, flaky_tests.last_log_path),
                     quarantined_at = excluded.quarantined_at,
                     expires_at = excluded.expires_at,
                     reason = excluded.reason,
                     plugin_notified_at = excluded.plugin_notified_at",
                params![
                    test_id,
                    next_status,
                    now as i64,
                    ctx.host_load1,
                    ctx.warmth.as_str(),
                    ctx.log_path.as_deref(),
                    q_at,
                    exp_at,
                    reason.as_deref(),
                    plugin_notified,
                ],
            )?;

            if !was_quarantined
                && should_quarantine
                && let Some(rec) = self.get_flaky_test(test_id)?
            {
                newly_quarantined.push(rec);
            }
        }

        Ok(newly_quarantined)
    }

    /// Updates quarantine hit counters (`[locktender:quarantine-hit]`) and increments clean streaks
    /// for active quarantined tests that passed without hits on a `Full` batch run.
    pub fn record_quarantine_hits_and_clean_pass(
        &self,
        now: UnixSecs,
        cfg: &FlakyConfig,
        ctx: &FlakeBatchContext,
        hit_tests: &[String],
    ) -> anyhow::Result<()> {
        let active_quarantined = self.expire_and_list_active_quarantined(now)?;
        let branches_str = ctx.branches.join(", ");

        for hit_id in hit_tests {
            self.conn.execute(
                "INSERT INTO flaky_events (
                     ts, kind, test_id, stage, batch_id, slot_id, commit_sha, branches, warmth, host_load1, log_path
                 ) VALUES (?1, 'quarantine_hit', ?2, NULL, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    now as i64,
                    hit_id,
                    ctx.batch_id as i64,
                    ctx.slot_id as i64,
                    &ctx.commit_sha,
                    &branches_str,
                    ctx.warmth.as_str(),
                    ctx.host_load1,
                    ctx.log_path.as_deref(),
                ],
            )?;
            self.conn.execute(
                "UPDATE flaky_tests
                 SET quarantine_hits = quarantine_hits + 1,
                     consecutive_clean_batches = 0,
                     last_flake_at = ?1,
                     last_load1 = ?2,
                     last_warmth = ?3,
                     last_log_path = COALESCE(?4, last_log_path)
                 WHERE test_id = ?5",
                params![
                    now as i64,
                    ctx.host_load1,
                    ctx.warmth.as_str(),
                    ctx.log_path.as_deref(),
                    hit_id,
                ],
            )?;
        }

        if ctx.profile == RunProfile::Full {
            for q_id in &active_quarantined {
                if hit_tests.iter().any(|h| h == q_id || h.contains(q_id)) {
                    continue;
                }
                self.conn.execute(
                    "UPDATE flaky_tests
                     SET consecutive_clean_batches = consecutive_clean_batches + 1
                     WHERE test_id = ?1 AND status = 'quarantined'",
                    params![q_id],
                )?;
                if cfg.auto_resolve_passes > 0 {
                    self.conn.execute(
                        "UPDATE flaky_tests
                         SET status = 'resolved', reason = 'auto_graduated_clean_streak'
                         WHERE test_id = ?1 AND status = 'quarantined' AND consecutive_clean_batches >= ?2",
                        params![q_id, i64::from(cfg.auto_resolve_passes)],
                    )?;
                }
            }
        }
        Ok(())
    }

    pub fn manual_quarantine_test(
        &self,
        test_id: &str,
        ttl_hours: u64,
        reason: &str,
        now: UnixSecs,
    ) -> anyhow::Result<FlakyTestRecord> {
        let exp = now + ttl_hours.max(1) * 3600;
        self.conn.execute(
            "INSERT INTO flaky_tests (
                 test_id, status, total_flakes, quarantine_hits, consecutive_clean_batches,
                 first_seen_at, last_flake_at, last_load1, last_warmth, last_log_path,
                 quarantined_at, expires_at, reason, plugin_notified_at
             ) VALUES (?1, 'quarantined', 0, 0, 0, ?2, ?2, 0.0, 'warm', NULL, ?2, ?3, ?4, NULL)
             ON CONFLICT(test_id) DO UPDATE SET
                 status = 'quarantined',
                 consecutive_clean_batches = 0,
                 quarantined_at = excluded.quarantined_at,
                 expires_at = excluded.expires_at,
                 reason = excluded.reason,
                 plugin_notified_at = NULL",
            params![test_id, now as i64, exp as i64, reason],
        )?;
        self.conn.execute(
            "INSERT INTO flaky_events (
                 ts, kind, test_id, stage, batch_id, slot_id, commit_sha, branches, warmth, host_load1, log_path
             ) VALUES (?1, 'manual_quarantine', ?2, NULL, NULL, NULL, NULL, 'cli', 'warm', 0.0, NULL)",
            params![now as i64, test_id],
        )?;
        self.get_flaky_test(test_id)?
            .context("flaky_tests row missing after manual_quarantine_test")
    }

    pub fn resolve_flaky_test(
        &self,
        test_id: &str,
        reason: &str,
        now: UnixSecs,
    ) -> anyhow::Result<bool> {
        let updated_flaky = self.conn.execute(
            "UPDATE flaky_tests
             SET status = 'resolved', reason = ?1, expires_at = NULL, consecutive_clean_batches = 0
             WHERE test_id = ?2",
            params![reason, test_id],
        )?;
        let updated_main = self.conn.execute(
            "UPDATE main_flakes
             SET status = 'resolved', quarantined_until = NULL, resolved_reason = ?1, last_seen_at = ?2
             WHERE test_id = ?3",
            params![reason, now as i64, test_id],
        )?;
        if updated_main > 0 {
            let _ = self.conn.execute(
                "DELETE FROM flaky_events WHERE kind = 'untouched_batch_fail' AND test_id = ?1",
                params![test_id],
            );
        }
        let updated = updated_flaky + updated_main;
        if updated > 0 {
            let _ = self.conn.execute(
                "INSERT INTO flaky_events (
                     ts, kind, test_id, stage, batch_id, slot_id, commit_sha, branches, warmth, host_load1, log_path
                 ) VALUES (?1, 'resolved', ?2, NULL, NULL, NULL, NULL, 'cli', 'warm', 0.0, NULL)",
                params![now as i64, test_id],
            );
        }
        Ok(updated > 0)
    }

    pub fn mark_flaky_plugin_notified(&self, test_id: &str, now: UnixSecs) -> anyhow::Result<()> {
        self.conn.execute(
            "UPDATE flaky_tests SET plugin_notified_at = ?1 WHERE test_id = ?2",
            params![now as i64, test_id],
        )?;
        Ok(())
    }
}
