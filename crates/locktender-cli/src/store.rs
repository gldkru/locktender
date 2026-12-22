//! SQLite WAL persistence for queue state, CLI priority overrides, and audit metrics.
//!
//! Uses `mmap`, in-memory temp tables, cached prepared statements, and dirty-state deduping
//! so idle 1-second daemon ticks issue zero disk writes.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use locktender_core::{
    BatchId, CommitSha, PrNumber, Priority, QueueState, RejectionReason, RunProfile, SlotId,
    SlotWarmth, UnixSecs,
};
pub use locktender_resources::{ProfileCalibration, ResourceSampleInput, TelemetryPressureStats};
pub use locktender_tui::{AuditCounters, BranchTicket};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::config::FlakyConfig;
use crate::flaky::{
    FlakySummaryView, FlakyTestRecord, MainFlakeRecord, is_quarantinable_test_id,
    pr_touches_failing_test, select_pairwise_disjoint_batches,
};
pub fn unix_now() -> UnixSecs {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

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

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AdvisorSentState {
    fingerprint: String,
    sent_at: UnixSecs,
}

pub struct SqliteStore {
    conn: Connection,
    last_saved_state_json: RefCell<Option<String>>,
}

impl SqliteStore {
    pub fn open(db_path: &Path) -> anyhow::Result<Self> {
        const CURRENT_SCHEMA_VERSION: i64 = 4;

        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        let conn = Connection::open(db_path)
            .with_context(|| format!("failed to open sqlite db {}", db_path.display()))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = 67108864;
             PRAGMA cache_size = -16000;
             PRAGMA busy_timeout = 5000;

             CREATE TABLE IF NOT EXISTS kv_state (
                 key TEXT PRIMARY KEY,
                 json_val TEXT NOT NULL,
                 updated_at INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS priority_overrides (
                 pr_number INTEGER PRIMARY KEY,
                 priority_json TEXT NOT NULL,
                 updated_at INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS audit_log (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 ts INTEGER NOT NULL,
                 kind TEXT NOT NULL,
                 batch_id INTEGER,
                 count_val INTEGER NOT NULL DEFAULT 0,
                 details TEXT NOT NULL
             );

             CREATE TABLE IF NOT EXISTS audit_rollup (
                 kind TEXT PRIMARY KEY,
                 events INTEGER NOT NULL,
                 total INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS branch_tickets (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 branch TEXT NOT NULL UNIQUE,
                 priority_json TEXT NOT NULL,
                 status TEXT NOT NULL,
                 head_sha TEXT,
                 rejection_detail TEXT,
                 author TEXT,
                 expected_head TEXT,
                 enqueued_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS resource_samples (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 ts INTEGER NOT NULL,
                 batch_id INTEGER NOT NULL,
                 slot_id INTEGER NOT NULL,
                 profile TEXT NOT NULL,
                 warmth TEXT NOT NULL,
                 scope TEXT NOT NULL DEFAULT '',
                 passed INTEGER NOT NULL,
                 duration_secs INTEGER NOT NULL,
                 peak_pgid_rss_mb INTEGER NOT NULL,
                 effective_peak_ram_mb INTEGER NOT NULL,
                 peak_load1 REAL NOT NULL,
                 peak_cpu_psi_pct REAL NOT NULL,
                 allocated_cores INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS flaky_tests (
                 test_id TEXT PRIMARY KEY,
                 status TEXT NOT NULL,
                 total_flakes INTEGER NOT NULL DEFAULT 0,
                 quarantine_hits INTEGER NOT NULL DEFAULT 0,
                 consecutive_clean_batches INTEGER NOT NULL DEFAULT 0,
                 first_seen_at INTEGER NOT NULL,
                 last_flake_at INTEGER NOT NULL,
                 last_load1 REAL NOT NULL DEFAULT 0.0,
                 last_warmth TEXT NOT NULL DEFAULT 'warm',
                 last_log_path TEXT,
                 quarantined_at INTEGER,
                 expires_at INTEGER,
                 reason TEXT,
                 plugin_notified_at INTEGER
             );

             CREATE TABLE IF NOT EXISTS flaky_events (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 ts INTEGER NOT NULL,
                 kind TEXT NOT NULL,
                 test_id TEXT NOT NULL,
                 stage TEXT,
                 batch_id INTEGER,
                 slot_id INTEGER,
                 commit_sha TEXT,
                 branches TEXT NOT NULL,
                 warmth TEXT NOT NULL,
                 host_load1 REAL NOT NULL,
                 log_path TEXT,
                 excerpt TEXT
             );

             CREATE TABLE IF NOT EXISTS main_flakes (
                 test_id TEXT PRIMARY KEY,
                 status TEXT NOT NULL,
                 distinct_batches INTEGER NOT NULL DEFAULT 0,
                 batch_ids_json TEXT NOT NULL DEFAULT '[]',
                 branches_json TEXT NOT NULL DEFAULT '[]',
                 first_seen_at INTEGER NOT NULL,
                 last_seen_at INTEGER NOT NULL,
                 last_notified_count INTEGER NOT NULL DEFAULT 0,
                 quarantined_until INTEGER,
                 last_log_excerpt TEXT,
                 last_log_path TEXT,
                 resolved_reason TEXT
             );",
        )?;

        let user_version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .context("failed to read SQLite PRAGMA user_version")?;
        if user_version < CURRENT_SCHEMA_VERSION {
            ensure_table_column(&conn, "branch_tickets", "author", "TEXT")?;
            ensure_table_column(&conn, "branch_tickets", "expected_head", "TEXT")?;
            ensure_table_column(&conn, "flaky_events", "excerpt", "TEXT")?;
            ensure_table_column(&conn, "flaky_tests", "plugin_notified_at", "INTEGER")?;
            ensure_table_column(
                &conn,
                "resource_samples",
                "scope",
                "TEXT NOT NULL DEFAULT ''",
            )?;
            if table_has_column(&conn, "flaky_tests", "orca_notified_at")? {
                conn.execute(
                    "UPDATE flaky_tests SET plugin_notified_at = orca_notified_at WHERE plugin_notified_at IS NULL;",
                    [],
                )
                .context("failed to backfill flaky_tests.plugin_notified_at")?;
            }
            conn.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)
                .context("failed to update SQLite PRAGMA user_version")?;
        }
        Ok(Self {
            conn,
            last_saved_state_json: RefCell::new(None),
        })
    }

    /// Persists `QueueState` only when serialized state actually changed since the last checkpoint.
    pub fn save_state(&self, state: &QueueState, now: UnixSecs) -> anyhow::Result<bool> {
        let json = serde_json::to_string(state)?;
        if self
            .last_saved_state_json
            .borrow()
            .as_deref()
            .is_some_and(|prev| prev == json)
        {
            return Ok(false);
        }

        let mut stmt = self.conn.prepare_cached(
            "INSERT INTO kv_state (key, json_val, updated_at)
             VALUES ('queue_state', ?1, ?2)
             ON CONFLICT(key) DO UPDATE SET json_val = excluded.json_val, updated_at = excluded.updated_at",
        )?;
        stmt.execute(params![&json, now as i64])?;
        *self.last_saved_state_json.borrow_mut() = Some(json);
        Ok(true)
    }

    pub fn load_state(&self) -> anyhow::Result<Option<QueueState>> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT json_val FROM kv_state WHERE key = 'queue_state'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(ref s) = raw {
            *self.last_saved_state_json.borrow_mut() = Some(s.clone());
        }
        raw.map(|s| serde_json::from_str(&s).context("corrupt queue_state JSON"))
            .transpose()
    }

    /// Restores persisted queue state on daemon boot, clearing transient OS process handles
    /// and interrupted in-flight assembly/push markers while preserving aging scores, bisection
    /// shards, and explicit `policy_held_lands` (`pre_land` deploy-freeze holds).
    pub fn load_for_daemon_boot(&self) -> anyhow::Result<QueueState> {
        let mut state = self.load_state()?.unwrap_or_default();
        for (_, aborted) in std::mem::take(&mut state.active_batches) {
            if aborted.is_bisect_shard {
                state.bisect_queue.push_front(aborted.prs);
            }
        }
        for (_, aborted_asm) in std::mem::take(&mut state.assembling) {
            if aborted_asm.is_bisect_shard {
                state.bisect_queue.push_front(aborted_asm.prs);
            }
        }
        state.landing_batches.clear();
        state.landing_batch_shas.clear();
        state.landing_started_at.clear();
        Ok(state)
    }

    pub fn set_priority_override(
        &self,
        pr: PrNumber,
        priority: Priority,
        now: UnixSecs,
    ) -> anyhow::Result<()> {
        let json = serde_json::to_string(&priority)?;
        let mut stmt = self.conn.prepare_cached(
            "INSERT INTO priority_overrides (pr_number, priority_json, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(pr_number) DO UPDATE SET priority_json = excluded.priority_json, updated_at = excluded.updated_at",
        )?;
        stmt.execute(params![pr as i64, json, now as i64])?;
        Ok(())
    }

    pub fn remove_priority_override(&self, pr: PrNumber) -> anyhow::Result<()> {
        let mut stmt = self
            .conn
            .prepare_cached("DELETE FROM priority_overrides WHERE pr_number = ?1")?;
        stmt.execute(params![pr as i64])?;
        Ok(())
    }

    pub fn list_priority_overrides(&self) -> anyhow::Result<BTreeMap<PrNumber, Priority>> {
        let mut stmt = self
            .conn
            .prepare_cached("SELECT pr_number, priority_json FROM priority_overrides")?;
        let rows = stmt.query_map([], |row| {
            let pr: i64 = row.get(0)?;
            let raw: String = row.get(1)?;
            Ok((pr as u64, raw))
        })?;
        let mut out = BTreeMap::new();
        for row in rows {
            let (pr, raw) = row?;
            if let Ok(prio) = serde_json::from_str::<Priority>(&raw) {
                out.insert(pr, prio);
            }
        }
        Ok(out)
    }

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

    /// Enqueues or re-queues a Git branch ticket (`forge = "git"` mode), returning its numeric ticket ID.
    pub fn enqueue_branch(
        &self,
        branch: &str,
        priority: Priority,
        now: UnixSecs,
    ) -> anyhow::Result<PrNumber> {
        self.enqueue_branch_with_author(branch, priority, None, now)
    }

    pub fn enqueue_branch_with_author(
        &self,
        branch: &str,
        priority: Priority,
        author: Option<&str>,
        now: UnixSecs,
    ) -> anyhow::Result<PrNumber> {
        self.enqueue_branch_at(branch, priority, author, None, now)
    }

    /// `expected_head` pins the ticket to that commit: it is rejected instead of landing any
    /// other head. Reprioritizing a queued ticket without a head keeps its pin.
    pub fn enqueue_branch_at(
        &self,
        branch: &str,
        priority: Priority,
        author: Option<&str>,
        expected_head: Option<&CommitSha>,
        now: UnixSecs,
    ) -> anyhow::Result<PrNumber> {
        let prio_json = serde_json::to_string(&priority)?;
        let author_clean = author.map(str::trim).filter(|s| !s.is_empty());
        self.conn.execute(
            "INSERT INTO branch_tickets (branch, priority_json, status, head_sha, rejection_detail, author, expected_head, enqueued_at, updated_at)
             VALUES (?1, ?2, 'queued', NULL, NULL, ?3, ?5, ?4, ?4)
             ON CONFLICT(branch) DO UPDATE SET
                 priority_json = excluded.priority_json,
                 status = 'queued',
                 head_sha = NULL,
                 rejection_detail = NULL,
                 author = COALESCE(excluded.author, branch_tickets.author),
                 expected_head = CASE WHEN branch_tickets.status = 'queued' THEN COALESCE(excluded.expected_head, branch_tickets.expected_head) ELSE excluded.expected_head END,
                 enqueued_at = CASE WHEN branch_tickets.status = 'queued' THEN branch_tickets.enqueued_at ELSE excluded.enqueued_at END,
                 updated_at = excluded.updated_at",
            params![
                branch,
                prio_json,
                author_clean,
                now as i64,
                expected_head.map(CommitSha::as_str)
            ],
        )?;
        let id: i64 = self.conn.query_row(
            "SELECT id FROM branch_tickets WHERE branch = ?1",
            params![branch],
            |row| row.get(0),
        )?;
        Ok(id as PrNumber)
    }

    pub fn dequeue_branch(&self, branch: &str) -> anyhow::Result<bool> {
        let n = self.conn.execute(
            "DELETE FROM branch_tickets WHERE branch = ?1",
            params![branch],
        )?;
        Ok(n > 0)
    }

    pub fn list_branch_tickets(
        &self,
        status_filter: Option<&str>,
        limit: usize,
    ) -> anyhow::Result<Vec<BranchTicket>> {
        let sql = if status_filter.is_some() {
            "SELECT id, branch, priority_json, status, head_sha, rejection_detail, enqueued_at, updated_at, author, expected_head
             FROM branch_tickets WHERE status = ?1 ORDER BY updated_at DESC, id ASC LIMIT ?2"
        } else {
            "SELECT id, branch, priority_json, status, head_sha, rejection_detail, enqueued_at, updated_at, author, expected_head
             FROM branch_tickets ORDER BY updated_at DESC, id DESC LIMIT ?1"
        };
        let mut stmt = self.conn.prepare_cached(sql)?;
        let parse_row = |row: &rusqlite::Row<'_>| -> rusqlite::Result<BranchTicket> {
            let id: i64 = row.get(0)?;
            let branch: String = row.get(1)?;
            let prio_raw: String = row.get(2)?;
            let status: String = row.get(3)?;
            let head_sha: Option<String> = row.get(4)?;
            let rejection_detail: Option<String> = row.get(5)?;
            let enqueued_at: i64 = row.get(6)?;
            let updated_at: i64 = row.get(7)?;
            let author: Option<String> = row.get(8)?;
            let expected_head: Option<String> = row.get(9)?;
            let priority = serde_json::from_str(&prio_raw).unwrap_or(Priority::P2);
            Ok(BranchTicket {
                id: id as PrNumber,
                branch,
                priority,
                status,
                head_sha,
                expected_head,
                rejection_detail,
                author,
                enqueued_at: enqueued_at as UnixSecs,
                updated_at: updated_at as UnixSecs,
            })
        };

        let mut out = Vec::new();
        if let Some(st) = status_filter {
            let rows = stmt.query_map(params![st, limit as i64], parse_row)?;
            for r in rows {
                out.push(r?);
            }
        } else {
            let rows = stmt.query_map(params![limit as i64], parse_row)?;
            for r in rows {
                out.push(r?);
            }
        }
        Ok(out)
    }

    pub fn mark_branches_merged(
        &self,
        ids: &[PrNumber],
        landed_tip: &CommitSha,
        now: UnixSecs,
    ) -> anyhow::Result<()> {
        let mut stmt = self.conn.prepare_cached(
            "UPDATE branch_tickets SET status = 'merged', head_sha = ?1, rejection_detail = NULL, updated_at = ?2 WHERE id = ?3",
        )?;
        for &id in ids {
            stmt.execute(params![landed_tip.as_str(), now as i64, id as i64])?;
        }
        Ok(())
    }

    pub fn mark_branch_rejected(
        &self,
        id: PrNumber,
        reason: &RejectionReason,
        now: UnixSecs,
    ) -> anyhow::Result<()> {
        let detail = match reason {
            RejectionReason::MergeConflict { conflicting_files } => {
                format!("conflict: {}", conflicting_files.join(", "))
            }
            RejectionReason::CiFailed { log_tail } => {
                format!("gate_failed:\n{}", log_tail.trim())
            }
        };
        let mut stmt = self.conn.prepare_cached(
            "UPDATE branch_tickets SET status = 'rejected', rejection_detail = ?1, updated_at = ?2 WHERE id = ?3",
        )?;
        stmt.execute(params![detail, now as i64, id as i64])?;
        Ok(())
    }

    /// Rejects a queued ticket whose branch moved off its pinned head. A ticket enqueued again
    /// meanwhile (new pin, or already settled) is left alone.
    pub fn reject_moved_branch(
        &self,
        id: PrNumber,
        expected_head: &CommitSha,
        actual_head: &CommitSha,
        now: UnixSecs,
    ) -> anyhow::Result<()> {
        self.conn.execute(
            "UPDATE branch_tickets SET status = 'rejected', rejection_detail = ?1, updated_at = ?2
             WHERE id = ?3 AND status = 'queued' AND expected_head = ?4",
            params![
                format!(
                    "head_moved: enqueued at {}, branch is at {}",
                    expected_head.as_str(),
                    actual_head.as_str()
                ),
                now as i64,
                id as i64,
                expected_head.as_str()
            ],
        )?;
        Ok(())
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

    pub fn should_emit_advisor_alert(
        &self,
        fingerprint: &str,
        now: UnixSecs,
        cooldown_secs: u64,
    ) -> anyhow::Result<bool> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT json_val FROM kv_state WHERE key = 'advisor_last_sent'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        let Some(json) = raw else {
            return Ok(true);
        };
        let Ok(prev) = serde_json::from_str::<AdvisorSentState>(&json) else {
            return Ok(true);
        };
        if prev.fingerprint != fingerprint {
            return Ok(true);
        }
        Ok(now.saturating_sub(prev.sent_at) >= cooldown_secs)
    }

    pub fn record_advisor_alert_sent(
        &self,
        fingerprint: &str,
        now: UnixSecs,
    ) -> anyhow::Result<()> {
        let payload = serde_json::to_string(&AdvisorSentState {
            fingerprint: fingerprint.to_owned(),
            sent_at: now,
        })?;
        self.conn.execute(
            "INSERT INTO kv_state (key, json_val, updated_at)
             VALUES ('advisor_last_sent', ?1, ?2)
             ON CONFLICT(key) DO UPDATE SET json_val = excluded.json_val, updated_at = excluded.updated_at",
            params![payload, now as i64],
        )?;
        Ok(())
    }

    /// Returns `true` if `(pr, head_sha, sorted_conflicting_files)` was already notified.
    pub fn is_open_pr_conflict_notified(
        &self,
        pr: PrNumber,
        head_sha: &CommitSha,
        conflicting_files: &[String],
    ) -> anyhow::Result<bool> {
        let mut sorted = conflicting_files.to_vec();
        sorted.sort();
        sorted.dedup();
        let fingerprint = format!("{}:{}", head_sha.as_str(), sorted.join(","));

        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT json_val FROM kv_state WHERE key = 'open_pr_conflict_alerts'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let alerts: BTreeMap<PrNumber, String> = raw
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        Ok(alerts.get(&pr).is_some_and(|prev| prev == &fingerprint))
    }

    /// Persists the conflict alert fingerprint AFTER delivery succeeds so failed forge API calls
    /// are retried rather than permanently suppressed.
    pub fn record_open_pr_conflict_notified(
        &self,
        pr: PrNumber,
        head_sha: &CommitSha,
        conflicting_files: &[String],
        now: UnixSecs,
    ) -> anyhow::Result<()> {
        let mut sorted = conflicting_files.to_vec();
        sorted.sort();
        sorted.dedup();
        let fingerprint = format!("{}:{}", head_sha.as_str(), sorted.join(","));

        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT json_val FROM kv_state WHERE key = 'open_pr_conflict_alerts'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let mut alerts: BTreeMap<PrNumber, String> = raw
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        if alerts.len() >= 512
            && !alerts.contains_key(&pr)
            && let Some(&oldest_pr) = alerts.keys().next()
        {
            alerts.remove(&oldest_pr);
        }
        alerts.insert(pr, fingerprint);
        let payload = serde_json::to_string(&alerts)?;
        self.conn.execute(
            "INSERT INTO kv_state (key, json_val, updated_at)
             VALUES ('open_pr_conflict_alerts', ?1, ?2)
             ON CONFLICT(key) DO UPDATE SET json_val = excluded.json_val, updated_at = excluded.updated_at",
            params![payload, now as i64],
        )?;
        Ok(())
    }
}

fn table_has_column(conn: &Connection, table: &str, column: &str) -> anyhow::Result<bool> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .with_context(|| format!("failed to inspect PRAGMA table_info({table})"))?;
    let names = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(names.iter().any(|c| c.eq_ignore_ascii_case(column)))
}

fn ensure_table_column(
    conn: &Connection,
    table: &str,
    column: &str,
    sql_type: &str,
) -> anyhow::Result<()> {
    if !table_has_column(conn, table, column)? {
        conn.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {column} {sql_type};"),
            [],
        )
        .with_context(|| format!("failed migration ALTER TABLE {table} ADD COLUMN {column}"))?;
    }
    Ok(())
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

    #[test]
    fn dirty_tracking_skips_redundant_sqlite_writes() {
        let tmp = TempDir::new().unwrap();
        let store = SqliteStore::open(&tmp.path().join("state.db")).unwrap();
        let mut state = QueueState::default();

        assert!(store.save_state(&state, 100).unwrap());
        assert!(!store.save_state(&state, 101).unwrap());

        state.next_batch_id = 1;
        assert!(store.save_state(&state, 102).unwrap());
        assert!(!store.save_state(&state, 103).unwrap());

        // Cold and Warm resource benchmarks stay strictly segregated by `(scope, profile, warmth)`!
        store
            .record_resource_sample(&ResourceSampleInput {
                ts: 200,
                batch_id: 1,
                slot_id: 0,
                profile: RunProfile::Full,
                warmth: SlotWarmth::Cold,
                scope: None,
                passed: true,
                duration_secs: 1100,
                peak_pgid_rss_mb: 13_500,
                effective_peak_ram_mb: 14_800,
                peak_load1: 13.5,
                peak_cpu_psi_pct: 18.0,
                allocated_cores: 10,
            })
            .unwrap();
        store
            .record_resource_sample(&ResourceSampleInput {
                ts: 1400,
                batch_id: 2,
                slot_id: 0,
                profile: RunProfile::Full,
                warmth: SlotWarmth::Warm,
                scope: None,
                passed: true,
                duration_secs: 420,
                peak_pgid_rss_mb: 6_800,
                effective_peak_ram_mb: 7_900,
                peak_load1: 7.2,
                peak_cpu_psi_pct: 6.0,
                allocated_cores: 6,
            })
            .unwrap();
        // Lightweight scoped run MUST NOT pollute global `Full/Warm` calibration (F7).
        store
            .record_resource_sample(&ResourceSampleInput {
                ts: 1450,
                batch_id: 3,
                slot_id: 1,
                profile: RunProfile::Full,
                warmth: SlotWarmth::Warm,
                scope: Some("docs_fast".into()),
                passed: true,
                duration_secs: 12,
                peak_pgid_rss_mb: 220,
                effective_peak_ram_mb: 280,
                peak_load1: 1.0,
                peak_cpu_psi_pct: 0.5,
                allocated_cores: 2,
            })
            .unwrap();

        let cal = store.load_resource_calibrations().unwrap();
        assert_eq!(cal.len(), 3);
        let cold = cal
            .iter()
            .find(|c| c.scope.is_none() && c.warmth == SlotWarmth::Cold)
            .unwrap();
        let warm = cal
            .iter()
            .find(|c| c.scope.is_none() && c.warmth == SlotWarmth::Warm)
            .unwrap();
        let scoped = cal
            .iter()
            .find(|c| c.scope.as_deref() == Some("docs_fast"))
            .unwrap();
        assert_eq!(cold.p95_ram_mb, 14_800);
        assert_eq!(warm.p95_ram_mb, 7_900);
        assert_eq!(warm.median_duration_secs, 420);
        assert_eq!(scoped.p95_ram_mb, 280);

        // Flaky audit & quarantine lifecycle: observed (1st flake) -> quarantined (2nd flake) -> hit -> auto-graduated!
        let f_cfg = FlakyConfig {
            enabled: true,
            quarantine_threshold: 2,
            window_hours: 24,
            quarantine_ttl_hours: 72,
            auto_resolve_passes: 2,
            ..FlakyConfig::default()
        };
        let f_ctx = FlakeBatchContext {
            batch_id: 7,
            slot_id: 0,
            profile: RunProfile::Full,
            commit_sha: "abc123".into(),
            branches: vec!["feature/foo".into()],
            warmth: SlotWarmth::Warm,
            host_load1: 14.2,
            log_path: Some("/tmp/batch-7-try-0.log".into()),
        };
        let t_name = "page_lifecycle_races::two_panes_undo".to_string();

        let q1 = store
            .record_proven_flakes(
                1000,
                &f_cfg,
                &f_ctx,
                std::slice::from_ref(&t_name),
                Some("Headless UI"),
            )
            .unwrap();
        assert!(q1.is_empty(), "1st flake stays in observed state");
        assert_eq!(
            store.get_flaky_test(&t_name).unwrap().unwrap().status,
            "observed"
        );

        let q2 = store
            .record_proven_flakes(
                1200,
                &f_cfg,
                &f_ctx,
                std::slice::from_ref(&t_name),
                Some("Headless UI"),
            )
            .unwrap();
        assert_eq!(q2.len(), 1, "2nd flake transitions test to quarantined");
        assert_eq!(
            store.expire_and_list_active_quarantined(1205).unwrap(),
            vec![t_name.clone()]
        );

        // Defanged quarantine hit saves a 20m retry and increments saved_retries!
        store
            .record_quarantine_hits_and_clean_pass(
                1300,
                &f_cfg,
                &f_ctx,
                std::slice::from_ref(&t_name),
            )
            .unwrap();
        assert_eq!(store.flaky_summary(1305).unwrap().saved_retries, 1);

        // Two consecutive clean Full batches auto-graduate the healed test out of quarantine!
        store
            .record_quarantine_hits_and_clean_pass(1400, &f_cfg, &f_ctx, &[])
            .unwrap();
        assert_eq!(store.flaky_summary(1405).unwrap().quarantined_count, 1);
        store
            .record_quarantine_hits_and_clean_pass(1500, &f_cfg, &f_ctx, &[])
            .unwrap();
        assert_eq!(store.flaky_summary(1505).unwrap().quarantined_count, 0);
        assert_eq!(
            store.get_flaky_test(&t_name).unwrap().unwrap().status,
            "resolved"
        );

        // Cross-batch `main-flake` lifecycle:
        // Batch #38 (`feat/upload`) -> count=1 (no alert yet).
        // Retry on same branch (`feat/upload`) -> still 1 disjoint batch (no false alert!).
        // Unrelated Batch #40 (`feat/csv`) -> count=2 disjoint batches -> triggers main-flake alert + opt-in quarantine!
        // Fix landing touching `persistence_history` -> resolves main-flake & lifts quarantine!
        let mut mf_cfg = f_cfg.clone();
        mf_cfg.main_flake_enabled = true;
        mf_cfg.main_flake_batch_threshold = 2;
        mf_cfg.main_flake_auto_quarantine = true;
        mf_cfg.main_flake_quarantine_ttl_hours = 6;
        let mf_tid =
            "persistence_history::concurrency::nodes_starting_together_seed_once".to_string();

        let ctx_a = FlakeBatchContext {
            batch_id: 38,
            branches: vec!["feature/asset-upload-routes".into()],
            ..f_ctx.clone()
        };
        let (active1, alert1) = store
            .record_untouched_failures_and_detect_main_flakes(
                2000,
                &mf_cfg,
                &ctx_a,
                &[(mf_tid.clone(), Some("DatabaseLocked".into()))],
            )
            .unwrap();
        assert!(active1.is_empty());
        assert!(alert1.is_empty());

        // Retry of the SAME branch must NOT count as a 2nd unrelated batch:
        let (active_dup, alert_dup) = store
            .record_untouched_failures_and_detect_main_flakes(
                2050,
                &mf_cfg,
                &ctx_a,
                &[(mf_tid.clone(), Some("DatabaseLocked".into()))],
            )
            .unwrap();
        assert!(active_dup.is_empty());
        assert!(alert_dup.is_empty());

        // Disjoint 2nd batch triggers `main-flake` + temporary quarantine:
        let ctx_b = FlakeBatchContext {
            batch_id: 40,
            branches: vec!["feature/database-csv-import-server".into()],
            ..f_ctx.clone()
        };
        let (active2, alert2) = store
            .record_untouched_failures_and_detect_main_flakes(
                2100,
                &mf_cfg,
                &ctx_b,
                &[(mf_tid.clone(), Some("DatabaseLocked".into()))],
            )
            .unwrap();
        assert!(active2.contains(&mf_tid));
        assert_eq!(alert2.len(), 1);
        assert_eq!(alert2[0].distinct_batches, 2);
        assert_eq!(alert2[0].batch_ids, vec![38, 40]);
        assert_eq!(alert2[0].status, "quarantined");
        store.mark_main_flake_notified(&mf_tid, 2).unwrap();
        assert!(
            store
                .expire_and_list_active_quarantined(2105)
                .unwrap()
                .contains(&mf_tid)
        );

        // Landing a fix touching `persistence_history` lifts the main-flake quarantine automatically:
        let fix_diff =
            BTreeSet::from(["crates/server/tests/persistence_history/support.rs".into()]);
        let resolved = store
            .resolve_main_flakes_touched_by_diff(
                2200,
                &fix_diff,
                &["fix/sqlite-concurrent-writes".into()],
            )
            .unwrap();
        assert_eq!(resolved.len(), 1);
        assert!(resolved[0].1, "was_quarantined must be reported as true");
        assert!(store.list_active_main_flakes().unwrap().is_empty());
        assert!(
            !store
                .expire_and_list_active_quarantined(2205)
                .unwrap()
                .contains(&mf_tid)
        );
    }

    #[test]
    fn daemon_boot_recovery_clears_interrupted_landing_and_assembling_while_preserving_policy_holds()
     {
        let tmp = tempfile::TempDir::new().unwrap();
        let db_path = tmp.path().join("boot.db");
        let store = SqliteStore::open(&db_path).unwrap();

        let mut dirty = QueueState {
            main_sha: Some(CommitSha("m0".into())),
            next_batch_id: 5,
            ..QueueState::default()
        };
        dirty.assembling.insert(
            0,
            locktender_core::AssemblingBatch {
                id: 3,
                slot: 0,
                prs: vec![11, 12],
                candidate_shas: BTreeMap::new(),
                scope: None,
                is_emergency: false,
                is_bisect_shard: true,
                is_post_drift_verify: false,
                speculative_parent: None,
                assembled_at: 100,
            },
        );
        dirty.landing_batches.insert(4, vec![13]);
        dirty.landing_started_at.insert(4, 105);
        dirty.policy_held_lands.insert(
            5,
            locktender_core::PolicyHeldLand {
                batch_id: 5,
                expected_base: CommitSha("m0".into()),
                new_tip: CommitSha("tip-5".into()),
                merged_prs: vec![14],
                merged_shas: BTreeMap::from([(14, CommitSha("sha-14".into()))]),
                held_since: 110,
            },
        );
        store.save_state(&dirty, 120).unwrap();

        // Re-open (exercising idempotent `PRAGMA user_version` migration) and boot-restore:
        let reopened = SqliteStore::open(&db_path).unwrap();
        let booted = reopened.load_for_daemon_boot().unwrap();
        assert!(booted.assembling.is_empty());
        assert!(booted.active_batches.is_empty());
        assert!(
            booted.landing_batches.is_empty(),
            "interrupted landing_batches must be cleared on daemon boot so PR #13 never wedges"
        );
        assert_eq!(booted.bisect_queue.len(), 1);
        assert_eq!(booted.bisect_queue[0], vec![11, 12]);
        assert!(
            booted.policy_held_lands.contains_key(&5),
            "intentional pre_land policy holds must survive daemon restart"
        );
    }
}
