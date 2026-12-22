//! SQLite WAL persistence for queue state, CLI priority overrides, and audit metrics.
//!
//! Uses `mmap`, in-memory temp tables, cached prepared statements, and dirty-state deduping
//! so idle 1-second daemon ticks issue zero disk writes.

mod flaky;
mod notifications;
mod schema;
mod telemetry;
#[cfg(test)]
mod tests;
mod tickets;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use locktender_core::{PrNumber, Priority, QueueState, UnixSecs};
pub use locktender_resources::{ProfileCalibration, ResourceSampleInput, TelemetryPressureStats};
pub use locktender_tui::{AuditCounters, BranchTicket};
use rusqlite::{Connection, OptionalExtension, params};

pub use flaky::FlakeBatchContext;

pub fn unix_now() -> UnixSecs {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub struct SqliteStore {
    conn: Connection,
    last_saved_state_json: RefCell<Option<String>>,
}

impl SqliteStore {
    pub fn open(db_path: &Path) -> anyhow::Result<Self> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        let conn = Connection::open(db_path)
            .with_context(|| format!("failed to open sqlite db {}", db_path.display()))?;
        schema::initialize(&conn)?;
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
}
