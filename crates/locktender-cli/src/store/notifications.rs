//! Sent-notification state: advisor alert cooldown and open-PR conflict fingerprints.

use std::collections::BTreeMap;

use locktender_core::{CommitSha, PrNumber, UnixSecs};
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize};

use super::SqliteStore;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AdvisorSentState {
    fingerprint: String,
    sent_at: UnixSecs,
}

impl SqliteStore {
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
