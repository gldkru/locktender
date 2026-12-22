//! Branch tickets of the `forge = "git"` queue.

use locktender_core::{CommitSha, PrNumber, Priority, RejectionReason, UnixSecs};
use locktender_tui::BranchTicket;
use rusqlite::params;

use super::SqliteStore;

impl SqliteStore {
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
}
