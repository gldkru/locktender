//! SQLite schema: connection pragmas, table creation, and column migrations.

use anyhow::Context;
use rusqlite::Connection;

const CURRENT_SCHEMA_VERSION: i64 = 4;

pub(super) fn initialize(conn: &Connection) -> anyhow::Result<()> {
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
        ensure_table_column(conn, "branch_tickets", "author", "TEXT")?;
        ensure_table_column(conn, "branch_tickets", "expected_head", "TEXT")?;
        ensure_table_column(conn, "flaky_events", "excerpt", "TEXT")?;
        ensure_table_column(conn, "flaky_tests", "plugin_notified_at", "INTEGER")?;
        ensure_table_column(
            conn,
            "resource_samples",
            "scope",
            "TEXT NOT NULL DEFAULT ''",
        )?;
        if table_has_column(conn, "flaky_tests", "orca_notified_at")? {
            conn.execute(
                "UPDATE flaky_tests SET plugin_notified_at = orca_notified_at WHERE plugin_notified_at IS NULL;",
                [],
            )
            .context("failed to backfill flaky_tests.plugin_notified_at")?;
        }
        conn.pragma_update(None, "user_version", CURRENT_SCHEMA_VERSION)
            .context("failed to update SQLite PRAGMA user_version")?;
    }
    Ok(())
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
