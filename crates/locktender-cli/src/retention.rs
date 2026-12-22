//! Retention of run logs (`<root_dir>/logs`) and telemetry rows (`state.db`) of one project.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;

use crate::config::{AppConfig, StorageSection};
use crate::store::SqliteStore;

const DAY_SECS: u64 = 24 * 60 * 60;

#[derive(Debug, Clone)]
pub struct RetentionJob {
    root_dir: PathBuf,
    storage: StorageSection,
    /// Files younger than this may belong to a running slot and are never deleted.
    min_log_age: Duration,
    /// Longest window in which flaky detection still reads its events.
    flaky_window_secs: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct RetentionReport {
    pub log_files: usize,
    pub log_bytes: u64,
    pub rows: usize,
}

impl RetentionJob {
    pub fn new(cfg: &AppConfig) -> Self {
        Self {
            root_dir: cfg.storage.root_dir.clone(),
            storage: cfg.storage.clone(),
            min_log_age: Duration::from_secs(cfg.runner.timeout_mins.max(1) * 60 + 3600),
            flaky_window_secs: cfg
                .flaky
                .window_hours
                .max(cfg.flaky.main_flake_window_hours)
                .saturating_mul(3600),
        }
    }

    /// Blocking: scans the log directory and deletes in small SQLite transactions.
    pub fn run(&self, now: SystemTime) -> anyhow::Result<RetentionReport> {
        let mut report = self.prune_logs(now)?;
        if self.storage.telemetry_retention_days > 0 {
            let now_secs = now.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
            let keep = self
                .storage
                .telemetry_retention_days
                .saturating_mul(DAY_SECS);
            report.rows = SqliteStore::open(&self.root_dir.join("state.db"))?.prune_telemetry(
                now_secs.saturating_sub(keep),
                now_secs.saturating_sub(keep.max(self.flaky_window_secs)),
            )?;
        }
        Ok(report)
    }

    fn prune_logs(&self, now: SystemTime) -> anyhow::Result<RetentionReport> {
        let mut report = RetentionReport::default();
        let max_age = match self.storage.log_retention_days {
            0 => None,
            days => Some(Duration::from_secs(days.saturating_mul(DAY_SECS))),
        };
        let max_bytes = match self.storage.max_logs_gb {
            0 => None,
            gb => Some(gb.saturating_mul(1 << 30)),
        };
        if max_age.is_none() && max_bytes.is_none() {
            return Ok(report);
        }
        let dir = self.root_dir.join("logs");
        let (mut files, links) = run_files(&dir)?;
        files.sort_by_key(|f| f.modified);
        let mut total: u64 = files.iter().map(|f| f.len).sum();
        for file in &files {
            let age = now.duration_since(file.modified).unwrap_or_default();
            let expired = max_age.is_some_and(|max| age > max);
            let over_budget = max_bytes.is_some_and(|max| total > max);
            if age < self.min_log_age || !(expired || over_budget) {
                continue;
            }
            std::fs::remove_file(&file.path)
                .with_context(|| format!("failed to delete {}", file.path.display()))?;
            total -= file.len;
            report.log_files += 1;
            report.log_bytes += file.len;
        }
        for link in links {
            // `batch-<id>-slot-<n>.log` pointing at an attempt deleted above.
            if !link.exists() {
                let _ = std::fs::remove_file(&link);
            }
        }
        Ok(report)
    }
}

struct RunFile {
    path: PathBuf,
    modified: SystemTime,
    len: u64,
}

/// Regular `batch-*` files in `dir`, and `batch-*` symlinks. Anything else there is not ours.
fn run_files(dir: &Path) -> anyhow::Result<(Vec<RunFile>, Vec<PathBuf>)> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Default::default()),
        Err(e) => return Err(e).with_context(|| format!("failed to list {}", dir.display())),
    };
    let mut files = Vec::new();
    let mut links = Vec::new();
    for entry in entries.flatten() {
        if !entry.file_name().to_string_lossy().starts_with("batch-") {
            continue;
        }
        // `DirEntry::metadata` does not follow symlinks.
        let Ok(meta) = entry.metadata() else { continue };
        if meta.is_symlink() {
            links.push(entry.path());
        } else if meta.is_file() {
            files.push(RunFile {
                path: entry.path(),
                modified: meta.modified().unwrap_or(UNIX_EPOCH),
                len: meta.len(),
            });
        }
    }
    Ok((files, links))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::project_toml;
    use tempfile::TempDir;

    fn job(root: &Path, edit: impl FnOnce(&mut StorageSection)) -> RetentionJob {
        let mut cfg: AppConfig =
            toml::from_str(&project_toml("app", Path::new("/origin"), root, 0, "true")).unwrap();
        edit(&mut cfg.storage);
        std::fs::create_dir_all(root.join("logs")).unwrap();
        RetentionJob::new(&cfg)
    }

    fn put(root: &Path, name: &str, len: u64, age_hours: u64) {
        let file = std::fs::File::create(root.join("logs").join(name)).unwrap();
        file.set_len(len).unwrap();
        file.set_modified(SystemTime::now() - Duration::from_secs(age_hours * 3600))
            .unwrap();
    }

    fn names(root: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(root.join("logs"))
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn expired_logs_go_with_their_link_and_foreign_files_stay() {
        let tmp = TempDir::new().unwrap();
        let job = job(tmp.path(), |s| s.log_retention_days = 2);
        put(tmp.path(), "batch-1-slot-0-try-0.log", 10, 72);
        put(tmp.path(), "batch-2-slot-0-try-0.log", 10, 24);
        put(tmp.path(), "notes.txt", 10, 720);
        #[cfg(unix)]
        std::os::unix::fs::symlink(
            "batch-1-slot-0-try-0.log",
            tmp.path().join("logs/batch-1-slot-0.log"),
        )
        .unwrap();
        let report = job.run(SystemTime::now()).unwrap();
        assert_eq!((report.log_files, report.log_bytes), (1, 10));
        assert_eq!(names(tmp.path()), ["batch-2-slot-0-try-0.log", "notes.txt"]);
    }

    #[test]
    fn size_budget_drops_oldest_first_but_never_a_possibly_running_log() {
        let tmp = TempDir::new().unwrap();
        let job = job(tmp.path(), |s| {
            s.log_retention_days = 0;
            s.max_logs_gb = 1;
        });
        // Sparse files: the sizes are not actually written.
        put(tmp.path(), "batch-1-slot-0-try-0.log", 1 << 29, 30);
        put(tmp.path(), "batch-2-slot-0-try-0.log", 1 << 29, 20);
        put(tmp.path(), "batch-3-slot-0-try-0.log", 1 << 30, 0);
        job.run(SystemTime::now()).unwrap();
        assert_eq!(names(tmp.path()), ["batch-3-slot-0-try-0.log"]);
    }

    #[test]
    fn zero_limits_keep_everything() {
        let tmp = TempDir::new().unwrap();
        let job = job(tmp.path(), |s| {
            s.log_retention_days = 0;
            s.max_logs_gb = 0;
            s.telemetry_retention_days = 0;
        });
        put(tmp.path(), "batch-1-slot-0-try-0.log", 10, 24 * 365);
        assert_eq!(
            job.run(SystemTime::now()).unwrap(),
            RetentionReport::default()
        );
        assert_eq!(names(tmp.path()).len(), 1);
    }
}
