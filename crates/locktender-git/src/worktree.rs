//! Warm slot worktrees: checkout, per-trust cache namespaces, and the host-managed `.git` link.

use std::io::Write;
use std::path::{Path, PathBuf};

use locktender_core::{CommitSha, SlotId, SlotWarmth};

use crate::engine::GitEngine;
use crate::error::GitError;
use crate::process::{local_git, run_git_output};

/// Directory under `slots/` holding per-slot CI cache namespaces (see
/// [`GitEngine::prepare_slot_worktree_for_ci`]); also used verbatim on `remote_slots` workers.
pub const CACHE_NS_DIR: &str = ".locktender-cache-ns";

/// Build-cache namespace of a CI run. A run is `Trusted` only when every commit in its tested tree
/// is trusted (same whole-tree notion as `Regenerate`); any fork commit makes it `Untrusted`, and
/// the two never read each other's caches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheNamespace {
    Trusted,
    Untrusted,
}

impl CacheNamespace {
    pub fn from_trusted(trusted: bool) -> Self {
        if trusted {
            Self::Trusted
        } else {
            Self::Untrusted
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Trusted => "trusted",
            Self::Untrusted => "untrusted",
        }
    }

    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "trusted" => Some(Self::Trusted),
            "untrusted" => Some(Self::Untrusted),
            _ => None,
        }
    }
}

impl GitEngine {
    /// Objectively classifies whether `slot` has a warm worktree and populated primary build cache
    /// (`RFC 0004` Section 2.2) so Cold Starts never pollute Warm Start resource benchmarks.
    pub fn inspect_slot_warmth(&self, slot: SlotId, preserve_caches: &[String]) -> SlotWarmth {
        let slot_dir = self.slot_path(slot);
        if !slot_dir.join(".git").exists() {
            return SlotWarmth::Cold;
        }
        let Some(primary_cache) = preserve_caches.first() else {
            return SlotWarmth::Warm;
        };
        let cache_dir = slot_dir.join(primary_cache);
        let Ok(entries) = std::fs::read_dir(&cache_dir) else {
            return SlotWarmth::Cold;
        };
        let has_real_artifacts = if primary_cache == "target" {
            entries.flatten().any(|entry| {
                entry.file_type().is_ok_and(|ft| ft.is_dir()) || entry.file_name() != "CACHEDIR.TAG"
            })
        } else {
            entries.flatten().next().is_some()
        };
        if has_real_artifacts {
            SlotWarmth::Warm
        } else {
            SlotWarmth::Cold
        }
    }

    /// Prepares a persistent warm worktree `slots/slot-<id>` at `commit_sha`, preserving
    /// configured cache folders (`target`, `node_modules`, `.cache`) while cleaning stale files.
    ///
    /// The slot is writable by CI and `regenerate` code, so every host git command here runs with the
    /// host-side admin dir as explicit `--git-dir` (never the worktree's own `.git` entry) plus
    /// [`HOST_GIT_CONFIG`](crate::HOST_GIT_CONFIG), and `<slot>/.git` is rewritten to its expected `gitdir:` pointer first.
    ///
    /// Private: it ignores cache namespaces, so it may only run once the slot's recorded occupant
    /// already equals the namespace of `commit_sha` (see [`Self::prepare_slot_worktree_for_ci`]).
    pub(super) fn prepare_slot_worktree(
        &self,
        slot: SlotId,
        commit_sha: &CommitSha,
        preserve_caches: &[String],
    ) -> Result<PathBuf, GitError> {
        self.prepare_worktree_at(self.slot_path(slot), commit_sha, preserve_caches, false)
            .map(|(slot_dir, _)| slot_dir)
    }

    /// `<slots>/.locktender-cache-ns/slot-<id>/<namespace>`: out-of-tree home of `namespace`'s caches for
    /// `slot` (`tree/<cache>` holds its parked `preserve_caches` dirs while the other namespace
    /// occupies the worktree; `cache/` is exported to CI as `LOCKTENDER_CACHE_DIR`).
    pub fn slot_cache_namespace_dir(&self, slot: SlotId, namespace: CacheNamespace) -> PathBuf {
        self.slots_dir
            .join(CACHE_NS_DIR)
            .join(format!("slot-{slot}"))
            .join(namespace.as_str())
    }

    /// Materialises `commit_sha` (whose tree is `namespace`) in CI slot `slot`; the only public way
    /// to write a tree into a CI slot. Trusted and untrusted runs never share the in-tree
    /// `preserve_caches` dirs: when the namespace occupying the worktree (recorded host-side,
    /// outside the worktree) differs from `namespace`, BEFORE anything of `commit_sha` is written
    /// its cache dirs are parked under [`Self::slot_cache_namespace_dir`] and every untracked and
    /// ignored file is removed (`git clean -ffdx` via the hardened host git); after the checkout
    /// `namespace`'s parked caches are moved back in. A slot from before namespaces (no
    /// namespace dir at all) is adopted by its first trusted run with its caches kept: those
    /// caches were built by the same trusted runs, and a gate may depend on them (e.g.
    /// `node_modules` it never reinstalls). Any other unknown occupancy (interrupted switch, or a
    /// pre-namespace slot whose first run is untrusted) fails closed: in-tree caches are
    /// discarded, not parked.
    pub fn prepare_slot_worktree_for_ci(
        &self,
        slot: SlotId,
        commit_sha: &CommitSha,
        preserve_caches: &[String],
        namespace: CacheNamespace,
    ) -> Result<PathBuf, GitError> {
        let slot_dir = self.slot_path(slot);
        let ns_root = self
            .slots_dir
            .join(CACHE_NS_DIR)
            .join(format!("slot-{slot}"));
        let mode_file = ns_root.join("mode");
        let occupant = std::fs::read_to_string(&mode_file)
            .ok()
            .and_then(|s| CacheNamespace::parse(s.trim()));
        if occupant == Some(namespace) {
            return self.prepare_slot_worktree(slot, commit_sha, preserve_caches);
        }

        let io_err = |what: String| move |source| GitError::Io { cmd: what, source };
        let pre_namespace_slot = std::fs::symlink_metadata(&ns_root).is_err();
        std::fs::create_dir_all(&ns_root)
            .map_err(io_err(format!("mkdir -p {}", ns_root.display())))?;
        if pre_namespace_slot && namespace == CacheNamespace::Trusted {
            let dir = self.prepare_slot_worktree(slot, commit_sha, preserve_caches)?;
            write_new_nofollow(&mode_file, namespace.as_str().as_bytes())
                .map_err(io_err(format!("write {}", mode_file.display())))?;
            return Ok(dir);
        }
        // Drop the record first: a crash mid-switch leaves the slot "unknown" (fail closed).
        if let Err(e) = std::fs::remove_file(&mode_file)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            return Err(io_err(format!("rm {}", mode_file.display()))(e));
        }
        let slot_real = std::fs::symlink_metadata(&slot_dir)
            .is_ok_and(|m| m.is_dir())
            .then(|| std::fs::canonicalize(&slot_dir).ok())
            .flatten();
        if let (Some(prev), Some(slot_real)) = (occupant, slot_real.as_deref()) {
            for cache in preserve_caches {
                let in_tree = slot_dir.join(cache);
                // Only park real entries physically inside the worktree (a symlinked cache, or a
                // cache path routed through one, stays put and is wiped by `git clean` below).
                if !parent_is_inside(&in_tree, slot_real)
                    || !std::fs::symlink_metadata(&in_tree).is_ok_and(|m| !m.is_symlink())
                {
                    continue;
                }
                let parked = ns_root.join(prev.as_str()).join("tree").join(cache);
                remove_path_if_exists(&parked)
                    .map_err(io_err(format!("rm -rf {}", parked.display())))?;
                if let Some(parent) = parked.parent() {
                    std::fs::create_dir_all(parent)
                        .map_err(io_err(format!("mkdir -p {}", parent.display())))?;
                }
                std::fs::rename(&in_tree, &parked).map_err(io_err(format!(
                    "mv {} {}",
                    in_tree.display(),
                    parked.display()
                )))?;
            }
        }

        // No `-e` excludes: every untracked and ignored file of the previous namespace goes, both
        // before the checkout (nothing of the new tree lands next to old-namespace leftovers) and
        // after it.
        let (slot_dir, _) = self.prepare_worktree_at(slot_dir, commit_sha, &[], true)?;
        let slot_real = std::fs::canonicalize(&slot_dir)
            .map_err(io_err(format!("realpath {}", slot_dir.display())))?;

        for cache in preserve_caches {
            let parked = ns_root.join(namespace.as_str()).join("tree").join(cache);
            if std::fs::symlink_metadata(&parked).is_err() {
                continue;
            }
            let in_tree = slot_dir.join(cache);
            // A tracked file or symlink in the tested tree may block the cache path or route it out
            // of the worktree (e.g. into the other namespace's parking dir): such caches stay
            // parked, and no directory is ever created through a symlinked component.
            let parent_rel = Path::new(cache.as_str()).parent().unwrap_or(Path::new(""));
            if !create_dirs_nofollow(&slot_dir, parent_rel)
                || !parent_is_inside(&in_tree, &slot_real)
                || std::fs::symlink_metadata(&in_tree).is_ok()
            {
                continue;
            }
            std::fs::rename(&parked, &in_tree).map_err(io_err(format!(
                "mv {} {}",
                parked.display(),
                in_tree.display()
            )))?;
        }
        write_new_nofollow(&mode_file, namespace.as_str().as_bytes())
            .map_err(io_err(format!("write {}", mode_file.display())))?;
        Ok(slot_dir)
    }

    /// Dedicated `regenerate` worktree paired with `work_slot`. CI never runs there, so the warm
    /// caches `regenerate` reuses (`node_modules`, `target/`) were only ever written by trusted
    /// `regenerate` runs, never by fork code executed in the CI slot.
    pub(super) fn regen_worktree_path(&self, work_slot: SlotId) -> PathBuf {
        self.slots_dir.join(format!("regen-{work_slot}"))
    }

    /// Prepares the worktree at `slot_dir` (see [`Self::prepare_slot_worktree`]), also returning its
    /// host-side admin dir. `clean_first` additionally runs the `git clean` before the checkout.
    pub(super) fn prepare_worktree_at(
        &self,
        slot_dir: PathBuf,
        commit_sha: &CommitSha,
        preserve_caches: &[String],
        clean_first: bool,
    ) -> Result<(PathBuf, PathBuf), GitError> {
        std::fs::create_dir_all(&self.slots_dir).map_err(|source| GitError::Io {
            cmd: format!("mkdir -p {}", self.slots_dir.display()),
            source,
        })?;
        let slot_is_dir = std::fs::symlink_metadata(&slot_dir).is_ok_and(|m| m.is_dir());
        let registered_admin = if slot_is_dir {
            self.slot_admin_dir(&slot_dir)
        } else {
            None
        };

        let Some(admin) = registered_admin else {
            match std::fs::symlink_metadata(&slot_dir) {
                Ok(meta) if meta.is_dir() => {
                    let _ = std::fs::remove_dir_all(&slot_dir);
                }
                Ok(_) => {
                    let _ = std::fs::remove_file(&slot_dir);
                }
                Err(_) => {}
            }
            let _ = self.run_bare(&["worktree", "prune"]);
            let slot_str = slot_dir.to_string_lossy().into_owned();
            self.run_bare(&[
                "worktree",
                "add",
                "--quiet",
                "--detach",
                "--force",
                &slot_str,
                commit_sha.as_str(),
            ])?;
            let admin = self
                .slot_admin_dir(&slot_dir)
                .ok_or_else(|| GitError::EmptyOutput {
                    cmd: format!("git worktree add {slot_str} (no admin dir registered)"),
                })?;
            self.restore_slot_git_link(&slot_dir, &admin)?;
            return Ok((slot_dir, admin));
        };

        self.restore_slot_git_link(&slot_dir, &admin)?;
        let mut clean_args = vec!["clean", "-ffdx", "-q"];
        for cache in preserve_caches {
            clean_args.push("-e");
            clean_args.push(cache.as_str());
        }
        if clean_first {
            self.run_slot_git(&admin, &slot_dir, &clean_args)?;
        }
        // Skip `git checkout --force` if worktree is already at `commit_sha` (e.g. anti-flaky retry)
        // so tracked source file `mtime`s remain untouched for incremental build caches!
        let current_head = self
            .run_slot_git(&admin, &slot_dir, &["rev-parse", "HEAD"])
            .ok()
            .map(|s| s.trim().to_owned());

        if current_head.as_deref() != Some(commit_sha.as_str()) {
            self.run_slot_git(
                &admin,
                &slot_dir,
                &[
                    "checkout",
                    "--quiet",
                    "--detach",
                    "--force",
                    commit_sha.as_str(),
                ],
            )?;
        } else {
            // Ensure tracked files were not dirtied by the prior test run without touching clean mtimes.
            let _ = self.run_slot_git(&admin, &slot_dir, &["checkout", "--quiet", "--", "."]);
        }
        self.run_slot_git(&admin, &slot_dir, &clean_args)?;

        Ok((slot_dir, admin))
    }

    /// Locates the host-side admin dir (`bare.git/worktrees/<name>`) registered for `slot_dir` via each
    /// admin dir's `gitdir` back-pointer, which lives in `bare.git` (never inside the worktree), so a
    /// planted or rewritten `<slot>/.git` can never redirect host git to attacker-controlled config.
    fn slot_admin_dir(&self, slot_dir: &Path) -> Option<PathBuf> {
        let slot_real = std::fs::canonicalize(slot_dir).ok()?;
        std::fs::read_dir(self.bare_dir.join("worktrees"))
            .ok()?
            .flatten()
            .map(|entry| entry.path())
            .find(|admin| {
                let Ok(raw) = std::fs::read_to_string(admin.join("gitdir")) else {
                    return false;
                };
                let target = admin.join(raw.trim());
                target.file_name().is_some_and(|n| n == ".git")
                    && target
                        .parent()
                        .and_then(|p| std::fs::canonicalize(p).ok())
                        .is_some_and(|p| p == slot_real)
            })
    }

    /// Rewrites `<slot>/.git` to exactly `gitdir: <admin>`, removing any planted directory, symlink, or
    /// redirected file, so tools started later inside the slot only ever see the host-managed worktree.
    pub(super) fn restore_slot_git_link(
        &self,
        slot_dir: &Path,
        admin: &Path,
    ) -> Result<(), GitError> {
        let dot_git = slot_dir.join(".git");
        let admin_real = std::fs::canonicalize(admin).unwrap_or_else(|_| admin.to_path_buf());
        let expected = format!("gitdir: {}\n", admin_real.display());
        let io_err = |what: &str, source| GitError::Io {
            cmd: format!("{what} {}", dot_git.display()),
            source,
        };
        match std::fs::symlink_metadata(&dot_git) {
            Ok(meta) if meta.is_file() => {
                if std::fs::read(&dot_git).is_ok_and(|bytes| bytes == expected.as_bytes()) {
                    return Ok(());
                }
                std::fs::remove_file(&dot_git).map_err(|e| io_err("rm", e))?;
            }
            Ok(meta) if meta.is_dir() => {
                std::fs::remove_dir_all(&dot_git).map_err(|e| io_err("rm -rf", e))?;
            }
            Ok(_) => std::fs::remove_file(&dot_git).map_err(|e| io_err("rm", e))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_err("stat", e)),
        }
        write_new_nofollow(&dot_git, expected.as_bytes()).map_err(|e| io_err("write", e))
    }

    /// Runs `git` against a slot worktree with the host-side admin dir as explicit `--git-dir` plus
    /// `--work-tree` and the [`HOST_GIT_CONFIG`](crate::HOST_GIT_CONFIG) hardening, so nothing inside the worktree (its
    /// `.git` entry, a planted repo config, hooks, fsmonitor, filters) can execute through host git.
    pub(super) fn run_slot_git(
        &self,
        admin: &Path,
        slot_dir: &Path,
        args: &[&str],
    ) -> Result<String, GitError> {
        let mut cmd = local_git();
        cmd.arg("--git-dir")
            .arg(admin)
            .arg("--work-tree")
            .arg(slot_dir)
            .args(args)
            .current_dir(slot_dir);
        run_git_output(
            cmd,
            format!("git --work-tree={} {}", slot_dir.display(), args.join(" ")),
        )
    }
}

/// Writes `bytes` to a NEW file at `path` without following symlinks: `create_new` is
/// `O_CREAT|O_EXCL`, which fails on any pre-existing entry, including a dangling or live symlink
/// planted by a process racing the caller, instead of writing through it.
fn write_new_nofollow(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?
        .write_all(bytes)
}

/// Creates the missing directories of `rel` (relative) under `root` one component at a time,
/// never following symlinks. Returns `false` (creating nothing further) when a component is a
/// symlink or a non-directory, so a tracked/planted symlink can never route `mkdir` outside `root`.
fn create_dirs_nofollow(root: &Path, rel: &Path) -> bool {
    let mut cur = root.to_path_buf();
    for comp in rel.components() {
        let std::path::Component::Normal(part) = comp else {
            return false;
        };
        cur.push(part);
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return false,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if std::fs::create_dir(&cur).is_err() {
                    return false;
                }
            }
            Err(_) => return false,
        }
    }
    true
}

/// `true` when `path`'s parent directory resolves (symlinks followed) inside `root_real`.
fn parent_is_inside(path: &Path, root_real: &Path) -> bool {
    path.parent()
        .and_then(|p| std::fs::canonicalize(p).ok())
        .is_some_and(|p| p.starts_with(root_real))
}

/// Removes a file, symlink (never its target), or directory tree; absent paths are fine.
pub(super) fn remove_path_if_exists(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests;
