//! Automatic conflict resolution (`[[queue.conflict_resolvers]]`): blob and index edits, union merges,
//! and validation of trees healed by `regenerate` commands.

use std::io::Write;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::Ordering;
use std::time::Duration;

use locktender_core::{
    CommitSha, ConflictResolveStrategy, ConflictResolverRule, SlotId, match_conflict_resolvers,
    path_matches_any,
};

use crate::engine::{GitEngine, RESOLVE_SEQ, is_valid_git_oid};
use crate::error::GitError;
use crate::process::local_git;
use crate::regenerate::{RegenSandbox, run_regen_command_bounded};

#[derive(Debug, Clone, Default)]
pub struct ConflictResolveContext<'a> {
    pub resolvers: &'a [ConflictResolverRule],
    /// Idle warm slot whose dedicated `regen-<slot>` worktree `Regenerate` may borrow. `None` means
    /// no slot is free: a chain needing `Regenerate` fails with the transient
    /// [`GitError::RegenerateSlotUnavailable`] so the caller retries later instead of rejecting.
    pub work_slot: Option<SlotId>,
    /// The slot that will run CI for the assembled tree. Only when it equals `work_slot` is that
    /// slot's CI worktree pre-aligned to the tip after `regenerate`; a borrowed slot (e.g. for a
    /// remote batch slot or a restitch) is never touched.
    pub ci_slot: Option<SlotId>,
    pub preserve_caches: &'a [String],
    pub sandbox: Option<&'a RegenSandbox>,
    /// Caller attestation that every commit reachable from the base side is trusted: the landed
    /// target branch, or a speculative parent tip whose folded PRs are all non-fork. `Regenerate`
    /// executes only when this holds AND every PR already folded into the tree (plus the PR being
    /// resolved) is non-fork. Defaults to `false` so unknown provenance fails closed.
    pub trusted_base: bool,
}

/// Result of attempting `[[queue.conflict_resolvers]]` on one conflicted merge.
pub(super) enum AutoResolveOutcome {
    Healed {
        tree_oid: String,
        resolvers: Vec<String>,
    },
    /// Some conflicting file matched no resolver (or no resolver applies): a plain conflict.
    Unmatched,
    /// A `regenerate` command failed, timed out, or touched files outside its `paths` whitelist.
    RegenerateFailed { detail: String },
}

impl AutoResolveOutcome {
    pub(super) fn into_result(self) -> Result<(String, Vec<String>), Option<String>> {
        match self {
            Self::Healed {
                tree_oid,
                resolvers,
            } => Ok((tree_oid, resolvers)),
            Self::Unmatched => Err(None),
            Self::RegenerateFailed { detail } => Err(Some(detail)),
        }
    }
}

impl GitEngine {
    /// `(mode, oid)` of blob `file` in `rev`; `Ok(None)` when absent or not a blob. `ls-tree`
    /// failures (missing objects) are errors, never "file absent". `--literal-pathspecs` keeps
    /// names such as `:!x` or `:(top)x` from being parsed as pathspec magic.
    fn lookup_tree_blob(
        &self,
        rev: &str,
        file: &str,
    ) -> Result<Option<(String, String)>, GitError> {
        let out = self.run_bare(&["--literal-pathspecs", "ls-tree", "-z", rev, "--", file])?;
        let Some((meta, _)) = out.split('\0').next().and_then(|l| l.split_once('\t')) else {
            return Ok(None);
        };
        let mut parts = meta.split_whitespace();
        Ok(match (parts.next(), parts.next(), parts.next()) {
            (Some(mode), Some("blob"), Some(oid)) => Some((mode.to_owned(), oid.to_owned())),
            _ => None,
        })
    }

    fn read_blob_bytes(&self, oid: &str) -> Result<Vec<u8>, GitError> {
        let cmd_desc = format!("git cat-file blob {oid}");
        let out = local_git()
            .arg("--git-dir")
            .arg(&self.bare_dir)
            .args(["cat-file", "blob", oid])
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;
        if !out.status.success() {
            return Err(GitError::CommandFailed {
                cmd: cmd_desc,
                code: out.status.code(),
                stderr: String::from_utf8_lossy(&out.stderr).trim().to_owned(),
            });
        }
        Ok(out.stdout)
    }

    fn write_blob_bytes(&self, bytes: &[u8]) -> Result<String, GitError> {
        let cmd_desc = "git hash-object -w --stdin".to_owned();
        let mut child = local_git()
            .arg("--git-dir")
            .arg(&self.bare_dir)
            .args(["hash-object", "-w", "--stdin"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(bytes);
        }
        let out = child.wait_with_output().map_err(|source| GitError::Io {
            cmd: cmd_desc.clone(),
            source,
        })?;
        if !out.status.success() {
            return Err(GitError::CommandFailed {
                cmd: cmd_desc,
                code: out.status.code(),
                stderr: String::from_utf8_lossy(&out.stderr).trim().to_owned(),
            });
        }
        let oid = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if oid.is_empty() {
            return Err(GitError::EmptyOutput { cmd: cmd_desc });
        }
        Ok(oid)
    }

    /// Drops `file` from `index_file` (`update-index --force-remove` refuses to run without a work tree).
    fn remove_index_path(&self, index_file: &Path, file: &str) -> Result<(), GitError> {
        self.run_bare_with_index(
            index_file,
            &[
                "--literal-pathspecs",
                "rm",
                "--cached",
                "--quiet",
                "--ignore-unmatch",
                "--",
                file,
            ],
        )
        .map(drop)
    }

    fn run_bare_with_index(&self, index_file: &Path, args: &[&str]) -> Result<String, GitError> {
        let cmd_desc = format!(
            "git --git-dir={} {}",
            self.bare_dir.display(),
            args.join(" ")
        );
        let out = local_git()
            .arg("--git-dir")
            .arg(&self.bare_dir)
            .env("GIT_INDEX_FILE", index_file)
            .args(args)
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;
        if !out.status.success() {
            return Err(GitError::CommandFailed {
                cmd: cmd_desc,
                code: out.status.code(),
                stderr: String::from_utf8_lossy(&out.stderr).trim().to_owned(),
            });
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    /// Union-merges `file` into a new blob, returning `(mode, oid)`; `Ok(None)` when `git
    /// merge-file` refuses the content (e.g. binary files), which no union can resolve.
    fn merge_blobs_union(
        &self,
        base_rev: &str,
        lhs_rev: &str,
        rhs_rev: &str,
        file: &str,
        seq: u64,
    ) -> Result<Option<(String, String)>, GitError> {
        let lhs_meta = self.lookup_tree_blob(lhs_rev, file)?;
        let rhs_meta = self.lookup_tree_blob(rhs_rev, file)?;
        let base_meta = self.lookup_tree_blob(base_rev, file)?;
        let mode = lhs_meta
            .as_ref()
            .or(rhs_meta.as_ref())
            .map_or_else(|| "100644".to_owned(), |(m, _)| m.clone());

        let ours_bytes = match lhs_meta {
            Some((_, ref oid)) => self.read_blob_bytes(oid)?,
            None => Vec::new(),
        };
        let base_bytes = match base_meta {
            Some((_, ref oid)) => self.read_blob_bytes(oid)?,
            None => Vec::new(),
        };
        let theirs_bytes = match rhs_meta {
            Some((_, ref oid)) => self.read_blob_bytes(oid)?,
            None => Vec::new(),
        };

        let pid = std::process::id();
        let f_ours = self
            .bare_dir
            .join(format!("locktender-union-{pid}-{seq}-ours"));
        let f_base = self
            .bare_dir
            .join(format!("locktender-union-{pid}-{seq}-base"));
        let f_theirs = self
            .bare_dir
            .join(format!("locktender-union-{pid}-{seq}-theirs"));
        std::fs::write(&f_ours, &ours_bytes).map_err(|source| GitError::Io {
            cmd: "write union ours tmp".into(),
            source,
        })?;
        std::fs::write(&f_base, &base_bytes).map_err(|source| GitError::Io {
            cmd: "write union base tmp".into(),
            source,
        })?;
        std::fs::write(&f_theirs, &theirs_bytes).map_err(|source| GitError::Io {
            cmd: "write union theirs tmp".into(),
            source,
        })?;

        let cmd_desc = "git merge-file -p --union".to_owned();
        let out = local_git()
            .args([
                "merge-file",
                "-p",
                "--union",
                f_ours.to_string_lossy().as_ref(),
                f_base.to_string_lossy().as_ref(),
                f_theirs.to_string_lossy().as_ref(),
            ])
            .output();
        let _ = std::fs::remove_file(&f_ours);
        let _ = std::fs::remove_file(&f_base);
        let _ = std::fs::remove_file(&f_theirs);

        let out = out.map_err(|source| GitError::Io {
            cmd: cmd_desc,
            source,
        })?;
        if !out.status.success() {
            return Ok(None);
        }
        let oid = self.write_blob_bytes(&out.stdout)?;
        Ok(Some((mode, oid)))
    }

    /// Resolves a conflicted merge tree when **100%** of `conflicting_files` match
    /// `resolve_ctx.resolvers`. Returns `Unmatched` if any file is unmatched (or `regenerate` is needed
    /// on an untrusted tree), and `RegenerateFailed` if a `regenerate` command fails/times out or the
    /// healed tree differs from the stage-A tree outside the resolvers' `paths` whitelist.
    pub(super) fn try_auto_resolve_conflicted_tree(
        &self,
        explicit_base: Option<&str>,
        lhs_commit: &CommitSha,
        rhs_commit: &CommitSha,
        conflicted_tree_oid: &str,
        conflicting_files: &[String],
        resolve_ctx: &ConflictResolveContext<'_>,
    ) -> Result<AutoResolveOutcome, GitError> {
        if conflicted_tree_oid.is_empty() {
            return Ok(AutoResolveOutcome::Unmatched);
        }
        let Some(plan) = match_conflict_resolvers(conflicting_files, resolve_ctx.resolvers) else {
            return Ok(AutoResolveOutcome::Unmatched);
        };
        // Defense in depth: `regenerate` executes the tree it heals, so it never runs unless the
        // caller attested every commit in that tree as trusted (`ConflictResolveContext::trusted_base`).
        if !resolve_ctx.trusted_base
            && plan
                .iter()
                .any(|(_, r)| r.strategy == ConflictResolveStrategy::Regenerate)
        {
            return Ok(AutoResolveOutcome::Unmatched);
        }

        let seq = RESOLVE_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_index = self.bare_dir.join(format!(
            "locktender-resolve-{}-{seq}.idx",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&tmp_index);

        // `Ok(None)`: a resolver cannot produce a result for this conflict (e.g. `union` on binary
        // content); git/IO errors propagate as transient failures, never as a merge conflict.
        let stage_a_res = (|| -> Result<Option<String>, GitError> {
            self.run_bare_with_index(&tmp_index, &["read-tree", conflicted_tree_oid])?;

            let lazy_base = if plan
                .iter()
                .any(|(_, r)| r.strategy == ConflictResolveStrategy::Union)
            {
                match explicit_base {
                    Some(b) => b.to_owned(),
                    None => self.merge_base(lhs_commit.as_str(), rhs_commit.as_str())?,
                }
            } else {
                String::new()
            };

            for (file, rule) in &plan {
                match rule.strategy {
                    // `ours` keeps the trunk side verbatim, including a trunk-side deletion (a file
                    // removed on `lhs` must never be resurrected from the PR side). `regenerate` starts
                    // from the same trunk snapshot and lets its command recreate whatever it owns.
                    ConflictResolveStrategy::Ours | ConflictResolveStrategy::Regenerate => {
                        if let Some((mode, oid)) =
                            self.lookup_tree_blob(lhs_commit.as_str(), file)?
                        {
                            self.run_bare_with_index(
                                &tmp_index,
                                &["update-index", "--add", "--cacheinfo", &mode, &oid, file],
                            )?;
                        } else {
                            self.remove_index_path(&tmp_index, file)?;
                        }
                    }
                    ConflictResolveStrategy::Theirs => {
                        if let Some((mode, oid)) =
                            self.lookup_tree_blob(rhs_commit.as_str(), file)?
                        {
                            self.run_bare_with_index(
                                &tmp_index,
                                &["update-index", "--add", "--cacheinfo", &mode, &oid, file],
                            )?;
                        } else {
                            self.remove_index_path(&tmp_index, file)?;
                        }
                    }
                    ConflictResolveStrategy::Union => {
                        let Some((mode, oid)) = self.merge_blobs_union(
                            &lazy_base,
                            lhs_commit.as_str(),
                            rhs_commit.as_str(),
                            file,
                            seq,
                        )?
                        else {
                            return Ok(None);
                        };
                        self.run_bare_with_index(
                            &tmp_index,
                            &["update-index", "--add", "--cacheinfo", &mode, &oid, file],
                        )?;
                    }
                }
            }
            let tree = self
                .run_bare_with_index(&tmp_index, &["write-tree"])?
                .trim()
                .to_owned();
            if is_valid_git_oid(&tree) {
                Ok(Some(tree))
            } else {
                Err(GitError::EmptyOutput {
                    cmd: "git write-tree (conflict resolution stage A)".into(),
                })
            }
        })();
        let _ = std::fs::remove_file(&tmp_index);
        let Some(stage_a_tree) = stage_a_res? else {
            return Ok(AutoResolveOutcome::Unmatched);
        };

        let mut resolver_names = Vec::new();
        let mut regen_rules: Vec<&ConflictResolverRule> = Vec::new();
        for (_, rule) in &plan {
            if !resolver_names.contains(&rule.name) {
                resolver_names.push(rule.name.clone());
            }
            if rule.strategy == ConflictResolveStrategy::Regenerate
                && !regen_rules.iter().any(|r| r.name == rule.name)
            {
                regen_rules.push(*rule);
            }
        }

        // Pure in-memory resolution (`ours` / `theirs` / `union`) finishes in <20 ms with 0 worktree!
        if regen_rules.is_empty() {
            return Ok(AutoResolveOutcome::Healed {
                tree_oid: stage_a_tree,
                resolvers: resolver_names,
            });
        }

        // Stage B: Execute `regenerate` commands inside the warm slot worktree and enforce the output whitelist.
        let mut allowed_globs = Vec::new();
        for rule in &regen_rules {
            if rule.cmd.as_deref().is_none_or(|c| c.trim().is_empty()) {
                return Ok(AutoResolveOutcome::Unmatched);
            }
            for g in &rule.paths {
                if !allowed_globs.contains(g) {
                    allowed_globs.push(g.clone());
                }
            }
        }

        // Borrow only a real idle slot's `regen-<slot>` worktree; never an unaccounted hidden one.
        let slot_id = resolve_ctx
            .work_slot
            .ok_or(GitError::RegenerateSlotUnavailable)?;
        let prov_commit = self.commit_linear_tree(
            &stage_a_tree,
            lhs_commit,
            "locktender-bot",
            "locktender-bot@localhost",
            "locktender provisional conflict-regen base",
        )?;
        let regen_dir = self.regen_worktree_path(slot_id);
        let (slot_dir, admin) =
            self.prepare_worktree_at(regen_dir, &prov_commit, resolve_ctx.preserve_caches, false)?;
        match self.regenerate_in_slot(
            slot_id,
            &slot_dir,
            &admin,
            &stage_a_tree,
            &regen_rules,
            &allowed_globs,
            conflicting_files,
            resolve_ctx,
        )? {
            Ok(healed_tree) => Ok(AutoResolveOutcome::Healed {
                tree_oid: healed_tree,
                resolvers: resolver_names,
            }),
            Err(detail) => {
                let _ = self.prepare_worktree_at(
                    slot_dir,
                    lhs_commit,
                    resolve_ctx.preserve_caches,
                    false,
                );
                Ok(AutoResolveOutcome::RegenerateFailed { detail })
            }
        }
    }

    /// Runs `regen_rules` in the prepared slot (checked out at the stage-A tree) and stages their
    /// whitelisted output. Returns `Ok(Err(detail))` when a command fails or the healed tree differs
    /// from `stage_a_tree` outside `allowed_globs`.
    #[allow(clippy::too_many_arguments)]
    fn regenerate_in_slot(
        &self,
        slot_id: SlotId,
        slot_dir: &Path,
        admin: &Path,
        stage_a_tree: &str,
        regen_rules: &[&ConflictResolverRule],
        allowed_globs: &[String],
        conflicting_files: &[String],
        resolve_ctx: &ConflictResolveContext<'_>,
    ) -> Result<Result<String, String>, GitError> {
        let conflict_env = conflicting_files.join("\n");
        for rule in regen_rules {
            let cmd_str = rule.cmd.as_deref().unwrap_or("");
            if let Err(detail) = run_regen_command_bounded(
                slot_dir,
                cmd_str,
                slot_id,
                &conflict_env,
                Duration::from_secs(rule.timeout_secs.max(1)),
                resolve_ctx.sandbox,
            ) {
                return Ok(Err(format!("regenerate resolver `{}` {detail}", rule.name)));
            }
        }

        // The command could have planted a `.git` directory/file (fsmonitor, hooks, redirected gitdir);
        // drop it before anything else looks at the slot. Host git below ignores it regardless.
        self.restore_slot_git_link(slot_dir, admin)?;

        let porcelain = self.run_slot_git(
            admin,
            slot_dir,
            &["status", "--porcelain", "-z", "--untracked-files=all"],
        )?;
        let mut whitelisted_dirty = Vec::new();
        let mut entries = porcelain.split('\0').filter(|e| !e.is_empty());
        while let Some(entry) = entries.next() {
            if entry.len() < 4 {
                continue;
            }
            let status_code = &entry[..2];
            let path = &entry[3..];
            // In `-z` porcelain mode, renames/copies (`R`/`C`) emit an extra source-path NUL token.
            if status_code.starts_with('R') || status_code.starts_with('C') {
                let _ = entries.next();
            }
            if is_inside_preserved_cache(path, resolve_ctx.preserve_caches) {
                continue;
            }
            if !path_matches_any(path, allowed_globs) {
                return Ok(Err(format!(
                    "regenerate output modified `{path}` outside the `paths` whitelist {allowed_globs:?}"
                )));
            }
            whitelisted_dirty.push(path);
        }

        if !whitelisted_dirty.is_empty() {
            let mut add_args = vec!["--literal-pathspecs", "add", "-A", "--"];
            add_args.extend(whitelisted_dirty);
            self.run_slot_git(admin, slot_dir, &add_args)?;
        }

        let healed_tree = self
            .run_slot_git(admin, slot_dir, &["write-tree"])?
            .trim()
            .to_owned();
        if !is_valid_git_oid(&healed_tree) {
            return Ok(Err(format!(
                "`git write-tree` returned no tree after regenerate (`{healed_tree}`)"
            )));
        }

        // Authoritative whitelist check on the tree itself: a generator running `git commit`/`git add`
        // (moving HEAD or the index) can hide changes from `status`, never from a diff against stage A.
        let changed = self.run_bare(&[
            "diff-tree",
            "-r",
            "-z",
            "--raw",
            "--no-renames",
            "--no-abbrev",
            stage_a_tree,
            &healed_tree,
        ])?;
        if let Some(violation) = healed_tree_violation(&changed, allowed_globs) {
            return Ok(Err(violation));
        }
        Ok(Ok(healed_tree))
    }
}

/// Checks `git diff-tree -r -z --raw --no-renames` output between the stage-A and the healed tree:
/// every changed path must match `allowed_globs` and stay a regular file whose mode is unchanged
/// (a new file must be `100644`; deletions are fine). A generator can thus never introduce a
/// symlink (`120000`), submodule (`160000`), or executable bit on a whitelisted path.
fn healed_tree_violation(raw: &str, allowed_globs: &[String]) -> Option<String> {
    let mut tokens = raw.split('\0');
    while let Some(meta) = tokens.next() {
        if meta.is_empty() {
            continue;
        }
        let path = tokens.next().unwrap_or("");
        if !path_matches_any(path, allowed_globs) {
            return Some(format!(
                "healed tree changes `{path}` outside the `paths` whitelist {allowed_globs:?}"
            ));
        }
        let mut fields = meta.trim_start_matches(':').split(' ');
        let (old_mode, new_mode) = (fields.next().unwrap_or(""), fields.next().unwrap_or(""));
        let mode_ok = match (old_mode, new_mode) {
            (_, "000000") => true,
            ("000000", new) => new == "100644",
            (old, new) => old == new && matches!(new, "100644" | "100755"),
        };
        if !mode_ok {
            return Some(format!(
                "healed tree changes mode of `{path}` from {old_mode} to {new_mode}; regenerate may \
                 only write regular files with their existing mode (new files 100644)"
            ));
        }
    }
    None
}

fn is_inside_preserved_cache(path: &str, preserve_caches: &[String]) -> bool {
    let trimmed = path.trim_matches('/');
    preserve_caches.iter().any(|c| {
        let clean = c.trim_matches('/');
        !clean.is_empty()
            && (trimmed == clean
                || trimmed
                    .strip_prefix(clean)
                    .is_some_and(|rest| rest.starts_with('/')))
    })
}

#[cfg(test)]
mod tests;
