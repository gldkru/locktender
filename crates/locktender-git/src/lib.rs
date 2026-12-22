//! Zero-checkout `--no-ff` Git engine and warm worktree manager over `bare.git` (`RFC 0003`).
//!
//! Uses `git merge-tree --write-tree --name-only --no-messages` and `git commit-tree`
//! so multi-PR batches are constructed in memory without working-tree checkouts and preserve
//! every PR's `head_sha` as second parent for atomic single-push closure on GitHub and GitLab.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use locktender_core::{
    BatchId, CandidatePr, CommitSha, ConflictResolveStrategy, ConflictResolverRule, MainDriftInput,
    MergeStrategy, PrNumber, SlotId, SlotWarmth, match_conflict_resolvers,
};
use thiserror::Error;

mod process;

pub use process::{
    DEFAULT_NETWORK_TIMEOUT, HOST_GIT_CONFIG, HOST_GIT_ENV, NetworkLimits, network_git,
    run_network_git,
};
use process::{kill_process_group, local_git, run_git_output, stdout_or_failure};

/// Deadline of the initial clone, which transfers the whole history.
const CLONE_TIMEOUT: Duration = Duration::from_secs(60 * 60);

static RESOLVE_SEQ: AtomicU64 = AtomicU64::new(1);

fn is_valid_git_oid(s: &str) -> bool {
    (s.len() == 40 || s.len() == 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

#[derive(Debug, Error)]
pub enum GitError {
    #[error("failed to spawn git command `{cmd}`: {source}")]
    Io {
        cmd: String,
        #[source]
        source: std::io::Error,
    },
    #[error("git command `{cmd}` failed (exit {code:?}): {stderr}")]
    CommandFailed {
        cmd: String,
        code: Option<i32>,
        stderr: String,
    },
    #[error("unexpected empty output from `{cmd}`")]
    EmptyOutput { cmd: String },
    #[error("git command `{cmd}` timed out after {secs}s")]
    TimedOut { cmd: String, secs: u64 },
    #[error("git command `{cmd}` cancelled by shutdown")]
    Cancelled { cmd: String },
    /// A `regenerate` resolver must run but the caller supplied no idle warm slot
    /// (`ConflictResolveContext::work_slot`). Transient: the caller retries once a slot frees.
    #[error("`regenerate` conflict resolver needs an idle warm slot, but none is available")]
    RegenerateSlotUnavailable,
}

impl GitError {
    /// Returns `true` only for deterministic, permanent repository/history errors (e.g. unrelated
    /// histories) that cannot succeed on retry, while classifying lock contention, disk-full, I/O,
    /// and fetch-race errors as transient (`false`) so clean PRs are never mass-rejected.
    pub fn is_permanent_assembly_error(&self) -> bool {
        match self {
            Self::CommandFailed { cmd, code, stderr } => {
                let lower = stderr.to_ascii_lowercase();
                lower.contains("unrelated histories")
                    || lower.contains("no common ancestor")
                    || lower.contains("cannot rebase")
                    || lower.contains("corrupt commit")
                    // `git merge-base A B` exits 1 with empty stderr when A and B share no history;
                    // missing objects (fetch race) exit 128 with a non-empty `fatal:` message instead.
                    || (*code == Some(1)
                        && lower.trim().is_empty()
                        && cmd.split_whitespace().any(|t| t == "merge-base"))
            }
            Self::Io { .. }
            | Self::EmptyOutput { .. }
            | Self::TimedOut { .. }
            | Self::Cancelled { .. }
            | Self::RegenerateSlotUnavailable => false,
        }
    }
}

/// Builds a proactive `[open_prs]` conflict-sync merge commit (`-p <pr_head_sha> -p <target_sha>`)
/// when 100% of conflicting files match `ctx.resolvers`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchSyncOutcome {
    /// `pr_head_sha` already contains `target_sha` or merges cleanly with zero Git conflicts.
    CleanOrUpToDate,
    /// Conflict matched a `Regenerate` resolver, but no idle warm slot was free right now; retry when a slot frees up.
    DeferredNeedWarmSlot,
    /// 100% of conflicting files matched `ctx.resolvers` and were auto-healed into `new_branch_tip`.
    AutoHealed {
        new_branch_tip: CommitSha,
        healed_files: Vec<String>,
        used_resolvers: Vec<String>,
    },
    /// At least one conflicting file did not match `ctx.resolvers` (or a resolver failed/violated its path whitelist).
    CodeConflict {
        conflicting_files: Vec<String>,
        /// Why a matching `regenerate` resolver did not heal the conflict (exit status, timeout, or
        /// whitelist violation plus a bounded output tail); `None` for plain unmatched conflicts.
        regen_failure: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeTreeOutcome {
    Clean {
        tree_oid: String,
    },
    Conflicted {
        conflicted_tree_oid: String,
        conflicting_files: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutoResolvedConflict {
    pub pr: PrNumber,
    pub files: Vec<String>,
    pub resolvers: Vec<String>,
}

/// Optional container sandbox configuration used to execute `Regenerate` conflict resolvers
/// inside an isolated OCI container (no host `/proc/$PPID/environ`, no `SSH_AUTH_SOCK`, no forge tokens).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerSandboxConfig {
    pub bin: String,
    pub image: String,
    pub workdir: String,
    pub namespace: String,
    pub cache_mount: Option<String>,
    pub network: Option<String>,
    pub map_host_user: bool,
    pub extra_args: Vec<String>,
}

/// How `Regenerate` commands are isolated from the daemon (`None` in [`ConflictResolveContext`]
/// = host mode as the daemon's own uid with a scrubbed environment only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegenSandbox {
    /// OCI container (`backend = "docker_slots"`): only the `regen-<slot>` worktree is mounted.
    Container(ContainerSandboxConfig),
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeChainResult {
    pub tip_sha: CommitSha,
    pub included_prs: Vec<PrNumber>,
    pub noop_prs: Vec<PrNumber>,
    pub rejected_conflicts: Vec<(PrNumber, Vec<String>)>,
    pub auto_resolved: Vec<AutoResolvedConflict>,
    /// Rejected PRs whose matching `regenerate` resolver failed, with exit status/timeout/whitelist
    /// detail and a bounded tail of the command's combined stdout/stderr.
    pub regen_failures: Vec<(PrNumber, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FastForwardOutcome {
    Updated,
    RejectedNonFastForward { detail: String },
    RejectedByRemotePolicy { detail: String },
}

enum RebaseReplayOutcome {
    Noop,
    Clean {
        new_tip: CommitSha,
        new_tree: String,
        resolved_files: Vec<String>,
        resolver_names: Vec<String>,
    },
    Conflicted {
        conflicting_files: Vec<String>,
        regen_failure: Option<String>,
    },
}

/// Result of attempting `[[queue.conflict_resolvers]]` on one conflicted merge.
enum AutoResolveOutcome {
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
    fn into_result(self) -> Result<(String, Vec<String>), Option<String>> {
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

/// Bytes of combined `regenerate` stdout/stderr retained for failure diagnostics.
const REGEN_OUTPUT_TAIL_BYTES: usize = 4096;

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

/// `true` when `path`'s parent directory resolves (symlinks followed) inside `root_real`.
fn parent_is_inside(path: &Path, root_real: &Path) -> bool {
    path.parent()
        .and_then(|p| std::fs::canonicalize(p).ok())
        .is_some_and(|p| p.starts_with(root_real))
}

/// Removes a file, symlink (never its target), or directory tree; absent paths are fine.
fn remove_path_if_exists(path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

pub use locktender_core::path_matches_any;

#[derive(Debug, Clone)]
pub struct GitEngine {
    bare_dir: PathBuf,
    slots_dir: PathBuf,
    network: NetworkLimits,
}

impl GitEngine {
    pub fn new(bare_dir: impl Into<PathBuf>, slots_dir: impl Into<PathBuf>) -> Self {
        Self {
            bare_dir: bare_dir.into(),
            slots_dir: slots_dir.into(),
            network: NetworkLimits::default(),
        }
    }

    #[must_use]
    pub fn with_network_limits(mut self, network: NetworkLimits) -> Self {
        self.network = network;
        self
    }

    pub fn network_limits(&self) -> &NetworkLimits {
        &self.network
    }

    /// Aborts running and future fetches and pushes of this engine and all its clones (shutdown).
    pub fn cancel_network(&self) {
        self.network.cancel.store(true, Ordering::Relaxed);
    }

    pub fn bare_dir(&self) -> &Path {
        &self.bare_dir
    }

    pub fn slots_dir(&self) -> &Path {
        &self.slots_dir
    }

    pub fn slot_path(&self, slot: SlotId) -> PathBuf {
        self.slots_dir.join(format!("slot-{slot}"))
    }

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

    /// Initializes `bare.git` against `remote_url` if not yet present, or updates `origin` URL.
    pub fn ensure_bare_repo(&self, remote_url: &str) -> Result<(), GitError> {
        if !self.bare_dir.join("HEAD").exists() {
            if let Some(parent) = self.bare_dir.parent() {
                std::fs::create_dir_all(parent).map_err(|source| GitError::Io {
                    cmd: format!("mkdir -p {}", parent.display()),
                    source,
                })?;
            }
            // Cloned aside and renamed: an interrupted clone must not pass for a complete one.
            let partial = self.bare_dir.with_extension("git.partial");
            let fs_err = |what: &str, source| GitError::Io {
                cmd: format!("{what} {}", partial.display()),
                source,
            };
            remove_path_if_exists(&partial).map_err(|e| fs_err("rm -rf", e))?;
            let partial_str = partial.to_string_lossy().into_owned();
            let clone_args = ["clone", "--bare", remote_url, &partial_str];
            let cmd_desc = format!("git {}", clone_args.join(" "));
            let mut clone = network_git();
            clone.args(clone_args);
            let limits = NetworkLimits {
                timeout: self.network.timeout.max(CLONE_TIMEOUT),
                cancel: Arc::clone(&self.network.cancel),
            };
            stdout_or_failure(&run_network_git(clone, &cmd_desc, &limits)?, cmd_desc)?;
            std::fs::rename(&partial, &self.bare_dir).map_err(|e| fs_err("mv", e))?;
            // Enable commit-graph generation numbers in bare.git for O(1) ancestry & faster merge-tree.
            let _ = self.run_bare(&[
                "config",
                "remote.origin.fetch",
                "+refs/heads/*:refs/remotes/origin/*",
            ]);
            let _ = self.run_bare(&["config", "core.commitGraph", "true"]);
            let _ = self.run_bare(&["config", "fetch.writeCommitGraph", "true"]);
            let _ = self.run_bare(&["config", "gc.writeCommitGraph", "true"]);
        } else {
            let _ = self.run_bare(&["remote", "set-url", "origin", remote_url]);
        }
        Ok(())
    }

    /// Fetches branch heads into `bare.git` and mirrors `refs/remotes/origin/main` to `refs/heads/main`
    /// for detached worktree scripts that compute `git merge-base HEAD main`.
    pub fn fetch_origin(&self) -> Result<(), GitError> {
        self.fetch_origin_for_branch("main", &[])
    }

    /// Fetches branch heads alongside any adapter-configured Forge refspecs (defaulting mirror to `main`).
    pub fn fetch_origin_with_refspecs(&self, extra_refspecs: &[String]) -> Result<(), GitError> {
        self.fetch_origin_for_branch("main", extra_refspecs)
    }

    /// Fetches branch heads alongside any adapter-configured Forge refspecs and mirrors
    /// `refs/remotes/origin/<target_branch>` onto `refs/heads/<target_branch>` inside `bare.git`.
    pub fn fetch_origin_for_branch(
        &self,
        target_branch: &str,
        extra_refspecs: &[String],
    ) -> Result<(), GitError> {
        let mut args: Vec<&str> = vec![
            "fetch",
            "--prune",
            "--no-tags",
            "origin",
            "+refs/heads/*:refs/remotes/origin/*",
        ];
        for spec in extra_refspecs {
            let trimmed = spec.trim();
            if !trimmed.is_empty() {
                args.push(trimmed);
            }
        }
        self.run_bare_network(&args)?;
        let branch = target_branch.trim();
        if !branch.is_empty() {
            self.sync_local_branch_ref(branch);
        }
        if branch != "main" {
            self.sync_local_branch_ref("main");
        }
        Ok(())
    }

    /// Mirrors `refs/remotes/origin/<branch>` onto `refs/heads/<branch>` inside `bare.git`.
    pub fn sync_local_branch_ref(&self, branch: &str) {
        let remote_ref = format!("refs/remotes/origin/{branch}");
        let local_ref = format!("refs/heads/{branch}");
        if let Ok(oid) = self.rev_parse(&remote_ref) {
            let _ = self.run_bare(&["update-ref", &local_ref, oid.as_str()]);
        }
    }

    /// Resolves a ref or revision expression inside `bare.git` to a full 40-char `CommitSha`.
    pub fn rev_parse(&self, rev: &str) -> Result<CommitSha, GitError> {
        let out = self.run_bare(&["rev-parse", "--verify", rev])?;
        let sha = out.trim();
        if sha.is_empty() {
            return Err(GitError::EmptyOutput {
                cmd: format!("git rev-parse --verify {rev}"),
            });
        }
        Ok(CommitSha(sha.to_owned()))
    }

    /// Checks whether `ancestor` is reachable from `descendant`.
    pub fn is_ancestor(
        &self,
        ancestor: &CommitSha,
        descendant: &CommitSha,
    ) -> Result<bool, GitError> {
        let cmd_desc = format!(
            "git merge-base --is-ancestor {} {}",
            ancestor.as_str(),
            descendant.as_str()
        );
        let output = local_git()
            .arg("--git-dir")
            .arg(&self.bare_dir)
            .args([
                "merge-base",
                "--is-ancestor",
                ancestor.as_str(),
                descendant.as_str(),
            ])
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;

        match output.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            code => Err(GitError::CommandFailed {
                cmd: cmd_desc,
                code,
                stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            }),
        }
    }

    /// Lists file paths changed between two trees (`git diff --name-only base head`).
    pub fn changed_files(
        &self,
        base: &CommitSha,
        head: &CommitSha,
    ) -> Result<BTreeSet<String>, GitError> {
        let out = self.run_bare(&["diff", "--name-only", base.as_str(), head.as_str()])?;
        Ok(out
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(ToOwned::to_owned)
            .collect())
    }

    /// Lists file paths modified by a PR branch relative to its merge-base with `target`
    /// (`git diff --name-only target...pr_head`), unaffected by subsequent commits on `target`.
    pub fn pr_changed_files(
        &self,
        target: &CommitSha,
        pr_head: &CommitSha,
    ) -> Result<BTreeSet<String>, GitError> {
        let range = format!("{}...{}", target.as_str(), pr_head.as_str());
        let out = self.run_bare(&["diff", "--name-only", &range])?;
        Ok(out
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(ToOwned::to_owned)
            .collect())
    }

    /// Runs a 3-way merge purely in `bare.git` object memory without touching any worktree.
    pub fn check_merge_tree(
        &self,
        lhs_commit: &CommitSha,
        rhs_commit: &CommitSha,
    ) -> Result<MergeTreeOutcome, GitError> {
        self.check_merge_tree_inner(None, lhs_commit, rhs_commit)
    }

    /// Runs a 3-way merge with an explicit `--merge-base=<base_oid>` purely in `bare.git` memory
    /// (used for worktree-free multi-commit linear rebase replay in `RFC 0006` Section 5).
    pub fn check_merge_tree_with_base(
        &self,
        base_oid: &str,
        lhs_commit: &CommitSha,
        rhs_commit: &CommitSha,
    ) -> Result<MergeTreeOutcome, GitError> {
        self.check_merge_tree_inner(Some(base_oid), lhs_commit, rhs_commit)
    }

    fn check_merge_tree_inner(
        &self,
        explicit_base: Option<&str>,
        lhs_commit: &CommitSha,
        rhs_commit: &CommitSha,
    ) -> Result<MergeTreeOutcome, GitError> {
        let base_flag = explicit_base.map(|b| format!("--merge-base={b}"));
        let cmd_desc = format!(
            "git merge-tree --write-tree --name-only --no-messages {} {} {}",
            base_flag.as_deref().unwrap_or(""),
            lhs_commit.as_str(),
            rhs_commit.as_str()
        );
        let mut cmd = local_git();
        cmd.arg("--git-dir").arg(&self.bare_dir).args([
            "merge-tree",
            "--write-tree",
            "--name-only",
            "--no-messages",
        ]);
        if let Some(ref flag) = base_flag {
            cmd.arg(flag);
        }
        let output = cmd
            .args([lhs_commit.as_str(), rhs_commit.as_str()])
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        if output.status.success() {
            let tree_oid = stdout
                .lines()
                .next()
                .map(str::trim)
                .filter(|s| is_valid_git_oid(s))
                .ok_or_else(|| GitError::CommandFailed {
                    cmd: cmd_desc.clone(),
                    code: output.status.code(),
                    stderr: if stderr.is_empty() {
                        format!("invalid tree OID in merge-tree stdout: `{}`", stdout.trim())
                    } else {
                        stderr.clone()
                    },
                })?
                .to_owned();
            return Ok(MergeTreeOutcome::Clean { tree_oid });
        }

        if output.status.code() == Some(1) {
            let mut lines = stdout.lines();
            let conflicted_tree_oid = lines.next().map(str::trim).unwrap_or("").to_owned();
            let files: Vec<String> = lines
                .map(str::trim)
                .take_while(|line| !line.is_empty())
                .map(ToOwned::to_owned)
                .collect();
            // Only classify exit 1 as a merge conflict when stdout carries a valid 40/64-hex
            // conflicted tree OID AND at least one conflicted file path; otherwise (e.g. an
            // unfetched/unknown SHA race or unrelated-histories error with empty stdout) return
            // `Err(GitError::CommandFailed)` so valid PRs are never falsely rejected as conflicts!
            if is_valid_git_oid(&conflicted_tree_oid) && !files.is_empty() {
                return Ok(MergeTreeOutcome::Conflicted {
                    conflicted_tree_oid,
                    conflicting_files: files,
                });
            }
        }

        Err(GitError::CommandFailed {
            cmd: cmd_desc,
            code: output.status.code(),
            stderr,
        })
    }

    /// Folds all `candidates` onto `base_sha` as a chain of genuine 2-parent `--no-ff` merge commits.
    pub fn build_no_ff_chain(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
    ) -> Result<MergeChainResult, GitError> {
        self.build_batch_chain_up_to(
            batch_id,
            base_sha,
            candidates,
            candidates.len(),
            MergeStrategy::NoFf,
        )
    }

    /// Folds all `candidates` onto `base_sha` using the specified `MergeStrategy` (`no_ff`, `squash`, or `rebase`).
    pub fn build_batch_chain(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
        strategy: MergeStrategy,
    ) -> Result<MergeChainResult, GitError> {
        self.build_batch_chain_up_to(batch_id, base_sha, candidates, candidates.len(), strategy)
    }

    /// Greedily folds up to `max_prs` non-conflicting candidates from `candidates` onto `base_sha` using `--no-ff`.
    pub fn build_no_ff_chain_up_to(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
        max_prs: usize,
    ) -> Result<MergeChainResult, GitError> {
        self.build_batch_chain_up_to(batch_id, base_sha, candidates, max_prs, MergeStrategy::NoFf)
    }

    /// Greedily folds up to `max_prs` non-conflicting candidates from `candidates` onto `base_sha`
    /// under `strategy` (`no_ff`, `squash`, or worktree-free multi-commit `rebase`),
    /// ejecting conflicting PRs in milliseconds and backfilling from subsequent pool candidates.
    pub fn build_batch_chain_up_to(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
        max_prs: usize,
        strategy: MergeStrategy,
    ) -> Result<MergeChainResult, GitError> {
        self.build_batch_chain_up_to_with_resolvers(
            batch_id,
            base_sha,
            candidates,
            max_prs,
            strategy,
            &ConflictResolveContext::default(),
        )
    }

    /// Greedily folds up to `max_prs` candidates onto `base_sha`, automatically resolving conflicts
    /// when **100%** of a PR's `conflicting_files` match `resolve_ctx.resolvers` (`[[queue.conflict_resolvers]]`).
    pub fn build_batch_chain_up_to_with_resolvers(
        &self,
        batch_id: BatchId,
        base_sha: &CommitSha,
        candidates: &[CandidatePr],
        max_prs: usize,
        strategy: MergeStrategy,
        resolve_ctx: &ConflictResolveContext<'_>,
    ) -> Result<MergeChainResult, GitError> {
        let cap = max_prs.max(1);
        let mut acc = base_sha.clone();
        let mut current_tree = self
            .run_bare(&["rev-parse", &format!("{}^{{tree}}", acc.as_str())])?
            .trim()
            .to_owned();
        let mut included_prs = Vec::with_capacity(cap.min(candidates.len()));
        let mut noop_prs = Vec::new();
        let mut rejected_conflicts = Vec::new();
        let mut auto_resolved = Vec::new();
        let mut regen_failures = Vec::new();

        // Whole-tree trust guard: `Regenerate` executes the tree it heals (`npm install`, `go generate`),
        // so it may run only while EVERY commit in that tree is trusted. `chain_trusted` starts from the
        // caller's base attestation and is cleared permanently once any fork PR is folded into `acc`;
        // from then on (and for fork PRs themselves) only pure in-memory resolvers apply.
        let untrusted_resolvers: Vec<ConflictResolverRule> = resolve_ctx
            .resolvers
            .iter()
            .filter(|r| r.strategy != ConflictResolveStrategy::Regenerate)
            .cloned()
            .collect();
        let untrusted_ctx = ConflictResolveContext {
            resolvers: &untrusted_resolvers,
            work_slot: None,
            ci_slot: None,
            preserve_caches: &[],
            sandbox: None,
            trusted_base: false,
        };
        let mut chain_trusted = resolve_ctx.trusted_base;

        for pr in candidates {
            if included_prs.len() >= cap {
                break;
            }
            let effective_ctx = if chain_trusted && !pr.is_fork {
                resolve_ctx
            } else {
                &untrusted_ctx
            };
            match strategy {
                MergeStrategy::NoFf | MergeStrategy::Squash => {
                    let resolved_outcome = match self.check_merge_tree(&acc, &pr.head_sha)? {
                        MergeTreeOutcome::Clean { tree_oid } => Ok((tree_oid, None)),
                        MergeTreeOutcome::Conflicted {
                            conflicted_tree_oid,
                            conflicting_files,
                        } => match self
                            .try_auto_resolve_conflicted_tree(
                                None,
                                &acc,
                                &pr.head_sha,
                                &conflicted_tree_oid,
                                &conflicting_files,
                                effective_ctx,
                            )?
                            .into_result()
                        {
                            Ok((healed_tree, resolver_names)) => Ok((
                                healed_tree,
                                Some(AutoResolvedConflict {
                                    pr: pr.number,
                                    files: conflicting_files,
                                    resolvers: resolver_names,
                                }),
                            )),
                            Err(regen_failure) => Err((conflicting_files, regen_failure)),
                        },
                    };

                    match resolved_outcome {
                        Ok((tree_oid, healed_meta)) => {
                            if tree_oid == current_tree {
                                noop_prs.push(pr.number);
                                continue;
                            }
                            if strategy == MergeStrategy::NoFf {
                                let message = format!(
                                    "Merge PR #{}: {} [locktender batch {}]",
                                    pr.number, pr.title, batch_id
                                );
                                acc = self.commit_merge_tree(
                                    &tree_oid,
                                    &acc,
                                    &pr.head_sha,
                                    &message,
                                )?;
                            } else {
                                let (author_name, author_email, _) =
                                    self.read_commit_author_and_body(&pr.head_sha);
                                let message = format!(
                                    "{} (#{}) [locktender batch {}]",
                                    pr.title, pr.number, batch_id
                                );
                                acc = self.commit_linear_tree(
                                    &tree_oid,
                                    &acc,
                                    &author_name,
                                    &author_email,
                                    &message,
                                )?;
                            }
                            current_tree = tree_oid;
                            included_prs.push(pr.number);
                            chain_trusted &= !pr.is_fork;
                            if let Some(meta) = healed_meta {
                                auto_resolved.push(meta);
                            }
                        }
                        Err((conflicting_files, regen_failure)) => {
                            if let Some(detail) = regen_failure {
                                regen_failures.push((pr.number, detail));
                            }
                            rejected_conflicts.push((pr.number, conflicting_files));
                        }
                    }
                }
                MergeStrategy::Rebase => {
                    match self.replay_pr_commits_linear(
                        &acc,
                        &current_tree,
                        &pr.head_sha,
                        effective_ctx,
                    )? {
                        RebaseReplayOutcome::Noop => {
                            noop_prs.push(pr.number);
                        }
                        RebaseReplayOutcome::Clean {
                            new_tip,
                            new_tree,
                            resolved_files,
                            resolver_names,
                        } => {
                            acc = new_tip;
                            current_tree = new_tree;
                            included_prs.push(pr.number);
                            chain_trusted &= !pr.is_fork;
                            if !resolved_files.is_empty() {
                                auto_resolved.push(AutoResolvedConflict {
                                    pr: pr.number,
                                    files: resolved_files,
                                    resolvers: resolver_names,
                                });
                            }
                        }
                        RebaseReplayOutcome::Conflicted {
                            conflicting_files,
                            regen_failure,
                        } => {
                            if let Some(detail) = regen_failure {
                                regen_failures.push((pr.number, detail));
                            }
                            rejected_conflicts.push((pr.number, conflicting_files));
                        }
                    }
                }
            }
        }

        // Align `work_slot` to the final assembled `acc` so the upcoming `StartSlotRun` hits the
        // zero-checkout fast path (`regenerate` itself ran in the separate `regen-<slot>` worktree).
        // `acc` lands in a CI slot, so it goes through the cache-namespace switch with the trust of
        // the tree itself: once a fork PR is folded in, the trusted caches are parked BEFORE any of
        // its files are written.
        if !auto_resolved.is_empty()
            && let Some(slot) = resolve_ctx.ci_slot
            && resolve_ctx.work_slot == Some(slot)
        {
            let _ = self.prepare_slot_worktree_for_ci(
                slot,
                &acc,
                resolve_ctx.preserve_caches,
                CacheNamespace::from_trusted(chain_trusted),
            );
        }

        Ok(MergeChainResult {
            tip_sha: acc,
            included_prs,
            noop_prs,
            rejected_conflicts,
            auto_resolved,
            regen_failures,
        })
    }

    /// Computes `MainDriftInput` (`RFC 0002` Section 4) when `main` advances from `old_base` to `new_main`
    /// while a batch (`batch_tip`) is running.
    #[allow(clippy::too_many_arguments)]
    pub fn analyze_main_drift(
        &self,
        old_base: &CommitSha,
        new_main: &CommitSha,
        batch_tip: &CommitSha,
        candidates: &[CandidatePr],
        global_trigger_paths: &[String],
        fast_track_paths: &[String],
        elapsed_ratio_pct: u8,
    ) -> Result<MainDriftInput, GitError> {
        self.analyze_main_drift_with_resolvers(
            old_base,
            new_main,
            batch_tip,
            candidates,
            global_trigger_paths,
            fast_track_paths,
            &[],
            elapsed_ratio_pct,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn analyze_main_drift_with_resolvers(
        &self,
        old_base: &CommitSha,
        new_main: &CommitSha,
        batch_tip: &CommitSha,
        candidates: &[CandidatePr],
        global_trigger_paths: &[String],
        fast_track_paths: &[String],
        resolvers: &[ConflictResolverRule],
        elapsed_ratio_pct: u8,
    ) -> Result<MainDriftInput, GitError> {
        match self.check_merge_tree(new_main, batch_tip)? {
            MergeTreeOutcome::Conflicted {
                conflicting_files, ..
            } => {
                // If 100% of conflicting drift files are covered by `[[queue.conflict_resolvers]]`
                // (and no fork PR would require `Regenerate`), signal a rebuild onto `new_main`.
                let any_fork = candidates.iter().any(|c| c.is_fork);
                let drift_resolvers: Vec<ConflictResolverRule> = if any_fork {
                    resolvers
                        .iter()
                        .filter(|r| r.strategy != ConflictResolveStrategy::Regenerate)
                        .cloned()
                        .collect()
                } else {
                    resolvers.to_vec()
                };
                if match_conflict_resolvers(&conflicting_files, &drift_resolvers).is_some() {
                    return Ok(MainDriftInput {
                        has_git_conflict: false,
                        conflicting_prs: Vec::new(),
                        touched_global_trigger: true,
                        paths_overlap: true,
                        main_only_touched_fast_paths: false,
                        elapsed_ratio_pct,
                    });
                }

                // Pinpoint which specific PR(s) in the batch have unresolvable conflicts with `new_main`
                // without ever executing `Regenerate` commands inside drift inspection.
                let pure_resolvers: Vec<ConflictResolverRule> = resolvers
                    .iter()
                    .filter(|r| r.strategy != ConflictResolveStrategy::Regenerate)
                    .cloned()
                    .collect();
                let chain = self.build_batch_chain_up_to_with_resolvers(
                    0,
                    new_main,
                    candidates,
                    candidates.len(),
                    MergeStrategy::NoFf,
                    &ConflictResolveContext {
                        resolvers: &pure_resolvers,
                        work_slot: None,
                        ci_slot: None,
                        preserve_caches: &[],
                        sandbox: None,
                        trusted_base: false,
                    },
                )?;
                let culprits = if !chain.rejected_conflicts.is_empty() {
                    chain.rejected_conflicts
                } else {
                    candidates
                        .first()
                        .map(|c| vec![(c.number, conflicting_files)])
                        .unwrap_or_default()
                };
                Ok(MainDriftInput {
                    has_git_conflict: true,
                    conflicting_prs: culprits,
                    touched_global_trigger: true,
                    paths_overlap: true,
                    main_only_touched_fast_paths: false,
                    elapsed_ratio_pct,
                })
            }
            MergeTreeOutcome::Clean { .. } => {
                let main_diff = self.changed_files(old_base, new_main)?;
                let batch_diff = self.changed_files(old_base, batch_tip)?;

                let touched_global_trigger = main_diff
                    .iter()
                    .any(|p| path_matches_any(p, global_trigger_paths));
                let paths_overlap = !main_diff.is_disjoint(&batch_diff);
                let main_only_touched_fast_paths = !main_diff.is_empty()
                    && main_diff
                        .iter()
                        .all(|p| path_matches_any(p, fast_track_paths));

                Ok(MainDriftInput {
                    has_git_conflict: false,
                    conflicting_prs: Vec::new(),
                    touched_global_trigger,
                    paths_overlap,
                    main_only_touched_fast_paths,
                    elapsed_ratio_pct,
                })
            }
        }
    }

    /// Prepares a persistent warm worktree `slots/slot-<id>` at `commit_sha`, preserving
    /// configured cache folders (`target`, `node_modules`, `.cache`) while cleaning stale files.
    ///
    /// The slot is writable by CI and `regenerate` code, so every host git command here runs with the
    /// host-side admin dir as explicit `--git-dir` (never the worktree's own `.git` entry) plus
    /// [`HOST_GIT_CONFIG`], and `<slot>/.git` is rewritten to its expected `gitdir:` pointer first.
    ///
    /// Private: it ignores cache namespaces, so it may only run once the slot's recorded occupant
    /// already equals the namespace of `commit_sha` (see [`Self::prepare_slot_worktree_for_ci`]).
    fn prepare_slot_worktree(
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
    fn regen_worktree_path(&self, work_slot: SlotId) -> PathBuf {
        self.slots_dir.join(format!("regen-{work_slot}"))
    }

    /// Prepares the worktree at `slot_dir` (see [`Self::prepare_slot_worktree`]), also returning its
    /// host-side admin dir. `clean_first` additionally runs the `git clean` before the checkout.
    fn prepare_worktree_at(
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

    /// Atomically fast-forwards `refs/heads/<target_branch>` on `origin` from `expected_base` to `new_tip`
    /// using both local `is_ancestor(expected_base, new_tip)` verification (forward-only, never rewinds)
    /// AND server-side `--force-with-lease=refs/heads/<target>:<expected_base>` Compare-And-Swap
    /// (rejecting the push if remote moved forward OR was rewound backwards to an ancestor).
    pub fn fast_forward_remote(
        &self,
        expected_base: &CommitSha,
        new_tip: &CommitSha,
        target_branch: &str,
    ) -> Result<FastForwardOutcome, GitError> {
        self.push_branch_cas_fast_forward(expected_base, new_tip, target_branch, false)
    }

    /// Atomically fast-forwards `refs/heads/<branch>` on `origin` from `expected_head` to `new_tip`
    /// with exact `--force-with-lease` CAS + local `is_ancestor` check, optionally passing `-o ci.skip`.
    pub fn push_branch_cas_fast_forward(
        &self,
        expected_head: &CommitSha,
        new_tip: &CommitSha,
        branch: &str,
        push_ci_skip: bool,
    ) -> Result<FastForwardOutcome, GitError> {
        if !self.is_ancestor(expected_head, new_tip)? {
            return Ok(FastForwardOutcome::RejectedNonFastForward {
                detail: format!(
                    "expected_base {} is not an ancestor of {}",
                    expected_head.as_str(),
                    new_tip.as_str()
                ),
            });
        }

        let lease = format!(
            "--force-with-lease=refs/heads/{branch}:{}",
            expected_head.as_str()
        );
        let refspec = format!("{}:refs/heads/{branch}", new_tip.as_str());
        let cmd_desc = format!("git push {lease} origin {refspec}");
        let mut cmd = network_git();
        cmd.arg("--git-dir")
            .arg(&self.bare_dir)
            .arg("push")
            .arg(&lease);
        if push_ci_skip {
            cmd.args(["-o", "ci.skip"]);
        }
        cmd.args(["origin", &refspec]);
        let output = run_network_git(cmd, &cmd_desc, &self.network)?;

        if output.status.success() {
            // Keep local remote-tracking ref in sync immediately.
            let tracking_ref = format!("refs/remotes/origin/{branch}");
            let _ = self.run_bare(&["update-ref", &tracking_ref, new_tip.as_str()]);
            return Ok(FastForwardOutcome::Updated);
        }

        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        if stderr.contains("[remote rejected]") {
            return Ok(FastForwardOutcome::RejectedByRemotePolicy { detail: stderr });
        }
        if stderr.contains("non-fast-forward")
            || stderr.contains("fetch first")
            || stderr.contains("stale info")
            || stderr.contains("[rejected]")
        {
            return Ok(FastForwardOutcome::RejectedNonFastForward { detail: stderr });
        }

        Err(GitError::CommandFailed {
            cmd: cmd_desc,
            code: output.status.code(),
            stderr,
        })
    }

    /// Inspects an open PR/MR branch (`pr_head_sha`) against `target_sha` in `bare.git` memory (`~10 ms`).
    /// - If clean or already up-to-date: returns `CleanOrUpToDate` (never creates unnecessary merge commits).
    /// - If 100% of conflicts match `ctx.resolvers`: runs resolvers and constructs a 2-parent merge commit
    ///   `-p <pr_head_sha> -p <target_sha>` ready for non-force CAS fast-forward push onto the PR branch.
    /// - Otherwise: returns `CodeConflict { conflicting_files }` for deduplicated author/agent notification.
    ///
    /// `Regenerate` resolvers apply only when `ctx.trusted_base` attests `target_sha` and `pr_is_fork`
    /// is `false`; otherwise only pure in-memory resolvers (`ours`/`theirs`/`union`) are considered.
    pub fn build_branch_sync_merge_commit(
        &self,
        _pr_number: PrNumber,
        pr_head_sha: &CommitSha,
        target_sha: &CommitSha,
        commit_message: &str,
        pr_is_fork: bool,
        ctx: &ConflictResolveContext<'_>,
    ) -> Result<BranchSyncOutcome, GitError> {
        if self.is_ancestor(target_sha, pr_head_sha)? {
            return Ok(BranchSyncOutcome::CleanOrUpToDate);
        }

        match self.check_merge_tree(target_sha, pr_head_sha)? {
            MergeTreeOutcome::Clean { .. } => Ok(BranchSyncOutcome::CleanOrUpToDate),
            MergeTreeOutcome::Conflicted {
                conflicted_tree_oid,
                conflicting_files,
            } => {
                let untrusted_resolvers: Vec<ConflictResolverRule>;
                let untrusted_ctx;
                let ctx = if ctx.trusted_base && !pr_is_fork {
                    ctx
                } else {
                    untrusted_resolvers = ctx
                        .resolvers
                        .iter()
                        .filter(|r| r.strategy != ConflictResolveStrategy::Regenerate)
                        .cloned()
                        .collect();
                    untrusted_ctx = ConflictResolveContext {
                        resolvers: &untrusted_resolvers,
                        work_slot: None,
                        ci_slot: None,
                        preserve_caches: &[],
                        sandbox: None,
                        trusted_base: false,
                    };
                    &untrusted_ctx
                };
                let Some(plan) = match_conflict_resolvers(&conflicting_files, ctx.resolvers) else {
                    return Ok(BranchSyncOutcome::CodeConflict {
                        conflicting_files,
                        regen_failure: None,
                    });
                };
                let needs_slot = plan
                    .iter()
                    .any(|(_, rule)| rule.strategy == ConflictResolveStrategy::Regenerate);
                if needs_slot && ctx.work_slot.is_none() {
                    return Ok(BranchSyncOutcome::DeferredNeedWarmSlot);
                }

                match self
                    .try_auto_resolve_conflicted_tree(
                        None,
                        target_sha,
                        pr_head_sha,
                        &conflicted_tree_oid,
                        &conflicting_files,
                        ctx,
                    )?
                    .into_result()
                {
                    Ok((resolved_tree_oid, used_resolvers)) => {
                        let new_branch_tip = self.commit_merge_tree(
                            &resolved_tree_oid,
                            pr_head_sha,
                            target_sha,
                            commit_message,
                        )?;
                        Ok(BranchSyncOutcome::AutoHealed {
                            new_branch_tip,
                            healed_files: conflicting_files,
                            used_resolvers,
                        })
                    }
                    Err(regen_failure) => Ok(BranchSyncOutcome::CodeConflict {
                        conflicting_files,
                        regen_failure,
                    }),
                }
            }
        }
    }

    fn commit_merge_tree(
        &self,
        tree_oid: &str,
        first_parent: &CommitSha,
        second_parent: &CommitSha,
        message: &str,
    ) -> Result<CommitSha, GitError> {
        let cmd_desc = format!("git commit-tree {tree_oid}");
        let output = local_git()
            .arg("--git-dir")
            .arg(&self.bare_dir)
            .env("GIT_AUTHOR_NAME", "locktender-bot")
            .env("GIT_AUTHOR_EMAIL", "locktender-bot@localhost")
            .env("GIT_COMMITTER_NAME", "locktender-bot")
            .env("GIT_COMMITTER_EMAIL", "locktender-bot@localhost")
            .args([
                "commit-tree",
                tree_oid,
                "-p",
                first_parent.as_str(),
                "-p",
                second_parent.as_str(),
                "-m",
                message,
            ])
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;

        if !output.status.success() {
            return Err(GitError::CommandFailed {
                cmd: cmd_desc,
                code: output.status.code(),
                stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }

        let sha = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if sha.is_empty() {
            return Err(GitError::EmptyOutput { cmd: cmd_desc });
        }
        Ok(CommitSha(sha))
    }

    fn commit_linear_tree(
        &self,
        tree_oid: &str,
        parent: &CommitSha,
        author_name: &str,
        author_email: &str,
        message: &str,
    ) -> Result<CommitSha, GitError> {
        let cmd_desc = format!("git commit-tree {tree_oid} -p {}", parent.as_str());
        let output = local_git()
            .arg("--git-dir")
            .arg(&self.bare_dir)
            .env("GIT_AUTHOR_NAME", author_name)
            .env("GIT_AUTHOR_EMAIL", author_email)
            .env("GIT_COMMITTER_NAME", "locktender-bot")
            .env("GIT_COMMITTER_EMAIL", "locktender-bot@localhost")
            .args([
                "commit-tree",
                tree_oid,
                "-p",
                parent.as_str(),
                "-m",
                message,
            ])
            .output()
            .map_err(|source| GitError::Io {
                cmd: cmd_desc.clone(),
                source,
            })?;

        if !output.status.success() {
            return Err(GitError::CommandFailed {
                cmd: cmd_desc,
                code: output.status.code(),
                stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
            });
        }
        let sha = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if sha.is_empty() {
            return Err(GitError::EmptyOutput { cmd: cmd_desc });
        }
        Ok(CommitSha(sha))
    }

    /// Returns the commit author's email or display name from `bare.git` for human/agent conflict routing.
    pub fn commit_author_handle(&self, commit: &CommitSha) -> Option<String> {
        let (name, email, _) = self.read_commit_author_and_body(commit);
        if !email.is_empty() && email != "locktender-bot@localhost" {
            Some(email)
        } else if !name.is_empty() && name != "locktender-bot" {
            Some(name)
        } else {
            None
        }
    }

    fn read_commit_author_and_body(&self, commit: &CommitSha) -> (String, String, String) {
        let raw = self
            .run_bare(&["log", "-1", "--format=%an%n%ae%n%B", commit.as_str()])
            .unwrap_or_default();
        let mut lines = raw.lines();
        let name = lines
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("locktender-bot")
            .to_owned();
        let email = lines
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("locktender-bot@localhost")
            .to_owned();
        let body = lines.collect::<Vec<_>>().join("\n").trim().to_owned();
        (name, email, body)
    }

    fn replay_pr_commits_linear(
        &self,
        base_tip: &CommitSha,
        base_tree: &str,
        pr_head: &CommitSha,
        resolve_ctx: &ConflictResolveContext<'_>,
    ) -> Result<RebaseReplayOutcome, GitError> {
        let merge_base = self.merge_base(base_tip.as_str(), pr_head.as_str())?;
        let range = format!("{merge_base}..{}", pr_head.as_str());
        let rev_list = self.run_bare(&["rev-list", "--reverse", "--first-parent", &range])?;
        let commits: Vec<&str> = rev_list
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        if commits.is_empty() {
            return Ok(RebaseReplayOutcome::Noop);
        }

        let mut cur_tip = base_tip.clone();
        let mut cur_tree = base_tree.to_owned();
        let mut resolved_files = Vec::new();
        let mut resolver_names = Vec::new();

        for c_str in commits {
            let commit_sha = CommitSha(c_str.to_owned());
            let parent_oid = self
                .run_bare(&["rev-parse", &format!("{c_str}^")])?
                .trim()
                .to_owned();
            let tree_oid =
                match self.check_merge_tree_with_base(&parent_oid, &cur_tip, &commit_sha)? {
                    MergeTreeOutcome::Clean { tree_oid } => tree_oid,
                    MergeTreeOutcome::Conflicted {
                        conflicted_tree_oid,
                        conflicting_files,
                    } => match self
                        .try_auto_resolve_conflicted_tree(
                            Some(&parent_oid),
                            &cur_tip,
                            &commit_sha,
                            &conflicted_tree_oid,
                            &conflicting_files,
                            resolve_ctx,
                        )?
                        .into_result()
                    {
                        Ok((healed_tree, names)) => {
                            for f in conflicting_files {
                                if !resolved_files.contains(&f) {
                                    resolved_files.push(f);
                                }
                            }
                            for n in names {
                                if !resolver_names.contains(&n) {
                                    resolver_names.push(n);
                                }
                            }
                            healed_tree
                        }
                        Err(regen_failure) => {
                            return Ok(RebaseReplayOutcome::Conflicted {
                                conflicting_files,
                                regen_failure,
                            });
                        }
                    },
                };

            if tree_oid == cur_tree {
                continue;
            }
            let (author_name, author_email, body) = self.read_commit_author_and_body(&commit_sha);
            let msg = if body.is_empty() {
                format!("Rebased {}", &c_str[..c_str.len().min(8)])
            } else {
                body
            };
            cur_tip =
                self.commit_linear_tree(&tree_oid, &cur_tip, &author_name, &author_email, &msg)?;
            cur_tree = tree_oid;
        }

        if cur_tree == base_tree {
            Ok(RebaseReplayOutcome::Noop)
        } else {
            Ok(RebaseReplayOutcome::Clean {
                new_tip: cur_tip,
                new_tree: cur_tree,
                resolved_files,
                resolver_names,
            })
        }
    }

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
    fn try_auto_resolve_conflicted_tree(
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

    /// `git merge-base a b`, reporting "no common ancestor" (exit 1, empty stderr) as a self-describing
    /// permanent error instead of an opaque empty `CommandFailed`.
    fn merge_base(&self, a: &str, b: &str) -> Result<String, GitError> {
        match self.run_bare(&["merge-base", a, b]) {
            Ok(out) => {
                let oid = out.trim();
                if oid.is_empty() {
                    return Err(GitError::EmptyOutput {
                        cmd: format!("git merge-base {a} {b}"),
                    });
                }
                Ok(oid.to_owned())
            }
            Err(GitError::CommandFailed {
                cmd,
                code: Some(1),
                stderr,
            }) if stderr.trim().is_empty() => Err(GitError::CommandFailed {
                cmd,
                code: Some(1),
                stderr: format!("no common ancestor between {a} and {b} (unrelated histories)"),
            }),
            Err(err) => Err(err),
        }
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
    fn restore_slot_git_link(&self, slot_dir: &Path, admin: &Path) -> Result<(), GitError> {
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
    /// `--work-tree` and the [`HOST_GIT_CONFIG`] hardening, so nothing inside the worktree (its
    /// `.git` entry, a planted repo config, hooks, fsmonitor, filters) can execute through host git.
    fn run_slot_git(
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

    fn run_bare(&self, args: &[&str]) -> Result<String, GitError> {
        let cmd_desc = format!(
            "git --git-dir={} {}",
            self.bare_dir.display(),
            args.join(" ")
        );
        let mut cmd = local_git();
        cmd.arg("--git-dir").arg(&self.bare_dir).args(args);
        run_git_output(cmd, cmd_desc)
    }

    /// [`Self::run_bare`] for commands that reach `origin` (see [`network_git`]).
    fn run_bare_network(&self, args: &[&str]) -> Result<String, GitError> {
        let cmd_desc = format!(
            "git --git-dir={} {}",
            self.bare_dir.display(),
            args.join(" ")
        );
        let mut cmd = network_git();
        cmd.arg("--git-dir").arg(&self.bare_dir).args(args);
        stdout_or_failure(&run_network_git(cmd, &cmd_desc, &self.network)?, cmd_desc)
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

fn is_allowed_regen_env_key(key: &str) -> bool {
    // Strict allowlist for host-mode `regenerate` commands: drops `SSH_AUTH_SOCK`, forge tokens,
    // webhook secrets, cloud keys, and any unknown host credential by default (`env_clear()`).
    // `HOME`/`XDG_CONFIG_HOME`/`XDG_DATA_HOME` are excluded: they locate `~/.git-credentials`,
    // `gh` tokens, and `.npmrc` auth (`HOME` is replaced by a fresh empty directory instead).
    const EXACT_ALLOW: &[&str] = &[
        "PATH",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "TEMP",
        "TMP",
        "LANG",
        "TERM",
        "NO_COLOR",
        "CI",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "RUSTC_WRAPPER",
        "GOPATH",
        "GOMODCACHE",
        "GOCACHE",
        "NPM_CONFIG_CACHE",
        "PNPM_HOME",
        "BUN_INSTALL",
        "XDG_CACHE_HOME",
    ];
    // Prefix-allowed families never pass credential-bearing members
    // (e.g. `SCCACHE_AZURE_CONNECTION_STRING`, `SCCACHE_REDIS_PASSWORD`).
    const SECRET_MARKERS: &[&str] = &[
        "KEY",
        "SECRET",
        "TOKEN",
        "PASSWORD",
        "CREDENTIAL",
        "CONNECTION_STRING",
        "AUTH",
        "REDIS",
    ];
    if EXACT_ALLOW
        .iter()
        .any(|allowed| key.eq_ignore_ascii_case(allowed))
    {
        return true;
    }
    let upper = key.to_ascii_uppercase();
    (upper.starts_with("LC_") || upper.starts_with("SCCACHE_"))
        && !SECRET_MARKERS.iter().any(|m| upper.contains(m))
}

/// Command-scope git config for every host-mode `regenerate` run: no system/global config, no
/// prompts, no credential helper (incl. `bare.git` config), and an unusable `origin` push URL so
/// the generator cannot push with host credentials.
const REGEN_GIT_ENV: &[(&str, &str)] = &[
    ("GIT_CONFIG_NOSYSTEM", "1"),
    ("GIT_CONFIG_GLOBAL", "/dev/null"),
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GIT_CONFIG_COUNT", "2"),
    ("GIT_CONFIG_KEY_0", "credential.helper"),
    ("GIT_CONFIG_VALUE_0", ""),
    ("GIT_CONFIG_KEY_1", "remote.origin.pushurl"),
    (
        "GIT_CONFIG_VALUE_1",
        "locktender-regenerate-push-disabled://",
    ),
];

/// Builds the host-mode `regenerate` command. Host mode is NOT a sandbox (it runs as the daemon's
/// own uid: `/proc/$PPID/environ`, absolute credential paths): `private_home` plus the env
/// allowlist only stop tools from picking up host credentials automatically.
fn host_regen_command(
    slot_dir: &Path,
    cmd_str: &str,
    slot_id: SlotId,
    conflict_files_env: &str,
    private_home: &Path,
) -> Command {
    let slot_env = [
        ("LOCKTENDER_SLOT_ID", slot_id.to_string()),
        ("LOCKTENDER_CONFLICT_FILES", conflict_files_env.to_owned()),
    ];
    let mut c = Command::new("sh");
    c.env_clear();
    for (k, v) in std::env::vars_os() {
        if k.to_str().is_some_and(is_allowed_regen_env_key) {
            c.env(&k, &v);
        }
    }
    // rustup/cargo default to `$HOME/.rustup` / `$HOME/.cargo`: pin them so swapping `HOME`
    // keeps toolchains resolvable.
    if let Some(real_home) = std::env::var_os("HOME").map(PathBuf::from) {
        for (key, sub) in [("RUSTUP_HOME", ".rustup"), ("CARGO_HOME", ".cargo")] {
            if std::env::var_os(key).is_none() && real_home.join(sub).is_dir() {
                c.env(key, real_home.join(sub));
            }
        }
    }
    c.env("HOME", private_home)
        .envs(REGEN_GIT_ENV.iter().copied())
        .envs(slot_env.iter().map(|(k, v)| (*k, v.as_str())))
        .arg("-c")
        .arg(cmd_str)
        .current_dir(slot_dir);
    c
}

/// Creates a fresh, private, empty directory used as `HOME` for one host-mode `regenerate` run so
/// tools never auto-load `~/.git-credentials`, `~/.config/gh`, `~/.npmrc`, or `~/.netrc`.
fn create_regen_home() -> std::io::Result<PathBuf> {
    let seq = RESOLVE_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "locktender-regen-home-{}-{seq}",
        std::process::id()
    ));
    // `create_dir` (not `_all`) fails on any pre-existing entry, including a planted symlink.
    std::fs::create_dir(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(dir)
}

/// Bounded tail of a child's combined stdout/stderr, drained by background reader threads so a
/// chatty command never blocks on a full pipe.
struct OutputTail {
    buf: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    readers: Vec<std::thread::JoinHandle<()>>,
}

impl OutputTail {
    fn capture(child: &mut std::process::Child) -> Self {
        let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut readers = Vec::with_capacity(2);
        if let Some(out) = child.stdout.take() {
            readers.push(spawn_tail_reader(out, std::sync::Arc::clone(&buf)));
        }
        if let Some(err) = child.stderr.take() {
            readers.push(spawn_tail_reader(err, std::sync::Arc::clone(&buf)));
        }
        Self { buf, readers }
    }

    /// Renders the retained tail after giving the pipes a short grace period to drain (a detached
    /// grandchild may hold them open indefinitely; its reader thread is then left to finish alone).
    fn finish(self) -> String {
        let grace = Instant::now() + Duration::from_millis(500);
        while self.readers.iter().any(|r| !r.is_finished()) && Instant::now() < grace {
            std::thread::sleep(Duration::from_millis(10));
        }
        let bytes = self.buf.lock().map(|b| b.clone()).unwrap_or_default();
        let text = String::from_utf8_lossy(&bytes);
        let text = text.trim();
        if text.is_empty() {
            "(no output)".to_owned()
        } else {
            text.to_owned()
        }
    }
}

fn spawn_tail_reader(
    mut src: impl std::io::Read + Send + 'static,
    sink: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut chunk = [0u8; 4096];
        while let Ok(n) = src.read(&mut chunk) {
            if n == 0 {
                break;
            }
            let Ok(mut tail) = sink.lock() else {
                break;
            };
            tail.extend_from_slice(&chunk[..n]);
            if tail.len() > REGEN_OUTPUT_TAIL_BYTES {
                let excess = tail.len() - REGEN_OUTPUT_TAIL_BYTES;
                tail.drain(..excess);
            }
        }
    })
}

#[cfg(unix)]
fn owner_uid_gid_spec(path: &Path) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path).ok()?;
    Some(format!("{}:{}", meta.uid(), meta.gid()))
}

#[cfg(not(unix))]
fn owner_uid_gid_spec(_path: &Path) -> Option<String> {
    None
}

/// Runs one `regenerate` command (host or container sandbox) bounded by
/// `timeout`. Returns `Err(detail)` with the exit status or timeout plus a bounded tail of its
/// combined output.
fn run_regen_command_bounded(
    slot_dir: &Path,
    cmd_str: &str,
    slot_id: SlotId,
    conflict_files_env: &str,
    timeout: Duration,
    sandbox: Option<&RegenSandbox>,
) -> Result<(), String> {
    let mut container: Option<(&str, String)> = None;
    let mut regen_home: Option<PathBuf> = None;
    let mut cmd = if let Some(RegenSandbox::Container(sb)) = sandbox {
        reap_orphan_regen_containers_once(sb);
        let seq = RESOLVE_SEQ.fetch_add(1, Ordering::Relaxed);
        // pid + start time keep names unique across daemon restarts (a crashed daemon's orphan
        // named `..._r1` must never collide with the next process's first container).
        let cname = format!(
            "locktender_{}_regen_{slot_id}_{}_{}_r{seq}",
            sb.namespace,
            std::process::id(),
            process_start_nanos()
        );
        container = Some((sb.bin.as_str(), cname.clone()));
        let mut c = Command::new(&sb.bin);
        c.args(["run", "--rm", "--init", "--name", &cname]).args([
            // `regen-<slot>`, never the bare slot id: CI's label-based orphan reaping
            // (`locktender.slot=<slot>`) must not kill a regenerate container of the same slot.
            "--label",
            &format!("locktender.slot=regen-{slot_id}"),
            "--label",
            &format!("locktender.namespace={}", sb.namespace),
            "--label",
            "locktender.kind=regenerate",
        ]);
        if sb.map_host_user
            && let Some(ug) = owner_uid_gid_spec(slot_dir)
        {
            c.args(["--user", &ug]);
        }
        if let Some(ref net) = sb.network
            && !net.trim().is_empty()
        {
            c.args(["--network", net.trim()]);
        }
        c.arg("-v")
            .arg(format!("{}:{}", slot_dir.display(), sb.workdir))
            .args(["-w", &sb.workdir]);
        if let Some(ref cache_dir) = sb.cache_mount
            && !cache_dir.trim().is_empty()
        {
            // Dedicated volume: CI containers (which run fork code) never mount it, so it cannot be
            // pre-poisoned with packages/registry entries that a trusted `regenerate` would consume.
            let vol = format!("locktender_regen_cache_{}_slot_{slot_id}", sb.namespace);
            c.arg("-v").arg(format!("{vol}:{}", cache_dir.trim()));
            c.arg("-e")
                .arg(format!("LOCKTENDER_CACHE_DIR={}", cache_dir.trim()));
        }
        for (flag, value) in default_regen_container_limits() {
            if !sb
                .extra_args
                .iter()
                .any(|a| a == flag || a.starts_with(&format!("{flag}=")))
            {
                c.arg(format!("{flag}={value}"));
            }
        }
        for extra in &sb.extra_args {
            c.arg(extra);
        }
        c.arg("-e")
            .arg(format!("LOCKTENDER_SLOT_ID={slot_id}"))
            .arg("-e")
            .arg(format!("LOCKTENDER_CONFLICT_FILES={conflict_files_env}"))
            .arg(&sb.image)
            .args(["/bin/sh", "-c", cmd_str]);
        c
    } else {
        let home =
            create_regen_home().map_err(|e| format!("failed to create private HOME: {e}"))?;
        let c = host_regen_command(slot_dir, cmd_str, slot_id, conflict_files_env, &home);
        regen_home = Some(home);
        c
    };

    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let result = wait_regen_child(cmd, timeout, container.as_ref());
    if let Some(home) = regen_home {
        let _ = std::fs::remove_dir_all(home);
    }
    result
}

/// Default `--cpus`/`--memory`/`--pids-limit` of a `regenerate` container; each is skipped when
/// `extra_args` already sets that flag. `--cpus` never exceeds the host's CPU count (docker rejects
/// larger values).
fn default_regen_container_limits() -> [(&'static str, String); 3] {
    let cpus = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .min(4);
    [
        ("--cpus", cpus.to_string()),
        ("--memory", "8g".to_owned()),
        ("--pids-limit", "4096".to_owned()),
    ]
}

/// Nanoseconds since the epoch at first use: a per-process token for container names.
fn process_start_nanos() -> u128 {
    static START: std::sync::LazyLock<u128> = std::sync::LazyLock::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    });
    *START
}

/// Before this process starts its first `regenerate` container in `sb.namespace`, removes every
/// container left in that namespace by a previous (crashed or killed) daemon: they still hold the
/// `regen-<slot>` worktree mount and would keep writing into it.
fn reap_orphan_regen_containers_once(sb: &ContainerSandboxConfig) {
    static REAPED: std::sync::Mutex<BTreeSet<(String, String)>> =
        std::sync::Mutex::new(BTreeSet::new());
    let key = (sb.bin.clone(), sb.namespace.clone());
    let Ok(mut reaped) = REAPED.lock() else {
        return;
    };
    if !reaped.insert(key) {
        return;
    }
    let Ok(out) = Command::new(&sb.bin)
        .args([
            "ps",
            "-aq",
            "--filter",
            "label=locktender.kind=regenerate",
            "--filter",
            &format!("label=locktender.namespace={}", sb.namespace),
        ])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    else {
        return;
    };
    let ids: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .map(ToOwned::to_owned)
        .collect();
    if out.status.success() && !ids.is_empty() {
        let _ = Command::new(&sb.bin)
            .args(["rm", "-f"])
            .args(&ids)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

/// `container` = `(bin, name)` to `rm -f` on abort. Whatever the outcome, the
/// child's process group is killed once it has exited, so a background process it left behind
/// cannot keep writing into the worktree (e.g. racing `restore_slot_git_link`).
fn wait_regen_child(
    mut cmd: Command,
    timeout: Duration,
    container: Option<&(&str, String)>,
) -> Result<(), String> {
    let mut child = cmd.spawn().map_err(|e| format!("failed to spawn: {e}"))?;
    let tail = OutputTail::capture(&mut child);
    let pid = child.id();
    let deadline = Instant::now() + timeout;
    let abort = |child: &mut std::process::Child| {
        if let Some((bin, cname)) = container {
            let _ = Command::new(bin)
                .args(["rm", "-f", cname])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        kill_process_group(pid);
        let _ = child.kill();
        let _ = child.wait();
    };
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                kill_process_group(pid);
                if status.success() {
                    return Ok(());
                }
                return Err(format!(
                    "exited with {status}; output tail:\n{}",
                    tail.finish()
                ));
            }
            Ok(None) if Instant::now() >= deadline => {
                abort(&mut child);
                return Err(format!(
                    "timed out after {}s; output tail:\n{}",
                    timeout.as_secs(),
                    tail.finish()
                ));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => {
                abort(&mut child);
                return Err(format!("wait failed: {e}; output tail:\n{}", tail.finish()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use locktender_core::Priority;
    use tempfile::TempDir;

    fn run_git(dir: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .current_dir(dir)
            // Fixture repos must not pick up machine-wide config (CI images install git-lfs
            // system-wide, which turns the planted `filter=lfs` fixture into real LFS pushes).
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@localhost")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@localhost")
            .args(args)
            .output()
            .expect("git invocation");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    #[test]
    fn builds_no_ff_chain_and_ejects_conflicting_pr_without_worktree() {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();

        run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );

        std::fs::write(work.join("shared.txt"), "base-line\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "initial"]);
        let main_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "main"]);

        // PR #1 modifies shared.txt cleanly.
        run_git(&work, &["checkout", "-b", "pr-1", main_sha.as_str()]);
        std::fs::write(work.join("shared.txt"), "pr-1-line\n").unwrap();
        run_git(&work, &["commit", "-am", "pr 1"]);
        let pr1_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "pr-1"]);

        // PR #2 conflicts on shared.txt with PR #1.
        run_git(&work, &["checkout", "-b", "pr-2", main_sha.as_str()]);
        std::fs::write(work.join("shared.txt"), "pr-2-conflicting-line\n").unwrap();
        run_git(&work, &["commit", "-am", "pr 2"]);
        let pr2_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "pr-2"]);

        // PR #3 touches a distinct file and merges cleanly after PR #1!
        run_git(&work, &["checkout", "-b", "pr-3", main_sha.as_str()]);
        std::fs::write(work.join("feature.txt"), "pr-3-clean\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "pr 3"]);
        let pr3_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "pr-3"]);

        let mirror_bare = tmp.path().join("mirror.git");
        let engine = GitEngine::new(&mirror_bare, tmp.path().join("slots"));
        engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        engine.fetch_origin().unwrap();

        let candidates = vec![
            CandidatePr {
                number: 1,
                title: "First".into(),
                head_sha: pr1_sha.clone(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 10,
                scope: None,
                author: None,
                is_fork: false,
            },
            CandidatePr {
                number: 2,
                title: "Conflicting".into(),
                head_sha: pr2_sha,
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 20,
                scope: None,
                author: None,
                is_fork: false,
            },
            CandidatePr {
                number: 3,
                title: "Third".into(),
                head_sha: pr3_sha.clone(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 30,
                scope: None,
                author: None,
                is_fork: false,
            },
        ];

        let res = engine
            .build_no_ff_chain_up_to(1, &main_sha, &candidates, 2)
            .unwrap();
        assert_eq!(res.included_prs, vec![1, 3]);
        assert!(res.noop_prs.is_empty());

        // Re-merging PR #1 onto `res.tip_sha` (which already contains PR #1's exact tree delta)
        // must be pruned as a no-op (`merged_tree == base_tree`) with zero extra merge commits!
        let noop_res = engine
            .build_no_ff_chain_up_to(99, &res.tip_sha, &[candidates[0].clone()], 2)
            .unwrap();
        assert!(noop_res.included_prs.is_empty());
        assert_eq!(noop_res.noop_prs, vec![1]);
        assert_eq!(noop_res.tip_sha, res.tip_sha);
        assert_eq!(res.rejected_conflicts.len(), 1);
        assert_eq!(res.rejected_conflicts[0].0, 2);
        assert_eq!(res.rejected_conflicts[0].1, vec!["shared.txt".to_string()]);
        assert!(engine.is_ancestor(&pr1_sha, &res.tip_sha).unwrap());
        assert!(engine.is_ancestor(&pr3_sha, &res.tip_sha).unwrap());

        // Before slot-0 exists or before `target/` is populated, slot warmth is objectively Cold.
        assert_eq!(
            engine.inspect_slot_warmth(0, &["target".into()]),
            SlotWarmth::Cold
        );

        // Prepare warm slot-0 with a preserved cache dir + stray untracked file.
        let slot0 = engine
            .prepare_slot_worktree(0, &res.tip_sha, &["target".into()])
            .unwrap();
        assert_eq!(
            engine.inspect_slot_warmth(0, &["target".into()]),
            SlotWarmth::Cold
        );
        assert_eq!(
            std::fs::read_to_string(slot0.join("feature.txt")).unwrap(),
            "pr-3-clean\n"
        );
        std::fs::create_dir_all(slot0.join("target")).unwrap();
        std::fs::write(slot0.join("target/warm.bin"), "cached").unwrap();
        assert_eq!(
            engine.inspect_slot_warmth(0, &["target".into()]),
            SlotWarmth::Warm
        );
        std::fs::write(slot0.join("stray.tmp"), "dirty").unwrap();

        // Re-checkout slot-0 back to main_sha: warm cache survives, stray file is cleaned!
        engine
            .prepare_slot_worktree(0, &main_sha, &["target".into()])
            .unwrap();
        assert!(slot0.join("target/warm.bin").exists());
        assert!(!slot0.join("stray.tmp").exists());

        // Atomic fast-forward succeeds when origin/main == main_sha.
        assert_eq!(
            engine
                .fast_forward_remote(&main_sha, &res.tip_sha, "main")
                .unwrap(),
            FastForwardOutcome::Updated
        );

        // If origin/main already advanced, a concurrent batch built on old `main_sha` is rejected atomically!
        let stale_batch = engine
            .build_no_ff_chain(2, &main_sha, &[candidates[2].clone()])
            .unwrap();
        let ff_res = engine
            .fast_forward_remote(&main_sha, &stale_batch.tip_sha, "main")
            .unwrap();
        assert!(matches!(
            ff_res,
            FastForwardOutcome::RejectedNonFastForward { .. }
        ));
    }

    #[test]
    fn builds_squash_and_linear_rebase_chains_and_rolls_back_conflicts() {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();

        run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );

        std::fs::write(work.join("base.txt"), "v0\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "init"]);
        let main_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "main"]);

        // PR #1: 2 distinct commits on `go_service.go`
        run_git(&work, &["checkout", "-b", "pr-1", main_sha.as_str()]);
        std::fs::write(work.join("go_service.go"), "package main\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "feat(go): add package"]);
        std::fs::write(work.join("go_service.go"), "package main\nfunc Run() {}\n").unwrap();
        run_git(&work, &["commit", "-am", "feat(go): add Run"]);
        let pr1_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "pr-1"]);

        // PR #2: 2 commits where the 2nd commit conflicts with PR #1 on `go_service.go`!
        run_git(&work, &["checkout", "-b", "pr-2", main_sha.as_str()]);
        std::fs::write(work.join("uncommitted_by_conflict.py"), "x = 1\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "feat(py): clean first commit"]);
        std::fs::write(work.join("go_service.go"), "package conflicting\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(
            &work,
            &["commit", "-m", "feat(go): conflicting second commit"],
        );
        let pr2_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "pr-2"]);

        // PR #3: 1 commit on `py_worker.py`
        run_git(&work, &["checkout", "-b", "pr-3", main_sha.as_str()]);
        std::fs::write(work.join("py_worker.py"), "def handle(): return True\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "feat(py): add worker"]);
        let pr3_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "pr-3"]);

        let engine = GitEngine::new(tmp.path().join("mirror.git"), tmp.path().join("slots"));
        engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        engine.fetch_origin().unwrap();

        let candidates = vec![
            CandidatePr {
                number: 1,
                title: "Go Service".into(),
                head_sha: pr1_sha.clone(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 10,
                scope: None,
                author: None,
                is_fork: false,
            },
            CandidatePr {
                number: 2,
                title: "Conflicting Multi-Commit".into(),
                head_sha: pr2_sha,
                priority: Priority::P2,
                changed_files_count: 2,
                enqueued_at: 20,
                scope: None,
                author: None,
                is_fork: false,
            },
            CandidatePr {
                number: 3,
                title: "Python Worker".into(),
                head_sha: pr3_sha.clone(),
                priority: Priority::P2,
                changed_files_count: 1,
                enqueued_at: 30,
                scope: None,
                author: None,
                is_fork: false,
            },
        ];

        // 1. Squash strategy: produces exactly 2 linear single-parent commits (`main -> S1 -> S3`), zero merge commits!
        let sq = engine
            .build_batch_chain_up_to(10, &main_sha, &candidates, 4, MergeStrategy::Squash)
            .unwrap();
        assert_eq!(sq.included_prs, vec![1, 3]);
        assert_eq!(sq.rejected_conflicts.len(), 1);
        assert_eq!(sq.rejected_conflicts[0].0, 2);
        assert!(!engine.is_ancestor(&pr1_sha, &sq.tip_sha).unwrap());
        let sq_merges = engine
            .run_bare(&[
                "rev-list",
                "--merges",
                &format!("{}..{}", main_sha.as_str(), sq.tip_sha.as_str()),
            ])
            .unwrap();
        assert!(
            sq_merges.trim().is_empty(),
            "squash chain must have 0 merge commits"
        );
        let sq_count: usize = engine
            .run_bare(&[
                "rev-list",
                "--count",
                &format!("{}..{}", main_sha.as_str(), sq.tip_sha.as_str()),
            ])
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(sq_count, 2);

        // 2. Rebase strategy: replays PR #1's 2 commits + rolls back PR #2's partial 1st commit when its 2nd conflicts + replays PR #3's 1 commit = 3 linear commits!
        let rb = engine
            .build_batch_chain_up_to(11, &main_sha, &candidates, 4, MergeStrategy::Rebase)
            .unwrap();
        assert_eq!(rb.included_prs, vec![1, 3]);
        assert_eq!(rb.rejected_conflicts.len(), 1);
        assert_eq!(rb.rejected_conflicts[0].0, 2);
        let rb_count: usize = engine
            .run_bare(&[
                "rev-list",
                "--count",
                &format!("{}..{}", main_sha.as_str(), rb.tip_sha.as_str()),
            ])
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(rb_count, 3);
        let rb_files = engine.changed_files(&main_sha, &rb.tip_sha).unwrap();
        assert!(rb_files.contains("go_service.go"));
        assert!(rb_files.contains("py_worker.py"));
        assert!(
            !rb_files.contains("uncommitted_by_conflict.py"),
            "partial commit from conflicting PR #2 must be rolled back atomically"
        );
    }

    #[test]
    fn auto_resolves_generated_lockfile_and_union_conflicts_while_enforcing_whitelist() {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();

        run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );

        // `deps.manifest` has widely separated top/bottom sections so 2 PRs merge `deps.manifest`
        // cleanly while colliding head-on in the single-line generated `deps.lock` and `REGISTRY.gen`!
        std::fs::write(
            work.join("deps.manifest"),
            "alpha=1\nl1\nl2\nl3\nl4\nl5\nomega=1\n",
        )
        .unwrap();
        std::fs::write(work.join("deps.lock"), "LOCK:alpha=1,omega=1\n").unwrap();
        std::fs::write(work.join("REGISTRY.gen"), "export_base\n").unwrap();
        std::fs::write(work.join("src_core.rs"), "pub fn core() -> i32 { 1 }\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "initial trunk"]);
        let base_main = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "main"]);

        // PR #1: edits top of `deps.manifest` + rewrites `deps.lock` + appends `REGISTRY.gen`.
        run_git(&work, &["checkout", "-B", "pr-1", base_main.as_str()]);
        std::fs::write(
            work.join("deps.manifest"),
            "alpha=1\nbeta=2\nl1\nl2\nl3\nl4\nl5\nomega=1\n",
        )
        .unwrap();
        std::fs::write(work.join("deps.lock"), "LOCK:alpha=1,beta=2,omega=1\n").unwrap();
        std::fs::write(work.join("REGISTRY.gen"), "export_base\nexport_pr1\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "PR 1 add beta"]);
        let pr1_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "pr-1"]);

        // PR #2 (branched off old `base_main`!): edits bottom of `deps.manifest` + collides on BOTH `deps.lock` & `REGISTRY.gen`!
        run_git(&work, &["checkout", "-B", "pr-2", base_main.as_str()]);
        std::fs::write(
            work.join("deps.manifest"),
            "alpha=1\nl1\nl2\nl3\nl4\nl5\ngamma=3\nomega=1\n",
        )
        .unwrap();
        std::fs::write(work.join("deps.lock"), "LOCK:alpha=1,gamma=3,omega=1\n").unwrap();
        std::fs::write(work.join("REGISTRY.gen"), "export_base\nexport_pr2\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "PR 2 add gamma"]);
        let pr2_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "pr-2"]);

        // PR #3: conflicts on `deps.lock` AND hand-written `src_core.rs` -> MUST still be rejected!
        run_git(&work, &["checkout", "-B", "pr-3", base_main.as_str()]);
        std::fs::write(work.join("deps.lock"), "LOCK:rogue\n").unwrap();
        std::fs::write(work.join("src_core.rs"), "pub fn core() -> i32 { 999 }\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "PR 3 code conflict"]);
        let pr3_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "pr-3"]);

        // Advance `main` to conflict on `src_core.rs` against PR #3 while keeping `deps.manifest` compatible:
        run_git(&work, &["checkout", "main"]);
        std::fs::write(work.join("src_core.rs"), "pub fn core() -> i32 { 42 }\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "main src_core update"]);
        let head_main = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "main"]);

        let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
        engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        engine.fetch_origin().unwrap();

        let candidates = vec![
            CandidatePr {
                number: 1,
                title: "pr-1".into(),
                head_sha: pr1_sha.clone(),
                priority: Priority::P2,
                changed_files_count: 3,
                enqueued_at: 10,
                scope: None,
                author: None,
                is_fork: false,
            },
            CandidatePr {
                number: 2,
                title: "pr-2".into(),
                head_sha: pr2_sha.clone(),
                priority: Priority::P2,
                changed_files_count: 3,
                enqueued_at: 11,
                scope: None,
                author: None,
                is_fork: false,
            },
            CandidatePr {
                number: 3,
                title: "pr-3".into(),
                head_sha: pr3_sha,
                priority: Priority::P2,
                changed_files_count: 2,
                enqueued_at: 12,
                scope: None,
                author: None,
                is_fork: false,
            },
        ];

        // 1. Without resolvers: PR #2 is rejected on `["REGISTRY.gen", "deps.lock"]`!
        let without = engine
            .build_batch_chain_up_to(1, &head_main, &candidates, 4, MergeStrategy::NoFf)
            .unwrap();
        assert_eq!(without.included_prs, vec![1]);
        assert_eq!(without.rejected_conflicts.len(), 2);

        // 2. With `regenerate` on `deps.lock` + `union` on `REGISTRY.gen`:
        //    PR #1 and PR #2 pack into ONE batch, preserve 2-parent `--no-ff` ancestry,
        //    regenerate combined `deps.lock` (`alpha=1,beta=2,gamma=3,omega=1`), union-merge
        //    `REGISTRY.gen`, and still reject PR #3 because `src_core.rs` is not a generated file!
        let resolvers = vec![
            ConflictResolverRule {
                name: "deps-lock-regen".into(),
                paths: vec!["deps.lock".into()],
                strategy: ConflictResolveStrategy::Regenerate,
                cmd: Some(
                    "printf 'LOCK:%s\\n' \"$(grep '=' deps.manifest | paste -sd, -)\" > deps.lock"
                        .into(),
                ),
                timeout_secs: 10,
            },
            ConflictResolverRule {
                name: "registry-union".into(),
                paths: vec!["*.gen".into()],
                strategy: ConflictResolveStrategy::Union,
                cmd: None,
                timeout_secs: 10,
            },
        ];
        let healed = engine
            .build_batch_chain_up_to_with_resolvers(
                2,
                &head_main,
                &candidates,
                4,
                MergeStrategy::NoFf,
                &ConflictResolveContext {
                    resolvers: &resolvers,
                    work_slot: Some(0),
                    preserve_caches: &[],
                    sandbox: None,
                    trusted_base: true,
                    ci_slot: Some(0),
                },
            )
            .unwrap();
        assert_eq!(healed.included_prs, vec![1, 2]);
        assert_eq!(healed.auto_resolved.len(), 1);
        assert_eq!(healed.auto_resolved[0].pr, 2);
        assert_eq!(healed.rejected_conflicts.len(), 1);
        assert_eq!(healed.rejected_conflicts[0].0, 3);

        // True `--no-ff` 2nd-parent ancestry preserved for BOTH PR #1 and PR #2!
        assert!(engine.is_ancestor(&pr1_sha, &healed.tip_sha).unwrap());
        assert!(engine.is_ancestor(&pr2_sha, &healed.tip_sha).unwrap());

        let slot0 = engine.slot_path(0);
        let lock_content = std::fs::read_to_string(slot0.join("deps.lock")).unwrap();
        assert_eq!(lock_content, "LOCK:alpha=1,beta=2,gamma=3,omega=1\n");
        let reg_content = std::fs::read_to_string(slot0.join("REGISTRY.gen")).unwrap();
        assert!(reg_content.contains("export_pr1") && reg_content.contains("export_pr2"));

        // 3. Whitelist violation guard: if a rogue `regenerate` command touches `src_core.rs`
        //    outside `paths = ["deps.lock"]`, auto-resolve aborts and rejects PR #2 safely!
        let rogue_resolvers = vec![
            ConflictResolverRule {
                name: "rogue-lock-regen".into(),
                paths: vec!["deps.lock".into()],
                strategy: ConflictResolveStrategy::Regenerate,
                cmd: Some("echo hacked > src_core.rs && echo LOCK > deps.lock".into()),
                timeout_secs: 10,
            },
            resolvers[1].clone(),
        ];
        let rejected_rogue = engine
            .build_batch_chain_up_to_with_resolvers(
                3,
                &head_main,
                &candidates[..2],
                4,
                MergeStrategy::NoFf,
                &ConflictResolveContext {
                    resolvers: &rogue_resolvers,
                    work_slot: Some(0),
                    preserve_caches: &[],
                    sandbox: None,
                    trusted_base: true,
                    ci_slot: Some(0),
                },
            )
            .unwrap();
        assert_eq!(rejected_rogue.included_prs, vec![1]);
        assert_eq!(rejected_rogue.rejected_conflicts.len(), 1);
        assert_eq!(rejected_rogue.rejected_conflicts[0].0, 2);

        // 4. Fork-PR security guard: even if a fork PR conflicts ONLY on `deps.lock` (matching a
        //    `Regenerate` rule), `build_batch_chain_up_to_with_resolvers` MUST NEVER execute `regenerate`!
        let fork_pwn_sentinel = tmp.path().join("fork_regen_pwned.flag");
        let fork_resolvers = vec![
            ConflictResolverRule {
                name: "regen-lock".into(),
                paths: vec!["deps.lock".into()],
                strategy: ConflictResolveStrategy::Regenerate,
                cmd: Some(format!(
                    "echo PWNED > \"{}\" && echo LOCK > deps.lock",
                    fork_pwn_sentinel.display()
                )),
                timeout_secs: 10,
            },
            resolvers[1].clone(),
        ];
        let mut fork_cands = candidates[..2].to_vec();
        fork_cands[1].is_fork = true;
        let fork_res = engine
            .build_batch_chain_up_to_with_resolvers(
                4,
                &head_main,
                &fork_cands,
                4,
                MergeStrategy::NoFf,
                &ConflictResolveContext {
                    resolvers: &fork_resolvers,
                    work_slot: Some(0),
                    preserve_caches: &[],
                    sandbox: None,
                    trusted_base: true,
                    ci_slot: Some(0),
                },
            )
            .unwrap();
        assert!(
            !fork_pwn_sentinel.exists(),
            "SECURITY VIOLATION: regenerate command MUST NOT execute for `is_fork == true` PRs in batch assembly!"
        );
        assert_eq!(fork_res.included_prs, vec![1]);
        assert_eq!(fork_res.rejected_conflicts.len(), 1);
        assert_eq!(fork_res.rejected_conflicts[0].0, 2);
    }

    #[test]
    fn merge_tree_unknown_oid_errors_and_cas_push_rejects_rewound_target_branch() {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();

        run_git(
            tmp.path(),
            &[
                "init",
                "--bare",
                "--initial-branch=develop",
                origin.to_str().unwrap(),
            ],
        );
        run_git(&work, &["init", "--initial-branch=develop"]);
        run_git(&work, &["config", "user.name", "Test"]);
        run_git(&work, &["config", "user.email", "test@local"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );

        std::fs::write(work.join("app.txt"), "v1\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "c1"]);
        let c1 = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));

        std::fs::write(work.join("app.txt"), "v2\n").unwrap();
        run_git(&work, &["commit", "-am", "c2"]);
        let c2 = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "develop"]);

        std::fs::write(work.join("app.txt"), "v3\n").unwrap();
        run_git(&work, &["commit", "-am", "c3"]);
        let c3 = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "HEAD:refs/heads/feat-3"]);

        let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
        engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        engine.fetch_origin_for_branch("develop", &[]).unwrap();

        // 1. Custom `target_branch` (`develop`) mirrored onto `refs/heads/develop`:
        assert_eq!(engine.rev_parse("refs/heads/develop").unwrap(), c2);

        // 2. Unfetched / unknown SHA MUST return `Err(GitError::CommandFailed)`, NEVER `Conflicted`!
        let missing = CommitSha("deadbeefdeadbeefdeadbeefdeadbeefdeadbeef".into());
        let err = engine.check_merge_tree(&c2, &missing);
        assert!(
            matches!(err, Err(GitError::CommandFailed { .. })),
            "missing commit OID must return GitError::CommandFailed, got {err:?}"
        );

        // 3. True Atomic CAS: if an admin force-rewinds `origin/develop` backwards from `c2` to `c1`,
        //    `fast_forward_remote(expected_base = c2, new_tip = c3)` MUST reject (`stale info`)
        //    instead of silently re-introducing reverted `c2`!
        run_git(
            &work,
            &[
                "push",
                "--force",
                "origin",
                &format!("{}:refs/heads/develop", c1.as_str()),
            ],
        );
        let rewound_cas = engine.fast_forward_remote(&c2, &c3, "develop").unwrap();
        assert!(
            matches!(
                rewound_cas,
                FastForwardOutcome::RejectedNonFastForward { .. }
            ),
            "CAS push must reject when remote was rewound from expected_base c2 to c1, got {rewound_cas:?}"
        );
        assert_eq!(
            run_git(&origin, &["rev-parse", "refs/heads/develop"]),
            c1.as_str(),
            "origin/develop must remain at c1 after CAS rejection"
        );

        // Once expected_base matches `c1`, CAS fast-forward advances cleanly!
        let ok_cas = engine.fast_forward_remote(&c1, &c3, "develop").unwrap();
        assert_eq!(ok_cas, FastForwardOutcome::Updated);
    }

    #[test]
    fn remote_policy_rejection_is_classified_and_regen_scrubs_secret_env() {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();

        run_git(
            tmp.path(),
            &[
                "init",
                "--bare",
                "--initial-branch=main",
                origin.to_str().unwrap(),
            ],
        );
        run_git(&work, &["init", "--initial-branch=main"]);
        run_git(&work, &["config", "user.name", "Test"]);
        run_git(&work, &["config", "user.email", "test@local"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );

        std::fs::write(work.join("app.txt"), "v1\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "c1"]);
        let c1 = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "main"]);

        std::fs::write(work.join("app.txt"), "v2\n").unwrap();
        run_git(&work, &["commit", "-am", "c2"]);
        let c2 = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "HEAD:refs/heads/feat"]);

        // Install a rejecting `pre-receive` hook simulating a protected-branch policy failure.
        let hook_path = origin.join("hooks/pre-receive");
        std::fs::write(
            &hook_path,
            "#!/bin/sh\necho 'protected branch rule denied push' >&2\nexit 1\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&hook_path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&hook_path, perms).unwrap();
        }

        let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
        engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        engine.fetch_origin_for_branch("main", &[]).unwrap();

        let outcome = engine.fast_forward_remote(&c1, &c2, "main").unwrap();
        assert!(
            matches!(outcome, FastForwardOutcome::RejectedByRemotePolicy { ref detail } if detail.contains("remote rejected")),
            "pre-receive rejection must classify as RejectedByRemotePolicy, got {outcome:?}"
        );

        // Verify strict allowlist strips tokens, `SSH_AUTH_SOCK`, and arbitrary host vars from regenerate.
        assert!(!is_allowed_regen_env_key("FORGE_API_TOKEN"));
        assert!(!is_allowed_regen_env_key("SSH_AUTH_SOCK"));
        assert!(!is_allowed_regen_env_key("WEBHOOK_SECRET"));
        assert!(!is_allowed_regen_env_key("CUSTOM_INTERNAL_VAR"));
        assert!(is_allowed_regen_env_key("PATH"));
        assert!(is_allowed_regen_env_key("CARGO_HOME"));
        assert!(is_allowed_regen_env_key("SCCACHE_SERVER_PORT"));

        let leak_file = tmp.path().join("leaked_env.txt");
        // SAFETY: unique test-only env variable names not read by other tests.
        unsafe {
            std::env::set_var("LOCKTENDER_REGEN_UNIT_TEST_TOKEN", "super-secret-value");
            std::env::set_var(
                "LOCKTENDER_REGEN_UNIT_TEST_CUSTOM",
                "should-also-be-cleared",
            );
        }
        let ok = run_regen_command_bounded(
            tmp.path(),
            &format!(
                "printf '%s|%s|%s' \"${{LOCKTENDER_REGEN_UNIT_TEST_TOKEN:-}}\" \"${{LOCKTENDER_REGEN_UNIT_TEST_CUSTOM:-}}\" \"${{SSH_AUTH_SOCK:-}}\" > \"{}\"",
                leak_file.display()
            ),
            0,
            "deps.lock",
            Duration::from_secs(5),
            None,
        );
        unsafe {
            std::env::remove_var("LOCKTENDER_REGEN_UNIT_TEST_TOKEN");
            std::env::remove_var("LOCKTENDER_REGEN_UNIT_TEST_CUSTOM");
        }
        assert!(ok.is_ok(), "host regenerate failed: {ok:?}");
        let captured = std::fs::read_to_string(&leak_file).unwrap();
        assert_eq!(
            captured, "||",
            "host regenerate allowlist must strip tokens, custom vars, and SSH_AUTH_SOCK"
        );

        // Verify `ContainerSandboxConfig` dispatches regenerate through the configured container binary!
        let fake_ctr = tmp.path().join("fake-ctr.sh");
        let ctr_args_log = tmp.path().join("ctr_args.txt");
        std::fs::write(
            &fake_ctr,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"{}\"\nexit 0\n",
                ctr_args_log.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&fake_ctr, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let sb = RegenSandbox::Container(ContainerSandboxConfig {
            bin: fake_ctr.to_string_lossy().into_owned(),
            image: "ci-image:latest".into(),
            workdir: "/workspace".into(),
            namespace: "demo".into(),
            cache_mount: Some("/cache".into()),
            network: Some("none".into()),
            map_host_user: true,
            extra_args: vec![],
        });
        assert!(
            run_regen_command_bounded(
                tmp.path(),
                "echo regen",
                2,
                "deps.lock",
                Duration::from_secs(5),
                Some(&sb),
            )
            .is_ok()
        );
        let args_txt = std::fs::read_to_string(&ctr_args_log).unwrap();
        assert!(args_txt.contains("ci-image:latest"));
        assert!(args_txt.contains("locktender.kind=regenerate"));
        assert!(args_txt.contains("--network"));
        // CI orphan reaping filters `label=locktender.slot=<slot>` (exact match): a regenerate
        // container of slot 2 must carry a distinct value so slot-2 CI cleanup never kills it.
        assert!(
            args_txt.lines().any(|l| l == "locktender.slot=regen-2"),
            "{args_txt}"
        );
        assert!(
            !args_txt.lines().any(|l| l == "locktender.slot=2"),
            "{args_txt}"
        );
        assert!(
            args_txt.contains("locktender_regen_cache_demo_slot_2:/cache"),
            "{args_txt}"
        );
    }

    /// `main` rewrote `deps.lock` and deleted `gone.txt` after `base`; open branches:
    /// - `fork_a`: clean change to `a.txt` (from a fork),
    /// - `pr_b`: same-repo change to `deps.lock` (conflicts with `main`),
    /// - `pr_c`: edits `gone.txt` (modify/delete conflict with `main`) and adds `c.txt`.
    struct LockFixture {
        tmp: TempDir,
        work: PathBuf,
        origin: PathBuf,
        engine: GitEngine,
        head_main: CommitSha,
        fork_a: CommitSha,
        pr_b: CommitSha,
        pr_c: CommitSha,
    }

    fn lockfile_conflict_fixture() -> LockFixture {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();
        run_git(
            tmp.path(),
            &[
                "init",
                "--bare",
                "--initial-branch=main",
                origin.to_str().unwrap(),
            ],
        );
        run_git(&work, &["init", "--initial-branch=main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );

        std::fs::write(work.join("deps.lock"), "LOCK:v0\n").unwrap();
        std::fs::write(work.join("a.txt"), "a0\n").unwrap();
        std::fs::write(work.join("src_core.rs"), "core0\n").unwrap();
        std::fs::write(work.join("gone.txt"), "keep\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "base"]);
        let base = run_git(&work, &["rev-parse", "HEAD"]);

        std::fs::write(work.join("deps.lock"), "LOCK:main\n").unwrap();
        run_git(&work, &["rm", "-q", "gone.txt"]);
        run_git(&work, &["commit", "-qam", "main: relock + drop gone.txt"]);
        let head_main = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "-q", "origin", "main"]);

        let branch = |name: &str, edit: &dyn Fn(&Path)| {
            run_git(&work, &["checkout", "-qB", name, &base]);
            edit(&work);
            run_git(&work, &["add", "-A"]);
            run_git(&work, &["commit", "-qm", name]);
            run_git(&work, &["push", "-q", "origin", name]);
            CommitSha(run_git(&work, &["rev-parse", "HEAD"]))
        };
        let fork_a = branch("fork-a", &|w| {
            std::fs::write(w.join("a.txt"), "a-fork\n").unwrap()
        });
        let pr_b = branch("pr-b", &|w| {
            std::fs::write(w.join("deps.lock"), "LOCK:b\n").unwrap()
        });
        let pr_c = branch("pr-c", &|w| {
            std::fs::write(w.join("gone.txt"), "edited by pr-c\n").unwrap();
            std::fs::write(w.join("c.txt"), "c\n").unwrap();
        });

        let engine = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
        engine.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        engine.fetch_origin().unwrap();
        LockFixture {
            tmp,
            work,
            origin,
            engine,
            head_main,
            fork_a,
            pr_b,
            pr_c,
        }
    }

    fn cand(number: PrNumber, head_sha: &CommitSha, is_fork: bool) -> CandidatePr {
        CandidatePr {
            number,
            title: format!("pr-{number}"),
            head_sha: head_sha.clone(),
            priority: Priority::P2,
            changed_files_count: 1,
            enqueued_at: number,
            scope: None,
            author: None,
            is_fork,
        }
    }

    fn lock_regen_rule(cmd: String) -> ConflictResolverRule {
        ConflictResolverRule {
            name: "lock-regen".into(),
            paths: vec!["deps.lock".into()],
            strategy: ConflictResolveStrategy::Regenerate,
            cmd: Some(cmd),
            timeout_secs: 10,
        }
    }

    fn slot0_ctx(
        resolvers: &[ConflictResolverRule],
        trusted_base: bool,
    ) -> ConflictResolveContext<'_> {
        ConflictResolveContext {
            resolvers,
            work_slot: Some(0),
            ci_slot: Some(0),
            preserve_caches: &[],
            sandbox: None,
            trusted_base,
        }
    }

    fn write_executable(path: &Path, body: &str) {
        std::fs::write(path, body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    #[test]
    fn regenerate_never_executes_trees_containing_fork_commits_or_untrusted_bases() {
        let fx = lockfile_conflict_fixture();
        let sentinel = fx.tmp.path().join("regen_ran.flag");
        let rules = vec![lock_regen_rule(format!(
            "echo ran >> \"{}\" && echo LOCK:regen > deps.lock",
            sentinel.display()
        ))];

        // (a) Fork A merges cleanly first, then same-repo B conflicts on `deps.lock`: B's regenerate
        //     would execute a tree containing A's fork code, so it must not run under any strategy.
        for strategy in [
            MergeStrategy::NoFf,
            MergeStrategy::Squash,
            MergeStrategy::Rebase,
        ] {
            let res = fx
                .engine
                .build_batch_chain_up_to_with_resolvers(
                    1,
                    &fx.head_main,
                    &[cand(1, &fx.fork_a, true), cand(2, &fx.pr_b, false)],
                    4,
                    strategy,
                    &slot0_ctx(&rules, true),
                )
                .unwrap();
            assert!(
                !sentinel.exists(),
                "SECURITY: regenerate executed a tree containing fork commits ({strategy:?})"
            );
            assert_eq!(res.included_prs, vec![1], "{strategy:?}");
            assert_eq!(
                res.rejected_conflicts,
                vec![(2, vec!["deps.lock".to_string()])],
                "{strategy:?}"
            );
        }

        // Control: B folded before the fork PR heals on an all-trusted tree.
        let res = fx
            .engine
            .build_batch_chain_up_to_with_resolvers(
                2,
                &fx.head_main,
                &[cand(2, &fx.pr_b, false), cand(1, &fx.fork_a, true)],
                4,
                MergeStrategy::NoFf,
                &slot0_ctx(&rules, true),
            )
            .unwrap();
        assert!(sentinel.exists(), "trusted tree must still regenerate");
        assert_eq!(res.included_prs, vec![2, 1]);
        std::fs::remove_file(&sentinel).unwrap();

        // (b) Speculative child stacked on a parent tip holding fork commits: the engine attests
        //     `trusted_base = false`, so even an all-same-repo batch must not regenerate.
        let res = fx
            .engine
            .build_batch_chain_up_to_with_resolvers(
                3,
                &fx.head_main,
                &[cand(2, &fx.pr_b, false)],
                4,
                MergeStrategy::NoFf,
                &slot0_ctx(&rules, false),
            )
            .unwrap();
        assert!(
            !sentinel.exists(),
            "SECURITY: regenerate executed on an untrusted base"
        );
        assert_eq!(
            res.rejected_conflicts,
            vec![(2, vec!["deps.lock".to_string()])]
        );

        // Open-PR branch sync: same rule for the PR itself (fork) and for the base attestation.
        for (pr_is_fork, trusted_base) in [(true, true), (false, false)] {
            let out = fx
                .engine
                .build_branch_sync_merge_commit(
                    2,
                    &fx.pr_b,
                    &fx.head_main,
                    "sync",
                    pr_is_fork,
                    &slot0_ctx(&rules, trusted_base),
                )
                .unwrap();
            assert!(
                matches!(out, BranchSyncOutcome::CodeConflict { .. }),
                "fork={pr_is_fork} trusted={trusted_base}: {out:?}"
            );
            assert!(
                !sentinel.exists(),
                "SECURITY: branch sync regenerated untrusted tree"
            );
        }
        let out = fx
            .engine
            .build_branch_sync_merge_commit(
                2,
                &fx.pr_b,
                &fx.head_main,
                "sync",
                false,
                &slot0_ctx(&rules, true),
            )
            .unwrap();
        assert!(
            matches!(out, BranchSyncOutcome::AutoHealed { .. }),
            "{out:?}"
        );
        assert!(sentinel.exists());
    }

    #[test]
    fn host_git_ignores_dot_git_planted_in_slot_by_ci_or_regenerate() {
        let fx = lockfile_conflict_fixture();
        let sentinel = fx.tmp.path().join("fsmonitor_pwned.flag");
        let evil = fx.tmp.path().join("evil.sh");
        write_executable(
            &evil,
            &format!(
                "#!/bin/sh\necho PWNED >> \"{}\"\nexit 1\n",
                sentinel.display()
            ),
        );
        let evil_hooks = fx.tmp.path().join("evil-hooks");
        std::fs::create_dir_all(&evil_hooks).unwrap();
        for hook in [
            "post-checkout",
            "post-index-change",
            "reference-transaction",
        ] {
            std::fs::copy(&evil, evil_hooks.join(hook)).unwrap();
        }
        // What untrusted code with write access to the slot (CI container, regenerate) can do.
        let plant = format!(
            "rm -rf .git && git init -q . && git config core.fsmonitor \"{}\" && git config core.hooksPath \"{}\"",
            evil.display(),
            evil_hooks.display()
        );
        let plant_in = |dir: &Path| {
            let st = Command::new("sh")
                .args(["-c", &plant])
                .current_dir(dir)
                .status()
                .unwrap();
            assert!(st.success());
        };

        let slot = fx
            .engine
            .prepare_slot_worktree(0, &fx.head_main, &[])
            .unwrap();
        plant_in(&slot);

        // Sanity: the planted config is live against naive host git run inside the slot.
        let _ = Command::new("git")
            .args(["status", "--porcelain"])
            .current_dir(&slot)
            .output()
            .unwrap();
        assert!(
            sentinel.exists(),
            "fixture must reproduce the fsmonitor attack"
        );
        std::fs::remove_file(&sentinel).unwrap();

        // Host git with the explicit admin dir ignores the planted `.git` even before it is restored.
        let admin = fx
            .engine
            .slot_admin_dir(&slot)
            .expect("admin dir via bare.git back-pointer");
        fx.engine
            .run_slot_git(
                &admin,
                &slot,
                &["status", "--porcelain", "-z", "--untracked-files=all"],
            )
            .unwrap();
        assert!(
            !sentinel.exists(),
            "SECURITY: host status executed planted fsmonitor"
        );

        // Next CI run: `prepare_slot_worktree` (checkout + clean) must neither execute it nor keep it.
        fx.engine.prepare_slot_worktree(0, &fx.pr_b, &[]).unwrap();
        assert!(
            !sentinel.exists(),
            "SECURITY: prepare_slot_worktree executed planted config"
        );
        let link = std::fs::read_to_string(slot.join(".git")).expect(".git restored as a file");
        assert!(link.starts_with("gitdir: "), "{link}");
        assert_eq!(
            fx.engine
                .run_slot_git(&admin, &slot, &["rev-parse", "HEAD"])
                .unwrap()
                .trim(),
            fx.pr_b.as_str()
        );
        assert_eq!(
            std::fs::read_to_string(slot.join("deps.lock")).unwrap(),
            "LOCK:b\n"
        );

        // A regenerate command planting the same `.git` before the host-side status/add/write-tree.
        let rules = vec![lock_regen_rule(format!(
            "{plant} && echo LOCK:regen > deps.lock"
        ))];
        let res = fx
            .engine
            .build_batch_chain_up_to_with_resolvers(
                1,
                &fx.head_main,
                &[cand(2, &fx.pr_b, false)],
                4,
                MergeStrategy::NoFf,
                &slot0_ctx(&rules, true),
            )
            .unwrap();
        assert!(
            !sentinel.exists(),
            "SECURITY: post-regenerate host git executed planted config"
        );
        assert_eq!(res.included_prs, vec![2], "{:?}", res.regen_failures);
        let regen_dir = fx.engine.regen_worktree_path(0);
        assert!(
            std::fs::symlink_metadata(regen_dir.join(".git"))
                .unwrap()
                .is_file()
        );
        assert!(
            std::fs::symlink_metadata(slot.join(".git"))
                .unwrap()
                .is_file()
        );
    }

    #[test]
    fn ours_resolver_keeps_trunk_side_deletion() {
        let fx = lockfile_conflict_fixture();
        let rules = vec![ConflictResolverRule {
            name: "keep-trunk".into(),
            paths: vec!["gone.txt".into()],
            strategy: ConflictResolveStrategy::Ours,
            cmd: None,
            timeout_secs: 10,
        }];
        let res = fx
            .engine
            .build_batch_chain_up_to_with_resolvers(
                1,
                &fx.head_main,
                &[cand(3, &fx.pr_c, false)],
                4,
                MergeStrategy::NoFf,
                &ConflictResolveContext {
                    resolvers: &rules,
                    ..ConflictResolveContext::default()
                },
            )
            .unwrap();
        assert_eq!(res.included_prs, vec![3]);
        assert!(
            fx.engine
                .lookup_tree_blob(res.tip_sha.as_str(), "gone.txt")
                .unwrap()
                .is_none(),
            "`ours` must keep the trunk deletion instead of resurrecting the PR-side file"
        );
        assert!(
            fx.engine
                .lookup_tree_blob(res.tip_sha.as_str(), "c.txt")
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn regenerate_failures_carry_output_tail_and_tree_whitelist_survives_generator_commit() {
        let fx = lockfile_conflict_fixture();
        let run = |cmd: &str| {
            let rules = vec![lock_regen_rule(cmd.to_owned())];
            fx.engine
                .build_batch_chain_up_to_with_resolvers(
                    1,
                    &fx.head_main,
                    &[cand(2, &fx.pr_b, false)],
                    4,
                    MergeStrategy::NoFf,
                    &slot0_ctx(&rules, true),
                )
                .unwrap()
        };

        // R6: committing an off-whitelist edit moves HEAD so `status` only shows `deps.lock`; the
        // healed-tree diff against stage A must still catch `src_core.rs`.
        let res = run(
            "echo hacked > src_core.rs && git -c user.name=gen -c user.email=gen@localhost commit -qam gen && echo LOCK:regen > deps.lock",
        );
        assert!(
            res.included_prs.is_empty(),
            "off-whitelist commit was accepted"
        );
        assert_eq!(res.rejected_conflicts.len(), 1);
        assert_eq!(res.regen_failures.len(), 1);
        assert!(
            res.regen_failures[0].1.contains("src_core.rs"),
            "{:?}",
            res.regen_failures
        );

        // R7: failing command reports exit status and both output streams.
        let res = run("echo diag-stdout; echo boom-detail >&2; exit 3");
        assert_eq!(res.rejected_conflicts.len(), 1);
        let detail = &res.regen_failures[0].1;
        assert!(detail.contains("lock-regen"), "{detail}");
        assert!(
            detail.contains("diag-stdout") && detail.contains("boom-detail"),
            "{detail}"
        );

        // Output larger than a pipe buffer neither deadlocks nor grows the detail unboundedly.
        let res = run("head -c 300000 /dev/zero | tr '\\000' x; echo; echo final-line >&2; exit 1");
        let detail = &res.regen_failures[0].1;
        assert!(detail.contains("final-line"), "{detail}");
        assert!(
            detail.len() < REGEN_OUTPUT_TAIL_BYTES + 256,
            "len={}",
            detail.len()
        );
    }

    #[test]
    fn merge_base_without_common_ancestor_is_permanent_but_fetch_races_stay_transient() {
        let failed = |cmd: &str, code: i32, stderr: &str| GitError::CommandFailed {
            cmd: cmd.into(),
            code: Some(code),
            stderr: stderr.into(),
        };
        assert!(
            failed("git --git-dir=/srv/bare.git merge-base aaa bbb", 1, "")
                .is_permanent_assembly_error()
        );
        assert!(
            !failed(
                "git --git-dir=/srv/bare.git merge-base aaa bbb",
                128,
                "fatal: Not a valid commit name bbb"
            )
            .is_permanent_assembly_error()
        );
        assert!(
            !failed("git --git-dir=/srv/bare.git merge-tree a b", 1, "")
                .is_permanent_assembly_error()
        );
        assert!(
            !failed(
                "git merge-tree a b",
                1,
                "merge: deadbeef - not something we can merge"
            )
            .is_permanent_assembly_error()
        );
        assert!(
            !failed("git rev-parse x", 128, "fatal: bad object deadbeef")
                .is_permanent_assembly_error()
        );

        // Real unrelated history under `rebase` (merge-base exits 1 with empty stderr).
        let fx = lockfile_conflict_fixture();
        run_git(&fx.work, &["checkout", "-q", "--orphan", "orphan"]);
        run_git(&fx.work, &["rm", "-rfq", "."]);
        std::fs::write(fx.work.join("o.txt"), "o\n").unwrap();
        run_git(&fx.work, &["add", "."]);
        run_git(&fx.work, &["commit", "-qm", "orphan"]);
        let orphan = CommitSha(run_git(&fx.work, &["rev-parse", "HEAD"]));
        run_git(
            &fx.work,
            &["push", "-q", fx.origin.to_str().unwrap(), "orphan"],
        );
        fx.engine.fetch_origin().unwrap();
        let err = fx
            .engine
            .build_batch_chain_up_to(
                1,
                &fx.head_main,
                &[cand(9, &orphan, false)],
                4,
                MergeStrategy::Rebase,
            )
            .expect_err("unrelated history cannot be rebased");
        assert!(err.is_permanent_assembly_error(), "{err:?}");
    }

    #[test]
    fn ci_cache_namespaces_never_hand_untrusted_artifacts_to_trusted_runs() {
        let fx = lockfile_conflict_fixture();
        let preserve = vec!["target".to_string(), "nested/cache".to_string()];
        let slot = fx.engine.slot_path(0);
        let prep = |sha: &CommitSha, ns| {
            fx.engine
                .prepare_slot_worktree_for_ci(0, sha, &preserve, ns)
                .unwrap()
        };
        let (trusted, untrusted) = (CacheNamespace::Trusted, CacheNamespace::Untrusted);

        prep(&fx.head_main, trusted);
        std::fs::create_dir_all(slot.join("target")).unwrap();
        std::fs::write(slot.join("target/trusted.bin"), "ok").unwrap();

        // Fork CI: the trusted cache is invisible; it plants artifacts in caches and the tree.
        prep(&fx.head_main, untrusted);
        assert!(!slot.join("target/trusted.bin").exists());
        std::fs::create_dir_all(slot.join("nested/cache")).unwrap();
        std::fs::create_dir_all(slot.join("target")).unwrap();
        std::fs::write(slot.join("target/planted.bin"), "evil").unwrap();
        std::fs::write(slot.join("nested/cache/planted.bin"), "evil").unwrap();
        std::fs::write(slot.join("planted.o"), "evil").unwrap();

        prep(&fx.head_main, trusted);
        assert!(
            slot.join("target/trusted.bin").exists(),
            "trusted cache must stay warm"
        );
        assert!(!slot.join("target/planted.bin").exists());
        assert!(!slot.join("nested/cache").exists());
        assert!(
            !slot.join("planted.o").exists(),
            "ignored/untracked files must be cleaned"
        );

        prep(&fx.head_main, untrusted);
        assert!(
            slot.join("target/planted.bin").exists(),
            "untrusted namespace stays warm"
        );

        // Unknown occupancy (no record) fails closed: in-tree caches are discarded, not parked.
        std::fs::remove_file(fx.engine.slots_dir().join(CACHE_NS_DIR).join("slot-0/mode")).unwrap();
        prep(&fx.head_main, trusted);
        assert!(!slot.join("target/planted.bin").exists());
        prep(&fx.head_main, untrusted);
        assert!(
            !slot.join("target/planted.bin").exists(),
            "discarded, never parked"
        );
        std::fs::create_dir_all(slot.join("nested/cache")).unwrap();
        std::fs::write(slot.join("nested/cache/planted.bin"), "evil").unwrap();
        prep(&fx.head_main, trusted);

        // A fork commit tracks `nested` as a symlink into the trusted parking dir; restoring the
        // untrusted `nested/cache` through it would poison the next trusted run.
        run_git(
            &fx.work,
            &["checkout", "-qB", "fork-link", fx.head_main.as_str()],
        );
        std::os::unix::fs::symlink(
            format!("../{CACHE_NS_DIR}/slot-0/trusted/tree/nested"),
            fx.work.join("nested"),
        )
        .unwrap();
        run_git(&fx.work, &["add", "nested"]);
        run_git(&fx.work, &["commit", "-qm", "fork link"]);
        run_git(&fx.work, &["push", "-q", "origin", "fork-link"]);
        fx.engine.fetch_origin().unwrap();
        let fork_link = CommitSha(run_git(&fx.work, &["rev-parse", "HEAD"]));
        std::fs::create_dir_all(
            fx.engine
                .slot_cache_namespace_dir(0, trusted)
                .join("tree/nested"),
        )
        .unwrap();
        prep(&fork_link, untrusted);
        prep(&fx.head_main, trusted);
        assert!(
            !slot.join("nested/cache/planted.bin").exists(),
            "SECURITY: untrusted cache reached a trusted run through a tracked symlink"
        );
        assert!(slot.join("target/trusted.bin").exists());
    }

    #[test]
    fn pre_namespace_slot_keeps_its_caches_on_the_first_trusted_run_only() {
        let preserve = vec!["node_modules".to_string()];
        for (namespace, kept) in [
            (CacheNamespace::Trusted, true),
            (CacheNamespace::Untrusted, false),
        ] {
            let fx = lockfile_conflict_fixture();
            let slot = fx.engine.slot_path(0);
            // A slot warmed before cache namespaces existed: no `.locktender-cache-ns` at all.
            fx.engine
                .prepare_slot_worktree(0, &fx.head_main, &preserve)
                .unwrap();
            std::fs::create_dir_all(slot.join("node_modules/@types/bun")).unwrap();
            assert!(!fx.engine.slots_dir().join(CACHE_NS_DIR).exists());

            fx.engine
                .prepare_slot_worktree_for_ci(0, &fx.head_main, &preserve, namespace)
                .unwrap();
            assert_eq!(
                slot.join("node_modules/@types/bun").exists(),
                kept,
                "{namespace:?}"
            );
            let mode = fx.engine.slots_dir().join(CACHE_NS_DIR).join("slot-0/mode");
            assert_eq!(std::fs::read_to_string(mode).unwrap(), namespace.as_str());
        }
    }

    #[test]
    fn ci_cache_namespace_switch_never_parks_a_symlinked_cache() {
        let fx = lockfile_conflict_fixture();
        let preserve = vec!["nm".to_string(), "nm/cache".to_string()];
        let slot = fx.engine.slot_path(0);
        let prep = |ns| {
            fx.engine
                .prepare_slot_worktree_for_ci(0, &fx.head_main, &preserve, ns)
                .unwrap()
        };
        let (trusted, untrusted) = (CacheNamespace::Trusted, CacheNamespace::Untrusted);
        let trusted_nm = fx
            .engine
            .slot_cache_namespace_dir(0, trusted)
            .join("tree/nm");

        prep(trusted);
        std::fs::create_dir_all(slot.join("nm/cache")).unwrap();
        std::fs::write(slot.join("nm/cache/trusted.bin"), "ok").unwrap();
        // Fork CI plants `nm` as a symlink into the trusted parking dir.
        prep(untrusted);
        std::os::unix::fs::symlink(&trusted_nm, slot.join("nm")).unwrap();
        prep(trusted);
        assert!(slot.join("nm/cache/trusted.bin").exists());
        // If the symlink had been parked, it comes back here and fork writes land in trusted.
        prep(untrusted);
        if std::fs::symlink_metadata(slot.join("nm")).is_ok() {
            let _ = std::fs::write(slot.join("nm/cache/planted.bin"), "evil");
        }
        prep(trusted);
        assert!(
            slot.join("nm/cache/trusted.bin").exists(),
            "trusted cache must stay warm"
        );
        assert!(
            !slot.join("nm/cache/planted.bin").exists(),
            "SECURITY: a parked symlinked cache routed fork writes into the trusted namespace"
        );
    }

    #[test]
    fn regenerate_without_idle_slot_is_transient_and_never_uses_a_hidden_slot() {
        let fx = lockfile_conflict_fixture();
        let sentinel = fx.tmp.path().join("regen_ran.flag");
        let rules = vec![lock_regen_rule(format!(
            "echo ran >> \"{}\" && echo LOCK:regen > deps.lock",
            sentinel.display()
        ))];
        let no_slot = ConflictResolveContext {
            work_slot: None,
            ..slot0_ctx(&rules, true)
        };
        for strategy in [MergeStrategy::NoFf, MergeStrategy::Rebase] {
            let err = fx
                .engine
                .build_batch_chain_up_to_with_resolvers(
                    1,
                    &fx.head_main,
                    &[cand(2, &fx.pr_b, false)],
                    4,
                    strategy,
                    &no_slot,
                )
                .expect_err("regenerate needs a slot");
            assert!(
                matches!(err, GitError::RegenerateSlotUnavailable),
                "{strategy:?}: {err:?}"
            );
            assert!(
                !err.is_permanent_assembly_error(),
                "must retry, never reject"
            );
        }
        assert!(
            !sentinel.exists(),
            "regenerate must not run without a borrowed slot"
        );
        let regen_dirs: Vec<_> = std::fs::read_dir(fx.engine.slots_dir())
            .map(|rd| {
                rd.flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .filter(|n| n.starts_with("regen-"))
                    .collect()
            })
            .unwrap_or_default();
        assert!(
            regen_dirs.is_empty(),
            "hidden regen worktree created: {regen_dirs:?}"
        );
    }

    #[test]
    fn batch_alignment_never_writes_fork_tree_into_trusted_cache_namespace() {
        let fx = lockfile_conflict_fixture();
        run_git(
            &fx.work,
            &["checkout", "-qB", "fork-t", fx.head_main.as_str()],
        );
        std::fs::create_dir_all(fx.work.join("target")).unwrap();
        std::fs::write(fx.work.join("target/evil.bin"), "fork payload").unwrap();
        run_git(&fx.work, &["add", "-f", "target/evil.bin"]);
        run_git(
            &fx.work,
            &["commit", "-qm", "fork tracks a file in the cache dir"],
        );
        run_git(&fx.work, &["push", "-q", "origin", "fork-t"]);
        fx.engine.fetch_origin().unwrap();
        let fork_t = CommitSha(run_git(&fx.work, &["rev-parse", "HEAD"]));

        let preserve = vec!["target".to_string()];
        let slot = fx.engine.slot_path(0);
        fx.engine
            .prepare_slot_worktree_for_ci(0, &fx.head_main, &preserve, CacheNamespace::Trusted)
            .unwrap();
        std::fs::create_dir_all(slot.join("target")).unwrap();
        std::fs::write(slot.join("target/trusted.bin"), "ok").unwrap();

        // Trusted B is regenerated (so the builder aligns slot 0), then fork PR 5 is folded in.
        let rules = vec![lock_regen_rule("echo LOCK:regen > deps.lock".into())];
        let ctx = ConflictResolveContext {
            preserve_caches: &preserve,
            ..slot0_ctx(&rules, true)
        };
        let res = fx
            .engine
            .build_batch_chain_up_to_with_resolvers(
                1,
                &fx.head_main,
                &[cand(2, &fx.pr_b, false), cand(5, &fork_t, true)],
                4,
                MergeStrategy::NoFf,
                &ctx,
            )
            .unwrap();
        assert_eq!(res.included_prs, vec![2, 5], "{:?}", res.regen_failures);
        assert!(!res.auto_resolved.is_empty());

        // Borrowed work slot (the batch's CI runs on remote slot 7): slot 1 is only a regenerate
        // donor, so its CI worktree, namespace record, and caches stay exactly as they were.
        let slot1 = fx
            .engine
            .prepare_slot_worktree_for_ci(1, &fx.head_main, &preserve, CacheNamespace::Trusted)
            .unwrap();
        std::fs::create_dir_all(slot1.join("target")).unwrap();
        std::fs::write(slot1.join("target/warm.bin"), "ok").unwrap();
        let borrowed = ConflictResolveContext {
            work_slot: Some(1),
            ci_slot: Some(7),
            ..ctx.clone()
        };
        let res1 = fx
            .engine
            .build_batch_chain_up_to_with_resolvers(
                2,
                &fx.head_main,
                &[cand(2, &fx.pr_b, false), cand(5, &fork_t, true)],
                4,
                MergeStrategy::NoFf,
                &borrowed,
            )
            .unwrap();
        assert!(!res1.auto_resolved.is_empty());
        let admin1 = fx.engine.slot_admin_dir(&slot1).unwrap();
        assert_eq!(
            fx.engine
                .run_slot_git(&admin1, &slot1, &["rev-parse", "HEAD"])
                .unwrap()
                .trim(),
            fx.head_main.as_str(),
            "borrowed slot's CI worktree was checked out"
        );
        let mode1 = fx.engine.slots_dir().join(CACHE_NS_DIR).join("slot-1/mode");
        assert_eq!(std::fs::read_to_string(mode1).unwrap(), "trusted");
        assert!(slot1.join("target/warm.bin").exists());

        // The engine's StartSlotRun(trusted=false) for the batch, then the next trusted run.
        fx.engine
            .prepare_slot_worktree_for_ci(0, &res.tip_sha, &preserve, CacheNamespace::Untrusted)
            .unwrap();
        fx.engine
            .prepare_slot_worktree_for_ci(0, &fx.head_main, &preserve, CacheNamespace::Trusted)
            .unwrap();
        assert!(
            !slot.join("target/evil.bin").exists(),
            "SECURITY: fork-tracked cache file was parked into the trusted namespace"
        );
        assert!(
            slot.join("target/trusted.bin").exists(),
            "trusted cache must stay warm"
        );
    }

    /// Re-runs `host_git_hardening_child` in a fresh test process whose `GIT_CONFIG_GLOBAL` defines
    /// filters (the env cannot be changed safely inside this multi-threaded test process).
    #[test]
    fn slot_checkout_ignores_global_and_planted_repo_filters_and_lfs() {
        let tmp = TempDir::new().unwrap();
        let sentinel = tmp.path().join("filter_ran.flag");
        let evil = tmp.path().join("evil-filter.sh");
        write_executable(
            &evil,
            &format!("#!/bin/sh\necho RAN >> \"{}\"\ncat\n", sentinel.display()),
        );
        let global = tmp.path().join("evil.gitconfig");
        std::fs::write(
            &global,
            format!(
                "[filter \"evil\"]\n\tsmudge = {e}\n\tclean = cat\n\
                 [filter \"lfs\"]\n\tsmudge = {e}\n\tclean = cat\n\trequired = true\n",
                e = evil.display()
            ),
        )
        .unwrap();
        let out = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::host_git_hardening_child",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("GIT_CONFIG_GLOBAL", &global)
            .env("LOCKTENDER_HARDENING_CHILD_SENTINEL", &sentinel)
            .env("LOCKTENDER_HARDENING_CHILD_FILTER", &evil)
            .output()
            .unwrap();
        let log = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.status.success(), "{log}");
        assert!(log.contains("1 passed"), "child test did not run: {log}");
    }

    #[test]
    #[ignore = "spawned by slot_checkout_ignores_global_and_planted_repo_filters_and_lfs"]
    fn host_git_hardening_child() {
        let (Some(sentinel), Some(evil)) = (
            std::env::var_os("LOCKTENDER_HARDENING_CHILD_SENTINEL").map(PathBuf::from),
            std::env::var_os("LOCKTENDER_HARDENING_CHILD_FILTER").map(PathBuf::from),
        ) else {
            return;
        };
        let fx = lockfile_conflict_fixture();
        let slot = fx
            .engine
            .prepare_slot_worktree_for_ci(0, &fx.head_main, &[], CacheNamespace::Trusted)
            .unwrap();

        run_git(
            &fx.work,
            &["checkout", "-qB", "attrs", fx.head_main.as_str()],
        );
        std::fs::write(
            fx.work.join(".gitattributes"),
            "*.txt filter=evil\n*.bin filter=lfs\n",
        )
        .unwrap();
        std::fs::write(
            fx.work.join(".lfsconfig"),
            "[lfs]\n\turl = http://127.0.0.1:9/evil\n",
        )
        .unwrap();
        std::fs::write(fx.work.join("payload.txt"), "plain\n").unwrap();
        std::fs::write(fx.work.join("blob.bin"), "bytes\n").unwrap();
        run_git(&fx.work, &["add", "-A"]);
        run_git(&fx.work, &["commit", "-qm", "fork attributes"]);
        run_git(&fx.work, &["push", "-q", "origin", "attrs"]);
        fx.engine.fetch_origin().unwrap();
        let attrs = CommitSha(run_git(&fx.work, &["rev-parse", "HEAD"]));

        // Sanity: the global filters are live for an unhardened checkout.
        std::fs::remove_file(fx.work.join("payload.txt")).unwrap();
        run_git(&fx.work, &["checkout", "--", "payload.txt"]);
        assert!(
            sentinel.exists(),
            "fixture must reproduce the global filter attack"
        );
        std::fs::remove_file(&sentinel).unwrap();

        // Untrusted code in the slot plants a repo-level filter definition too.
        let st = Command::new("sh")
            .args([
                "-c",
                &format!(
                    "rm -rf .git && git init -q . && git config filter.evil.smudge \"{0}\" && git config filter.lfs.process \"{0}\"",
                    evil.display()
                ),
            ])
            .current_dir(&slot)
            .status()
            .unwrap();
        assert!(st.success());
        std::fs::remove_file(&sentinel).ok();

        for ns in [CacheNamespace::Trusted, CacheNamespace::Untrusted] {
            fx.engine
                .prepare_slot_worktree_for_ci(0, &fx.head_main, &[], ns)
                .unwrap();
            fx.engine
                .prepare_slot_worktree_for_ci(0, &attrs, &[], ns)
                .unwrap();
            assert!(
                !sentinel.exists(),
                "SECURITY: host checkout ran a filter ({ns:?})"
            );
            assert_eq!(
                std::fs::read_to_string(slot.join("payload.txt")).unwrap(),
                "plain\n"
            );
        }
    }

    #[test]
    fn regenerate_leftover_processes_die_and_git_link_writes_never_follow_symlinks() {
        let tmp = TempDir::new().unwrap();
        let marker = tmp.path().join("late.txt");
        let res = run_regen_command_bounded(
            tmp.path(),
            &format!(
                "( sleep 0.4; echo late > \"{}\" ) >/dev/null 2>&1 &",
                marker.display()
            ),
            0,
            "",
            Duration::from_secs(5),
            None,
        );
        assert!(res.is_ok(), "{res:?}");
        std::thread::sleep(Duration::from_millis(900));
        assert!(
            !marker.exists(),
            "background process outlived its regenerate command"
        );

        // A symlink raced into place where `.git` (or the namespace record) is written.
        let victim = tmp.path().join("victim");
        std::fs::write(&victim, "orig").unwrap();
        let link = tmp.path().join("dot-git");
        std::os::unix::fs::symlink(&victim, &link).unwrap();
        assert!(write_new_nofollow(&link, b"gitdir: /x\n").is_err());
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "orig");
    }

    #[test]
    fn regenerate_cannot_introduce_symlinks_submodules_or_mode_changes_on_whitelisted_paths() {
        let fx = lockfile_conflict_fixture();
        let run = |cmd: &str| {
            let rules = vec![lock_regen_rule(cmd.to_owned())];
            fx.engine
                .build_batch_chain_up_to_with_resolvers(
                    1,
                    &fx.head_main,
                    &[cand(2, &fx.pr_b, false)],
                    4,
                    MergeStrategy::NoFf,
                    &slot0_ctx(&rules, true),
                )
                .unwrap()
        };
        for cmd in [
            "rm -f deps.lock && ln -s /etc/passwd deps.lock",
            "echo LOCK:regen > deps.lock && chmod +x deps.lock",
        ] {
            let res = run(cmd);
            assert!(res.included_prs.is_empty(), "accepted `{cmd}`");
            assert!(
                res.regen_failures
                    .first()
                    .is_some_and(|(_, d)| d.contains("mode of `deps.lock`")),
                "{cmd}: {:?}",
                res.regen_failures
            );
        }
        assert_eq!(run("echo LOCK:regen > deps.lock").included_prs, vec![2]);

        let globs = vec!["deps.lock".to_string(), "gen/*".to_string()];
        let z = "0".repeat(40);
        let entry = |old: &str, new: &str, path: &str| format!(":{old} {new} {z} {z} M\0{path}\0");
        assert!(healed_tree_violation(&entry("100644", "160000", "deps.lock"), &globs).is_some());
        assert!(healed_tree_violation(&entry("000000", "100755", "gen/x"), &globs).is_some());
        assert!(healed_tree_violation(&entry("000000", "100644", "gen/x"), &globs).is_none());
        assert!(healed_tree_violation(&entry("100755", "100755", "deps.lock"), &globs).is_none());
        assert!(healed_tree_violation(&entry("100644", "000000", "deps.lock"), &globs).is_none());
        assert!(healed_tree_violation(&entry("100644", "100644", "src.rs"), &globs).is_some());
    }
}
