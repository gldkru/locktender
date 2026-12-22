//! Pluggable External Forge Adapter (`forge = "external"`, `RFC 0008` Section 4).
//!
//! Enables Corporate GitLab Self-Hosted, Gitea, Bitbucket Server, Gerrit, or custom internal
//! code-review systems via simple JSON-over-stdio hook commands (`list_prs_cmd`, `set_status_cmd`,
//! `reject_pr_cmd`, `finalize_pr_cmd`) without adding heavy platform SDKs to the Rust binary.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use locktender_core::{CandidatePr, CommitSha, MergeStrategy, PrNumber, Priority, RejectionReason};
use locktender_git::GitEngine;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::{
    AdapterError, Forge, GateStatus, LabelMapping, OpenPrBranch, format_rejection_comment,
};

#[derive(Debug, Clone)]
pub struct ExternalForgeConfig {
    pub repo_slug: String,
    pub target_branch: String,
    pub labels: LabelMapping,
    pub list_prs_cmd: String,
    pub list_open_prs_cmd: Option<String>,
    pub set_status_cmd: Option<String>,
    pub reject_pr_cmd: String,
    pub comment_pr_cmd: Option<String>,
    pub finalize_pr_cmd: Option<String>,
    pub hook_timeout_secs: u64,
    pub env: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
struct ExternalPrJson {
    number: u64,
    title: String,
    head_sha: String,
    #[serde(default)]
    source_branch: Option<String>,
    #[serde(default)]
    priority: Option<Priority>,
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    changed_files_count: Option<usize>,
    #[serde(default)]
    enqueued_at: u64,
    #[serde(default)]
    author: Option<String>,
    #[serde(default)]
    is_fork: bool,
}

#[derive(Debug, Serialize)]
struct StatusHookPayload<'a> {
    sha: &'a str,
    context: &'a str,
    status: GateStatus,
    description: &'a str,
}

#[derive(Debug, Serialize)]
struct RejectHookPayload<'a> {
    pr: PrNumber,
    kind: &'a str,
    rejected_label: &'a str,
    remove_labels: &'a [String],
    markdown_comment: &'a str,
}

#[derive(Debug, Serialize)]
struct FinalizeHookPayload<'a> {
    prs: &'a [PrNumber],
    landed_tip: &'a str,
    strategy: &'a str,
}

#[derive(Debug, Serialize)]
struct CommentHookPayload<'a> {
    pr: PrNumber,
    markdown_comment: &'a str,
}

#[derive(Clone)]
pub struct ExternalForge {
    git: GitEngine,
    cfg: Arc<ExternalForgeConfig>,
    observed_queue_labels: Arc<Mutex<BTreeMap<PrNumber, Vec<String>>>>,
}

impl ExternalForge {
    pub fn new(git: GitEngine, cfg: ExternalForgeConfig) -> Self {
        Self {
            git,
            cfg: Arc::new(cfg),
            observed_queue_labels: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    async fn run_hook(
        &self,
        cmd_str: &str,
        stdin_json: Option<&[u8]>,
    ) -> Result<String, AdapterError> {
        let mut cmd = Command::new("/bin/sh");
        cmd.arg("-c")
            .arg(cmd_str)
            .envs(&self.cfg.env)
            .env("LOCKTENDER_REPO", &self.cfg.repo_slug)
            .env("LOCKTENDER_TARGET_BRANCH", &self.cfg.target_branch)
            .stdin(if stdin_json.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(unix)]
        cmd.process_group(0);
        cmd.kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|e| {
            AdapterError::Forge(format!("external_forge `{cmd_str}` spawn failed: {e}"))
        })?;
        let pgid = child.id();
        if let (Some(bytes), Some(mut stdin)) = (stdin_json, child.stdin.take()) {
            let _ = stdin.write_all(bytes).await;
            let _ = stdin.shutdown().await;
        }

        let timeout = Duration::from_secs(self.cfg.hook_timeout_secs.max(2));
        let out = match tokio::time::timeout(timeout, child.wait_with_output()).await {
            Ok(res) => res,
            Err(_) => {
                #[cfg(unix)]
                if let Some(pid) = pgid {
                    unsafe {
                        let _ = libc::kill(-(pid as i32), libc::SIGKILL);
                    }
                }
                return Err(AdapterError::Forge(format!(
                    "external_forge `{cmd_str}` timed out after {timeout:?}"
                )));
            }
        }
        .map_err(|e| AdapterError::Forge(format!("external_forge `{cmd_str}` wait failed: {e}")))?;

        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
            return Err(AdapterError::Forge(format!(
                "external_forge `{cmd_str}` exited {:?}: {} {}",
                out.status.code(),
                stderr,
                stdout
            )));
        }
        Ok(stdout)
    }
}

impl Forge for ExternalForge {
    async fn fetch_target_head(&self, branch: &str) -> Result<CommitSha, AdapterError> {
        self.git.sync_local_branch_ref(branch);
        self.git
            .rev_parse(&format!("refs/remotes/origin/{branch}"))
            .map_err(|e| AdapterError::Forge(format!("failed to resolve origin/{branch}: {e}")))
    }

    async fn list_queued_prs(&self) -> Result<Vec<CandidatePr>, AdapterError> {
        let raw = self.run_hook(&self.cfg.list_prs_cmd, None).await?;
        if raw.is_empty() {
            return Ok(Vec::new());
        }
        let items: Vec<ExternalPrJson> = serde_json::from_str(&raw)
            .map_err(|e| AdapterError::Forge(format!("invalid JSON from `list_prs_cmd`: {e}")))?;

        let known_queue_labels = self.cfg.labels.queue_labels();
        let mut label_cache = BTreeMap::new();
        let mut out = Vec::new();

        for item in items {
            let resolved_prio = item.priority.or_else(|| {
                self.cfg
                    .labels
                    .classify_labels(item.labels.iter().map(String::as_str))
            });
            let Some(priority) = resolved_prio else {
                continue;
            };
            let present: Vec<String> = item
                .labels
                .into_iter()
                .filter(|l| known_queue_labels.contains(&l.as_str()))
                .collect();
            label_cache.insert(item.number, present);

            out.push(CandidatePr {
                number: item.number,
                title: item.title,
                head_sha: CommitSha(item.head_sha),
                priority,
                changed_files_count: item.changed_files_count.unwrap_or(1),
                enqueued_at: item.enqueued_at,
                scope: None,
                author: item.author,
                is_fork: item.is_fork,
            });
        }

        if let Ok(mut guard) = self.observed_queue_labels.lock() {
            *guard = label_cache;
        }
        Ok(out)
    }

    async fn set_gate_status(
        &self,
        sha: &CommitSha,
        context: &str,
        status: GateStatus,
        description: &str,
    ) -> Result<(), AdapterError> {
        let Some(ref cmd_str) = self.cfg.set_status_cmd else {
            return Ok(());
        };
        if cmd_str.trim().is_empty() {
            return Ok(());
        }
        let body = serde_json::to_vec(&StatusHookPayload {
            sha: sha.as_str(),
            context,
            status,
            description,
        })
        .unwrap_or_default();
        let _ = self.run_hook(cmd_str, Some(&body)).await?;
        Ok(())
    }

    async fn reject_pr(&self, pr: PrNumber, reason: &RejectionReason) -> Result<(), AdapterError> {
        let remove_labels: Vec<String> = self
            .observed_queue_labels
            .lock()
            .ok()
            .and_then(|mut g| g.remove(&pr))
            .unwrap_or_else(|| {
                self.cfg
                    .labels
                    .queue_labels()
                    .into_iter()
                    .map(ToOwned::to_owned)
                    .collect()
            });
        let kind = match reason {
            RejectionReason::MergeConflict { .. } => "conflict",
            RejectionReason::CiFailed { .. } => "ci_failed",
        };
        let markdown_comment = format_rejection_comment(pr, reason);
        let payload = serde_json::to_vec(&RejectHookPayload {
            pr,
            kind,
            rejected_label: &self.cfg.labels.rejected,
            remove_labels: &remove_labels,
            markdown_comment: &markdown_comment,
        })
        .unwrap_or_default();
        let _ = self
            .run_hook(&self.cfg.reject_pr_cmd, Some(&payload))
            .await?;
        Ok(())
    }

    async fn finalize_linear_landed_prs(
        &self,
        prs: &[PrNumber],
        landed_tip: &CommitSha,
        strategy: MergeStrategy,
    ) -> Result<(), AdapterError> {
        let Some(ref cmd_str) = self.cfg.finalize_pr_cmd else {
            return Ok(());
        };
        if cmd_str.trim().is_empty() || strategy.preserves_second_parent() {
            return Ok(());
        }
        let payload = serde_json::to_vec(&FinalizeHookPayload {
            prs,
            landed_tip: landed_tip.as_str(),
            strategy: strategy.as_str(),
        })
        .unwrap_or_default();
        let _ = self.run_hook(cmd_str, Some(&payload)).await?;
        Ok(())
    }

    async fn list_open_prs_for_conflict_watch(&self) -> Result<Vec<OpenPrBranch>, AdapterError> {
        let cmd_str = self
            .cfg
            .list_open_prs_cmd
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&self.cfg.list_prs_cmd);
        let raw = self.run_hook(cmd_str, None).await?;
        if raw.is_empty() {
            return Ok(Vec::new());
        }
        let items: Vec<ExternalPrJson> = serde_json::from_str(&raw).map_err(|e| {
            AdapterError::Forge(format!("invalid JSON from `list_open_prs_cmd`: {e}"))
        })?;
        Ok(items
            .into_iter()
            .map(|item| OpenPrBranch {
                number: item.number,
                title: item.title,
                // A fork's branch is untrusted: report it as `None` (like the GitHub/GitLab
                // adapters) so the engine never runs `regenerate` or pushes to it.
                source_branch: item
                    .source_branch
                    .filter(|s| !item.is_fork && !s.trim().is_empty()),
                head_sha: CommitSha(item.head_sha),
                author: item.author,
            })
            .collect())
    }

    async fn notify_open_pr_conflict(
        &self,
        pr: PrNumber,
        markdown_comment: &str,
    ) -> Result<(), AdapterError> {
        let Some(ref cmd_str) = self.cfg.comment_pr_cmd else {
            return Ok(());
        };
        if cmd_str.trim().is_empty() {
            return Ok(());
        }
        let payload = serde_json::to_vec(&CommentHookPayload {
            pr,
            markdown_comment,
        })
        .unwrap_or_default();
        let _ = self.run_hook(cmd_str, Some(&payload)).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn external_forge_lists_gitlab_style_mrs_sets_status_and_rejects_via_json_hooks() {
        let tmp = TempDir::new().unwrap();
        let origin = tmp.path().join("origin.git");
        let work = tmp.path().join("work");
        std::fs::create_dir_all(&work).unwrap();

        let run_git = |dir: &std::path::Path, args: &[&str]| {
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .env("GIT_AUTHOR_NAME", "t")
                .env("GIT_AUTHOR_EMAIL", "t@localhost")
                .env("GIT_COMMITTER_NAME", "t")
                .env("GIT_COMMITTER_EMAIL", "t@localhost")
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success());
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        run_git(tmp.path(), &["init", "--bare", origin.to_str().unwrap()]);
        run_git(&work, &["init", "-b", "main"]);
        run_git(
            &work,
            &["remote", "add", "origin", origin.to_str().unwrap()],
        );
        std::fs::write(work.join("Gemfile"), "source 'https://rubygems.org'\n").unwrap();
        run_git(&work, &["add", "."]);
        run_git(&work, &["commit", "-m", "init"]);
        let main_sha = CommitSha(run_git(&work, &["rev-parse", "HEAD"]));
        run_git(&work, &["push", "origin", "main"]);

        let git = GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots"));
        git.ensure_bare_repo(origin.to_str().unwrap()).unwrap();
        git.fetch_origin_with_refspecs(&[]).unwrap();

        let status_file = tmp.path().join("status.json");
        let reject_file = tmp.path().join("reject.json");

        let forge = ExternalForge::new(
            git,
            ExternalForgeConfig {
                repo_slug: "corp/ruby-app".into(),
                target_branch: "main".into(),
                labels: LabelMapping::default(),
                list_prs_cmd: format!(
                    "printf '[ \
                       {{\"number\":101,\"title\":\"feat: billing\",\"head_sha\":\"{}\",\"labels\":[\"mq:p1\"]}}, \
                       {{\"number\":102,\"title\":\"wip\",\"head_sha\":\"{}\",\"labels\":[\"mq:rejected\"]}} \
                     ]'",
                    main_sha.as_str(),
                    main_sha.as_str()
                ),
                set_status_cmd: Some(format!("cat > \"{}\"", status_file.display())),
                reject_pr_cmd: format!("cat > \"{}\"", reject_file.display()),
                list_open_prs_cmd: None,
                comment_pr_cmd: None,
                finalize_pr_cmd: None,
                hook_timeout_secs: 10,
                env: BTreeMap::new(),
            },
        );

        assert_eq!(forge.fetch_target_head("main").await.unwrap(), main_sha);
        let listed = forge.list_queued_prs().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].number, 101);
        assert_eq!(listed[0].priority, Priority::P1);

        forge
            .set_gate_status(&main_sha, "locktender/gate", GateStatus::Success, "ok")
            .await
            .unwrap();
        assert!(
            std::fs::read_to_string(&status_file)
                .unwrap()
                .contains("\"status\":\"success\"")
        );

        forge
            .reject_pr(
                101,
                &RejectionReason::MergeConflict {
                    conflicting_files: vec!["app/models/user.rb".into()],
                },
            )
            .await
            .unwrap();
        let rej_json = std::fs::read_to_string(&reject_file).unwrap();
        assert!(rej_json.contains("\"remove_labels\":[\"mq:p1\"]"));
        assert!(rej_json.contains("app/models/user.rb"));
    }

    #[tokio::test]
    async fn external_forge_conflict_watch_never_exposes_fork_source_branch() {
        let tmp = TempDir::new().unwrap();
        let forge = ExternalForge::new(
            GitEngine::new(tmp.path().join("bare.git"), tmp.path().join("slots")),
            ExternalForgeConfig {
                repo_slug: "corp/app".into(),
                target_branch: "main".into(),
                labels: LabelMapping::default(),
                list_prs_cmd: "printf '[ \
                    {\"number\":7,\"title\":\"fork\",\"head_sha\":\"aaa\",\"source_branch\":\"main\",\"is_fork\":true}, \
                    {\"number\":8,\"title\":\"own\",\"head_sha\":\"bbb\",\"source_branch\":\"feat/own\"} \
                  ]'"
                .into(),
                set_status_cmd: None,
                reject_pr_cmd: "true".into(),
                list_open_prs_cmd: None,
                comment_pr_cmd: None,
                finalize_pr_cmd: None,
                hook_timeout_secs: 10,
                env: BTreeMap::new(),
            },
        );
        let open = forge.list_open_prs_for_conflict_watch().await.unwrap();
        assert_eq!(open.len(), 2);
        assert_eq!(
            open[0].source_branch, None,
            "fork PR must never be reported with a pushable source branch"
        );
        assert_eq!(open[1].source_branch.as_deref(), Some("feat/own"));
    }
}
