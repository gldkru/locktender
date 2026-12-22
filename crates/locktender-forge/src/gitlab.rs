//! Native Rust GitLab Self-Hosted & GitLab.com REST API v4 `Forge` adapter (`forge = "gitlab"`).
//!
//! Zero external shell/Python subprocesses: uses `reqwest` + `rustls` with `PRIVATE-TOKEN`
//! header auth, caches observed `mq:*` labels to minimize API mutations, posts structured
//! rejection notes on `/merge_requests/:iid/notes`, publishes commit gate statuses on
//! `/statuses/:sha`, and closes MRs landed via linear strategies (`squash` / `rebase`).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use locktender_core::{CandidatePr, CommitSha, MergeStrategy, PrNumber, RejectionReason};
use reqwest::header::{ACCEPT, HeaderMap, HeaderName, HeaderValue, USER_AGENT};
use serde::{Deserialize, Serialize};

use crate::ratelimit::{self, RateLimiter, Replay};
use crate::{
    AdapterError, Forge, GateStatus, LabelMapping, OpenPrBranch, format_rejection_comment,
};

static INIT_GITLAB_CRYPTO: Once = Once::new();

#[allow(deprecated)]
fn ensure_crypto_provider() {
    INIT_GITLAB_CRYPTO.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn percent_encode_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() + 8);
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[derive(Debug, Clone)]
pub struct GitLabForgeConfig {
    /// GitLab REST API v4 root (e.g. `"https://gitlab.corp.local/api/v4"` or `"https://gitlab.com/api/v4"`).
    pub api_base: String,
    /// Numeric project ID (`"42"`) or path (`"group/subgroup/repo"`, auto-URL-encoded).
    pub project_id: String,
    pub target_branch: String,
    pub token: String,
    pub labels: LabelMapping,
}

#[derive(Clone)]
pub struct GitLabForge {
    client: reqwest::Client,
    cfg: GitLabForgeConfig,
    encoded_project: String,
    observed_queue_labels: Arc<Mutex<BTreeMap<PrNumber, Vec<String>>>>,
    limiter: RateLimiter,
}

impl GitLabForge {
    pub fn new(mut cfg: GitLabForgeConfig) -> Result<Self, AdapterError> {
        ensure_crypto_provider();
        cfg.api_base = cfg.api_base.trim_end_matches('/').to_owned();
        let encoded_project = percent_encode_component(cfg.project_id.trim());

        let mut headers = HeaderMap::new();
        headers.insert(
            USER_AGENT,
            HeaderValue::from_static("locktender-self-hosted/0.1"),
        );
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        let token_val = HeaderValue::from_str(&cfg.token)
            .map_err(|e| AdapterError::Forge(format!("invalid GITLAB_TOKEN header: {e}")))?;
        headers.insert(HeaderName::from_static("private-token"), token_val);

        let client = reqwest::Client::builder()
            .default_headers(headers)
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|e| AdapterError::Forge(format!("gitlab http client init failed: {e}")))?;

        Ok(Self {
            client,
            cfg,
            encoded_project,
            observed_queue_labels: Arc::new(Mutex::new(BTreeMap::new())),
            limiter: RateLimiter::new(ratelimit::GITLAB),
        })
    }

    /// Shared rate-limit state, so the poll loop can stretch its interval when the budget runs low.
    pub fn rate_limiter(&self) -> RateLimiter {
        self.limiter.clone()
    }

    fn project_url(&self, suffix: &str) -> String {
        format!(
            "{}/projects/{}{}",
            self.cfg.api_base, self.encoded_project, suffix
        )
    }

    async fn get_with_retry(&self, url: &str) -> Result<reqwest::Response, AdapterError> {
        self.limiter
            .send("GET", url, Replay::Safe, || self.client.get(url))
            .await
    }
}

#[derive(Debug, Deserialize)]
struct GlBranchResponse {
    commit: GlCommitObj,
}

#[derive(Debug, Deserialize)]
struct GlCommitObj {
    id: String,
}

#[derive(Debug, Deserialize)]
struct GlMergeRequest {
    iid: u64,
    title: String,
    sha: Option<String>,
    #[serde(default)]
    source_branch: Option<String>,
    #[serde(default)]
    target_branch: Option<String>,
    #[serde(default)]
    source_project_id: Option<u64>,
    #[serde(default)]
    target_project_id: Option<u64>,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    work_in_progress: bool,
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    changes_count: Option<String>,
    #[serde(default)]
    author: Option<GlUser>,
}

#[derive(Debug, Deserialize)]
struct GlUser {
    username: String,
}

#[derive(Debug, Serialize)]
struct GlStatusBody<'a> {
    state: &'a str,
    name: &'a str,
    description: &'a str,
}

#[derive(Debug, Serialize)]
struct GlUpdateMrLabels<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    add_labels: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    remove_labels: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    state_event: Option<&'a str>,
}

#[derive(Debug, Serialize)]
struct GlNoteBody<'a> {
    body: &'a str,
}

impl Forge for GitLabForge {
    async fn fetch_target_head(&self, branch: &str) -> Result<CommitSha, AdapterError> {
        let encoded_branch = percent_encode_component(branch);
        let url = self.project_url(&format!("/repository/branches/{encoded_branch}"));
        let resp = self.get_with_retry(&url).await?;

        if !resp.status().is_success() {
            let code = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(AdapterError::Forge(format!(
                "GET {url} returned {code}: {text}"
            )));
        }

        let parsed: GlBranchResponse = resp
            .json()
            .await
            .map_err(|e| AdapterError::Forge(format!("invalid branch JSON: {e}")))?;
        Ok(CommitSha(parsed.commit.id))
    }

    async fn list_queued_prs(&self) -> Result<Vec<CandidatePr>, AdapterError> {
        const PER_PAGE: usize = 100;
        const MAX_PAGES: usize = 25;

        let encoded_target = percent_encode_component(&self.cfg.target_branch);
        let mut mrs = Vec::new();
        for page in 1..=MAX_PAGES {
            let url = self.project_url(&format!(
                "/merge_requests?state=opened&target_branch={encoded_target}&order_by=created_at&sort=asc&per_page={PER_PAGE}&page={page}"
            ));
            let resp = self.get_with_retry(&url).await?;

            if !resp.status().is_success() {
                let code = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(AdapterError::Forge(format!(
                    "GET {url} returned {code}: {text}"
                )));
            }

            let page_items: Vec<GlMergeRequest> = resp
                .json()
                .await
                .map_err(|e| AdapterError::Forge(format!("invalid MRs JSON: {e}")))?;
            let page_len = page_items.len();
            mrs.extend(page_items);
            if page_len < PER_PAGE {
                break;
            }
        }

        let known_queue_labels = self.cfg.labels.queue_labels();
        let mut label_cache = BTreeMap::new();
        let mut queued = Vec::new();

        for mr in mrs {
            if mr.draft || mr.work_in_progress {
                continue;
            }
            if let Some(ref tb) = mr.target_branch
                && tb != &self.cfg.target_branch
            {
                continue;
            }
            let Some(head_sha) = mr.sha.filter(|s| !s.trim().is_empty()) else {
                continue;
            };
            let Some(priority) = self
                .cfg
                .labels
                .classify_labels(mr.labels.iter().map(String::as_str))
            else {
                continue;
            };

            let present: Vec<String> = mr
                .labels
                .iter()
                .filter(|l| known_queue_labels.contains(&l.as_str()))
                .cloned()
                .collect();
            label_cache.insert(mr.iid, present);

            let changed_files_count = mr
                .changes_count
                .as_deref()
                .and_then(|s| s.trim_end_matches('+').parse::<usize>().ok())
                .unwrap_or(1);

            // Fail-closed: missing or differing project IDs MUST be treated as an untrusted fork.
            let same_project = matches!(
                (mr.source_project_id, mr.target_project_id),
                (Some(src), Some(dst)) if src == dst
            );

            queued.push(CandidatePr {
                number: mr.iid,
                title: mr.title,
                head_sha: CommitSha(head_sha),
                priority,
                changed_files_count,
                enqueued_at: 0,
                scope: None,
                author: mr.author.map(|a| a.username),
                is_fork: !same_project,
            });
        }

        if let Ok(mut guard) = self.observed_queue_labels.lock() {
            *guard = label_cache;
        }
        Ok(queued)
    }

    async fn set_gate_status(
        &self,
        sha: &CommitSha,
        context: &str,
        status: GateStatus,
        description: &str,
    ) -> Result<(), AdapterError> {
        let url = self.project_url(&format!("/statuses/{}", sha.as_str()));
        let state = match status {
            GateStatus::Pending => "running",
            GateStatus::Success => "success",
            GateStatus::Failure => "failed",
        };
        let short_desc: String = description.chars().take(138).collect();
        let body = GlStatusBody {
            state,
            name: context,
            description: &short_desc,
        };
        let resp = self
            .limiter
            .send("POST", &url, Replay::Safe, || {
                self.client.post(&url).json(&body)
            })
            .await?;

        if !resp.status().is_success() {
            let code = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(AdapterError::Forge(format!(
                "POST {url} returned {code}: {text}"
            )));
        }
        Ok(())
    }

    async fn reject_pr(&self, pr: PrNumber, reason: &RejectionReason) -> Result<(), AdapterError> {
        let remove_list: Vec<String> = self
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
        let remove_csv = remove_list.join(",");

        let put_url = self.project_url(&format!("/merge_requests/{pr}"));
        let labels_body = GlUpdateMrLabels {
            add_labels: Some(&self.cfg.labels.rejected),
            remove_labels: if remove_csv.is_empty() {
                None
            } else {
                Some(&remove_csv)
            },
            state_event: None,
        };
        // The label swap is what takes the MR out of the queue: if it failed, posting the comment
        // and reporting success would leave `ready` on and requeue (and re-comment) the MR forever.
        let put_resp = self
            .limiter
            .send("PUT", &put_url, Replay::Safe, || {
                self.client.put(&put_url).json(&labels_body)
            })
            .await?;
        if !put_resp.status().is_success() {
            let code = put_resp.status();
            let text = put_resp.text().await.unwrap_or_default();
            return Err(AdapterError::Forge(format!(
                "PUT {put_url} returned {code}: {text}"
            )));
        }

        let note_url = self.project_url(&format!("/merge_requests/{pr}/notes"));
        let markdown = format_rejection_comment(pr, reason);
        let note_body = GlNoteBody { body: &markdown };
        let resp = self
            .limiter
            .send("POST", &note_url, Replay::Never, || {
                self.client.post(&note_url).json(&note_body)
            })
            .await?;

        if !resp.status().is_success() {
            let code = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(AdapterError::Forge(format!(
                "POST {note_url} returned {code}: {text}"
            )));
        }
        Ok(())
    }

    async fn finalize_linear_landed_prs(
        &self,
        prs: &[PrNumber],
        landed_tip: &CommitSha,
        strategy: MergeStrategy,
    ) -> Result<(), AdapterError> {
        if strategy.preserves_second_parent() {
            return Ok(());
        }
        let queue_csv = self.cfg.labels.queue_labels().join(",");
        for &mr in prs {
            // Closing comes first, so a failed call is repeated without duplicating the note.
            let put_url = self.project_url(&format!("/merge_requests/{mr}"));
            let close_body = GlUpdateMrLabels {
                add_labels: None,
                remove_labels: Some(&queue_csv),
                state_event: Some("close"),
            };
            let resp = self
                .limiter
                .send("PUT", &put_url, Replay::Safe, || {
                    self.client.put(&put_url).json(&close_body)
                })
                .await?;
            if !resp.status().is_success() {
                let code = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(AdapterError::Forge(format!(
                    "PUT {put_url} returned {code}: {text}"
                )));
            }

            let note_url = self.project_url(&format!("/merge_requests/{mr}/notes"));
            let note = format!(
                "<!-- locktender:landed strategy={} tip={} -->\nLanded onto `{}` via Locktender (`{}` strategy) in `{}`.",
                strategy.as_str(),
                landed_tip.as_str(),
                self.cfg.target_branch,
                strategy.as_str(),
                landed_tip.as_str()
            );
            let note_body = GlNoteBody { body: &note };
            let noted = self
                .limiter
                .send("POST", &note_url, Replay::Never, || {
                    self.client.post(&note_url).json(&note_body)
                })
                .await;
            if let Err(err) = noted {
                eprintln!("[locktender] landed MR !{mr} is closed, but the note failed: {err}");
            }
        }
        Ok(())
    }

    async fn list_open_prs_for_conflict_watch(&self) -> Result<Vec<OpenPrBranch>, AdapterError> {
        const PER_PAGE: usize = 100;
        const MAX_PAGES: usize = 25;

        let encoded_target = percent_encode_component(&self.cfg.target_branch);
        let mut mrs = Vec::new();
        for page in 1..=MAX_PAGES {
            let url = self.project_url(&format!(
                "/merge_requests?state=opened&target_branch={encoded_target}&order_by=created_at&sort=asc&per_page={PER_PAGE}&page={page}"
            ));
            let resp = self.get_with_retry(&url).await?;
            if !resp.status().is_success() {
                let code = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(AdapterError::Forge(format!(
                    "GET {url} returned {code}: {text}"
                )));
            }
            let page_items: Vec<GlMergeRequest> = resp
                .json()
                .await
                .map_err(|e| AdapterError::Forge(format!("invalid MRs JSON: {e}")))?;
            let page_len = page_items.len();
            mrs.extend(page_items);
            if page_len < PER_PAGE {
                break;
            }
        }

        let mut out = Vec::new();
        for mr in mrs {
            if mr.draft || mr.work_in_progress {
                continue;
            }
            if let Some(ref tb) = mr.target_branch
                && tb != &self.cfg.target_branch
            {
                continue;
            }
            let Some(head_sha) = mr.sha.filter(|s| !s.trim().is_empty()) else {
                continue;
            };
            // Fail-closed: missing or differing project IDs MUST be treated as an untrusted fork
            // (`source_branch = None`) so `[open_prs]` never runs `regenerate` on foreign code.
            let same_project = matches!(
                (mr.source_project_id, mr.target_project_id),
                (Some(src), Some(dst)) if src == dst
            );
            let source_branch = if same_project {
                mr.source_branch.filter(|b| !b.trim().is_empty())
            } else {
                None
            };
            out.push(OpenPrBranch {
                number: mr.iid,
                title: mr.title,
                source_branch,
                head_sha: CommitSha(head_sha),
                author: mr.author.map(|a| a.username),
            });
        }
        Ok(out)
    }

    async fn notify_open_pr_conflict(
        &self,
        pr: PrNumber,
        markdown_comment: &str,
    ) -> Result<(), AdapterError> {
        let note_url = self.project_url(&format!("/merge_requests/{pr}/notes"));
        let note_body = GlNoteBody {
            body: markdown_comment,
        };
        let resp = self
            .limiter
            .send("POST", &note_url, Replay::Never, || {
                self.client.post(&note_url).json(&note_body)
            })
            .await?;
        if !resp.status().is_success() {
            let code = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(AdapterError::Forge(format!(
                "POST {note_url} returned {code}: {text}"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use locktender_core::Priority;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn gitlab_forge_fetches_branch_lists_mrs_with_authors_sets_status_and_rejects() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests_log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let req_clone = requests_log.clone();

        let server = tokio::spawn(async move {
            for _ in 0..5 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                let first_line = req.lines().next().unwrap_or("").to_owned();
                req_clone.lock().unwrap().push(req.clone());

                let body = if first_line
                    .starts_with("GET /api/v4/projects/corp%2Fmono/repository/branches/main")
                {
                    r#"{"name":"main","commit":{"id":"gl-main-sha-001"}}"#
                } else if first_line.starts_with("GET /api/v4/projects/corp%2Fmono/merge_requests")
                {
                    r#"[
                        {"iid":42,"title":"feat: payments","sha":"mr-42-sha","draft":false,"labels":["mq:p1"],"changes_count":"7","author":{"username":"alice"}},
                        {"iid":43,"title":"WIP draft","sha":"mr-43-sha","draft":true,"labels":["mq:ready"]}
                    ]"#
                } else {
                    r#"{"ok":true}"#
                };

                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let forge = GitLabForge::new(GitLabForgeConfig {
            api_base: format!("http://{addr}/api/v4"),
            project_id: "corp/mono".into(),
            target_branch: "main".into(),
            token: "glpat-secret".into(),
            labels: LabelMapping::default(),
        })
        .unwrap();

        let head = forge.fetch_target_head("main").await.unwrap();
        assert_eq!(head.as_str(), "gl-main-sha-001");

        let mrs = forge.list_queued_prs().await.unwrap();
        assert_eq!(mrs.len(), 1);
        assert_eq!(mrs[0].number, 42);
        assert_eq!(mrs[0].priority, Priority::P1);
        assert_eq!(mrs[0].changed_files_count, 7);
        assert_eq!(mrs[0].author.as_deref(), Some("alice"));
        assert!(
            mrs[0].is_fork,
            "GitLab MR missing source/target project IDs must fail closed as is_fork=true"
        );

        forge
            .set_gate_status(
                &CommitSha("mr-42-sha".into()),
                "locktender/gate",
                GateStatus::Pending,
                "testing batch #1",
            )
            .await
            .unwrap();

        forge
            .reject_pr(
                42,
                &RejectionReason::MergeConflict {
                    conflicting_files: vec!["src/billing.rs".into()],
                },
            )
            .await
            .unwrap();

        server.abort();
        let logged = requests_log.lock().unwrap();
        assert_eq!(logged.len(), 5);
        assert!(
            logged[0]
                .to_ascii_lowercase()
                .contains("private-token: glpat-secret")
        );
        assert!(logged[3].contains("PUT /api/v4/projects/corp%2Fmono/merge_requests/42"));
        assert!(logged[3].contains("\"remove_labels\":\"mq:p1\""));
        assert!(logged[4].contains("POST /api/v4/projects/corp%2Fmono/merge_requests/42/notes"));
        assert!(logged[4].contains("src/billing.rs"));
    }

    #[tokio::test]
    async fn failed_close_of_a_landed_mr_is_reported_and_leaves_no_note() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut seen = Vec::new();
            while let Ok(Ok((mut sock, _))) =
                tokio::time::timeout(Duration::from_millis(500), listener.accept()).await
            {
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                seen.push(req.lines().next().unwrap_or("").to_owned());
                let _ = sock
                    .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                    .await;
            }
            seen
        });
        let forge = GitLabForge::new(GitLabForgeConfig {
            api_base: format!("http://{addr}/api/v4"),
            project_id: "corp/mono".into(),
            target_branch: "main".into(),
            token: "glpat-secret".into(),
            labels: LabelMapping::default(),
        })
        .unwrap();
        let res = forge
            .finalize_linear_landed_prs(&[42], &CommitSha("tip".into()), MergeStrategy::Squash)
            .await;
        assert!(res.is_err());
        let seen = server.await.unwrap();
        assert!(seen.iter().all(|r| r.starts_with("PUT ")), "{seen:?}");
    }

    #[tokio::test]
    async fn gitlab_reject_fails_without_commenting_when_label_swap_fails() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut seen = Vec::new();
            // Serves every request with a 500 until the client stops connecting.
            while let Ok(Ok((mut sock, _))) =
                tokio::time::timeout(Duration::from_millis(500), listener.accept()).await
            {
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                seen.push(req.lines().next().unwrap_or("").to_owned());
                let body = r#"{"message":"500 Internal Server Error"}"#;
                let resp = format!(
                    "HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
            seen
        });

        let forge = GitLabForge::new(GitLabForgeConfig {
            api_base: format!("http://{addr}/api/v4"),
            project_id: "corp/mono".into(),
            target_branch: "main".into(),
            token: "glpat-secret".into(),
            labels: LabelMapping::default(),
        })
        .unwrap();
        let err = forge
            .reject_pr(
                42,
                &RejectionReason::MergeConflict {
                    conflicting_files: vec!["src/billing.rs".into()],
                },
            )
            .await
            .expect_err("a failed label swap must fail the rejection so it is retried");
        assert!(!crate::ratelimit::is_rate_limited(&err), "{err}");
        let seen = server.await.unwrap();
        assert_eq!(
            seen,
            vec!["PUT /api/v4/projects/corp%2Fmono/merge_requests/42 HTTP/1.1".to_owned()],
            "no rejection comment may be posted while the MR keeps its queue label"
        );
    }
}
