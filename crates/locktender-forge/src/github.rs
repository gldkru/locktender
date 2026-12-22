//! Slim typed GitHub REST API v3 adapter (`RFC 0001`).
//!
//! Avoids heavy OpenAPI codegen crates to preserve sub-second incremental builds,
//! and caches active PR queue labels so rejections issue minimal REST calls.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use locktender_core::{CandidatePr, CommitSha, MergeStrategy, PrNumber, RejectionReason};
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderValue, USER_AGENT};
use serde::{Deserialize, Serialize};

use crate::ratelimit::{self, RateLimiter, Replay, is_rate_limited};
use crate::{
    AdapterError, Forge, GateStatus, LabelMapping, OpenPrBranch, format_rejection_comment,
};

static INIT_CRYPTO: Once = Once::new();

#[allow(deprecated)]
fn ensure_crypto_provider() {
    INIT_CRYPTO.call_once(|| {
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
pub struct GitHubForgeConfig {
    pub api_base: String,
    pub owner: String,
    pub repo: String,
    pub target_branch: String,
    pub token: String,
    pub labels: LabelMapping,
}

#[derive(Clone)]
pub struct GitHubForge {
    client: reqwest::Client,
    cfg: GitHubForgeConfig,
    /// Tracks which `mq:*` queue labels each PR actually carries so `reject_pr` deletes
    /// only present labels (cutting GitHub API calls on rejection from 7 down to 3).
    observed_queue_labels: Arc<Mutex<BTreeMap<PrNumber, Vec<String>>>>,
    limiter: RateLimiter,
}

impl GitHubForge {
    pub fn new(mut cfg: GitHubForgeConfig) -> Result<Self, AdapterError> {
        ensure_crypto_provider();
        cfg.api_base = cfg.api_base.trim_end_matches('/').to_owned();

        let mut headers = HeaderMap::new();
        headers.insert(
            USER_AGENT,
            HeaderValue::from_static("locktender-self-hosted/0.1"),
        );
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/vnd.github+json"),
        );
        let auth_val = HeaderValue::from_str(&format!("Bearer {}", cfg.token))
            .map_err(|e| AdapterError::Forge(format!("invalid token header: {e}")))?;
        headers.insert(AUTHORIZATION, auth_val);

        let client = reqwest::Client::builder()
            .default_headers(headers)
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|e| AdapterError::Forge(format!("http client init failed: {e}")))?;

        Ok(Self {
            client,
            cfg,
            observed_queue_labels: Arc::new(Mutex::new(BTreeMap::new())),
            limiter: RateLimiter::new(ratelimit::GITHUB),
        })
    }

    /// Shared rate-limit state, so the poll loop can stretch its interval when the budget runs low.
    pub fn rate_limiter(&self) -> RateLimiter {
        self.limiter.clone()
    }

    fn repo_url(&self, suffix: &str) -> String {
        format!(
            "{}/repos/{}/{}{}",
            self.cfg.api_base, self.cfg.owner, self.cfg.repo, suffix
        )
    }

    async fn get_with_retry(&self, url: &str) -> Result<reqwest::Response, AdapterError> {
        self.limiter
            .send("GET", url, Replay::Safe, || self.client.get(url))
            .await
    }

    /// Removes `label` from `pr`; a missing label (404) is fine, a rate limit propagates.
    async fn remove_label(&self, pr: PrNumber, label: &str) -> Result<(), AdapterError> {
        let encoded = percent_encode_component(label);
        let del_url = self.repo_url(&format!("/issues/{pr}/labels/{encoded}"));
        match self
            .limiter
            .send("DELETE", &del_url, Replay::Safe, || {
                self.client.delete(&del_url)
            })
            .await
        {
            Err(err) if is_rate_limited(&err) => Err(err),
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Deserialize)]
struct GhRefResponse {
    object: GhRefObject,
}

#[derive(Debug, Deserialize)]
struct GhRefObject {
    sha: String,
}

#[derive(Debug, Deserialize)]
struct GhPullSummary {
    number: u64,
    title: String,
    #[serde(default)]
    draft: bool,
    head: GhPullHead,
    #[serde(default)]
    base: Option<GhPullBase>,
    #[serde(default)]
    user: Option<GhUser>,
    #[serde(default)]
    labels: Vec<GhLabel>,
    #[serde(default)]
    changed_files: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct GhPullBase {
    #[serde(rename = "ref")]
    branch_ref: String,
}

#[derive(Debug, Deserialize)]
struct GhUser {
    login: String,
}

#[derive(Debug, Deserialize)]
struct GhPullHead {
    sha: String,
    #[serde(default, rename = "ref")]
    branch_ref: Option<String>,
    #[serde(default)]
    repo: Option<GhPullRepoRef>,
}

#[derive(Debug, Deserialize)]
struct GhPullRepoRef {
    full_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GhLabel {
    name: String,
}

#[derive(Debug, Serialize)]
struct GhStatusBody<'a> {
    state: &'a str,
    context: &'a str,
    description: &'a str,
}

#[derive(Debug, Serialize)]
struct GhLabelsBody<'a> {
    labels: &'a [&'a str],
}

#[derive(Debug, Serialize)]
struct GhCommentBody<'a> {
    body: &'a str,
}

#[derive(Debug, Serialize)]
struct GhClosePullBody<'a> {
    state: &'a str,
}

impl Forge for GitHubForge {
    async fn fetch_target_head(&self, branch: &str) -> Result<CommitSha, AdapterError> {
        let encoded = percent_encode_component(branch);
        let url = self.repo_url(&format!("/git/ref/heads/{encoded}"));
        let resp = self.get_with_retry(&url).await?;

        if !resp.status().is_success() {
            let code = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(AdapterError::Forge(format!(
                "GET {url} returned {code}: {text}"
            )));
        }

        let parsed: GhRefResponse = resp
            .json()
            .await
            .map_err(|e| AdapterError::Forge(format!("invalid ref JSON: {e}")))?;
        Ok(CommitSha(parsed.object.sha))
    }

    async fn list_queued_prs(&self) -> Result<Vec<CandidatePr>, AdapterError> {
        const PER_PAGE: usize = 100;
        const MAX_PAGES: usize = 25;

        let encoded_base = percent_encode_component(&self.cfg.target_branch);
        let mut pulls = Vec::new();
        for page in 1..=MAX_PAGES {
            let url = self.repo_url(&format!(
                "/pulls?state=open&base={encoded_base}&sort=created&direction=asc&per_page={PER_PAGE}&page={page}"
            ));
            let resp = self.get_with_retry(&url).await?;

            if !resp.status().is_success() {
                let code = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(AdapterError::Forge(format!(
                    "GET {url} returned {code}: {text}"
                )));
            }

            let page_items: Vec<GhPullSummary> = resp
                .json()
                .await
                .map_err(|e| AdapterError::Forge(format!("invalid pulls JSON: {e}")))?;
            let page_len = page_items.len();
            pulls.extend(page_items);
            if page_len < PER_PAGE {
                break;
            }
        }

        let known_queue_labels = self.cfg.labels.queue_labels();
        let expected_full = format!("{}/{}", self.cfg.owner, self.cfg.repo);
        let mut label_cache = BTreeMap::new();
        let mut queued = Vec::new();

        for pr in pulls {
            if pr.draft {
                continue;
            }
            if let Some(ref base) = pr.base
                && base.branch_ref != self.cfg.target_branch
            {
                continue;
            }
            let Some(priority) = self
                .cfg
                .labels
                .classify_labels(pr.labels.iter().map(|l| l.name.as_str()))
            else {
                continue;
            };

            let present_queue_labels: Vec<String> = pr
                .labels
                .iter()
                .filter(|l| known_queue_labels.contains(&l.name.as_str()))
                .map(|l| l.name.clone())
                .collect();
            label_cache.insert(pr.number, present_queue_labels);

            // Fail-closed fork detection: a missing or null `head.repo` (deleted fork!) is treated
            // as an untrusted fork so Locktender never executes `Regenerate` on its code.
            let same_repo = pr
                .head
                .repo
                .as_ref()
                .and_then(|r| r.full_name.as_deref())
                .is_some_and(|fnm| fnm.eq_ignore_ascii_case(&expected_full));

            queued.push(CandidatePr {
                number: pr.number,
                title: pr.title,
                head_sha: CommitSha(pr.head.sha),
                priority,
                changed_files_count: pr.changed_files.unwrap_or(1),
                enqueued_at: 0,
                scope: None,
                author: pr.user.map(|u| u.login),
                is_fork: !same_repo,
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
        let url = self.repo_url(&format!("/statuses/{}", sha.as_str()));
        let state_str = match status {
            GateStatus::Pending => "pending",
            GateStatus::Success => "success",
            GateStatus::Failure => "failure",
        };
        let truncated_desc: String = description.chars().take(135).collect();
        let body = GhStatusBody {
            state: state_str,
            context,
            description: &truncated_desc,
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
        // 1. Delete only the active `mq:*` labels actually observed on this PR (falling back to all 5 only if unknown).
        let labels_to_remove: Vec<String> = self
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

        for label in &labels_to_remove {
            self.remove_label(pr, label).await?;
        }

        // 2. Add `mq:rejected` and post rejection comment concurrently to halve round-trip latency!
        let add_url = self.repo_url(&format!("/issues/{pr}/labels"));
        let rejected = self.cfg.labels.rejected.as_str();
        let comment_url = self.repo_url(&format!("/issues/{pr}/comments"));
        let body = format_rejection_comment(pr, reason);

        let add_body = GhLabelsBody {
            labels: &[rejected],
        };
        let comment_body = GhCommentBody { body: &body };
        let add_fut = self.limiter.send("POST", &add_url, Replay::Safe, || {
            self.client.post(&add_url).json(&add_body)
        });
        // Comments are never replayed: a throttled comment surfaces as an error, not a duplicate.
        let comment_fut = self.limiter.send("POST", &comment_url, Replay::Never, || {
            self.client.post(&comment_url).json(&comment_body)
        });

        let (add_res, comment_res) = tokio::join!(add_fut, comment_fut);

        let add_resp = add_res?;
        if !add_resp.status().is_success() {
            let code = add_resp.status();
            let text = add_resp.text().await.unwrap_or_default();
            return Err(AdapterError::Forge(format!(
                "POST {add_url} returned {code}: {text}"
            )));
        }

        let comment_resp = comment_res?;
        if !comment_resp.status().is_success() {
            let code = comment_resp.status();
            let text = comment_resp.text().await.unwrap_or_default();
            return Err(AdapterError::Forge(format!(
                "POST {comment_url} returned {code}: {text}"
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
        for &pr in prs {
            // Closing comes first and is idempotent, so a failed call can simply be repeated.
            let close_url = self.repo_url(&format!("/pulls/{pr}"));
            let close_body = GhClosePullBody { state: "closed" };
            let resp = self
                .limiter
                .send("PATCH", &close_url, Replay::Safe, || {
                    self.client.patch(&close_url).json(&close_body)
                })
                .await?;
            if !resp.status().is_success() {
                let code = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(AdapterError::Forge(format!(
                    "PATCH {close_url} returned {code}: {text}"
                )));
            }

            let labels_to_remove: Vec<String> = self
                .observed_queue_labels
                .lock()
                .ok()
                .and_then(|mut g| g.remove(&pr))
                .unwrap_or_default();
            for label in &labels_to_remove {
                let _ = self.remove_label(pr, label).await;
            }

            let comment_url = self.repo_url(&format!("/issues/{pr}/comments"));
            let comment = format!(
                "<!-- locktender:landed strategy={} tip={} -->\nLanded on target branch in `{}` via Locktender (`{}`).",
                strategy.as_str(),
                landed_tip.as_str(),
                landed_tip.as_str(),
                strategy.as_str(),
            );
            let comment_body = GhCommentBody { body: &comment };
            let commented = self
                .limiter
                .send("POST", &comment_url, Replay::Never, || {
                    self.client.post(&comment_url).json(&comment_body)
                })
                .await;
            if let Err(err) = commented {
                eprintln!("[locktender] landed PR #{pr} is closed, but commenting failed: {err}");
            }
        }
        Ok(())
    }

    async fn list_open_prs_for_conflict_watch(&self) -> Result<Vec<OpenPrBranch>, AdapterError> {
        const PER_PAGE: usize = 100;
        const MAX_PAGES: usize = 25;

        let encoded_base = percent_encode_component(&self.cfg.target_branch);
        let expected_full = format!("{}/{}", self.cfg.owner, self.cfg.repo);
        let mut pulls = Vec::new();
        for page in 1..=MAX_PAGES {
            let url = self.repo_url(&format!(
                "/pulls?state=open&base={encoded_base}&sort=created&direction=asc&per_page={PER_PAGE}&page={page}"
            ));
            let resp = self.get_with_retry(&url).await?;
            if !resp.status().is_success() {
                let code = resp.status();
                let text = resp.text().await.unwrap_or_default();
                return Err(AdapterError::Forge(format!(
                    "GET {url} returned {code}: {text}"
                )));
            }
            let page_items: Vec<GhPullSummary> = resp
                .json()
                .await
                .map_err(|e| AdapterError::Forge(format!("invalid pulls JSON: {e}")))?;
            let page_len = page_items.len();
            pulls.extend(page_items);
            if page_len < PER_PAGE {
                break;
            }
        }

        let mut out = Vec::new();
        for pr in pulls {
            if pr.draft {
                continue;
            }
            if let Some(ref base) = pr.base
                && base.branch_ref != self.cfg.target_branch
            {
                continue;
            }
            // Fail-closed: deleted fork (`head.repo == null`) or missing `full_name` MUST be treated
            // as an external fork (`source_branch = None`), never as a trusted same-repo branch.
            let same_repo = pr
                .head
                .repo
                .as_ref()
                .and_then(|r| r.full_name.as_deref())
                .is_some_and(|fnm| fnm.eq_ignore_ascii_case(&expected_full));
            let source_branch = if same_repo {
                pr.head.branch_ref.filter(|b| !b.trim().is_empty())
            } else {
                None
            };
            out.push(OpenPrBranch {
                number: pr.number,
                title: pr.title,
                source_branch,
                head_sha: CommitSha(pr.head.sha),
                author: pr.user.map(|u| u.login),
            });
        }
        Ok(out)
    }

    async fn notify_open_pr_conflict(
        &self,
        pr: PrNumber,
        markdown_comment: &str,
    ) -> Result<(), AdapterError> {
        let comment_url = self.repo_url(&format!("/issues/{pr}/comments"));
        let body = GhCommentBody {
            body: markdown_comment,
        };
        let resp = self
            .limiter
            .send("POST", &comment_url, Replay::Never, || {
                self.client.post(&comment_url).json(&body)
            })
            .await?;
        if !resp.status().is_success() {
            let code = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(AdapterError::Forge(format!(
                "POST {comment_url} returned {code}: {text}"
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
    async fn github_forge_parses_prs_and_minimizes_rejection_http_calls() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Exact 5 HTTP requests total (down from 9!):
            // 1. GET /pulls
            // 2. POST /statuses/sha7
            // 3. DELETE /issues/7/labels/mq%3Ap0 (only the 1 label actually on PR #7!)
            // 4 & 5. Concurrent POST /issues/7/labels + POST /issues/7/comments
            for idx in 0..5 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");

                let body = if idx == 0 {
                    assert!(first_line.starts_with("GET /repos/acme/app/pulls"));
                    r#"[
                        {"number": 7, "title": "Hotfix", "draft": false, "head": {"sha": "sha7"}, "labels": [{"name": "mq:p0"}], "changed_files": 2},
                        {"number": 8, "title": "Unlabeled", "draft": false, "head": {"sha": "sha8"}, "labels": []},
                        {"number": 9, "title": "Rejected", "draft": false, "head": {"sha": "sha9"}, "labels": [{"name": "mq:ready"}, {"name": "mq:rejected"}]}
                    ]"#
                } else {
                    if idx == 2 {
                        assert!(
                            first_line
                                .starts_with("DELETE /repos/acme/app/issues/7/labels/mq%3Ap0")
                        );
                    }
                    "{}"
                };

                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let forge = GitHubForge::new(GitHubForgeConfig {
            api_base: format!("http://{addr}"),
            owner: "acme".into(),
            repo: "app".into(),
            target_branch: "main".into(),
            token: "ghp_test".into(),
            labels: LabelMapping::default(),
        })
        .unwrap();

        let prs = forge.list_queued_prs().await.unwrap();
        assert_eq!(prs.len(), 1);
        assert_eq!(prs[0].number, 7);
        assert_eq!(prs[0].priority, Priority::P0);

        forge
            .set_gate_status(
                &"sha7".into(),
                "locktender/gate",
                GateStatus::Success,
                "Batch #1 passed",
            )
            .await
            .unwrap();

        forge
            .reject_pr(
                7,
                &RejectionReason::MergeConflict {
                    conflicting_files: vec!["src/main.rs".into()],
                },
            )
            .await
            .unwrap();

        server.await.unwrap();
    }

    #[tokio::test]
    async fn github_forge_filters_target_base_paginates_past_100_and_honors_retry_after() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Request 1: 429 Too Many Requests with `Retry-After: 0`
            // Request 2: Page 1 (100 PRs: #1..=99 unlabeled, #100 targeting `release/v1` with `mq:ready`)
            // Request 3: Page 2 (1 PR: #101 targeting `main` with `mq:ready` -> MUST be discovered!)
            for idx in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                assert!(
                    first_line.contains("base=main"),
                    "GET /pulls must filter by base=main: {first_line}"
                );

                if idx == 0 {
                    let resp = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
                    sock.write_all(resp.as_bytes()).await.unwrap();
                    continue;
                }

                let body = if idx == 1 {
                    assert!(first_line.contains("page=1"));
                    let mut items: Vec<String> = (1..=99)
                        .map(|n| {
                            format!(
                                r#"{{"number":{n},"title":"old-{n}","draft":false,"base":{{"ref":"main"}},"head":{{"sha":"sha-{n}"}},"labels":[]}}"#
                            )
                        })
                        .collect();
                    items.push(
                        r#"{"number":100,"title":"wrong-base","draft":false,"base":{"ref":"release/v1"},"head":{"sha":"sha-100"},"labels":[{"name":"mq:ready"}]}"#
                            .into(),
                    );
                    format!("[{}]", items.join(","))
                } else {
                    assert!(first_line.contains("page=2"));
                    r#"[{"number":101,"title":"agent-101","draft":false,"base":{"ref":"main"},"head":{"sha":"sha-101"},"labels":[{"name":"mq:ready"}]}]"#
                        .into()
                };

                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let forge = GitHubForge::new(GitHubForgeConfig {
            api_base: format!("http://{addr}"),
            owner: "acme".into(),
            repo: "app".into(),
            target_branch: "main".into(),
            token: "ghp_test".into(),
            labels: LabelMapping::default(),
        })
        .unwrap();

        let prs = forge.list_queued_prs().await.unwrap();
        assert_eq!(prs.len(), 1);
        assert_eq!(prs[0].number, 101);
        assert_eq!(prs[0].head_sha.as_str(), "sha-101");
        assert!(
            prs[0].is_fork,
            "missing head.repo must fail closed as is_fork=true"
        );

        server.await.unwrap();
    }

    /// Serves `responses` (raw HTTP/1.1 head + body) in order; returns each request's first line.
    async fn scripted_server(
        responses: Vec<String>,
    ) -> (std::net::SocketAddr, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut seen = Vec::new();
            for resp in responses {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                seen.push(req.lines().next().unwrap_or("").to_owned());
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
            seen
        });
        (addr, handle)
    }

    fn http(status: &str, extra_headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\n{extra_headers}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn forge_at(addr: std::net::SocketAddr, labels: LabelMapping) -> GitHubForge {
        GitHubForge::new(GitHubForgeConfig {
            api_base: format!("http://{addr}"),
            owner: "acme".into(),
            repo: "app".into(),
            target_branch: "main".into(),
            token: "ghp_test".into(),
            labels,
        })
        .unwrap()
    }

    #[test]
    fn percent_encode_component_escapes_reserved_and_unicode() {
        assert_eq!(percent_encode_component("mq:p0"), "mq%3Ap0");
        assert_eq!(percent_encode_component("a b"), "a%20b");
        assert_eq!(percent_encode_component("area/ci"), "area%2Fci");
        assert_eq!(percent_encode_component("#1?x=%"), "%231%3Fx%3D%25");
        assert_eq!(percent_encode_component("ü"), "%C3%BC");
        assert_eq!(percent_encode_component("ok-_.~"), "ok-_.~");
    }

    #[tokio::test]
    async fn github_reject_percent_encodes_label_path_segment() {
        let labels = LabelMapping {
            p0: "merge queue/p0 #1?ü%".into(),
            ..LabelMapping::default()
        };
        let pulls = r#"[{"number":7,"title":"t","draft":false,"base":{"ref":"main"},"head":{"sha":"s7"},"labels":[{"name":"merge queue/p0 #1?ü%"}]}]"#;
        let (addr, server) = scripted_server(vec![
            http("200 OK", "", pulls),
            http("200 OK", "", "{}"),
            http("200 OK", "", "{}"),
            http("200 OK", "", "{}"),
        ])
        .await;
        let forge = forge_at(addr, labels);
        assert_eq!(forge.list_queued_prs().await.unwrap().len(), 1);
        forge
            .reject_pr(
                7,
                &RejectionReason::MergeConflict {
                    conflicting_files: vec![],
                },
            )
            .await
            .unwrap();
        let seen = server.await.unwrap();
        assert_eq!(
            seen[1],
            "DELETE /repos/acme/app/issues/7/labels/merge%20queue%2Fp0%20%231%3F%C3%BC%25 HTTP/1.1"
        );
    }

    #[tokio::test]
    async fn github_retries_idempotent_status_after_secondary_rate_limit_403() {
        let (addr, server) = scripted_server(vec![
            http(
                "403 Forbidden",
                "Retry-After: 0\r\n",
                r#"{"message":"You have exceeded a secondary rate limit"}"#,
            ),
            http("201 Created", "", "{}"),
        ])
        .await;
        let forge = forge_at(addr, LabelMapping::default());
        forge
            .set_gate_status(&"sha1".into(), "locktender/gate", GateStatus::Pending, "x")
            .await
            .unwrap();
        let seen = server.await.unwrap();
        assert_eq!(seen.len(), 2);
        assert!(
            seen.iter()
                .all(|l| l.starts_with("POST /repos/acme/app/statuses/sha1"))
        );
    }

    #[tokio::test]
    async fn github_never_replays_throttled_comment() {
        let (addr, server) = scripted_server(vec![http(
            "429 Too Many Requests",
            "Retry-After: 0\r\n",
            "{}",
        )])
        .await;
        let forge = forge_at(addr, LabelMapping::default());
        let err = forge
            .notify_open_pr_conflict(3, "conflict!")
            .await
            .unwrap_err();
        assert!(is_rate_limited(&err), "{err}");
        assert_eq!(
            server.await.unwrap().len(),
            1,
            "comment must be posted at most once"
        );
    }

    #[tokio::test]
    async fn github_long_primary_rate_limit_fails_fast_and_short_circuits_later_calls() {
        let (addr, server) = scripted_server(vec![http(
            "403 Forbidden",
            "X-RateLimit-Remaining: 0\r\nX-RateLimit-Reset: 4102444800\r\n",
            r#"{"message":"API rate limit exceeded"}"#,
        )])
        .await;
        let forge = forge_at(addr, LabelMapping::default());
        let started = std::time::Instant::now();
        let err = forge.fetch_target_head("main").await.unwrap_err();
        assert!(is_rate_limited(&err), "{err}");
        // Second call must not hit the server (which only scripted one response).
        let err2 = forge.fetch_target_head("main").await.unwrap_err();
        assert!(is_rate_limited(&err2), "{err2}");
        assert!(started.elapsed() < Duration::from_secs(5));
        // The reset is decades away: the block is capped instead of stopping the queue for years.
        let hint = forge.rate_limiter().poll_backoff().unwrap();
        assert!(
            (Duration::from_secs(3_500)..=ratelimit::MAX_THROTTLE).contains(&hint),
            "poll loop must back off for the capped block: {hint:?}"
        );
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn github_medium_throttle_fails_fast_instead_of_sleeping_inline() {
        let (addr, server) = scripted_server(vec![http(
            "429 Too Many Requests",
            "Retry-After: 30\r\n",
            r#"{"message":"slow down"}"#,
        )])
        .await;
        let forge = forge_at(addr, LabelMapping::default());
        // A 30s inline sleep would stall every repo the daemon drives from its single loop.
        let err = tokio::time::timeout(Duration::from_secs(10), forge.fetch_target_head("main"))
            .await
            .expect("forge call must not sleep through a 30s throttle")
            .unwrap_err();
        assert!(is_rate_limited(&err), "{err}");
        assert!(forge.rate_limiter().blocked_for().unwrap() > Duration::from_secs(20));
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn github_unbounded_retry_after_is_capped_without_panicking() {
        let (addr, server) = scripted_server(vec![http(
            "429 Too Many Requests",
            "Retry-After: 18446744073709551615\r\n",
            "{}",
        )])
        .await;
        let forge = forge_at(addr, LabelMapping::default());
        let err = forge.fetch_target_head("main").await.unwrap_err();
        assert!(is_rate_limited(&err), "{err}");
        assert!(forge.rate_limiter().blocked_for().unwrap() <= ratelimit::MAX_THROTTLE);
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn github_low_remaining_budget_asks_poll_loop_to_slow_down() {
        let reset = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 1_000;
        let (addr, server) = scripted_server(vec![http(
            "200 OK",
            &format!("X-RateLimit-Remaining: 10\r\nX-RateLimit-Reset: {reset}\r\n"),
            r#"{"object":{"sha":"abc"}}"#,
        )])
        .await;
        let forge = forge_at(addr, LabelMapping::default());
        assert_eq!(forge.rate_limiter().poll_backoff(), None);
        forge.fetch_target_head("main").await.unwrap();
        let hint = forge.rate_limiter().poll_backoff().unwrap();
        assert!(
            (Duration::from_secs(90)..=Duration::from_secs(100)).contains(&hint),
            "{hint:?}"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn github_deleted_fork_null_head_repo_fails_closed_as_fork() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let _ = sock.read(&mut buf).await.unwrap();
                let body = r#"[
                    {"number":201,"title":"deleted-fork","draft":false,"base":{"ref":"main"},"head":{"sha":"sha-201","ref":"evil-branch","repo":null},"labels":[{"name":"mq:ready"}]},
                    {"number":202,"title":"same-repo","draft":false,"base":{"ref":"main"},"head":{"sha":"sha-202","ref":"feat/local","repo":{"full_name":"acme/app"}},"labels":[{"name":"mq:ready"}]}
                ]"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let forge = GitHubForge::new(GitHubForgeConfig {
            api_base: format!("http://{addr}"),
            owner: "acme".into(),
            repo: "app".into(),
            target_branch: "main".into(),
            token: "ghp_test".into(),
            labels: LabelMapping::default(),
        })
        .unwrap();

        let open = forge.list_open_prs_for_conflict_watch().await.unwrap();
        assert_eq!(open.len(), 2);
        assert_eq!(
            open[0].source_branch, None,
            "deleted fork (`head.repo: null`) MUST have source_branch=None"
        );
        assert_eq!(open[1].source_branch.as_deref(), Some("feat/local"));

        let queued = forge.list_queued_prs().await.unwrap();
        assert!(queued[0].is_fork, "deleted fork MUST have is_fork=true");
        assert!(
            !queued[1].is_fork,
            "verified same-repo PR must have is_fork=false"
        );

        server.await.unwrap();
    }
}
