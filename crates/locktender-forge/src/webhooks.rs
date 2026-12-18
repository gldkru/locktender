//! Lightweight zero-bloat HTTP/1.1 Webhook Receiver (`/webhooks/github`, `/webhooks/gitlab`, `/healthz`).
//!
//! Wakes the `locktender daemon` reconcile loop in `<10 ms` on PR label/push/MR events while verifying
//! GitHub `X-Hub-Signature-256` (RFC 2104 HMAC-SHA256) and GitLab `X-Gitlab-Token` in constant time
//! with zero heavy web-framework crates.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};

const MAX_WEBHOOK_REQUEST_BYTES: usize = 512 * 1024;
const MAX_CONCURRENT_WEBHOOK_CONNS: usize = 32;
const MAX_WEBHOOK_CONN_DURATION: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookWakeEvent {
    pub source: String,
    pub repo_hint: Option<String>,
}

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// Pure-Rust FIPS 180-4 SHA-256 (zero external crate dependencies).
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        for (st, delta) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *st = st.wrapping_add(delta);
        }
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Pure-Rust RFC 2104 HMAC-SHA256 returning lowercase hex digest.
pub fn hmac_sha256_hex(key: &[u8], message: &[u8]) -> String {
    let mut key_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = sha256(key);
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Vec::with_capacity(64 + message.len());
    inner.extend_from_slice(&ipad);
    inner.extend_from_slice(message);
    let inner_hash = sha256(&inner);

    let mut outer = [0u8; 96];
    outer[..64].copy_from_slice(&opad);
    outer[64..].copy_from_slice(&inner_hash);
    let digest = sha256(&outer);

    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02x}"));
    }
    hex
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[derive(Debug, Default, Deserialize)]
struct WebhookBodyHints {
    #[serde(default)]
    repository: Option<GhRepoHint>,
    #[serde(default)]
    project: Option<GlProjectHint>,
}

#[derive(Debug, Deserialize)]
struct GhRepoHint {
    full_name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GlProjectHint {
    path_with_namespace: Option<String>,
}

fn extract_repo_hint(path: &str, body: &[u8]) -> Option<String> {
    if let Some(rest) = path.strip_prefix("/webhooks/repo/") {
        let trimmed = rest.trim_matches('/');
        if trimmed.contains('/') {
            return Some(trimmed.to_owned());
        }
    }
    let parsed: WebhookBodyHints = serde_json::from_slice(body).ok()?;
    parsed
        .repository
        .and_then(|r| r.full_name)
        .or_else(|| parsed.project.and_then(|p| p.path_with_namespace))
}

async fn write_http_response(stream: &mut TcpStream, status: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
}

async fn handle_webhook_connection(
    mut stream: TcpStream,
    secret: Option<Arc<String>>,
    wake_tx: mpsc::UnboundedSender<WebhookWakeEvent>,
) {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() >= MAX_WEBHOOK_REQUEST_BYTES {
            write_http_response(&mut stream, "413 Payload Too Large", r#"{"error":"too_large"}"#)
                .await;
            return;
        }
        match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut chunk)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return,
            Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
        }
    };

    let header_text = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = header_text.lines();
    let req_line = lines.next().unwrap_or("");
    let mut req_parts = req_line.split_whitespace();
    let method = req_parts.next().unwrap_or("");
    let raw_path = req_parts.next().unwrap_or("/");
    let path = raw_path.split('?').next().unwrap_or(raw_path);

    if method == "GET" && path == "/healthz" {
        write_http_response(&mut stream, "200 OK", r#"{"ok":true}"#).await;
        return;
    }
    if method != "POST" {
        write_http_response(
            &mut stream,
            "405 Method Not Allowed",
            r#"{"error":"method_not_allowed"}"#,
        )
        .await;
        return;
    }

    let mut content_len = 0usize;
    let mut gh_sig: Option<String> = None;
    let mut gl_tok: Option<String> = None;
    let mut pf_tok: Option<String> = None;

    for hdr in lines {
        if let Some((k, v)) = hdr.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            match key.as_str() {
                "content-length" => content_len = val.parse().unwrap_or(0),
                "x-hub-signature-256" => gh_sig = Some(val.to_owned()),
                "x-gitlab-token" => gl_tok = Some(val.to_owned()),
                "x-locktender-token" => pf_tok = Some(val.to_owned()),
                _ => {}
            }
        }
    }

    if content_len > MAX_WEBHOOK_REQUEST_BYTES {
        write_http_response(&mut stream, "413 Payload Too Large", r#"{"error":"too_large"}"#).await;
        return;
    }

    let body_start = header_end + 4;
    while buf.len().saturating_sub(body_start) < content_len {
        match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut chunk)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
            Ok(Ok(n)) => buf.extend_from_slice(&chunk[..n]),
        }
    }
    let body_end = (body_start + content_len).min(buf.len());
    let body = &buf[body_start..body_end];

    if let Some(ref sec) = secret
        && !sec.is_empty()
    {
        let verified = if let Some(ref sig) = gh_sig {
            let expected = format!("sha256={}", hmac_sha256_hex(sec.as_bytes(), body));
            constant_time_eq(sig.to_ascii_lowercase().as_bytes(), expected.as_bytes())
        } else if let Some(ref tok) = gl_tok {
            constant_time_eq(tok.as_bytes(), sec.as_bytes())
        } else if let Some(ref tok) = pf_tok {
            constant_time_eq(tok.as_bytes(), sec.as_bytes())
        } else {
            false
        };

        if !verified {
            write_http_response(
                &mut stream,
                "401 Unauthorized",
                r#"{"error":"invalid_webhook_signature"}"#,
            )
            .await;
            return;
        }
    }

    let source = if path.contains("gitlab") || gl_tok.is_some() {
        "gitlab"
    } else if path.contains("github") || gh_sig.is_some() {
        "github"
    } else {
        "webhook"
    };
    let repo_hint = extract_repo_hint(path, body);
    let _ = wake_tx.send(WebhookWakeEvent {
        source: source.into(),
        repo_hint,
    });
    write_http_response(&mut stream, "202 Accepted", r#"{"queued":true}"#).await;
}

/// Returns `true` if `bind_addr` only binds a local loopback interface (`127.0.0.1`, `[::1]`, `localhost`).
pub fn is_loopback_bind(bind_addr: &str) -> bool {
    let trimmed = bind_addr.trim();
    if let Ok(sock) = trimmed.parse::<SocketAddr>() {
        return sock.ip().is_loopback();
    }
    trimmed.starts_with("localhost:")
        || trimmed.starts_with("127.")
        || trimmed.starts_with("[::1]:")
}

/// Validates webhook bind security before exposing an HTTP port.
/// Refuses non-loopback binds without a non-empty secret unless `allow_unsigned == true`.
pub fn validate_webhook_bind_security(
    bind_addr: &str,
    secret: Option<&str>,
    allow_unsigned: bool,
) -> Result<(), String> {
    let has_secret = secret.is_some_and(|s| !s.trim().is_empty());
    if !has_secret && !allow_unsigned && !is_loopback_bind(bind_addr) {
        return Err(format!(
            "refusing to bind unauthenticated webhook listener on non-loopback address `{bind_addr}` without a non-empty webhook secret; set the secret environment variable, bind to `127.0.0.1:...`, or set `[webhooks] allow_unsigned = true` explicitly"
        ));
    }
    Ok(())
}

/// Binds an asynchronous HTTP webhook listener on `bind_addr` (e.g. `"0.0.0.0:9876"`),
/// returning `(bound_local_addr, wake_receiver, join_handle)`.
///
/// For non-loopback addresses without a secret, callers must explicitly opt in via
/// `spawn_webhook_listener_with_policy(..., true)`.
pub async fn spawn_webhook_listener(
    bind_addr: &str,
    secret: Option<String>,
) -> std::io::Result<(
    SocketAddr,
    mpsc::UnboundedReceiver<WebhookWakeEvent>,
    tokio::task::JoinHandle<()>,
)> {
    spawn_webhook_listener_with_policy(bind_addr, secret, false).await
}

/// Binds an asynchronous HTTP webhook listener enforcing `validate_webhook_bind_security`.
pub async fn spawn_webhook_listener_with_policy(
    bind_addr: &str,
    secret: Option<String>,
    allow_unsigned: bool,
) -> std::io::Result<(
    SocketAddr,
    mpsc::UnboundedReceiver<WebhookWakeEvent>,
    tokio::task::JoinHandle<()>,
)> {
    spawn_webhook_listener_with_limits(
        bind_addr,
        secret,
        allow_unsigned,
        MAX_CONCURRENT_WEBHOOK_CONNS,
        MAX_WEBHOOK_CONN_DURATION,
    )
    .await
}

async fn spawn_webhook_listener_with_limits(
    bind_addr: &str,
    secret: Option<String>,
    allow_unsigned: bool,
    max_concurrent: usize,
    conn_deadline: Duration,
) -> std::io::Result<(
    SocketAddr,
    mpsc::UnboundedReceiver<WebhookWakeEvent>,
    tokio::task::JoinHandle<()>,
)> {
    let clean_secret = secret.filter(|s| !s.trim().is_empty());
    if let Err(msg) =
        validate_webhook_bind_security(bind_addr, clean_secret.as_deref(), allow_unsigned)
    {
        return Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, msg));
    }
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    let (tx, rx) = mpsc::unbounded_channel();
    let secret_arc = clean_secret.map(Arc::new);
    let conn_limit = Arc::new(Semaphore::new(max_concurrent.max(1)));

    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let Ok(permit) = Arc::clone(&conn_limit).try_acquire_owned() else {
                let _ = tokio::time::timeout(
                    Duration::from_millis(500),
                    write_http_response(
                        &mut stream,
                        "503 Service Unavailable",
                        r#"{"error":"too_many_connections"}"#,
                    ),
                )
                .await;
                continue;
            };
            let tx_clone = tx.clone();
            let sec_clone = secret_arc.clone();
            tokio::spawn(async move {
                let _permit = permit;
                // Hard end-to-end connection deadline defeats byte-at-a-time slowloris attacks.
                let _ = tokio::time::timeout(
                    conn_deadline,
                    handle_webhook_connection(stream, sec_clone, tx_clone),
                )
                .await;
            });
        }
    });

    Ok((local_addr, rx, handle))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hmac_sha256_matches_ietf_rfc_4231_vectors() {
        // RFC 4231 Test Case 2:
        let digest = hmac_sha256_hex(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            digest,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[tokio::test]
    async fn webhook_listener_verifies_github_hmac_and_gitlab_token_and_wakes_reconciler() {
        let (addr, mut rx, handle) =
            spawn_webhook_listener("127.0.0.1:0", Some("topsecret".into()))
                .await
                .unwrap();
        let client = reqwest::Client::new();

        // 1. Forged GitHub webhook -> 401 Unauthorized, zero wakeups!
        let bad_resp = client
            .post(format!("http://{addr}/webhooks/github"))
            .header("X-Hub-Signature-256", "sha256=deadbeef")
            .body(r#"{"repository":{"full_name":"corp/app"}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(bad_resp.status().as_u16(), 401);
        assert!(rx.try_recv().is_err());

        // 2. Valid HMAC-signed GitHub webhook -> 202 Accepted + instant wakeup with repo_hint!
        let gh_body = br#"{"action":"labeled","repository":{"full_name":"corp/app"}}"#;
        let gh_sig = format!("sha256={}", hmac_sha256_hex(b"topsecret", gh_body));
        let ok_gh = client
            .post(format!("http://{addr}/webhooks/github"))
            .header("X-Hub-Signature-256", gh_sig)
            .body(gh_body.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(ok_gh.status().as_u16(), 202);
        let ev1 = rx.recv().await.unwrap();
        assert_eq!(ev1.source, "github");
        assert_eq!(ev1.repo_hint.as_deref(), Some("corp/app"));

        // 3. Valid GitLab token webhook -> 202 Accepted + instant wakeup with project path!
        let gl_body = br#"{"object_kind":"merge_request","project":{"path_with_namespace":"corp/mono"}}"#;
        let ok_gl = client
            .post(format!("http://{addr}/webhooks/gitlab"))
            .header("X-Gitlab-Token", "topsecret")
            .body(gl_body.to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(ok_gl.status().as_u16(), 202);
        let ev2 = rx.recv().await.unwrap();
        assert_eq!(ev2.source, "gitlab");
        assert_eq!(ev2.repo_hint.as_deref(), Some("corp/mono"));

        handle.abort();

        // 4. Non-loopback `0.0.0.0:0` without secret and without `allow_unsigned` MUST be refused!
        let unsigned_public = spawn_webhook_listener("0.0.0.0:0", None).await;
        assert!(
            unsigned_public.is_err(),
            "non-loopback bind without secret must fail unless allow_unsigned=true"
        );
    }

    #[tokio::test]
    async fn webhook_listener_defeats_slowloris_with_concurrency_cap_and_hard_deadline() {
        let (addr, mut rx, handle) = spawn_webhook_listener_with_limits(
            "127.0.0.1:0",
            Some("sec".into()),
            false,
            2,
            Duration::from_millis(180),
        )
        .await
        .unwrap();

        // Saturate both connection slots with slowloris clients sending partial headers.
        let mut s1 = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut s2 = tokio::net::TcpStream::connect(addr).await.unwrap();
        s1.write_all(b"POST /webhooks/gitlab HTTP/1.1\r\n").await.unwrap();
        s2.write_all(b"POST /webhooks/gitlab HTTP/1.1\r\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;

        // 3rd concurrent request MUST immediately receive 503 Service Unavailable!
        let client = reqwest::Client::new();
        let capped = client
            .post(format!("http://{addr}/webhooks/gitlab"))
            .header("X-Gitlab-Token", "sec")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(capped.status().as_u16(), 503);

        // Wait past the 180ms hard per-connection deadline: even while s1/s2 remain open
        // without closing, the server drops them and accepts new valid webhooks cleanly!
        tokio::time::sleep(Duration::from_millis(240)).await;
        let recovered = client
            .post(format!("http://{addr}/webhooks/gitlab"))
            .header("X-Gitlab-Token", "sec")
            .body(r#"{"project":{"path_with_namespace":"corp/ok"}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(recovered.status().as_u16(), 202);
        let ev = rx.recv().await.unwrap();
        assert_eq!(ev.repo_hint.as_deref(), Some("corp/ok"));

        drop(s1);
        drop(s2);
        handle.abort();
    }
}
