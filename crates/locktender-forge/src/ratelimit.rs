//! Forge REST rate-limit handling shared by the GitHub and GitLab adapters.
//!
//! Parses `Retry-After` plus the `*RateLimit-Remaining` / `*RateLimit-Reset` headers, waits
//! inline for short throttles (capped by [`MAX_INLINE_WAIT`]), and otherwise returns a
//! rate-limited [`AdapterError`] (see [`is_rate_limited`]) so callers back off. The shared
//! [`RateLimiter`] state also lets the poll loop stretch its interval via
//! [`RateLimiter::poll_backoff`] before the budget is exhausted.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::header::HeaderMap;

use crate::AdapterError;

/// Remaining-request budget below which the poll loop is asked to slow down.
pub const LOW_REMAINING_THRESHOLD: u64 = 50;
/// Longest throttle a single forge call sleeps through before failing with a rate-limit error.
/// Kept short: the daemon drives every repo from one loop, so an inline sleep stalls them all.
pub const MAX_INLINE_WAIT: Duration = Duration::from_secs(5);
/// Upper bound on any header-derived block (`Retry-After`, reset timestamps): forge budgets reset
/// within an hour, so anything longer is a bogus or hostile header, not a reason to stop for days.
pub const MAX_THROTTLE: Duration = Duration::from_secs(3600);
/// Prefix of every rate-limit [`AdapterError::Forge`] message.
pub const RATE_LIMITED_MARKER: &str = "rate limited:";

/// Fallback when a 429 carries neither `Retry-After` nor a reset timestamp.
const DEFAULT_THROTTLE: Duration = Duration::from_secs(5);
/// GitHub documents "wait at least one minute" for secondary limits without headers.
const SECONDARY_THROTTLE: Duration = Duration::from_secs(60);

/// True when `err` came from a forge rate limit (transient; back off and retry later).
pub fn is_rate_limited(err: &AdapterError) -> bool {
    matches!(err, AdapterError::Forge(msg) if msg.starts_with(RATE_LIMITED_MARKER))
}

/// Header names of one forge's rate-limit dialect.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Dialect {
    pub remaining: &'static str,
    pub reset: &'static str,
    /// GitHub reports secondary limits as a plain 403 whose body mentions "rate limit".
    pub sniff_403_body: bool,
}

pub(crate) const GITHUB: Dialect = Dialect {
    remaining: "x-ratelimit-remaining",
    reset: "x-ratelimit-reset",
    sniff_403_body: true,
};

pub(crate) const GITLAB: Dialect = Dialect {
    remaining: "ratelimit-remaining",
    reset: "ratelimit-reset",
    sniff_403_body: false,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RateLimitHeaders {
    pub remaining: Option<u64>,
    /// Unix epoch seconds at which the budget resets.
    pub reset_epoch: Option<u64>,
    pub retry_after_secs: Option<u64>,
}

fn header_u64(headers: &HeaderMap, name: &str) -> Option<u64> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

pub(crate) fn parse_headers(headers: &HeaderMap, dialect: Dialect) -> RateLimitHeaders {
    RateLimitHeaders {
        remaining: header_u64(headers, dialect.remaining),
        reset_epoch: header_u64(headers, dialect.reset),
        retry_after_secs: header_u64(headers, "retry-after"),
    }
}

/// How long to wait before retrying, or `None` if the response is not a rate limit.
///
/// `secondary_hint` is set when a 403 body names a (secondary) rate limit.
pub fn throttle_wait(
    status: u16,
    headers: &RateLimitHeaders,
    secondary_hint: bool,
    now_epoch: u64,
) -> Option<Duration> {
    let limited = status == 429
        || (status == 403
            && (headers.remaining == Some(0)
                || headers.retry_after_secs.is_some()
                || secondary_hint));
    if !limited {
        return None;
    }
    if let Some(secs) = headers.retry_after_secs {
        return Some(Duration::from_secs(secs).min(MAX_THROTTLE));
    }
    if headers.remaining == Some(0)
        && let Some(reset) = headers.reset_epoch
    {
        return Some(Duration::from_secs(
            reset
                .saturating_sub(now_epoch)
                .clamp(1, MAX_THROTTLE.as_secs()),
        ));
    }
    Some(if secondary_hint {
        SECONDARY_THROTTLE
    } else {
        DEFAULT_THROTTLE
    })
}

/// Suggested minimum poll interval given the last observed budget, or `None` if unconstrained.
///
/// While blocked (`blocked_for`, the time left on the current block), waits out the block; below
/// [`LOW_REMAINING_THRESHOLD`], spreads the remaining requests evenly over the time left until
/// reset. Never exceeds [`MAX_THROTTLE`].
pub fn poll_backoff_for(
    remaining: Option<u64>,
    reset_epoch: Option<u64>,
    blocked_for: Option<Duration>,
    now_epoch: u64,
) -> Option<Duration> {
    if let Some(block) = blocked_for.filter(|d| !d.is_zero()) {
        return Some(block.min(MAX_THROTTLE));
    }
    let remaining = remaining?;
    let reset = reset_epoch?;
    if remaining >= LOW_REMAINING_THRESHOLD || reset <= now_epoch {
        return None;
    }
    let left = (reset - now_epoch).min(MAX_THROTTLE.as_secs());
    Some(Duration::from_secs(left / remaining.max(1)))
}

fn now_epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[derive(Debug, Default)]
struct State {
    remaining: Option<u64>,
    reset_epoch: Option<u64>,
    /// Monotonic: wall-clock jumps neither lift nor extend a block.
    blocked_until: Option<Instant>,
}

impl State {
    fn blocked_for(&self, now: Instant) -> Option<Duration> {
        self.blocked_until
            .and_then(|until| until.checked_duration_since(now))
            .filter(|d| !d.is_zero())
    }
}

/// Whether a request may be re-sent automatically after a throttle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Replay {
    /// Idempotent (GET, label add/remove, status set, close): retry once after waiting.
    Safe,
    /// Not safe to repeat (comments): never re-sent; a throttle surfaces as an error.
    Never,
}

/// Shared per-forge rate-limit state; cheap to clone.
#[derive(Debug, Clone)]
pub struct RateLimiter {
    dialect: Dialect,
    state: Arc<Mutex<State>>,
}

impl RateLimiter {
    pub(crate) fn new(dialect: Dialect) -> Self {
        Self {
            dialect,
            state: Arc::default(),
        }
    }

    /// Minimum poll interval the forge currently asks for (see [`poll_backoff_for`]).
    pub fn poll_backoff(&self) -> Option<Duration> {
        let s = self.state.lock().ok()?;
        poll_backoff_for(
            s.remaining,
            s.reset_epoch,
            s.blocked_for(Instant::now()),
            now_epoch(),
        )
    }

    /// Time left on the current throttle block; every forge call fails fast until it elapses.
    pub fn blocked_for(&self) -> Option<Duration> {
        self.state.lock().ok()?.blocked_for(Instant::now())
    }

    /// Records a response. Concurrent requests may answer out of order, so a block only ever
    /// grows and, within one reset window, the remaining budget only ever shrinks.
    fn observe(&self, h: &RateLimitHeaders, block: Option<Duration>, now: Instant) {
        let Ok(mut s) = self.state.lock() else {
            return;
        };
        if let Some(remaining) = h.remaining {
            let stale =
                h.reset_epoch == s.reset_epoch && s.remaining.is_some_and(|r| r < remaining);
            if !stale {
                s.remaining = Some(remaining);
                s.reset_epoch = h.reset_epoch;
            }
        }
        if let Some(until) = block.and_then(|wait| now.checked_add(wait.min(MAX_THROTTLE))) {
            s.blocked_until = Some(s.blocked_until.map_or(until, |cur| cur.max(until)));
        }
    }

    /// Sends `build()` honoring throttles. `label` is e.g. `"GET"` for error messages.
    pub(crate) async fn send(
        &self,
        label: &str,
        url: &str,
        replay: Replay,
        build: impl Fn() -> reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, AdapterError> {
        let limited = |wait: Duration| {
            AdapterError::Forge(format!(
                "{RATE_LIMITED_MARKER} {label} {url} throttled for {}s",
                wait.as_secs()
            ))
        };
        let mut attempt = 0;
        loop {
            if let Some(wait) = self.blocked_for() {
                if wait > MAX_INLINE_WAIT {
                    return Err(limited(wait));
                }
                tokio::time::sleep(wait).await;
            }
            let resp = build()
                .send()
                .await
                .map_err(|e| AdapterError::Forge(format!("{label} {url} failed: {e}")))?;
            let status = resp.status();
            let headers = parse_headers(resp.headers(), self.dialect);
            let now = now_epoch();
            let wait = match throttle_wait(status.as_u16(), &headers, false, now) {
                Some(wait) => wait,
                None if status.as_u16() == 403 && self.dialect.sniff_403_body => {
                    let text = resp.text().await.unwrap_or_default();
                    let secondary = text.to_ascii_lowercase().contains("rate limit");
                    match throttle_wait(403, &headers, secondary, now) {
                        Some(wait) => wait,
                        None => {
                            self.observe(&headers, None, Instant::now());
                            return Err(AdapterError::Forge(format!(
                                "{label} {url} returned {status}: {text}"
                            )));
                        }
                    }
                }
                None => {
                    self.observe(&headers, None, Instant::now());
                    return Ok(resp);
                }
            };
            self.observe(&headers, Some(wait), Instant::now());
            if replay == Replay::Never || attempt > 0 || wait > MAX_INLINE_WAIT {
                return Err(limited(wait));
            }
            // The pre-send check at the top of the loop sleeps out the block `observe` recorded.
            attempt += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    fn hdrs(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, HeaderValue::from_str(v).unwrap());
        }
        h
    }

    #[test]
    fn parses_github_and_gitlab_rate_limit_headers() {
        let gh = parse_headers(
            &hdrs(&[
                ("x-ratelimit-remaining", "12"),
                ("x-ratelimit-reset", "1700000100"),
                ("retry-after", " 7 "),
            ]),
            GITHUB,
        );
        assert_eq!(
            gh,
            RateLimitHeaders {
                remaining: Some(12),
                reset_epoch: Some(1_700_000_100),
                retry_after_secs: Some(7),
            }
        );
        let gl = parse_headers(
            &hdrs(&[
                ("ratelimit-remaining", "0"),
                ("ratelimit-reset", "1700000005"),
            ]),
            GITLAB,
        );
        assert_eq!(gl.remaining, Some(0));
        assert_eq!(gl.reset_epoch, Some(1_700_000_005));
        // HTTP-date Retry-After is not parsed; falls back to reset/default handling.
        let date = parse_headers(
            &hdrs(&[("retry-after", "Wed, 21 Oct 2015 07:28:00 GMT")]),
            GITHUB,
        );
        assert_eq!(date.retry_after_secs, None);
    }

    #[test]
    fn throttle_wait_prefers_retry_after_then_reset_then_defaults() {
        let now = 1_000;
        let none = RateLimitHeaders::default();
        assert_eq!(throttle_wait(200, &none, false, now), None);
        assert_eq!(throttle_wait(404, &none, false, now), None);
        // Plain 403 (permissions) is not a throttle.
        assert_eq!(throttle_wait(403, &none, false, now), None);
        assert_eq!(
            throttle_wait(429, &none, false, now),
            Some(DEFAULT_THROTTLE)
        );
        assert_eq!(
            throttle_wait(403, &none, true, now),
            Some(SECONDARY_THROTTLE)
        );

        let retry = RateLimitHeaders {
            retry_after_secs: Some(30),
            remaining: Some(0),
            reset_epoch: Some(5_000),
        };
        assert_eq!(
            throttle_wait(403, &retry, false, now),
            Some(Duration::from_secs(30))
        );

        let primary = RateLimitHeaders {
            remaining: Some(0),
            reset_epoch: Some(1_090),
            retry_after_secs: None,
        };
        assert_eq!(
            throttle_wait(403, &primary, false, now),
            Some(Duration::from_secs(90))
        );
        // Reset already passed (clock skew): still wait at least a second.
        let stale = RateLimitHeaders {
            reset_epoch: Some(900),
            ..primary
        };
        assert_eq!(
            throttle_wait(429, &stale, false, now),
            Some(Duration::from_secs(1))
        );
        // Remaining > 0 on a 403 without hints is an auth failure, not a throttle.
        let not_out = RateLimitHeaders {
            remaining: Some(10),
            ..primary
        };
        assert_eq!(throttle_wait(403, &not_out, false, now), None);
    }

    #[test]
    fn poll_backoff_stretches_only_when_budget_is_low_or_blocked() {
        assert_eq!(poll_backoff_for(None, None, None, 0), None);
        assert_eq!(poll_backoff_for(Some(4_000), Some(3_600), None, 0), None);
        assert_eq!(poll_backoff_for(Some(50), Some(3_600), None, 0), None);
        assert_eq!(
            poll_backoff_for(Some(10), Some(600), None, 0),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            poll_backoff_for(Some(0), Some(600), None, 0),
            Some(Duration::from_secs(600))
        );
        assert_eq!(poll_backoff_for(Some(1), Some(100), None, 200), None);
        assert_eq!(
            poll_backoff_for(Some(4_000), Some(3_600), Some(Duration::from_secs(30)), 100),
            Some(Duration::from_secs(30))
        );
        assert_eq!(
            poll_backoff_for(Some(4_000), Some(3_600), Some(Duration::ZERO), 100),
            None
        );
    }

    #[test]
    fn hostile_rate_limit_headers_are_capped_and_never_overflow() {
        let now = 1_700_000_000;
        let huge_retry = RateLimitHeaders {
            retry_after_secs: Some(u64::MAX),
            ..RateLimitHeaders::default()
        };
        assert_eq!(
            throttle_wait(429, &huge_retry, false, now),
            Some(MAX_THROTTLE)
        );
        let huge_reset = RateLimitHeaders {
            remaining: Some(0),
            reset_epoch: Some(u64::MAX),
            retry_after_secs: None,
        };
        assert_eq!(
            throttle_wait(403, &huge_reset, false, now),
            Some(MAX_THROTTLE)
        );
        assert_eq!(
            poll_backoff_for(Some(1), Some(u64::MAX), None, now),
            Some(MAX_THROTTLE)
        );

        // Even an uncapped block handed straight to `observe` must not panic or block for days.
        let limiter = RateLimiter::new(GITHUB);
        limiter.observe(&huge_reset, Some(Duration::MAX), Instant::now());
        let block = limiter.blocked_for().unwrap();
        assert!(block <= MAX_THROTTLE && block > MAX_THROTTLE - Duration::from_secs(60));
        assert!(limiter.poll_backoff().unwrap() <= MAX_THROTTLE);
    }

    #[test]
    fn out_of_order_responses_never_shrink_a_block_or_grow_the_budget() {
        let limiter = RateLimiter::new(GITLAB);
        let now = Instant::now();
        let long = RateLimitHeaders {
            remaining: Some(0),
            reset_epoch: Some(5_000),
            retry_after_secs: Some(600),
        };
        let short_stale = RateLimitHeaders {
            remaining: Some(40),
            reset_epoch: Some(5_000),
            retry_after_secs: Some(10),
        };
        limiter.observe(&long, Some(Duration::from_secs(600)), now);
        // A concurrent request that was throttled earlier answers last with a shorter block.
        limiter.observe(&short_stale, Some(Duration::from_secs(10)), now);
        assert!(
            limiter.blocked_for().unwrap() > Duration::from_secs(590),
            "a later, shorter throttle must not lift the longer block"
        );
        let s = limiter.state.lock().unwrap();
        assert_eq!(
            s.remaining,
            Some(0),
            "stale budget in the same window must not win"
        );
    }
}
