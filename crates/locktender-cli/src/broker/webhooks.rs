//! Webhook wakeups for the daemon loop: debouncing and the tick/webhook select.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use locktender_forge::webhooks::WebhookWakeEvent;

/// Coalesces webhook wakeups: a webhook only marks its repo hint dirty, and each hint gets at
/// most one webhook-triggered sync per debounce window (leading edge immediately, the rest
/// coalesced into one trailing sync once the window elapses). Only hints naming a managed repo
/// (or `*`) are tracked, so unauthenticated webhook traffic cannot grow its state.
#[derive(Debug)]
pub struct WebhookDebouncer {
    window: Duration,
    /// Lowercase slugs of managed repos plus `*`.
    known: BTreeSet<String>,
    last_sync: BTreeMap<String, Instant>,
    dirty: BTreeSet<String>,
}

impl WebhookDebouncer {
    pub fn new<'a>(window: Duration, repo_slugs: impl IntoIterator<Item = &'a str>) -> Self {
        let mut known: BTreeSet<String> = repo_slugs
            .into_iter()
            .map(str::to_ascii_lowercase)
            .collect();
        known.insert("*".to_owned());
        Self {
            window,
            known,
            last_sync: BTreeMap::new(),
            dirty: BTreeSet::new(),
        }
    }

    pub fn set_window(&mut self, window: Duration) {
        self.window = window;
    }

    /// Replaces the managed repo slugs after the project set changed.
    pub fn set_repos<'a>(&mut self, repo_slugs: impl IntoIterator<Item = &'a str>) {
        self.known = repo_slugs
            .into_iter()
            .map(str::to_ascii_lowercase)
            .collect();
        self.known.insert("*".to_owned());
        self.dirty.retain(|h| self.known.contains(h));
        self.last_sync.retain(|h, _| self.known.contains(h));
    }

    /// Marks a (lowercase) hint dirty; hints naming no managed repo are dropped.
    pub fn mark_dirty(&mut self, hint: String) {
        if self.known.contains(&hint) {
            self.dirty.insert(hint);
        }
    }

    /// Dirty hints whose window has elapsed at `now`; they are recorded as synced at `now`.
    pub fn take_due(&mut self, now: Instant) -> Vec<String> {
        let due: Vec<String> = self
            .dirty
            .iter()
            .filter(|h| {
                self.last_sync
                    .get(*h)
                    .is_none_or(|prev| now.saturating_duration_since(*prev) >= self.window)
            })
            .cloned()
            .collect();
        for h in &due {
            self.dirty.remove(h);
            self.last_sync.insert(h.clone(), now);
        }
        due
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Wake {
    Tick,
    Webhook(String),
}

pub(super) fn slot_ticker(period: Duration) -> tokio::time::Interval {
    let mut ticker = tokio::time::interval(period);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker
}

/// Next daemon wakeup. The ticker lives across calls, so webhook traffic never postpones ticks.
pub(super) async fn next_wake(
    ticker: &mut tokio::time::Interval,
    webhook_rx: &mut Option<tokio::sync::mpsc::UnboundedReceiver<WebhookWakeEvent>>,
) -> Wake {
    loop {
        tokio::select! {
            _ = ticker.tick() => return Wake::Tick,
            ev = async {
                match webhook_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => match ev {
                Some(ev) => {
                    return Wake::Webhook(
                        ev.repo_hint.as_deref().unwrap_or("*").to_ascii_lowercase(),
                    );
                }
                None => *webhook_rx = None,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhook_burst_within_window_triggers_exactly_one_sync_then_one_trailing() {
        let window = Duration::from_secs(2);
        let mut d = WebhookDebouncer::new(window, ["Acme/App", "acme/other"]);
        let t0 = Instant::now();
        let mut syncs = Vec::new();
        for i in 0..20u64 {
            let at = t0 + Duration::from_millis(i * 50);
            d.mark_dirty("acme/app".into());
            syncs.extend(d.take_due(at).into_iter().map(|h| (h, at)));
        }
        assert_eq!(syncs, vec![("acme/app".to_owned(), t0)]);
        // Still inside the window: the coalesced burst waits.
        assert!(d.take_due(t0 + Duration::from_millis(1_999)).is_empty());
        // Window elapsed: one trailing sync for the whole burst, then nothing.
        assert_eq!(d.take_due(t0 + window), vec!["acme/app".to_owned()]);
        assert!(d.take_due(t0 + window * 5).is_empty());
        // Other repos are debounced independently.
        d.mark_dirty("acme/other".into());
        assert_eq!(d.take_due(t0 + window), vec!["acme/other".to_owned()]);
    }

    #[tokio::test]
    async fn webhook_flood_never_postpones_regular_ticks() {
        let period = Duration::from_millis(50);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let flood = tokio::spawn(async move {
            loop {
                if tx
                    .send(WebhookWakeEvent {
                        repo_hint: Some("Acme/App".into()),
                        source: "github".into(),
                    })
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let mut rx = Some(rx);
        let mut ticker = slot_ticker(period);
        let mut d = WebhookDebouncer::new(Duration::from_secs(2), ["acme/app"]);
        let (mut ticks, mut syncs) = (0, 0);
        let started = Instant::now();
        while started.elapsed() < Duration::from_millis(600) {
            match next_wake(&mut ticker, &mut rx).await {
                Wake::Tick => ticks += 1,
                Wake::Webhook(hint) => {
                    assert_eq!(hint, "acme/app");
                    d.mark_dirty(hint);
                    syncs += d.take_due(Instant::now()).len();
                }
            }
        }
        drop(rx);
        flood.abort();
        assert!(ticks >= 8, "ticks starved by webhook flood: {ticks}");
        assert_eq!(syncs, 1, "one webhook-triggered sync per debounce window");
    }

    #[test]
    fn webhook_debouncer_ignores_hints_for_unmanaged_repos() {
        let mut d = WebhookDebouncer::new(Duration::from_secs(2), ["Acme/App"]);
        let t0 = Instant::now();
        for i in 0..1_000 {
            d.mark_dirty(format!("attacker/repo-{i}"));
        }
        assert!(
            d.take_due(t0).is_empty(),
            "unknown repos must never trigger a sync"
        );
        assert!(
            d.dirty.is_empty() && d.last_sync.is_empty(),
            "state must stay bounded"
        );
        d.mark_dirty("acme/app".into());
        d.mark_dirty("*".into());
        assert_eq!(d.take_due(t0), vec!["*".to_owned(), "acme/app".to_owned()]);
    }
}
