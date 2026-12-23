//! Which servers and peers are passed over for now, and for how long.
//!
//! Kept in memory on the monotonic clock: a restart forgets it, and a wall
//! clock set forward or back moves nothing in it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// How long a server that sent wrong or oversized bytes is never asked.
pub(crate) const WRONG_BYTES_SET_ASIDE: Duration = Duration::from_secs(10 * 60);

/// Set-asides for failures in a row that may pass (a reset, a timeout, a 5xx).
/// The first is short because one dropped connection says little, the last
/// keeps a server that is really gone to one ask a minute.
const PASSING_STEPS: [Duration; 5] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(15),
    Duration::from_secs(60),
];

/// The longest a server's `Retry-After` is taken at its word.
pub(crate) const MAX_RETRY_AFTER: Duration = PASSING_STEPS[PASSING_STEPS.len() - 1];

/// A run of failures is over once its last set-aside ended this long ago.
const FORGET_AFTER: Duration = Duration::from_secs(5 * 60);

/// A peer that answered within this is taken to be up: its silence about one
/// block says less than silence from one never heard.
const ANSWERED_LATELY: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
struct Entry {
    refused_until: Option<Instant>,
    resting_until: Instant,
    /// Before this, the server itself asked not to be asked again.
    not_before: Instant,
    failures: usize,
    answered_at: Option<Instant>,
}

impl Entry {
    fn new(now: Instant) -> Self {
        Self {
            refused_until: None,
            resting_until: now,
            not_before: now,
            failures: 0,
            answered_at: None,
        }
    }

    fn refused(&self, now: Instant) -> bool {
        self.refused_until.is_some_and(|until| now < until)
    }

    fn forgotten(&self, now: Instant) -> bool {
        !self.refused(now) && now.saturating_duration_since(self.resting_until) >= FORGET_AFTER
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Standing {
    Open,
    /// Passed over while there is somebody else to ask.
    Resting {
        until: Instant,
        not_before: Instant,
    },
    /// Never asked: it sent bytes that were not the block.
    Refused,
}

/// Shared by every clone of one retriever. Keys are an HTTP server's base URL
/// or a peer id.
#[derive(Clone, Default)]
pub(crate) struct SetAside {
    entries: Arc<Mutex<HashMap<String, Entry>>>,
}

impl SetAside {
    fn entries(&self) -> MutexGuard<'_, HashMap<String, Entry>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn update(&self, key: &str, apply: impl FnOnce(&mut Entry, Instant)) {
        let now = Instant::now();
        let mut entries = self.entries();
        entries.retain(|_, entry| !entry.forgotten(now));
        apply(
            entries
                .entry(key.to_string())
                .or_insert_with(|| Entry::new(now)),
            now,
        );
    }

    pub(crate) fn standing(&self, key: &str) -> Standing {
        let now = Instant::now();
        match self.entries().get(key) {
            Some(entry) if entry.refused(now) => Standing::Refused,
            Some(entry) if now < entry.resting_until => Standing::Resting {
                until: entry.resting_until,
                not_before: entry.not_before,
            },
            _ => Standing::Open,
        }
    }

    pub(crate) fn refuse(&self, key: &str) {
        self.update(key, |entry, now| {
            entry.refused_until = Some(now + WRONG_BYTES_SET_ASIDE);
        });
    }

    /// A failure that may pass, of an ask that began at `asked_at`. Asks that
    /// were already on their way when the server was set aside belong to the
    /// same failure and add no step. Returns the earliest time worth asking
    /// again.
    pub(crate) fn failed(
        &self,
        key: &str,
        asked_at: Instant,
        retry_after: Option<Duration>,
    ) -> Instant {
        let mut earliest = Instant::now();
        self.update(key, |entry, now| {
            if let Some(after) = retry_after {
                let until = now + after.min(MAX_RETRY_AFTER);
                entry.not_before = until;
                entry.resting_until = until;
            } else if entry.failures == 0 || asked_at >= entry.resting_until {
                let step = PASSING_STEPS[entry.failures.min(PASSING_STEPS.len() - 1)];
                entry.failures += 1;
                entry.resting_until = entry.resting_until.max(now + step);
            }
            earliest = entry.not_before.max(now);
        });
        earliest
    }

    /// Set aside for a fixed time, with no steps: a slow or silent peer.
    pub(crate) fn rest(&self, key: &str, duration: Duration) {
        self.update(key, |entry, now| {
            entry.resting_until = entry.resting_until.max(now + duration);
        });
    }

    /// A peer gave a good answer, "I do not have it" among them: its run of
    /// failures is over. A rest already running is left to end by itself.
    pub(crate) fn answered(&self, key: &str) {
        self.update(key, |entry, now| {
            entry.failures = 0;
            entry.answered_at = Some(now);
            entry.resting_until = entry.resting_until.max(now);
        });
    }

    /// A peer asked at `asked_at` said nothing. One that answered lately is
    /// passed over in the short steps of [`Self::failed`], another for `otherwise`.
    /// Returns how long it is passed over from now.
    pub(crate) fn silent(&self, key: &str, asked_at: Instant, otherwise: Duration) -> Duration {
        let up = self
            .entries()
            .get(key)
            .and_then(|entry| entry.answered_at)
            .is_some_and(|at| at.elapsed() < ANSWERED_LATELY);
        if up {
            self.failed(key, asked_at, None);
        } else {
            self.rest(key, otherwise);
        }
        match self.standing(key) {
            Standing::Resting { until, .. } => until.saturating_duration_since(Instant::now()),
            _ => Duration::ZERO,
        }
    }

    pub(crate) fn succeeded(&self, key: &str) {
        let now = Instant::now();
        let mut entries = self.entries();
        if entries.get(key).is_some_and(|entry| !entry.refused(now)) {
            entries.remove(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resting_for(set_aside: &SetAside, key: &str) -> u64 {
        match set_aside.standing(key) {
            Standing::Resting { until, .. } => until
                .saturating_duration_since(Instant::now())
                .as_secs_f64()
                .round() as u64,
            _ => 0,
        }
    }

    fn end_rest(set_aside: &SetAside, key: &str) {
        set_aside.update(key, |entry, now| entry.resting_until = now);
    }

    #[test]
    fn failures_in_a_row_rest_a_server_longer_up_to_a_minute() {
        let set_aside = SetAside::default();
        for expected in [1, 2, 5, 15, 60, 60] {
            set_aside.failed("server", Instant::now(), None);
            assert_eq!(resting_for(&set_aside, "server"), expected);
            end_rest(&set_aside, "server");
        }
        set_aside.succeeded("server");
        set_aside.failed("server", Instant::now(), None);
        assert_eq!(resting_for(&set_aside, "server"), 1);
    }

    #[test]
    fn asks_that_fail_together_count_once() {
        let set_aside = SetAside::default();
        let asked_at = Instant::now();
        for _ in 0..20 {
            set_aside.failed("server", asked_at, None);
        }
        assert_eq!(resting_for(&set_aside, "server"), 1);
    }

    #[test]
    fn retry_after_is_kept_within_the_longest_step() {
        let set_aside = SetAside::default();
        set_aside.failed("server", Instant::now(), Some(Duration::from_secs(7)));
        assert_eq!(resting_for(&set_aside, "server"), 7);
        set_aside.failed("server", Instant::now(), Some(Duration::from_secs(86_400)));
        assert_eq!(resting_for(&set_aside, "server"), 60);
    }

    #[test]
    fn a_silent_peer_that_answered_lately_rests_far_shorter() {
        let set_aside = SetAside::default();
        let ttl = Duration::from_secs(30);
        set_aside.silent("unheard", Instant::now(), ttl);
        assert_eq!(resting_for(&set_aside, "unheard"), 30);

        set_aside.answered("heard");
        assert_eq!(set_aside.standing("heard"), Standing::Open);
        for expected in [1, 2, 5] {
            set_aside.silent("heard", Instant::now(), ttl);
            assert_eq!(resting_for(&set_aside, "heard"), expected);
            end_rest(&set_aside, "heard");
        }
        // Whatever ran its failures up, a new answer ends the run.
        set_aside.answered("heard");
        end_rest(&set_aside, "heard");
        set_aside.silent("heard", Instant::now(), ttl);
        assert_eq!(resting_for(&set_aside, "heard"), 1);
    }

    #[test]
    fn a_success_does_not_lift_a_refusal() {
        let set_aside = SetAside::default();
        set_aside.refuse("server");
        set_aside.succeeded("server");
        set_aside.answered("server");
        assert_eq!(set_aside.standing("server"), Standing::Refused);
    }
}
