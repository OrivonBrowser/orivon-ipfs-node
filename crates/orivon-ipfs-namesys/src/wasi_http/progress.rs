// A mark a request touches whenever it moves, and that anyone holding a clone can ask how long
// it has been still.
//
// A time limit that counts from the request to the whole answer cannot tell a server that has
// stopped from a line that is slow: a block of a large file takes longer than any fixed limit on
// a slow enough line while bytes arrive the whole time. The request touches its mark when its
// response head arrives and each time a piece of its body does, so a limit can count the
// silence instead (`ProgressMark::silence`).

#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

// The clock `tokio::time::sleep` runs on, so the end of a silence and the wait for it agree.
use tokio::time::Instant;

#[derive(Debug)]
struct Inner {
    created: Instant,
    /// Nanoseconds from `created` to the last movement; the creation counts as one.
    last_moved_ns: AtomicU64,
    /// How many times the mark was touched: what a test counts to know how often a request moved.
    #[cfg(test)]
    touches: AtomicUsize,
}

/// When a request last moved: it was made, or touched by a response head or a piece of a body.
/// Cheap to clone; every clone sees the same time.
#[derive(Clone, Debug)]
pub struct ProgressMark(Arc<Inner>);

impl Default for ProgressMark {
    fn default() -> Self {
        Self::new()
    }
}

impl ProgressMark {
    /// A mark whose silence counts from now.
    pub fn new() -> Self {
        Self(Arc::new(Inner {
            created: Instant::now(),
            last_moved_ns: AtomicU64::new(0),
            #[cfg(test)]
            touches: AtomicUsize::new(0),
        }))
    }

    /// Whether `other` is a clone of this one.
    pub fn is_same_as(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// The request moved: silence counts from now.
    pub fn touch(&self) {
        #[cfg(test)]
        self.0.touches.fetch_add(1, Ordering::SeqCst);
        let elapsed = self.0.created.elapsed().as_nanos();
        self.0.last_moved_ns.fetch_max(
            u64::try_from(elapsed).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    /// How many times the request touched the mark.
    #[cfg(test)]
    pub(super) fn touches(&self) -> usize {
        self.0.touches.load(Ordering::SeqCst)
    }

    /// When it last moved, counted from its creation.
    pub(crate) fn last_moved(&self) -> Duration {
        Duration::from_nanos(self.0.last_moved_ns.load(Ordering::Relaxed))
    }

    /// How long ago the request last moved.
    pub fn still_for(&self) -> Duration {
        self.0.created.elapsed().saturating_sub(self.last_moved())
    }

    /// Completes when the request has not moved for `limit`, never while it does. A mark that
    /// never moves completes `limit` after it was made.
    pub async fn silence(&self, limit: Duration) {
        loop {
            let still = self.still_for();
            if still >= limit {
                return;
            }
            tokio::time::sleep(limit - still).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn silence_counts_from_the_last_touch() {
        let mark = ProgressMark::new();
        let clone = mark.clone();
        let waiter = tokio::spawn(async move { clone.silence(Duration::from_secs(10)).await });
        tokio::time::sleep(Duration::from_secs(8)).await;
        mark.touch();
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert!(
            !waiter.is_finished(),
            "a touch at 8 s moves the end to 18 s"
        );
        tokio::time::sleep(Duration::from_secs(3)).await;
        waiter.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_mark_that_never_moves_is_silent_from_its_creation() {
        let mark = ProgressMark::new();
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(mark.still_for(), Duration::from_secs(3));
        mark.silence(Duration::from_secs(5)).await;
        assert_eq!(mark.still_for(), Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn a_zero_limit_is_silent_at_once() {
        ProgressMark::new().silence(Duration::ZERO).await;
    }
}
