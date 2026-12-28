//! How far the put of a record has got. A put stores a record on the twenty peers closest to its
//! key, and the last of them can take most of a minute to answer, so a caller watches how many
//! peers hold the record as the put goes on and decides when that is enough.

use tokio::sync::watch;

/// How a put stands: how many peers confirmed they hold the record, and whether the put is over
/// (every peer answered or failed, or the query ran out of time).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PutSnapshot {
    pub peers: usize,
    pub done: bool,
}

/// What a caller holds while a put runs. Its last value has `done` set.
pub type PutWatch = watch::Receiver<PutSnapshot>;

/// Waits until `watch` shows at least `peers` peers, or the put is over, and returns how it stands.
/// A put whose node went away ends as it stood, `done`.
pub async fn wait_for_peers(watch: &mut PutWatch, peers: usize) -> PutSnapshot {
    loop {
        let now = *watch.borrow_and_update();
        if now.done || now.peers >= peers {
            return now;
        }
        if watch.changed().await.is_err() {
            return PutSnapshot {
                done: true,
                ..*watch.borrow()
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn waits_for_the_peers_asked_and_returns_at_once_when_they_are_there() {
        let (tx, mut rx) = watch::channel(PutSnapshot::default());
        let waiting = tokio::spawn(async move { wait_for_peers(&mut rx, 3).await });
        tx.send(PutSnapshot { peers: 1, done: false }).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!waiting.is_finished());
        tx.send(PutSnapshot { peers: 3, done: false }).unwrap();
        assert_eq!(
            waiting.await.unwrap(),
            PutSnapshot { peers: 3, done: false }
        );
        let (_tx, mut ready) = watch::channel(PutSnapshot { peers: 5, done: false });
        assert_eq!(wait_for_peers(&mut ready, 3).await.peers, 5);
    }

    #[tokio::test]
    async fn returns_when_the_put_ends_before_enough_peers_took_it() {
        let (tx, mut rx) = watch::channel(PutSnapshot { peers: 1, done: false });
        let waiting = tokio::spawn(async move { wait_for_peers(&mut rx, 5).await });
        tx.send(PutSnapshot { peers: 2, done: true }).unwrap();
        assert_eq!(waiting.await.unwrap(), PutSnapshot { peers: 2, done: true });
    }

    #[tokio::test]
    async fn a_node_that_went_away_ends_the_wait() {
        let (tx, mut rx) = watch::channel(PutSnapshot { peers: 1, done: false });
        drop(tx);
        let ended = wait_for_peers(&mut rx, 5).await;
        assert!(ended.done);
        assert_eq!(ended.peers, 1);
    }
}
