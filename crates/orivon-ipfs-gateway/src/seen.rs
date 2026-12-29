//! What the node last read of a name from the network. The sequence check of a put is a lookup of
//! the name, which takes the network several seconds, and the page that asks for the put has
//! usually read the same name a moment before through `GET /ipns/<name>`: the check reuses that
//! read instead of making it again.
//!
//! `Seen` also remembers the highest record of each name that this node has read or put, so that a
//! lookup is never answered with less than the node knows (`truth.rs`): a record the node keeps and
//! puts again, and the highest record a read found, each until the record itself ends.
//!
//! `SeenIpns` answers nothing: `GET /ipns/<name>` always asks the network; it only leaves what it
//! heard. A read that did not finish (a timeout, no peer reached) leaves nothing, so a name is
//! never taken as unpublished or as lower than it is because the network could not be asked.

use async_trait::async_trait;
use orivon_ipfs_namesys::{
    canonical_ipns_name, verify_ipns_record, IpnsRecord, IpnsResolver, NamesysError, RecordSource,
    Result,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// How long what was read of a name is taken as still what the network holds.
pub const SEEN_FOR: Duration = Duration::from_secs(60);

/// Most names remembered at once; the oldest go first.
const MAX_SEEN: usize = 256;

/// Most names whose highest record is remembered; a record the node does not keep goes first, the oldest noted first. A record is at most
/// 10 KiB, so this holds a few MiB.
const MAX_KNOWN: usize = 512;

/// The highest record this node has read or put of a name, and whether the node keeps it.
struct Known {
    record: IpnsRecord,
    kept: bool,
    at: Instant,
}

/// The highest sequence a finished read found for names, or none for a read that found no record.
pub struct Seen {
    ttl: Duration,
    names: Mutex<HashMap<String, (Option<u64>, Instant)>>,
    known: Mutex<HashMap<String, Known>>,
}

impl Default for Seen {
    fn default() -> Self {
        Self::new(SEEN_FOR)
    }
}

fn key_of(name: &str) -> String {
    canonical_ipns_name(name).unwrap_or_else(|_| name.to_string())
}

impl Seen {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            names: Mutex::new(HashMap::new()),
            known: Mutex::new(HashMap::new()),
        }
    }

    /// Remembers that a read of `name` found `sequence` (none: it finished and found no record).
    /// A sequence is never lowered while the one before it is still fresh: a put that was accepted
    /// may reach the peers a read asks later than the read.
    pub fn note(&self, name: &str, sequence: Option<u64>) {
        let now = Instant::now();
        let mut names = self.names.lock().unwrap_or_else(|e| e.into_inner());
        names.retain(|_, (_, at)| now.duration_since(*at) < self.ttl);
        let key = key_of(name);
        let sequence = match (names.get(&key), sequence) {
            (Some((Some(before), _)), Some(found)) => Some(found.max(*before)),
            (Some((Some(before), _)), None) => Some(*before),
            (_, found) => found,
        };
        if names.len() >= MAX_SEEN && !names.contains_key(&key) {
            if let Some(oldest) = names.iter().min_by_key(|(_, (_, at))| *at).map(|(key, _)| key.clone()) {
                names.remove(&oldest);
            }
        }
        names.insert(key, (sequence, now));
    }

    /// What a read of `name` within the last `ttl` found: `Some(Some(sequence))`, `Some(None)` for
    /// a name it found no record of, and `None` when nothing fresh is known.
    pub fn fresh(&self, name: &str) -> Option<Option<u64>> {
        let names = self.names.lock().unwrap_or_else(|e| e.into_inner());
        names
            .get(&key_of(name))
            .filter(|(_, at)| at.elapsed() < self.ttl)
            .map(|(sequence, _)| *sequence)
    }
}

impl Seen {
    /// Remembers a record a read found, or a put this node does not keep: the highest of a name is
    /// the one that stays.
    pub fn note_record(&self, name: &str, record: &IpnsRecord) {
        self.remember(name, record, false);
    }

    /// Remembers a record this node keeps and puts again, until it ends or the node lets it go
    /// (`unkeep`).
    pub fn keep(&self, name: &str, record: &IpnsRecord) {
        self.remember(name, record, true);
    }

    /// The node no longer keeps `name`'s record; it is still the highest this node has seen.
    pub fn unkeep(&self, name: &str) {
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = known.get_mut(&key_of(name)) {
            entry.kept = false;
        }
    }

    fn remember(&self, name: &str, record: &IpnsRecord, kept: bool) {
        // A record with no bytes cannot be checked again or handed to a caller.
        if record.raw.is_empty() {
            return;
        }
        let key = key_of(name);
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        match known.get_mut(&key) {
            Some(before) if before.record.sequence > record.sequence => return,
            Some(before) if before.record.sequence == record.sequence && !kept => {
                before.at = Instant::now();
                return;
            }
            _ => {}
        }
        if known.len() >= MAX_KNOWN && !known.contains_key(&key) {
            if let Some(oldest) = known.iter().min_by_key(|(_, entry)| (entry.kept, entry.at)).map(|(key, _)| key.clone()) {
                known.remove(&oldest);
            }
        }
        known.insert(key, Known { record: record.clone(), kept, at: Instant::now() });
    }

    /// The highest record this node knows of `name` that is still valid, checked again now, and
    /// where it came from: `Kept` while the node keeps it, `Seen` otherwise. A record that has ended
    /// is let go and never answered.
    pub fn known(&self, name: &str) -> Option<(IpnsRecord, RecordSource)> {
        let key = key_of(name);
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        let entry = known.get(&key)?;
        match verify_ipns_record(name, &entry.record.raw) {
            Ok(record) => Some((record, if entry.kept { RecordSource::Kept } else { RecordSource::Seen })),
            Err(_) => {
                known.remove(&key);
                None
            }
        }
    }
}

/// A resolver of IPNS records that leaves what it read in a `Seen`, and reads the network every
/// time it is asked.
pub struct SeenIpns {
    inner: Arc<dyn IpnsResolver>,
    seen: Arc<Seen>,
}

impl SeenIpns {
    pub fn new(inner: Arc<dyn IpnsResolver>, seen: Arc<Seen>) -> Self {
        Self { inner, seen }
    }
}

#[async_trait]
impl IpnsResolver for SeenIpns {
    async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
        let read = self.inner.resolve_ipns(name).await;
        match &read {
            Ok(record) => {
                self.seen.note(name, Some(record.sequence));
                self.seen.note_record(name, record);
            }
            Err(NamesysError::NotFound(_)) => self.seen.note(name, None),
            Err(_) => {}
        }
        read
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Reads {
        answer: Mutex<Result<u64>>,
        asked: AtomicUsize,
    }

    #[async_trait]
    impl IpnsResolver for Reads {
        async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            match &*self.answer.lock().unwrap() {
                Ok(sequence) => Ok(record(name, *sequence)),
                Err(NamesysError::NotFound(_)) => Err(NamesysError::NotFound(name.into())),
                Err(other) => Err(NamesysError::LookupIncomplete(other.to_string())),
            }
        }
    }

    fn record(name: &str, sequence: u64) -> IpnsRecord {
        IpnsRecord {
            value: format!("/ipfs/bafkqaddwgevxmmraojswg33smq/{name}"),
            sequence,
            validity: None,
            ttl: 0,
            raw: Vec::new(),
        }
    }

    const NAME: &str = "k51qzi5uqu5dlvj2baxnqndepeb86cbk3ng7n3i46uzyxzyqj2xjonzllnv0v8";

    fn rig(answer: Result<u64>) -> (Arc<Reads>, Arc<Seen>, SeenIpns) {
        let reads = Arc::new(Reads {
            answer: Mutex::new(answer),
            asked: AtomicUsize::new(0),
        });
        let seen = Arc::new(Seen::new(Duration::from_millis(80)));
        let resolver = SeenIpns::new(reads.clone(), seen.clone());
        (reads, seen, resolver)
    }

    #[tokio::test]
    async fn a_read_leaves_its_sequence_and_every_read_still_asks_the_network() {
        let (reads, seen, resolver) = rig(Ok(7));
        assert_eq!(seen.fresh(NAME), None);
        resolver.resolve_ipns(NAME).await.unwrap();
        resolver.resolve_ipns(NAME).await.unwrap();
        assert_eq!(reads.asked.load(Ordering::SeqCst), 2, "a read is never answered from what was seen");
        assert_eq!(seen.fresh(NAME), Some(Some(7)));
    }

    #[tokio::test]
    async fn a_lookup_that_found_nothing_is_a_name_with_no_record_and_one_that_did_not_finish_leaves_nothing() {
        let (reads, seen, resolver) = rig(Err(NamesysError::NotFound(NAME.into())));
        assert!(resolver.resolve_ipns(NAME).await.is_err());
        assert_eq!(seen.fresh(NAME), Some(None));
        *reads.answer.lock().unwrap() = Err(NamesysError::LookupIncomplete("timed out".into()));
        let other = "k51qzi5uqu5dgutlsm6lvhr9d1h2zibenjq1l3v7qbtb0mfuavgvlaq7m1rpwg";
        assert!(resolver.resolve_ipns(other).await.is_err());
        assert_eq!(seen.fresh(other), None, "a lookup that did not finish says nothing of the name");
    }

    #[tokio::test]
    async fn what_was_seen_ends_after_its_time_and_a_sequence_is_not_lowered_while_fresh() {
        let seen = Seen::new(Duration::from_millis(60));
        seen.note(NAME, Some(9));
        seen.note(NAME, Some(5));
        assert_eq!(seen.fresh(NAME), Some(Some(9)));
        seen.note(NAME, None);
        assert_eq!(seen.fresh(NAME), Some(Some(9)));
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(seen.fresh(NAME), None);
        seen.note(NAME, Some(2));
        assert_eq!(seen.fresh(NAME), Some(Some(2)), "after its time a lower read is the new answer");
    }

    #[tokio::test]
    async fn a_name_is_the_same_name_in_any_form() {
        let seen = Seen::default();
        seen.note(NAME, Some(3));
        let canonical = canonical_ipns_name(NAME).unwrap();
        assert_eq!(seen.fresh(&canonical), Some(Some(3)));
    }
}
