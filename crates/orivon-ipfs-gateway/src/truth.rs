//! A lookup of a name is never behind what this node knows. The walk of the network can end with
//! none (the peers it reached do not hold the record yet) or with an older record than the one this
//! node put or read a moment ago, so the answer is the highest valid record of three: what the
//! walk found, the record this node keeps and puts again, and the highest it has seen. None is
//! answered only when none of the three has a valid record, and the answer says which one it is.
//!
//! The sequence check of a put does not read through here: it asks what the network holds, and a
//! record this node keeps says nothing of that.

use async_trait::async_trait;
use orivon_ipfs_namesys::{IpnsRecord, IpnsResolver, NamesysError, RecordSource, Result};
use std::sync::Arc;

use crate::seen::Seen;

/// An `IpnsResolver` that answers the highest of what `network` finds and what `seen` knows.
pub struct TruthIpns {
    network: Arc<dyn IpnsResolver>,
    seen: Arc<Seen>,
}

impl TruthIpns {
    pub fn new(network: Arc<dyn IpnsResolver>, seen: Arc<Seen>) -> Self {
        Self { network, seen }
    }
}

#[async_trait]
impl IpnsResolver for TruthIpns {
    async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
        self.resolve_ipns_sourced(name).await.map(|(record, _)| record)
    }

    async fn resolve_ipns_sourced(&self, name: &str) -> Result<(IpnsRecord, RecordSource)> {
        // What the node knows is taken before the walk: the walk leaves what it finds in the same
        // memory, and a record it just found is the network's, not a seen one.
        let held = self.seen.known(name);
        let walk = self.network.resolve_ipns(name).await;
        let (found, failure) = match walk {
            Ok(record) => (Some((record, RecordSource::Network)), None),
            Err(err) => (None, Some(err)),
        };
        let answer = match (found, held) {
            (Some((net, _)), Some((held, source))) if held.sequence > net.sequence => {
                Some((held, source))
            }
            (None, Some(held)) => Some(held),
            (found, _) => found,
        };
        let Some((record, source)) = answer else {
            return Err(failure.unwrap_or_else(|| NamesysError::NotFound(name.to_string())));
        };
        if source != RecordSource::Network {
            tracing::info!(
                phase = "ipns_answer_held",
                name,
                source = source.as_str(),
                sequence = record.sequence,
                walk = failure.map_or_else(|| "found a lower record".to_string(), |err| err.to_string()),
                "a lookup answers the record this node knows, which the walk did not beat"
            );
        }
        Ok((record, source))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::seen::SeenIpns;
    use libp2p_identity::Keypair;
    use orivon_ipfs_namesys::{create_ipns_record, ipns_name_of, verify_ipns_record, NewIpnsRecord};
    use std::sync::Mutex;
    use std::time::Duration;
    use time::OffsetDateTime;

    const SITE: &str = "/ipfs/bafkqaddwgevxmmraojswg33smq";

    /// A name, its key, and records of it.
    struct Name {
        keypair: Keypair,
        text: String,
    }

    impl Name {
        fn new() -> Self {
            let keypair = Keypair::generate_ed25519();
            let text = ipns_name_of(&keypair.public());
            Self { keypair, text }
        }

        /// The bytes of a record of this name that ends `lasts` from now (negative: it has ended).
        fn bytes(&self, sequence: u64, lasts: time::Duration) -> Vec<u8> {
            create_ipns_record(
                &self.keypair,
                &NewIpnsRecord {
                    value: SITE.to_string(),
                    sequence,
                    valid_until: OffsetDateTime::now_utc() + lasts,
                    ttl: Duration::from_secs(300),
                },
            )
            .unwrap()
        }

        /// A record of this name as a read verifies it.
        fn record(&self, sequence: u64) -> IpnsRecord {
            verify_ipns_record(&self.text, &self.bytes(sequence, time::Duration::hours(24))).unwrap()
        }

        /// A record that has ended, as the memory of a node can still hold one.
        fn ended(&self, sequence: u64) -> IpnsRecord {
            let bytes = self.bytes(sequence, time::Duration::hours(-1));
            IpnsRecord { value: SITE.into(), sequence, validity: None, ttl: 0, raw: bytes }
        }
    }

    /// What the walk of the network ends with, as the test says.
    #[derive(Clone)]
    enum Walk {
        Found(IpnsRecord),
        None,
        Unfinished,
    }

    struct Network {
        walk: Mutex<Walk>,
    }

    #[async_trait]
    impl IpnsResolver for Network {
        async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
            match self.walk.lock().unwrap().clone() {
                Walk::Found(record) => Ok(record),
                Walk::None => Err(NamesysError::NotFound(name.into())),
                Walk::Unfinished => Err(NamesysError::LookupIncomplete("timed out".into())),
            }
        }
    }

    /// The resolver a node answers lookups with: a walk that leaves what it read, under the truth.
    fn rig(walk: Walk) -> (Arc<Network>, Arc<Seen>, TruthIpns) {
        let network = Arc::new(Network { walk: Mutex::new(walk) });
        let seen = Arc::new(Seen::default());
        let reading = Arc::new(SeenIpns::new(network.clone(), seen.clone()));
        (network, seen.clone(), TruthIpns::new(reading, seen))
    }

    async fn answer(truth: &TruthIpns, name: &Name) -> Option<(u64, RecordSource)> {
        truth
            .resolve_ipns_sourced(&name.text)
            .await
            .ok()
            .map(|(record, source)| (record.sequence, source))
    }

    #[tokio::test]
    async fn a_walk_that_finds_none_does_not_hide_the_record_the_node_keeps() {
        let name = Name::new();
        let (_, seen, truth) = rig(Walk::None);
        assert_eq!(answer(&truth, &name).await, None, "nothing known: none");
        seen.keep(&name.text, &name.record(3));
        assert_eq!(answer(&truth, &name).await, Some((3, RecordSource::Kept)));
    }

    #[tokio::test]
    async fn a_walk_that_finds_none_does_not_hide_the_record_the_node_read_a_moment_ago() {
        let name = Name::new();
        let (network, _, truth) = rig(Walk::Found(name.record(2)));
        assert_eq!(answer(&truth, &name).await, Some((2, RecordSource::Network)));
        *network.walk.lock().unwrap() = Walk::None;
        assert_eq!(
            answer(&truth, &name).await,
            Some((2, RecordSource::Seen)),
            "the record 2 the node answered a moment ago is still the highest it knows"
        );
    }

    #[tokio::test]
    async fn a_walk_whose_first_answer_is_older_than_a_record_the_node_has_seen_is_not_answered() {
        let name = Name::new();
        let (network, _, truth) = rig(Walk::Found(name.record(2)));
        answer(&truth, &name).await;
        *network.walk.lock().unwrap() = Walk::Found(name.record(1));
        assert_eq!(answer(&truth, &name).await, Some((2, RecordSource::Seen)));
    }

    #[tokio::test]
    async fn a_walk_ahead_of_what_the_node_knows_wins_and_an_equal_one_says_network() {
        let name = Name::new();
        let (network, seen, truth) = rig(Walk::Found(name.record(3)));
        seen.keep(&name.text, &name.record(2));
        assert_eq!(answer(&truth, &name).await, Some((3, RecordSource::Network)));
        *network.walk.lock().unwrap() = Walk::Found(name.record(3));
        seen.keep(&name.text, &name.record(3));
        assert_eq!(
            answer(&truth, &name).await,
            Some((3, RecordSource::Network)),
            "the network holding the record the node keeps is the better thing to say"
        );
    }

    #[tokio::test]
    async fn a_walk_that_did_not_finish_answers_what_the_node_knows_and_otherwise_still_fails() {
        let name = Name::new();
        let (_, seen, truth) = rig(Walk::Unfinished);
        let failed = truth.resolve_ipns_sourced(&name.text).await;
        assert!(matches!(failed, Err(NamesysError::LookupIncomplete(_))), "{failed:?}");
        seen.note_record(&name.text, &name.record(5));
        assert_eq!(answer(&truth, &name).await, Some((5, RecordSource::Seen)));
    }

    #[tokio::test]
    async fn a_record_that_has_ended_is_not_answered_and_is_let_go() {
        let name = Name::new();
        let (_, seen, truth) = rig(Walk::None);
        seen.note_record(&name.text, &name.ended(4));
        seen.keep(&name.text, &name.ended(6));
        let none = truth.resolve_ipns_sourced(&name.text).await;
        assert!(matches!(none, Err(NamesysError::NotFound(_))), "{none:?}");
        assert!(seen.known(&name.text).is_none());
    }

    #[tokio::test]
    async fn a_name_the_node_stopped_keeping_is_answered_as_seen() {
        let name = Name::new();
        let (_, seen, truth) = rig(Walk::None);
        seen.keep(&name.text, &name.record(3));
        seen.unkeep(&name.text);
        assert_eq!(answer(&truth, &name).await, Some((3, RecordSource::Seen)));
    }

    #[tokio::test]
    async fn the_record_the_node_keeps_is_replaced_only_by_a_higher_one() {
        let name = Name::new();
        let (_, seen, _) = rig(Walk::None);
        seen.keep(&name.text, &name.record(5));
        seen.note_record(&name.text, &name.record(4));
        assert_eq!(seen.known(&name.text).map(|(r, s)| (r.sequence, s)), Some((5, RecordSource::Kept)));
        seen.note_record(&name.text, &name.record(6));
        assert_eq!(
            seen.known(&name.text).map(|(r, s)| (r.sequence, s)),
            Some((6, RecordSource::Seen)),
            "a higher record read elsewhere is the one the node answers, and it does not keep it"
        );
    }

    #[tokio::test]
    async fn what_the_node_keeps_outlasts_a_flood_of_names_it_only_read() {
        let kept = Name::new();
        let (_, seen, truth) = rig(Walk::None);
        seen.keep(&kept.text, &kept.record(1));
        for _ in 0..600 {
            let other = Name::new();
            seen.note_record(&other.text, &other.record(1));
        }
        assert_eq!(answer(&truth, &kept).await, Some((1, RecordSource::Kept)));
    }
}
