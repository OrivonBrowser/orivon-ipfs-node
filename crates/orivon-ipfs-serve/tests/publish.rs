//! What publishing needs of the swarm, against in-process peers: a record stored on a DHT server,
//! a node that has no listener and is reached through a relay, and a node that keeps its name.
#![cfg(not(target_os = "wasi"))]

mod support;

use futures::StreamExt;
use libp2p::identity::Keypair;
use libp2p::kad::store::{MemoryStore, RecordStore};
use libp2p::kad::{self, RecordKey};
use libp2p::swarm::{NetworkBehaviour, SwarmEvent};
use libp2p::{identify, Multiaddr, PeerId};
use orivon_ipfs_core::{cid_from_data, CODEC_RAW};
use orivon_ipfs_serve::{KeptBlocks, NodeStatus, P2pConfig, ProvideError, ServeNode};
use std::time::Duration;
use support::{eventually, free_port, start_relay, tcp_swarm, with_peer};
use tokio::sync::{mpsc, oneshot};

const LIMIT: Duration = Duration::from_secs(40);

#[derive(NetworkBehaviour)]
#[behaviour(prelude = "libp2p::swarm::derive_prelude")]
struct ServerBehaviour {
    identify: identify::Behaviour,
    kad: kad::Behaviour<MemoryStore>,
}

/// A DHT server on the loopback interface that keeps the records it is sent.
struct Server {
    peer: PeerId,
    addr: Multiaddr,
    asks: mpsc::Sender<(Vec<u8>, oneshot::Sender<Option<Vec<u8>>>)>,
}

impl Server {
    async fn start() -> Self {
        let mut swarm = tcp_swarm(|key| {
            let peer = key.public().to_peer_id();
            let mut config = kad::Config::new(kad::PROTOCOL_NAME);
            config.set_query_timeout(Duration::from_secs(20));
            let mut kad = kad::Behaviour::with_config(peer, MemoryStore::new(peer), config);
            kad.set_mode(Some(kad::Mode::Server));
            ServerBehaviour {
                identify: identify::Behaviour::new(identify::Config::new(
                    "test/1.0.0".to_string(),
                    key.public(),
                )),
                kad,
            }
        });
        let peer = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let (asks, mut requests) = mpsc::channel::<(Vec<u8>, oneshot::Sender<Option<Vec<u8>>>)>(8);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = swarm.select_next_some() => {}
                    Some((key, reply)) = requests.recv() => {
                        let found = swarm
                            .behaviour_mut()
                            .kad
                            .store_mut()
                            .get(&RecordKey::new(&key))
                            .map(|record| record.value.clone());
                        let _ = reply.send(found);
                    }
                }
            }
        });
        Self { peer, addr, asks }
    }

    fn bootstrap(&self) -> String {
        with_peer(&self.addr, self.peer)
    }

    async fn record(&self, key: &[u8]) -> Option<Vec<u8>> {
        let (reply, answer) = oneshot::channel();
        self.asks.send((key.to_vec(), reply)).await.unwrap();
        answer.await.unwrap()
    }
}

#[tokio::test]
async fn a_record_is_stored_on_the_dht_server_closest_to_its_key() {
    let server = Server::start().await;
    let config = P2pConfig::new(free_port()).with_dht(vec![server.bootstrap()]);
    let node = ServeNode::start_with_p2p(KeptBlocks::default(), true, Some(config))
        .await
        .unwrap();
    let key = b"/ipns/a key".to_vec();

    let stored = eventually("the record to be stored", LIMIT, || {
        let (node, key) = (node.clone(), key.clone());
        async move { node.put_record(key, b"a record".to_vec()).await.ok().filter(|n| *n > 0) }
    })
    .await;
    assert_eq!(stored, 1, "one server answered");
    assert_eq!(server.record(&key).await.as_deref(), Some(&b"a record"[..]));
}

#[tokio::test]
async fn a_node_that_only_dials_stores_a_record_on_the_dht_server_and_listens_nowhere() {
    let server = Server::start().await;
    let config = P2pConfig::dialing(vec![server.bootstrap()]);
    let node = ServeNode::start_with_p2p(KeptBlocks::default(), true, Some(config))
        .await
        .unwrap();
    let key = b"/ipns/a dialled key".to_vec();

    let stored = eventually("the record to be stored", LIMIT, || {
        let (node, key) = (node.clone(), key.clone());
        async move { node.put_record(key, b"a record".to_vec()).await.ok().filter(|n| *n > 0) }
    })
    .await;
    assert_eq!(stored, 1, "one server answered");
    assert_eq!(server.record(&key).await.as_deref(), Some(&b"a record"[..]));
    let status = node.status().await.unwrap();
    assert!(status.listen.is_empty(), "it listens nowhere: {:?}", status.listen);
    assert!(status.relays.is_empty(), "it holds no reservation: {:?}", status.relays);
}

#[tokio::test]
async fn a_node_with_no_listener_still_needs_a_relay_unless_it_only_dials() {
    let refused = ServeNode::start_with_p2p(
        KeptBlocks::default(),
        true,
        Some(P2pConfig::new(0).with_dht(Vec::new())),
    )
    .await;
    assert!(refused.is_err(), "no listener and no relay is not a way to be reached");
    let dialing = ServeNode::start_with_p2p(
        KeptBlocks::default(),
        true,
        Some(P2pConfig::dialing(Vec::new())),
    )
    .await;
    assert!(dialing.is_ok(), "a node that only dials needs none");
}

#[tokio::test]
async fn a_node_with_no_peer_to_ask_stores_a_record_nowhere_and_says_so() {
    let config = P2pConfig::new(free_port()).with_dht(Vec::new());
    let node = ServeNode::start_with_p2p(KeptBlocks::default(), true, Some(config))
        .await
        .unwrap();
    assert_eq!(node.put_record(b"/ipns/x".to_vec(), b"v".to_vec()).await, Ok(0));
}

#[tokio::test]
async fn a_node_without_a_dht_cannot_store_a_record() {
    let node = ServeNode::start_with_p2p(
        KeptBlocks::default(),
        true,
        Some(P2pConfig::new(free_port())),
    )
    .await
    .unwrap();
    assert_eq!(
        node.put_record(b"/ipns/x".to_vec(), b"v".to_vec()).await,
        Err(ProvideError::NoDht)
    );
}

#[tokio::test]
async fn a_node_that_listens_for_nothing_is_reached_through_a_relay_and_announces_there() {
    let server = Server::start().await;
    let relay = start_relay().await;
    let kept = KeptBlocks::default();
    let cid = cid_from_data(CODEC_RAW, b"found through a relay");
    kept.insert_all(vec![(cid, b"found through a relay".to_vec())])
        .unwrap();
    let config = P2pConfig::new(0)
        .with_dht(vec![server.bootstrap()])
        .with_relays(vec![relay.bootstrap()]);
    let node = ServeNode::start_with_p2p(kept, true, Some(config))
        .await
        .unwrap();
    node.provide(cid).await.unwrap();

    let status: NodeStatus = eventually("an announcement through the relay", LIMIT, || {
        let node = node.clone();
        async move {
            let status = node.status().await.unwrap();
            status
                .providing
                .first()
                .is_some_and(|entry| entry.announced.is_some())
                .then_some(status)
        }
    })
    .await;
    assert!(status.listen.is_empty(), "no listener: {:?}", status.listen);
    assert!(status.external.is_empty());
    assert_eq!(status.relays.len(), 1);
    assert_eq!(relay.reservations(), 1);
}

#[tokio::test]
async fn a_node_that_listens_for_nothing_and_has_no_relay_does_not_start() {
    let server = Server::start().await;
    let config = P2pConfig::new(0).with_dht(vec![server.bootstrap()]);
    let started = ServeNode::start_with_p2p(KeptBlocks::default(), true, Some(config)).await;
    assert!(started.is_err());
}

#[tokio::test]
async fn a_node_started_with_a_key_has_that_keys_name() {
    let key = Keypair::generate_ed25519();
    let name = key.public().to_peer_id();
    let started = |key: Keypair| async move {
        ServeNode::start_with_identity(
            KeptBlocks::default(),
            true,
            Some(P2pConfig::new(free_port())),
            key,
        )
        .await
        .unwrap()
    };
    let bytes = key.to_protobuf_encoding().unwrap();
    assert_eq!(started(key).await.peer_id(), name);
    let again = Keypair::from_protobuf_encoding(&bytes).unwrap();
    assert_eq!(started(again).await.peer_id(), name);
}
