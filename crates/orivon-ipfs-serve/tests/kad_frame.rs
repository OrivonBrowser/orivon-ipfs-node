//! A DHT peer that answers with more than 16 KiB (go-libp2p reads up to 4 MiB, and a closer-peers
//! list of twenty peers with many addresses each is that long) is read by the node, not refused.
#![cfg(not(target_os = "wasi"))]

mod support;

use futures::StreamExt;
use libp2p::connection_limits::{self, ConnectionLimits};
use libp2p::kad::store::{MemoryStore, RecordStore};
use libp2p::kad::{self, RecordKey};
use libp2p::swarm::{NetworkBehaviour, SwarmEvent};
use libp2p::{identify, Multiaddr, PeerId};
use orivon_ipfs_core::DHT_MAX_MESSAGE_BYTES;
use orivon_ipfs_serve::{KeptBlocks, P2pConfig, ServeNode};
use std::time::Duration;
use support::{eventually, tcp_swarm, with_peer};
use tokio::sync::{mpsc, oneshot};

const LIMIT: Duration = Duration::from_secs(40);
/// Peers the server lists as close to any key, and the addresses it holds for each: the twenty it
/// answers with come to about 29 KB on the wire.
const CROWD: usize = 30;
const ADDRESSES_EACH: usize = 30;

#[derive(NetworkBehaviour)]
#[behaviour(prelude = "libp2p::swarm::derive_prelude")]
struct ServerBehaviour {
    identify: identify::Behaviour,
    kad: kad::Behaviour<MemoryStore>,
    /// The server dials nobody: the peers it lists are made up, and a failed dial would take their
    /// addresses out of its table and shorten the answer the test needs long.
    limits: connection_limits::Behaviour,
}

/// A DHT server that reads and writes packets as large as go-libp2p does, and holds a routing table
/// of peers with many addresses, so every closer-peers answer it gives is over 16 KiB.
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
            config.set_max_packet_size(DHT_MAX_MESSAGE_BYTES);
            let mut kad = kad::Behaviour::with_config(peer, MemoryStore::new(peer), config);
            kad.set_mode(Some(kad::Mode::Server));
            for crowd in 0..CROWD {
                let stranger = PeerId::random();
                for port in 0..ADDRESSES_EACH {
                    let addr = format!("/ip4/127.0.0.1/tcp/{}", 20_000 + crowd * ADDRESSES_EACH + port);
                    kad.add_address(&stranger, addr.parse().unwrap());
                }
            }
            ServerBehaviour {
                identify: identify::Behaviour::new(identify::Config::new(
                    "test/1.0.0".to_string(),
                    key.public(),
                )),
                kad,
                limits: connection_limits::Behaviour::new(
                    ConnectionLimits::default().with_max_pending_outgoing(Some(0)),
                ),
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
async fn a_walk_reads_the_closer_peers_answer_of_a_peer_that_sends_more_than_16_kib() {
    let server = Server::start().await;
    let config = P2pConfig::dialing(vec![server.bootstrap()]);
    let node = ServeNode::start_with_p2p(KeptBlocks::default(), true, Some(config))
        .await
        .unwrap();
    let key = b"/ipns/a key behind a long answer".to_vec();

    let stored = eventually("the record to be stored on the server whose answer is long", LIMIT, || {
        let (node, key) = (node.clone(), key.clone());
        async move { node.put_record(key, b"a record".to_vec()).await.ok().filter(|n| *n > 0) }
    })
    .await;

    assert_eq!(stored, 1, "the server answered the walk and took the record");
    assert_eq!(server.record(&key).await.as_deref(), Some(&b"a record"[..]));
}
