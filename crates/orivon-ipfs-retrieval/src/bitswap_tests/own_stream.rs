//! What a peer answers on streams of its own, which is where peers answer: none of it is lost.

use super::*;
use libp2p::core::{transport::PortUse, Endpoint};
use libp2p::swarm::{
    ConnectionDenied, ConnectionId, FromSwarm, THandlerInEvent, THandlerOutEvent, ToSwarm,
};
use std::task::{Context, Poll};
use tokio::task::JoinHandle;

pub(super) type TestBlock = (Cid, Vec<u8>);

/// `count` blocks of `size` bytes, no two alike.
pub(super) fn blocks(count: u8, size: usize) -> Vec<TestBlock> {
    (0..count)
        .map(|n| {
            let data = vec![n; size];
            let cid = orivon_ipfs_core::cid_from_data(orivon_ipfs_core::CODEC_RAW, &data);
            (cid, data)
        })
        .collect()
}

pub(super) fn message_with(blocks: &[TestBlock]) -> Vec<u8> {
    let blocks: Vec<_> = blocks
        .iter()
        .map(|(cid, data)| (*cid, data.as_slice()))
        .collect();
    block_message(&blocks)
}

/// A peer whose answers the test writes.
pub(super) struct StandIn {
    control: StreamControl,
    pub(super) wants: IncomingStreams,
    pub(super) target: BitswapPeer,
    connection_closed: oneshot::Receiver<()>,
    swarm: JoinHandle<()>,
}

impl StandIn {
    pub(super) async fn start() -> Self {
        let swarm = build_test_stream_swarm();
        let control = swarm.behaviour().new_control();
        Self::listen(swarm, control).await
    }

    async fn listen<B>(mut swarm: libp2p::Swarm<B>, mut control: StreamControl) -> Self
    where
        B: NetworkBehaviour<ToSwarm: Send> + Send,
    {
        let wants = control.accept(bitswap()).unwrap();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let target = BitswapPeer {
            id: *swarm.local_peer_id(),
            addrs: vec![addr],
            skip_want_have: true,
            force_want_block: false,
            force_want_have: false,
        };
        let (left, connection_closed) = oneshot::channel();
        let swarm = tokio::spawn(async move {
            let mut left = Some(left);
            loop {
                if let SwarmEvent::ConnectionClosed { .. } = swarm.select_next_some().await {
                    left.take().map(|left| left.send(()));
                }
            }
        });
        Self {
            control,
            wants,
            target,
            connection_closed,
            swarm,
        }
    }

    /// Who asked, and the stream it asked on.
    pub(super) async fn want(&mut self) -> (PeerId, Libp2pStream) {
        let (asker, mut stream) = self.wants.next().await.unwrap();
        read_length_prefixed(&mut stream, 4096).await.unwrap();
        (asker, stream)
    }

    pub(super) async fn own_stream(&mut self, asker: PeerId) -> Libp2pStream {
        self.control.open_stream(asker, bitswap()).await.unwrap()
    }
}

impl Drop for StandIn {
    fn drop(&mut self) {
        self.swarm.abort();
    }
}

pub(super) fn bitswap() -> StreamProtocol {
    StreamProtocol::new("/ipfs/bitswap/1.2.0")
}

pub(super) async fn write(stream: &mut Libp2pStream, message: &[u8]) {
    let _ = write_length_prefixed(stream, message).await;
    let _ = stream.flush().await;
}

/// The protocol lets a peer send every answer on one stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_answers_every_want_on_one_stream_is_heard_each_time() {
    let blocks = blocks(3, 100);
    let mut peer = StandIn::start().await;
    let target = peer.target.clone();
    let answers = blocks.clone();
    let task = tokio::spawn(async move {
        let mut own = None;
        let mut asked = Vec::new();
        for block in answers {
            let (asker, want) = peer.want().await;
            asked.push(want);
            if own.is_none() {
                own = Some(peer.own_stream(asker).await);
            }
            write(own.as_mut().unwrap(), &message_with(&[block])).await;
        }
        std::future::pending::<()>().await;
    });
    let client = SharedBitswapClient::spawn().await.unwrap();

    for (cid, data) in &blocks {
        let result = client.fetch(*cid, vec![target.clone()]).await.unwrap();
        assert_eq!(&result.unwrap().requested_block, data);
    }
    task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_follows_many_answers_on_one_stream_is_heard() {
    let mut blocks = blocks(12, 100);
    let (wanted, data) = blocks.pop().unwrap();
    let mut peer = StandIn::start().await;
    let target = peer.target.clone();
    let task = tokio::spawn(async move {
        let (asker, _want) = peer.want().await;
        let mut own = peer.own_stream(asker).await;
        for (cid, _) in blocks {
            write(
                &mut own,
                &presence_message(&[cid], BLOCK_PRESENCE_DONT_HAVE),
            )
            .await;
        }
        write(&mut own, &message_with(&[(wanted, vec![11; 100])])).await;
        std::future::pending::<()>().await;
    });
    let client = SharedBitswapClient::spawn().await.unwrap();

    let result = client.fetch(wanted, vec![target]).await.unwrap().unwrap();

    assert_eq!(result.requested_block, data);
    task.abort();
}

/// The protocol's limit for one message is 4 MiB, and a peer may fill it with
/// the blocks of several wants.
#[tokio::test(flavor = "multi_thread")]
async fn blocks_that_share_a_large_message_are_heard() {
    let blocks = blocks(3, 1024 * 1024);
    let mut peer = StandIn::start().await;
    let target = peer.target.clone();
    let answer = message_with(&blocks);
    let task = tokio::spawn(async move {
        let (asker, _want) = peer.want().await;
        let mut own = peer.own_stream(asker).await;
        write(&mut own, &answer).await;
        std::future::pending::<()>().await;
    });
    let client = SharedBitswapClient::spawn().await.unwrap();

    let result = client
        .fetch_many(blocks.iter().map(|(cid, _)| *cid).collect(), vec![target])
        .await
        .unwrap()
        .unwrap();

    assert_eq!(result.requested_blocks, blocks.into_iter().collect());
    task.abort();
}

/// Orivon runs the node on one thread. While that thread is busy, the streams
/// of several peers arrive, and it finds them all at once.
#[test]
fn answers_that_arrive_together_are_all_heard() {
    let blocks = blocks(6, 100);
    let peers = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let node = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (asked, mut all_asked) = mpsc::unbounded_channel();
    let (answer, _) = tokio::sync::broadcast::channel::<()>(1);
    let targets: Vec<_> = blocks
        .iter()
        .cloned()
        .map(|block| {
            let mut peer = peers.block_on(StandIn::start());
            let target = peer.target.clone();
            let (asked, mut answer) = (asked.clone(), answer.subscribe());
            peers.spawn(async move {
                let (asker, _want) = peer.want().await;
                asked.send(()).unwrap();
                answer.recv().await.unwrap();
                let mut own = peer.own_stream(asker).await;
                write(&mut own, &message_with(&[block])).await;
                std::future::pending::<()>().await;
            });
            target
        })
        .collect();

    let answers = node.block_on(async {
        let client = Arc::new(SharedBitswapClient::spawn().await.unwrap());
        let fetches: Vec<_> = blocks
            .iter()
            .zip(targets)
            .map(|((cid, _), target)| {
                let (client, cid) = (client.clone(), *cid);
                tokio::spawn(async move { client.fetch(cid, vec![target]).await })
            })
            .collect();
        for _ in &blocks {
            all_asked.recv().await.unwrap();
        }
        answer.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(500));
        join_all(fetches).await
    });

    for ((_, data), answer) in blocks.iter().zip(answers) {
        assert_eq!(&answer.unwrap().unwrap().unwrap().requested_block, data);
    }
}

/// Keeps what comes after it in a behaviour from hearing of a connection until
/// it is told to go on. The connection works meanwhile, as it does when the
/// thread that would pass the news on gets no processor time.
struct LateNews(std::sync::mpsc::Receiver<()>);

impl NetworkBehaviour for LateNews {
    type ConnectionHandler = libp2p::swarm::dummy::ConnectionHandler;
    type ToSwarm = std::convert::Infallible;

    fn handle_established_inbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: &Multiaddr,
    ) -> std::result::Result<Self::ConnectionHandler, ConnectionDenied> {
        Ok(libp2p::swarm::dummy::ConnectionHandler)
    }

    fn handle_established_outbound_connection(
        &mut self,
        _: ConnectionId,
        _: PeerId,
        _: &Multiaddr,
        _: Endpoint,
        _: PortUse,
    ) -> std::result::Result<Self::ConnectionHandler, ConnectionDenied> {
        Ok(libp2p::swarm::dummy::ConnectionHandler)
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        if let FromSwarm::ConnectionEstablished(_) = event {
            tokio::task::block_in_place(|| {
                self.0.recv_timeout(Duration::from_secs(10)).unwrap();
            });
        }
    }

    fn on_connection_handler_event(
        &mut self,
        _: PeerId,
        _: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        match event {}
    }

    fn poll(&mut self, _: &mut Context<'_>) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        Poll::Pending
    }
}

#[derive(NetworkBehaviour)]
#[behaviour(prelude = "libp2p::swarm::derive_prelude")]
struct BusyPeer {
    late: LateNews,
    stream: libp2p_stream::Behaviour,
}

/// The node answers other peers with the same call: `open_stream`, on a
/// connection that may be as new as the want it answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_opened_before_the_connection_is_reported_arrives() {
    let blocks = blocks(1, 100);
    let (cid, data) = blocks[0].clone();
    let (go_on, late) = std::sync::mpsc::channel();
    let swarm = build_test_swarm(BusyPeer {
        late: LateNews(late),
        stream: libp2p_stream::Behaviour::new(),
    });
    let control = swarm.behaviour().stream.new_control();
    let mut peer = StandIn::listen(swarm, control).await;
    let target = peer.target.clone();
    let task = tokio::spawn(async move {
        let (asker, _want) = peer.want().await;
        let mut opening = Box::pin(peer.own_stream(asker));
        let opened = futures::poll!(opening.as_mut());
        go_on.send(()).unwrap();
        let mut own = match opened {
            Poll::Ready(own) => own,
            Poll::Pending => opening.await,
        };
        write(&mut own, &message_with(&blocks)).await;
        std::future::pending::<()>().await;
    });
    let client = SharedBitswapClient::spawn().await.unwrap();

    let result = client.fetch(cid, vec![target]).await.unwrap().unwrap();

    assert_eq!(result.requested_block, data);
    task.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_keeps_its_stream_open_does_not_stay_connected_for_it() {
    let blocks = blocks(1, 100);
    let (cid, _) = blocks[0].clone();
    let mut peer = StandIn::start().await;
    let target = peer.target.clone();
    let left = tokio::spawn(async move {
        let (asker, _want) = peer.want().await;
        let mut own = peer.own_stream(asker).await;
        write(&mut own, &message_with(&blocks)).await;
        (&mut peer.connection_closed).await.unwrap();
    });
    let client = SharedBitswapClient::spawn().await.unwrap();
    client.fetch(cid, vec![target]).await.unwrap().unwrap();

    timeout(BITSWAP_IDLE_CONNECTION_TIMEOUT * 2, left)
        .await
        .expect("still connected")
        .unwrap();
}

#[tokio::test]
async fn a_block_that_has_come_counts_for_more_than_the_last_refusal() {
    let (cid, data) = blocks(1, 100).pop().unwrap();
    let swarm = build_test_stream_swarm();
    for _ in 0..50 {
        let (incoming, results) = mpsc::unbounded_channel();
        let block = BitswapFetchBatchResult {
            requested_blocks: HashMap::from([(cid, data.clone())]),
            source_peer: None,
            source_transport: None,
            source_addr: None,
            delivery: "incoming",
        };
        assert!(incoming.send(block).is_ok());

        // Nobody is left to ask, which fails as fast as a refusal does.
        let result = fetch_bitswap_batch_with_incoming_streams(
            swarm.behaviour().new_control(),
            Vec::new(),
            vec![cid],
            results,
            DialErrorLog::default(),
            PeerTransportLog::default(),
            SetAside::default(),
        )
        .await;

        assert!(result.is_ok());
    }
}
