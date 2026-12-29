//! Many blocks of one peer at once: a want costs one round trip, is sent once, and is not given up while
//! the peer is sending.

use super::own_stream::{bitswap, blocks, message_with, write, StandIn};
use super::*;
use std::sync::atomic::AtomicBool;

/// Long enough for anything on loopback, short enough for a test that fails.
const SOON: Duration = Duration::from_secs(5);

/// A line to `peer` whose answers stop arriving while `held` is set. What is sent to the peer always arrives.
async fn line_to(peer: &BitswapPeer, held: Arc<AtomicBool>) -> BitswapPeer {
    let to = peer.addrs[0].to_string();
    let to = to.split('/').collect::<Vec<_>>();
    let to = format!("{}:{}", to[2], to[4]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((near, _)) = listener.accept().await {
            let far = tokio::net::TcpStream::connect(&to).await.unwrap();
            let (mut from_near, mut to_near) = near.into_split();
            let (mut from_far, mut to_far) = far.into_split();
            tokio::spawn(async move { tokio::io::copy(&mut from_near, &mut to_far).await });
            let held = held.clone();
            tokio::spawn(async move {
                let mut part = vec![0; 4096];
                while let Ok(read @ 1..) =
                    tokio::io::AsyncReadExt::read(&mut from_far, &mut part).await
                {
                    while held.load(Ordering::Relaxed) {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    let _ = tokio::io::AsyncWriteExt::write_all(&mut to_near, &part[..read]).await;
                }
            });
        }
    });
    BitswapPeer {
        addrs: vec![format!("/ip4/127.0.0.1/tcp/{}", addr.port())
            .parse()
            .unwrap()],
        ..peer.clone()
    }
}

/// A retriever whose lookups name `named`, and which has had a block of `known` before.
async fn retriever_knowing(
    known: &BitswapPeer,
    named: &BitswapPeer,
) -> (HttpRetriever, tokio::task::JoinHandle<()>) {
    let (routing_url, routing) = spawn_routing_naming_bitswap_peer(named.id, &named.addrs[0]).await;
    let retriever = HttpRetriever::new(
        orivon_ipfs_routing::DelegatedRoutingClient::new(&routing_url),
        SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap(),
    );
    retriever
        .record_successful_bitswap_peer(known.id, known.addrs.clone(), Duration::from_millis(50))
        .await;
    (retriever, routing)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_want_does_not_wait_for_the_answer_to_its_streams_protocol() {
    let blocks = blocks(3, 100);
    let mut peer = StandIn::start().await;
    let held = Arc::new(AtomicBool::new(false));
    let target = line_to(&peer.target, held.clone()).await;
    let client = SharedBitswapClient::spawn().await.unwrap();
    let ask = |n: usize| {
        let (client, target, cid) = (client.clone(), target.clone(), blocks[n].0);
        tokio::spawn(async move { client.fetch(cid, vec![target]).await })
    };
    let first = ask(0);
    let (_, mut stream) = tokio::time::timeout(SOON, peer.want()).await.unwrap();
    write(&mut stream, &message_with(&blocks[..1])).await;
    first.await.unwrap().unwrap().unwrap();

    held.store(true, Ordering::Relaxed);
    let _asking = [ask(1), ask(2)];

    for _ in 0..2 {
        let want = tokio::time::timeout(SOON, peer.want()).await;
        assert!(
            want.is_ok(),
            "the want waits for the peer to say its protocol"
        );
    }
}

/// vendor/libp2p-stream's own rule, held here because its tests are not part of this workspace.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_opens_without_waiting_for_the_one_asked_for_before_it() {
    let mut peer = StandIn::start().await;
    let held = Arc::new(AtomicBool::new(false));
    let target = line_to(&peer.target, held.clone()).await;
    let mut swarm = build_test_stream_swarm();
    let control = swarm.behaviour().new_control();
    swarm.dial(target.addrs[0].clone()).unwrap();
    while !matches!(
        swarm.select_next_some().await,
        SwarmEvent::ConnectionEstablished { .. }
    ) {}
    let driving = tokio::spawn(async move {
        loop {
            swarm.select_next_some().await;
        }
    });

    held.store(true, Ordering::Relaxed);
    let _opening = [(); 3].map(|()| {
        let (mut control, id) = (control.clone(), target.id);
        tokio::spawn(async move { control.open_stream(id, bitswap()).await })
    });

    for _ in 0..3 {
        let stream = tokio::time::timeout(SOON, peer.wants.next()).await;
        assert!(stream.is_ok(), "a stream waits for the answer to another");
    }
    driving.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_that_names_the_peer_being_asked_does_not_ask_it_again() {
    let block = blocks(1, 100);
    let cid = block[0].0;
    let mut peer = StandIn::start().await;
    let (retriever, routing) = retriever_knowing(&peer.target, &peer.target).await;
    let asking = tokio::spawn(async move { retriever.fetch_block_with_source(&cid).await });

    let (_, mut stream) = tokio::time::timeout(SOON, peer.want()).await.unwrap();
    // Past the lookup and the wait that follows it.
    let again = tokio::time::timeout(Duration::from_millis(900), peer.want()).await;
    write(&mut stream, &message_with(&block)).await;

    assert!(
        again.is_err(),
        "the same peer was asked twice for one block"
    );
    let (found, source) = tokio::time::timeout(SOON, asking)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(found.data(), block[0].1);
    assert_eq!(source, RetrievalSource::Bitswap);
    routing.abort();
}

/// The block asked for comes last, after others that take longer than a silent peer is waited for.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_is_still_sending_is_neither_given_up_nor_set_aside() {
    let blocks = blocks(9, 100);
    let cid = blocks[8].0;
    let mut peer = StandIn::start().await;
    let (retriever, routing) = retriever_knowing(&peer.target, &peer.target).await;
    let id = peer.target.id.to_string();
    let asking = {
        let retriever = retriever.clone();
        tokio::spawn(async move { retriever.fetch_block_with_source(&cid).await })
    };

    let (asker, _stream) = tokio::time::timeout(SOON, peer.want()).await.unwrap();
    let mut own = peer.own_stream(asker).await;
    for block in &blocks {
        tokio::time::sleep(BITSWAP_SESSION_SHORTCUT_TIMEOUT / 6).await;
        write(&mut own, &message_with(std::slice::from_ref(block))).await;
    }

    let (found, _) = tokio::time::timeout(SOON, asking)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(found.data(), blocks[8].1);
    assert!(
        !retriever.passes_over(&id, false),
        "a peer that sends was set aside"
    );
    let again = tokio::time::timeout(Duration::from_millis(50), peer.want()).await;
    assert!(again.is_err(), "it was asked for the block again");
    routing.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_goes_quiet_leaves_the_block_to_the_one_the_lookup_named() {
    let block = blocks(1, 100);
    let cid = block[0].0;
    let mut silent = StandIn::start().await;
    let mut named = StandIn::start().await;
    let (retriever, routing) = retriever_knowing(&silent.target, &named.target).await;
    let asking = tokio::spawn(async move { retriever.fetch_block_with_source(&cid).await });

    let _unanswered = tokio::time::timeout(SOON, silent.want()).await.unwrap();
    let (_, mut stream) = tokio::time::timeout(BITSWAP_SESSION_SHORTCUT_TIMEOUT, named.want())
        .await
        .expect("the peer the lookup named is asked before the silent one is given up");
    write(&mut stream, &message_with(&block)).await;

    let (found, _) = tokio::time::timeout(SOON, asking)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(found.data(), block[0].1);
    routing.abort();
}

#[tokio::test]
async fn a_wait_for_quiet_ends_in_silence_and_never_later_than_it_may() {
    let messages = MessageRoom::default();
    let (sending, silent) = (PeerId::random(), PeerId::random());
    let room = messages.of(sending);
    let talking = tokio::spawn(async move {
        loop {
            room.heard();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    let ms = Duration::from_millis;

    let began = Instant::now();
    messages.quiet(&[silent], ms(200), ms(60_000)).await;
    assert!(
        began.elapsed() < ms(5_000),
        "another peer's bytes are not this one's"
    );

    let began = Instant::now();
    messages.quiet(&[silent, sending], ms(200), ms(900)).await;
    let waited = began.elapsed();
    assert!(
        waited >= ms(900),
        "ended after {waited:?} while a peer was sending"
    );
    talking.abort();
}

#[test]
fn a_lookup_names_somebody_new_by_a_peer_with_an_address_or_a_server() {
    let peers: Vec<_> = (0..2).map(|_| PeerId::random()).collect();
    let peer = |n: usize| {
        let addr = format!("/ip4/127.0.0.1/tcp/{}", 4001 + n);
        Provider::from_parts(Some(peers[n].to_string()), vec![addr]).unwrap()
    };
    let unreachable = Provider::from_parts(Some(peers[1].to_string()), Vec::new()).unwrap();
    let in_a_browser = vec!["/ip4/127.0.0.1/udp/4001/webrtc-direct".into()];
    let undialable = Provider::from_parts(Some(peers[1].to_string()), in_a_browser).unwrap();
    let server =
        Provider::from_parts(None, vec!["/dns4/example.org/tcp/443/https".into()]).unwrap();
    let asked = &peers[..1];

    assert!(names_nobody_new(&[peer(0)], asked));
    assert!(names_nobody_new(&[peer(0), unreachable], asked));
    assert!(names_nobody_new(&[peer(0), undialable], asked));
    assert!(!names_nobody_new(&[peer(0), peer(1)], asked));
    assert!(!names_nobody_new(&[peer(0), server], asked));
}

/// A stream on which the peer answers `after` a while, and which takes whatever is written to it.
struct LateStream(std::pin::Pin<Box<dyn AsyncRead + Send>>);

impl LateStream {
    fn new(after: Duration, message: &[u8]) -> Self {
        let mut length = unsigned_varint::encode::usize_buffer();
        let length = unsigned_varint::encode::usize(message.len(), &mut length);
        let answer = [length, message].concat();
        let answer = futures::stream::once(async move {
            tokio::time::sleep(after).await;
            Ok::<_, io::Error>(answer)
        });
        Self(Box::pin(futures::TryStreamExt::into_async_read(Box::pin(
            answer,
        ))))
    }
}

impl AsyncRead for LateStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut [u8],
    ) -> std::task::Poll<io::Result<usize>> {
        self.0.as_mut().poll_read(cx, buf)
    }
}

impl AsyncWrite for LateStream {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        std::task::Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_close(
        self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn a_late_answer_is_waited_for_while_its_peer_sends_and_not_otherwise() {
    let block = blocks(1, 100);
    let ms = Duration::from_millis;
    let ask = |sending: bool| {
        let block = block.clone();
        async move {
            let room = any_room();
            let mut stream = LateStream::new(ms(900), &message_with(&block));
            let wanted = [block[0].0];
            let asking =
                request_bitswap_blocks_on_stream(&mut stream, &wanted, "test", ms(300), &room);
            let talking = async {
                loop {
                    if sending {
                        room.heard();
                    }
                    tokio::time::sleep(ms(20)).await;
                }
            };
            tokio::select! {
                answer = asking => answer.map(|answer| answer.requested_blocks.len()).map_err(|failure| failure.kind),
                () = talking => unreachable!(),
            }
        }
    };

    assert_eq!(ask(true).await.ok(), Some(1));
    assert!(ask(false).await.err() == Some(BitswapPeerFailureKind::ReadTimeout));
}
