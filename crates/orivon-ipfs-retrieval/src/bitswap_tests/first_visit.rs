//! The first block of a site waits for nobody who cannot send it.

use super::own_stream::{blocks, message_with, write, StandIn, TestBlock};
use super::*;
use crate::outage_tests::{quick_directory, serve, slow_directory, Answer, Server};
use libp2p::kad::{self, store::MemoryStore, store::RecordStore as _};
use orivon_ipfs_routing::{AutoRoutingClient, DelegatedRoutingClient, LightDhtClient};

/// Long enough for anything on loopback, short enough for a test that fails.
const SOON: Duration = Duration::from_secs(2);

fn provider(id: PeerId, addr: &str) -> Provider {
    Provider::from_parts(Some(id.to_string()), vec![addr.to_owned()]).unwrap()
}

/// What `trustless.filebase.io` is named as: a peer id, and an address only an HTTP server answers at.
#[tokio::test]
async fn an_http_servers_address_is_neither_dialled_nor_looked_up_for_bitswap() {
    let peer = PeerId::random();
    for addr in [
        "/dns4/server.example/tcp/443/https",
        "/dns4/server.example/tcp/443/tls/http",
        "/ip4/127.0.0.1/tcp/443/https",
    ] {
        let named = [provider(peer, addr)];

        assert!(provider_dns_ip_names(&named, &DnsaddrCache::new()).is_empty());
        assert!(bitswap_peers(&named).await.is_empty(), "{addr}");
        assert!(!has_bitswap_provider_candidate(&named), "{addr}");
    }
}

/// The same address among those a `/dnsaddr` name stands for.
#[tokio::test]
async fn a_peer_with_an_http_address_beside_its_own_is_dialled_at_its_own() {
    let peer = PeerId::random();
    let named = [Provider::from_parts(
        Some(peer.to_string()),
        vec![
            "/ip4/127.0.0.1/tcp/443/https".into(),
            "/ip4/127.0.0.1/tcp/4001".into(),
        ],
    )
    .unwrap()];

    let peers = bitswap_peers(&named).await;

    assert_eq!(peers.len(), 1);
    assert_eq!(
        peers[0].addrs,
        vec!["/ip4/127.0.0.1/tcp/4001".parse().unwrap()]
    );
}

/// An address where nobody listens: a dial to it fails at once.
async fn closed_door() -> Multiaddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap()
}

/// A way to `peer` that lets its visitors in after `wait`.
async fn slow_door(peer: &BitswapPeer, wait: Duration) -> Multiaddr {
    counting_door(peer, wait).await.0
}

/// The same, and how many came.
async fn counting_door(peer: &BitswapPeer, wait: Duration) -> (Multiaddr, Arc<AtomicU64>) {
    let to = peer.addrs[0].to_string();
    let to = to.split('/').collect::<Vec<_>>();
    let to = format!("{}:{}", to[2], to[4]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let came = Arc::new(AtomicU64::new(0));
    let counted = came.clone();
    tokio::spawn(async move {
        while let Ok((mut near, _)) = listener.accept().await {
            counted.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(wait).await;
            let mut far = tokio::net::TcpStream::connect(&to).await.unwrap();
            tokio::spawn(async move { tokio::io::copy_bidirectional(&mut near, &mut far).await });
        }
    });
    let door = format!("/ip4/127.0.0.1/tcp/{port}");
    (door.parse().unwrap(), came)
}

/// Answers every want of `peer` with `answer`.
fn answering(mut peer: StandIn, answer: Vec<u8>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let (_, mut stream) = peer.want().await;
            write(&mut stream, &answer).await;
        }
    })
}

fn no(block: &TestBlock) -> Vec<u8> {
    presence_message(&[block.0], BLOCK_PRESENCE_DONT_HAVE)
}

/// The other peer has said no: the block of a site waited five seconds for a dial that was over.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_ends_with_the_last_answer_and_not_with_a_dial_that_failed() {
    let block = blocks(1, 100).pop().unwrap();
    let lacks = StandIn::start().await;
    let absent = BitswapPeer {
        id: PeerId::random(),
        addrs: vec![closed_door().await, closed_door().await],
        ..lacks.target.clone()
    };
    let targets = vec![lacks.target.clone(), absent.clone()];
    let _lacks = answering(lacks, no(&block));
    let client = SharedBitswapClient::spawn().await.unwrap();
    let started = Instant::now();

    let failed = client.fetch(block.0, targets).await.unwrap();

    let failed = failed.err().expect("nobody has it");
    assert!(started.elapsed() < SOON, "{:?}", started.elapsed());
    assert_eq!(
        bitswap_connection_timeout_peers(&failed),
        [absent.id.to_string()]
    );
    assert!(is_bitswap_connection_ready_failure(&failed));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_is_waited_for_while_one_dial_to_it_is_under_way() {
    let block = blocks(1, 100).pop().unwrap();
    let peer = StandIn::start().await;
    let slow = slow_door(&peer.target, Duration::from_millis(500)).await;
    let target = BitswapPeer {
        addrs: vec![closed_door().await, slow],
        ..peer.target.clone()
    };
    let _peer = answering(peer, message_with(std::slice::from_ref(&block)));
    let client = SharedBitswapClient::spawn().await.unwrap();

    let found = client.fetch(block.0, vec![target]).await.unwrap();

    assert_eq!(found.expect("it has it").requested_block, block.1);
}

/// A peer that takes a connection and never says a word.
async fn silent_peer() -> (BitswapPeer, Server) {
    let server = serve(|_, _| Answer::Hang).await;
    let peer = BitswapPeer {
        id: PeerId::random(),
        addrs: vec![format!("/ip4/127.0.0.1/tcp/{}", server.addr.port())
            .parse()
            .unwrap()],
        skip_want_have: false,
        force_want_block: false,
        force_want_have: false,
    };
    (peer, server)
}

/// What a directory says when it names `peers`.
fn naming(peers: &[&BitswapPeer]) -> Vec<u8> {
    let records: Vec<_> = peers
        .iter()
        .map(|peer| {
            serde_json::json!({ "Schema": "peer", "ID": peer.id.to_string(), "Addrs": peer.addrs })
        })
        .collect();
    serde_json::json!({ "Providers": records })
        .to_string()
        .into_bytes()
}

fn directories(servers: &[&Server]) -> DelegatedRoutingClient {
    DelegatedRoutingClient::with_endpoints(
        servers
            .iter()
            .map(|server| format!("http://{}/routing/v1", server.addr)),
    )
}

/// `retriever`, as one site reads through it.
fn of_a_site(retriever: HttpRetriever) -> HttpRetriever {
    retriever.scoped(BlockPartition::keyed("site").unwrap())
}

fn retriever(routing: impl Into<ProviderRoutingClient>) -> HttpRetriever {
    HttpRetriever::new(
        routing,
        SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap(),
    )
}

/// The network, where `holder` has announced `block`. It takes a while to reach.
struct Network {
    client: LightDhtClient,
    /// How many walks have come to it.
    walks: Arc<AtomicU64>,
    _running: tokio::task::JoinHandle<()>,
}

async fn network(block: &TestBlock, holder: &BitswapPeer) -> Network {
    let mut swarm = libp2p::SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )
        .unwrap()
        .with_behaviour(|key| {
            let id = key.public().to_peer_id();
            let mut kad = kad::Behaviour::new(id, MemoryStore::new(id));
            kad.set_mode(Some(kad::Mode::Server));
            kad
        })
        .unwrap()
        .with_swarm_config(|config| config.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    let announced = kad::ProviderRecord {
        key: kad::RecordKey::new(&block.0.hash().to_bytes()),
        provider: holder.id,
        expires: None,
        addresses: holder.addrs.clone(),
    };
    swarm
        .behaviour_mut()
        .store_mut()
        .add_provider(announced)
        .unwrap();
    swarm
        .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .unwrap();
    let addr = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
            break address;
        }
    };
    let server = BitswapPeer {
        id: *swarm.local_peer_id(),
        addrs: vec![addr],
        ..holder.clone()
    };
    let running = tokio::spawn(async move {
        loop {
            swarm.select_next_some().await;
        }
    });
    let (door, walks) = counting_door(&server, Duration::from_millis(300)).await;
    Network {
        client: LightDhtClient::new(vec![format!("{door}/p2p/{}", server.id)]),
        walks,
        _running: running,
    }
}

/// A service that knows the holder answered half a second after the one that did not.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_named_later_is_asked_beside_the_first_that_says_nothing() {
    let block = blocks(1, 100).pop().unwrap();
    let (silent, _hanging) = silent_peer().await;
    let holder = StandIn::start().await;
    let quick = quick_directory(naming(&[&silent])).await;
    let slow = slow_directory(naming(&[&holder.target])).await;
    let _holder = answering(holder, message_with(std::slice::from_ref(&block)));
    let retriever = retriever(directories(&[&quick, &slow]));
    let started = Instant::now();

    let found = retriever.fetch_block(&block.0).await.unwrap();

    assert_eq!(found.data(), block.1);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

/// On a slow line it would only send the block a second time.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_named_later_is_not_asked_while_the_first_is_sending() {
    let blocks = blocks(100, 100);
    let wanted = blocks[99].clone();
    let mut first = StandIn::start().await;
    let mut other = StandIn::start().await;
    let quick = quick_directory(naming(&[&first.target])).await;
    let slow = slow_directory(naming(&[&other.target])).await;
    let retriever = retriever(directories(&[&quick, &slow]));
    let asking = tokio::spawn(async move { retriever.fetch_block(&wanted.0).await });

    let (asker, _stream) = first.want().await;
    let mut own = first.own_stream(asker).await;
    for block in &blocks {
        tokio::time::sleep(Duration::from_millis(25)).await;
        write(&mut own, &message_with(std::slice::from_ref(block))).await;
    }

    assert_eq!(asking.await.unwrap().unwrap().data(), blocks[99].1);
    let asked = tokio::time::timeout(Duration::from_millis(50), other.want()).await;
    assert!(asked.is_err(), "both were asked for the block");
    assert!(slow.requests.load(Ordering::SeqCst) > 0);
}

/// The first service names a server that hangs, and the second the peer that has the block.
#[tokio::test(flavor = "multi_thread")]
async fn the_block_that_opens_a_site_is_asked_of_a_peer_named_after_a_server() {
    let block = blocks(1, 100).pop().unwrap();
    let hangs = serve(|_, _| Answer::Hang).await;
    let server = format!(
        r#"{{"Providers":[{{"Schema":"peer","Addrs":["/ip4/127.0.0.1/tcp/{}/http"]}}]}}"#,
        hangs.addr.port()
    );
    let holder = StandIn::start().await;
    let quick = quick_directory(server.into_bytes()).await;
    let slow = slow_directory(naming(&[&holder.target])).await;
    let _holder = answering(holder, message_with(std::slice::from_ref(&block)));
    let retriever = of_a_site(retriever(directories(&[&quick, &slow])));
    let started = Instant::now();

    let found = retriever.fetch_block(&block.0).await.unwrap();

    assert_eq!(found.data(), block.1);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_named_later_at_another_address_is_not_asked_twice() {
    let block = blocks(1, 100).pop().unwrap();
    let mut peer = StandIn::start().await;
    let elsewhere = BitswapPeer {
        addrs: vec![slow_door(&peer.target, Duration::ZERO).await],
        ..peer.target.clone()
    };
    let quick = quick_directory(naming(&[&peer.target])).await;
    let slow = slow_directory(naming(&[&elsewhere])).await;
    let retriever = retriever(directories(&[&quick, &slow]));
    let cid = block.0;
    let asking = tokio::spawn(async move { retriever.fetch_block(&cid).await });

    let (_, mut stream) = peer.want().await;
    let again = tokio::time::timeout(Duration::from_millis(2300), peer.want()).await;
    write(&mut stream, &message_with(std::slice::from_ref(&block))).await;

    assert!(again.is_err(), "it was asked twice for one block");
    assert_eq!(asking.await.unwrap().unwrap().data(), block.1);
}

/// Asked again after the first peer's no, the service hangs; the network knows who has it.
#[tokio::test(flavor = "multi_thread")]
async fn whom_the_network_names_does_not_wait_for_a_directory_that_is_silent() {
    let block = blocks(1, 100).pop().unwrap();
    let lacks = StandIn::start().await;
    let holder = StandIn::start().await;
    let network = network(&block, &holder.target).await;
    let first = naming(&[&lacks.target]);
    let directory = serve(move |_, before| match before {
        0 => Answer::Body(first.clone()),
        _ => Answer::Hang,
    })
    .await;
    let _lacks = answering(lacks, no(&block));
    let _holder = answering(holder, message_with(std::slice::from_ref(&block)));
    let retriever = retriever(AutoRoutingClient::new(
        directories(&[&directory]),
        network.client,
    ));
    let started = Instant::now();

    let found = retriever.fetch_block(&block.0).await.unwrap();

    assert_eq!(found.data(), block.1);
    assert!(directory.requests.load(Ordering::SeqCst) > 1);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

/// The service names a peer that says nothing, and the network knows who has the block.
#[tokio::test(flavor = "multi_thread")]
async fn the_network_is_asked_beside_late_providers_for_the_block_that_opens_a_site() {
    let block = blocks(1, 100).pop().unwrap();
    let (silent, _hanging) = silent_peer().await;
    let holder = StandIn::start().await;
    let network = network(&block, &holder.target).await;
    let directory = quick_directory(naming(&[&silent])).await;
    let _holder = answering(holder, message_with(std::slice::from_ref(&block)));
    let routing = AutoRoutingClient::new(directories(&[&directory]), network.client);
    let retriever = of_a_site(retriever(routing));
    let started = Instant::now();

    let found = retriever.fetch_block(&block.0).await.unwrap();

    assert_eq!(found.data(), block.1);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

/// A page has hundreds of blocks, and a walk holds dozens of connections.
#[tokio::test(flavor = "multi_thread")]
async fn the_network_is_not_asked_beside_late_providers_for_a_block_of_an_open_site() {
    let block = blocks(1, 100).pop().unwrap();
    let (silent, _hanging) = silent_peer().await;
    let network = network(&block, &silent).await;
    let directory = quick_directory(naming(&[&silent])).await;
    let routing = AutoRoutingClient::new(directories(&[&directory]), network.client);
    let retriever = of_a_site(retriever(routing));
    retriever.openings.block_came(retriever.store.partition());

    let asking = tokio::spawn(async move { retriever.fetch_block(&block.0).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let of_the_lookup = network.walks.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(2)).await;

    assert!(!asking.is_finished());
    assert_eq!(network.walks.load(Ordering::SeqCst), of_the_lookup);
}

/// In a browser that has had blocks before, the peers they came from are asked beside the lookup.
#[tokio::test(flavor = "multi_thread")]
async fn providers_asked_beside_the_sessions_peers_are_not_asked_again_after_them() {
    let block = blocks(1, 100).pop().unwrap();
    let known = StandIn::start().await;
    let lacks = serve(|_, _| Answer::Status(404, "")).await;
    let named = format!(
        r#"{{"Providers":[{{"Schema":"peer","Addrs":["/ip4/127.0.0.1/tcp/{}/http"]}}]}}"#,
        lacks.addr.port()
    );
    let directory = quick_directory(named.into_bytes()).await;
    let retriever = retriever(directories(&[&directory]));
    let (id, addrs) = (known.target.id, known.target.addrs.clone());
    retriever
        .record_successful_bitswap_peer(id, addrs, Duration::from_millis(50))
        .await;
    let _known = answering(known, no(&block));

    assert!(retriever.fetch_block(&block.0).await.is_err());

    assert_eq!(lacks.requests.load(Ordering::SeqCst), 1);
}

/// One service names both: a server that hangs, and the peer that has the block.
#[tokio::test(flavor = "multi_thread")]
async fn peers_do_not_wait_for_a_late_server_with_the_block_that_opens_a_site() {
    let block = blocks(1, 100).pop().unwrap();
    let hangs = serve(|_, _| Answer::Hang).await;
    let holder = StandIn::start().await;
    let mut both = holder.target.clone();
    let server = format!("/ip4/127.0.0.1/tcp/{}/http", hangs.addr.port());
    both.addrs.push(server.parse().unwrap());
    let directory = quick_directory(naming(&[&both])).await;
    let _holder = answering(holder, message_with(std::slice::from_ref(&block)));
    let retriever = of_a_site(retriever(directories(&[&directory])));
    let started = Instant::now();

    let found = retriever.fetch_block(&block.0).await.unwrap();

    assert_eq!(found.data(), block.1);
    assert_eq!(hangs.requests.load(Ordering::SeqCst), 1);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

/// The peers of other sites are asked too, and one of them says nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_peer_does_not_wait_for_a_silent_one_of_another_site() {
    let block = blocks(1, 100).pop().unwrap();
    let lacks = serve(|_, _| Answer::Status(404, "")).await;
    let elsewhere = StandIn::start().await;
    let holder = StandIn::start().await;
    let mut both = holder.target.clone();
    let server = format!("/ip4/127.0.0.1/tcp/{}/http", lacks.addr.port());
    both.addrs.push(server.parse().unwrap());
    let directory = quick_directory(naming(&[&both])).await;
    let _holder = answering(holder, message_with(std::slice::from_ref(&block)));
    let retriever = of_a_site(retriever(directories(&[&directory])));
    let (id, addrs) = (elsewhere.target.id, elsewhere.target.addrs.clone());
    retriever
        .record_successful_bitswap_peer(id, addrs, Duration::from_millis(50))
        .await;
    let started = Instant::now();

    let found = retriever.fetch_block(&block.0).await.unwrap();

    assert_eq!(found.data(), block.1);
    assert!(started.elapsed() < SOON / 2, "{:?}", started.elapsed());
}

/// The peer lets nobody in where it was first named, and does where it is named next.
#[tokio::test(flavor = "multi_thread")]
async fn another_address_of_a_peer_is_used_once_the_first_has_failed() {
    let block = blocks(1, 100).pop().unwrap();
    let (silent, _hanging) = silent_peer().await;
    let peer = StandIn::start().await;
    let first = BitswapPeer {
        addrs: silent.addrs,
        ..peer.target.clone()
    };
    let quick = quick_directory(naming(&[&first])).await;
    let slow = slow_directory(naming(&[&peer.target])).await;
    let _peer = answering(peer, message_with(std::slice::from_ref(&block)));
    let retriever = retriever(directories(&[&quick, &slow]));
    let started = Instant::now();

    let found = retriever.fetch_block(&block.0).await.unwrap();

    assert_eq!(found.data(), block.1);
    let late = BITSWAP_CONNECTION_READY_TIMEOUT + Duration::from_secs(1);
    assert!(started.elapsed() < late, "{:?}", started.elapsed());
}
