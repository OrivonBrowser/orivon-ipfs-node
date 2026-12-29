//! Walks over local DHT servers behind doors that count, and can be slow or shut, with a stand-in
//! resolver: no name and no address here is a real one.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use orivon_ipfs_dns::{Names, Resolver};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

use super::*;

/// `/dnsaddr` records; a name that has none is one the network lets no answer through for. `asked`
/// counts the lookups of names that stand for this computer.
#[derive(Debug, Default)]
struct Records(Mutex<HashMap<String, String>>, AtomicUsize);

#[async_trait::async_trait]
impl Names for Records {
    async fn addresses(&self, host: &str) -> std::result::Result<Vec<IpAddr>, String> {
        if host != "here.test" {
            return futures::future::pending().await;
        }
        self.1.fetch_add(1, Ordering::Relaxed);
        Ok(vec![IpAddr::from([127, 0, 0, 1])])
    }

    async fn dnsaddr_records(&self, host: &str) -> std::result::Result<Vec<String>, String> {
        let record = self.0.lock().unwrap().get(host).cloned();
        match record {
            Some(record) => Ok(vec![record]),
            None => futures::future::pending().await,
        }
    }
}

type DhtServer = libp2p::Swarm<kad::Behaviour<MemoryStore>>;

fn server() -> DhtServer {
    let mut swarm = SwarmBuilder::with_new_identity()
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
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    swarm
        .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .unwrap();
    swarm
}

fn holds(server: &mut DhtServer, cid: &Cid) -> String {
    let provider = PeerId::random();
    let record = kad::ProviderRecord {
        key: kad::RecordKey::new(&cid.hash().to_bytes()),
        provider,
        expires: None,
        addresses: vec!["/ip4/192.0.2.1/tcp/4001".parse().unwrap()],
    };
    server
        .behaviour_mut()
        .store_mut()
        .add_provider(record)
        .unwrap();
    provider.to_string()
}

/// A server reached through a door of its own.
struct Reached {
    id: PeerId,
    addr: Multiaddr,
    opened: Arc<AtomicUsize>,
    leave: Arc<Notify>,
}

impl Reached {
    fn listed(&self) -> String {
        format!("{}/p2p/{}", self.addr, self.id)
    }

    /// The same, by a name that has to be looked up.
    fn named(&self) -> String {
        self.listed().replace("/ip4/127.0.0.1/", "/dns4/here.test/")
    }

    fn opened(&self) -> usize {
        self.opened.load(Ordering::Relaxed)
    }

    /// Nothing more comes through the connections there are, and none of them closes: what a
    /// computer sees that has changed to another network.
    fn leave(&self) {
        self.leave.notify_waiters();
    }
}

/// Runs `server` behind a door that lets a connection through after `delay`.
async fn behind_a_door<B>(mut server: libp2p::Swarm<B>, delay: Duration) -> Reached
where
    B: NetworkBehaviour<ToSwarm: Send> + Send,
{
    let id = *server.local_peer_id();
    let port = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = server.select_next_some().await {
            break match address.iter().nth(1) {
                Some(Protocol::Tcp(port)) => port,
                _ => unreachable!("listens on TCP"),
            };
        }
    };
    tokio::spawn(async move {
        loop {
            server.select_next_some().await;
        }
    });
    let door = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("/ip4/127.0.0.1/tcp/{}", door.local_addr().unwrap().port());
    let opened = Arc::new(AtomicUsize::new(0));
    let leave = Arc::new(Notify::new());
    let (count, left) = (opened.clone(), leave.clone());
    tokio::spawn(async move {
        while let Ok((mut outside, _)) = door.accept().await {
            count.fetch_add(1, Ordering::Relaxed);
            let left = left.clone();
            tokio::spawn(async move {
                let through = async move {
                    tokio::time::sleep(delay).await;
                    let mut inside = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
                    let _ = copy_bidirectional(&mut outside, &mut inside).await;
                };
                tokio::pin!(through);
                tokio::select! {
                    _ = &mut through => return,
                    _ = left.notified() => {}
                }
                futures::future::pending::<()>().await;
            });
        }
    });
    Reached {
        id,
        addr: addr.parse().unwrap(),
        opened,
        leave,
    }
}

fn content(n: u8) -> Cid {
    let digest = multihash::Multihash::<64>::wrap(0x12, &[n; 32]).unwrap();
    Cid::new_v1(0x55, digest)
}

/// A client that starts from `starting`, with nobody to ask for a name.
fn client(starting: Vec<String>) -> LightDhtClient {
    client_with(starting, Arc::new(Records::default()))
}

fn client_with(starting: Vec<String>, names: Arc<Records>) -> LightDhtClient {
    LightDhtClient::new(starting)
        .with_names(Resolver::new(names))
        .with_query_timeout(Duration::from_secs(10))
}

const SLOW: Duration = Duration::from_millis(800);

/// A request that gives the walk no time to end.
async fn give_up_early(dht: &LightDhtClient, cid: &Cid) {
    let early = tokio::time::timeout(SLOW / 2, dht.providers(cid)).await;
    assert!(
        early.is_err(),
        "the walk ended within the request: {early:?}"
    );
}

fn ids(providers: &[Provider]) -> Vec<&str> {
    providers
        .iter()
        .filter_map(|provider| provider.id.as_deref())
        .collect()
}

/// A starting peer that knows only of a second server, which holds the provider of content 1.
async fn two_steps() -> (Reached, Reached, String) {
    let mut far = server();
    let provider = holds(&mut far, &content(1));
    let far = behind_a_door(far, SLOW).await;
    let mut start = server();
    start.behaviour_mut().add_address(&far.id, far.addr.clone());
    (behind_a_door(start, SLOW).await, far, provider)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_next_request_joins_the_walk_the_first_gave_up_on() {
    let (start, _far, provider) = two_steps().await;
    let dht = client(vec![start.listed()]);
    give_up_early(&dht, &content(1)).await;

    let found = dht.providers(&content(1)).await.unwrap();

    assert_eq!(ids(&found), [provider]);
    assert_eq!(start.opened(), 1, "one walk");
}

#[tokio::test(flavor = "multi_thread")]
async fn what_a_walk_found_with_nobody_waiting_is_the_next_answer_once() {
    let (start, _far, provider) = two_steps().await;
    let dht = client(vec![start.listed()]);
    give_up_early(&dht, &content(1)).await;
    tokio::time::sleep(SLOW * 4).await;
    let asked = Instant::now();

    let found = dht.providers(&content(1)).await.unwrap();

    assert_eq!(ids(&found), [provider.as_str()]);
    assert!(asked.elapsed() < SLOW, "{:?}", asked.elapsed());
    assert_eq!(start.opened(), 1);
    dht.providers(&content(1)).await.unwrap();
    assert_eq!(
        start.opened(),
        2,
        "asked for again, the network is asked again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn other_content_takes_over_a_walk_that_only_has_its_starting_peers() {
    let mut start = server();
    let provider = holds(&mut start, &content(2));
    let start = behind_a_door(start, SLOW).await;
    let dht = client(vec![start.listed()]);
    give_up_early(&dht, &content(1)).await;

    let found = dht.providers(&content(2)).await.unwrap();

    assert_eq!(ids(&found), [provider]);
    assert_eq!(start.opened(), 1, "the connection the first walk had begun");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_walk_somebody_waits_for_is_not_taken_over() {
    let mut start = server();
    holds(&mut start, &content(1));
    holds(&mut start, &content(2));
    let start = behind_a_door(start, SLOW).await;
    let dht = client(vec![start.listed()]);

    let (first, second) = (content(1), content(2));
    let (first, second) = tokio::join!(dht.providers(&first), dht.providers(&second));

    assert_eq!((first.unwrap().len(), second.unwrap().len()), (1, 1));
    assert_eq!(start.opened(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn few_walks_go_on_with_nobody_waiting_and_one_not_needed_ends() {
    let start = behind_a_door(server(), Duration::from_secs(60)).await;
    let dht = client(vec![start.listed()]);
    // All at once, so that none takes over another.
    let contents: Vec<Cid> = (1..=6).map(content).collect();
    futures::future::join_all(contents.iter().map(|cid| give_up_early(&dht, cid))).await;

    assert_eq!(dht.walks.under_way(), 3);
    let routing = ProviderRoutingClient::from(dht.clone());
    for cid in &contents {
        routing.no_longer_needed(cid);
    }
    assert_eq!(dht.walks.under_way(), 0);
}

/// Shut out of the network, a walk says it does not know, and keeps nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_walk_that_reached_nobody_new_has_not_shown_there_is_nobody() {
    let shut = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let mut start = server();
    let nobody = format!("/ip4/127.0.0.1/tcp/{}", shut.port())
        .parse()
        .unwrap();
    start.behaviour_mut().add_address(&PeerId::random(), nobody);
    let start = behind_a_door(start, Duration::ZERO).await;
    let dht = client(vec![start.listed()]);

    for walk in 1..=2 {
        let told = dht.providers(&content(1)).await;
        assert!(
            matches!(told, Err(RoutingError::WalkUnfinished)),
            "{told:?}"
        );
        assert_eq!(start.opened(), walk);
    }

    // A listing says it in `complete`, and a record is not said to be nowhere.
    let listed = dht.lookup(&content(1)).await.unwrap();
    assert!(listed.providers.is_empty() && !listed.complete, "{listed:?}");
    let told = dht.records(b"/ipns/somebody").await;
    assert!(matches!(told, Err(RoutingError::Dht(_))), "{told:?}");
}

/// A listing asks further starting peers too before it says there is nobody, and is a walk of its
/// own: it neither has what another found nor leaves its own behind.
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_asks_every_starting_peer_and_shares_no_walk() {
    let near = behind_a_door(server(), Duration::ZERO).await;
    let mut far = server();
    let provider = holds(&mut far, &content(2));
    let far = behind_a_door(far, Duration::ZERO).await;
    let names = Arc::new(Records::default());
    let dht = client_with(vec![near.listed(), far.named()], names);

    for _ in 0..2 {
        let listed = dht.lookup(&content(2)).await.unwrap();
        assert_eq!(ids(&listed.providers), [provider.as_str()]);
        assert!(listed.complete, "{listed:?}");
        assert_eq!(dht.walks.under_way(), 0);
    }
    let nobody = dht.lookup(&content(3)).await.unwrap();
    assert!(nobody.providers.is_empty() && nobody.complete, "{nobody:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_starting_peer_is_reached_again_when_its_name_has_gone_silent() {
    let mut start = server();
    let provider = holds(&mut start, &content(1));
    let start = behind_a_door(start, Duration::ZERO).await;
    let names = Arc::new(Records::default());
    let record = format!("dnsaddr={}", start.listed());
    names.0.lock().unwrap().insert("start.test".into(), record);
    let dht = client_with(
        vec![format!("/dnsaddr/start.test/p2p/{}", start.id)],
        names.clone(),
    );
    dht.providers(&content(1)).await.unwrap();

    names.0.lock().unwrap().clear();

    assert_eq!(ids(&dht.providers(&content(1)).await.unwrap()), [provider]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_starting_peer_whose_name_is_silent_is_dialled_at_its_other_address() {
    let mut start = server();
    let provider = holds(&mut start, &content(1));
    let start = behind_a_door(start, Duration::ZERO).await;
    let dht = client(vec![
        format!("/dnsaddr/start.test/p2p/{}", start.id),
        start.listed(),
    ]);
    assert_eq!(dht.starting_peers.len(), 1);
    let asked = Instant::now();

    let found = dht.providers(&content(1)).await.unwrap();

    assert_eq!(ids(&found), [provider]);
    assert!(
        asked.elapsed() < DHT_CONNECTION_TIMEOUT,
        "{:?}",
        asked.elapsed()
    );
}

/// The first request's walk has its starting peer, and waits for the far one, when the network is
/// left: the connection it holds is dead, and nothing says so.
#[tokio::test(flavor = "multi_thread")]
async fn connections_of_a_network_left_behind_hold_up_neither_the_same_content_nor_other() {
    for next in [content(1), content(2)] {
        let (start, far, _) = two_steps().await;
        let mut dht = client(vec![start.listed()]);
        dht.silent = SLOW * 3;
        let (first, begun) = (dht.clone(), content(1));
        let first = tokio::spawn(async move { first.providers(&begun).await });
        while far.opened() == 0 {
            tokio::time::sleep(SLOW / 50).await;
        }
        first.abort();
        start.leave();
        far.leave();
        let asked = Instant::now();

        let told = dht.providers(&next).await;

        assert!(asked.elapsed() < SLOW * 8, "{:?}", asked.elapsed());
        assert_eq!(start.opened(), 2);
        assert_eq!(told.unwrap().len(), usize::from(next == content(1)));
    }
}

/// Names are asked for only where the starting peers that need none know nobody or refuse, and by
/// the next walk where they are silent.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_is_looked_up_only_where_the_addresses_without_one_lead_nowhere() {
    let nobody = |listener: &TcpListener| {
        let port = listener.local_addr().unwrap().port();
        format!("/ip4/127.0.0.1/tcp/{port}/p2p/{}", PeerId::random())
    };
    let hears = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent = nobody(&hears);
    let refuses = nobody(&TcpListener::bind("127.0.0.1:0").await.unwrap());
    let mut near = server();
    holds(&mut near, &content(1));
    let near = behind_a_door(near, Duration::ZERO).await;
    let mut far = server();
    let provider = holds(&mut far, &content(2));
    let far = behind_a_door(far, Duration::ZERO).await;

    // The near one is reached and knows somebody: nobody is asked for the far one's name.
    let names = Arc::new(Records::default());
    let dht = client_with(vec![near.listed(), far.named()], names.clone());
    assert_eq!(dht.providers(&content(1)).await.unwrap().len(), 1);
    tokio::time::sleep(SLOW * 2).await;
    assert_eq!((names.1.load(Ordering::Relaxed), far.opened()), (0, 0));

    // It knows nobody for this: the far one is asked before that is an answer.
    assert_eq!(
        ids(&dht.providers(&content(2)).await.unwrap()),
        [provider.as_str()]
    );
    assert_eq!(names.1.load(Ordering::Relaxed), 1);

    // Those it knows have failed: others are met from more starting peers.
    let soon = Instant::now() + SLOW * 4;
    let routing = ProviderRoutingClient::from(dht);
    let told = routing.network(&content(1), soon).await;
    assert_eq!(
        (told.providers.len(), names.1.load(Ordering::Relaxed)),
        (1, 2)
    );

    let dht = client_with(vec![refuses, far.named()], names.clone());
    let asked = Instant::now();
    assert_eq!(dht.providers(&content(2)).await.unwrap().len(), 1);
    assert!(asked.elapsed() < SLOW, "{:?}", asked.elapsed());
    assert_eq!(names.1.load(Ordering::Relaxed), 3);

    let dht = client_with(vec![silent, far.named()], names.clone());
    let told = dht.providers(&content(2)).await;
    assert!(
        matches!(told, Err(RoutingError::WalkUnfinished)),
        "{told:?}"
    );
    assert_eq!(names.1.load(Ordering::Relaxed), 3);
    let asked = Instant::now();
    assert_eq!(dht.providers(&content(2)).await.unwrap().len(), 1);
    assert!(asked.elapsed() < SLOW, "{:?}", asked.elapsed());
}

/// A DHT server that knows of `known` and dials none of them itself, as the library's would to fill
/// its table: whoever comes to their door comes from a walk.
#[derive(NetworkBehaviour)]
#[behaviour(prelude = "libp2p::swarm::derive_prelude")]
struct Quiet {
    kad: kad::Behaviour<MemoryStore>,
    limits: connection_limits::Behaviour,
}

fn quiet_server(known: impl Iterator<Item = (PeerId, Multiaddr)>) -> libp2p::Swarm<Quiet> {
    let mut swarm = SwarmBuilder::with_new_identity()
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
            let none = connection_limits::ConnectionLimits::default();
            Quiet {
                kad,
                limits: connection_limits::Behaviour::new(none.with_max_pending_outgoing(Some(0))),
            }
        })
        .unwrap()
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    for (peer, addr) in known {
        swarm.behaviour_mut().kad.add_address(&peer, addr);
    }
    swarm
        .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
        .unwrap();
    swarm
}

/// Peers that take a connection and never say a word on it, all at one door, which counts the
/// connections that are open. It hears of a close a moment after the walk's side has closed.
struct Mute {
    addr: Multiaddr,
    open: Arc<AtomicUsize>,
}

async fn mute() -> Mute {
    let door = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("/ip4/127.0.0.1/tcp/{}", door.local_addr().unwrap().port());
    let open = Arc::new(AtomicUsize::new(0));
    let count = open.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = door.accept().await {
            let count = count.clone();
            count.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let _ = tokio::io::copy(&mut stream, &mut tokio::io::sink()).await;
                count.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    Mute {
        addr: addr.parse().unwrap(),
        open,
    }
}

async fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
    for _ in 0..200 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("waited too long for {what}");
}

/// The walks of requests that were given up go on for a while. However many there are, they hold no
/// more sockets together than the budget, and none once they have ended.
#[tokio::test(flavor = "multi_thread")]
async fn the_walks_of_dead_requests_share_the_budget_and_give_every_place_back() {
    const PLACES: usize = 24;
    let mute = mute().await;
    let known = (0..60).map(|_| (PeerId::random(), mute.addr.clone()));
    let start = behind_a_door(quiet_server(known), Duration::ZERO).await;
    let mut dht = client(vec![start.listed()]);
    dht.sockets = Arc::new(dht_sockets::SocketBudget::new(PLACES));

    let contents: Vec<Cid> = (1..=8).map(content).collect();
    futures::future::join_all(contents.iter().map(|cid| give_up_early(&dht, cid))).await;

    // Three go on, each with ten peers to ask at a time and the one it starts from: more than there
    // are places. With every place taken there are no more sockets than places.
    let open = || mute.open.load(Ordering::SeqCst);
    wait_for("every place to be taken, and no socket without one", || {
        dht.sockets.free() == 0 && open() > PLACES / 2 && open() <= PLACES
    })
    .await;

    let routing = ProviderRoutingClient::from(dht.clone());
    for cid in &contents {
        routing.no_longer_needed(cid);
    }
    wait_for("the places", || dht.sockets.free() == PLACES).await;
    wait_for("the sockets", || open() == 0).await;
}

/// What the browser allows the node is 300 sockets.
#[test]
fn the_walks_leave_the_rest_of_the_node_a_third_of_the_sockets_the_browser_allows() {
    const { assert!(DHT_SOCKETS <= 200) };
    assert_eq!(dht_socket_budget().size(), DHT_SOCKETS);
}
