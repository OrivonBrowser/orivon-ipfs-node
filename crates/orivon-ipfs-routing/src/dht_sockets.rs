//! The TCP sockets of every DHT walk of the process, drawn from one budget.
//!
//! Each lookup builds a swarm of its own, so the limits on a swarm's connections and dials bound
//! one walk and say nothing of several at once; the host bounds the sockets of the whole node, and
//! a socket it refuses is as likely one of the node's HTTP connections as a walk's. A
//! [`SocketBudget`] is the number of sockets all walks may hold together, and
//! [`DhtSocketTransport`] is the TCP transport of a walk's swarm: a dial takes a place from the
//! budget before its socket exists and gives it back when the dial fails or the connection is gone.
//!
//! A dial that finds the budget spent waits for a place, and one that comes free goes to the walk that
//! holds the fewest, then to the dial that came first. Walks of requests nobody waits for any more run
//! beside those of a page: in the order the dials came, the page's walk would wait behind all theirs.
//! A dial does not fail at once either: Kademlia counts a failed dial as a peer that failed the query, so a
//! walk whose dials fail ends early with a false "not found". The wait is bounded; the dial's own
//! connection time (TCP connect, Noise and yamux) starts when it holds a place, so the wait never
//! eats it and a peer that accepts and never answers is held no longer than any other.
//!
//! The budget counts the sockets this transport dials. A relay circuit opens no socket of its own
//! (the connection it runs on, to the relay, is an ordinary dial and takes a place), and the
//! sockets of the lookups of names (`orivon_ipfs_dns`) are opened outside the transport: neither is
//! counted.
//!
//! A walk outlives the request that began it (`walks`). It holds places for what it dials and is
//! connected to and nothing else, and all of them come back when it ends.

use crate::tcp;
use futures::future::{self, BoxFuture};
use libp2p::core::muxing::{StreamMuxer, StreamMuxerBox, StreamMuxerEvent};
use libp2p::core::transport::{DialOpts, ListenerId, Transport, TransportError, TransportEvent};
use libp2p::core::upgrade::Version;
use libp2p::multiaddr::Protocol;
use libp2p::{noise, yamux, Multiaddr, PeerId};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::oneshot;

/// How often at most the budget says in the log that dials gave up waiting.
const GIVE_UP_LINE_EVERY: Duration = Duration::from_secs(10);

/// Why a dial of a walk ended without a connection.
#[derive(Debug, Error)]
pub(crate) enum DhtDialError {
    /// Every place of the budget was held for the whole wait.
    #[error("no socket was free for the dial within {waited:?} (the DHT walks share {size})")]
    NoSocketFree { waited: Duration, size: usize },
    /// The connection could not be made: the socket, the handshakes or the connection time.
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// The places for the sockets of all DHT walks of the process, and the count of the dials that gave
/// up waiting for one.
#[derive(Debug)]
pub(crate) struct SocketBudget {
    places: Mutex<Places>,
    size: usize,
    gave_up: AtomicU64,
    /// The give-ups not yet in a log line.
    unsaid: AtomicU64,
    last_said: Mutex<Option<Instant>>,
}

#[derive(Debug)]
struct Places {
    free: usize,
    /// The dials that wait, in the order they came.
    waiting: Vec<Waiting>,
    next_ticket: u64,
}

#[derive(Debug)]
struct Waiting {
    ticket: u64,
    walk: Arc<Walk>,
    granted: oneshot::Sender<Place>,
}

/// How many places one walk holds; it changes only under the lock of the budget's places.
#[derive(Debug, Default)]
struct Walk {
    held: AtomicUsize,
}

/// One place, given back when it is dropped.
#[derive(Debug)]
struct Place {
    budget: Arc<SocketBudget>,
    walk: Arc<Walk>,
}

impl Drop for Place {
    fn drop(&mut self) {
        let granted = {
            let mut places = self.budget.places();
            self.walk.held.fetch_sub(1, Ordering::Relaxed);
            places.free += 1;
            places.next_grant()
        };
        // Outside the lock: a dial that has gone since gives the place back by dropping it.
        if let Some(waiting) = granted {
            let place = Place {
                budget: Arc::clone(&self.budget),
                walk: waiting.walk,
            };
            let _ = waiting.granted.send(place);
        }
    }
}

impl Places {
    /// Takes a free place for the dial to be served next, which leaves the queue: of the walk that
    /// holds the fewest places, the one that came first.
    fn next_grant(&mut self) -> Option<Waiting> {
        if self.free == 0 {
            return None;
        }
        let next = self
            .waiting
            .iter()
            .enumerate()
            .min_by_key(|(_, waiting)| (waiting.walk.held.load(Ordering::Relaxed), waiting.ticket))
            .map(|(at, _)| at)?;
        let waiting = self.waiting.remove(next);
        self.take_for(&waiting.walk);
        Some(waiting)
    }

    fn take_for(&mut self, walk: &Walk) {
        self.free -= 1;
        walk.held.fetch_add(1, Ordering::Relaxed);
    }
}

/// A dial's turn in the queue, which it leaves when this is dropped.
struct InQueue<'a> {
    budget: &'a SocketBudget,
    ticket: u64,
}

impl Drop for InQueue<'_> {
    fn drop(&mut self) {
        let ticket = self.ticket;
        self.budget
            .places()
            .waiting
            .retain(|waiting| waiting.ticket != ticket);
    }
}

impl SocketBudget {
    pub(crate) fn new(size: usize) -> Self {
        Self {
            places: Mutex::new(Places {
                free: size,
                waiting: Vec::new(),
                next_ticket: 0,
            }),
            size,
            gave_up: AtomicU64::new(0),
            unsaid: AtomicU64::new(0),
            last_said: Mutex::new(None),
        }
    }

    fn places(&self) -> MutexGuard<'_, Places> {
        self.places.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The places the budget has in all.
    #[cfg(test)]
    pub(crate) fn size(&self) -> usize {
        self.size
    }

    /// The places no dial or connection holds now.
    #[cfg(test)]
    pub(crate) fn free(&self) -> usize {
        self.places().free
    }

    /// The dials that waited the whole wait and found no place, since the budget was made.
    #[cfg(test)]
    pub(crate) fn gave_up(&self) -> u64 {
        self.gave_up.load(Ordering::Relaxed)
    }

    /// The give-ups the log has not said yet.
    #[cfg(test)]
    pub(crate) fn unsaid(&self) -> u64 {
        self.unsaid.load(Ordering::Relaxed)
    }

    /// Takes a place for `walk`, waiting for one at most `wait` (not at all when it is zero). A dial
    /// dropped while it waits leaves the queue.
    async fn take_place(
        self: &Arc<Self>,
        walk: &Arc<Walk>,
        wait: Duration,
    ) -> Result<Place, DhtDialError> {
        let (_in_queue, granted) = {
            let mut places = self.places();
            if places.free > 0 {
                places.take_for(walk);
                return Ok(Place {
                    budget: Arc::clone(self),
                    walk: Arc::clone(walk),
                });
            }
            let ticket = places.next_ticket;
            places.next_ticket += 1;
            let (grant, granted) = oneshot::channel();
            if !wait.is_zero() {
                places.waiting.push(Waiting {
                    ticket,
                    walk: Arc::clone(walk),
                    granted: grant,
                });
            }
            let in_queue = InQueue {
                budget: self,
                ticket,
            };
            (in_queue, granted)
        };
        let place = if wait.is_zero() {
            None
        } else {
            tokio::time::timeout(wait, granted)
                .await
                .ok()
                .and_then(Result::ok)
        };
        place.ok_or_else(|| {
            self.note_give_up(wait);
            DhtDialError::NoSocketFree {
                waited: wait,
                size: self.size,
            }
        })
    }

    /// Counts a dial that gave up, and says so in the log when `give_ups_are_due` allows it. The
    /// line names no peer, address, key or CID.
    fn note_give_up(&self, wait: Duration) {
        self.gave_up.fetch_add(1, Ordering::Relaxed);
        self.unsaid.fetch_add(1, Ordering::Relaxed);
        let mut last_said = self
            .last_said
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let unsaid = self.unsaid.load(Ordering::Relaxed);
        if give_ups_are_due(unsaid, last_said.map(|at| at.elapsed())) {
            self.unsaid.fetch_sub(unsaid, Ordering::Relaxed);
            *last_said = Some(Instant::now());
            tracing::warn!(
                phase = "dht_sockets_spent",
                gave_up = unsaid,
                wait_ms = wait.as_millis() as u64,
                sockets = self.size,
                "DHT dials gave up waiting for a free socket"
            );
        }
    }
}

/// Whether the log says now that dials gave up: `unsaid` of them since the last line, which was
/// `since_last_line` ago (`None` when there has been none).
pub(crate) fn give_ups_are_due(unsaid: u64, since_last_line: Option<Duration>) -> bool {
    unsaid > 0 && since_last_line.is_none_or(|since| since >= GIVE_UP_LINE_EVERY)
}

/// The TCP transport of a DHT walk's swarm (a clone is the same walk's), with Noise and yamux over it, every dial of which holds
/// a place of the budget from before its socket exists until the connection is gone. It never
/// listens. An address the TCP transport does not dial is refused by `dial` itself, as the
/// transport does, so that the layers around this one (name resolution, relay circuits) try the
/// next transport at once.
#[derive(Clone)]
pub(crate) struct DhtSocketTransport {
    noise: noise::Config,
    yamux: yamux::Config,
    budget: Arc<SocketBudget>,
    walk: Arc<Walk>,
    wait: Duration,
    connection_timeout: Duration,
}

impl DhtSocketTransport {
    /// `wait` is how long a dial waits for a place, and `connection_timeout` how long it has to
    /// connect and complete the handshakes once it holds one.
    pub(crate) fn new(
        noise: noise::Config,
        yamux: yamux::Config,
        budget: Arc<SocketBudget>,
        wait: Duration,
        connection_timeout: Duration,
    ) -> Self {
        Self {
            noise,
            yamux,
            budget,
            walk: Arc::default(),
            wait,
            connection_timeout,
        }
    }
}

impl Transport for DhtSocketTransport {
    type Output = (PeerId, StreamMuxerBox);
    type Error = DhtDialError;
    type ListenerUpgrade = future::Pending<Result<Self::Output, Self::Error>>;
    type Dial = BoxFuture<'static, Result<Self::Output, Self::Error>>;

    fn listen_on(
        &mut self,
        _id: ListenerId,
        addr: Multiaddr,
    ) -> Result<(), TransportError<Self::Error>> {
        Err(TransportError::MultiaddrNotSupported(addr))
    }

    fn remove_listener(&mut self, _id: ListenerId) -> bool {
        false
    }

    fn dial(
        &mut self,
        addr: Multiaddr,
        opts: DialOpts,
    ) -> Result<Self::Dial, TransportError<Self::Error>> {
        if !dials_over_tcp(&addr) {
            return Err(TransportError::MultiaddrNotSupported(addr));
        }
        let (noise, yamux) = (self.noise.clone(), self.yamux.clone());
        let (budget, walk) = (Arc::clone(&self.budget), Arc::clone(&self.walk));
        let (wait, connection_timeout) = (self.wait, self.connection_timeout);
        Ok(Box::pin(async move {
            // A throwaway transport per dial: it never listens, so it keeps nothing between dials.
            dial_with_place(&budget, &walk, wait, connection_timeout, move || {
                let mut transport = tcp::tokio::Transport::new(tcp::Config::default())
                    .upgrade(Version::V1Lazy)
                    .authenticate(noise)
                    .multiplex(yamux);
                transport.dial(addr, opts).map_err(|err| match err {
                    TransportError::MultiaddrNotSupported(_) => io::Error::new(
                        io::ErrorKind::Unsupported,
                        "the address is not dialled over TCP",
                    ),
                    TransportError::Other(err) => io::Error::other(err),
                })
            })
            .await
        }))
    }

    fn poll(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<TransportEvent<Self::ListenerUpgrade, Self::Error>> {
        Poll::Pending
    }
}

/// Takes a place, then makes the dial (`dial` is called only once the place is held: the TCP
/// transport creates its socket when it is called), and bounds it by the connection time, counted
/// from the moment the place is held. The place goes with the muxer the dial returns, and comes
/// back when the muxer is dropped, which is when the connection is gone; a dial that fails, times
/// out or is dropped gives it back at once.
async fn dial_with_place<M, F, E>(
    budget: &Arc<SocketBudget>,
    walk: &Arc<Walk>,
    wait: Duration,
    connection_timeout: Duration,
    dial: impl FnOnce() -> Result<F, io::Error>,
) -> Result<(PeerId, StreamMuxerBox), DhtDialError>
where
    F: Future<Output = Result<(PeerId, M), E>>,
    M: StreamMuxer + Unpin + Send + 'static,
    M::Substream: Send + 'static,
    M::Error: Send + Sync + 'static,
    E: std::error::Error + Send + Sync + 'static,
{
    let place = budget.take_place(walk, wait).await?;
    let dial = dial()?;
    let (peer, muxer) = tokio::time::timeout(connection_timeout, dial)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "timeout has been reached"))?
        .map_err(io::Error::other)?;
    Ok((
        peer,
        StreamMuxerBox::new(PlaceMuxer {
            muxer,
            _place: place,
        }),
    ))
}

/// A muxer that owns the place of its connection, and is otherwise the muxer it wraps.
struct PlaceMuxer<M> {
    muxer: M,
    _place: Place,
}

impl<M: StreamMuxer + Unpin> StreamMuxer for PlaceMuxer<M> {
    type Substream = M::Substream;
    type Error = M::Error;

    fn poll_inbound(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::Substream, Self::Error>> {
        Pin::new(&mut self.get_mut().muxer).poll_inbound(cx)
    }

    fn poll_outbound(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Self::Substream, Self::Error>> {
        Pin::new(&mut self.get_mut().muxer).poll_outbound(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.get_mut().muxer).poll_close(cx)
    }

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<StreamMuxerEvent, Self::Error>> {
        Pin::new(&mut self.get_mut().muxer).poll(cx)
    }
}

/// Whether the TCP transport dials `addr`, read as the transport reads it: from the end, an
/// optional `/p2p/...`, a TCP port, and an IP address that is not the unspecified one, with a port
/// that is not 0; any other protocol in the way is an address it does not dial.
fn dials_over_tcp(addr: &Multiaddr) -> bool {
    let mut addr = addr.clone();
    let mut port = None;
    while let Some(protocol) = addr.pop() {
        match protocol {
            Protocol::Ip4(ip) => return port.is_some_and(|port| port != 0) && !ip.is_unspecified(),
            Protocol::Ip6(ip) => return port.is_some_and(|port| port != 0) && !ip.is_unspecified(),
            Protocol::Tcp(number) => match port {
                Some(_) => return false,
                None => port = Some(number),
            },
            Protocol::P2p(_) => {}
            _ => return false,
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use libp2p::core::transport::PortUse;
    use libp2p::core::Endpoint;
    use libp2p::identity::Keypair;
    use libp2p::swarm::{Swarm, SwarmEvent};
    use libp2p::{ping, tls, SwarmBuilder};
    const LONG: Duration = Duration::from_secs(30);
    /// How long a test lets something that must not happen have to happen.
    const NOTHING_HAPPENS_IN: Duration = Duration::from_millis(400);

    /// A place taken by another walk.
    fn take(budget: &Arc<SocketBudget>) -> Place {
        let walk = Arc::default();
        future::FutureExt::now_or_never(budget.take_place(&walk, Duration::ZERO))
            .unwrap()
            .unwrap()
    }

    fn opts() -> DialOpts {
        DialOpts {
            role: Endpoint::Dialer,
            port_use: PortUse::New,
        }
    }

    fn transport_on(
        budget: &Arc<SocketBudget>,
        wait: Duration,
        connection_timeout: Duration,
    ) -> DhtSocketTransport {
        let keypair = Keypair::generate_ed25519();
        DhtSocketTransport::new(
            noise::Config::new(&keypair).unwrap(),
            yamux::Config::default(),
            Arc::clone(budget),
            wait,
            connection_timeout,
        )
    }

    /// A peer that completes the handshakes, keeps its connections, and counts the TCP connections
    /// it accepted.
    struct Peer {
        addr: Multiaddr,
        accepted: Arc<AtomicUsize>,
        task: tokio::task::JoinHandle<()>,
    }

    async fn spawn_peer() -> Peer {
        let mut swarm = SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                (tls::Config::new, noise::Config::new),
                yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|_| ping::Behaviour::default())
            .unwrap()
            .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(LONG))
            .build();
        let peer_id = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let listen = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let accepted = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&accepted);
        let task = tokio::spawn(async move {
            loop {
                if let SwarmEvent::IncomingConnection { .. } = swarm.select_next_some().await {
                    counted.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        Peer {
            addr: listen.with_p2p(peer_id).unwrap(),
            accepted,
            task,
        }
    }

    /// A peer that accepts TCP connections and never answers on them.
    async fn spawn_silent_peer() -> (Multiaddr, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!(
            "/ip4/127.0.0.1/tcp/{}",
            listener.local_addr().unwrap().port()
        )
        .parse()
        .unwrap();
        let task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        (addr, task)
    }

    /// An address nothing listens on.
    fn closed_port_addr() -> Multiaddr {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        format!("/ip4/127.0.0.1/tcp/{port}").parse().unwrap()
    }

    /// Waits until the budget has `places` free: a connection's place comes back when the task that
    /// owns the connection ends, a moment after the connection is dropped.
    async fn wait_for_free(budget: &SocketBudget, places: usize) {
        for _ in 0..200 {
            if budget.free() == places {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(budget.free(), places, "the places did not come back");
    }

    fn timed_out(err: &DhtDialError) -> bool {
        matches!(err, DhtDialError::Io(err) if err.kind() == io::ErrorKind::TimedOut)
    }

    #[test]
    fn only_the_addresses_the_tcp_transport_dials_are_taken_and_a_refusal_takes_no_place() {
        let peer = PeerId::random();
        let taken = [
            "/ip4/127.0.0.1/tcp/4001".to_string(),
            format!("/ip4/127.0.0.1/tcp/4001/p2p/{peer}"),
            "/ip6/::1/tcp/4001".to_string(),
            format!("/ip6/2001:db8::1/tcp/4001/p2p/{peer}"),
        ];
        let refused = [
            "/ip4/127.0.0.1/udp/4001/quic-v1".to_string(),
            "/ip4/127.0.0.1/udp/4001/webrtc-direct".to_string(),
            "/ip4/127.0.0.1/tcp/4001/ws".to_string(),
            format!("/ip4/127.0.0.1/tcp/4001/tls/ws/p2p/{peer}"),
            "/dns4/example.com/tcp/4001".to_string(),
            "/dnsaddr/bootstrap.example.com".to_string(),
            format!(
                "/ip4/203.0.113.1/tcp/4001/p2p/{peer}/p2p-circuit/p2p/{}",
                PeerId::random()
            ),
            format!("/p2p/{peer}/p2p-circuit"),
            "/ip4/127.0.0.1/tcp/0".to_string(),
            "/ip4/0.0.0.0/tcp/4001".to_string(),
            "/ip4/127.0.0.1".to_string(),
            "/tcp/4001".to_string(),
            String::new(),
        ];
        let budget = Arc::new(SocketBudget::new(3));
        let mut transport = transport_on(&budget, LONG, LONG);
        let mut tcp_transport = tcp::tokio::Transport::new(tcp::Config::default());
        for addr in taken.iter().chain(&refused) {
            let addr: Multiaddr = addr.parse().unwrap();
            let ours = transport.dial(addr.clone(), opts());
            // The transport this one stands in for says the same of every address.
            let theirs = tcp_transport.dial(addr.clone(), opts());
            assert_eq!(ours.is_ok(), theirs.is_ok(), "{addr}");
            assert_eq!(
                budget.free(),
                3,
                "{addr}: a dial takes its place when it first runs"
            );
        }
        for addr in &taken {
            assert!(
                transport.dial(addr.parse().unwrap(), opts()).is_ok(),
                "{addr}"
            );
        }
        for addr in &refused {
            let addr: Multiaddr = addr.parse().unwrap();
            let Err(TransportError::MultiaddrNotSupported(refused)) =
                transport.dial(addr.clone(), opts())
            else {
                panic!("{addr} was not refused as an address this transport does not dial");
            };
            assert_eq!(refused, addr, "the refusal hands the address back");
        }
        assert_eq!(budget.free(), 3);
        assert_eq!(budget.gave_up(), 0);
    }

    #[test]
    fn the_transport_never_listens() {
        let budget = Arc::new(SocketBudget::new(1));
        let mut transport = transport_on(&budget, LONG, LONG);
        let addr: Multiaddr = "/ip4/127.0.0.1/tcp/0".parse().unwrap();
        assert!(matches!(
            transport.listen_on(ListenerId::next(), addr),
            Err(TransportError::MultiaddrNotSupported(_))
        ));
        assert!(!transport.remove_listener(ListenerId::next()));
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(Pin::new(&mut transport).poll(&mut cx).is_pending());
    }

    #[tokio::test]
    async fn the_real_dial_is_made_only_once_its_place_is_held() {
        let budget = Arc::new(SocketBudget::new(2));
        let walk = Arc::default();
        let made = Arc::new(AtomicUsize::new(0));
        // A dial that never completes: it holds its place until it is dropped.
        let dial = |made: &Arc<AtomicUsize>| {
            let made = Arc::clone(made);
            move || {
                made.fetch_add(1, Ordering::SeqCst);
                Ok(future::pending::<io::Result<(PeerId, StreamMuxerBox)>>())
            }
        };
        let mut dials: Vec<_> = (0..3)
            .map(|_| Box::pin(dial_with_place(&budget, &walk, LONG, LONG, dial(&made))))
            .collect();
        for dial in &mut dials {
            assert!(futures::poll!(dial.as_mut()).is_pending());
        }
        assert_eq!(
            made.load(Ordering::SeqCst),
            2,
            "the third dial is not made while it waits"
        );
        assert_eq!(budget.free(), 0);
        drop(dials.remove(0));
        assert!(futures::poll!(dials[1].as_mut()).is_pending());
        assert_eq!(
            made.load(Ordering::SeqCst),
            3,
            "it is made once a place has come back"
        );
        assert_eq!(budget.free(), 0);
        dials.clear();
        assert_eq!(budget.free(), 2);
    }

    #[tokio::test]
    async fn a_third_dial_opens_no_connection_until_a_place_comes_back() {
        let peer = spawn_peer().await;
        let budget = Arc::new(SocketBudget::new(2));
        let mut transport = transport_on(&budget, LONG, LONG);
        let first = transport
            .dial(peer.addr.clone(), opts())
            .unwrap()
            .await
            .unwrap();
        let second = transport
            .dial(peer.addr.clone(), opts())
            .unwrap()
            .await
            .unwrap();
        assert_eq!(peer.accepted.load(Ordering::SeqCst), 2);
        assert_eq!(budget.free(), 0);

        let third = tokio::spawn(transport.dial(peer.addr.clone(), opts()).unwrap());
        tokio::time::sleep(NOTHING_HAPPENS_IN).await;
        assert!(!third.is_finished(), "the third dial waits for a place");
        assert_eq!(
            peer.accepted.load(Ordering::SeqCst),
            2,
            "two connections were opened, not three"
        );

        drop(first);
        let third = tokio::time::timeout(LONG, third)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(peer.accepted.load(Ordering::SeqCst), 3);
        assert_eq!(budget.free(), 0);
        drop((second, third));
        wait_for_free(&budget, 2).await;
        peer.task.abort();
    }

    #[tokio::test]
    async fn dials_wait_in_the_order_they_came() {
        let peer = spawn_peer().await;
        let budget = Arc::new(SocketBudget::new(1));
        let mut transport = transport_on(&budget, LONG, LONG);
        let held = take(&budget);

        // Both have been polled once, so both are in the queue, A first.
        let mut a = transport.dial(peer.addr.clone(), opts()).unwrap();
        let mut b = transport.dial(peer.addr.clone(), opts()).unwrap();
        assert!(futures::poll!(&mut a).is_pending());
        assert!(futures::poll!(&mut b).is_pending());
        let (a, b) = (tokio::spawn(a), tokio::spawn(b));

        drop(held);
        let a = tokio::time::timeout(LONG, a)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::sleep(NOTHING_HAPPENS_IN).await;
        assert!(!b.is_finished(), "B is still waiting: A has the place");
        assert_eq!(peer.accepted.load(Ordering::SeqCst), 1);

        drop(a);
        let b = tokio::time::timeout(LONG, b)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(b);
        wait_for_free(&budget, 1).await;
        peer.task.abort();
    }

    /// Two walks hold everything and queue for more; a third that comes after all their dials has the
    /// next places until it holds as many as they do.
    #[tokio::test]
    async fn a_place_goes_to_the_walk_that_holds_the_fewest() {
        const SIZE: usize = 12;
        let budget = Arc::new(SocketBudget::new(SIZE));
        let walks: [Arc<Walk>; 3] = Default::default();
        let mut held: Vec<Place> = Vec::new();
        for n in 0..SIZE {
            held.push(budget.take_place(&walks[n % 2], LONG).await.unwrap());
        }
        let mut queue = futures::stream::FuturesUnordered::new();
        for walk in [0usize, 1].repeat(10).into_iter().chain([2; 10]) {
            let mut dial = Box::pin(budget.take_place(&walks[walk], LONG));
            assert!(futures::poll!(dial.as_mut()).is_pending());
            queue.push(dial);
        }

        let mut order = Vec::new();
        for _ in 0..6 {
            // The older of the two walks' connections ends.
            drop(held.remove(0));
            let place = queue.next().await.unwrap().unwrap();
            let walk = walks.iter().position(|walk| Arc::ptr_eq(walk, &place.walk));
            order.push(walk.unwrap());
            held.push(place);
        }

        assert_eq!(order[..4], [2, 2, 2, 2], "{order:?}");
        let holds = walks.each_ref().map(|walk| walk.held.load(Ordering::Relaxed));
        assert_eq!(holds, [4, 4, 4], "{order:?}");
        assert_eq!(budget.free(), 0);

        drop(queue);
        assert!(budget.places().waiting.is_empty());
        drop(held);
        assert_eq!(budget.free(), SIZE);
    }

    #[tokio::test]
    async fn a_dial_that_finds_no_place_in_the_wait_fails_and_is_counted() {
        let budget = Arc::new(SocketBudget::new(1));
        let mut transport = transport_on(&budget, Duration::from_millis(100), LONG);
        let held = take(&budget);
        let (addr, silent) = spawn_silent_peer().await;

        let started = Instant::now();
        let err = tokio::time::timeout(LONG, transport.dial(addr, opts()).unwrap())
            .await
            .unwrap()
            .expect_err("no place came free");
        assert!(matches!(err, DhtDialError::NoSocketFree { .. }), "{err}");
        assert!(err.to_string().contains("no socket was free"), "{err}");
        assert!(
            started.elapsed() >= Duration::from_millis(50),
            "it waited for a place before it gave up"
        );
        assert_eq!(budget.gave_up(), 1);
        assert_eq!(budget.free(), 0, "the place somebody else holds stays held");
        drop(held);
        assert_eq!(budget.free(), 1);
        silent.abort();
    }

    #[tokio::test]
    async fn a_dial_with_no_wait_fails_at_once_when_no_place_is_free() {
        let budget = Arc::new(SocketBudget::new(1));
        let mut transport = transport_on(&budget, Duration::ZERO, LONG);
        let held = take(&budget);
        let (addr, silent) = spawn_silent_peer().await;

        let mut dial = transport.dial(addr, opts()).unwrap();
        let Poll::Ready(Err(err)) = futures::poll!(&mut dial) else {
            panic!("the first poll of the dial did not fail");
        };
        assert!(matches!(err, DhtDialError::NoSocketFree { .. }), "{err}");
        assert_eq!(budget.gave_up(), 1);
        drop(held);
        assert_eq!(budget.free(), 1);
        silent.abort();
    }

    #[tokio::test]
    async fn the_connection_time_counts_from_the_moment_the_place_is_held() {
        let (addr, silent) = spawn_silent_peer().await;
        let budget = Arc::new(SocketBudget::new(1));
        let connection_timeout = Duration::from_millis(300);
        let mut transport = transport_on(&budget, LONG, connection_timeout);
        let held = take(&budget);

        let dial = tokio::spawn(transport.dial(addr, opts()).unwrap());
        // Twice the connection time, without a place: a time counted from the call would be over.
        tokio::time::sleep(connection_timeout * 2).await;
        assert!(
            !dial.is_finished(),
            "the wait is not part of the connection time"
        );

        let released = Instant::now();
        drop(held);
        let err = tokio::time::timeout(LONG, dial)
            .await
            .unwrap()
            .unwrap()
            .expect_err("a peer that never answers");
        let after_release = released.elapsed();
        assert!(timed_out(&err), "{err}");
        assert!(
            after_release >= connection_timeout / 2,
            "the dial was given its connection time once it held the place: {after_release:?}"
        );
        assert!(
            after_release <= connection_timeout * 5,
            "and no more than that: {after_release:?}"
        );
        assert_eq!(budget.free(), 1);
        assert_eq!(budget.gave_up(), 0);
        silent.abort();
    }

    #[tokio::test]
    async fn the_place_comes_back_when_the_connection_is_refused() {
        let budget = Arc::new(SocketBudget::new(1));
        let mut transport = transport_on(&budget, LONG, LONG);
        let err = transport
            .dial(closed_port_addr(), opts())
            .unwrap()
            .await
            .expect_err("nothing listens there");
        assert!(matches!(err, DhtDialError::Io(_)), "{err}");
        assert_eq!(budget.free(), 1);
    }

    #[tokio::test]
    async fn a_dial_dropped_while_it_waits_leaves_the_queue() {
        let peer = spawn_peer().await;
        let budget = Arc::new(SocketBudget::new(1));
        let mut transport = transport_on(&budget, LONG, LONG);
        let held = take(&budget);

        let mut a = transport.dial(peer.addr.clone(), opts()).unwrap();
        let mut b = transport.dial(peer.addr.clone(), opts()).unwrap();
        assert!(futures::poll!(&mut a).is_pending());
        assert!(futures::poll!(&mut b).is_pending());
        drop(a);
        let b = tokio::spawn(b);
        drop(held);

        let b = tokio::time::timeout(LONG, b)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(peer.accepted.load(Ordering::SeqCst), 1);
        assert_eq!(budget.free(), 0);
        drop(b);
        wait_for_free(&budget, 1).await;
        peer.task.abort();
    }

    #[tokio::test]
    async fn a_dial_dropped_while_it_connects_gives_its_place_back() {
        let (addr, silent) = spawn_silent_peer().await;
        let budget = Arc::new(SocketBudget::new(1));
        let mut transport = transport_on(&budget, LONG, LONG);

        let mut dial = transport.dial(addr, opts()).unwrap();
        assert!(futures::poll!(&mut dial).is_pending());
        assert_eq!(
            budget.free(),
            0,
            "the dial holds its place while it connects"
        );
        drop(dial);
        assert_eq!(budget.free(), 1);
        silent.abort();
    }

    /// A swarm whose transport is the one under test, on `budget`.
    fn swarm_on(budget: &Arc<SocketBudget>, idle: Duration) -> Swarm<ping::Behaviour> {
        let keypair = Keypair::generate_ed25519();
        let local = keypair.public().to_peer_id();
        let transport = transport_on(budget, LONG, LONG).boxed();
        Swarm::new(
            transport,
            ping::Behaviour::new(ping::Config::new().with_interval(Duration::from_millis(50))),
            local,
            libp2p::swarm::Config::with_executor(|fut| {
                tokio::spawn(fut);
            })
            .with_idle_connection_timeout(idle),
        )
    }

    /// Runs `swarm` until it has dialled `peer`, a ping has been answered over the connection, and
    /// it has reported the connection closed; the place is held in between and given back after.
    async fn connect_ping_and_close(
        swarm: &mut Swarm<ping::Behaviour>,
        budget: &Arc<SocketBudget>,
        peer: &Multiaddr,
    ) {
        swarm.dial(peer.clone()).unwrap();
        let (mut connected, mut pinged) = (false, false);
        let ended = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                match swarm.select_next_some().await {
                    SwarmEvent::ConnectionEstablished { .. } => {
                        connected = true;
                        assert_eq!(
                            budget.free(),
                            budget.size() - 1,
                            "the connection holds a place"
                        );
                    }
                    SwarmEvent::Behaviour(ping::Event { result: Ok(_), .. }) => pinged = true,
                    SwarmEvent::ConnectionClosed { .. } => break,
                    SwarmEvent::OutgoingConnectionError { error, .. } => {
                        panic!("the dial failed: {error}")
                    }
                    _ => {}
                }
            }
        })
        .await;
        assert!(ended.is_ok(), "the connection was never closed");
        assert!(
            connected && pinged,
            "the connection carried a ping: {connected} {pinged}"
        );
        wait_for_free(budget, budget.size()).await;
    }

    #[tokio::test]
    async fn a_swarm_connects_over_it_and_the_place_comes_back_when_the_connection_idles_out() {
        let peer = spawn_peer().await;
        let budget = Arc::new(SocketBudget::new(4));
        let mut swarm = swarm_on(&budget, Duration::from_millis(500));
        assert_eq!(swarm.listeners().count(), 0);
        connect_ping_and_close(&mut swarm, &budget, &peer.addr).await;
        peer.task.abort();
    }

    #[tokio::test]
    async fn the_place_comes_back_when_the_other_side_closes_the_connection() {
        let peer = spawn_peer().await;
        let budget = Arc::new(SocketBudget::new(4));
        let mut swarm = swarm_on(&budget, LONG);
        swarm.dial(peer.addr.clone()).unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let SwarmEvent::ConnectionEstablished { .. } = swarm.select_next_some().await {
                    break;
                }
            }
        })
        .await
        .expect("the connection was made");
        assert_eq!(budget.free(), 3);

        peer.task.abort();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let SwarmEvent::ConnectionClosed { .. } = swarm.select_next_some().await {
                    break;
                }
            }
        })
        .await
        .expect("the other side's close was seen");
        wait_for_free(&budget, 4).await;
    }

    #[tokio::test]
    async fn the_place_comes_back_when_the_swarm_is_dropped() {
        let peer = spawn_peer().await;
        let budget = Arc::new(SocketBudget::new(4));
        let mut swarm = swarm_on(&budget, LONG);
        swarm.dial(peer.addr.clone()).unwrap();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let SwarmEvent::ConnectionEstablished { .. } = swarm.select_next_some().await {
                    break;
                }
            }
        })
        .await
        .expect("the connection was made");
        assert_eq!(budget.free(), 3);

        drop(swarm);
        wait_for_free(&budget, 4).await;
        peer.task.abort();
    }

    #[test]
    fn dials_that_gave_up_are_said_at_most_every_ten_seconds() {
        let second = Duration::from_secs(1);
        assert!(give_ups_are_due(1, None), "the first is said at once");
        assert!(
            !give_ups_are_due(0, None),
            "nothing gave up, nothing is said"
        );
        assert!(!give_ups_are_due(0, Some(second * 60)));
        assert!(
            !give_ups_are_due(3, Some(second)),
            "a line was said a second ago"
        );
        assert!(!give_ups_are_due(3, Some(second * 9)));
        assert!(give_ups_are_due(3, Some(second * 10)));
        assert!(give_ups_are_due(3, Some(second * 60)));
    }

    #[tokio::test]
    async fn the_budget_counts_every_give_up_and_keeps_the_ones_it_did_not_say() {
        let budget = Arc::new(SocketBudget::new(1));
        let walk = Arc::default();
        let held = take(&budget);
        for _ in 0..3 {
            assert!(budget.take_place(&walk, Duration::ZERO).await.is_err());
        }
        assert_eq!(budget.gave_up(), 3);
        assert_eq!(
            budget.unsaid(),
            2,
            "the first was said, the next two wait for their turn"
        );
        drop(held);
        assert!(budget.take_place(&walk, Duration::ZERO).await.is_ok());
    }
}
