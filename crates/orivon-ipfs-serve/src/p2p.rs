//! Serve mode with a libp2p listener: accepts connections, finds out whether the computer can be
//! reached from outside, and announces the CIDs it was asked to provide on the DHT.
//!
//! [`P2pConfig`] is what the node is started with. `P2p` is the state the swarm loop keeps:
//! the addresses the swarm listens on and has confirmed, the reachability AutoNAT reports, the
//! relay reservations ([`Relays`]) and the announcements ([`Provided`]).

use crate::addr::{candidate_from_observed, ipv4_is_public, ipv6_is_public, Observations};
use crate::node::{Behaviour, BehaviourEvent};
use crate::provide::{
    provider_key, AddOutcome, Provided, ProvidingEntry, Reachability, TooMany, MAX_ANNOUNCING,
    REANNOUNCE_EVERY,
};
use crate::punch::{Punch, PunchState, PunchStatus, Verdict, HOLD_RESERVATIONS};
use crate::relay::Relays;
use cid::Cid;
use libp2p::autonat;
use libp2p::kad::{self, PutRecordError, QueryId, QueryResult, Quorum, Record, RecordKey};
use crate::put::{PutSnapshot, PutWatch};
use tokio::sync::{oneshot, watch};
use libp2p::multiaddr::Protocol;
use libp2p::swarm::SwarmEvent;
use libp2p::{identify, Multiaddr, PeerId, Swarm};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

/// Established inbound connections, over all peers.
pub const MAX_INBOUND_CONNECTIONS: u32 = 64;
/// Established connections to one peer, in either direction.
pub const MAX_CONNECTIONS_PER_PEER: u32 = 4;
/// Inbound connections still being set up.
pub const MAX_PENDING_INBOUND: u32 = 32;
/// Established connections this node opened: the peers it keeps, the DHT, the AutoNAT servers.
pub const MAX_OUTBOUND_CONNECTIONS: u32 = 128;
/// A connection with no open stream closes after this, unless its peer is one the node keeps.
pub(crate) const IDLE_CONNECTION_TIMEOUT: Duration = Duration::from_secs(60);
pub(crate) const KAD_QUERY_TIMEOUT: Duration = Duration::from_secs(60);
/// How many peers one DHT query of the serve swarm asks at a time. The default of 3 made the walk of a record put take 14 s; the light
/// client's lookups ask 10 at a time and end in about 9 s.
pub(crate) const KAD_PARALLELISM: usize = 10;
/// How long a peer of a DHT query of the serve swarm may take to answer before the query goes on without it: a walk ends only when every peer it
/// asked has answered or failed, so a peer that never answers held a record put for the default 10 s.
pub(crate) const KAD_PEER_TIMEOUT: Duration = Duration::from_secs(5);
/// How often the routing table is filled again. One walk costs about 1,100 connections and 7 MiB
/// received over five minutes, so ten minutes between walks kept the node busy half of the time.
const KAD_BOOTSTRAP_EVERY: Duration = Duration::from_secs(60 * 60);
/// Peers that serve AutoNAT v1, remembered so a probe has someone to ask after the connections
/// the DHT opened have closed.
const MAX_AUTONAT_SERVERS: usize = 16;
const AUTONAT_V1_PROTOCOL: &str = "/libp2p/autonat/1.0.0";
/// Different peers that must report the same address before AutoNAT is asked about it.
const MIN_OBSERVATIONS: usize = 2;

/// The DHT the node announces on.
#[derive(Debug, Clone)]
pub struct DhtConfig {
    /// `<address>/p2p/<peer id>` of the peers the DHT starts from.
    pub bootstrap: Vec<String>,
}

/// What a serve node needs beyond dialing out, to be reached and to announce.
#[derive(Debug, Clone)]
pub struct P2pConfig {
    /// TCP port the swarm listens on, on every IPv4 and IPv6 interface. 0 means no listener: the
    /// node opens connections only, and a peer reaches it through a relay's reservation, so a relay
    /// must be named.
    pub port: u16,
    /// A DHT client and reachability detection; without it the node accepts connections and
    /// announces nothing.
    pub dht: Option<DhtConfig>,
    /// Circuit relays to hold a reservation on, each `<address>/p2p/<relay id>`. While one holds
    /// a reservation the node announces its circuit address, whatever AutoNAT says.
    pub relays: Vec<String>,
    pub reannounce_every: Duration,
    /// Different peers that must report an address before AutoNAT tests it.
    pub min_observations: usize,
    pub autonat: autonat::v1::Config,
    /// Treats the loopback address as confirmed and the node as public, with no AutoNAT. For tests.
    pub assume_public: bool,
    /// The local TCP port every connection the node opens leaves from, so that what a relay sees
    /// of the node is one address a visitor can be told to dial. Names the node as one that
    /// punches: it looks for relays by the hop protocol they advertise, holds reservations on two
    /// of them, and speaks DCUtR. Not combined with a listener (`port` is 0).
    pub punch_port: Option<u16>,
    /// The node only dials out: no listener (`port` is 0), no relay and no punching, so nothing
    /// reaches it and nothing is announced. It is for a DHT client that puts and reads records,
    /// which needs no way to be reached.
    pub dial_only: bool,
}

impl P2pConfig {
    pub fn new(port: u16) -> Self {
        Self {
            port,
            dht: None,
            relays: Vec::new(),
            reannounce_every: REANNOUNCE_EVERY,
            min_observations: MIN_OBSERVATIONS,
            autonat: autonat::v1::Config {
                boot_delay: Duration::from_secs(10),
                retry_interval: Duration::from_secs(60),
                refresh_interval: Duration::from_secs(5 * 60),
                // This node asks others to test it and never tests anyone.
                throttle_clients_global_max: 0,
                ..autonat::v1::Config::default()
            },
            assume_public: false,
            punch_port: None,
            dial_only: false,
        }
    }

    /// A node that only dials out, on the DHT of `bootstrap`: the configuration of a node that
    /// puts records and has no way to be reached.
    pub fn dialing(bootstrap: Vec<String>) -> Self {
        let mut config = Self::new(0).with_dht(bootstrap);
        config.dial_only = true;
        config
    }

    pub fn with_punch_port(mut self, port: u16) -> Self {
        self.punch_port = Some(port);
        self
    }

    pub fn with_dht(mut self, bootstrap: Vec<String>) -> Self {
        self.dht = Some(DhtConfig { bootstrap });
        self
    }

    pub fn with_relays(mut self, relays: Vec<String>) -> Self {
        self.relays = relays;
        self
    }

    pub fn with_assume_public(mut self) -> Self {
        self.assume_public = true;
        self
    }

    /// The value of the `x-orivon-node-features` header.
    pub fn features(&self) -> &'static str {
        match (
            self.dht.is_some(),
            !self.relays.is_empty(),
            self.punch_port.is_some(),
        ) {
            (false, false, false) => "serve,listen",
            (true, false, false) => "serve,listen,provide",
            (false, true, false) => "serve,listen,relay",
            (true, true, false) => "serve,listen,provide,relay",
            (false, false, true) => "serve,listen,punch",
            (true, false, true) => "serve,listen,provide,punch",
            (false, true, true) => "serve,listen,relay,punch",
            (true, true, true) => "serve,listen,provide,relay,punch",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProvideError {
    #[error("the node was not started with a listener")]
    NotEnabled,
    #[error("the node has no DHT to announce on")]
    NoDht,
    #[error("already announcing the most CIDs allowed")]
    TooMany,
    #[error("the node stopped")]
    Stopped,
    #[error("the DHT could not take the record: {0}")]
    Failed(String),
}

impl From<TooMany> for ProvideError {
    fn from(_: TooMany) -> Self {
        ProvideError::TooMany
    }
}

/// What `GET /status` reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatus {
    pub peer: PeerId,
    pub listen: Vec<Multiaddr>,
    pub external: Vec<Multiaddr>,
    /// The circuit addresses relays hold a reservation for, each
    /// `<relay address>/p2p/<relay id>/p2p-circuit/p2p/<peer>`: complete, so a peer can dial it.
    pub relays: Vec<Multiaddr>,
    pub reachability: Reachability,
    pub providing: Vec<ProvidingEntry>,
    /// What hole punching has found; `None` on a node that was not started to punch.
    pub punch: Option<PunchStatus>,
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_millis() as u64)
        .unwrap_or(0)
}

/// `<address>/p2p/<peer id>` as the pair a routing table is given.
pub(crate) fn split_p2p(text: &str) -> Option<(PeerId, Multiaddr)> {
    let mut addr: Multiaddr = text.parse().ok()?;
    match addr.pop()? {
        Protocol::P2p(peer) => Some((peer, addr)),
        _ => None,
    }
}

/// The address a node told to assume it is reachable gives out: its loopback address.
pub(crate) fn assumed_address(port: u16) -> Multiaddr {
    format!("/ip4/127.0.0.1/tcp/{port}")
        .parse()
        .expect("an external address")
}

/// `addr` without a trailing `/p2p/<peer id>`, which AutoNAT adds to the address it confirms.
pub(crate) fn without_peer(addr: &Multiaddr) -> Multiaddr {
    let mut addr = addr.clone();
    if matches!(addr.iter().last(), Some(Protocol::P2p(_))) {
        addr.pop();
    }
    addr
}

/// Tells the DHT behaviour to stop announcing each of `cids`.
fn stop_providing(swarm: &mut Swarm<Behaviour>, cids: &[Cid]) {
    if let Some(kad) = swarm.behaviour_mut().kad.as_mut() {
        for cid in cids {
            kad.stop_providing(&RecordKey::new(&provider_key(cid)));
        }
    }
}

/// What AutoNAT's status means for announcing. Public needs an address AutoNAT confirmed, since
/// that is the address the provider record carries.
fn verdict(
    assume_public: bool,
    nat: Option<&autonat::v1::NatStatus>,
    has_confirmed_address: bool,
) -> Reachability {
    if assume_public {
        return Reachability::Public;
    }
    match nat {
        Some(autonat::v1::NatStatus::Public(_)) if has_confirmed_address => Reachability::Public,
        Some(autonat::v1::NatStatus::Private) => Reachability::Private,
        _ => Reachability::Unknown,
    }
}

pub(crate) fn is_circuit(addr: &Multiaddr) -> bool {
    addr.iter().any(|part| matches!(part, Protocol::P2pCircuit))
}

/// An address worth giving the routing table: a bare TCP address on a public IP (or any IP when
/// local addresses are allowed). Names and other transports are left to the peers that use them.
fn routable(addr: &Multiaddr, allow_local: bool) -> bool {
    let parts: Vec<Protocol> = addr.iter().collect();
    let [ip, Protocol::Tcp(_)] = parts.as_slice() else {
        return false;
    };
    match ip {
        Protocol::Ip4(ip) => allow_local || ipv4_is_public(*ip),
        Protocol::Ip6(ip) => allow_local || ipv6_is_public(*ip),
        _ => false,
    }
}

pub(crate) struct P2p {
    port: u16,
    allow_local: bool,
    assume_public: bool,
    dht: bool,
    /// The addresses given to `listen_on`, reported while the swarm has named no interface.
    wildcard: Vec<Multiaddr>,
    listen: BTreeSet<Multiaddr>,
    external: BTreeSet<Multiaddr>,
    reachability: Reachability,
    provided: Provided,
    announcing: HashMap<QueryId, Cid>,
    /// Records being stored on the DHT, each with the channel its caller watches.
    puts: HashMap<QueryId, PutRun>,
    observations: Observations,
    autonat_servers: HashSet<PeerId>,
    relays: Relays,
    next_bootstrap: Instant,
    /// When this swarm was made, and how many of `ROUTING_MARKS` its routing table has reached,
    /// so that the time a node takes to find its first peers is in its log.
    born: Instant,
    routing_marked: usize,
    punch: Option<Punch>,
    /// The state hole punching was last logged in.
    punch_logged: PunchState,
}

/// The sizes of the routing table that are logged, once each, with the time it took to reach them.
const ROUTING_MARKS: [usize; 3] = [1, 10, 50];

/// A put in progress, and what its caller has been told.
struct PutRun {
    key: RecordKey,
    progress: watch::Sender<PutSnapshot>,
    started: Instant,
    /// Whether the walk to the closest peers has ended and the sending has begun.
    sending: bool,
}

impl P2p {
    pub(crate) fn new(
        config: &P2pConfig,
        allow_local: bool,
        wildcard: Vec<Multiaddr>,
        relays: Vec<(PeerId, Multiaddr)>,
        now: Instant,
    ) -> Self {
        let mut provided = Provided::new(config.reannounce_every);
        let reachability = if config.assume_public {
            Reachability::Public
        } else {
            Reachability::Unknown
        };
        provided.set_reachability(reachability, now);
        Self {
            port: config.port,
            allow_local,
            assume_public: config.assume_public,
            dht: config.dht.is_some(),
            wildcard,
            listen: BTreeSet::new(),
            external: if config.assume_public && config.port != 0 {
                BTreeSet::from([assumed_address(config.port)])
            } else {
                BTreeSet::new()
            },
            reachability,
            provided,
            announcing: HashMap::new(),
            puts: HashMap::new(),
            observations: Observations::new(config.min_observations),
            autonat_servers: HashSet::new(),
            relays: Relays::new(relays, now),
            next_bootstrap: now + KAD_BOOTSTRAP_EVERY,
            born: now,
            routing_marked: 0,
            punch: config.punch_port.map(|_| Punch::new(now)),
            punch_logged: PunchState::Off,
        }
    }

    /// Asks every relay for a reservation. Without it the first ask waits for the next tick.
    pub(crate) fn listen_relays(&mut self, swarm: &mut Swarm<Behaviour>, now: Instant) {
        self.ask_relays(swarm, now);
    }

    /// Asks the relays the person named, and, when the node punches and holds fewer reservations
    /// than it wants, the next relay found by the hop protocol, one at a time.
    fn ask_relays(&mut self, swarm: &mut Swarm<Behaviour>, now: Instant) {
        if let Some(punch) = self.punch.as_mut() {
            for peer in punch.pool.expired(now) {
                tracing::debug!(%peer, "a relay did not answer, giving it up");
                if self.relays.cancel_discovered(swarm, &peer) {
                    punch.pool.ended(&peer, now);
                }
            }
            if self.relays.held_count() < HOLD_RESERVATIONS {
                if let Some((peer, listen)) = punch.pool.take_next(now) {
                    tracing::info!(%peer, "asking a relay found by its hop protocol for a reservation");
                    self.relays.add_discovered(peer, listen, now);
                }
            }
        }
        let failed = self.relays.listen(swarm, now);
        if let Some(punch) = self.punch.as_mut() {
            for peer in failed {
                punch.pool.ended(&peer, now);
            }
        }
        self.log_punch_state(now);
    }

    /// Gives the hole-punch behaviour the address the relays agree on, and takes it away when they
    /// stop agreeing: a visitor is told that address or none.
    fn sync_candidate(&mut self, swarm: &mut Swarm<Behaviour>, now: Instant) {
        let Some(punch) = self.punch.as_mut() else {
            return;
        };
        let wanted = match punch.verdict(now) {
            Verdict::Candidate(addr) => Some(addr),
            _ => None,
        };
        if wanted == punch.named {
            return;
        }
        if let Some(dcutr) = swarm.behaviour_mut().dcutr.as_mut() {
            dcutr.clear_candidates();
            if let Some(addr) = &wanted {
                dcutr.add_candidate(addr.clone());
            }
        }
        match &wanted {
            Some(candidate) => tracing::info!(%candidate, "hole punch: the relays agree on the address visitors are told"),
            None => tracing::info!("hole punch: the relays no longer agree on an address, visitors are told none"),
        }
        punch.named = wanted;
    }

    fn log_punch_state(&mut self, now: Instant) {
        let Some(punch) = self.punch.as_ref() else {
            return;
        };
        let state = punch.state(self.relays.held_count(), now);
        if state != self.punch_logged {
            tracing::info!(from = self.punch_logged.as_str(), to = state.as_str(), "hole punch");
            self.punch_logged = state;
        }
    }

    /// Announces `cid` and, listed under it, `members`; returns how many members fit.
    pub(crate) fn provide(
        &mut self,
        swarm: &mut Swarm<Behaviour>,
        cid: Cid,
        members: &[Cid],
        now: Instant,
    ) -> Result<(AddOutcome, usize), ProvideError> {
        if !self.dht {
            return Err(ProvideError::NoDht);
        }
        let added = self.provided.add_tree(cid, members, now)?;
        stop_providing(swarm, &added.dropped);
        Ok((added.outcome, added.listed))
    }

    pub(crate) fn unprovide(
        &mut self,
        swarm: &mut Swarm<Behaviour>,
        cid: &Cid,
        now: Instant,
    ) -> bool {
        let removed = self.provided.remove(cid, now);
        stop_providing(swarm, &removed.dropped);
        removed.was_named
    }

    /// Starts storing a record on the peers closest to its key, and hands the caller what to watch:
    /// how many peers took it so far, and when the put is over. The count at the end is the count
    /// of peers that took it; none is 0, not an error. Needs no reachability: the node only asks.
    pub(crate) fn put_record(
        &mut self,
        swarm: &mut Swarm<Behaviour>,
        key: Vec<u8>,
        value: Vec<u8>,
        respond: oneshot::Sender<Result<PutWatch, ProvideError>>,
    ) {
        if !self.dht {
            let _ = respond.send(Err(ProvideError::NoDht));
            return;
        }
        let Some(kad) = swarm.behaviour_mut().kad.as_mut() else {
            let _ = respond.send(Err(ProvideError::NoDht));
            return;
        };
        let key = RecordKey::new(&key);
        match kad.put_record(Record::new(key.clone(), value), Quorum::All) {
            Ok(query) => {
                let (progress, watch) = watch::channel(PutSnapshot::default());
                tracing::info!(phase = "ipns_put_start", "record put started");
                self.puts.insert(
                    query,
                    PutRun {
                        key,
                        progress,
                        started: Instant::now(),
                        sending: false,
                    },
                );
                let _ = respond.send(Ok(watch));
            }
            Err(err) => {
                let _ = respond.send(Err(ProvideError::Failed(err.to_string())));
            }
        }
    }

    /// Tells every watcher how many peers hold the record it is putting. Cheap when nothing is
    /// being put, so it runs at every swarm event and tick.
    pub(crate) fn poll_puts(&mut self, swarm: &mut Swarm<Behaviour>) {
        if self.puts.is_empty() {
            return;
        }
        let Some(kad) = swarm.behaviour_mut().kad.as_mut() else {
            return;
        };
        for (query, run) in self.puts.iter_mut() {
            if !run.sending && kad.put_record_sending(query) {
                run.sending = true;
                tracing::info!(
                    phase = "ipns_put_walk",
                    ms = run.started.elapsed().as_millis() as u64,
                    "the peers closest to the record were found"
                );
            }
            let Some(peers) = kad.put_record_successes(query) else {
                continue;
            };
            let first = run.progress.borrow().peers == 0 && peers > 0;
            if run.progress.send_if_modified(|snapshot| {
                if snapshot.peers == peers {
                    return false;
                }
                snapshot.peers = peers;
                true
            }) && first
            {
                tracing::info!(
                    phase = "ipns_put_first_peer",
                    ms = run.started.elapsed().as_millis() as u64,
                    "the first peer took the record"
                );
            }
        }
    }

    pub(crate) fn status(&self, peer: PeerId) -> NodeStatus {
        let listen = if self.listen.is_empty() {
            self.wildcard.clone()
        } else {
            self.listen.iter().cloned().collect()
        };
        NodeStatus {
            peer,
            listen,
            external: self
                .external
                .iter()
                .map(without_peer)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect(),
            relays: self.relays.held(),
            reachability: self.reachability,
            providing: self.provided.snapshot(),
            punch: self.punch.as_ref().map(|punch| {
                punch.status(self.relays.held_count(), Instant::now())
            }),
        }
    }

    pub(crate) fn on_event(
        &mut self,
        swarm: &mut Swarm<Behaviour>,
        event: &SwarmEvent<BehaviourEvent>,
        now: Instant,
    ) {
        self.poll_puts(swarm);
        match event {
            SwarmEvent::NewListenAddr {
                listener_id,
                address,
            } => {
                // A reservation's circuit address is reported in `relays`, not as a place the
                // swarm listens.
                if self.relays.owns(*listener_id) {
                    tracing::debug!(%address, "relay listener address");
                } else {
                    tracing::debug!(%address, "listening");
                    self.listen.insert(address.clone());
                }
            }
            SwarmEvent::ExpiredListenAddr { address, .. } => {
                self.listen.remove(address);
            }
            SwarmEvent::ListenerError { error, .. } => {
                tracing::warn!(%error, "listener error");
            }
            SwarmEvent::ListenerClosed {
                listener_id,
                addresses,
                reason,
            } => {
                if let Some(discovered) = self.relays.closed(swarm, *listener_id, reason, now) {
                    if let (Some(punch), Some(peer)) = (self.punch.as_mut(), discovered) {
                        punch.pool.ended(&peer, now);
                    }
                    self.sync_relayed(now);
                    return;
                }
                tracing::warn!(?addresses, ?reason, "listener closed");
                for address in addresses {
                    self.listen.remove(address);
                }
            }
            SwarmEvent::ExternalAddrConfirmed { address } if is_circuit(address) => {
                if self.relays.confirmed(address, now) {
                    tracing::info!(%address, "relay reservation accepted");
                    if let (Some(punch), Some(peer)) =
                        (self.punch.as_mut(), self.relays.discovered_peer(address))
                    {
                        punch.pool.reserved(&peer, now);
                    }
                    self.sync_relayed(now);
                    self.provided.address_added(now);
                }
            }
            SwarmEvent::ExternalAddrExpired { address } if is_circuit(address) => {
                if self.relays.expired(address) {
                    tracing::info!(%address, "relay reservation ended");
                    self.sync_relayed(now);
                }
            }
            SwarmEvent::ExternalAddrConfirmed { address } => {
                tracing::info!(%address, "external address confirmed");
                if self.external.insert(address.clone()) {
                    self.provided.address_added(now);
                }
                self.sync_reachability(swarm, now);
            }
            SwarmEvent::ExternalAddrExpired { address } => {
                self.external.remove(address);
            }
            SwarmEvent::ConnectionEstablished {
                connection_id,
                endpoint,
                ..
            } => {
                if let Some(punch) = self.punch.as_mut() {
                    punch.connection_opened(
                        *connection_id,
                        endpoint.is_dialer() && !endpoint.is_relayed(),
                    );
                }
            }
            SwarmEvent::ConnectionClosed { connection_id, .. } => {
                if let Some(punch) = self.punch.as_mut() {
                    punch.connection_closed(connection_id);
                }
            }
            SwarmEvent::Behaviour(BehaviourEvent::Dcutr(event)) => {
                if let Some(punch) = self.punch.as_mut() {
                    match &event.result {
                        Ok(connection) => {
                            punch.punched += 1;
                            tracing::info!(peer = %event.remote_peer_id, ?connection, "hole punch: direct connection opened");
                        }
                        Err(err) => {
                            punch.failed += 1;
                            tracing::info!(peer = %event.remote_peer_id, %err, "hole punch: failed");
                        }
                    }
                }
            }
            SwarmEvent::Behaviour(BehaviourEvent::Identify(identify::Event::Received {
                peer_id,
                connection_id,
                info,
            })) => {
                self.on_identify(swarm, *peer_id, info);
                if let Some(punch) = self.punch.as_mut() {
                    let named = self.relays.names_peer(peer_id);
                    punch.on_identify(*peer_id, *connection_id, info, named, self.allow_local, now);
                    self.sync_candidate(swarm, now);
                }
            }
            SwarmEvent::Behaviour(BehaviourEvent::Kad(event)) => self.on_kad(swarm, event, now),
            SwarmEvent::Behaviour(BehaviourEvent::Autonat(event)) => {
                tracing::debug!(?event, "autonat");
                self.sync_reachability(swarm, now);
            }
            _ => {}
        }
    }

    fn on_identify(&mut self, swarm: &mut Swarm<Behaviour>, peer: PeerId, info: &identify::Info) {
        let behaviour = swarm.behaviour_mut();
        if let Some(autonat) = behaviour.autonat.as_mut() {
            if self.autonat_servers.len() < MAX_AUTONAT_SERVERS
                && info
                    .protocols
                    .iter()
                    .any(|protocol| protocol.as_ref() == AUTONAT_V1_PROTOCOL)
                && !self.autonat_servers.contains(&peer)
            {
                if let Some(addr) = info
                    .listen_addrs
                    .iter()
                    .find(|addr| routable(addr, self.allow_local))
                {
                    self.autonat_servers.insert(peer);
                    autonat.add_server(peer, Some(addr.clone()));
                }
            }
            if let Some(candidate) =
                candidate_from_observed(&info.observed_addr, self.port, self.allow_local)
            {
                if self.observations.report(peer, candidate.clone()) {
                    tracing::debug!(%candidate, "asking AutoNAT about an address");
                    autonat.probe_address(candidate);
                }
            }
        }
        if let Some(kad) = behaviour.kad.as_mut() {
            if info.protocols.contains(&kad::PROTOCOL_NAME) {
                for addr in &info.listen_addrs {
                    if routable(addr, self.allow_local) {
                        kad.add_address(&peer, addr.clone());
                    }
                }
            }
        }
    }

    fn on_kad(&mut self, swarm: &mut Swarm<Behaviour>, event: &kad::Event, now: Instant) {
        if matches!(event, kad::Event::RoutingUpdated { .. }) && self.routing_marked < ROUTING_MARKS.len() {
            if let Some(kad) = swarm.behaviour_mut().kad.as_mut() {
                let peers: usize = kad.kbuckets().map(|bucket| bucket.num_entries()).sum();
                while self.routing_marked < ROUTING_MARKS.len() && peers >= ROUTING_MARKS[self.routing_marked] {
                    tracing::info!(
                        phase = "dht_routing_peers",
                        peers = ROUTING_MARKS[self.routing_marked],
                        ms = now.duration_since(self.born).as_millis() as u64,
                        "the routing table reached this many peers"
                    );
                    self.routing_marked += 1;
                }
            }
            return;
        }
        if let kad::Event::OutboundQueryProgressed {
            id,
            result: QueryResult::PutRecord(result),
            ..
        } = event
        {
            if let Some(run) = self.puts.remove(id) {
                let stored = match result {
                    Ok(_) => kad::K_VALUE.get(),
                    Err(PutRecordError::QuorumFailed { success, .. })
                    | Err(PutRecordError::Timeout { success, .. }) => success.len(),
                };
                // The copy kept for the query is not ours to hold: the node decides when a
                // record is sent again.
                if let Some(kad) = swarm.behaviour_mut().kad.as_mut() {
                    kad.remove_record(&run.key);
                }
                tracing::info!(
                    phase = "ipns_put_done",
                    peers = stored,
                    ms = run.started.elapsed().as_millis() as u64,
                    "record put ended"
                );
                run.progress.send_replace(PutSnapshot {
                    peers: stored,
                    done: true,
                });
            }
            return;
        }
        let kad::Event::OutboundQueryProgressed {
            id,
            result: QueryResult::StartProviding(result),
            stats,
            ..
        } = event
        else {
            return;
        };
        let Some(cid) = self.announcing.remove(id) else {
            return;
        };
        match result {
            Ok(_) if stats.num_successes() > 0 => {
                tracing::info!(%cid, peers = stats.num_successes(), "announced");
                self.provided.announced(&cid, now, unix_ms());
            }
            other => {
                tracing::info!(%cid, result = ?other, "announcement reached no peer");
                self.provided.failed(&cid, now);
            }
        }
    }

    /// Tells the announcements whether a relay holds a reservation: a circuit address works for
    /// a peer whatever AutoNAT says about a direct connection.
    fn sync_relayed(&mut self, now: Instant) {
        self.provided.set_relayed(self.relays.active(), now);
    }

    /// Takes AutoNAT's verdict as the node's reachability. A private verdict drops the addresses it
    /// had confirmed, so nothing is announced that no one can reach.
    fn sync_reachability(&mut self, swarm: &mut Swarm<Behaviour>, now: Instant) {
        let nat = swarm
            .behaviour()
            .autonat
            .as_ref()
            .map(|autonat| autonat.nat_status());
        let verdict = verdict(self.assume_public, nat.as_ref(), !self.external.is_empty());
        if verdict == self.reachability {
            return;
        }
        tracing::info!(
            from = self.reachability.as_str(),
            to = verdict.as_str(),
            "reachability"
        );
        self.reachability = verdict;
        if verdict == Reachability::Private {
            for address in std::mem::take(&mut self.external) {
                swarm.remove_external_address(&address);
            }
        }
        self.provided.set_reachability(verdict, now);
    }

    /// Once a second: starts the announcements that are due and refreshes the routing table.
    pub(crate) fn tick(&mut self, swarm: &mut Swarm<Behaviour>, now: Instant) {
        self.poll_puts(swarm);
        self.ask_relays(swarm, now);
        self.sync_reachability(swarm, now);
        if !self.dht {
            return;
        }
        let room = MAX_ANNOUNCING.saturating_sub(self.provided.announcing());
        for cid in self.provided.take_due(now, room) {
            let started = swarm
                .behaviour_mut()
                .kad
                .as_mut()
                .map(|kad| kad.start_providing(RecordKey::new(&provider_key(&cid))));
            match started {
                Some(Ok(query)) => {
                    self.announcing.insert(query, cid);
                }
                other => {
                    tracing::warn!(%cid, result = ?other.map(|r| r.map(|_| ())), "announcement not started");
                    self.provided.failed(&cid, now);
                }
            }
        }
        if now >= self.next_bootstrap {
            self.next_bootstrap = now + KAD_BOOTSTRAP_EVERY;
            if let Some(kad) = swarm.behaviour_mut().kad.as_mut() {
                let _ = kad.bootstrap();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bootstrap_address_splits_into_peer_and_address() {
        let (peer, addr) = split_p2p(
            "/dnsaddr/bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
        )
        .unwrap();
        assert_eq!(addr.to_string(), "/dnsaddr/bootstrap.libp2p.io");
        assert_eq!(
            peer.to_string(),
            "QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN"
        );
        assert!(split_p2p("/ip4/1.2.3.4/tcp/4001").is_none());
        assert!(split_p2p("garbage").is_none());
    }

    #[test]
    fn only_plain_public_tcp_addresses_reach_the_routing_table() {
        let addr = |text: &str| -> Multiaddr { text.parse().unwrap() };
        assert!(routable(&addr("/ip4/93.184.216.34/tcp/4001"), false));
        assert!(routable(
            &addr("/ip6/2606:2800:220:1:248:1893:25c8:1946/tcp/4001"),
            false
        ));
        for text in [
            "/ip4/10.0.0.1/tcp/4001",
            "/ip4/127.0.0.1/tcp/4001",
            "/ip4/93.184.216.34/udp/4001/quic-v1",
            "/ip4/93.184.216.34/tcp/4001/tls/ws",
            "/dns4/example.com/tcp/4001",
        ] {
            assert!(!routable(&addr(text), false), "{text}");
        }
        assert!(routable(&addr("/ip4/127.0.0.1/tcp/4001"), true));
    }

    #[test]
    fn reachability_follows_autonat_and_needs_a_confirmed_address_to_be_public() {
        use autonat::v1::NatStatus;
        let public = NatStatus::Public("/ip4/93.184.216.34/tcp/4801".parse().unwrap());
        assert_eq!(verdict(false, Some(&public), true), Reachability::Public);
        assert_eq!(verdict(false, Some(&public), false), Reachability::Unknown);
        assert_eq!(
            verdict(false, Some(&NatStatus::Private), true),
            Reachability::Private
        );
        assert_eq!(
            verdict(false, Some(&NatStatus::Private), false),
            Reachability::Private
        );
        assert_eq!(
            verdict(false, Some(&NatStatus::Unknown), true),
            Reachability::Unknown
        );
        assert_eq!(verdict(false, None, true), Reachability::Unknown);
        assert_eq!(verdict(true, None, false), Reachability::Public);
        assert_eq!(
            verdict(true, Some(&NatStatus::Private), false),
            Reachability::Public
        );
    }

    #[test]
    fn a_confirmed_address_is_reported_without_the_peer_id() {
        let peer = "/p2p/12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP";
        let with: Multiaddr = format!("/ip4/93.184.216.34/tcp/4801{peer}")
            .parse()
            .unwrap();
        let bare: Multiaddr = "/ip4/93.184.216.34/tcp/4801".parse().unwrap();
        assert_eq!(without_peer(&with), bare);
        assert_eq!(without_peer(&bare), bare);
    }

    #[test]
    fn the_features_name_what_the_node_can_do() {
        assert_eq!(P2pConfig::new(4801).features(), "serve,listen");
        assert_eq!(
            P2pConfig::new(4801).with_dht(vec![]).features(),
            "serve,listen,provide"
        );
    }

    #[test]
    fn a_relay_adds_its_feature_after_the_others() {
        let relay = vec!["/ip4/93.184.216.34/tcp/4001/p2p/x".to_string()];
        assert_eq!(
            P2pConfig::new(4801).with_relays(relay.clone()).features(),
            "serve,listen,relay"
        );
        assert_eq!(
            P2pConfig::new(4801)
                .with_dht(vec![])
                .with_relays(relay)
                .features(),
            "serve,listen,provide,relay"
        );
        assert_eq!(P2pConfig::new(4801).with_relays(vec![]).features(), "serve,listen");
    }

    #[test]
    fn this_node_never_tests_other_peers() {
        assert_eq!(P2pConfig::new(4801).autonat.throttle_clients_global_max, 0);
    }
}
