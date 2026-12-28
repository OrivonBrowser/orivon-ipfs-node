//! Hole punching for a node with no listener: it finds relays to be introduced by, works out the
//! address a visitor can dial, and says in a word whether a punch can work.
//!
//! The node dials from one local port (`--punch-port`), so what a relay sees of it is the address
//! the router gives that port. Relays are found by the hop protocol they advertise. Two of them
//! that see the same address agree on a candidate for the hole punch; relays that see different
//! ones mean the router gives a new port to each destination (a symmetric NAT) and a punch has
//! nothing to name.

use libp2p::identify;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::ConnectionId;
use libp2p::{Multiaddr, PeerId};
use std::collections::{HashMap, HashSet};
use std::net::Ipv4Addr;
use std::time::Duration;
use tokio::time::Instant;

use crate::addr::{ipv4_is_public, observed_ipv4_tcp};

/// What a relay v2 server advertises when it accepts reservations.
pub(crate) const HOP_PROTOCOL: &str = "/libp2p/circuit/relay/0.2.0/hop";
/// Relays known at once, asked or not.
pub const MAX_RELAY_CANDIDATES: usize = 30;
/// Reservations the node tries to hold at once, named relays included.
pub const HOLD_RESERVATIONS: usize = 2;
/// A relay asked for a reservation that has neither accepted nor refused after this is given up.
const TRY_FOR: Duration = Duration::from_secs(30);
/// A reservation that lasted this long counts as having worked.
const WORKED_AFTER: Duration = Duration::from_secs(30);
/// A relay that refused, or could not be reached, is asked again after this.
const REFUSED_FOR: Duration = Duration::from_secs(30 * 60);
/// A relay that held a reservation and lost it is asked again after this.
const LOST_FOR: Duration = Duration::from_secs(10);
/// What a relay saw of the node is kept this long.
const SEEN_FOR: Duration = Duration::from_secs(30 * 60);
/// Relays that must have seen the same address before it is named a candidate.
const AGREEING_RELAYS: usize = 2;
/// Relays whose sight of the node is kept.
const MAX_WITNESSES: usize = 64;
/// How long the search for a relay goes on, with none holding a reservation, before the node says
/// there is none.
const SEARCH_FOR: Duration = Duration::from_secs(60);

/// Whether a visitor can reach the node by a hole punch, as far as the node can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PunchState {
    /// The node was not started to punch.
    Off,
    /// A relay, or a second relay's sight of the node's address, is still being looked for.
    Checking,
    /// A relay holds a reservation and the relays agree on the address a visitor is told to dial.
    Ready,
    /// The relays see the node at different ports: the router gives each destination its own, and
    /// a visitor cannot be told one.
    SymmetricNat,
    /// No relay holds a reservation and none is left to ask.
    NoPublicRelay,
}

impl PunchState {
    pub fn as_str(self) -> &'static str {
        match self {
            PunchState::Off => "off",
            PunchState::Checking => "checking",
            PunchState::Ready => "ready",
            PunchState::SymmetricNat => "symmetric-nat",
            PunchState::NoPublicRelay => "no-public-relay",
        }
    }
}

/// What `GET /status` reports about hole punching.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PunchStatus {
    pub state: PunchState,
    /// The address visitors are told to dial, once the relays agree on it.
    pub candidate: Option<Multiaddr>,
    /// Relays known, and relays holding a reservation for the node.
    pub relays_known: usize,
    pub relays_held: usize,
    /// Direct connections opened by a punch, and punches that failed.
    pub punched: u32,
    pub failed: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// Known and not asked yet.
    Waiting,
    Trying { since: Instant },
    Held { since: Instant },
    Refused { at: Instant },
    Lost { at: Instant },
}

#[derive(Debug, Clone)]
struct Candidate {
    peer: PeerId,
    /// `<address>/p2p/<relay id>/p2p-circuit`
    listen: Multiaddr,
    offered: Instant,
    standing: Standing,
}

impl Candidate {
    /// When this relay may be asked, `None` while it is being asked or holds a reservation.
    fn ready_at(&self) -> Option<Instant> {
        match self.standing {
            Standing::Waiting => Some(self.offered),
            Standing::Refused { at } => Some(at + REFUSED_FOR),
            Standing::Lost { at } => Some(at + LOST_FOR),
            Standing::Trying { .. } | Standing::Held { .. } => None,
        }
    }
}

/// The relays found by the hop protocol they advertise: up to [`MAX_RELAY_CANDIDATES`] known, one
/// asked at a time, a refuser left alone for a while and replaced by a relay found later.
#[derive(Debug, Default)]
pub(crate) struct RelayPool {
    entries: Vec<Candidate>,
}

impl RelayPool {
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Adds a relay found at run time. When the pool is full, the one that was refused longest ago
    /// makes room; with none refused the relay is left out. False when it was not added.
    pub(crate) fn offer(&mut self, peer: PeerId, listen: Multiaddr, now: Instant) -> bool {
        if self.entries.iter().any(|entry| entry.peer == peer) {
            return false;
        }
        let entry = Candidate {
            peer,
            listen,
            offered: now,
            standing: Standing::Waiting,
        };
        if self.entries.len() < MAX_RELAY_CANDIDATES {
            self.entries.push(entry);
            return true;
        }
        let refused_longest = self
            .entries
            .iter()
            .enumerate()
            .filter_map(|(index, entry)| match entry.standing {
                Standing::Refused { at } => Some((at, index)),
                _ => None,
            })
            .min();
        match refused_longest {
            Some((_, index)) => {
                self.entries[index] = entry;
                true
            }
            None => false,
        }
    }

    /// The relay to ask next, when none is being asked: the one that has waited longest.
    pub(crate) fn take_next(&mut self, now: Instant) -> Option<(PeerId, Multiaddr)> {
        if self
            .entries
            .iter()
            .any(|entry| matches!(entry.standing, Standing::Trying { .. }))
        {
            return None;
        }
        let next = self
            .entries
            .iter_mut()
            .filter_map(|entry| entry.ready_at().filter(|at| *at <= now).map(|at| (at, entry)))
            .min_by_key(|(at, _)| *at)?
            .1;
        next.standing = Standing::Trying { since: now };
        Some((next.peer, next.listen.clone()))
    }

    /// The relay accepted the reservation. False when `peer` is none of the pool's.
    pub(crate) fn reserved(&mut self, peer: &PeerId, now: Instant) -> bool {
        match self.entries.iter_mut().find(|entry| entry.peer == *peer) {
            Some(entry) => {
                entry.standing = Standing::Held { since: now };
                true
            }
            None => false,
        }
    }

    /// The reservation request failed, or the reservation ended. A relay that held one for a while
    /// is asked again soon; one that never did is left alone for a long time.
    pub(crate) fn ended(&mut self, peer: &PeerId, now: Instant) {
        let Some(entry) = self.entries.iter_mut().find(|entry| entry.peer == *peer) else {
            return;
        };
        entry.standing = match entry.standing {
            Standing::Held { since } if now.duration_since(since) >= WORKED_AFTER => {
                Standing::Lost { at: now }
            }
            _ => Standing::Refused { at: now },
        };
    }

    /// Relays asked for so long that they are given up on.
    pub(crate) fn expired(&self, now: Instant) -> Vec<PeerId> {
        self.entries
            .iter()
            .filter_map(|entry| match entry.standing {
                Standing::Trying { since } if now.duration_since(since) >= TRY_FOR => {
                    Some(entry.peer)
                }
                _ => None,
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn held(&self) -> usize {
        self.entries
            .iter()
            .filter(|entry| matches!(entry.standing, Standing::Held { .. }))
            .count()
    }

    /// True when no relay is being asked and none may be asked now.
    pub(crate) fn exhausted(&self, now: Instant) -> bool {
        self.entries.iter().all(|entry| match entry.standing {
            Standing::Trying { .. } => false,
            Standing::Held { .. } => true,
            _ => entry.ready_at().is_some_and(|at| at > now),
        })
    }
}

/// The answer to "which address do the relays see?", once they have answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// Fewer than two relays have seen the node.
    Pending,
    /// Two relays or more saw the node at this address, `/ip4/<ip>/tcp/<port>`.
    Candidate(Multiaddr),
    /// Relays saw the node at different addresses and no two at the same one.
    Symmetric,
}

/// What each relay saw of the node on a connection the node opened from its punch port.
#[derive(Debug, Default)]
pub(crate) struct Witnesses {
    seen: HashMap<PeerId, (Ipv4Addr, u16, Instant)>,
}

impl Witnesses {
    pub(crate) fn report(&mut self, relay: PeerId, ip: Ipv4Addr, port: u16, now: Instant) {
        if !self.seen.contains_key(&relay) && self.seen.len() >= MAX_WITNESSES {
            let oldest = self
                .seen
                .iter()
                .min_by_key(|(_, (_, _, at))| *at)
                .map(|(peer, _)| *peer);
            if let Some(oldest) = oldest {
                self.seen.remove(&oldest);
            }
        }
        self.seen.insert(relay, (ip, port, now));
    }

    pub(crate) fn verdict(&self, now: Instant) -> Verdict {
        let mut groups: HashMap<(Ipv4Addr, u16), (usize, Instant)> = HashMap::new();
        let mut live = 0;
        for (ip, port, at) in self.seen.values() {
            if now.saturating_duration_since(*at) >= SEEN_FOR {
                continue;
            }
            live += 1;
            let group = groups.entry((*ip, *port)).or_insert((0, *at));
            group.0 += 1;
            group.1 = group.1.max(*at);
        }
        let best = groups
            .iter()
            .max_by_key(|((ip, port), (count, latest))| (*count, *latest, *ip, *port));
        match best {
            Some(((ip, port), (count, _))) if *count >= AGREEING_RELAYS => Verdict::Candidate(
                Multiaddr::empty()
                    .with(Protocol::Ip4(*ip))
                    .with(Protocol::Tcp(*port)),
            ),
            _ if live >= AGREEING_RELAYS => Verdict::Symmetric,
            _ => Verdict::Pending,
        }
    }
}

/// Everything the node knows about hole punching.
pub(crate) struct Punch {
    started: Instant,
    pub(crate) pool: RelayPool,
    witnesses: Witnesses,
    /// Connections this node opened, the only ones whose far end saw it at the punch port.
    outbound: HashSet<ConnectionId>,
    /// The candidate the hole-punch behaviour was last given.
    pub(crate) named: Option<Multiaddr>,
    pub(crate) punched: u32,
    pub(crate) failed: u32,
}

impl Punch {
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            started: now,
            pool: RelayPool::default(),
            witnesses: Witnesses::default(),
            outbound: HashSet::new(),
            named: None,
            punched: 0,
            failed: 0,
        }
    }

    pub(crate) fn connection_opened(&mut self, id: ConnectionId, opened_by_us: bool) {
        if opened_by_us {
            self.outbound.insert(id);
        }
    }

    pub(crate) fn connection_closed(&mut self, id: &ConnectionId) {
        self.outbound.remove(id);
    }

    /// What identify learned about `peer` on `connection`: a relay to ask for a reservation, and
    /// what it saw of this node when the node opened the connection. `named` is true for a relay
    /// the person gave, which is a witness whether or not it advertises the protocol.
    pub(crate) fn on_identify(
        &mut self,
        peer: PeerId,
        connection: ConnectionId,
        info: &identify::Info,
        named: bool,
        allow_local: bool,
        now: Instant,
    ) {
        let hop = info
            .protocols
            .iter()
            .any(|protocol| protocol.as_ref() == HOP_PROTOCOL);
        if hop {
            if let Some(listen) = relay_listen_addr(peer, &info.listen_addrs, allow_local) {
                self.pool.offer(peer, listen, now);
            }
        }
        if (hop || named) && self.outbound.contains(&connection) {
            if let Some((ip, port)) = observed_ipv4_tcp(&info.observed_addr, allow_local) {
                self.witnesses.report(peer, ip, port, now);
            }
        }
    }

    pub(crate) fn verdict(&self, now: Instant) -> Verdict {
        self.witnesses.verdict(now)
    }

    /// The candidate the relays agree on, `None` when they do not.
    pub(crate) fn candidate(&self, now: Instant) -> Option<Multiaddr> {
        match self.verdict(now) {
            Verdict::Candidate(addr) => Some(addr),
            _ => None,
        }
    }

    /// `held` is the reservations held, the person's relays and the pool's together.
    pub(crate) fn state(&self, held: usize, now: Instant) -> PunchState {
        match self.verdict(now) {
            Verdict::Symmetric => PunchState::SymmetricNat,
            verdict if held > 0 => {
                if matches!(verdict, Verdict::Candidate(_)) {
                    PunchState::Ready
                } else {
                    PunchState::Checking
                }
            }
            _ if self.pool.exhausted(now)
                && now.saturating_duration_since(self.started) >= SEARCH_FOR =>
            {
                PunchState::NoPublicRelay
            }
            _ => PunchState::Checking,
        }
    }

    pub(crate) fn status(&self, held: usize, now: Instant) -> PunchStatus {
        PunchStatus {
            state: self.state(held, now),
            candidate: self.candidate(now),
            relays_known: self.pool.len(),
            relays_held: held,
            punched: self.punched,
            failed: self.failed,
        }
    }
}

/// `<address>/p2p/<relay id>/p2p-circuit` for the first address of a relay that is a plain TCP
/// address on an IPv4 host: the node's dials from its punch port are IPv4.
fn relay_listen_addr(peer: PeerId, addrs: &[Multiaddr], allow_local: bool) -> Option<Multiaddr> {
    addrs.iter().find_map(|addr| {
        let parts: Vec<Protocol> = addr.iter().collect();
        match parts.as_slice() {
            [Protocol::Ip4(ip), Protocol::Tcp(port)]
                if *port != 0 && (allow_local || ipv4_is_public(*ip)) =>
            {
                Some(
                    addr.clone()
                        .with(Protocol::P2p(peer))
                        .with(Protocol::P2pCircuit),
                )
            }
            _ => None,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(text: &str) -> Multiaddr {
        text.parse().unwrap()
    }

    fn listen(index: u8) -> Multiaddr {
        addr(&format!(
            "/ip4/93.184.216.{index}/tcp/4001/p2p/12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP/p2p-circuit"
        ))
    }

    fn pool_of(count: u8, now: Instant) -> (RelayPool, Vec<PeerId>) {
        let mut pool = RelayPool::default();
        let peers: Vec<PeerId> = (0..count).map(|_| PeerId::random()).collect();
        for (index, peer) in peers.iter().enumerate() {
            assert!(pool.offer(*peer, listen(index as u8), now));
        }
        (pool, peers)
    }

    #[test]
    fn the_pool_holds_thirty_relays_and_a_relay_once() {
        let now = Instant::now();
        let (mut pool, peers) = pool_of(MAX_RELAY_CANDIDATES as u8, now);
        assert_eq!(pool.len(), 30);
        assert!(!pool.offer(PeerId::random(), listen(99), now), "full, none refused");
        assert!(!pool.offer(peers[0], listen(0), now), "known");
        assert_eq!(pool.len(), 30);
    }

    #[test]
    fn relays_are_asked_one_at_a_time_oldest_first() {
        let now = Instant::now();
        let (mut pool, peers) = pool_of(3, now);
        let first = pool.take_next(now).unwrap();
        assert_eq!(first.0, peers[0]);
        assert_eq!(first.1, listen(0));
        assert!(pool.take_next(now).is_none(), "one is being asked");
        pool.ended(&peers[0], now);
        assert_eq!(pool.take_next(now).unwrap().0, peers[1]);
    }

    #[test]
    fn a_refuser_is_replaced_and_left_alone_for_a_long_time() {
        let now = Instant::now();
        let (mut pool, peers) = pool_of(MAX_RELAY_CANDIDATES as u8, now);
        for peer in &peers[..2] {
            assert_eq!(pool.take_next(now).unwrap().0, *peer);
            pool.ended(peer, now);
        }
        let newcomer = PeerId::random();
        assert!(pool.offer(newcomer, listen(98), now), "a refuser makes room");
        assert_eq!(pool.len(), 30);
        let mut asked = Vec::new();
        while let Some((peer, _)) = pool.take_next(now) {
            asked.push(peer);
            pool.ended(&peer, now);
        }
        assert!(asked.contains(&newcomer));
        assert!(!asked.contains(&peers[1]), "the other refuser is still in its pause");
        assert!(pool.take_next(now + REFUSED_FOR - Duration::from_secs(1)).is_none());
        assert!(pool.take_next(now + REFUSED_FOR).is_some(), "asked again after the pause");
    }

    #[test]
    fn a_reservation_that_lasted_is_asked_again_soon_and_one_that_did_not_is_not() {
        let now = Instant::now();
        let (mut pool, peers) = pool_of(2, now);
        pool.take_next(now).unwrap();
        assert!(pool.reserved(&peers[0], now));
        assert_eq!(pool.held(), 1);
        pool.ended(&peers[0], now + WORKED_AFTER);
        assert_eq!(pool.held(), 0);
        assert_eq!(pool.take_next(now + WORKED_AFTER).unwrap().0, peers[1]);
        pool.ended(&peers[1], now + WORKED_AFTER);
        assert_eq!(
            pool.take_next(now + WORKED_AFTER + LOST_FOR).unwrap().0,
            peers[0],
            "the relay that held is back after a short pause"
        );

        let (mut pool, peers) = pool_of(1, now);
        pool.take_next(now).unwrap();
        pool.reserved(&peers[0], now);
        pool.ended(&peers[0], now + Duration::from_secs(1));
        assert!(pool.take_next(now + LOST_FOR + Duration::from_secs(1)).is_none());
    }

    #[test]
    fn a_relay_that_answers_nothing_is_given_up_on() {
        let now = Instant::now();
        let (mut pool, peers) = pool_of(1, now);
        pool.take_next(now).unwrap();
        assert!(pool.expired(now + TRY_FOR - Duration::from_secs(1)).is_empty());
        assert_eq!(pool.expired(now + TRY_FOR), vec![peers[0]]);
    }

    #[test]
    fn the_pool_is_exhausted_when_no_relay_is_being_asked_or_may_be() {
        let now = Instant::now();
        let mut pool = RelayPool::default();
        assert!(pool.exhausted(now), "empty");
        let peer = PeerId::random();
        pool.offer(peer, listen(1), now);
        assert!(!pool.exhausted(now), "one is waiting");
        pool.take_next(now).unwrap();
        assert!(!pool.exhausted(now), "one is being asked");
        pool.ended(&peer, now);
        assert!(pool.exhausted(now), "the only one refused");
        assert!(!pool.exhausted(now + REFUSED_FOR), "its pause is over");
    }

    fn ip(last: u8) -> Ipv4Addr {
        Ipv4Addr::new(203, 0, 113, last)
    }

    #[test]
    fn two_relays_that_saw_the_same_address_name_it_the_candidate() {
        let now = Instant::now();
        let mut witnesses = Witnesses::default();
        assert_eq!(witnesses.verdict(now), Verdict::Pending);
        witnesses.report(PeerId::random(), ip(7), 52000, now);
        assert_eq!(witnesses.verdict(now), Verdict::Pending, "one relay says nothing");
        witnesses.report(PeerId::random(), ip(7), 52000, now);
        assert_eq!(
            witnesses.verdict(now),
            Verdict::Candidate(addr("/ip4/203.0.113.7/tcp/52000"))
        );
    }

    #[test]
    fn two_relays_that_saw_different_ports_mean_a_symmetric_nat() {
        let now = Instant::now();
        let mut witnesses = Witnesses::default();
        witnesses.report(PeerId::random(), ip(7), 52000, now);
        witnesses.report(PeerId::random(), ip(7), 52001, now);
        assert_eq!(witnesses.verdict(now), Verdict::Symmetric);
        let mut other_ip = Witnesses::default();
        other_ip.report(PeerId::random(), ip(7), 52000, now);
        other_ip.report(PeerId::random(), ip(8), 52000, now);
        assert_eq!(other_ip.verdict(now), Verdict::Symmetric, "the address is the pair");
    }

    #[test]
    fn one_relay_that_disagrees_does_not_outvote_two_that_agree() {
        let now = Instant::now();
        let mut witnesses = Witnesses::default();
        witnesses.report(PeerId::random(), ip(7), 52000, now);
        witnesses.report(PeerId::random(), ip(9), 1111, now);
        assert_eq!(witnesses.verdict(now), Verdict::Symmetric);
        witnesses.report(PeerId::random(), ip(7), 52000, now);
        assert_eq!(
            witnesses.verdict(now),
            Verdict::Candidate(addr("/ip4/203.0.113.7/tcp/52000"))
        );
    }

    #[test]
    fn a_relay_that_reports_again_replaces_what_it_said() {
        let now = Instant::now();
        let mut witnesses = Witnesses::default();
        let relay = PeerId::random();
        witnesses.report(relay, ip(7), 52000, now);
        witnesses.report(relay, ip(7), 52001, now);
        assert_eq!(witnesses.verdict(now), Verdict::Pending, "still one relay");
    }

    #[test]
    fn what_a_relay_saw_long_ago_is_forgotten() {
        let now = Instant::now();
        let mut witnesses = Witnesses::default();
        witnesses.report(PeerId::random(), ip(7), 52000, now);
        witnesses.report(PeerId::random(), ip(7), 52000, now);
        assert!(matches!(witnesses.verdict(now), Verdict::Candidate(_)));
        assert_eq!(witnesses.verdict(now + SEEN_FOR), Verdict::Pending);
    }

    #[test]
    fn the_witnesses_are_bounded() {
        let now = Instant::now();
        let mut witnesses = Witnesses::default();
        for index in 0..200u32 {
            witnesses.report(
                PeerId::random(),
                ip(7),
                1000 + index as u16,
                now + Duration::from_millis(u64::from(index)),
            );
        }
        assert_eq!(witnesses.seen.len(), MAX_WITNESSES);
    }

    fn punch_with(agree: bool, now: Instant) -> Punch {
        let mut punch = Punch::new(now);
        punch.witnesses.report(PeerId::random(), ip(7), 52000, now);
        punch
            .witnesses
            .report(PeerId::random(), ip(7), if agree { 52000 } else { 52001 }, now);
        punch
    }

    #[test]
    fn a_punch_is_ready_with_a_reservation_and_a_candidate() {
        let now = Instant::now();
        let punch = punch_with(true, now);
        assert_eq!(punch.state(1, now), PunchState::Ready);
        assert_eq!(
            punch.status(1, now).candidate,
            Some(addr("/ip4/203.0.113.7/tcp/52000"))
        );
        assert_eq!(punch.state(0, now), PunchState::Checking, "no reservation yet");
    }

    #[test]
    fn a_symmetric_nat_is_reported_whether_or_not_a_reservation_is_held() {
        let now = Instant::now();
        let punch = punch_with(false, now);
        assert_eq!(punch.state(0, now), PunchState::SymmetricNat);
        assert_eq!(punch.state(2, now), PunchState::SymmetricNat);
        assert_eq!(punch.status(2, now).candidate, None);
    }

    #[test]
    fn with_a_reservation_and_one_relay_heard_from_the_node_is_still_checking() {
        let now = Instant::now();
        let mut punch = Punch::new(now);
        punch.witnesses.report(PeerId::random(), ip(7), 52000, now);
        assert_eq!(punch.state(1, now), PunchState::Checking);
    }

    #[test]
    fn no_public_relay_is_said_only_after_the_search_and_with_nothing_left_to_ask() {
        let now = Instant::now();
        let mut punch = Punch::new(now);
        assert_eq!(punch.state(0, now), PunchState::Checking, "just started");
        assert_eq!(
            punch.state(0, now + SEARCH_FOR),
            PunchState::NoPublicRelay,
            "no relay was ever found"
        );
        let peer = PeerId::random();
        punch.pool.offer(peer, listen(1), now);
        assert_eq!(punch.state(0, now + SEARCH_FOR), PunchState::Checking, "one is left to ask");
        punch.pool.take_next(now).unwrap();
        punch.pool.ended(&peer, now);
        assert_eq!(punch.state(0, now + SEARCH_FOR), PunchState::NoPublicRelay, "it refused");
        assert_eq!(
            punch.state(1, now + SEARCH_FOR),
            PunchState::Checking,
            "a reservation held is not none"
        );
    }

    #[test]
    fn a_relay_listen_address_is_a_plain_ipv4_tcp_address_with_the_relay_id() {
        let peer = PeerId::random();
        let good = addr("/ip4/93.184.216.34/tcp/4001");
        let expect = good.clone().with(Protocol::P2p(peer)).with(Protocol::P2pCircuit);
        let listen = |addrs: &[Multiaddr], local| relay_listen_addr(peer, addrs, local);
        assert_eq!(
            listen(
                &[
                    addr("/ip6/2606:2800:220:1::1/tcp/4001"),
                    addr("/ip4/93.184.216.34/udp/4001/quic-v1"),
                    good.clone()
                ],
                false
            ),
            Some(expect)
        );
        for text in [
            "/ip4/10.0.0.1/tcp/4001",
            "/ip4/127.0.0.1/tcp/4001",
            "/ip6/2606:2800:220:1::1/tcp/4001",
            "/dns4/relay.example/tcp/4001",
            "/ip4/93.184.216.34/tcp/4001/ws",
        ] {
            assert_eq!(listen(&[addr(text)], false), None, "{text}");
        }
        assert!(listen(&[addr("/ip4/127.0.0.1/tcp/4001")], true).is_some());
    }
}
