//! The provider walks of the light DHT that are under way, and what those found that nobody was
//! waiting for any more.
//!
//! A walk is not its request's: on a slow network it takes longer than a request has, and one
//! thrown away with its request starts from nothing at the next. It goes on for a while instead.
//! Who asks for the same content joins it or has what it found; and who asks for anything else
//! takes over its connections, if it has none yet beyond the peers every walk starts from.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use futures::StreamExt as _;
use libp2p::multiaddr::Protocol;
use libp2p::swarm::dial_opts::PeerCondition;
use libp2p::swarm::SwarmEvent;
use libp2p::{identify, ping, Multiaddr};
use tokio::sync::{oneshot, watch};
use tracing::Instrument as _;

use super::{DhtBehaviour, DhtBehaviourEvent, LightDhtClient, Provider, Result, RoutingError};

/// Walks that go on with nobody waiting. Each holds up to 64 connections, and a person who gave
/// up on a page has seldom left more than its first few blocks unanswered.
const MAX_UNASKED_WALKS: usize = 3;
/// How long a walk goes on with nobody waiting: a request gives up after 8 to 10 s, and where
/// foreign name servers are dropped a walk finds its first providers after 8 to 19 s.
const UNASKED_WALK_GOES_ON: Duration = Duration::from_secs(15);
/// How long what a walk found waits to be asked for, as long as a directory's answer is kept.
const FOUND_KEPT: Duration = Duration::from_secs(5 * 60);
/// Contents whose providers wait to be asked for, each with at most the providers of one lookup.
const MAX_FOUND_KEPT: usize = 32;

/// How long a swarm may go without a sign of life before the walk begins again on a new one. A
/// dial has 5 s, and the names of the peers a walk starts from 6 to 7 s where DNS-over-HTTPS is
/// dropped.
pub(super) const SILENT: Duration = Duration::from_secs(10);

pub(super) type Swarm = libp2p::Swarm<DhtBehaviour>;

/// What it takes to dial a starting peer at one of its addresses. A walk begins with those that
/// need no lookup, and goes further when it found nobody: on a slow line each name asked at the
/// start of a run is one more beside those a page is waiting for.
///
/// Where nobody so much as answered, the next walk begins further. The network may only be away
/// for a moment, and a name asked for in that moment can hold up the host's other lookups for the
/// 5 s a system's resolver waits, long after the network is back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum Takes {
    NoLookup,
    /// The host's.
    Name,
    /// A `/dnsaddr` name takes a DNS-over-HTTPS server.
    Dnsaddr,
}

impl Takes {
    pub(super) const ALL: [Self; 3] = [Self::NoLookup, Self::Name, Self::Dnsaddr];

    pub(super) fn to_dial(addr: &Multiaddr) -> Self {
        match addr.iter().next() {
            Some(Protocol::Dnsaddr(_)) => Self::Dnsaddr,
            Some(Protocol::Dns(_) | Protocol::Dns4(_) | Protocol::Dns6(_)) => Self::Name,
            _ => Self::NoLookup,
        }
    }
}

/// The swarm a walk asks with. Its connections may be those of a network the computer has since
/// left, which the system does not notice for minutes: one nothing was heard on for
/// [`LightDhtClient::silent`] is replaced.
pub(super) struct Asking {
    pub(super) swarm: Swarm,
    /// When something was heard last, or more addresses dialled.
    heard: tokio::time::Instant,
    /// The starting peers' addresses that were dialled so far, and when the last were.
    pub(super) dialled: Takes,
    dialled_at: tokio::time::Instant,
    reached_somebody: bool,
}

impl Asking {
    pub(super) fn new(swarm: Swarm, dht: &LightDhtClient) -> Self {
        let first = begin_with(dht).or_else(|| dht.takes().next());
        Self::begin(swarm, dht, first.unwrap_or(Takes::Dnsaddr))
    }

    fn begin(swarm: Swarm, dht: &LightDhtClient, dialled: Takes) -> Self {
        let now = tokio::time::Instant::now();
        let mut asking = Self {
            swarm,
            heard: now,
            dialled,
            dialled_at: now,
            reached_somebody: false,
        };
        asking.dial(dht);
        asking
    }

    /// Dials the starting peers that are neither connected nor being dialled.
    pub(super) fn dial(&mut self, dht: &LightDhtClient) {
        self.dialled_at = tokio::time::Instant::now();
        let condition = PeerCondition::DisconnectedAndNotDialing;
        dht.dial_starting_peers(&mut self.swarm, condition, |takes| takes <= self.dialled);
    }

    /// Dials the starting peers at the addresses that take more than those dialled so far. False
    /// when there are none.
    pub(super) fn go_further(&mut self, dht: &LightDhtClient) -> bool {
        let Some(more) = dht.takes().find(|takes| *takes > self.dialled) else {
            return false;
        };
        tracing::info!(phase = "dht_starting_peers_looked_up", takes = ?more);
        self.dialled = more;
        self.dialled_at = tokio::time::Instant::now();
        self.heard = self.dialled_at;
        // Beside a dial that has had no answer so far.
        let condition = PeerCondition::Disconnected;
        dht.dial_starting_peers(&mut self.swarm, condition, |takes| takes == more);
        true
    }

    /// The question ended with nobody found: goes further, or leaves that to the next walk where
    /// the starting peers were silent for as long as a dial has. False when this walk is over.
    pub(super) fn nobody_found(&mut self, dht: &LightDhtClient) -> bool {
        let silent = self.dialled_at.elapsed() >= super::DHT_CONNECTION_TIMEOUT;
        if self.reached_somebody || !silent {
            return self.go_further(dht);
        }
        if let Some(more) = dht.takes().find(|takes| *takes > self.dialled) {
            *begin_with(dht) = Some(more);
        }
        false
    }

    /// What happens next; nothing when the swarm was replaced, which has yet to be asked anything.
    /// Dropped before it is done, it loses nothing.
    pub(super) async fn next(
        &mut self,
        dht: &LightDhtClient,
    ) -> Result<Option<SwarmEvent<DhtBehaviourEvent>>> {
        tokio::select! {
            event = self.swarm.select_next_some() => {
                if is_a_sign_of_life(&event) {
                    self.heard = tokio::time::Instant::now();
                }
                if let SwarmEvent::ConnectionEstablished { peer_id, endpoint, .. } = &event {
                    self.reached_somebody = true;
                    if dht.starts_from(peer_id) {
                        *begin_with(dht) = Some(Takes::to_dial(endpoint.get_remote_address()));
                    }
                }
                Ok(Some(event))
            }
            _ = tokio::time::sleep_until(self.heard + dht.silent) => {
                tracing::info!(phase = "dht_swarm_replaced");
                *self = Self::begin(dht.new_swarm().await?, dht, self.dialled);
                Ok(None)
            }
        }
    }
}

fn begin_with(dht: &LightDhtClient) -> MutexGuard<'_, Option<Takes>> {
    dht.begin_with
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn is_a_sign_of_life(event: &SwarmEvent<DhtBehaviourEvent>) -> bool {
    matches!(
        event,
        SwarmEvent::ConnectionEstablished { .. }
            | SwarmEvent::Behaviour(
                DhtBehaviourEvent::Kad(_)
                    | DhtBehaviourEvent::Identify(identify::Event::Received { .. })
                    | DhtBehaviourEvent::Ping(ping::Event { result: Ok(_), .. })
            )
    )
}

/// How a walk ended. An error is told to everybody who waits, so it is kept as what can be told
/// more than once.
#[derive(Debug, Clone)]
enum Ended {
    Found(Vec<Provider>),
    Unfinished,
    Failed(String),
}

impl From<Result<Vec<Provider>>> for Ended {
    fn from(result: Result<Vec<Provider>>) -> Self {
        match result {
            Ok(providers) => Self::Found(providers),
            Err(RoutingError::WalkUnfinished) => Self::Unfinished,
            Err(RoutingError::Dht(why)) => Self::Failed(why),
            Err(err) => Self::Failed(err.to_string()),
        }
    }
}

impl From<Ended> for Result<Vec<Provider>> {
    fn from(ended: Ended) -> Self {
        match ended {
            Ended::Found(providers) => Ok(providers),
            Ended::Unfinished => Err(RoutingError::WalkUnfinished),
            Ended::Failed(why) => Err(RoutingError::Dht(why)),
        }
    }
}

/// Asks a walk for its swarm.
pub(super) struct HandOver {
    to: oneshot::Sender<Asking>,
    /// Kept until the walk has answered: closed before, it would tell the walk to end.
    _waiting: watch::Sender<usize>,
}

impl HandOver {
    pub(super) fn give(self, asking: Asking) {
        let _ = self.to.send(asking);
    }
}

/// What a walk listens to besides the network.
pub(super) struct Reins {
    /// Asks for the walk's swarm, which ends it.
    pub(super) hand_over: oneshot::Receiver<HandOver>,
    /// Set once a peer is reached that is not one every walk starts from.
    pub(super) under_way: Arc<std::sync::atomic::AtomicBool>,
}

impl Reins {
    /// Those of a walk outside [`Walks`]: nobody takes it over while what comes with them is held.
    pub(super) fn own() -> (oneshot::Sender<HandOver>, Self) {
        let (held, hand_over) = oneshot::channel();
        let under_way = Arc::default();
        (held, Self { hand_over, under_way })
    }
}

struct Walk {
    id: u64,
    waiting: watch::Sender<usize>,
    ended: watch::Receiver<Option<Ended>>,
    hand_over: oneshot::Sender<HandOver>,
    under_way: Arc<std::sync::atomic::AtomicBool>,
    unasked_since: Instant,
}

impl Walk {
    fn unasked(&self) -> bool {
        *self.waiting.borrow() == 0
    }

    fn can_be_taken_over(&self) -> bool {
        self.unasked() && !self.under_way.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[derive(Default)]
struct State {
    walks: HashMap<Vec<u8>, Walk>,
    found: HashMap<Vec<u8>, (Instant, Vec<Provider>)>,
    next_id: u64,
}

#[derive(Clone, Default)]
pub(super) struct Walks(Arc<Mutex<State>>);

impl std::fmt::Debug for Walks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.state();
        f.debug_struct("Walks")
            .field("walks", &state.walks.len())
            .field("found", &state.found.len())
            .finish()
    }
}

/// One request waiting for a walk.
struct Waiting {
    walks: Walks,
    key: Vec<u8>,
    id: u64,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut state = self.walks.state();
        let Some(walk) = state
            .walks
            .get_mut(&self.key)
            .filter(|walk| walk.id == self.id)
        else {
            return;
        };
        walk.waiting.send_modify(|waiting| *waiting -= 1);
        walk.unasked_since = Instant::now();
        let mut unasked: Vec<(Instant, Vec<u8>)> = state
            .walks
            .iter()
            .filter(|(_, walk)| walk.unasked())
            .map(|(key, walk)| (walk.unasked_since, key.clone()))
            .collect();
        unasked.sort();
        let over = unasked.len().saturating_sub(MAX_UNASKED_WALKS);
        for (_, key) in unasked.into_iter().take(over) {
            state.walks.remove(&key);
        }
    }
}

impl Walks {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// What a walk for `cid` finds: one that ended with nobody waiting, one under way, or a new
    /// one. The walk goes on when this future is dropped.
    pub(super) async fn providers(
        &self,
        dht: &LightDhtClient,
        cid: &cid::Cid,
    ) -> Result<Vec<Provider>> {
        let key = cid.hash().to_bytes();
        let (waiting, mut ended) = {
            let mut state = self.state();
            if let Some((_, providers)) = state
                .found
                .remove(&key)
                .filter(|(at, _)| at.elapsed() < FOUND_KEPT)
            {
                return Ok(providers);
            }
            let (id, ended) = match state.walks.get(&key) {
                Some(walk) => {
                    walk.waiting.send_modify(|waiting| *waiting += 1);
                    tracing::info!(phase = "dht_walk_joined", cid = %cid);
                    (walk.id, walk.ended.clone())
                }
                None => self.start(&mut state, dht, cid, &key),
            };
            let waiting = Waiting {
                walks: self.clone(),
                key: key.clone(),
                id,
            };
            (waiting, ended)
        };
        let told = match ended.wait_for(Option::is_some).await {
            Ok(ended) => ended.clone().unwrap_or(Ended::Unfinished),
            Err(_) => Ended::Unfinished,
        };
        drop(waiting);
        self.state().found.remove(&key);
        told.into()
    }

    #[cfg(test)]
    pub(super) fn under_way(&self) -> usize {
        self.state().walks.len()
    }

    fn start(
        &self,
        state: &mut State,
        dht: &LightDhtClient,
        cid: &cid::Cid,
        key: &[u8],
    ) -> (u64, watch::Receiver<Option<Ended>>) {
        let id = state.next_id;
        state.next_id += 1;
        let (waiting, asked) = watch::channel(1);
        let (tell, ended) = watch::channel(None);
        let (hand_over, asked_for) = oneshot::channel();
        let under_way = Arc::default();
        let reins = Reins {
            hand_over: asked_for,
            under_way: Arc::clone(&under_way),
        };
        state.walks.insert(
            key.to_vec(),
            Walk {
                id,
                waiting,
                ended: ended.clone(),
                hand_over,
                under_way,
                unasked_since: Instant::now(),
            },
        );
        let (walks, dht, cid, key) = (self.clone(), dht.clone(), *cid, key.to_vec());
        tokio::spawn(
            async move {
                let result = tokio::select! {
                    // First, so that a walk asked for its swarm gives it before it ends.
                    biased;
                    result = dht.walk(&cid, reins) => result,
                    _ = nobody_asks(asked) => {
                        tracing::info!(phase = "dht_walk_dropped", cid = %cid);
                        Err(RoutingError::WalkUnfinished)
                    }
                };
                walks.end(key, id, result.into(), tell);
            }
            .in_current_span(),
        );
        (id, ended)
    }

    fn end(&self, key: Vec<u8>, id: u64, ended: Ended, tell: watch::Sender<Option<Ended>>) {
        let mut state = self.state();
        if state.walks.get(&key).is_some_and(|walk| walk.id == id) {
            state.walks.remove(&key);
            // Nothing is kept of a walk that found nobody: that is for the request that asked to
            // weigh, with what the directories said.
            if let Ended::Found(providers) = &ended {
                if !providers.is_empty() {
                    state.keep(key, providers.clone());
                }
            }
        }
        tell.send_replace(Some(ended));
    }

    /// The content was found elsewhere: a walk for it nobody waits for ends.
    pub(super) fn no_longer_needed(&self, cid: &cid::Cid) {
        let key = cid.hash().to_bytes();
        let mut state = self.state();
        state.found.remove(&key);
        if state.walks.get(&key).is_some_and(Walk::unasked) {
            state.walks.remove(&key);
        }
    }

    /// The swarm of a walk nobody waits for that has reached only the peers every walk starts
    /// from, which ends that walk.
    pub(super) async fn take_over(&self) -> Option<Asking> {
        let (to, asking) = oneshot::channel();
        {
            let mut state = self.state();
            let key = state
                .walks
                .iter()
                .filter(|(_, walk)| walk.can_be_taken_over())
                .max_by_key(|(_, walk)| walk.unasked_since)
                .map(|(key, _)| key.clone())?;
            let walk = state.walks.remove(&key)?;
            let asked = HandOver {
                to,
                _waiting: walk.waiting,
            };
            walk.hand_over.send(asked).ok()?;
        }
        asking.await.ok()
    }
}

impl State {
    fn keep(&mut self, key: Vec<u8>, providers: Vec<Provider>) {
        self.found.retain(|_, (at, _)| at.elapsed() < FOUND_KEPT);
        if self.found.len() >= MAX_FOUND_KEPT {
            let oldest = self.found.iter().min_by_key(|(_, (at, _))| *at);
            if let Some(oldest) = oldest.map(|(key, _)| key.clone()) {
                self.found.remove(&oldest);
            }
        }
        self.found.insert(key, (Instant::now(), providers));
    }
}

/// Ends when nobody has waited for [`UNASKED_WALK_GOES_ON`], or the walk was let go.
async fn nobody_asks(mut waiting: watch::Receiver<usize>) {
    while waiting.wait_for(|waiting| *waiting == 0).await.is_ok() {
        let asked_again = waiting.wait_for(|waiting| *waiting > 0);
        if !matches!(
            tokio::time::timeout(UNASKED_WALK_GOES_ON, asked_again).await,
            Ok(Ok(_))
        ) {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_walk_goes_on_for_15_s_after_the_last_who_waited() {
        let (waiting, asked) = watch::channel(1);
        let started = tokio::time::Instant::now();
        let walk = tokio::spawn(nobody_asks(asked));
        for (at, count) in [(20, 0), (30, 1), (60, 0)] {
            tokio::time::sleep_until(started + Duration::from_secs(at)).await;
            assert!(!walk.is_finished(), "at {at} s");
            waiting.send_replace(count);
        }
        walk.await.unwrap();
        assert_eq!(started.elapsed().as_secs(), 75);
    }

    #[test]
    fn what_was_found_is_kept_for_a_bounded_number_of_contents() {
        let mut state = State::default();
        for n in 0..100u8 {
            state.keep(vec![n], Vec::new());
        }
        assert_eq!(state.found.len(), MAX_FOUND_KEPT);
        assert!(state.found.contains_key([99].as_slice()));
    }
}
