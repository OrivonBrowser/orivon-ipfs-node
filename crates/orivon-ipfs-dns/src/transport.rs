//! A transport that dials addresses with names over one that dials IP addresses.

use std::collections::{HashSet, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::{BoxFuture, MapErr};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt, TryFutureExt};
use libp2p::core::transport::{DialOpts, ListenerId, TransportError, TransportEvent};
use libp2p::multiaddr::Protocol;
use libp2p::Multiaddr;

use super::resolver::{name_at, over_tcp, Resolver};

/// Lookups made for one dial, nested `/dnsaddr` names included: names that point at each other
/// end here.
const MAX_LOOKUPS: usize = 32;
/// Addresses dialled for one dial.
const MAX_DIALS: usize = 16;
/// Addresses of one peer dialled at the same time, as many as a swarm dials of those it was given.
const DIALS_AT_ONCE: usize = 8;
/// What the names of a peer the swarm starts from may take before the time a dial has. Where
/// DNS-over-HTTPS is dropped, Orivon asks it for 2.5 s before this computer's DNS, and then the
/// server at the address given for its certificate, for up to 4 s.
const STARTING_NAMES_WITHIN: Duration = Duration::from_secs(10);
/// The start the other addresses of such a peer have over its `/dnsaddr` name. That name takes a
/// DNS-over-HTTPS connection for each peer and walk, which the node's one thread feels, and is
/// needed only once the peer has moved.
const DNSADDR_AFTER: Duration = Duration::from_secs(3);

pub struct Transport<T> {
    inner: Arc<Mutex<T>>,
    resolver: Resolver,
    limit: Option<Duration>,
}

impl<T> Transport<T> {
    pub fn new(inner: T, resolver: Resolver) -> Self {
        Self {
            inner: Arc::new(Mutex::new(inner)),
            resolver,
            limit: None,
        }
    }

    /// Ends the dial of an address with a name after `limit`, lookups included. One of a peer the
    /// swarm starts from has [`STARTING_NAMES_WITHIN`] more: without those peers there is no other.
    pub fn within(mut self, limit: Duration) -> Self {
        self.limit = Some(limit);
        self
    }
}

fn locked<T>(inner: &Mutex<T>) -> MutexGuard<'_, T> {
    inner
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Why an address with a name was not reached.
#[derive(Debug)]
pub enum Error<E> {
    Transport(E),
    /// Every lookup and every dial that failed, or that the name stands for nothing that can be
    /// dialled.
    Name(String),
}

impl<E: std::fmt::Display> std::fmt::Display for Error<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(err) => write!(f, "{err}"),
            Self::Name(why) => write!(f, "{why}"),
        }
    }
}

impl<E: std::error::Error> std::error::Error for Error<E> {}

impl<T> libp2p::Transport for Transport<T>
where
    T: libp2p::Transport + Send + Unpin + 'static,
    T::Output: Send,
    T::Error: Send,
    T::Dial: Send,
{
    type Output = T::Output;
    type Error = Error<T::Error>;
    type ListenerUpgrade = MapErr<T::ListenerUpgrade, fn(T::Error) -> Self::Error>;
    type Dial = BoxFuture<'static, Result<Self::Output, Self::Error>>;

    fn listen_on(
        &mut self,
        id: ListenerId,
        addr: Multiaddr,
    ) -> Result<(), TransportError<Self::Error>> {
        locked(&self.inner)
            .listen_on(id, addr)
            .map_err(|err| err.map(Error::Transport))
    }

    fn remove_listener(&mut self, id: ListenerId) -> bool {
        locked(&self.inner).remove_listener(id)
    }

    fn dial(
        &mut self,
        addr: Multiaddr,
        opts: DialOpts,
    ) -> Result<Self::Dial, TransportError<Self::Error>> {
        if name_at(&addr).is_none() {
            let dial = locked(&self.inner)
                .dial(addr, opts)
                .map_err(|err| err.map(Error::Transport))?;
            return Ok(dial.map_err(Error::Transport).boxed());
        }
        if !over_tcp(&addr) {
            return Err(TransportError::MultiaddrNotSupported(addr));
        }
        let (patience, wait) = match self.resolver.starts_from(&addr) {
            None => (Duration::ZERO, Duration::ZERO),
            Some(false) => (STARTING_NAMES_WITHIN, Duration::ZERO),
            Some(true) => (STARTING_NAMES_WITHIN, DNSADDR_AFTER),
        };
        let limit = self.limit.map(|limit| limit + patience);
        let dial = dial_named(self.inner.clone(), self.resolver.clone(), addr, opts);
        Ok(async move {
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
            match limit {
                None => dial.await,
                Some(limit) => tokio::time::timeout(limit, dial)
                    .await
                    .unwrap_or_else(|_| Err(Error::Name(format!("not reached in {limit:?}")))),
            }
        }
        .boxed())
    }

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<TransportEvent<Self::ListenerUpgrade, Self::Error>> {
        let mut inner = locked(&self.inner);
        Pin::new(&mut *inner).poll(cx).map(|event| {
            event
                .map_upgrade(|upgrade| upgrade.map_err(Error::Transport as fn(_) -> _))
                .map_err(Error::Transport)
        })
    }
}

/// Dials whatever `asked` stands for, the first that answers wins: what it stood for the last
/// time, if that is remembered, and what the lookups say as they come in.
async fn dial_named<T>(
    inner: Arc<Mutex<T>>,
    resolver: Resolver,
    asked: Multiaddr,
    opts: DialOpts,
) -> Result<T::Output, Error<T::Error>>
where
    T: libp2p::Transport,
{
    let mut to_dial = VecDeque::from(resolver.recall(&asked));
    let mut seen: HashSet<Multiaddr> = to_dial.iter().cloned().collect();
    let mut found = Vec::new();
    let mut to_look_up = vec![asked.clone()];
    let (mut lookups, mut dials) = (FuturesUnordered::new(), FuturesUnordered::new());
    let (mut looked_up, mut dialled) = (0, 0);
    let mut failures = Vec::new();
    loop {
        let known = found.len();
        for addr in std::mem::take(&mut to_look_up) {
            match name_at(&addr) {
                None => {
                    if seen.insert(addr.clone()) {
                        // A network without IPv6 may say nothing at all to a dial over it.
                        match addr.iter().next() {
                            Some(Protocol::Ip4(_)) => to_dial.push_front(addr.clone()),
                            _ => to_dial.push_back(addr.clone()),
                        }
                    }
                    found.push(addr);
                }
                Some(_) if looked_up == MAX_LOOKUPS => {
                    failures.push(format!("{addr}: too many names"))
                }
                Some(at) => {
                    looked_up += 1;
                    lookups.push(resolver.step(addr, at));
                }
            }
        }
        if found.len() > known {
            resolver.remember(&asked, &found);
        }
        while dials.len() < DIALS_AT_ONCE && dialled < MAX_DIALS {
            let Some(addr) = to_dial.pop_front() else {
                break;
            };
            match locked(&inner).dial(addr.clone(), opts) {
                Ok(dial) => {
                    dialled += 1;
                    dials.push(dial.map_err(move |err| format!("{addr}: {err}")));
                }
                Err(err) => failures.push(err.map(|err| format!("{addr}: {err}")).to_string()),
            }
        }
        if dials.is_empty() && (lookups.is_empty() || dialled == MAX_DIALS) {
            break;
        }
        futures::select_biased! {
            answer = lookups.select_next_some() => match answer {
                Ok(addrs) => to_look_up = addrs,
                Err(err) => failures.push(err),
            },
            dial = dials.select_next_some() => match dial {
                Ok(connection) => return Ok(connection),
                Err(err) => failures.push(err),
            },
        }
    }
    tracing::debug!(phase = "named_dial_failed", address = %asked, failures = ?failures);
    if failures.is_empty() {
        failures.push("nothing that can be dialled".into());
    }
    Err(Error::Name(format!("{asked}: {}", failures.join("; "))))
}
