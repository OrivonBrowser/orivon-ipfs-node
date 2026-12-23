//! One step from an address with a name to the addresses it stands for, and the memory of what
//! the names a swarm starts from gave.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};

use libp2p::multiaddr::Protocol;
use libp2p::Multiaddr;

use super::{names, Names};

/// Addresses taken from one name. The six peers the DHT starts from publish fewer than ten each.
pub(super) const MAX_ADDRESSES_PER_NAME: usize = 16;

#[derive(Debug, Clone)]
pub struct Resolver {
    names: Arc<dyn Names>,
    /// What each remembered `/dnsaddr` name last gave. Its keys are set once, so it cannot grow.
    remembered: Arc<Mutex<HashMap<String, Vec<Multiaddr>>>>,
}

impl Default for Resolver {
    fn default() -> Self {
        Self::new(names())
    }
}

impl Resolver {
    pub fn new(names: Arc<dyn Names>) -> Self {
        Self {
            names,
            remembered: Arc::default(),
        }
    }

    /// Keeps, for as long as this resolver or a clone of it lives, the addresses given by the
    /// `/dnsaddr` names of `starting`: they are dialled at once the next time, beside a new lookup.
    pub fn remembering<'a>(self, starting: impl IntoIterator<Item = &'a Multiaddr>) -> Self {
        let names = starting.into_iter().filter_map(dnsaddr_host);
        self.memory().extend(names.map(|host| (host, Vec::new())));
        self
    }

    fn memory(&self) -> std::sync::MutexGuard<'_, HashMap<String, Vec<Multiaddr>>> {
        self.remembered
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn recall(&self, asked: &Multiaddr) -> Vec<Multiaddr> {
        dnsaddr_host(asked)
            .and_then(|host| self.memory().get(&host).cloned())
            .unwrap_or_default()
            .into_iter()
            .filter(|addr| ends_like(addr, asked))
            .collect()
    }

    /// `found` is what a lookup of `asked` has given so far.
    pub(super) fn remember(&self, asked: &Multiaddr, found: &[Multiaddr]) {
        if found.is_empty() {
            return;
        }
        if let Some(kept) = dnsaddr_host(asked).and_then(|host| {
            let memory = self.memory();
            memory.contains_key(&host).then_some((memory, host))
        }) {
            let (mut memory, host) = kept;
            let found = found.iter().take(MAX_ADDRESSES_PER_NAME).cloned().collect();
            memory.insert(host, found);
        }
    }

    /// `addr` with the name at `at` replaced by what it stands for: addresses that may themselves
    /// carry a name. Those this build has no transport for are left out.
    pub(super) async fn step(&self, addr: Multiaddr, at: usize) -> Result<Vec<Multiaddr>, String> {
        let name = addr.iter().nth(at);
        let (host, wanted): (_, fn(&IpAddr) -> bool) = match &name {
            Some(Protocol::Dns(host)) => (host, |_| true),
            Some(Protocol::Dns4(host)) => (host, IpAddr::is_ipv4),
            Some(Protocol::Dns6(host)) => (host, IpAddr::is_ipv6),
            Some(Protocol::Dnsaddr(host)) => {
                let suffix: Multiaddr = addr.iter().skip(at + 1).collect();
                let records = self.names.dnsaddr_records(host).await?;
                return Ok(records
                    .iter()
                    .filter_map(|record| record.strip_prefix("dnsaddr=")?.parse().ok())
                    .filter(|given: &Multiaddr| given.ends_with(&suffix) && over_tcp(given))
                    .take(MAX_ADDRESSES_PER_NAME)
                    .map(|given| addr.iter().take(at).chain(given.iter()).collect())
                    .collect());
            }
            _ => return Err(format!("{addr} has no name at {at}")),
        };
        let found = self.names.addresses(host).await?;
        Ok(found
            .into_iter()
            .filter(wanted)
            .take(MAX_ADDRESSES_PER_NAME)
            .filter_map(|ip| addr.replace(at, |_| Some(ip.into())))
            .collect())
    }
}

/// Where the first name of `addr` is.
pub(super) fn name_at(addr: &Multiaddr) -> Option<usize> {
    addr.iter().position(|part| {
        matches!(
            part,
            Protocol::Dns(_) | Protocol::Dns4(_) | Protocol::Dns6(_) | Protocol::Dnsaddr(_)
        )
    })
}

fn dnsaddr_host(addr: &Multiaddr) -> Option<String> {
    match addr.iter().next() {
        Some(Protocol::Dnsaddr(host)) => Some(host.into_owned()),
        _ => None,
    }
}

/// Whether `addr` is for the peer that `asked` names, where it names one.
fn ends_like(addr: &Multiaddr, asked: &Multiaddr) -> bool {
    addr.ends_with(&asked.iter().skip(1).collect())
}

/// Whether `addr` is plain TCP, or may turn out to be: the WebAssembly build has no transport for
/// QUIC or a WebSocket, so nobody is asked for the name in front of one.
fn over_tcp(addr: &Multiaddr) -> bool {
    addr.iter().all(|part| {
        matches!(
            part,
            Protocol::Ip4(_)
                | Protocol::Ip6(_)
                | Protocol::Dns(_)
                | Protocol::Dns4(_)
                | Protocol::Dns6(_)
                | Protocol::Dnsaddr(_)
                | Protocol::Tcp(_)
                | Protocol::P2p(_)
        )
    })
}
