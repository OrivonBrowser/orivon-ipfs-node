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
    /// What each address a swarm starts from last stood for. Its keys are set once, so it cannot
    /// grow.
    remembered: Arc<Mutex<HashMap<Multiaddr, Vec<Multiaddr>>>>,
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

    /// Keeps, for as long as this resolver or a clone of it lives, what each of `starting` stood
    /// for: that is dialled at once the next time, beside a new lookup. Each is as a swarm dials
    /// it, the peer's id included.
    pub fn remembering(self, starting: impl IntoIterator<Item = Multiaddr>) -> Self {
        let named = starting.into_iter().filter(|addr| name_at(addr).is_some());
        self.memory().extend(named.map(|addr| (addr, Vec::new())));
        self
    }

    /// Whether `addr` is one of those a swarm starts from.
    pub(super) fn starts_from(&self, addr: &Multiaddr) -> bool {
        self.memory().contains_key(addr)
    }

    fn memory(&self) -> std::sync::MutexGuard<'_, HashMap<Multiaddr, Vec<Multiaddr>>> {
        self.remembered
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn recall(&self, asked: &Multiaddr) -> Vec<Multiaddr> {
        self.memory().get(asked).cloned().unwrap_or_default()
    }

    /// `found` is what a lookup of `asked` has given so far.
    pub(super) fn remember(&self, asked: &Multiaddr, found: &[Multiaddr]) {
        if let Some(kept) = self.memory().get_mut(asked) {
            *kept = found.iter().take(MAX_ADDRESSES_PER_NAME).cloned().collect();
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

/// Whether `addr` is plain TCP, or may turn out to be: the WebAssembly build has no transport for
/// QUIC or a WebSocket, so nobody is asked for the name in front of one.
pub(super) fn over_tcp(addr: &Multiaddr) -> bool {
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
