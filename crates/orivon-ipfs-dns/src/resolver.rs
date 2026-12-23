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
    /// The addresses with a name that a swarm starts from. They are set once, so this cannot grow.
    starting: Arc<Mutex<HashMap<Multiaddr, Starting>>>,
}

#[derive(Debug, Default)]
struct Starting {
    /// What it stood for the last time.
    stood_for: Vec<Multiaddr>,
    /// It is a `/dnsaddr` name, and its peer has another address.
    spare: bool,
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
            starting: Arc::default(),
        }
    }

    /// Keeps, for as long as this resolver or a clone of it lives, what each of `starting` stood
    /// for: that is dialled at once the next time, beside a new lookup. Each is as a swarm dials
    /// it, the peer's id included.
    pub fn remembering(self, starting: impl IntoIterator<Item = Multiaddr>) -> Self {
        let starting: Vec<_> = starting.into_iter().collect();
        let known_otherwise = |peer| {
            let mut others = starting.iter().filter(|addr| !is_dnsaddr(addr));
            others.any(|addr| addr.iter().last() == peer)
        };
        let named = starting.iter().filter(|addr| name_at(addr).is_some());
        self.starting().extend(named.map(|addr| {
            let spare = is_dnsaddr(addr) && known_otherwise(addr.iter().last());
            let stood_for = Vec::new();
            (addr.clone(), Starting { stood_for, spare })
        }));
        self
    }

    /// Whether a swarm starts from `addr`, and if so whether it is spare.
    pub(super) fn starts_from(&self, addr: &Multiaddr) -> Option<bool> {
        self.starting().get(addr).map(|starting| starting.spare)
    }

    fn starting(&self) -> std::sync::MutexGuard<'_, HashMap<Multiaddr, Starting>> {
        self.starting
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn recall(&self, asked: &Multiaddr) -> Vec<Multiaddr> {
        let starting = self.starting();
        let stood_for = starting.get(asked).map(|asked| asked.stood_for.clone());
        stood_for.unwrap_or_default()
    }

    /// `found` is what a lookup of `asked` has given so far.
    pub(super) fn remember(&self, asked: &Multiaddr, found: &[Multiaddr]) {
        if let Some(starting) = self.starting().get_mut(asked) {
            starting.stood_for = found.iter().take(MAX_ADDRESSES_PER_NAME).cloned().collect();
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

fn is_dnsaddr(addr: &Multiaddr) -> bool {
    matches!(addr.iter().next(), Some(Protocol::Dnsaddr(_)))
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
