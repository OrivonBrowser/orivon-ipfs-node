//! What a name in a peer's address stands for, for the WebAssembly build: `/dns`, `/dns4` and
//! `/dns6` are answered by the host the node runs on, `/dnsaddr` by the TXT lookup over
//! DNS-over-HTTPS that DNSLink uses.
//!
//! [`Transport`] puts it under a swarm. Every name of an address is asked at the same time, and
//! every address they give is dialled as soon as it is known, so that a name or an address that
//! says nothing holds back no other one.

use std::net::IpAddr;
use std::sync::Arc;

use async_trait::async_trait;
use orivon_ipfs_namesys::{host_lookup, CloudflareDohResolver, DnsTxtResolver};

mod resolver;
mod transport;
#[cfg(test)]
mod transport_tests;

pub use resolver::Resolver;
pub use transport::{Error, Transport};

/// The name a `/dnsaddr/<host>` address has its TXT records under.
const DNSADDR_PREFIX: &str = "_dnsaddr.";

/// The two questions a peer's address can ask.
#[async_trait]
pub trait Names: std::fmt::Debug + Send + Sync {
    /// The IP addresses of `host`, of both families.
    async fn addresses(&self, host: &str) -> Result<Vec<IpAddr>, String>;

    /// The TXT records that say what `/dnsaddr/<host>` stands for.
    async fn dnsaddr_records(&self, host: &str) -> Result<Vec<String>, String>;
}

/// `/dnsaddr` over DNS-over-HTTPS, IP addresses from the host.
#[derive(Debug, Default)]
pub struct HostNames(CloudflareDohResolver);

#[async_trait]
impl Names for HostNames {
    async fn addresses(&self, host: &str) -> Result<Vec<IpAddr>, String> {
        host_lookup::addresses(host)
            .await
            .map_err(|err| err.to_string())
    }

    async fn dnsaddr_records(&self, host: &str) -> Result<Vec<String>, String> {
        DohNames::records(&self.0, host).await
    }
}

/// Both over DNS-over-HTTPS.
#[derive(Debug, Default)]
pub struct DohNames(CloudflareDohResolver);

impl DohNames {
    async fn records(resolver: &CloudflareDohResolver, host: &str) -> Result<Vec<String>, String> {
        resolver
            .txt_lookup(&format!("{DNSADDR_PREFIX}{host}"))
            .await
            .map_err(|err| err.to_string())
    }
}

#[async_trait]
impl Names for DohNames {
    async fn addresses(&self, host: &str) -> Result<Vec<IpAddr>, String> {
        self.0.ip_lookup(host).await.map_err(|err| err.to_string())
    }

    async fn dnsaddr_records(&self, host: &str) -> Result<Vec<String>, String> {
        Self::records(&self.0, host).await
    }
}

/// The names of this build: a native one has no host to ask but the operating system, whose DNS a
/// peer's addresses are not told to.
pub fn names() -> Arc<dyn Names> {
    if cfg!(target_os = "wasi") {
        Arc::new(HostNames::default())
    } else {
        Arc::new(DohNames::default())
    }
}
