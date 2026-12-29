use cid::Cid;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use libp2p::kad::{
    self, store::MemoryStore, store::RecordStore, GetProvidersOk, GetRecordError, GetRecordOk,
    QueryResult,
};
use libp2p::multiaddr::Protocol;
use libp2p::swarm::dial_opts::{DialOpts, PeerCondition};
use libp2p::swarm::{NetworkBehaviour, SwarmEvent};
use libp2p::{connection_limits, identify, noise, ping, yamux, Multiaddr, PeerId};
use orivon_ipfs_namesys::{
    ipns_dht_record_key, verify_ipns_record, IpnsRecord, IpnsResolver, NamesysError,
};
// The `libp2p` facade doesn't re-export `tcp`/`dns`/`tls` for ANY wasm32
// target (see the Cargo.toml comment on the direct wasi dependencies
// below); build_named_dht_swarm depends on libp2p-tcp directly there and has
// the names of orivon-ipfs-dns, and drops the TLS security upgrade (noise only).
#[cfg(not(target_os = "wasi"))]
use libp2p::{tcp, tls, SwarmBuilder};
#[cfg(target_os = "wasi")]
use libp2p_tcp as tcp;
use serde::Deserialize;
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thiserror::Error;
use url::Url;

// A swarm with names of its own (`build_named_dht_swarm`: the wasm node's, and the tests' walks)
// dials through it. The native swarm builder keeps the library's own TCP transport and does not
// draw on the budget.
mod dht_sockets;

pub const DEFAULT_DELEGATED_ROUTER: &str = "https://delegated-ipfs.dev/routing/v1";
pub const DEFAULT_DHT_QUERY_TIMEOUT: Duration = Duration::from_secs(25);
pub const DEFAULT_MAX_DHT_PROVIDERS: usize = 32;
/// The longest a delegated lookup may go without a byte, and the longest it may
/// take in all while bytes keep arriving. The second leaves the rest of a
/// request's time for fetching the block.
const DELEGATED_ROUTING_SILENCE: Duration = Duration::from_secs(15);
const DELEGATED_ROUTING_CEILING: Duration = Duration::from_secs(20);
const MAX_DELEGATED_ROUTING_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_DELEGATED_ROUTING_PROVIDERS: usize = 64;
const STREAMING_DELEGATED_HTTP_PROVIDER_TARGET: usize = 3;
const STREAMING_DELEGATED_FIRST_HTTP_PROVIDER_GRACE: Duration = Duration::from_millis(100);
const STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET: usize = 4;
const STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_GRACE: Duration = Duration::from_millis(125);
const ENABLE_STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_ENV: &str =
    "ORIVON_IPFS_ENABLE_STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET";
const STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_MIN_ELAPSED_ENV: &str =
    "ORIVON_IPFS_STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_MIN_ELAPSED_MS";
const LAB_DROP_HTTP_PROVIDERS_FOR_CIDS_ENV: &str = "ORIVON_IPFS_LAB_DROP_HTTP_PROVIDERS_FOR_CIDS";
const SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER: Duration = Duration::from_millis(750);
const SINGLE_DELEGATED_SELF_HEDGE_AFTER_MS_ENV: &str =
    "ORIVON_IPFS_SINGLE_DELEGATED_SELF_HEDGE_AFTER_MS";
const DISABLE_SINGLE_DELEGATED_SELF_HEDGE_ENV: &str =
    "ORIVON_IPFS_DISABLE_SINGLE_DELEGATED_SELF_HEDGE";
const MIN_DELEGATED_BITSWAP_PROVIDER_DIVERSITY: usize = 2;
const LOW_DIVERSITY_DELEGATED_MERGE_TIMEOUT: Duration = Duration::from_millis(750);
const EMPTY_DELEGATED_PROVIDER_RETRY_DELAY: Duration = Duration::from_millis(100);
// A walk asks a hundred peers, most of which never answer, so it needs many dials at once and
// must not hold on to the ones that did: a limit it reaches makes its later dials fail, and a walk
// whose dials fail never reaches the peers nearest the key. A walk alone has these limits to
// itself. Every walk of the process also takes the sockets of its TCP dials from one budget
// (`DHT_SOCKETS`), so that walks running together leave room for the other sockets the node opens.
const DHT_CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const DHT_IDLE_CONNECTION_TIMEOUT: Duration = Duration::from_secs(5);
const DHT_MAX_PENDING_OUTGOING_CONNECTIONS: u32 = 32;
const DHT_MAX_ESTABLISHED_CONNECTIONS: u32 = 64;
/// The sockets all DHT walks of the process may hold together: two walks at their fullest, each
/// with its pending dials and its established connections. What the host allows the node beyond
/// that is left to everything else the node opens.
const DHT_SOCKETS: usize = 192;
/// How long a dial waits for a place in that budget before it fails, counted apart from the
/// `DHT_CONNECTION_TIMEOUT` it then has: a dial that fails at once counts as a peer that failed the
/// query, and a walk whose dials fail ends early with a false "not found".
const DHT_SOCKET_WAIT: Duration = Duration::from_secs(5);
const DHT_PARALLELISM: usize = 10;
/// After the first server names a provider it can reach, the walk waits this long for more.
const DHT_PROVIDER_GRACE: Duration = Duration::from_millis(250);
/// The peers the light DHT starts from, as `<address>/p2p/<peer id>`.
pub const DEFAULT_BOOTSTRAP_PEERS: &[&str] = &[
    "/dnsaddr/sg1.bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt",
    "/dnsaddr/sv15.bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
    "/dnsaddr/am6.bootstrap.libp2p.io/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
    "/dnsaddr/ny5.bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
    "/dnsaddr/va1.bootstrap.libp2p.io/p2p/12D3KooWKnDdG3iXw9eTFijk3EWSunZcFi54Zka4wmtqtt6rPxc8",
    // The TCP addresses those five published on 2026-12-23. Any DNS answers these names, while the
    // TXT records of a `/dnsaddr` name take a DNS-over-HTTPS server the network lets through.
    "/dns4/sing-1.bootstrap.ipni.io/tcp/4001/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt",
    "/dns4/chic-1-b.bootstrap.ipni.io/tcp/4011/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
    "/dns4/lith-1.bootstrap.ipni.io/tcp/4001/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
    "/dns4/chic-1.bootstrap.ipni.io/tcp/4001/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
    "/ip4/40.160.9.115/tcp/4001/p2p/12D3KooWKnDdG3iXw9eTFijk3EWSunZcFi54Zka4wmtqtt6rPxc8",
    "/ip6/2604:2dc0:101:100::138f/tcp/4001/p2p/12D3KooWKnDdG3iXw9eTFijk3EWSunZcFi54Zka4wmtqtt6rPxc8",
    // Kubo's own default list carries this one literal-IPv4 address too (mars.i.ipfs.io); it needs
    // no DNS lookup, so a node that cannot resolve a name at all still reaches the DHT.
    "/ip4/104.131.131.82/tcp/4001/p2p/QmaCpDMGvV2BGHeYERUEnRQAwe3N8SzbUtfsmvsqQLuvuJ",
];

#[cfg(not(target_os = "wasi"))]
type HttpClient = reqwest::Client;
#[cfg(target_os = "wasi")]
type HttpClient = ();

#[derive(Debug, Error)]
pub enum RoutingError {
    #[cfg(not(target_os = "wasi"))]
    #[error("http: {0}")]
    Http(#[from] reqwest::Error),
    // reqwest has no WASI backend (see orivon-ipfs-namesys); wasi_http
    // (orivon-ipfs-namesys/src/wasi_http/) replaces it here too. A
    // delegated-endpoint error is still non-fatal to routing overall:
    // AutoRoutingClient falls back to the libp2p Kademlia DHT client, and
    // RoutingMode::LightDht skips delegated routing entirely.
    #[cfg(target_os = "wasi")]
    #[error("http: {0}")]
    Http(#[from] orivon_ipfs_namesys::wasi_http::WasiHttpError),
    #[error("invalid router response: {0}")]
    InvalidResponse(String),
    #[error("invalid provider url: {0}")]
    InvalidProviderUrl(String),
    #[error("dht: {0}")]
    Dht(String),
    #[error("delegated router returned status {0}")]
    Unanswered(u16),
    #[error("dht: the walk ran out before it could tell")]
    WalkUnfinished,
}

pub type Result<T> = std::result::Result<T, RoutingError>;

/// A router that answers one of these has not said whether anybody has the
/// content.
fn status_is_unanswered(status: u16) -> bool {
    status >= 500 || status == 408 || status == 429
}

impl RoutingError {
    /// Whether the lookup did not finish, so that what it did not find may
    /// still be there: nothing may answer or remember it as "nobody has it".
    pub fn unfinished(&self) -> bool {
        match self {
            #[cfg(not(target_os = "wasi"))]
            Self::Http(err) => err
                .status()
                .is_none_or(|status| status_is_unanswered(status.as_u16())),
            #[cfg(target_os = "wasi")]
            Self::Http(err) => !matches!(
                err,
                orivon_ipfs_namesys::wasi_http::WasiHttpError::InvalidUrl(_)
                    | orivon_ipfs_namesys::wasi_http::WasiHttpError::TooLarge(_)
            ),
            Self::Dht(_) | Self::Unanswered(_) | Self::WalkUnfinished => true,
            Self::InvalidResponse(_) | Self::InvalidProviderUrl(_) => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Provider {
    pub id: Option<String>,
    pub addrs: Vec<String>,
    pub http_urls: Vec<Url>,
}

impl Provider {
    pub fn from_parts(id: Option<String>, addrs: Vec<String>) -> Result<Self> {
        let mut http_urls = Vec::new();
        for addr in &addrs {
            if let Some(url) = http_url_from_multiaddr(addr)? {
                http_urls.push(url);
            }
        }
        Ok(Self {
            id,
            addrs,
            http_urls,
        })
    }
}

fn lab_drop_http_providers_for_cid(cid: &Cid, providers: Vec<Provider>) -> Vec<Provider> {
    let env_value = std::env::var_os(LAB_DROP_HTTP_PROVIDERS_FOR_CIDS_ENV);
    lab_drop_http_providers_for_cid_with_env_value(
        cid,
        providers,
        env_value.as_deref().and_then(|value| value.to_str()),
    )
}

fn lab_drop_http_providers_for_cid_with_env_value(
    cid: &Cid,
    mut providers: Vec<Provider>,
    env_value: Option<&str>,
) -> Vec<Provider> {
    if !lab_drop_http_providers_for_cid_from_env_value(cid, env_value) {
        return providers;
    }
    let dropped_http_provider_count: usize = providers
        .iter()
        .map(|provider| provider.http_urls.len())
        .sum();
    if dropped_http_provider_count == 0 {
        return providers;
    }
    for provider in &mut providers {
        provider.http_urls.clear();
    }
    tracing::info!(
        phase = "lab_http_provider_drop",
        cid = %cid,
        provider_count = providers.len(),
        dropped_http_provider_count,
        env = LAB_DROP_HTTP_PROVIDERS_FOR_CIDS_ENV
    );
    providers
}

fn lab_drop_http_providers_for_cid_from_env_value(cid: &Cid, env_value: Option<&str>) -> bool {
    let cid = cid.to_string();
    env_value
        .into_iter()
        .flat_map(|value| value.split(|ch: char| ch == ',' || ch == ';' || ch.is_whitespace()))
        .any(|value| {
            let value = value.trim();
            value == "*" || value == cid
        })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RoutingStats {
    pub delegated_provider_lookups: u64,
    pub delegated_provider_results: u64,
    pub delegated_provider_errors: u64,
    pub dht_provider_lookups: u64,
    pub dht_provider_results: u64,
    pub dht_provider_errors: u64,
}

#[derive(Debug, Clone, Default)]
pub struct RoutingStatsHandle {
    inner: Arc<RoutingStatsInner>,
}

#[derive(Debug, Default)]
struct RoutingStatsInner {
    delegated_provider_lookups: AtomicU64,
    delegated_provider_results: AtomicU64,
    delegated_provider_errors: AtomicU64,
    dht_provider_lookups: AtomicU64,
    dht_provider_results: AtomicU64,
    dht_provider_errors: AtomicU64,
}

impl RoutingStatsHandle {
    pub fn snapshot(&self) -> RoutingStats {
        RoutingStats {
            delegated_provider_lookups: self
                .inner
                .delegated_provider_lookups
                .load(Ordering::Relaxed),
            delegated_provider_results: self
                .inner
                .delegated_provider_results
                .load(Ordering::Relaxed),
            delegated_provider_errors: self.inner.delegated_provider_errors.load(Ordering::Relaxed),
            dht_provider_lookups: self.inner.dht_provider_lookups.load(Ordering::Relaxed),
            dht_provider_results: self.inner.dht_provider_results.load(Ordering::Relaxed),
            dht_provider_errors: self.inner.dht_provider_errors.load(Ordering::Relaxed),
        }
    }

    fn record_delegated_lookup(&self) {
        self.inner
            .delegated_provider_lookups
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_delegated_result(&self, provider_count: usize) {
        self.inner
            .delegated_provider_results
            .fetch_add(provider_count as u64, Ordering::Relaxed);
    }

    fn record_delegated_error(&self) {
        self.inner
            .delegated_provider_errors
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_dht_lookup(&self) {
        self.inner
            .dht_provider_lookups
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_dht_result(&self, provider_count: usize) {
        self.inner
            .dht_provider_results
            .fetch_add(provider_count as u64, Ordering::Relaxed);
    }

    fn record_dht_error(&self) {
        self.inner
            .dht_provider_errors
            .fetch_add(1, Ordering::Relaxed);
    }
}

mod answers;
mod walks;

use answers::Gathering;
pub use answers::{Answers, LaterAnswers, Lookup, Transports};

#[derive(Debug, Clone)]
pub enum ProviderRoutingClient {
    Offline,
    Delegated(DelegatedRoutingClient),
    Auto(AutoRoutingClient),
    LightDht(LightDhtClient),
    Observed {
        inner: Box<ProviderRoutingClient>,
        stats: RoutingStatsHandle,
    },
}

impl ProviderRoutingClient {
    pub async fn providers(&self, cid: &Cid) -> Result<Vec<Provider>> {
        Ok(self.lookup(cid).await?.providers)
    }

    /// The first answer good enough to fetch from, with whatever the
    /// directories asked still have to say.
    pub async fn lookup(&self, cid: &Cid) -> Result<Lookup> {
        let mut lookup = match self {
            Self::Offline => Lookup::default(),
            Self::Delegated(client) => client.lookup(cid).await?,
            Self::Auto(client) => client.lookup(cid, None).await?,
            Self::LightDht(client) => client.providers(cid).await?.into(),
            Self::Observed { inner, stats } => inner.lookup_with_stats(cid, stats).await?,
        };
        lookup.providers = lab_drop_http_providers_for_cid(cid, lookup.providers);
        Ok(lookup)
    }

    /// Every directory's answer, joined: what is left to ask once the
    /// providers a lookup named have all failed. The network is
    /// [`Self::network`], so that neither waits for the other.
    pub async fn directories(&self, cid: &Cid, until: Instant) -> Answers {
        match self {
            Self::Offline | Self::LightDht(_) => Answers::default(),
            Self::Delegated(client) => client.every_answer(cid, until).await,
            Self::Auto(client) => client.delegated.every_answer(cid, until).await,
            Self::Observed { inner, stats } => {
                stats.record_delegated_lookup();
                let answers = Box::pin(inner.directories(cid, until)).await;
                match &answers.cut_short {
                    Some(_) => stats.record_delegated_error(),
                    None => stats.record_delegated_result(answers.providers.len()),
                }
                answers.map(|providers| lab_drop_http_providers_for_cid(cid, providers))
            }
        }
    }

    /// What the network itself knows, asked of it alone.
    pub async fn network(&self, cid: &Cid, until: Instant) -> Answers {
        let dht = match self {
            Self::Offline | Self::Delegated(_) => return Answers::default(),
            Self::Auto(client) => &client.dht,
            Self::LightDht(client) => client,
            Self::Observed { inner, stats } => {
                stats.record_dht_lookup();
                let answers = Box::pin(inner.network(cid, until)).await;
                match &answers.cut_short {
                    Some(_) => stats.record_dht_error(),
                    None => stats.record_dht_result(answers.providers.len()),
                }
                return answers.map(|providers| lab_drop_http_providers_for_cid(cid, providers));
            }
        };
        let mut dht = dht.clone();
        // The providers known so far have failed: a walk from more peers meets others.
        dht.at_least = walks::Takes::Name;
        let within = until.saturating_duration_since(Instant::now());
        match tokio::time::timeout(within, dht.providers(cid)).await {
            Ok(Ok(providers)) => providers.into(),
            Ok(Err(err)) => Answers::cut_short(err.to_string()),
            Err(_) => Answers::cut_short(RoutingError::WalkUnfinished.to_string()),
        }
    }

    /// The block was fetched: what the network is still being asked about it is not needed.
    pub fn no_longer_needed(&self, cid: &Cid) {
        match self {
            Self::Offline | Self::Delegated(_) => {}
            Self::Auto(client) => client.dht.walks.no_longer_needed(cid),
            Self::LightDht(client) => client.walks.no_longer_needed(cid),
            Self::Observed { inner, .. } => inner.no_longer_needed(cid),
        }
    }

    pub fn with_stats(self, stats: RoutingStatsHandle) -> Self {
        match self {
            Self::Observed { inner, .. } => Self::Observed { inner, stats },
            other => Self::Observed {
                inner: Box::new(other),
                stats,
            },
        }
    }

    async fn lookup_with_stats(&self, cid: &Cid, stats: &RoutingStatsHandle) -> Result<Lookup> {
        match self {
            Self::Offline => Ok(Lookup::default()),
            Self::Delegated(client) => {
                stats.record_delegated_lookup();
                match client.lookup(cid).await {
                    Ok(lookup) => {
                        stats.record_delegated_result(lookup.providers.len());
                        Ok(lookup)
                    }
                    Err(err) => {
                        stats.record_delegated_error();
                        Err(err)
                    }
                }
            }
            Self::Auto(client) => client.lookup(cid, Some(stats)).await,
            Self::LightDht(client) => {
                stats.record_dht_lookup();
                match client.providers(cid).await {
                    Ok(providers) => {
                        stats.record_dht_result(providers.len());
                        Ok(providers.into())
                    }
                    Err(err) => {
                        stats.record_dht_error();
                        Err(err)
                    }
                }
            }
            Self::Observed { .. } => Err(RoutingError::InvalidResponse(
                "nested observed routing clients are unsupported".into(),
            )),
        }
    }
}

impl From<DelegatedRoutingClient> for ProviderRoutingClient {
    fn from(client: DelegatedRoutingClient) -> Self {
        Self::Delegated(client)
    }
}

impl From<AutoRoutingClient> for ProviderRoutingClient {
    fn from(client: AutoRoutingClient) -> Self {
        Self::Auto(client)
    }
}

impl From<LightDhtClient> for ProviderRoutingClient {
    fn from(client: LightDhtClient) -> Self {
        Self::LightDht(client)
    }
}

#[derive(Debug, Clone)]
pub struct DelegatedRoutingClient {
    endpoints: Vec<String>,
    client: HttpClient,
    #[cfg_attr(not(target_os = "wasi"), allow(dead_code))]
    silence: Duration,
    #[cfg_attr(not(target_os = "wasi"), allow(dead_code))]
    ceiling: Duration,
    transports: Transports,
}

impl Default for DelegatedRoutingClient {
    fn default() -> Self {
        Self::new(DEFAULT_DELEGATED_ROUTER)
    }
}

impl DelegatedRoutingClient {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self::with_endpoints([endpoint])
    }

    pub fn with_endpoints<I, S>(endpoints: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut endpoints = endpoints
            .into_iter()
            .map(|endpoint| endpoint.into().trim_end_matches('/').to_string())
            .filter(|endpoint| !endpoint.is_empty())
            .collect::<Vec<_>>();
        if endpoints.is_empty() {
            endpoints.push(DEFAULT_DELEGATED_ROUTER.to_string());
        }
        Self {
            endpoints,
            client: lookup_http_client(DELEGATED_ROUTING_SILENCE, DELEGATED_ROUTING_CEILING),
            silence: DELEGATED_ROUTING_SILENCE,
            ceiling: DELEGATED_ROUTING_CEILING,
            transports: Transports::BUILD,
        }
    }

    /// Judges answers by another build's transports than this one's.
    pub fn with_transports(mut self, transports: Transports) -> Self {
        self.transports = transports;
        self
    }

    /// The longest a lookup may go without a byte, and take in all.
    pub fn with_limits(mut self, silence: Duration, ceiling: Duration) -> Self {
        self.client = lookup_http_client(silence, ceiling);
        self.silence = silence;
        self.ceiling = ceiling;
        self
    }

    pub async fn providers(&self, cid: &Cid) -> Result<Vec<Provider>> {
        Ok(self.lookup(cid).await?.providers)
    }

    async fn lookup(&self, cid: &Cid) -> Result<Lookup> {
        if self.endpoints.len() == 1 {
            let providers = if single_delegated_endpoint_self_hedge_enabled() {
                self.providers_from_single_endpoint_with_self_hedge(cid)
                    .await?
            } else {
                self.providers_from_endpoint(&self.endpoints[0], cid)
                    .await?
            };
            return Ok(providers.into());
        }
        let mut gathering = Gathering::start(self, cid);
        gathering.enough().await?;
        let providers = gathering.outcome()?;
        Ok(gathering.lookup(providers))
    }

    async fn every_answer(&self, cid: &Cid, until: Instant) -> Answers {
        Gathering::start(self, cid).all(until).await
    }

    async fn providers_from_single_endpoint_with_self_hedge(
        &self,
        cid: &Cid,
    ) -> Result<Vec<Provider>> {
        let endpoint = self.endpoints[0].as_str();
        let started = Instant::now();
        let mut pending = FuturesUnordered::new();
        pending.push(self.providers_from_endpoint_attempt(endpoint, cid, 0));
        let self_hedge_after = single_delegated_endpoint_self_hedge_after();
        let hedge = tokio::time::sleep(self_hedge_after);
        tokio::pin!(hedge);
        let mut hedge_fired = false;
        let mut attempted_request_count = 1usize;
        let mut empty_response_count = 0usize;
        let mut error_count = 0usize;
        let mut first_error = None;

        while !pending.is_empty() {
            tokio::select! {
                biased;

                result = pending.next() => {
                    let Some((attempt, result)) = result else {
                        break;
                    };
                    match result {
                        Ok(providers) => {
                            empty_response_count += usize::from(providers.is_empty());
                            if hedge_fired {
                                tracing::info!(
                                    phase = "delegated_provider_self_hedge_result",
                                    cid = %cid,
                                    endpoint,
                                    ok = true,
                                    provider_count = providers.len(),
                                    winner_attempt = attempt,
                                    attempted_request_count,
                                    empty_response_count,
                                    error_count,
                                    hedge_fired,
                                    elapsed_ms = started.elapsed().as_millis()
                                );
                            }
                            return Ok(providers);
                        }
                        Err(err) => {
                            error_count += 1;
                            if first_error.is_none() {
                                first_error = Some(err);
                            }
                        }
                    }
                }
                _ = &mut hedge, if !hedge_fired => {
                    hedge_fired = true;
                    attempted_request_count += 1;
                    tracing::info!(
                        phase = "delegated_provider_self_hedge",
                        cid = %cid,
                        endpoint,
                        timeout_ms = self_hedge_after.as_millis(),
                        reason = "slow_single_endpoint"
                    );
                    pending.push(self.providers_from_endpoint_attempt(endpoint, cid, 1));
                }
            }
        }

        let error = first_error.unwrap_or_else(|| {
            RoutingError::InvalidResponse("no delegated routing endpoint response".into())
        });
        if hedge_fired {
            tracing::info!(
                phase = "delegated_provider_self_hedge_result",
                cid = %cid,
                endpoint,
                ok = false,
                error = %error,
                attempted_request_count,
                empty_response_count,
                error_count,
                hedge_fired,
                elapsed_ms = started.elapsed().as_millis()
            );
        }
        Err(error)
    }

    async fn providers_from_endpoint_attempt(
        &self,
        endpoint: &str,
        cid: &Cid,
        attempt: usize,
    ) -> (usize, Result<Vec<Provider>>) {
        (attempt, self.providers_from_endpoint(endpoint, cid).await)
    }

    // The wasi arm buffers the whole (size-bounded) response and hands it to
    // `parse_provider_response`, which already accepts both response shapes
    // (a single `{"Providers": [...]}` object or newline-delimited records)
    // -- it does not reproduce the native arm's streaming early-return
    // heuristics (`should_return_streamed_providers`, the direct-bitswap
    // grace window): those only shave latency off an already-successful
    // lookup, they are not needed for a delegated lookup to succeed at all.
    #[cfg(target_os = "wasi")]
    async fn providers_from_endpoint(&self, endpoint: &str, cid: &Cid) -> Result<Vec<Provider>> {
        let started = Instant::now();
        let lookup_cid = delegated_lookup_cid(cid);
        let url = format!("{endpoint}/providers/{lookup_cid}");
        let result = async {
            let response = tokio::time::timeout(
                self.ceiling,
                orivon_ipfs_namesys::wasi_http::get_while_moving(
                    &url,
                    &[("accept", "application/x-ndjson, application/json")],
                    self.silence,
                    MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                ),
            )
            .await
            .map_err(|_| orivon_ipfs_namesys::wasi_http::WasiHttpError::TooSlow)??;
            if response.status == 404 {
                return Ok(no_providers_response());
            }
            if status_is_unanswered(response.status) {
                return Err(RoutingError::Unanswered(response.status));
            }
            if response.status >= 400 {
                return Err(RoutingError::InvalidResponse(format!(
                    "delegated router returned status {}",
                    response.status
                )));
            }
            let body = std::str::from_utf8(&response.body)
                .map_err(|err| RoutingError::InvalidResponse(err.to_string()))?;
            let providers = limit_delegated_providers(parse_provider_response(body)?);
            Ok(LimitedProviderResponse {
                stats: DelegatedResponseStats {
                    bytes_read: response.body.len(),
                    line_count: body.lines().filter(|line| !line.trim().is_empty()).count(),
                    http_provider_count: http_provider_url_count(&providers),
                    ..Default::default()
                },
                providers,
            })
        }
        .await;
        match &result {
            Ok(response) => tracing::info!(
                phase = "delegated_provider_lookup",
                cid = %cid,
                endpoint,
                ok = true,
                provider_count = response.providers.len(),
                response_bytes = response.stats.bytes_read,
                elapsed_ms = started.elapsed().as_millis()
            ),
            Err(err) => tracing::info!(
                phase = "delegated_provider_lookup",
                cid = %cid,
                endpoint,
                ok = false,
                error = %err,
                elapsed_ms = started.elapsed().as_millis()
            ),
        }
        result.map(|response| response.providers)
    }

    #[cfg(not(target_os = "wasi"))]
    async fn providers_from_endpoint(&self, endpoint: &str, cid: &Cid) -> Result<Vec<Provider>> {
        let started = Instant::now();
        let result = async {
            let lookup_cid = delegated_lookup_cid(cid);
            let url = format!("{endpoint}/providers/{lookup_cid}");
            let response = self
                .client
                .get(url)
                .header("accept", "application/x-ndjson, application/json")
                .send()
                .await?;
            let response_headers_elapsed_ms = started.elapsed().as_millis();
            if response.status() == reqwest::StatusCode::NOT_FOUND {
                return Ok((no_providers_response(), response_headers_elapsed_ms));
            }
            let response = limited_response_providers(
                response.error_for_status()?,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
            )
            .await?;
            Ok((response, response_headers_elapsed_ms))
        }
        .await;
        match &result {
            Ok((response, response_headers_elapsed_ms)) => tracing::info!(
                phase = "delegated_provider_lookup",
                cid = %cid,
                endpoint,
                ok = true,
                provider_count = response.providers.len(),
                http_provider_count = response.stats.http_provider_count,
                response_bytes = response.stats.bytes_read,
                response_lines = response.stats.line_count,
                response_headers_elapsed_ms,
                response_first_chunk_seen = response.stats.first_chunk_elapsed.is_some(),
                response_first_chunk_elapsed_ms = response
                    .stats
                    .first_chunk_elapsed
                    .map(|elapsed| response_headers_elapsed_ms + elapsed.as_millis())
                    .unwrap_or_default(),
                response_first_http_provider_seen = response
                    .stats
                    .first_http_provider_elapsed
                    .is_some(),
                response_first_http_provider_elapsed_ms = response
                    .stats
                    .first_http_provider_elapsed
                    .map(|elapsed| response_headers_elapsed_ms + elapsed.as_millis())
                    .unwrap_or_default(),
                response_target_met = response.stats.target_met_elapsed.is_some(),
                response_target_kind = response.stats.target_kind.unwrap_or("none"),
                response_target_returned_early = response.stats.target_returned_early,
                response_target_met_elapsed_ms = response
                    .stats
                    .target_met_elapsed
                    .map(|elapsed| response_headers_elapsed_ms + elapsed.as_millis())
                    .unwrap_or_default(),
                elapsed_ms = started.elapsed().as_millis()
            ),
            Err(err) => tracing::info!(
                phase = "delegated_provider_lookup",
                cid = %cid,
                endpoint,
                ok = false,
                error = %err,
                elapsed_ms = started.elapsed().as_millis()
            ),
        }
        result.map(|(response, _)| response.providers)
    }
}

/// An endpoint's 404 is the Delegated Routing V1 answer "no records found": an answer that lists
/// no provider, not a failure.
fn no_providers_response() -> LimitedProviderResponse {
    LimitedProviderResponse {
        providers: Vec::new(),
        stats: DelegatedResponseStats::default(),
    }
}

/// Whether a delegated lookup failed on a connection that could not be made or broke before the
/// service answered, which a new one may put right. A failure that carries a response (a status
/// other than 404, a body that is not a provider list) is not one, nor is a service that was silent
/// for as long as a lookup waits (`DELEGATED_ROUTING_SILENCE`). The wasi client reports a body that
/// breaks as it reports a request that does, so there it counts as no response.
fn delegated_connection_failed(err: &RoutingError) -> bool {
    match err {
        #[cfg(not(target_os = "wasi"))]
        RoutingError::Http(err) => (err.is_request() || err.is_connect()) && !err.is_timeout(),
        #[cfg(target_os = "wasi")]
        RoutingError::Http(err) => {
            use orivon_ipfs_namesys::wasi_http::WasiHttpError;
            matches!(
                err,
                WasiHttpError::Dns { .. }
                    | WasiHttpError::NoAddress(_)
                    | WasiHttpError::Connect(_)
                    | WasiHttpError::Tls(_)
                    | WasiHttpError::Http(_)
            )
        }
        _ => false,
    }
}

fn delegated_lookup_cid(cid: &Cid) -> String {
    Cid::new_v1(cid.codec(), *cid.hash()).to_string()
}

fn single_delegated_endpoint_self_hedge_enabled() -> bool {
    std::env::var_os(DISABLE_SINGLE_DELEGATED_SELF_HEDGE_ENV).is_none()
}

fn single_delegated_endpoint_self_hedge_after() -> Duration {
    single_delegated_endpoint_self_hedge_after_from_env_value(
        std::env::var_os(SINGLE_DELEGATED_SELF_HEDGE_AFTER_MS_ENV)
            .as_deref()
            .and_then(|value| value.to_str()),
    )
}

fn single_delegated_endpoint_self_hedge_after_from_env_value(value: Option<&str>) -> Duration {
    value
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER)
}

#[derive(Debug, Clone)]
pub struct AutoRoutingClient {
    delegated: DelegatedRoutingClient,
    dht: LightDhtClient,
}

impl Default for AutoRoutingClient {
    fn default() -> Self {
        Self::new(DelegatedRoutingClient::default(), LightDhtClient::default())
    }
}

impl AutoRoutingClient {
    pub fn new(delegated: DelegatedRoutingClient, dht: LightDhtClient) -> Self {
        Self { delegated, dht }
    }

    pub async fn providers(&self, cid: &Cid) -> Result<Vec<Provider>> {
        Ok(self.lookup(cid, None).await?.providers)
    }

    /// Asks the delegated routing service and the light DHT at the same time.
    /// The first answer naming a provider this build can dial is the result and
    /// the other lookup is dropped, though directories already asked are still
    /// heard. Any other answer waits for the other one, and when neither names
    /// one, both are joined. When neither names anybody the result is: an error
    /// naming both when both failed; the delegated failure when only the service
    /// failed (the DHT finding nobody does not make the lookup an empty one);
    /// otherwise what the DHT reported. A walk that ran out does not undo a
    /// service that answered "none".
    async fn lookup(&self, cid: &Cid, stats: Option<&RoutingStatsHandle>) -> Result<Lookup> {
        let transports = self.delegated.transports;
        let mut gathering = Gathering::start(&self.delegated, cid);
        let mut delegated_done: Option<Result<Vec<Provider>>> = None;
        let mut dht_done: Option<Result<Vec<Provider>>> = None;
        let mut found = None;
        {
            let delegated_arm = self.delegated_lookup(cid, &mut gathering, stats);
            let dht_arm = self.dht_lookup(cid, stats);
            tokio::pin!(delegated_arm, dht_arm);
            while delegated_done.is_none() || dht_done.is_none() {
                tokio::select! {
                    result = &mut delegated_arm, if delegated_done.is_none() => {
                        match result {
                            Ok(providers) if transports.any_usable(&providers) => {
                                found = Some((providers, false));
                                break;
                            }
                            other => delegated_done = Some(other),
                        }
                    }
                    result = &mut dht_arm, if dht_done.is_none() => {
                        match result {
                            Ok(providers) if transports.any_usable(&providers) => {
                                found = Some((providers, true));
                                break;
                            }
                            other => dht_done = Some(other),
                        }
                    }
                }
            }
        }
        if let Some((mut providers, from_dht)) = found {
            if !from_dht {
                self.dht.walks.no_longer_needed(cid);
            }
            if from_dht {
                let heard = match delegated_done {
                    Some(Ok(heard)) => heard,
                    _ => gathering.heard(),
                };
                providers = merge_provider_lists(providers, heard)?;
            }
            return Ok(gathering.lookup(providers));
        }
        let mut held = Vec::new();
        for answer in [&delegated_done, &dht_done].into_iter().flatten().flatten() {
            held = merge_provider_lists(held, answer.clone())?;
        }
        if !held.is_empty() {
            return Ok(gathering.lookup(held));
        }
        match (delegated_done, dht_done) {
            (Some(Ok(_)), Some(Err(RoutingError::WalkUnfinished))) => Ok(Vec::new()),
            (Some(Err(delegated_err)), Some(Err(dht_err))) => Err(RoutingError::Dht(format!(
                "delegated routing failed ({delegated_err}); light DHT failed ({dht_err})"
            ))),
            (Some(Err(delegated_err)), Some(Ok(_))) => Err(delegated_err),
            (_, Some(dht_result)) => dht_result,
            (Some(delegated_result), None) => delegated_result,
            (None, None) => Ok(Vec::new()),
        }
        .map(|providers| gathering.lookup(providers))
    }

    async fn delegated_lookup(
        &self,
        cid: &Cid,
        gathering: &mut Gathering,
        stats: Option<&RoutingStatsHandle>,
    ) -> Result<Vec<Provider>> {
        if let Some(stats) = stats {
            stats.record_delegated_lookup();
        }
        let answer = match gathering.enough().await {
            Ok(()) => gathering.outcome(),
            Err(err) => Err(err),
        };
        match answer {
            Ok(providers) if !providers.is_empty() => {
                if let Some(stats) = stats {
                    stats.record_delegated_result(providers.len());
                }
                Ok(providers)
            }
            Ok(_) => {
                if let Some(stats) = stats {
                    stats.record_delegated_result(0);
                }
                Ok(self
                    .retry_empty_delegated_lookup(cid, stats)
                    .await
                    .unwrap_or_default())
            }
            Err(err) => {
                if let Some(stats) = stats {
                    stats.record_delegated_error();
                }
                if delegated_connection_failed(&err) {
                    self.retry_unanswered_delegated_lookup(cid, stats).await
                } else {
                    Err(err)
                }
            }
        }
    }

    async fn dht_lookup(
        &self,
        cid: &Cid,
        stats: Option<&RoutingStatsHandle>,
    ) -> Result<Vec<Provider>> {
        if let Some(stats) = stats {
            stats.record_dht_lookup();
        }
        match self.dht.providers(cid).await {
            Ok(providers) => {
                if let Some(stats) = stats {
                    stats.record_dht_result(providers.len());
                }
                Ok(providers)
            }
            Err(err) => {
                if let Some(stats) = stats {
                    stats.record_dht_error();
                }
                Err(err)
            }
        }
    }

    /// Asks again, at once, a lookup that failed with no response from the service: its answer
    /// is the lookup's, and a second failure leaves the lookup failed.
    async fn retry_unanswered_delegated_lookup(
        &self,
        cid: &Cid,
        stats: Option<&RoutingStatsHandle>,
    ) -> Result<Vec<Provider>> {
        let started = Instant::now();
        if let Some(stats) = stats {
            stats.record_delegated_lookup();
        }
        let result = self.delegated.providers(cid).await;
        match &result {
            Ok(providers) => {
                if let Some(stats) = stats {
                    stats.record_delegated_result(providers.len());
                }
                tracing::info!(
                    phase = "delegated_provider_unanswered_retry",
                    cid = %cid,
                    ok = true,
                    provider_count = providers.len(),
                    elapsed_ms = started.elapsed().as_millis()
                );
            }
            Err(err) => {
                if let Some(stats) = stats {
                    stats.record_delegated_error();
                }
                tracing::info!(
                    phase = "delegated_provider_unanswered_retry",
                    cid = %cid,
                    ok = false,
                    error = %err,
                    elapsed_ms = started.elapsed().as_millis()
                );
            }
        }
        result
    }

    async fn retry_empty_delegated_lookup(
        &self,
        cid: &Cid,
        stats: Option<&RoutingStatsHandle>,
    ) -> Option<Vec<Provider>> {
        let started = Instant::now();
        tokio::time::sleep(EMPTY_DELEGATED_PROVIDER_RETRY_DELAY).await;
        if let Some(stats) = stats {
            stats.record_delegated_lookup();
        }
        match self.delegated.providers(cid).await {
            Ok(providers) => {
                if let Some(stats) = stats {
                    stats.record_delegated_result(providers.len());
                }
                tracing::info!(
                    phase = "delegated_provider_empty_retry",
                    cid = %cid,
                    ok = true,
                    provider_count = providers.len(),
                    delay_ms = EMPTY_DELEGATED_PROVIDER_RETRY_DELAY.as_millis(),
                    elapsed_ms = started.elapsed().as_millis()
                );
                if providers.is_empty() {
                    None
                } else {
                    Some(providers)
                }
            }
            Err(err) => {
                if let Some(stats) = stats {
                    stats.record_delegated_error();
                }
                tracing::info!(
                    phase = "delegated_provider_empty_retry",
                    cid = %cid,
                    ok = false,
                    error = %err,
                    delay_ms = EMPTY_DELEGATED_PROVIDER_RETRY_DELAY.as_millis(),
                    elapsed_ms = started.elapsed().as_millis()
                );
                None
            }
        }
    }
}

/// What a provider walk is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Walk {
    /// Fetching a block: ends soon after a provider that can be dialed is heard.
    ForRetrieval,
    /// Listing the providers: ends when the walk does, or when the time is up.
    ForListing,
}

/// Who the DHT named as a provider of a CID, and how far the walk got.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderLookup {
    /// Every provider heard, with the addresses it was announced with; a provider no address was
    /// heard for is listed with none.
    pub providers: Vec<Provider>,
    /// The walk ran to its end by itself. False when it stopped at the time limit, at the number of
    /// providers asked for, or on a failure: there may be more providers than are listed.
    pub complete: bool,
}

#[derive(Debug, Clone)]
pub struct LightDhtClient {
    /// The peers every walk starts from, each with every address it is known at.
    starting_peers: Vec<(PeerId, Vec<Multiaddr>)>,
    /// What answers the names in peers' addresses; without it, libp2p's own resolver does.
    names: Option<orivon_ipfs_dns::Resolver>,
    query_timeout: Duration,
    /// How long a swarm nothing is heard on is kept.
    silent: Duration,
    /// The addresses a walk begins with, where it is not enough to reach one starting peer.
    at_least: walks::Takes,
    /// The addresses the next walk begins with: what it took to reach a starting peer the last
    /// time, or more where none answered. Shared by every clone.
    begin_with: Arc<Mutex<Option<walks::Takes>>>,
    max_providers: usize,
    /// Shared by every clone.
    walks: walks::Walks,
    /// The places for the sockets of every walk of the process.
    sockets: Arc<dht_sockets::SocketBudget>,
}

impl Default for LightDhtClient {
    fn default() -> Self {
        Self::new(
            DEFAULT_BOOTSTRAP_PEERS
                .iter()
                .map(|peer| (*peer).to_string())
                .collect(),
        )
    }
}

impl LightDhtClient {
    /// `bootstrap_peers` are `<address>/p2p/<peer id>`. A peer listed with several addresses is
    /// dialled at all of them.
    pub fn new(bootstrap_peers: Vec<String>) -> Self {
        let client = Self {
            starting_peers: starting_peers(&bootstrap_peers),
            names: None,
            query_timeout: DEFAULT_DHT_QUERY_TIMEOUT,
            silent: walks::SILENT,
            at_least: walks::Takes::NoLookup,
            begin_with: Arc::default(),
            max_providers: DEFAULT_MAX_DHT_PROVIDERS,
            walks: walks::Walks::default(),
            sockets: dht_socket_budget(),
        };
        if cfg!(target_os = "wasi") {
            client.with_names(orivon_ipfs_dns::Resolver::default())
        } else {
            client
        }
    }

    /// Has `names` answer every name in a peer's address, and keep what those of the starting
    /// peers gave.
    fn with_names(mut self, names: orivon_ipfs_dns::Resolver) -> Self {
        let starting = self.starting_peers.iter().flat_map(|(peer, addrs)| {
            let dialled = |addr: &Multiaddr| addr.clone().with_p2p(*peer).ok();
            addrs.iter().filter_map(dialled)
        });
        self.names = Some(names.remembering(starting));
        self
    }

    pub fn with_query_timeout(mut self, timeout: Duration) -> Self {
        self.query_timeout = if timeout.is_zero() {
            Duration::from_secs(1)
        } else {
            timeout
        };
        self
    }

    pub fn with_max_providers(mut self, max_providers: usize) -> Self {
        self.max_providers = max_providers.max(1);
        self
    }

    pub async fn providers(&self, cid: &Cid) -> Result<Vec<Provider>> {
        let started = Instant::now();
        let result = self.walks.providers(self, cid).await;
        match &result {
            Ok(providers) => tracing::info!(
                phase = "dht_provider_lookup",
                cid = %cid,
                ok = true,
                provider_count = providers.len(),
                max_providers = self.max_providers,
                timeout_ms = self.query_timeout.as_millis(),
                elapsed_ms = started.elapsed().as_millis()
            ),
            Err(err) => tracing::info!(
                phase = "dht_provider_lookup",
                cid = %cid,
                ok = false,
                error = %err,
                max_providers = self.max_providers,
                timeout_ms = self.query_timeout.as_millis(),
                elapsed_ms = started.elapsed().as_millis()
            ),
        }
        result
    }

    /// Who provides `cid`, asked within the query timeout in all, the time to set up the swarm
    /// included. Unlike [`Self::providers`], which stops soon after a provider that can be dialed
    /// is heard, this walks until the walk ends or four fifths of the time are up, so as to list the
    /// providers there are, and asks for the addresses of those heard without one in the rest. It
    /// lists a provider no address was found for, and a walk that found nothing before the time was
    /// up is an empty, incomplete answer, not an error.
    pub async fn lookup(&self, cid: &Cid) -> Result<ProviderLookup> {
        let started = Instant::now();
        // Its walk is nobody else's: it goes on past what another request would stop at.
        let (_held, reins) = walks::Reins::own();
        let result = self.walk_for(cid, Walk::ForListing, reins).await;
        match &result {
            Ok(lookup) => tracing::info!(
                phase = "dht_provider_listing",
                cid = %cid,
                ok = true,
                provider_count = lookup.providers.len(),
                complete = lookup.complete,
                timeout_ms = self.query_timeout.as_millis(),
                elapsed_ms = started.elapsed().as_millis()
            ),
            Err(err) => tracing::info!(
                phase = "dht_provider_listing",
                cid = %cid,
                ok = false,
                error = %err,
                timeout_ms = self.query_timeout.as_millis(),
                elapsed_ms = started.elapsed().as_millis()
            ),
        }
        result
    }

    /// One walk to fetch by, to its end or until it is asked for its swarm.
    async fn walk(&self, cid: &Cid, reins: walks::Reins) -> Result<Vec<Provider>> {
        self.walk_for(cid, Walk::ForRetrieval, reins)
            .await
            .map(|lookup| lookup.providers)
    }

    async fn walk_for(
        &self,
        cid: &Cid,
        purpose: Walk,
        mut reins: walks::Reins,
    ) -> Result<ProviderLookup> {
        let started = Instant::now();
        let mut asking = self.bootstrapped_swarm().await?;
        let swarm_ready_ms = started.elapsed().as_millis();
        let listing = purpose == Walk::ForListing;
        // A listing has one budget for the whole of it, and keeps a fifth of what is left after the
        // swarm is made for the addresses of the providers the walk heard without one. A
        // retrieval's walk has the whole timeout once the swarm is ready.
        let budget = if listing {
            self.query_timeout.saturating_sub(started.elapsed()).mul_f32(0.8)
        } else {
            self.query_timeout
        };

        let key = kad::RecordKey::new(&cid.hash().to_bytes());
        let mut query_id = asking.swarm.behaviour_mut().kad.get_providers(key.clone());
        let mut provider_ids = HashSet::new();
        let mut walk = WalkTally::default();
        let mut ended = "deadline";
        let deadline = tokio::time::sleep(budget);
        tokio::pin!(deadline);
        let grace = tokio::time::sleep(budget);
        tokio::pin!(grace);
        let mut grace_armed = false;

        loop {
            tokio::select! {
                biased;
                asked = &mut reins.hand_over => {
                    // Let go without a taker: nobody needs it.
                    let Ok(asked) = asked else {
                        return Err(RoutingError::WalkUnfinished);
                    };
                    if let Some(mut query) = asking.swarm.behaviour_mut().kad.query_mut(&query_id) {
                        query.finish();
                    }
                    asked.give(asking);
                    return Err(RoutingError::WalkUnfinished);
                }
                _ = &mut deadline => {
                    break;
                }
                _ = &mut grace, if grace_armed => {
                    ended = "grace";
                    break;
                }
                event = asking.next(self) => {
                    let Some(event) = event? else {
                        reins.under_way.store(false, Ordering::Relaxed);
                        query_id = asking.swarm.behaviour_mut().kad.get_providers(key.clone());
                        continue;
                    };
                    walk.observe(&event, started);
                    if let SwarmEvent::ConnectionEstablished { peer_id, .. } = &event {
                        if !self.starts_from(peer_id) {
                            reins.under_way.store(true, Ordering::Relaxed);
                        }
                    }
                    let Some(kad::Event::OutboundQueryProgressed { id, result, stats, .. }) = dht_event(event) else {
                        continue;
                    };
                    if id != query_id {
                        continue;
                    }
                    walk.requests = stats.num_requests();
                    walk.successes = stats.num_successes();
                    walk.failures = stats.num_failures();
                    match result {
                        QueryResult::GetProviders(Ok(GetProvidersOk::FoundProviders { providers, .. })) => {
                            tracing::info!(
                                phase = "dht_walk_found",
                                cid = %cid,
                                providers = providers.len(),
                                requests = walk.requests,
                                successes = walk.successes,
                                failures = walk.failures,
                                elapsed_ms = started.elapsed().as_millis()
                            );
                            provider_ids.extend(providers);
                            if provider_ids.len() >= self.max_providers {
                                ended = "enough";
                                break;
                            }
                            // A provider that can be dialed ends the walk soon: the rest of the
                            // closest peers hold the same records.
                            if !listing
                                && !grace_armed
                                && reachable_provider_count(&mut asking.swarm, &key, &provider_ids) > 0
                            {
                                grace_armed = true;
                                grace
                                    .as_mut()
                                    .reset(tokio::time::Instant::now() + DHT_PROVIDER_GRACE);
                            }
                        }
                        QueryResult::GetProviders(Ok(GetProvidersOk::FinishedWithNoAdditionalRecord { .. })) => {
                            // Every starting peer is asked before nobody is said to have it.
                            if provider_ids.is_empty() && asking.nobody_found(self) {
                                query_id = asking.swarm.behaviour_mut().kad.get_providers(key.clone());
                                continue;
                            }
                            ended = "finished";
                            break;
                        }
                        QueryResult::GetProviders(Err(err)) => {
                            if provider_ids.is_empty() && !listing {
                                walk.log(cid, "failed", started, swarm_ready_ms, 0, 0);
                                return Err(RoutingError::Dht(err.to_string()));
                            }
                            ended = "failed";
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        let stuck_at_the_start = walk.failures > 0 && !reins.under_way.load(Ordering::Relaxed);
        // What is left is this walk's own: its swarm is not to be had any more.
        reins.under_way.store(true, Ordering::Relaxed);
        drop(reins);
        let found = provider_ids.len();
        let mut swarm = asking.swarm;
        let providers = providers_from_dht(&mut swarm, &key, provider_ids, self.max_providers)?;
        let without_addresses = providers.iter().filter(|p| p.addrs.is_empty()).count();
        let providers = if listing {
            let left = self.query_timeout.saturating_sub(started.elapsed());
            resolve_missing_provider_addresses(&mut swarm, providers, left, true).await?
        } else {
            resolve_missing_provider_addresses(&mut swarm, providers, self.query_timeout, false)
                .await?
        };
        walk.log(
            cid,
            ended,
            started,
            swarm_ready_ms,
            found,
            without_addresses,
        );
        // Nobody answered, or time ran out, or no peer beyond those it started from could be
        // reached: the walk has not shown there is nobody. A listing says that in `complete`.
        let not_shown = providers.is_empty()
            && (ended == "deadline" || walk.successes == 0 || stuck_at_the_start);
        if not_shown && !listing {
            return Err(RoutingError::WalkUnfinished);
        }
        Ok(ProviderLookup {
            providers,
            complete: ended == "finished" && !not_shown,
        })
    }

    /// Every record the walk finds, until the walk ends or the query's time is up.
    pub async fn records(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
        self.records_settled(key, |_| false, Duration::ZERO).await
    }

    /// As `records`, but ends `grace` after the first record `is_valid` accepts, with every record
    /// found by then: the closest peers hold the record, and the walk goes on after the first of them
    /// has answered to ask the rest, which a caller that needs one good record does not wait for.
    /// Another record that arrives within the grace is returned too, so the caller can choose the
    /// highest. A lookup that finds no record the caller accepts runs to the end of the walk, as
    /// `records` does.
    pub async fn records_settled(
        &self,
        key: &[u8],
        is_valid: impl Fn(&[u8]) -> bool,
        grace: Duration,
    ) -> Result<Vec<Vec<u8>>> {
        let mut asking = self.bootstrapped_swarm().await?;
        let key = kad::RecordKey::new(&key.to_vec());
        let mut query_id = asking.swarm.behaviour_mut().kad.get_record(key.clone());
        let deadline = tokio::time::sleep(self.query_timeout);
        tokio::pin!(deadline);
        let started = Instant::now();
        let mut settling = Settling::new(is_valid, grace);
        // Whether a peer was reached that is not one every lookup starts from.
        let mut under_way = false;
        // The grace's end while none is running: `select!` builds the branch's future even when its guard is off.
        let idle = tokio::time::Instant::now() + self.query_timeout;

        loop {
            tokio::select! {
                _ = &mut deadline => {
                    if settling.records.is_empty() {
                        return Err(RoutingError::Dht("DHT record lookup timed out".into()));
                    }
                    break;
                }
                _ = tokio::time::sleep_until(settling.settle_at.unwrap_or(idle)), if settling.settle_at.is_some() => {
                    tracing::info!(
                        phase = "ipns_get_settled",
                        ms = started.elapsed().as_millis() as u64,
                        records = settling.records.len(),
                        "the lookup ended a moment after the first valid record"
                    );
                    break;
                }
                event = asking.next(self) => {
                    let Some(event) = event? else {
                        under_way = false;
                        query_id = asking.swarm.behaviour_mut().kad.get_record(key.clone());
                        continue;
                    };
                    if let SwarmEvent::ConnectionEstablished { peer_id, .. } = &event {
                        under_way |= !self.starts_from(peer_id);
                    }
                    let Some(kad::Event::OutboundQueryProgressed { id, result, stats, .. }) = dht_event(event) else {
                        continue;
                    };
                    if id != query_id {
                        continue;
                    }
                    match result {
                        QueryResult::GetRecord(Ok(GetRecordOk::FoundRecord(record))) => {
                            if settling.found(record.record.value) {
                                tracing::info!(
                                    phase = "ipns_get_first_valid",
                                    ms = started.elapsed().as_millis() as u64,
                                    "the first valid record arrived"
                                );
                            }
                        }
                        QueryResult::GetRecord(Ok(GetRecordOk::FinishedWithNoAdditionalRecord { .. })) => {
                            break;
                        }
                        QueryResult::GetRecord(Err(GetRecordError::QuorumFailed { records: found_records, .. })) => {
                            settling.records.extend(found_records.into_iter().map(|record| record.record.value));
                            break;
                        }
                        QueryResult::GetRecord(Err(GetRecordError::NotFound { closest_peers, .. })) => {
                            if settling.records.is_empty() {
                                if asking.nobody_found(self) {
                                    query_id = asking.swarm.behaviour_mut().kad.get_record(key.clone());
                                    continue;
                                }
                                // `closest_peers` are the peers that answered the query. A query no peer
                                // answered, or none beyond those every lookup starts from while others
                                // could not be reached, did not look: that is not "nobody holds a record".
                                if closest_peers.is_empty() || (stats.num_failures() > 0 && !under_way) {
                                    return Err(RoutingError::Dht("no DHT peer answered the record lookup".into()));
                                }
                            }
                            break;
                        }
                        QueryResult::GetRecord(Err(err)) => {
                            if settling.records.is_empty() {
                                return Err(RoutingError::Dht(err.to_string()));
                            }
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }

        Ok(settling.records)
    }

    /// A swarm with starting peers dialled: that of a walk nobody waits for and that got no
    /// further, with whatever it has connected by now, or a new one.
    async fn bootstrapped_swarm(&self) -> Result<walks::Asking> {
        if self.starting_peers.is_empty() {
            return Err(RoutingError::Dht("no valid DHT bootstrap peers".into()));
        }
        let mut asking = match self.walks.take_over().await {
            Some(mut asking) => {
                tracing::info!(
                    phase = "dht_swarm_taken_over",
                    connected = asking.swarm.connected_peers().count()
                );
                asking.dial(self);
                asking
            }
            None => walks::Asking::new(self.new_swarm().await?, self),
        };
        while asking.dialled < self.at_least && asking.go_further(self) {}
        Ok(asking)
    }

    async fn new_swarm(&self) -> Result<walks::Swarm> {
        match &self.names {
            Some(names) => {
                build_named_dht_swarm(self.query_timeout, names.clone(), self.sockets.clone())
            }
            #[cfg(not(target_os = "wasi"))]
            None => build_dht_swarm(self.query_timeout).await,
            #[cfg(target_os = "wasi")]
            None => Err(RoutingError::Dht("no resolver of peers' names".into())),
        }
    }

    /// Dials the starting peers that `condition` lets through at those of their addresses that
    /// are `wanted`.
    fn dial_starting_peers(
        &self,
        swarm: &mut walks::Swarm,
        condition: PeerCondition,
        wanted: impl Fn(walks::Takes) -> bool,
    ) {
        for (peer, addrs) in &self.starting_peers {
            let wanted = |addr: &&Multiaddr| wanted(walks::Takes::to_dial(addr));
            let addrs: Vec<_> = addrs.iter().filter(wanted).cloned().collect();
            if addrs.is_empty() {
                continue;
            }
            for addr in &addrs {
                swarm.behaviour_mut().kad.add_address(peer, addr.clone());
                swarm.add_peer_address(*peer, addr.clone());
            }
            let dial = DialOpts::peer_id(*peer)
                .condition(condition)
                .addresses(addrs)
                .build();
            if let Err(err) = swarm.dial(dial) {
                tracing::debug!(peer = %peer, error = %err, "DHT bootstrap dial rejected");
            }
        }
    }

    /// What the starting peers' addresses take, the least first.
    fn takes(&self) -> impl Iterator<Item = walks::Takes> + '_ {
        let all = self.starting_peers.iter().flat_map(|(_, addrs)| addrs);
        let all: HashSet<_> = all.map(walks::Takes::to_dial).collect();
        walks::Takes::ALL
            .into_iter()
            .filter(move |takes| all.contains(takes))
    }

    fn starts_from(&self, peer: &PeerId) -> bool {
        self.starting_peers
            .iter()
            .any(|(starting, _)| starting == peer)
    }
}

fn starting_peers(bootstrap_peers: &[String]) -> Vec<(PeerId, Vec<Multiaddr>)> {
    let mut starting: Vec<(PeerId, Vec<Multiaddr>)> = Vec::new();
    for text in bootstrap_peers {
        let Some((peer, addr)) = parse_p2p_multiaddr(text) else {
            tracing::debug!(addr = text, "ignoring invalid DHT bootstrap peer");
            continue;
        };
        match starting.iter_mut().find(|(known, _)| *known == peer) {
            Some((_, addrs)) => addrs.push(addr),
            None => starting.push((peer, vec![addr])),
        }
    }
    starting
}

/// The records a lookup has found, and when it may stop: a grace after the first the caller accepts.
struct Settling<F> {
    is_valid: F,
    grace: Duration,
    records: Vec<Vec<u8>>,
    settle_at: Option<tokio::time::Instant>,
}

impl<F: Fn(&[u8]) -> bool> Settling<F> {
    fn new(is_valid: F, grace: Duration) -> Self {
        Self {
            is_valid,
            grace,
            records: Vec::new(),
            settle_at: None,
        }
    }

    /// Keeps a record the walk found. True when it is the first the caller accepts, which starts the
    /// grace (when the caller accepts none, `is_valid` is never true and the walk is not cut short).
    fn found(&mut self, value: Vec<u8>) -> bool {
        let first = self.settle_at.is_none() && (self.is_valid)(&value);
        if first {
            self.settle_at = Some(tokio::time::Instant::now() + self.grace);
        }
        self.records.push(value);
        first
    }
}

#[derive(Debug, Clone)]
pub struct DhtIpnsResolver {
    dht: LightDhtClient,
}

impl Default for DhtIpnsResolver {
    fn default() -> Self {
        Self::new(LightDhtClient::default())
    }
}

impl DhtIpnsResolver {
    pub fn new(dht: LightDhtClient) -> Self {
        Self { dht }
    }
}

#[async_trait::async_trait]
impl IpnsResolver for DhtIpnsResolver {
    async fn resolve_ipns(&self, name: &str) -> orivon_ipfs_namesys::Result<IpnsRecord> {
        let key = ipns_dht_record_key(name)?;
        // An `Ok` answer is a lookup that finished against peers, so an empty one is `NotFound`; a
        // lookup that timed out, reached nobody or had no bootstrap peers did not look.
        // It ends a moment after the first record that verifies: the closest peers hold the record
        // and the walk's tail, which asks the rest, can take most of the lookup's time.
        let records = self
            .dht
            .records_settled(
                &key,
                |value| verify_ipns_record(name, value).is_ok(),
                orivon_ipfs_namesys::IPNS_SETTLE_GRACE,
            )
            .await
            .map_err(|err| {
                NamesysError::LookupIncomplete(format!("DHT IPNS record for {name}: {err}"))
            })?;

        highest_valid(name, records).ok_or_else(|| NamesysError::NotFound(name.to_string()))
    }
}

/// The record of `name` with the highest sequence among those a lookup collected, whichever came
/// first: a record that does not verify (another name, a bad signature, ended) is not one. Of equal
/// sequences the first to arrive stays.
fn highest_valid(name: &str, records: Vec<Vec<u8>>) -> Option<IpnsRecord> {
    let mut best: Option<IpnsRecord> = None;
    for record in records {
        let Ok(record) = verify_ipns_record(name, &record) else {
            continue;
        };
        if best.as_ref().is_none_or(|best| record.sequence > best.sequence) {
            best = Some(record);
        }
    }
    best
}

fn bitswap_provider_diversity(providers: &[Provider]) -> usize {
    providers
        .iter()
        .filter(|provider| provider.id.is_some() && !provider.addrs.is_empty())
        .filter_map(provider_dedupe_key)
        .collect::<HashSet<_>>()
        .len()
}

pub fn merge_provider_lists(
    mut primary: Vec<Provider>,
    secondary: Vec<Provider>,
) -> Result<Vec<Provider>> {
    for provider in secondary {
        let Some(key) = provider_dedupe_key(&provider) else {
            continue;
        };
        if let Some(existing) = primary
            .iter_mut()
            .find(|existing| provider_dedupe_key(existing).as_deref() == Some(key.as_str()))
        {
            let mut addrs = existing.addrs.clone();
            addrs.extend(provider.addrs.clone());
            addrs.sort();
            addrs.dedup();
            *existing = Provider::from_parts(existing.id.clone().or(provider.id), addrs)?;
        } else {
            primary.push(provider);
        }
    }
    primary.truncate(MAX_DELEGATED_ROUTING_PROVIDERS);
    Ok(primary)
}

fn provider_dedupe_key(provider: &Provider) -> Option<String> {
    provider.id.clone().or_else(|| {
        (!provider.addrs.is_empty()).then(|| {
            let mut addrs = provider.addrs.clone();
            addrs.sort();
            addrs.join("|")
        })
    })
}

pub fn parse_provider_response(body: &str) -> Result<Vec<Provider>> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    if trimmed.starts_with('{') && trimmed.contains("\"Providers\"") {
        if let Ok(response) = serde_json::from_str::<ProvidersResponse>(trimmed) {
            return response.into_providers();
        }
    }

    let mut providers = Vec::new();
    for line in trimmed
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        providers.extend(parse_provider_response_line(line)?);
    }
    Ok(providers)
}

fn parse_provider_response_line(line: &str) -> Result<Vec<Provider>> {
    if let Ok(provider) = serde_json::from_str::<ProviderRecord>(line) {
        if provider.id.is_some() || provider.addrs.is_some() {
            return provider.into_provider().map(|provider| vec![provider]);
        }
    }
    let response: ProvidersResponse =
        serde_json::from_str(line).map_err(|err| RoutingError::InvalidResponse(err.to_string()))?;
    response.into_providers()
}

fn limit_delegated_providers(mut providers: Vec<Provider>) -> Vec<Provider> {
    providers.truncate(MAX_DELEGATED_ROUTING_PROVIDERS);
    providers
}

#[derive(Debug)]
struct LimitedProviderResponse {
    providers: Vec<Provider>,
    stats: DelegatedResponseStats,
}

#[derive(Debug, Default)]
struct DelegatedResponseStats {
    bytes_read: usize,
    line_count: usize,
    first_chunk_elapsed: Option<Duration>,
    first_http_provider_elapsed: Option<Duration>,
    target_met_elapsed: Option<Duration>,
    target_kind: Option<&'static str>,
    target_returned_early: bool,
    http_provider_count: usize,
}

#[cfg(not(target_os = "wasi"))]
async fn limited_response_providers(
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<LimitedProviderResponse> {
    limited_response_providers_with_direct_bitswap_target(
        response,
        max_bytes,
        streaming_delegated_direct_bitswap_target_enabled(),
        streaming_delegated_direct_bitswap_target_min_elapsed(),
    )
    .await
}

#[cfg(not(target_os = "wasi"))]
async fn limited_response_providers_with_direct_bitswap_target(
    response: reqwest::Response,
    max_bytes: usize,
    direct_bitswap_target_enabled: bool,
    direct_bitswap_target_min_elapsed: Duration,
) -> Result<LimitedProviderResponse> {
    let started = Instant::now();
    let started_tokio = tokio::time::Instant::now();
    let is_ndjson = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("application/x-ndjson"));

    if !is_ndjson {
        let body = limited_response_text(response, max_bytes).await?;
        let providers = limit_delegated_providers(parse_provider_response(&body)?);
        return Ok(LimitedProviderResponse {
            stats: DelegatedResponseStats {
                bytes_read: body.len(),
                line_count: body.lines().filter(|line| !line.trim().is_empty()).count(),
                http_provider_count: http_provider_url_count(&providers),
                ..Default::default()
            },
            providers,
        });
    }

    let mut stream = response.bytes_stream();
    let mut buffered = Vec::new();
    let mut bytes_read = 0usize;
    let mut line_count = 0usize;
    let mut providers = Vec::new();
    let mut first_chunk_elapsed = None;
    let mut first_http_provider_elapsed = None;
    let mut first_http_provider_deadline = None;
    let mut direct_bitswap_target_elapsed = None;
    let mut direct_bitswap_target_deadline = None;
    loop {
        let next_deadline =
            earliest_deadline(first_http_provider_deadline, direct_bitswap_target_deadline);
        let chunk = if let Some(deadline) = next_deadline {
            match tokio::time::timeout_at(deadline, stream.next()).await {
                Ok(chunk) => chunk,
                Err(_) => {
                    let direct_bitswap_target_ready = direct_bitswap_target_deadline
                        .is_some_and(|deadline| deadline <= tokio::time::Instant::now());
                    let providers = limit_delegated_providers(providers);
                    return Ok(LimitedProviderResponse {
                        stats: DelegatedResponseStats {
                            bytes_read,
                            line_count,
                            first_chunk_elapsed,
                            first_http_provider_elapsed,
                            target_met_elapsed: direct_bitswap_target_elapsed
                                .filter(|_| direct_bitswap_target_ready),
                            target_kind: direct_bitswap_target_ready.then_some("direct_bitswap"),
                            target_returned_early: direct_bitswap_target_ready,
                            http_provider_count: http_provider_url_count(&providers),
                        },
                        providers,
                    });
                }
            }
        } else {
            stream.next().await
        };
        let Some(chunk) = chunk else {
            break;
        };
        let chunk = chunk?;
        first_chunk_elapsed.get_or_insert_with(|| started.elapsed());
        bytes_read = bytes_read.saturating_add(chunk.len());
        if bytes_read > max_bytes {
            return Err(RoutingError::InvalidResponse(format!(
                "delegated routing response exceeded {max_bytes} bytes"
            )));
        }
        buffered.extend_from_slice(&chunk);

        while let Some(newline_index) = buffered.iter().position(|byte| *byte == b'\n') {
            let line = buffered.drain(..=newline_index).collect::<Vec<_>>();
            append_provider_response_line(&line, &mut providers)?;
            line_count = line_count.saturating_add(1);
            if first_http_provider_elapsed.is_none() && http_provider_url_count(&providers) > 0 {
                first_http_provider_elapsed = Some(started.elapsed());
                first_http_provider_deadline = Some(
                    tokio::time::Instant::now() + STREAMING_DELEGATED_FIRST_HTTP_PROVIDER_GRACE,
                );
            }
            if should_return_streamed_providers(&providers) {
                let target_kind = streamed_provider_target_kind(&providers);
                let providers = limit_delegated_providers(providers);
                return Ok(LimitedProviderResponse {
                    stats: DelegatedResponseStats {
                        bytes_read,
                        line_count,
                        first_chunk_elapsed,
                        first_http_provider_elapsed,
                        target_met_elapsed: Some(started.elapsed()),
                        target_kind,
                        target_returned_early: true,
                        http_provider_count: http_provider_url_count(&providers),
                    },
                    providers,
                });
            }
            if direct_bitswap_target_enabled
                && direct_bitswap_target_deadline.is_none()
                && supported_direct_bitswap_provider_diversity(&providers)
                    >= STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET
            {
                direct_bitswap_target_elapsed = Some(started.elapsed());
                let grace_deadline =
                    tokio::time::Instant::now() + STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_GRACE;
                let min_elapsed_deadline = started_tokio + direct_bitswap_target_min_elapsed;
                direct_bitswap_target_deadline = Some(grace_deadline.max(min_elapsed_deadline));
            }
        }
    }

    append_provider_response_line(&buffered, &mut providers)?;
    if !trim_ascii_whitespace(&buffered).is_empty() {
        line_count = line_count.saturating_add(1);
    }
    if first_http_provider_elapsed.is_none() && http_provider_url_count(&providers) > 0 {
        first_http_provider_elapsed = Some(started.elapsed());
    }
    let direct_bitswap_target_met = direct_bitswap_target_elapsed.is_some();
    let providers = limit_delegated_providers(providers);
    Ok(LimitedProviderResponse {
        stats: DelegatedResponseStats {
            bytes_read,
            line_count,
            first_chunk_elapsed,
            first_http_provider_elapsed,
            target_met_elapsed: direct_bitswap_target_elapsed,
            target_kind: direct_bitswap_target_met.then_some("direct_bitswap"),
            target_returned_early: false,
            http_provider_count: http_provider_url_count(&providers),
        },
        providers,
    })
}

fn append_provider_response_line(line: &[u8], providers: &mut Vec<Provider>) -> Result<()> {
    let line = trim_ascii_whitespace(line);
    if line.is_empty() {
        return Ok(());
    }
    let line =
        std::str::from_utf8(line).map_err(|err| RoutingError::InvalidResponse(err.to_string()))?;
    providers.extend(parse_provider_response_line(line)?);
    Ok(())
}

fn trim_ascii_whitespace(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map(|index| index + 1)
        .unwrap_or(start);
    &bytes[start..end]
}

fn should_return_streamed_providers(providers: &[Provider]) -> bool {
    streamed_provider_target_kind(providers).is_some()
}

fn streamed_provider_target_kind(providers: &[Provider]) -> Option<&'static str> {
    if http_provider_url_count(providers) >= STREAMING_DELEGATED_HTTP_PROVIDER_TARGET {
        Some("http_provider")
    } else if providers.len() >= MAX_DELEGATED_ROUTING_PROVIDERS {
        Some("max_providers")
    } else {
        None
    }
}

fn earliest_deadline(
    first: Option<tokio::time::Instant>,
    second: Option<tokio::time::Instant>,
) -> Option<tokio::time::Instant> {
    match (first, second) {
        (Some(first), Some(second)) => Some(first.min(second)),
        (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
        (None, None) => None,
    }
}

fn streaming_delegated_direct_bitswap_target_enabled() -> bool {
    std::env::var_os(ENABLE_STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_ENV).is_some()
}

fn streaming_delegated_direct_bitswap_target_min_elapsed() -> Duration {
    streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(
        std::env::var_os(STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_MIN_ELAPSED_ENV)
            .as_deref()
            .and_then(|value| value.to_str()),
    )
}

fn streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(
    value: Option<&str>,
) -> Duration {
    value
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(Duration::ZERO)
}

fn supported_direct_bitswap_provider_diversity(providers: &[Provider]) -> usize {
    providers
        .iter()
        .filter(|provider| {
            provider.addrs.iter().any(|addr| {
                supported_direct_bitswap_multiaddr(
                    addr,
                    provider.id.as_deref().and_then(parse_peer_id),
                )
            })
        })
        .filter_map(provider_dedupe_key)
        .collect::<HashSet<_>>()
        .len()
}

fn supported_direct_bitswap_multiaddr(addr: &str, provider_peer: Option<PeerId>) -> bool {
    let mut multiaddr = match Multiaddr::from_str(addr) {
        Ok(addr) => addr,
        Err(_) => return false,
    };
    let addr_peer = match multiaddr.iter().last() {
        Some(Protocol::P2p(peer)) => {
            multiaddr.pop();
            Some(peer)
        }
        _ => None,
    };
    if provider_peer.or(addr_peer).is_none() {
        return false;
    }

    let mut has_tcp = false;
    let mut has_udp = false;
    let mut has_quic = false;
    for protocol in multiaddr.iter() {
        match protocol {
            Protocol::Tcp(_) => has_tcp = true,
            Protocol::Udp(_) => has_udp = true,
            Protocol::Quic | Protocol::QuicV1 => has_quic = true,
            Protocol::Http | Protocol::Https => return false,
            Protocol::P2pCircuit => return false,
            Protocol::WebTransport => return false,
            Protocol::WebRTC | Protocol::WebRTCDirect | Protocol::P2pWebRtcDirect => return false,
            Protocol::Certhash(_) => return false,
            _ => {}
        }
    }

    has_tcp || (has_udp && has_quic)
}

fn http_provider_url_count(providers: &[Provider]) -> usize {
    providers
        .iter()
        .map(|provider| provider.http_urls.len())
        .sum()
}

#[cfg(not(target_os = "wasi"))]
async fn limited_response_text(response: reqwest::Response, max_bytes: usize) -> Result<String> {
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if body.len().saturating_add(chunk.len()) > max_bytes {
            return Err(RoutingError::InvalidResponse(format!(
                "delegated routing response exceeded {max_bytes} bytes"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|err| RoutingError::InvalidResponse(err.to_string()))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ProvidersResponse {
    providers: Option<Vec<ProviderRecord>>,
}

impl ProvidersResponse {
    fn into_providers(self) -> Result<Vec<Provider>> {
        self.providers
            .unwrap_or_default()
            .into_iter()
            .map(ProviderRecord::into_provider)
            .collect()
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ProviderRecord {
    #[serde(rename = "ID", alias = "Id")]
    id: Option<String>,
    addrs: Option<Vec<String>>,
}

impl ProviderRecord {
    fn into_provider(self) -> Result<Provider> {
        Provider::from_parts(self.id, self.addrs.unwrap_or_default())
    }
}

#[derive(NetworkBehaviour)]
#[behaviour(prelude = "libp2p::swarm::derive_prelude")]
struct DhtBehaviour {
    kad: kad::Behaviour<MemoryStore>,
    identify: identify::Behaviour,
    ping: ping::Behaviour,
    limits: connection_limits::Behaviour,
    // Lets a lookup follow a provider or peer whose only address runs through a circuit relay.
    relay_client: libp2p::relay::client::Behaviour,
}

#[cfg(not(target_os = "wasi"))]
async fn build_dht_swarm(query_timeout: Duration) -> Result<libp2p::Swarm<DhtBehaviour>> {
    let tuning = DhtTuning::from_env();
    SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            (tls::Config::new, noise::Config::new),
            yamux::Config::default,
        )
        .map_err(|err| RoutingError::Dht(err.to_string()))?
        .with_quic()
        // Avoid libp2p's system DNS path: not every platform exposes a
        // Unix-style /etc/resolv.conf, and bootstrap/provider addresses often
        // arrive as /dnsaddr multiaddrs.
        .with_dns_config(
            libp2p::dns::ResolverConfig::cloudflare(),
            libp2p::dns::ResolverOpts::default(),
        )
        .with_relay_client(
            (tls::Config::new, noise::Config::new),
            yamux::Config::default,
        )
        .map_err(|err| RoutingError::Dht(err.to_string()))?
        .with_behaviour(move |key, relay_client| {
            dht_behaviour(key.public(), query_timeout, relay_client, tuning)
        })
        .map_err(|err| RoutingError::Dht(err.to_string()))
        .map(|builder| {
            builder
                .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(tuning.idle_timeout))
                .with_connection_timeout(tuning.connection_timeout)
                .build()
        })
}

// libp2p-swarm's `SwarmBuilder` only offers a tokio phase for
// `not(target_arch = "wasm32")` or a wasm-bindgen (browser) phase; neither
// fits wasm32-wasip2 (real sockets, no browser -- see the Cargo.toml/import
// comments above). The pieces underneath the sugar (`Swarm::new`,
// `libp2p_swarm::Config::with_executor`, `libp2p_tcp::tokio::Transport`,
// orivon-ipfs-dns's transport for names) all build there, so this
// reassembles the same TCP -> noise -> yamux, then names, by hand, with a
// closure over `tokio::spawn` standing in for the sugar's own `TokioExecutor` (itself wasi-excluded upstream,
// same reason). No TLS (`with_tcp`'s `(tls::Config::new, noise::Config::new)`
// pair relies on `SelectSecurityUpgrade`, a type private to libp2p's own
// builder module) -- noise-only authentication, which real bootstrap peers
// support as well as TLS. No QUIC (`libp2p-quic` has no wasm32 backend at
// all, gated the same way `with_quic` is) and no `with_connection_timeout`
// sugar (replicated directly via `TransportTimeout`, the same wrapper it
// uses internally). Builds on every target, so that the tests walk with it.
fn build_named_dht_swarm(
    query_timeout: Duration,
    names: orivon_ipfs_dns::Resolver,
    sockets: Arc<dht_sockets::SocketBudget>,
) -> Result<libp2p::Swarm<DhtBehaviour>> {
    use libp2p::core::muxing::StreamMuxerBox;
    use libp2p::core::transport::timeout::TransportTimeout;
    use libp2p::core::transport::Transport;
    use libp2p::core::upgrade::Version;
    use libp2p::identity::Keypair;

    let tuning = DhtTuning::from_env();
    let keypair = Keypair::generate_ed25519();
    let local_peer_id = keypair.public().to_peer_id();

    let noise_cfg =
        noise::Config::new(&keypair).map_err(|err| RoutingError::Dht(err.to_string()))?;
    let limit = tuning.connection_timeout;
    // TCP, noise and yamux, each dial holding a place of the budget every walk shares. It has
    // `limit` from the moment it holds one, so the wait for a place is not taken off it, nor off
    // the time of an address with a name.
    let tcp_transport = dht_sockets::DhtSocketTransport::new(
        noise_cfg,
        yamux::Config::default(),
        sockets,
        tuning.socket_wait,
        limit,
    );
    let transport =
        orivon_ipfs_dns::Transport::new(tcp_transport, names).within(limit + tuning.socket_wait);
    // The same noise and yamux upgrades over a circuit; the relay transport is tried first and
    // passes every address that is not a circuit address on to the TCP one.
    let (relay_transport, relay_client) = libp2p::relay::client::new(local_peer_id);
    let relay_transport = relay_transport
        .upgrade(Version::V1Lazy)
        .authenticate(
            noise::Config::new(&keypair).map_err(|err| RoutingError::Dht(err.to_string()))?,
        )
        .multiplex(yamux::Config::default())
        .map(|(peer, muxer), _| (peer, StreamMuxerBox::new(muxer)));
    let transport = TransportTimeout::new(relay_transport, limit)
        .or_transport(transport)
        .map(|either, _| either.into_inner())
        .boxed();

    let swarm_cfg = libp2p::swarm::Config::with_executor(|fut| {
        tokio::spawn(fut);
    })
    .with_idle_connection_timeout(tuning.idle_timeout);

    Ok(libp2p::Swarm::new(
        transport,
        dht_behaviour(keypair.public(), query_timeout, relay_client, tuning),
        local_peer_id,
        swarm_cfg,
    ))
}

fn dht_behaviour(
    public_key: libp2p::identity::PublicKey,
    query_timeout: Duration,
    relay_client: libp2p::relay::client::Behaviour,
    tuning: DhtTuning,
) -> DhtBehaviour {
    let peer_id = public_key.to_peer_id();
    let store = MemoryStore::new(peer_id);
    let mut config = kad::Config::new(kad::PROTOCOL_NAME);
    config.set_query_timeout(query_timeout);
    config.set_periodic_bootstrap_interval(None);
    // go-libp2p peers send a closer-peers list longer than the library's 16 KiB packet limit.
    config.set_max_packet_size(orivon_ipfs_core::DHT_MAX_MESSAGE_BYTES);
    config.set_parallelism(
        std::num::NonZeroUsize::new(tuning.parallelism).unwrap_or(std::num::NonZeroUsize::MIN),
    );
    // A peer that is connected but silent costs a walk as much as one that cannot be dialled.
    config.set_peer_timeout(tuning.connection_timeout);
    let mut behaviour = kad::Behaviour::with_config(peer_id, store, config);
    behaviour.set_mode(Some(kad::Mode::Client));
    DhtBehaviour {
        kad: behaviour,
        identify: identify::Behaviour::new(identify::Config::new(
            format!("orivon-ipfs/{}", env!("CARGO_PKG_VERSION")),
            public_key,
        )),
        ping: ping::Behaviour::new(ping::Config::new()),
        limits: connection_limits::Behaviour::new(dht_connection_limits(tuning)),
        relay_client,
    }
}

/// How many of `provider_ids` the lookup has heard an address for.
fn reachable_provider_count(
    swarm: &mut libp2p::Swarm<DhtBehaviour>,
    key: &kad::RecordKey,
    provider_ids: &HashSet<PeerId>,
) -> usize {
    swarm
        .behaviour_mut()
        .kad
        .store_mut()
        .providers(key)
        .iter()
        .filter(|record| provider_ids.contains(&record.provider) && !record.addresses.is_empty())
        .count()
}

fn providers_from_dht(
    swarm: &mut libp2p::Swarm<DhtBehaviour>,
    key: &kad::RecordKey,
    provider_ids: HashSet<PeerId>,
    max_providers: usize,
) -> Result<Vec<Provider>> {
    let records = swarm.behaviour_mut().kad.store_mut().providers(key);
    let mut providers = Vec::new();
    for peer_id in provider_ids.into_iter().take(max_providers) {
        let mut addrs = records
            .iter()
            .filter(|record| record.provider == peer_id)
            .flat_map(|record| record.addresses.iter().cloned())
            .collect::<Vec<_>>();
        if addrs.is_empty() {
            addrs = peer_addresses_from_kbuckets(&mut swarm.behaviour_mut().kad, &peer_id);
        }
        providers.push(Provider::from_parts(
            Some(peer_id.to_string()),
            addrs.into_iter().map(|addr| addr.to_string()).collect(),
        )?);
    }
    Ok(providers)
}

fn dht_connection_limits(tuning: DhtTuning) -> connection_limits::ConnectionLimits {
    connection_limits::ConnectionLimits::default()
        .with_max_pending_outgoing(Some(tuning.pending_outgoing))
        .with_max_established_outgoing(Some(tuning.established))
        .with_max_established(Some(tuning.established))
        .with_max_established_per_peer(Some(1))
}

/// How wide and how patient a light DHT walk is. The defaults are the values above; the
/// `ORIVON_IPFS_DHT_*` environment variables replace them for a measurement.
#[derive(Debug, Clone, Copy)]
struct DhtTuning {
    parallelism: usize,
    connection_timeout: Duration,
    idle_timeout: Duration,
    pending_outgoing: u32,
    established: u32,
    /// The size of the budget of sockets all walks share, read when the budget is made.
    sockets: usize,
    /// How long a dial waits for a place in that budget.
    socket_wait: Duration,
}

impl Default for DhtTuning {
    fn default() -> Self {
        Self {
            parallelism: DHT_PARALLELISM,
            connection_timeout: DHT_CONNECTION_TIMEOUT,
            idle_timeout: DHT_IDLE_CONNECTION_TIMEOUT,
            pending_outgoing: DHT_MAX_PENDING_OUTGOING_CONNECTIONS,
            established: DHT_MAX_ESTABLISHED_CONNECTIONS,
            sockets: DHT_SOCKETS,
            socket_wait: DHT_SOCKET_WAIT,
        }
    }
}

impl DhtTuning {
    fn from_env() -> Self {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        let number = |name: &str| -> Option<u64> { var(name)?.trim().parse().ok() };
        let mut tuning = Self::default();
        if let Some(n) = number("ORIVON_IPFS_DHT_PARALLELISM") {
            tuning.parallelism = n.clamp(1, 64) as usize;
        }
        if let Some(ms) = number("ORIVON_IPFS_DHT_CONNECT_TIMEOUT_MS") {
            tuning.connection_timeout = Duration::from_millis(ms.clamp(500, 60_000));
        }
        if let Some(ms) = number("ORIVON_IPFS_DHT_IDLE_TIMEOUT_MS") {
            tuning.idle_timeout = Duration::from_millis(ms.clamp(500, 120_000));
        }
        if let Some(n) = number("ORIVON_IPFS_DHT_PENDING_CONNECTIONS") {
            tuning.pending_outgoing = n.clamp(1, 256) as u32;
        }
        if let Some(n) = number("ORIVON_IPFS_DHT_CONNECTIONS") {
            tuning.established = n.clamp(1, 256) as u32;
        }
        if let Some(n) = number("ORIVON_IPFS_DHT_SOCKETS") {
            tuning.sockets = n.clamp(1, 1024) as usize;
        }
        if let Some(ms) = number("ORIVON_IPFS_DHT_SOCKET_WAIT_MS") {
            tuning.socket_wait = Duration::from_millis(ms.clamp(0, 60_000));
        }
        tuning
    }
}

/// The one budget of sockets every DHT walk of the process draws from, made the first time a walk
/// needs it with the size `ORIVON_IPFS_DHT_SOCKETS` gives (`DHT_SOCKETS` without it).
fn dht_socket_budget() -> Arc<dht_sockets::SocketBudget> {
    static BUDGET: std::sync::OnceLock<Arc<dht_sockets::SocketBudget>> = std::sync::OnceLock::new();
    Arc::clone(BUDGET.get_or_init(|| {
        Arc::new(dht_sockets::SocketBudget::new(
            DhtTuning::from_env().sockets,
        ))
    }))
}

/// What happened on the wire during one provider walk, logged once when it ends.
#[derive(Default)]
struct WalkTally {
    requests: u32,
    successes: u32,
    failures: u32,
    connected: u32,
    dial_errors: u32,
    dial_denied: u32,
    first_error: Option<String>,
    first_connection_ms: Option<u128>,
}

impl WalkTally {
    fn observe(&mut self, event: &SwarmEvent<DhtBehaviourEvent>, started: Instant) {
        match event {
            SwarmEvent::ConnectionEstablished { .. } => {
                self.connected += 1;
                if self.first_connection_ms.is_none() {
                    self.first_connection_ms = Some(started.elapsed().as_millis());
                }
            }
            SwarmEvent::OutgoingConnectionError { error, .. } => {
                self.dial_errors += 1;
                if matches!(error, libp2p::swarm::DialError::Denied { .. }) {
                    self.dial_denied += 1;
                }
                if self.first_error.is_none() {
                    self.first_error = Some(error.to_string());
                }
                tracing::debug!(
                    phase = "dht_walk_dial_error",
                    elapsed_ms = started.elapsed().as_millis(),
                    error = %error
                );
            }
            _ => {}
        }
    }

    fn log(
        &self,
        cid: &Cid,
        ended: &str,
        started: Instant,
        swarm_ready_ms: u128,
        providers_found: usize,
        without_addresses: usize,
    ) {
        tracing::info!(
            phase = "dht_walk",
            cid = %cid,
            ended,
            providers_found,
            without_addresses,
            requests = self.requests,
            successes = self.successes,
            failures = self.failures,
            connected = self.connected,
            dial_errors = self.dial_errors,
            dial_denied = self.dial_denied,
            first_connection_ms = self.first_connection_ms.map(|ms| ms as u64),
            first_error = self.first_error.as_deref().unwrap_or(""),
            swarm_ready_ms,
            elapsed_ms = started.elapsed().as_millis()
        );
    }
}

fn dht_event(event: SwarmEvent<DhtBehaviourEvent>) -> Option<kad::Event> {
    match event {
        SwarmEvent::Behaviour(DhtBehaviourEvent::Kad(event)) => Some(event),
        _ => None,
    }
}

/// Looks up the addresses of the providers that have none. A provider none was found for is
/// dropped, unless `keep_unaddressed`: a retrieval can only use one it can dial.
async fn resolve_missing_provider_addresses(
    swarm: &mut libp2p::Swarm<DhtBehaviour>,
    mut providers: Vec<Provider>,
    query_timeout: Duration,
    keep_unaddressed: bool,
) -> Result<Vec<Provider>> {
    let mut pending = Vec::new();
    for (index, provider) in providers.iter().enumerate() {
        if !provider.addrs.is_empty() {
            continue;
        }
        let Some(peer) = provider.id.as_deref().and_then(parse_peer_id) else {
            continue;
        };
        let query_id = swarm.behaviour_mut().kad.get_closest_peers(peer.to_bytes());
        pending.push((query_id, peer, index));
    }

    if pending.is_empty() {
        if !keep_unaddressed {
            providers.retain(|provider| !provider.addrs.is_empty());
        }
        return Ok(providers);
    }

    let deadline = tokio::time::sleep(query_timeout);
    tokio::pin!(deadline);
    while !pending.is_empty() {
        tokio::select! {
            _ = &mut deadline => break,
            event = swarm.select_next_some() => {
                let Some(kad::Event::OutboundQueryProgressed { id, result, .. }) = dht_event(event) else {
                    continue;
                };
                let Some(pos) = pending.iter().position(|(query_id, _, _)| *query_id == id) else {
                    continue;
                };
                let (_, target_peer, provider_index) = pending.swap_remove(pos);
                let peer_info = match result {
                    QueryResult::GetClosestPeers(Ok(ok)) => ok
                        .peers
                        .into_iter()
                        .find(|peer| peer.peer_id == target_peer),
                    QueryResult::GetClosestPeers(Err(kad::GetClosestPeersError::Timeout { peers, .. })) => peers
                        .into_iter()
                        .find(|peer| peer.peer_id == target_peer),
                    _ => None,
                };
                let Some(peer_info) = peer_info else {
                    continue;
                };
                providers[provider_index] = Provider::from_parts(
                    Some(target_peer.to_string()),
                    peer_info
                        .addrs
                        .into_iter()
                        .map(|addr| addr.to_string())
                        .collect(),
                )?;
            }
        }
    }

    if !keep_unaddressed {
        providers.retain(|provider| !provider.addrs.is_empty());
    }
    Ok(providers)
}

fn peer_addresses_from_kbuckets(
    behaviour: &mut kad::Behaviour<MemoryStore>,
    peer_id: &PeerId,
) -> Vec<Multiaddr> {
    let mut addrs = Vec::new();
    for bucket in behaviour.kbuckets() {
        for entry in bucket.iter() {
            if entry.node.key.preimage() == peer_id {
                addrs.extend(entry.node.value.iter().cloned());
            }
        }
    }
    addrs
}

fn parse_peer_id(id: &str) -> Option<PeerId> {
    PeerId::from_str(id).ok()
}

fn parse_p2p_multiaddr(addr: &str) -> Option<(PeerId, Multiaddr)> {
    let mut multiaddr = Multiaddr::from_str(addr).ok()?;
    let peer = match multiaddr.iter().last()? {
        Protocol::P2p(peer) => peer,
        _ => return None,
    };
    multiaddr.pop();
    Some((peer, multiaddr))
}

fn http_url_from_multiaddr(addr: &str) -> Result<Option<Url>> {
    let parts: Vec<&str> = addr.split('/').filter(|part| !part.is_empty()).collect();
    let Some(http_pos) = parts
        .iter()
        .position(|part| *part == "http" || *part == "https")
    else {
        return Ok(None);
    };
    let scheme =
        if parts[http_pos] == "https" || parts.get(http_pos.wrapping_sub(1)) == Some(&"tls") {
            "https"
        } else {
            "http"
        };

    let host = parts
        .windows(2)
        .find_map(|pair| match pair[0] {
            "dns" | "dns4" | "dns6" | "ip4" | "ip6" => Some(pair[1]),
            _ => None,
        })
        .ok_or_else(|| RoutingError::InvalidProviderUrl(addr.to_string()))?;
    let port = parts.windows(2).find_map(|pair| {
        if pair[0] == "tcp" {
            Some(pair[1])
        } else {
            None
        }
    });

    let url = if let Some(port) = port {
        format!("{scheme}://{host}:{port}")
    } else {
        format!("{scheme}://{host}")
    };
    Url::parse(&url)
        .map(Some)
        .map_err(|_| RoutingError::InvalidProviderUrl(addr.to_string()))
}

#[cfg(not(target_os = "wasi"))]
fn lookup_http_client(silence: Duration, ceiling: Duration) -> HttpClient {
    orivon_ipfs_namesys::extra_roots::reqwest_builder()
        .connect_timeout(silence)
        .read_timeout(silence)
        .timeout(ceiling)
        .build()
        .expect("delegated routing HTTP client config is valid")
}

#[cfg(target_os = "wasi")]
fn lookup_http_client(_silence: Duration, _ceiling: Duration) -> HttpClient {}

#[cfg(test)]
mod lookup_tests;
#[cfg(test)]
mod walk_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use ipld_core::ipld::Ipld;
    use libp2p_identity::Keypair;
    use multihash::Multihash;
    use prost::Message;
    use std::collections::BTreeMap;

    const TEST_IPNS_VALIDITY: &str = "2126-01-01T00:00:00.000000000Z";
    const IPNS_SIGNATURE_PREFIX: &[u8] = b"ipns-signature:";
    const LIBP2P_KEY_CODEC: u64 = 0x72;

    #[tokio::test]
    async fn a_lookup_ends_a_grace_after_the_first_record_it_accepts_and_keeps_what_came_before_and_within() {
        let mut settling = Settling::new(|value: &[u8]| value.starts_with(b"good"), Duration::from_millis(1_500));
        assert!(!settling.found(b"bad-1".to_vec()), "a record the caller does not accept starts nothing");
        assert!(settling.settle_at.is_none());
        assert!(settling.found(b"good-1".to_vec()), "the first accepted record starts the grace");
        let at = settling.settle_at.expect("the grace is running");
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!settling.found(b"good-2".to_vec()), "a second accepted record is not the first");
        assert_eq!(settling.settle_at, Some(at), "and does not move the end of the grace");
        assert_eq!(settling.records.len(), 3, "every record found is kept, for the caller to choose the highest");
        assert!(at > tokio::time::Instant::now(), "the grace has not ended yet");
    }

    #[test]
    fn a_lookup_that_accepts_no_record_is_never_cut_short() {
        let mut settling = Settling::new(|_: &[u8]| false, Duration::ZERO);
        settling.found(b"anything".to_vec());
        assert!(settling.settle_at.is_none(), "`records` is this with nothing accepted: the walk runs to its end");
    }

    #[test]
    fn no_default_bootstrap_peer_is_known_by_a_dnsaddr_name_alone() {
        for addr in DEFAULT_BOOTSTRAP_PEERS {
            assert!(
                parse_p2p_multiaddr(addr).is_some(),
                "unparsable default bootstrap peer {addr}"
            );
        }
        let starting = LightDhtClient::default().starting_peers;
        assert_eq!(starting.len(), 6);
        for (peer, addrs) in starting {
            let other = addrs
                .iter()
                .any(|addr| !matches!(addr.iter().next(), Some(Protocol::Dnsaddr(_))));
            assert!(other, "{peer}: {addrs:?}");
        }
    }

    #[test]
    fn extracts_tls_http_provider_urls() {
        let body =
            r#"{"Providers":[{"ID":"peer","Addrs":["/dns4/example.com/tcp/443/tls/http"]}]}"#;
        let providers = parse_provider_response(body).unwrap();
        assert_eq!(providers[0].id.as_deref(), Some("peer"));
        assert_eq!(providers[0].http_urls[0].as_str(), "https://example.com/");
    }

    #[test]
    fn lab_drop_http_providers_for_cid_clears_only_matching_http_urls() {
        let cid = Cid::new_v1(0x55, Multihash::<64>::wrap(0x12, &[1; 32]).unwrap());
        let other = Cid::new_v1(0x55, Multihash::<64>::wrap(0x12, &[2; 32]).unwrap());
        let providers = vec![
            Provider::from_parts(
                Some("http-peer".into()),
                vec!["/dns4/example.com/tcp/443/tls/http".into()],
            )
            .unwrap(),
            Provider::from_parts(
                Some("bitswap-peer".into()),
                vec!["/ip4/127.0.0.1/tcp/4001".into()],
            )
            .unwrap(),
        ];

        assert!(!lab_drop_http_providers_for_cid_from_env_value(&cid, None));
        assert!(!lab_drop_http_providers_for_cid_from_env_value(
            &cid,
            Some(&other.to_string())
        ));
        assert!(lab_drop_http_providers_for_cid_from_env_value(
            &cid,
            Some(&format!("  {other}, {cid}  "))
        ));
        assert!(lab_drop_http_providers_for_cid_from_env_value(
            &cid,
            Some("*")
        ));

        let unchanged = lab_drop_http_providers_for_cid_with_env_value(
            &cid,
            providers.clone(),
            Some(&other.to_string()),
        );
        assert_eq!(unchanged[0].http_urls.len(), 1);
        assert_eq!(unchanged[0].addrs.len(), 1);

        let filtered =
            lab_drop_http_providers_for_cid_with_env_value(&cid, providers, Some(&cid.to_string()));
        assert!(filtered[0].http_urls.is_empty());
        assert_eq!(filtered[0].addrs[0], "/dns4/example.com/tcp/443/tls/http");
        assert!(filtered[1].http_urls.is_empty());
        assert_eq!(filtered[1].addrs[0], "/ip4/127.0.0.1/tcp/4001");
    }

    #[test]
    fn parses_ndjson_peer_records_with_uppercase_id() {
        let body = r#"{"Addrs":["/ip4/164.92.225.198/tcp/4001"],"ID":"12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP","Schema":"peer"}"#;
        let providers = parse_provider_response(body).unwrap();
        assert_eq!(
            providers[0].id.as_deref(),
            Some("12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP")
        );
        assert_eq!(providers[0].addrs[0], "/ip4/164.92.225.198/tcp/4001");
    }

    #[test]
    fn delegated_routing_normalizes_cidv0_to_cidv1_base32() {
        let hash = Multihash::<64>::wrap(0x12, &[0u8; 32]).unwrap();
        let cidv0 = Cid::new_v0(hash).unwrap();

        let lookup = delegated_lookup_cid(&cidv0);

        assert!(lookup.starts_with("bafy"), "{lookup}");
        assert_ne!(lookup, cidv0.to_string());
        let reparsed = lookup.parse::<Cid>().unwrap();
        assert_eq!(reparsed.codec(), cidv0.codec());
        assert_eq!(reparsed.hash(), cidv0.hash());
    }

    #[tokio::test]
    async fn delegated_routing_races_multiple_endpoints_until_success() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (bad_endpoint, bad_task) = spawn_delegated_response("not-json").await;
        let (empty_endpoint, empty_task) = spawn_delegated_response(r#"{"Providers":[]}"#).await;
        let (good_endpoint, good_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer","Addrs":["/dns4/example.com/tcp/443/tls/http"]}]}"#,
        )
        .await;

        let providers =
            DelegatedRoutingClient::with_endpoints([bad_endpoint, empty_endpoint, good_endpoint])
                .providers(&cid)
                .await
                .unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer"));
        assert_eq!(providers[0].http_urls[0].as_str(), "https://example.com/");
        for task in [bad_task, empty_task, good_task] {
            task.abort();
            let _ = task.await;
        }
    }

    #[tokio::test]
    async fn delegated_routing_merges_low_diversity_endpoint_results() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (first_endpoint, first_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-a","Addrs":["/ip4/127.0.0.1/tcp/4001"]}]}"#,
        )
        .await;
        let (second_endpoint, second_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-b","Addrs":["/ip4/127.0.0.2/tcp/4001"]}]}"#,
        )
        .await;

        let providers = DelegatedRoutingClient::with_endpoints([first_endpoint, second_endpoint])
            .providers(&cid)
            .await
            .unwrap();

        assert_eq!(providers.len(), 2);
        assert!(providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("peer-a")));
        assert!(providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("peer-b")));
        assert_eq!(bitswap_provider_diversity(&providers), 2);
        for task in [first_task, second_task] {
            task.abort();
            let _ = task.await;
        }
    }

    #[tokio::test]
    async fn delegated_routing_returns_single_low_diversity_result_when_others_empty() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (first_endpoint, first_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-a","Addrs":["/ip4/127.0.0.1/tcp/4001"]}]}"#,
        )
        .await;
        let (empty_endpoint, empty_task) = spawn_delegated_response(r#"{"Providers":[]}"#).await;

        let providers = DelegatedRoutingClient::with_endpoints([first_endpoint, empty_endpoint])
            .providers(&cid)
            .await
            .unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer-a"));
        for task in [first_task, empty_task] {
            task.abort();
            let _ = task.await;
        }
    }

    #[tokio::test]
    async fn delegated_routing_low_diversity_merge_wait_is_bounded() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (first_endpoint, first_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-a","Addrs":["/ip4/127.0.0.1/tcp/4001"]}]}"#,
        )
        .await;
        let (slow_endpoint, slow_task) = spawn_delayed_delegated_response(
            r#"{"Providers":[{"ID":"peer-b","Addrs":["/ip4/127.0.0.2/tcp/4001"]}]}"#,
            Duration::from_secs(5),
        )
        .await;

        let started = std::time::Instant::now();
        let providers = DelegatedRoutingClient::with_endpoints([first_endpoint, slow_endpoint])
            .providers(&cid)
            .await
            .unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer-a"));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "low-diversity delegated merge wait should stay bounded"
        );
        for task in [first_task, slow_task] {
            task.abort();
            let _ = task.await;
        }
    }

    #[tokio::test]
    async fn delegated_routing_self_hedges_slow_single_endpoint() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (endpoint, task, request_count) = spawn_sequence_delegated_responses_with_delays(vec![
            (
                r#"{"Providers":[{"ID":"slow-peer","Addrs":["/dns4/slow.example/tcp/443/tls/http"]}]}"#,
                SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER + Duration::from_millis(300),
            ),
            (
                r#"{"Providers":[{"ID":"fast-peer","Addrs":["/dns4/fast.example/tcp/443/tls/http"]}]}"#,
                Duration::ZERO,
            ),
        ])
        .await;

        let started = std::time::Instant::now();
        let providers = DelegatedRoutingClient::new(endpoint)
            .providers(&cid)
            .await
            .unwrap();

        assert!(
            started.elapsed()
                < SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER + Duration::from_millis(250),
            "delegated self hedge should return before the first slow response"
        );
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("fast-peer"));
        assert_eq!(
            request_count.load(Ordering::Relaxed),
            2,
            "slow single endpoint should receive a duplicate request"
        );
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn a_delegated_endpoint_that_answers_404_has_no_records_and_that_is_an_empty_answer() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (endpoint, task, _requests) =
            spawn_scripted_delegated_service(vec![Reply::Status(404, "")]).await;

        let result = DelegatedRoutingClient::new(endpoint).providers(&cid).await;

        assert!(
            matches!(&result, Ok(providers) if providers.is_empty()),
            "a 404 is the service saying it knows no provider: {result:?}"
        );
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn two_delegated_endpoints_one_empty_and_one_failed_give_the_failure() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (empty_endpoint, empty_task) = spawn_delegated_response(NO_PROVIDER).await;
        let refused_endpoint = refused_delegated_endpoint().await;

        let result = DelegatedRoutingClient::with_endpoints([empty_endpoint, refused_endpoint])
            .providers(&cid)
            .await;

        assert!(
            matches!(&result, Err(RoutingError::Http(_))),
            "an empty answer does not hide the endpoint that failed: {result:?}"
        );
        empty_task.abort();
        let _ = empty_task.await;
    }

    #[tokio::test]
    async fn two_delegated_endpoints_that_both_answered_empty_give_an_empty_answer() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (empty_endpoint, empty_task) = spawn_delegated_response(NO_PROVIDER).await;
        let (not_found_endpoint, not_found_task, _requests) =
            spawn_scripted_delegated_service(vec![Reply::Status(404, "")]).await;

        let result =
            DelegatedRoutingClient::with_endpoints([empty_endpoint, not_found_endpoint])
                .providers(&cid)
                .await;

        assert!(
            matches!(&result, Ok(providers) if providers.is_empty()),
            "every endpoint answered and none listed a provider: {result:?}"
        );
        empty_task.abort();
        let _ = empty_task.await;
        not_found_task.abort();
        let _ = not_found_task.await;
    }

    #[tokio::test]
    async fn two_delegated_endpoints_one_failed_and_one_listing_a_provider_give_the_provider() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let refused_endpoint = refused_delegated_endpoint().await;
        let (good_endpoint, good_task) = spawn_delegated_response(ONE_PROVIDER).await;

        let providers = DelegatedRoutingClient::with_endpoints([refused_endpoint, good_endpoint])
            .providers(&cid)
            .await
            .unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer"));
        good_task.abort();
        let _ = good_task.await;
    }

    #[tokio::test]
    async fn observed_delegated_routing_records_provider_lookup_stats() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (endpoint, task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer","Addrs":["/dns4/example.com/tcp/443/tls/http"]}]}"#,
        )
        .await;
        let stats = RoutingStatsHandle::default();
        let client = ProviderRoutingClient::from(DelegatedRoutingClient::new(endpoint))
            .with_stats(stats.clone());

        let providers = client.providers(&cid).await.unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(
            stats.snapshot(),
            RoutingStats {
                delegated_provider_lookups: 1,
                delegated_provider_results: 1,
                delegated_provider_errors: 0,
                dht_provider_lookups: 0,
                dht_provider_results: 0,
                dht_provider_errors: 0,
            }
        );
        task.abort();
        let _ = task.await;
    }

    const AUTO_TEST_CID: &str = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u";

    fn unreachable_dht() -> LightDhtClient {
        LightDhtClient::new(vec![
            "/ip4/203.0.113.1/tcp/4001/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN"
                .to_string(),
        ])
        .with_query_timeout(Duration::from_secs(30))
        .with_max_providers(1)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_starts_both_lookups_and_the_delegated_answer_wins_while_the_dht_is_stuck()
    {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (endpoint, delegated_task) = spawn_delegated_response(
            r#"{"Providers":[{"ID":"peer-a","Addrs":["/ip4/127.0.0.1/tcp/4101"]}]}"#,
        )
        .await;
        let stats = RoutingStatsHandle::default();
        let client = ProviderRoutingClient::from(AutoRoutingClient::new(
            DelegatedRoutingClient::new(endpoint),
            unreachable_dht(),
        ))
        .with_stats(stats.clone());

        let started = std::time::Instant::now();
        let providers = client.providers(&cid).await.unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer-a"));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a stuck DHT lookup must not delay a delegated answer"
        );
        assert_eq!(
            stats.snapshot(),
            RoutingStats {
                delegated_provider_lookups: 1,
                delegated_provider_results: 1,
                delegated_provider_errors: 0,
                dht_provider_lookups: 1,
                dht_provider_results: 0,
                dht_provider_errors: 0,
            }
        );
        delegated_task.abort();
        let _ = delegated_task.await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_dht_answer_wins_while_the_delegated_service_is_slow() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (dht_peer, dht_addr, dht_task) = spawn_local_dht_provider(cid).await;
        let dht_peer_string = dht_peer.to_string();
        let (endpoint, delegated_task, _requests) =
            spawn_sequence_delegated_responses_with_delays(vec![(
                r#"{"Providers":[{"ID":"slow-peer","Addrs":["/ip4/127.0.0.1/tcp/4101"]}]}"#,
                Duration::from_secs(20),
            )])
            .await;
        let stats = RoutingStatsHandle::default();
        let dht = LightDhtClient::new(vec![format!("{dht_addr}/p2p/{dht_peer}")])
            .with_query_timeout(Duration::from_secs(5))
            .with_max_providers(1);
        let client = ProviderRoutingClient::from(AutoRoutingClient::new(
            DelegatedRoutingClient::new(endpoint),
            dht,
        ))
        .with_stats(stats.clone());

        let started = std::time::Instant::now();
        let providers = client.providers(&cid).await.unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some(dht_peer_string.as_str()));
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the DHT answer must not wait for the slow delegated service"
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.dht_provider_lookups, 1);
        assert_eq!(snapshot.dht_provider_results, 1);
        assert_eq!(snapshot.delegated_provider_lookups, 1);
        assert_eq!(snapshot.delegated_provider_results, 0);
        delegated_task.abort();
        dht_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_listing_names_the_provider_the_dht_found_with_its_addresses_and_says_the_walk_ended() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (dht_peer, dht_addr, dht_task) = spawn_local_dht_provider(cid).await;
        let dht = LightDhtClient::new(vec![format!("{dht_addr}/p2p/{dht_peer}")])
            .with_query_timeout(Duration::from_secs(10))
            .with_max_providers(8);

        let lookup = dht.lookup(&cid).await.unwrap();

        assert_eq!(lookup.providers.len(), 1, "{lookup:?}");
        assert_eq!(lookup.providers[0].id.as_deref(), Some(dht_peer.to_string().as_str()));
        assert!(
            lookup.providers[0]
                .addrs
                .iter()
                .any(|addr| addr.starts_with("/ip4/127.0.0.1/tcp/")),
            "{lookup:?}"
        );
        assert!(lookup.complete, "one server answered and had no closer peer to ask");
        dht_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_listing_stopped_by_the_number_asked_for_is_not_complete() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (dht_peer, dht_addr, dht_task) = spawn_local_dht_provider(cid).await;
        let dht = LightDhtClient::new(vec![format!("{dht_addr}/p2p/{dht_peer}")])
            .with_query_timeout(Duration::from_secs(10))
            .with_max_providers(1);

        let lookup = dht.lookup(&cid).await.unwrap();

        assert_eq!(lookup.providers.len(), 1);
        assert!(!lookup.complete, "there may be more than the one asked for");
        dht_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_listing_that_finds_nothing_before_the_time_is_up_is_empty_and_incomplete_not_an_error() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let dht = unreachable_dht().with_query_timeout(Duration::from_secs(1));

        let started = std::time::Instant::now();
        let lookup = dht.lookup(&cid).await.unwrap();

        assert!(lookup.providers.is_empty());
        assert!(!lookup.complete);
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "the time asked for bounds the whole listing, took {:?}",
            started.elapsed()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_an_empty_delegated_answer_waits_for_the_dht() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (dht_peer, dht_addr, dht_task) = spawn_local_dht_provider(cid).await;
        let dht_peer_string = dht_peer.to_string();
        let (endpoint, delegated_task, request_count) =
            spawn_sequence_delegated_responses(vec![r#"{"Providers":[]}"#, r#"{"Providers":[]}"#])
                .await;
        let dht = LightDhtClient::new(vec![format!("{dht_addr}/p2p/{dht_peer}")])
            .with_query_timeout(Duration::from_secs(5))
            .with_max_providers(1);
        let client = AutoRoutingClient::new(DelegatedRoutingClient::new(endpoint), dht);

        let providers = client.providers(&cid).await.unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some(dht_peer_string.as_str()));
        assert!(request_count.load(Ordering::Relaxed) >= 1);
        delegated_task.abort();
        dht_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_a_failed_delegated_service_waits_for_the_dht() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (dht_peer, dht_addr, dht_task) = spawn_local_dht_provider(cid).await;
        let dht_peer_string = dht_peer.to_string();
        let stats = RoutingStatsHandle::default();
        let dht = LightDhtClient::new(vec![format!("{dht_addr}/p2p/{dht_peer}")])
            .with_query_timeout(Duration::from_secs(5))
            .with_max_providers(1);
        let client = ProviderRoutingClient::from(AutoRoutingClient::new(
            DelegatedRoutingClient::new("http://127.0.0.1:1"),
            dht,
        ))
        .with_stats(stats.clone());

        let providers = client.providers(&cid).await.unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some(dht_peer_string.as_str()));
        assert_eq!(
            stats.snapshot().delegated_provider_errors,
            2,
            "a refused connection is asked once more, and each ask that failed counts"
        );
        dht_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_reports_both_failures_when_neither_lookup_answers() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let stats = RoutingStatsHandle::default();
        let client = ProviderRoutingClient::from(AutoRoutingClient::new(
            DelegatedRoutingClient::new("http://127.0.0.1:1"),
            LightDhtClient::new(Vec::new()).with_query_timeout(Duration::from_millis(1)),
        ))
        .with_stats(stats.clone());

        let err = client.providers(&cid).await.unwrap_err();

        let message = err.to_string();
        assert!(message.contains("delegated routing failed"), "{message}");
        assert!(message.contains("light DHT failed"), "{message}");
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.delegated_provider_lookups, 2);
        assert_eq!(snapshot.delegated_provider_errors, 2);
        assert_eq!(snapshot.dht_provider_errors, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_returns_empty_when_both_lookups_find_nothing() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (endpoint, delegated_task, _requests) =
            spawn_sequence_delegated_responses(vec![r#"{"Providers":[]}"#, r#"{"Providers":[]}"#])
                .await;
        let other_cid = "bafkreics6j5mseetgvdogstccj7zi7jypg53q5r6pco4u734nxhajujt3i"
            .parse::<Cid>()
            .unwrap();
        let (dht_peer, dht_addr, dht_task) = spawn_local_dht_provider(other_cid).await;
        let dht = LightDhtClient::new(vec![format!("{dht_addr}/p2p/{dht_peer}")])
            .with_query_timeout(Duration::from_secs(2))
            .with_max_providers(1);
        let client = AutoRoutingClient::new(DelegatedRoutingClient::new(endpoint), dht);

        let result = client.providers(&cid).await;

        assert!(
            matches!(&result, Ok(providers) if providers.is_empty()),
            "no provider anywhere is an empty answer: {result:?}"
        );
        delegated_task.abort();
        dht_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_a_failed_delegated_service_and_a_dht_that_found_nothing_give_the_delegated_failure(
    ) {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (dht_peer, dht_addr, dht_task) = spawn_local_dht_server().await;
        let dht = LightDhtClient::new(vec![format!("{dht_addr}/p2p/{dht_peer}")])
            .with_query_timeout(Duration::from_secs(5))
            .with_max_providers(1);
        let client = AutoRoutingClient::new(
            DelegatedRoutingClient::new(refused_delegated_endpoint().await),
            dht,
        );

        let result = client.providers(&cid).await;

        assert!(
            matches!(&result, Err(RoutingError::Http(_))),
            "a lookup that failed is not a lookup that found nobody: {result:?}"
        );
        dht_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_a_404_from_the_delegated_service_and_a_dht_that_found_nothing_are_no_provider() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (dht_peer, dht_addr, dht_task) = spawn_local_dht_server().await;
        let dht = LightDhtClient::new(vec![format!("{dht_addr}/p2p/{dht_peer}")])
            .with_query_timeout(Duration::from_secs(5))
            .with_max_providers(1);
        let (endpoint, delegated_task, _requests) = spawn_scripted_delegated_service(vec![
            Reply::Status(404, ""),
            Reply::Status(404, ""),
        ])
        .await;
        let client = AutoRoutingClient::new(DelegatedRoutingClient::new(endpoint), dht);

        let result = client.providers(&cid).await;

        assert!(
            matches!(&result, Ok(providers) if providers.is_empty()),
            "both lookups answered and neither knows a provider: {result:?}"
        );
        delegated_task.abort();
        dht_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_routing_an_empty_delegated_answer_and_a_failed_dht_give_the_dht_failure() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (endpoint, delegated_task, _requests) =
            spawn_sequence_delegated_responses(vec![NO_PROVIDER, NO_PROVIDER]).await;
        let client = AutoRoutingClient::new(
            DelegatedRoutingClient::new(endpoint),
            LightDhtClient::new(Vec::new()).with_query_timeout(Duration::from_millis(1)),
        );

        let result = client.providers(&cid).await;

        assert!(
            matches!(&result, Err(RoutingError::Dht(_))),
            "the DHT failed and the service answered none: {result:?}"
        );
        delegated_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_delegated_lookup_whose_connection_broke_is_asked_once_more_and_returns_what_the_second_ask_lists(
    ) {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (endpoint, task, requests) = spawn_scripted_delegated_service(vec![
            Reply::Hangup,
            Reply::Status(200, ONE_PROVIDER),
        ])
        .await;
        let stats = RoutingStatsHandle::default();
        let client = AutoRoutingClient::new(
            DelegatedRoutingClient::new(endpoint),
            LightDhtClient::new(Vec::new()),
        );

        let mut asked = Gathering::start(&client.delegated, &cid);
        let providers = client
            .delegated_lookup(&cid, &mut asked, Some(&stats))
            .await
            .unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some("peer"));
        assert_eq!(requests.load(Ordering::Relaxed), 2);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.delegated_provider_lookups, 2);
        assert_eq!(snapshot.delegated_provider_errors, 1);
        assert_eq!(snapshot.delegated_provider_results, 1);
        task.abort();
        let _ = task.await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_delegated_lookup_that_twice_gets_no_response_stays_a_failure_and_is_never_empty() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (endpoint, task, requests) =
            spawn_scripted_delegated_service(vec![Reply::Hangup, Reply::Hangup]).await;
        let stats = RoutingStatsHandle::default();
        let client = AutoRoutingClient::new(
            DelegatedRoutingClient::new(endpoint),
            LightDhtClient::new(Vec::new()),
        );

        let mut asked = Gathering::start(&client.delegated, &cid);
        let result = client
            .delegated_lookup(&cid, &mut asked, Some(&stats))
            .await;

        assert!(matches!(&result, Err(RoutingError::Http(_))), "{result:?}");
        assert_eq!(requests.load(Ordering::Relaxed), 2);
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.delegated_provider_lookups, 2);
        assert_eq!(snapshot.delegated_provider_errors, 2);
        task.abort();
        let _ = task.await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_delegated_lookup_that_failed_with_a_status_is_asked_once_only() {
        let cid = AUTO_TEST_CID.parse::<Cid>().unwrap();
        let (endpoint, task, requests) = spawn_scripted_delegated_service(vec![
            Reply::Status(500, "boom"),
            Reply::Status(200, ONE_PROVIDER),
        ])
        .await;
        let stats = RoutingStatsHandle::default();
        let client = AutoRoutingClient::new(
            DelegatedRoutingClient::new(endpoint),
            LightDhtClient::new(Vec::new()),
        );

        let mut asked = Gathering::start(&client.delegated, &cid);
        let result = client
            .delegated_lookup(&cid, &mut asked, Some(&stats))
            .await;

        assert!(result.is_err(), "a 500 is a failure: {result:?}");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            requests.load(Ordering::Relaxed),
            1,
            "a service that answered is not asked again"
        );
        let snapshot = stats.snapshot();
        assert_eq!(snapshot.delegated_provider_lookups, 1);
        assert_eq!(snapshot.delegated_provider_errors, 1);
        task.abort();
        let _ = task.await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn observed_light_dht_records_provider_lookup_stats() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let stats = RoutingStatsHandle::default();
        let client = ProviderRoutingClient::from(
            LightDhtClient::new(Vec::new()).with_query_timeout(Duration::from_millis(1)),
        )
        .with_stats(stats.clone());

        let err = client.providers(&cid).await.unwrap_err();

        assert!(matches!(err, RoutingError::Dht(_)));
        assert_eq!(
            stats.snapshot(),
            RoutingStats {
                delegated_provider_lookups: 0,
                delegated_provider_results: 0,
                delegated_provider_errors: 0,
                dht_provider_lookups: 1,
                dht_provider_results: 0,
                dht_provider_errors: 1,
            }
        );
    }

    #[test]
    fn rejects_malformed_delegated_provider_responses() {
        assert!(matches!(
            parse_provider_response("not-json").unwrap_err(),
            RoutingError::InvalidResponse(_)
        ));
        assert!(matches!(
            parse_provider_response(r#"{"Providers":[{"Addrs":["/tcp/443/tls/http"]}]}"#)
                .unwrap_err(),
            RoutingError::InvalidProviderUrl(_)
        ));
    }

    #[test]
    fn caps_delegated_provider_records() {
        let providers = (0..(MAX_DELEGATED_ROUTING_PROVIDERS + 8))
            .map(|index| {
                Provider::from_parts(
                    Some(format!("peer-{index}")),
                    vec![format!("/ip4/127.0.0.1/tcp/{}", 4000 + index)],
                )
                .unwrap()
            })
            .collect::<Vec<_>>();

        let capped = limit_delegated_providers(providers);

        assert_eq!(capped.len(), MAX_DELEGATED_ROUTING_PROVIDERS);
        assert_eq!(capped[0].id.as_deref(), Some("peer-0"));
        let last_expected = format!("peer-{}", MAX_DELEGATED_ROUTING_PROVIDERS - 1);
        assert_eq!(
            capped[MAX_DELEGATED_ROUTING_PROVIDERS - 1].id.as_deref(),
            Some(last_expected.as_str())
        );
    }

    #[tokio::test]
    async fn delegated_routing_returns_after_enough_streamed_http_providers() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let fast_head = (0..STREAMING_DELEGATED_HTTP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"peer-{index}","Addrs":["/dns4/provider-{index}.example/tcp/443/tls/http"]}}"#
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(2))
                .await;

        let providers = tokio::time::timeout(
            Duration::from_millis(500),
            DelegatedRoutingClient::new(endpoint).providers(&cid),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(providers.len(), STREAMING_DELEGATED_HTTP_PROVIDER_TARGET);
        assert_eq!(
            providers[0].http_urls[0].as_str(),
            "https://provider-0.example/"
        );
        assert!(!providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("late-peer")));
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn streamed_delegated_response_reports_response_stats() {
        let fast_head = (0..STREAMING_DELEGATED_HTTP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"peer-{index}","Addrs":["/dns4/provider-{index}.example/tcp/443/tls/http"]}}"#
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(2))
                .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let response = tokio::time::timeout(
            Duration::from_millis(500),
            limited_response_providers(response, MAX_DELEGATED_ROUTING_RESPONSE_BYTES),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            response.providers.len(),
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert_eq!(
            response.stats.http_provider_count,
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert_eq!(
            response.stats.line_count,
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert!(response.stats.bytes_read > 0);
        assert!(response.stats.first_chunk_elapsed.is_some());
        assert!(response.stats.first_http_provider_elapsed.is_some());
        assert!(response.stats.target_met_elapsed.is_some());
        assert!(response.stats.target_returned_early);
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn streamed_delegated_response_returns_after_first_http_provider_grace() {
        let fast_head = r#"{"ID":"peer-0","Addrs":["/dns4/provider-0.example/tcp/443/tls/http"]}"#
            .to_string()
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(2))
                .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let response = tokio::time::timeout(
            Duration::from_millis(800),
            limited_response_providers(response, MAX_DELEGATED_ROUTING_RESPONSE_BYTES),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(response.providers.len(), 1);
        assert_eq!(response.providers[0].id.as_deref(), Some("peer-0"));
        assert_eq!(response.stats.http_provider_count, 1);
        assert_eq!(response.stats.line_count, 1);
        assert!(response.stats.first_http_provider_elapsed.is_some());
        assert!(response.stats.target_met_elapsed.is_none());
        assert!(!response.stats.target_returned_early);
        assert!(!response
            .providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("late-peer")));
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn streamed_delegated_response_can_return_after_direct_bitswap_target() {
        let fast_head = (0..STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"{}","Addrs":["/ip4/127.0.0.{}/tcp/{}"]}}"#,
                    Keypair::generate_ed25519().public().to_peer_id(),
                    index + 1,
                    4100 + index
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(2))
                .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let response = tokio::time::timeout(
            Duration::from_millis(500),
            limited_response_providers_with_direct_bitswap_target(
                response,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                true,
                Duration::ZERO,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            supported_direct_bitswap_provider_diversity(&response.providers),
            STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET
        );
        assert_eq!(response.stats.target_kind, Some("direct_bitswap"));
        assert!(response.stats.target_met_elapsed.is_some());
        assert!(response.stats.target_returned_early);
        assert_eq!(response.stats.http_provider_count, 0);
        assert!(!response
            .providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("late-peer")));
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn direct_bitswap_target_waits_for_http_tail_inside_grace() {
        let fast_head = (0..STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"{}","Addrs":["/ip4/127.0.0.{}/tcp/{}"]}}"#,
                    Keypair::generate_ed25519().public().to_peer_id(),
                    index + 1,
                    4100 + index
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let http_tail = (0..STREAMING_DELEGATED_HTTP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"http-peer-{index}","Addrs":["/dns4/provider-{index}.example/tcp/443/tls/http"]}}"#
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let (endpoint, task) = spawn_streaming_delegated_response(
            fast_head,
            http_tail,
            Duration::from_millis(
                (STREAMING_DELEGATED_DIRECT_BITSWAP_TARGET_GRACE.as_millis() as u64) / 2,
            ),
        )
        .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let response = tokio::time::timeout(
            Duration::from_millis(500),
            limited_response_providers_with_direct_bitswap_target(
                response,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                true,
                Duration::ZERO,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(
            response.stats.http_provider_count,
            STREAMING_DELEGATED_HTTP_PROVIDER_TARGET
        );
        assert_eq!(response.stats.target_kind, Some("http_provider"));
        assert!(response.stats.target_returned_early);
        assert!(response
            .providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("http-peer-0")));
        task.abort();
        let _ = task.await;
    }

    #[tokio::test]
    async fn direct_bitswap_target_can_wait_for_min_elapsed_floor() {
        let fast_head = (0..STREAMING_DELEGATED_DIRECT_BITSWAP_PROVIDER_TARGET)
            .map(|index| {
                format!(
                    r#"{{"ID":"{}","Addrs":["/ip4/127.0.0.{}/tcp/{}"]}}"#,
                    Keypair::generate_ed25519().public().to_peer_id(),
                    index + 1,
                    4100 + index
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let slow_tail = r#"{"ID":"late-peer","Addrs":["/dns4/late.example/tcp/443/tls/http"]}"#;
        let (endpoint, task) =
            spawn_streaming_delegated_response(fast_head, slow_tail.into(), Duration::from_secs(1))
                .await;
        let response = reqwest::get(format!("{endpoint}/providers/test"))
            .await
            .unwrap();

        let min_elapsed = Duration::from_millis(250);
        let started = Instant::now();
        let response = tokio::time::timeout(
            Duration::from_millis(700),
            limited_response_providers_with_direct_bitswap_target(
                response,
                MAX_DELEGATED_ROUTING_RESPONSE_BYTES,
                true,
                min_elapsed,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(
            started.elapsed() >= Duration::from_millis(200),
            "direct Bitswap target should wait for the configured floor before returning"
        );
        assert_eq!(response.stats.target_kind, Some("direct_bitswap"));
        assert!(response.stats.target_returned_early);
        assert!(!response
            .providers
            .iter()
            .any(|provider| provider.id.as_deref() == Some("late-peer")));
        task.abort();
        let _ = task.await;
    }

    #[test]
    fn direct_bitswap_target_ignores_http_relay_and_peerless_addrs() {
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        let providers = vec![
            Provider::from_parts(
                Some(peer.to_string()),
                vec![
                    "/dns4/provider.example/tcp/443/tls/http".to_string(),
                    "/ip4/127.0.0.1/tcp/4001/p2p-circuit".to_string(),
                    "/ip4/127.0.0.1/udp/4001/quic-v1/webtransport".to_string(),
                    "/ip4/127.0.0.1/tcp/4001".to_string(),
                ],
            )
            .unwrap(),
            Provider::from_parts(None, vec!["/ip4/127.0.0.2/tcp/4002".to_string()]).unwrap(),
        ];

        assert_eq!(supported_direct_bitswap_provider_diversity(&providers), 1);
    }

    #[test]
    fn direct_bitswap_target_min_elapsed_parses_override() {
        assert_eq!(
            streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(None),
            Duration::ZERO
        );
        assert_eq!(
            streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(Some("250")),
            Duration::from_millis(250)
        );
        assert_eq!(
            streaming_delegated_direct_bitswap_target_min_elapsed_from_env_value(Some("bad")),
            Duration::ZERO
        );
    }

    #[test]
    fn delegated_self_hedge_after_parses_override() {
        assert_eq!(
            single_delegated_endpoint_self_hedge_after_from_env_value(None),
            SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER
        );
        assert_eq!(
            single_delegated_endpoint_self_hedge_after_from_env_value(Some("250")),
            Duration::from_millis(250)
        );
        assert_eq!(
            single_delegated_endpoint_self_hedge_after_from_env_value(Some("0")),
            Duration::from_millis(0)
        );
        assert_eq!(
            single_delegated_endpoint_self_hedge_after_from_env_value(Some("bad")),
            SINGLE_DELEGATED_ENDPOINT_SELF_HEDGE_AFTER
        );
    }

    #[tokio::test]
    async fn rejects_oversized_delegated_response_body() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let response =
                b"HTTP/1.1 200 OK\r\ncontent-length: 8\r\nconnection: close\r\n\r\n12345678";
            tokio::io::AsyncWriteExt::write_all(&mut stream, response)
                .await
                .unwrap();
        });

        let response = reqwest::get(format!("http://{addr}/routing/v1/providers/test"))
            .await
            .unwrap();
        let err = limited_response_providers(response, 4).await.unwrap_err();

        assert!(matches!(err, RoutingError::InvalidResponse(_)));
        task.await.unwrap();
    }

    async fn spawn_delegated_response(body: &'static str) -> (String, tokio::task::JoinHandle<()>) {
        spawn_delegated_response_owned(body.to_string()).await
    }

    async fn spawn_delayed_delegated_response(
        body: &'static str,
        delay: Duration,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let body = body.to_string();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
            tokio::time::sleep(delay).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                .await
                .unwrap();
        });
        (format!("http://{addr}/routing/v1"), task)
    }

    async fn spawn_delegated_response_owned(body: String) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                .await
                .unwrap();
        });
        (format!("http://{addr}/routing/v1"), task)
    }

    async fn spawn_streaming_delegated_response(
        fast_head: String,
        slow_tail: String,
        tail_delay: Duration,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
            let response_head = b"HTTP/1.1 200 OK\r\ncontent-type: application/x-ndjson\r\nconnection: close\r\n\r\n";
            tokio::io::AsyncWriteExt::write_all(&mut stream, response_head)
                .await
                .unwrap();
            tokio::io::AsyncWriteExt::write_all(&mut stream, fast_head.as_bytes())
                .await
                .unwrap();
            tokio::time::sleep(tail_delay).await;
            let _ = tokio::io::AsyncWriteExt::write_all(&mut stream, slow_tail.as_bytes()).await;
        });
        (format!("http://{addr}/routing/v1"), task)
    }

    async fn spawn_sequence_delegated_responses(
        bodies: Vec<&'static str>,
    ) -> (
        String,
        tokio::task::JoinHandle<()>,
        Arc<std::sync::atomic::AtomicU64>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let request_count = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let task_request_count = request_count.clone();
        let bodies = bodies.into_iter().map(str::to_string).collect::<Vec<_>>();
        let task = tokio::spawn(async move {
            for body in bodies {
                let (mut stream, _) = listener.accept().await.unwrap();
                task_request_count.fetch_add(1, Ordering::Relaxed);
                let mut request = vec![0u8; 4096];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                    .await
                    .unwrap();
            }
        });
        (format!("http://{addr}/routing/v1"), task, request_count)
    }

    async fn spawn_sequence_delegated_responses_with_delays(
        responses: Vec<(&'static str, Duration)>,
    ) -> (
        String,
        tokio::task::JoinHandle<()>,
        Arc<std::sync::atomic::AtomicU64>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let request_count = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let task_request_count = request_count.clone();
        let responses = responses
            .into_iter()
            .map(|(body, delay)| (body.to_string(), delay))
            .collect::<std::collections::VecDeque<_>>();
        let responses = Arc::new(tokio::sync::Mutex::new(responses));
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let Some((body, delay)) = responses.lock().await.pop_front() else {
                    break;
                };
                let request_count = task_request_count.clone();
                tokio::spawn(async move {
                    request_count.fetch_add(1, Ordering::Relaxed);
                    let mut request = vec![0u8; 4096];
                    let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
                    tokio::time::sleep(delay).await;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ =
                        tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes()).await;
                });
            }
        });
        (format!("http://{addr}/routing/v1"), task, request_count)
    }

    /// What a scripted delegated service does with one connection.
    enum Reply {
        Status(u16, &'static str),
        /// Reads the request and closes the connection without a word.
        Hangup,
    }

    /// A delegated service that follows `script` one connection at a time and hangs up on every
    /// connection after it. The count is the number of connections it was asked on.
    async fn spawn_scripted_delegated_service(
        script: Vec<Reply>,
    ) -> (
        String,
        tokio::task::JoinHandle<()>,
        Arc<std::sync::atomic::AtomicU64>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let request_count = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let task_request_count = request_count.clone();
        let mut script = script.into_iter();
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                task_request_count.fetch_add(1, Ordering::Relaxed);
                let reply = script.next().unwrap_or(Reply::Hangup);
                let mut request = vec![0u8; 4096];
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request).await;
                if let Reply::Status(status, body) = reply {
                    let response = format!(
                        "HTTP/1.1 {status} Scripted\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ =
                        tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes()).await;
                }
            }
        });
        (format!("http://{addr}/routing/v1"), task, request_count)
    }

    /// An endpoint nothing listens on: a connection to it is refused at once.
    async fn refused_delegated_endpoint() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        format!("http://{addr}/routing/v1")
    }

    const ONE_PROVIDER: &str =
        r#"{"Providers":[{"ID":"peer","Addrs":["/dns4/example.com/tcp/443/tls/http"]}]}"#;
    const NO_PROVIDER: &str = r#"{"Providers":[]}"#;

    #[test]
    fn parses_dht_bootstrap_multiaddr() {
        let (peer, addr) = parse_p2p_multiaddr(
            "/dnsaddr/ny5.bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
        )
        .unwrap();
        assert_eq!(
            peer.to_string(),
            "QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa"
        );
        assert_eq!(addr.to_string(), "/dnsaddr/ny5.bootstrap.libp2p.io");
    }

    #[test]
    fn dht_tuning_reads_numbers_within_bounds_and_ignores_the_rest() {
        let vars = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| value.to_string())
            }
        };
        let default = DhtTuning::from_vars(vars(&[]));
        assert_eq!(default.parallelism, DHT_PARALLELISM);
        assert_eq!(default.established, DHT_MAX_ESTABLISHED_CONNECTIONS);
        let tuned = DhtTuning::from_vars(vars(&[
            ("ORIVON_IPFS_DHT_PARALLELISM", " 10 "),
            ("ORIVON_IPFS_DHT_CONNECTIONS", "9999"),
            ("ORIVON_IPFS_DHT_CONNECT_TIMEOUT_MS", "1"),
            ("ORIVON_IPFS_DHT_PENDING_CONNECTIONS", "many"),
        ]));
        assert_eq!(tuned.parallelism, 10);
        assert_eq!(tuned.established, 256);
        assert_eq!(tuned.connection_timeout, Duration::from_millis(500));
        assert_eq!(tuned.pending_outgoing, DHT_MAX_PENDING_OUTGOING_CONNECTIONS);
    }

    #[test]
    fn dht_socket_numbers_are_read_within_bounds_and_the_rest_is_ignored() {
        let vars = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| value.to_string())
            }
        };
        let default = DhtTuning::from_vars(vars(&[]));
        assert_eq!(default.sockets, DHT_SOCKETS);
        assert_eq!(default.sockets, 192);
        assert_eq!(default.socket_wait, DHT_SOCKET_WAIT);
        assert_eq!(default.socket_wait, Duration::from_secs(5));

        let tuned = DhtTuning::from_vars(vars(&[
            ("ORIVON_IPFS_DHT_SOCKETS", " 96 "),
            ("ORIVON_IPFS_DHT_SOCKET_WAIT_MS", "250"),
        ]));
        assert_eq!(tuned.sockets, 96);
        assert_eq!(tuned.socket_wait, Duration::from_millis(250));

        let above = DhtTuning::from_vars(vars(&[
            ("ORIVON_IPFS_DHT_SOCKETS", "99999"),
            ("ORIVON_IPFS_DHT_SOCKET_WAIT_MS", "9999999"),
        ]));
        assert_eq!(above.sockets, 1024);
        assert_eq!(above.socket_wait, Duration::from_millis(60_000));

        let below = DhtTuning::from_vars(vars(&[
            ("ORIVON_IPFS_DHT_SOCKETS", "0"),
            ("ORIVON_IPFS_DHT_SOCKET_WAIT_MS", "0"),
        ]));
        assert_eq!(
            below.sockets, 1,
            "a budget of no place would refuse every dial"
        );
        assert_eq!(
            below.socket_wait,
            Duration::ZERO,
            "no wait is a setting, not a default"
        );

        let not_numbers = DhtTuning::from_vars(vars(&[
            ("ORIVON_IPFS_DHT_SOCKETS", "many"),
            ("ORIVON_IPFS_DHT_SOCKET_WAIT_MS", "-5"),
        ]));
        assert_eq!(not_numbers.sockets, DHT_SOCKETS);
        assert_eq!(not_numbers.socket_wait, DHT_SOCKET_WAIT);
    }

    #[test]
    fn configures_max_dht_providers_with_floor() {
        assert_eq!(
            LightDhtClient::default()
                .with_max_providers(4)
                .max_providers,
            4
        );
        assert_eq!(
            LightDhtClient::default()
                .with_max_providers(0)
                .max_providers,
            1
        );
    }

    #[test]
    fn configures_dht_query_timeout_with_floor() {
        assert_eq!(
            LightDhtClient::default()
                .with_query_timeout(Duration::from_secs(7))
                .query_timeout,
            Duration::from_secs(7)
        );
        assert_eq!(
            LightDhtClient::default()
                .with_query_timeout(Duration::ZERO)
                .query_timeout,
            Duration::from_secs(1)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn light_dht_swarm_is_client_mode_and_has_no_listeners() {
        let swarm = build_dht_swarm(Duration::from_secs(5)).await.unwrap();

        assert!(matches!(swarm.behaviour().kad.mode(), kad::Mode::Client));
        assert_eq!(swarm.listeners().count(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn light_dht_finds_provider_from_local_server_peer() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (peer_id, addr, swarm_task) = spawn_local_dht_provider(cid).await;
        let bootstrap = format!("{addr}/p2p/{peer_id}");

        let providers = LightDhtClient::new(vec![bootstrap])
            .with_query_timeout(Duration::from_secs(5))
            .with_max_providers(1)
            .providers(&cid)
            .await
            .unwrap();

        let expected_peer_id = peer_id.to_string();
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id.as_deref(), Some(expected_peer_id.as_str()));
        assert!(providers[0].addrs.iter().any(|provider_addr| {
            provider_addr == &addr.to_string() || provider_addr.starts_with("/ip4/127.0.0.1/tcp/")
        }));
        swarm_task.abort();
    }

    /// A share's server is a DHT client behind a relay: no routing table lists it, so the only
    /// place its address can come from is the answer of the server that holds its record.
    #[tokio::test(flavor = "multi_thread")]
    async fn light_dht_finds_a_provider_that_is_only_a_dht_client() {
        let cid = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u"
            .parse::<Cid>()
            .unwrap();
        let (server_id, server_addr, server_task) = spawn_local_dht_server().await;
        let (provider_id, provider_addr, provider_task) =
            spawn_dht_client_provider(cid, server_id, server_addr.clone()).await;
        let bootstrap = format!("{server_addr}/p2p/{server_id}");

        let providers = LightDhtClient::new(vec![bootstrap])
            .with_query_timeout(Duration::from_secs(8))
            .with_max_providers(1)
            .providers(&cid)
            .await
            .unwrap();

        assert_eq!(providers.len(), 1, "providers: {providers:?}");
        assert_eq!(
            providers[0].id.as_deref(),
            Some(provider_id.to_string().as_str())
        );
        assert!(
            providers[0]
                .addrs
                .iter()
                .any(|addr| addr.starts_with(&provider_addr.to_string())),
            "addresses: {:?}",
            providers[0].addrs
        );
        server_task.abort();
        provider_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dht_ipns_resolver_reads_verified_record_from_local_server_peer() {
        let value = "/ipfs/bafkqaddwgevxmmraojswg33smq";
        let (name, record) = signed_ipns_record(value);
        let (peer_id, addr, swarm_task) = spawn_local_dht_record(&name, record).await;
        let bootstrap = format!("{addr}/p2p/{peer_id}");
        let resolver = DhtIpnsResolver::new(
            LightDhtClient::new(vec![bootstrap]).with_query_timeout(Duration::from_secs(5)),
        );

        let resolved = resolver.resolve_ipns(&name).await.unwrap();

        assert_eq!(resolved.value, value);
        assert_eq!(resolved.sequence, 7);
        swarm_task.abort();
    }

    /// go-libp2p peers answer with up to 4 MiB: a record found among twenty closer peers with many
    /// addresses each is a message of about 29 KB, and the walk reads it.
    #[tokio::test(flavor = "multi_thread")]
    async fn dht_ipns_resolver_reads_a_record_from_a_peer_whose_answer_is_over_16_kib() {
        let value = "/ipfs/bafkqaddwgevxmmraojswg33smq";
        let (name, record) = signed_ipns_record(value);
        let (peer_id, addr, swarm_task) = spawn_local_dht_record_among_a_crowd(&name, record).await;
        let resolver = DhtIpnsResolver::new(
            LightDhtClient::new(vec![format!("{addr}/p2p/{peer_id}")])
                .with_query_timeout(Duration::from_secs(8)),
        );

        let resolved = resolver.resolve_ipns(&name).await.unwrap();

        assert_eq!(resolved.value, value);
        swarm_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dht_ipns_resolver_says_not_found_when_the_peers_it_asked_hold_no_record() {
        let (held, record) = signed_ipns_record("/ipfs/bafkqaddwgevxmmraojswg33smq");
        let (asked, _) = signed_ipns_record("/ipfs/bafkqaddwgevxmmraojswg33smq");
        let (peer_id, addr, swarm_task) = spawn_local_dht_record(&held, record).await;
        let resolver = DhtIpnsResolver::new(
            LightDhtClient::new(vec![format!("{addr}/p2p/{peer_id}")])
                .with_query_timeout(Duration::from_secs(5)),
        );

        let err = resolver.resolve_ipns(&asked).await.unwrap_err();

        assert!(matches!(err, NamesysError::NotFound(_)), "{err:?}");
        swarm_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dht_ipns_resolver_did_not_look_when_no_peer_answers() {
        let (name, _) = signed_ipns_record("/ipfs/bafkqaddwgevxmmraojswg33smq");
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let resolver = DhtIpnsResolver::new(
            LightDhtClient::new(vec![format!("/ip4/127.0.0.1/tcp/{port}/p2p/{}", PeerId::random())])
                .with_query_timeout(Duration::from_secs(5)),
        );

        let err = resolver.resolve_ipns(&name).await.unwrap_err();

        assert!(matches!(err, NamesysError::LookupIncomplete(_)), "{err:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dht_ipns_resolver_did_not_look_when_the_lookup_times_out() {
        let (name, _) = signed_ipns_record("/ipfs/bafkqaddwgevxmmraojswg33smq");
        // A peer that accepts the connection and never speaks.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let silent = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let resolver = DhtIpnsResolver::new(
            LightDhtClient::new(vec![format!("/ip4/127.0.0.1/tcp/{port}/p2p/{}", PeerId::random())])
                .with_query_timeout(Duration::from_secs(1)),
        );

        let err = resolver.resolve_ipns(&name).await.unwrap_err();

        assert!(matches!(err, NamesysError::LookupIncomplete(_)), "{err:?}");
        silent.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dht_ipns_resolver_did_not_look_with_no_bootstrap_peers() {
        let (name, _) = signed_ipns_record("/ipfs/bafkqaddwgevxmmraojswg33smq");
        let resolver = DhtIpnsResolver::new(
            LightDhtClient::new(Vec::new()).with_query_timeout(Duration::from_secs(1)),
        );

        let err = resolver.resolve_ipns(&name).await.unwrap_err();

        assert!(matches!(err, NamesysError::LookupIncomplete(_)), "{err:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "network smoke test against the public Amino DHT; set ORIVON_IPFS_LIVE_DHT_CID"]
    async fn live_light_dht_finds_public_providers() {
        let Ok(cid) = std::env::var("ORIVON_IPFS_LIVE_DHT_CID") else {
            eprintln!(
                "skipping public DHT smoke; set ORIVON_IPFS_LIVE_DHT_CID to a CID with known Amino DHT providers"
            );
            return;
        };
        let cid = cid.parse::<Cid>().unwrap();
        let providers = LightDhtClient::default()
            .with_query_timeout(Duration::from_secs(30))
            .providers(&cid)
            .await
            .unwrap();
        eprintln!("DHT found {} providers for {cid}", providers.len());
        for provider in &providers {
            eprintln!(
                "provider {} addrs={:?}",
                provider.id.as_deref().unwrap_or("<unknown>"),
                provider.addrs
            );
        }
        assert!(!providers.is_empty());
    }

    fn signed_ipns_record(value: &str) -> (String, Vec<u8>) {
        let keypair = Keypair::generate_ed25519();
        let name = ipns_name_of(&keypair);
        (name, signed_by(&keypair, value, 7))
    }

    fn ipns_name_of(keypair: &Keypair) -> String {
        Cid::new_v1(
            LIBP2P_KEY_CODEC,
            Multihash::<64>::from_bytes(&keypair.public().to_peer_id().to_bytes()).unwrap(),
        )
        .to_string()
    }

    fn signed_by(keypair: &Keypair, value: &str, sequence: i128) -> Vec<u8> {
        let data = ipns_data_at(value, sequence);
        let mut signed = IPNS_SIGNATURE_PREFIX.to_vec();
        signed.extend_from_slice(&data);
        let signature = keypair.sign(&signed).unwrap();
        TestIpnsEntry {
            signature_v2: Some(signature),
            data: Some(data),
            ..TestIpnsEntry::default()
        }
        .encode_to_vec()
    }

    #[tokio::test]
    async fn a_lookup_whose_first_answer_is_sequence_1_and_a_later_one_sequence_2_answers_2() {
        let keypair = Keypair::generate_ed25519();
        let name = ipns_name_of(&keypair);
        let (one, two) = (signed_by(&keypair, "/ipfs/one", 1), signed_by(&keypair, "/ipfs/two", 2));
        let is_valid = |value: &[u8]| verify_ipns_record(&name, value).is_ok();
        let mut settling = Settling::new(is_valid, Duration::from_millis(1_500));
        assert!(settling.found(one), "sequence 1 arrives first and starts the grace");
        assert!(!settling.found(two), "sequence 2 arrives within it");
        let best = highest_valid(&name, settling.records).expect("a record verifies");
        assert_eq!((best.sequence, best.value.as_str()), (2, "/ipfs/two"), "the first valid answer does not win");
    }

    #[test]
    fn the_highest_sequence_wins_whatever_its_place_and_a_higher_one_that_does_not_verify_is_not_a_record() {
        let keypair = Keypair::generate_ed25519();
        let name = ipns_name_of(&keypair);
        let stranger = signed_by(&Keypair::generate_ed25519(), "/ipfs/other", 99);
        let records = vec![
            signed_by(&keypair, "/ipfs/b", 5),
            stranger,
            b"not a record".to_vec(),
            signed_by(&keypair, "/ipfs/a", 3),
            signed_by(&keypair, "/ipfs/c", 5),
        ];
        let best = highest_valid(&name, records).unwrap();
        assert_eq!((best.sequence, best.value.as_str()), (5, "/ipfs/b"), "of equal sequences the first to arrive stays");
        assert!(highest_valid(&name, vec![b"nothing".to_vec()]).is_none());
        assert!(highest_valid(&name, Vec::new()).is_none());
    }

    fn ipns_data(value: &str) -> Vec<u8> {
        ipns_data_at(value, 7)
    }

    fn ipns_data_at(value: &str, sequence: i128) -> Vec<u8> {
        let mut map = BTreeMap::new();
        map.insert("Sequence".to_string(), Ipld::Integer(sequence));
        map.insert("TTL".to_string(), Ipld::Integer(300_000_000_000));
        map.insert(
            "Validity".to_string(),
            Ipld::Bytes(TEST_IPNS_VALIDITY.as_bytes().to_vec()),
        );
        map.insert("ValidityType".to_string(), Ipld::Integer(0));
        map.insert("Value".to_string(), Ipld::Bytes(value.as_bytes().to_vec()));
        serde_ipld_dagcbor::to_vec(&Ipld::Map(map)).unwrap()
    }

    pub(super) async fn spawn_local_dht_provider(
        cid: Cid,
    ) -> (PeerId, Multiaddr, tokio::task::JoinHandle<()>) {
        let mut swarm = build_local_dht_server().await;
        let peer_id = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let key = kad::RecordKey::new(&cid.hash().to_bytes());
        let provider = kad::ProviderRecord::new(key, peer_id, vec![addr.clone()]);
        swarm
            .behaviour_mut()
            .store_mut()
            .add_provider(provider)
            .unwrap();

        let task = tokio::spawn(async move {
            loop {
                let _ = swarm.select_next_some().await;
            }
        });
        (peer_id, addr, task)
    }

    async fn spawn_local_dht_server() -> (PeerId, Multiaddr, tokio::task::JoinHandle<()>) {
        let mut swarm = build_local_dht_server().await;
        let peer_id = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let task = tokio::spawn(async move {
            loop {
                let _ = swarm.select_next_some().await;
            }
        });
        (peer_id, addr, task)
    }

    /// A DHT client that announces `cid` on the server and is listed in no routing table.
    async fn spawn_dht_client_provider(
        cid: Cid,
        server_id: PeerId,
        server_addr: Multiaddr,
    ) -> (PeerId, Multiaddr, tokio::task::JoinHandle<()>) {
        let mut swarm = SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                (tls::Config::new, noise::Config::new),
                yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|key| {
                let peer_id = key.public().to_peer_id();
                let store = MemoryStore::new(peer_id);
                let mut config = kad::Config::new(kad::PROTOCOL_NAME);
                config.set_query_timeout(Duration::from_secs(5));
                config.set_periodic_bootstrap_interval(None);
                let mut behaviour = kad::Behaviour::with_config(peer_id, store, config);
                behaviour.set_mode(Some(kad::Mode::Client));
                behaviour
            })
            .unwrap()
            .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(30)))
            .build();
        let peer_id = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        swarm.add_external_address(addr.clone());
        swarm.behaviour_mut().add_address(&server_id, server_addr);
        let key = kad::RecordKey::new(&cid.hash().to_bytes());
        swarm.behaviour_mut().start_providing(key).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let SwarmEvent::Behaviour(kad::Event::OutboundQueryProgressed {
                    result: QueryResult::StartProviding(result),
                    ..
                }) = swarm.select_next_some().await
                {
                    result.expect("the server stored the announcement");
                    break;
                }
            }
        })
        .await
        .expect("the announcement finished");
        let task = tokio::spawn(async move {
            loop {
                let _ = swarm.select_next_some().await;
            }
        });
        // The server reads the announcement after the provider has sent it.
        tokio::time::sleep(Duration::from_millis(300)).await;
        (peer_id, addr, task)
    }

    async fn spawn_local_dht_record(
        name: &str,
        value: Vec<u8>,
    ) -> (PeerId, Multiaddr, tokio::task::JoinHandle<()>) {
        let mut swarm = build_local_dht_server().await;
        let peer_id = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let key = kad::RecordKey::new(&ipns_dht_record_key(name).unwrap());
        swarm
            .behaviour_mut()
            .store_mut()
            .put(kad::Record::new(key, value))
            .unwrap();

        let task = tokio::spawn(async move {
            loop {
                let _ = swarm.select_next_some().await;
            }
        });
        (peer_id, addr, task)
    }

    /// The routing table of a server for `spawn_local_dht_record_among_a_crowd`: made-up peers with
    /// many addresses each, so that every answer it gives lists them and is over 16 KiB.
    #[derive(NetworkBehaviour)]
    #[behaviour(prelude = "libp2p::swarm::derive_prelude")]
    struct CrowdedServer {
        kad: kad::Behaviour<MemoryStore>,
        // It dials nobody: a failed dial would take the made-up peers' addresses out of its table.
        limits: connection_limits::Behaviour,
    }

    async fn spawn_local_dht_record_among_a_crowd(
        name: &str,
        value: Vec<u8>,
    ) -> (PeerId, Multiaddr, tokio::task::JoinHandle<()>) {
        let mut swarm = SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                (tls::Config::new, noise::Config::new),
                yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|key| {
                let peer_id = key.public().to_peer_id();
                let mut config = kad::Config::new(kad::PROTOCOL_NAME);
                config.set_query_timeout(Duration::from_secs(5));
                config.set_periodic_bootstrap_interval(None);
                config.set_max_packet_size(orivon_ipfs_core::DHT_MAX_MESSAGE_BYTES);
                let mut kad = kad::Behaviour::with_config(peer_id, MemoryStore::new(peer_id), config);
                kad.set_mode(Some(kad::Mode::Server));
                for crowd in 0..30usize {
                    let stranger = PeerId::random();
                    for port in 0..30usize {
                        let addr = format!("/ip4/127.0.0.1/tcp/{}", 20_000 + crowd * 30 + port);
                        kad.add_address(&stranger, addr.parse().unwrap());
                    }
                }
                CrowdedServer {
                    kad,
                    limits: connection_limits::Behaviour::new(
                        connection_limits::ConnectionLimits::default().with_max_pending_outgoing(Some(0)),
                    ),
                }
            })
            .unwrap()
            .build();
        let peer_id = *swarm.local_peer_id();
        swarm
            .listen_on("/ip4/127.0.0.1/tcp/0".parse().unwrap())
            .unwrap();
        let addr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
                break address;
            }
        };
        let key = kad::RecordKey::new(&ipns_dht_record_key(name).unwrap());
        swarm
            .behaviour_mut()
            .kad
            .store_mut()
            .put(kad::Record::new(key, value))
            .unwrap();
        let task = tokio::spawn(async move {
            loop {
                let _ = swarm.select_next_some().await;
            }
        });
        (peer_id, addr, task)
    }

    async fn build_local_dht_server() -> libp2p::Swarm<kad::Behaviour<MemoryStore>> {
        SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                (tls::Config::new, noise::Config::new),
                yamux::Config::default,
            )
            .unwrap()
            .with_behaviour(|key| {
                let peer_id = key.public().to_peer_id();
                let store = MemoryStore::new(peer_id);
                let mut config = kad::Config::new(kad::PROTOCOL_NAME);
                config.set_query_timeout(Duration::from_secs(5));
                config.set_periodic_bootstrap_interval(None);
                let mut behaviour = kad::Behaviour::with_config(peer_id, store, config);
                behaviour.set_mode(Some(kad::Mode::Server));
                behaviour
            })
            .unwrap()
            .build()
    }

    #[derive(Clone, PartialEq, Message)]
    struct TestIpnsEntry {
        #[prost(bytes = "vec", optional, tag = "1")]
        value: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "2")]
        signature_v1: Option<Vec<u8>>,
        #[prost(enumeration = "TestValidityType", optional, tag = "3")]
        validity_type: Option<i32>,
        #[prost(bytes = "vec", optional, tag = "4")]
        validity: Option<Vec<u8>>,
        #[prost(uint64, optional, tag = "5")]
        sequence: Option<u64>,
        #[prost(uint64, optional, tag = "6")]
        ttl: Option<u64>,
        #[prost(bytes = "vec", optional, tag = "7")]
        pub_key: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "8")]
        signature_v2: Option<Vec<u8>>,
        #[prost(bytes = "vec", optional, tag = "9")]
        data: Option<Vec<u8>>,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
    #[repr(i32)]
    enum TestValidityType {
        Eol = 0,
    }

    /// Alone in installing extra roots in this crate's tests: it changes what every client built after it trusts.
    #[cfg(not(target_os = "wasi"))]
    #[tokio::test]
    async fn the_lookup_client_trusts_a_root_from_the_extra_roots_file() {
        let server = orivon_ipfs_namesys::test_tls::TestServer::start().await;
        let url = server.url("/");
        let wait = Duration::from_secs(10);
        let err = lookup_http_client(wait, wait)
            .get(&url)
            .send()
            .await
            .unwrap_err();
        assert!(
            orivon_ipfs_namesys::extra_roots::is_certificate_refusal(&err),
            "{err:?}"
        );

        let file = std::env::temp_dir().join(format!("routing-roots-{}.pem", std::process::id()));
        std::fs::write(&file, &server.ca_pem).unwrap();
        orivon_ipfs_namesys::extra_roots::install_from(&file);
        let response = lookup_http_client(wait, wait)
            .get(&url)
            .send()
            .await
            .unwrap();
        assert_eq!(response.text().await.unwrap(), "ok");
        std::fs::remove_file(&file).unwrap();
    }
}
