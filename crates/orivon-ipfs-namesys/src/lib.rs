use async_trait::async_trait;
use cid::Cid;
use futures::stream::{FuturesUnordered, Stream, StreamExt};
use ipld_core::ipld::Ipld;
use libp2p_identity::{PeerId, PublicKey};
use multihash::Multihash;
use prost::Message;
use serde::Deserialize;
use std::collections::HashMap;
use std::net::IpAddr;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use thiserror::Error;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

pub mod extra_roots;
pub mod host_lookup;
pub mod pieces;
#[cfg(any(test, feature = "test-tls"))]
pub mod test_tls;
pub mod wasi_http;
mod publish;

pub use publish::{create_ipns_record, ipns_name_of, NewIpnsRecord};

const DEFAULT_DELEGATED_ROUTER: &str = "https://delegated-ipfs.dev/routing/v1";
const IPNS_RECORD_CONTENT_TYPE: &str = "application/vnd.ipfs.ipns-record";
const IPNS_SIGNATURE_PREFIX: &[u8] = b"ipns-signature:";
const IPNS_RECORD_MAX_SIZE: usize = 10 * 1024;
const LIBP2P_KEY_CODEC: u64 = 0x72;
const IDENTITY_HASH: u64 = 0x00;
const DEFAULT_NAME_CACHE_TTL: Duration = Duration::from_secs(60);
const DEFAULT_NAMESYS_HTTP_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a lookup stays open for a newer record once one has verified, and never past
/// `DEFAULT_NAMESYS_HTTP_TIMEOUT` from its start. A router behind a cache can answer first with an
/// old record that is still validly signed, so the highest sequence received in this time wins.
pub const IPNS_SETTLE_GRACE: Duration = Duration::from_millis(1_500);
const DNS_TYPE_CNAME: u16 = 5;
const DNS_TYPE_TXT: u16 = 16;
const DNS_TYPE_A: u16 = 1;
const DNS_TYPE_AAAA: u16 = 28;
const MAX_DOH_CNAME_DEPTH: usize = 8;
#[cfg(target_os = "wasi")]
const MAX_DOH_RESPONSE_BYTES: usize = 64 * 1024;

#[cfg(not(target_os = "wasi"))]
type HttpClient = reqwest::Client;
#[cfg(target_os = "wasi")]
type HttpClient = ();

#[derive(Debug, Error)]
pub enum NamesysError {
    #[error("dnslink record not found for {0}")]
    NotFound(String),
    /// The lookup did not complete: it timed out, reached no peer or had none to ask. It says
    /// nothing about whether a record exists, which `NotFound` does (a lookup that finished
    /// against peers and found none).
    #[error("IPNS lookup did not complete: {0}")]
    LookupIncomplete(String),
    #[error("invalid dnslink record: {0}")]
    InvalidDnslink(String),
    #[error("invalid IPNS name: {0}")]
    InvalidIpnsName(String),
    #[error("invalid IPNS record: {0}")]
    InvalidIpnsRecord(String),
    #[error("expired IPNS record")]
    ExpiredIpnsRecord,
    #[error("IPNS signature verification failed")]
    InvalidIpnsSignature,
    #[cfg(not(target_os = "wasi"))]
    #[error("http resolver: {0}")]
    Http(#[from] reqwest::Error),
    // reqwest has no WASI backend (its wasm client is browser fetch()-only,
    // architecture-gated on target_arch alone -- see the Cargo.toml comment).
    // wasi_http (src/wasi_http/) replaces it for DNSLink/DoH and delegated
    // IPNS resolution.
    #[cfg(target_os = "wasi")]
    #[error("http resolver: {0}")]
    Http(#[from] wasi_http::WasiHttpError),
}

pub type Result<T> = std::result::Result<T, NamesysError>;

/// Where the record a lookup of an IPNS name answers came from: the network, a record this node
/// keeps and puts again (`Kept`), or the highest record this node has seen of the name (`Seen`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordSource {
    Network,
    Kept,
    Seen,
}

impl RecordSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Network => "network",
            Self::Kept => "kept",
            Self::Seen => "seen",
        }
    }
}

#[async_trait]
pub trait DnsTxtResolver: Send + Sync {
    async fn txt_lookup(&self, name: &str) -> Result<Vec<String>>;

    async fn txt_lookup_with_ttl(&self, name: &str) -> Result<Vec<DnsTxtRecord>> {
        Ok(self
            .txt_lookup(name)
            .await?
            .into_iter()
            .map(DnsTxtRecord::new)
            .collect())
    }
}

#[async_trait]
pub trait IpnsResolver: Send + Sync {
    async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord>;

    /// The record and where it came from. A resolver that reads the network alone says `Network`.
    async fn resolve_ipns_sourced(&self, name: &str) -> Result<(IpnsRecord, RecordSource)> {
        self.resolve_ipns(name)
            .await
            .map(|record| (record, RecordSource::Network))
    }
}

#[async_trait]
impl<T> IpnsResolver for Arc<T>
where
    T: IpnsResolver + ?Sized,
{
    async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
        self.as_ref().resolve_ipns(name).await
    }

    async fn resolve_ipns_sourced(&self, name: &str) -> Result<(IpnsRecord, RecordSource)> {
        self.as_ref().resolve_ipns_sourced(name).await
    }
}

#[async_trait]
pub trait NameResolver: Send + Sync {
    async fn resolve_name(&self, name: &str) -> Result<String>;

    /// The signed IPNS record of `name`, exactly as it was published, after
    /// its signature, name binding and validity were checked. Never served
    /// from a cache: a caller asking for the record wants the live one. The
    /// default answers `NotFound`, for resolvers that hold no records
    /// (offline, DNSLink-only).
    async fn resolve_ipns_record(&self, name: &str) -> Result<Vec<u8>> {
        Err(NamesysError::NotFound(name.to_string()))
    }

    /// `resolve_ipns_record` and where the record came from. A resolver that does not say reads the
    /// network.
    async fn resolve_ipns_record_sourced(&self, name: &str) -> Result<(Vec<u8>, RecordSource)> {
        self.resolve_ipns_record(name)
            .await
            .map(|bytes| (bytes, RecordSource::Network))
    }

    async fn resolve_name_with_ttl(&self, name: &str) -> Result<ResolvedName> {
        self.resolve_name(name).await.map(ResolvedName::new)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DnsTxtRecord {
    pub value: String,
    pub ttl: Option<Duration>,
}

impl DnsTxtRecord {
    pub fn new(value: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            ttl: None,
        }
    }

    pub fn with_ttl(value: impl Into<String>, ttl: Duration) -> Self {
        Self {
            value: value.into(),
            ttl: Some(ttl),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedName {
    pub value: String,
    pub ttl: Option<Duration>,
}

impl ResolvedName {
    pub fn new(value: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            ttl: None,
        }
    }

    pub fn with_ttl(value: impl Into<String>, ttl: Duration) -> Self {
        Self {
            value: value.into(),
            ttl: Some(ttl),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CachedNameResolver<R> {
    inner: R,
    ttl: Duration,
    cache: Arc<Mutex<HashMap<String, CachedName>>>,
}

impl<R> CachedNameResolver<R> {
    pub fn new(inner: R) -> Self {
        Self::with_ttl(inner, DEFAULT_NAME_CACHE_TTL)
    }

    pub fn with_ttl(inner: R, ttl: Duration) -> Self {
        Self {
            inner,
            ttl,
            cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }
}

#[async_trait]
impl<R> NameResolver for CachedNameResolver<R>
where
    R: NameResolver,
{
    async fn resolve_name(&self, name: &str) -> Result<String> {
        self.resolve_name_with_ttl(name)
            .await
            .map(|resolved| resolved.value)
    }

    async fn resolve_name_with_ttl(&self, name: &str) -> Result<ResolvedName> {
        if let Some(value) = self.cached(name) {
            tracing::info!(
                phase = "name_cache",
                name,
                cache_hit = true,
                resolved_target = %value
            );
            return Ok(ResolvedName::new(value));
        }

        tracing::info!(phase = "name_cache", name, cache_hit = false);
        let resolved = self.inner.resolve_name_with_ttl(name).await?;
        self.store(name, &resolved.value, resolved.ttl);
        Ok(resolved)
    }

    async fn resolve_ipns_record(&self, name: &str) -> Result<Vec<u8>> {
        self.inner.resolve_ipns_record(name).await
    }

    async fn resolve_ipns_record_sourced(&self, name: &str) -> Result<(Vec<u8>, RecordSource)> {
        self.inner.resolve_ipns_record_sourced(name).await
    }
}

impl<R> CachedNameResolver<R> {
    fn cached(&self, name: &str) -> Option<String> {
        let mut cache = self.cache.lock().ok()?;
        let entry = cache.get(name)?;
        if entry.expires_at > Instant::now() {
            return Some(entry.value.clone());
        }
        cache.remove(name);
        None
    }

    fn store(&self, name: &str, value: &str, ttl: Option<Duration>) {
        let ttl = ttl.map_or(self.ttl, |ttl| ttl.min(self.ttl));
        if ttl.is_zero() {
            return;
        }
        let expires_at = Instant::now().checked_add(ttl).unwrap_or_else(Instant::now);
        if let Ok(mut cache) = self.cache.lock() {
            cache.insert(
                name.to_string(),
                CachedName {
                    value: value.to_string(),
                    expires_at,
                },
            );
        }
    }
}

#[derive(Debug, Clone)]
struct CachedName {
    value: String,
    expires_at: Instant,
}

#[derive(Debug, Clone)]
pub struct CloudflareDohResolver {
    client: HttpClient,
    endpoint: String,
}

impl Default for CloudflareDohResolver {
    fn default() -> Self {
        Self {
            client: timeout_http_client(DEFAULT_NAMESYS_HTTP_TIMEOUT),
            endpoint: "https://cloudflare-dns.com/dns-query".to_string(),
        }
    }
}

impl CloudflareDohResolver {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            ..Self::default()
        }
    }

    #[cfg(not(target_os = "wasi"))]
    async fn txt_lookup_response(&self, name: &str) -> Result<DohResponse> {
        self.client
            .get(&self.endpoint)
            .query(&[("name", name), ("type", "TXT")])
            .header("accept", "application/dns-json")
            .send()
            .await?
            .error_for_status()?
            .json::<DohResponse>()
            .await
            .map_err(NamesysError::from)
    }

    #[cfg(target_os = "wasi")]
    async fn txt_lookup_response(&self, name: &str) -> Result<DohResponse> {
        let url = format!(
            "{}?name={}&type=TXT",
            self.endpoint,
            urlencode_query_value(name)
        );
        let response = wasi_http::get(
            &url,
            &[("accept", "application/dns-json")],
            DEFAULT_NAMESYS_HTTP_TIMEOUT,
            MAX_DOH_RESPONSE_BYTES,
        )
        .await
        .map_err(NamesysError::from)?;
        if response.status >= 400 {
            return Err(NamesysError::NotFound(name.to_string()));
        }
        serde_json::from_slice(&response.body)
            .map_err(|err| NamesysError::InvalidDnslink(err.to_string()))
    }

    pub async fn ip_lookup(&self, name: &str) -> Result<Vec<IpAddr>> {
        let mut addrs = self.ip_lookup_type(name, DNS_TYPE_A).await?;
        addrs.extend(self.ip_lookup_type(name, DNS_TYPE_AAAA).await?);
        addrs.sort();
        addrs.dedup();
        Ok(addrs)
    }

    #[cfg(not(target_os = "wasi"))]
    async fn ip_lookup_type(&self, name: &str, record_type: u16) -> Result<Vec<IpAddr>> {
        let mut current = name.trim_end_matches('.').to_string();
        let record_type_query = record_type.to_string();

        for _ in 0..=MAX_DOH_CNAME_DEPTH {
            let response = self
                .client
                .get(&self.endpoint)
                .query(&[
                    ("name", current.as_str()),
                    ("type", record_type_query.as_str()),
                ])
                .header("accept", "application/dns-json")
                .send()
                .await?
                .error_for_status()?
                .json::<DohResponse>()
                .await?;
            let answers = response.answer.unwrap_or_default();
            let addrs = answers
                .iter()
                .filter(|answer| answer.record_type == Some(record_type))
                .filter_map(|answer| answer.data.parse::<IpAddr>().ok())
                .collect::<Vec<_>>();
            if !addrs.is_empty() {
                return Ok(addrs);
            }

            let Some(cname) = answers.iter().find(|answer| answer.is_cname()) else {
                return Ok(Vec::new());
            };
            current = cname.data.trim_end_matches('.').to_string();
        }

        Ok(Vec::new())
    }

    #[cfg(target_os = "wasi")]
    async fn ip_lookup_type(&self, name: &str, record_type: u16) -> Result<Vec<IpAddr>> {
        let mut current = name.trim_end_matches('.').to_string();

        for _ in 0..=MAX_DOH_CNAME_DEPTH {
            let url = format!(
                "{}?name={}&type={}",
                self.endpoint,
                urlencode_query_value(&current),
                record_type
            );
            let response = wasi_http::get(
                &url,
                &[("accept", "application/dns-json")],
                DEFAULT_NAMESYS_HTTP_TIMEOUT,
                MAX_DOH_RESPONSE_BYTES,
            )
            .await
            .map_err(NamesysError::from)?;
            if response.status >= 400 {
                return Ok(Vec::new());
            }
            let response: DohResponse = serde_json::from_slice(&response.body)
                .map_err(|err| NamesysError::InvalidDnslink(err.to_string()))?;
            let answers = response.answer.unwrap_or_default();
            let addrs = answers
                .iter()
                .filter(|answer| answer.record_type == Some(record_type))
                .filter_map(|answer| answer.data.parse::<IpAddr>().ok())
                .collect::<Vec<_>>();
            if !addrs.is_empty() {
                return Ok(addrs);
            }

            let Some(cname) = answers.iter().find(|answer| answer.is_cname()) else {
                return Ok(Vec::new());
            };
            current = cname.data.trim_end_matches('.').to_string();
        }

        Ok(Vec::new())
    }
}

#[async_trait]
impl DnsTxtResolver for CloudflareDohResolver {
    async fn txt_lookup(&self, name: &str) -> Result<Vec<String>> {
        Ok(self
            .txt_lookup_with_ttl(name)
            .await?
            .into_iter()
            .map(|record| record.value)
            .collect())
    }

    async fn txt_lookup_with_ttl(&self, name: &str) -> Result<Vec<DnsTxtRecord>> {
        let mut current = name.trim_end_matches('.').to_string();
        let mut cname_ttl = None;

        for _ in 0..=MAX_DOH_CNAME_DEPTH {
            let response = self.txt_lookup_response(&current).await?;
            let answers = response.answer.unwrap_or_default();
            let txt_records = answers
                .iter()
                .filter(|answer| answer.is_txt())
                .map(|answer| DnsTxtRecord {
                    value: unquote_txt(&answer.data),
                    ttl: min_ttl(cname_ttl, answer.ttl.map(Duration::from_secs)),
                })
                .collect::<Vec<_>>();
            if !txt_records.is_empty() {
                return Ok(txt_records);
            }

            let Some(cname) = answers.iter().find(|answer| answer.is_cname()) else {
                return Ok(Vec::new());
            };
            cname_ttl = min_ttl(cname_ttl, cname.ttl.map(Duration::from_secs));
            current = cname.data.trim_end_matches('.').to_string();
        }

        Err(NamesysError::NotFound(name.to_string()))
    }
}

#[derive(Debug, Clone)]
pub struct DelegatedIpnsResolver {
    endpoints: Vec<String>,
    client: HttpClient,
}

impl Default for DelegatedIpnsResolver {
    fn default() -> Self {
        Self::new(DEFAULT_DELEGATED_ROUTER)
    }
}

impl DelegatedIpnsResolver {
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
            client: timeout_http_client(DEFAULT_NAMESYS_HTTP_TIMEOUT),
        }
    }

    #[cfg(not(target_os = "wasi"))]
    async fn resolve_ipns_from_endpoint(&self, endpoint: &str, name: &str) -> Result<IpnsRecord> {
        let lookup = normalize_ipns_name_for_routing(name)?;
        let url = format!("{endpoint}/ipns/{lookup}");
        let response = self
            .client
            .get(url)
            .header("accept", IPNS_RECORD_CONTENT_TYPE)
            .send()
            .await?;

        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Err(NamesysError::NotFound(name.to_string()));
        }
        let response = response.error_for_status()?;
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        if content_type != IPNS_RECORD_CONTENT_TYPE {
            return Err(NamesysError::NotFound(name.to_string()));
        }

        let bytes = limited_response_bytes(response, IPNS_RECORD_MAX_SIZE).await?;
        verify_ipns_record(name, &bytes)
    }

    #[cfg(target_os = "wasi")]
    async fn resolve_ipns_from_endpoint(&self, endpoint: &str, name: &str) -> Result<IpnsRecord> {
        let lookup = normalize_ipns_name_for_routing(name)?;
        let url = format!("{endpoint}/ipns/{lookup}");
        let response = wasi_http::get(
            &url,
            &[("accept", IPNS_RECORD_CONTENT_TYPE)],
            DEFAULT_NAMESYS_HTTP_TIMEOUT,
            IPNS_RECORD_MAX_SIZE,
        )
        .await
        .map_err(NamesysError::from)?;

        if response.status >= 400 {
            return Err(NamesysError::NotFound(name.to_string()));
        }
        let content_type = response
            .header_str("content-type")
            .unwrap_or_default()
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        if content_type != IPNS_RECORD_CONTENT_TYPE {
            return Err(NamesysError::NotFound(name.to_string()));
        }

        verify_ipns_record(name, &response.body)
    }
}

#[async_trait]
impl IpnsResolver for DelegatedIpnsResolver {
    async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
        if self.endpoints.len() == 1 {
            return self
                .resolve_ipns_from_endpoint(&self.endpoints[0], name)
                .await;
        }

        let started = tokio::time::Instant::now();
        let queries = self
            .endpoints
            .iter()
            .enumerate()
            .map(|(index, endpoint)| async move {
                (index, self.resolve_ipns_from_endpoint(endpoint, name).await)
            })
            .collect::<FuturesUnordered<_>>();
        settle_highest(queries, started)
            .await
            .map_err(|failures| no_record_error(name, failures.into_iter().map(|(_, err)| err)))
    }
}

impl DelegatedIpnsResolver {
    /// One resolver per endpoint, for a caller that settles their answers together with other
    /// sources' (`HighestSequenceIpnsResolver`) instead of after the endpoints alone.
    pub fn endpoint_resolvers(&self) -> Vec<DelegatedIpnsResolver> {
        self.endpoints
            .iter()
            .map(|endpoint| DelegatedIpnsResolver {
                endpoints: vec![endpoint.clone()],
                client: self.client.clone(),
            })
            .collect()
    }
}

/// The error for a lookup nobody answered: not found if any source said so, otherwise the first
/// failure.
fn no_record_error(name: &str, failures: impl Iterator<Item = NamesysError>) -> NamesysError {
    let mut saw_not_found = false;
    let mut first_error = None;
    for err in failures {
        match err {
            NamesysError::NotFound(_) => saw_not_found = true,
            err => {
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
        }
    }
    if saw_not_found {
        NamesysError::NotFound(name.to_string())
    } else {
        first_error.unwrap_or_else(|| NamesysError::NotFound(name.to_string()))
    }
}

/// Every failure of a lookup that returned no record, with the position of the source that gave it,
/// in the order they arrived.
type Failures = Vec<(usize, NamesysError)>;

/// Waits for the first record out of `answers`, then for the rest until `IPNS_SETTLE_GRACE` has
/// passed (cut at `DEFAULT_NAMESYS_HTTP_TIMEOUT` after `started`) or every source has answered, and
/// returns the highest sequence received; of equal sequences the first to arrive stays. Each answer
/// and the end are an `info` line with the milliseconds since `started` and the source's position
/// in `answers`' numbering, never the name.
async fn settle_highest<S>(
    mut answers: S,
    started: tokio::time::Instant,
) -> std::result::Result<IpnsRecord, Failures>
where
    S: Stream<Item = (usize, Result<IpnsRecord>)> + Unpin,
{
    let mut best: Option<IpnsRecord> = None;
    let mut failures = Failures::new();
    let mut settle_by: Option<tokio::time::Instant> = None;
    loop {
        let next = match settle_by {
            None => answers.next().await,
            Some(by) => match tokio::time::timeout_at(by, answers.next()).await {
                Ok(next) => next,
                Err(_) => break,
            },
        };
        let Some((index, answer)) = next else { break };
        match answer {
            Ok(record) => {
                tracing::info!(
                    phase = "ipns_source_record",
                    source = index,
                    sequence = record.sequence,
                    ms = started.elapsed().as_millis() as u64,
                    "a source answered with a record"
                );
                settle_by.get_or_insert_with(|| {
                    (tokio::time::Instant::now() + IPNS_SETTLE_GRACE)
                        .min(started + DEFAULT_NAMESYS_HTTP_TIMEOUT)
                });
                if best
                    .as_ref()
                    .is_none_or(|best| record.sequence > best.sequence)
                {
                    best = Some(record);
                }
            }
            Err(err) => {
                tracing::info!(
                    phase = "ipns_source_none",
                    source = index,
                    not_found = matches!(err, NamesysError::NotFound(_)),
                    ms = started.elapsed().as_millis() as u64,
                    "a source answered with no record"
                );
                failures.push((index, err));
            }
        }
    }
    tracing::info!(
        phase = "ipns_settled",
        found = best.is_some(),
        sequence = best.as_ref().map_or(0, |record| record.sequence),
        without_record = failures.len(),
        ms = started.elapsed().as_millis() as u64,
        "the lookup of every source ended"
    );
    best.ok_or(failures)
}

#[cfg(not(target_os = "wasi"))]
async fn limited_response_bytes(
    mut response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes.len().saturating_add(chunk.len()) > max_bytes {
            return Err(NamesysError::InvalidIpnsRecord(format!(
                "record exceeds {max_bytes} byte limit"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[derive(Debug, Clone, Default)]
pub struct DefaultNameResolver<D = CloudflareDohResolver, I = DelegatedIpnsResolver> {
    dnslink: D,
    ipns: I,
}

impl<D, I> DefaultNameResolver<D, I> {
    pub fn new(dnslink: D, ipns: I) -> Self {
        Self { dnslink, ipns }
    }
}

#[async_trait]
impl<D, I> NameResolver for DefaultNameResolver<D, I>
where
    D: DnsTxtResolver,
    I: IpnsResolver,
{
    async fn resolve_name(&self, name: &str) -> Result<String> {
        self.resolve_name_with_ttl(name)
            .await
            .map(|resolved| resolved.value)
    }

    async fn resolve_name_with_ttl(&self, name: &str) -> Result<ResolvedName> {
        match resolve_dnslink_with_ttl(&self.dnslink, name).await {
            Ok(path) => Ok(path),
            Err(NamesysError::NotFound(_)) if is_ipns_name(name) => {
                self.ipns.resolve_ipns(name).await.map(resolved_ipns_record)
            }
            Err(err) => Err(err),
        }
    }

    async fn resolve_ipns_record(&self, name: &str) -> Result<Vec<u8>> {
        if !is_ipns_name(name) {
            return Err(NamesysError::InvalidIpnsName(name.to_string()));
        }
        self.ipns.resolve_ipns(name).await.map(|record| record.raw)
    }

    async fn resolve_ipns_record_sourced(&self, name: &str) -> Result<(Vec<u8>, RecordSource)> {
        if !is_ipns_name(name) {
            return Err(NamesysError::InvalidIpnsName(name.to_string()));
        }
        self.ipns
            .resolve_ipns_sourced(name)
            .await
            .map(|(record, source)| (record.raw, source))
    }
}

#[derive(Debug, Clone)]
pub struct FallbackIpnsResolver<P, F> {
    primary: P,
    fallback: F,
}

impl<P, F> FallbackIpnsResolver<P, F> {
    pub fn new(primary: P, fallback: F) -> Self {
        Self { primary, fallback }
    }
}

#[async_trait]
impl<P, F> IpnsResolver for FallbackIpnsResolver<P, F>
where
    P: IpnsResolver,
    F: IpnsResolver,
{
    async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
        let primary_err = match self.primary.resolve_ipns(name).await {
            Ok(record) => return Ok(record),
            Err(err) => err,
        };

        match self.fallback.resolve_ipns(name).await {
            Ok(record) => Ok(record),
            Err(_) => Err(primary_err),
        }
    }
}

/// Asks every source at once and returns the highest sequence received, from the first valid record
/// until `IPNS_SETTLE_GRACE` has passed or every source has answered. A source that is slow or fails
/// costs nothing while another has answered.
///
/// The `routers` decide the error when no source has a record, as `DelegatedIpnsResolver` does:
/// not found if any said so, otherwise the first failure. The `helpers` can only add a record: their
/// failures are not reported, so a helper's "not found" never hides a router's failure.
#[derive(Clone)]
pub struct HighestSequenceIpnsResolver {
    routers: Vec<Arc<dyn IpnsResolver>>,
    helpers: Vec<Arc<dyn IpnsResolver>>,
}

impl HighestSequenceIpnsResolver {
    pub fn new(routers: Vec<Arc<dyn IpnsResolver>>, helpers: Vec<Arc<dyn IpnsResolver>>) -> Self {
        Self { routers, helpers }
    }
}

#[async_trait]
impl IpnsResolver for HighestSequenceIpnsResolver {
    async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
        let started = tokio::time::Instant::now();
        let queries = self
            .routers
            .iter()
            .chain(&self.helpers)
            .enumerate()
            .map(|(index, source)| async move { (index, source.resolve_ipns(name).await) })
            .collect::<FuturesUnordered<_>>();
        let routers = self.routers.len();
        settle_highest(queries, started).await.map_err(|failures| {
            no_record_error(
                name,
                failures
                    .into_iter()
                    .filter(|(index, _)| *index < routers)
                    .map(|(_, err)| err),
            )
        })
    }
}

pub async fn resolve_dnslink(resolver: &dyn DnsTxtResolver, domain: &str) -> Result<String> {
    resolve_dnslink_with_ttl(resolver, domain)
        .await
        .map(|resolved| resolved.value)
}

pub async fn resolve_dnslink_with_ttl(
    resolver: &dyn DnsTxtResolver,
    domain: &str,
) -> Result<ResolvedName> {
    let lookup = if domain.starts_with("_dnslink.") {
        domain.to_string()
    } else {
        format!("_dnslink.{domain}")
    };
    let records = resolver.txt_lookup_with_ttl(&lookup).await?;
    for record in records {
        if let Some(value) = parse_dnslink_txt(&record.value)? {
            return Ok(ResolvedName {
                value,
                ttl: record.ttl,
            });
        }
    }
    Err(NamesysError::NotFound(domain.to_string()))
}

fn resolved_ipns_record(record: IpnsRecord) -> ResolvedName {
    ResolvedName {
        value: record.value,
        ttl: (record.ttl > 0).then(|| Duration::from_nanos(record.ttl)),
    }
}

pub fn parse_dnslink_txt(record: &str) -> Result<Option<String>> {
    let record = record.trim();
    let Some(value) = record.strip_prefix("dnslink=") else {
        return Ok(None);
    };
    if value.starts_with("/ipfs/") || value.starts_with("/ipns/") {
        Ok(Some(value.to_string()))
    } else {
        Err(NamesysError::InvalidDnslink(value.to_string()))
    }
}

pub fn is_ipns_name(name: &str) -> bool {
    parse_ipns_name(name).is_ok()
}

pub fn verify_ipns_record(name: &str, bytes: &[u8]) -> Result<IpnsRecord> {
    verify_ipns_record_at(name, bytes, OffsetDateTime::now_utc())
}

fn verify_ipns_record_at(name: &str, bytes: &[u8], now: OffsetDateTime) -> Result<IpnsRecord> {
    if bytes.len() > IPNS_RECORD_MAX_SIZE {
        return Err(NamesysError::InvalidIpnsRecord(format!(
            "record exceeds {IPNS_RECORD_MAX_SIZE} byte limit"
        )));
    }
    let name = parse_ipns_name(name)?;
    let entry = IpnsEntry::decode(bytes)
        .map_err(|err| NamesysError::InvalidIpnsRecord(format!("protobuf decode failed: {err}")))?;
    let signature = entry
        .signature_v2
        .as_deref()
        .filter(|signature| !signature.is_empty())
        .ok_or_else(|| NamesysError::InvalidIpnsRecord("missing signatureV2".into()))?;
    let data = entry
        .data
        .as_deref()
        .filter(|data| !data.is_empty())
        .ok_or_else(|| NamesysError::InvalidIpnsRecord("missing data".into()))?;

    let public_key = extract_public_key(&name, entry.pub_key.as_deref())?;
    if public_key.to_peer_id() != name.peer_id {
        return Err(NamesysError::InvalidIpnsRecord(
            "public key does not match IPNS name".into(),
        ));
    }

    let record_data = parse_ipns_data(data)?;
    let mut signed = Vec::with_capacity(IPNS_SIGNATURE_PREFIX.len() + data.len());
    signed.extend_from_slice(IPNS_SIGNATURE_PREFIX);
    signed.extend_from_slice(data);
    if !public_key.verify(&signed, signature) {
        return Err(NamesysError::InvalidIpnsSignature);
    }

    verify_legacy_fields_match(&entry, &record_data)?;
    if record_data.validity_type != 0 {
        return Err(NamesysError::InvalidIpnsRecord(
            "unsupported validity type".into(),
        ));
    }
    let validity = std::str::from_utf8(&record_data.validity)
        .map_err(|_| NamesysError::InvalidIpnsRecord("validity is not utf-8".into()))?;
    let expires = OffsetDateTime::parse(validity, &Rfc3339)
        .map_err(|err| NamesysError::InvalidIpnsRecord(format!("invalid validity: {err}")))?;
    if expires <= now {
        return Err(NamesysError::ExpiredIpnsRecord);
    }

    let value = String::from_utf8(record_data.value.clone())
        .map_err(|_| NamesysError::InvalidIpnsRecord("value is not utf-8".into()))?;
    if !value.starts_with("/ipfs/") && !value.starts_with("/ipns/") {
        return Err(NamesysError::InvalidIpnsRecord(format!(
            "unsupported value path: {value}"
        )));
    }

    Ok(IpnsRecord {
        value,
        sequence: record_data.sequence,
        validity: Some(validity.to_string()),
        ttl: record_data.ttl,
        raw: bytes.to_vec(),
    })
}

fn normalize_ipns_name_for_routing(name: &str) -> Result<String> {
    let cid = ipns_name_as_cid(name)?;
    Ok(cid.to_string())
}

pub fn ipns_dht_record_key(name: &str) -> Result<Vec<u8>> {
    let mut key = b"/ipns/".to_vec();
    key.extend_from_slice(&ipns_name_as_cid(name)?.hash().to_bytes());
    Ok(key)
}

/// `name` as a gateway and a delegated router take it in a path: the libp2p-key CID in base36
/// (`k51...` for Ed25519). One name has several spellings (that CID in another base, or the peer
/// id), so a table of names is keyed by this one.
pub fn canonical_ipns_name(name: &str) -> Result<String> {
    ipns_name_as_cid(name)?
        .to_string_of_base(cid::multibase::Base::Base36Lower)
        .map_err(|err| NamesysError::InvalidIpnsName(err.to_string()))
}

fn ipns_name_as_cid(name: &str) -> Result<Cid> {
    if let Ok(cid) = name.parse::<Cid>() {
        if cid.codec() == LIBP2P_KEY_CODEC {
            return Ok(cid);
        }
    }
    let peer_id =
        PeerId::from_str(name).map_err(|err| NamesysError::InvalidIpnsName(err.to_string()))?;
    let hash = Multihash::<64>::from_bytes(&peer_id.to_bytes())
        .map_err(|err| NamesysError::InvalidIpnsName(err.to_string()))?;
    Ok(Cid::new_v1(LIBP2P_KEY_CODEC, hash))
}

fn parse_ipns_name(name: &str) -> Result<IpnsName> {
    if let Ok(cid) = name.parse::<Cid>() {
        if cid.codec() != LIBP2P_KEY_CODEC {
            return Err(NamesysError::InvalidIpnsName(format!(
                "expected libp2p-key codec, got {}",
                cid.codec()
            )));
        }
        let hash = cid.hash();
        let peer_id = PeerId::from_bytes(&hash.to_bytes())
            .map_err(|err| NamesysError::InvalidIpnsName(err.to_string()))?;
        let inline_public_key = (hash.code() == IDENTITY_HASH).then(|| hash.digest().to_vec());
        return Ok(IpnsName {
            peer_id,
            inline_public_key,
        });
    }

    let peer_id =
        PeerId::from_str(name).map_err(|err| NamesysError::InvalidIpnsName(err.to_string()))?;
    let hash = Multihash::<64>::from_bytes(&peer_id.to_bytes())
        .map_err(|err| NamesysError::InvalidIpnsName(err.to_string()))?;
    Ok(IpnsName {
        peer_id,
        inline_public_key: (hash.code() == IDENTITY_HASH).then(|| hash.digest().to_vec()),
    })
}

fn extract_public_key(name: &IpnsName, record_key: Option<&[u8]>) -> Result<PublicKey> {
    if let Some(record_key) = record_key {
        return PublicKey::try_decode_protobuf(record_key).map_err(|err| {
            NamesysError::InvalidIpnsRecord(format!("public key decode failed: {err}"))
        });
    }
    let inline = name.inline_public_key.as_deref().ok_or_else(|| {
        NamesysError::InvalidIpnsRecord("record omitted public key for hashed IPNS name".into())
    })?;
    PublicKey::try_decode_protobuf(inline).map_err(|err| {
        NamesysError::InvalidIpnsRecord(format!("inline public key decode failed: {err}"))
    })
}

fn parse_ipns_data(data: &[u8]) -> Result<IpnsRecordData> {
    let value: Ipld = serde_ipld_dagcbor::from_slice(data)
        .map_err(|err| NamesysError::InvalidIpnsRecord(format!("data decode failed: {err}")))?;
    let Ipld::Map(map) = value else {
        return Err(NamesysError::InvalidIpnsRecord(
            "data must be a DAG-CBOR map".into(),
        ));
    };
    Ok(IpnsRecordData {
        value: required_bytes(&map, "Value")?,
        validity: required_bytes(&map, "Validity")?,
        validity_type: required_u64(&map, "ValidityType")?,
        sequence: required_u64(&map, "Sequence")?,
        ttl: required_u64(&map, "TTL")?,
    })
}

fn verify_legacy_fields_match(entry: &IpnsEntry, data: &IpnsRecordData) -> Result<()> {
    if let Some(value) = &entry.value {
        if value != &data.value {
            return Err(NamesysError::InvalidIpnsRecord(
                "legacy value does not match signed data".into(),
            ));
        }
    }
    if let Some(validity) = &entry.validity {
        if validity != &data.validity {
            return Err(NamesysError::InvalidIpnsRecord(
                "legacy validity does not match signed data".into(),
            ));
        }
    }
    if let Some(validity_type) = entry.validity_type {
        if validity_type as u64 != data.validity_type {
            return Err(NamesysError::InvalidIpnsRecord(
                "legacy validityType does not match signed data".into(),
            ));
        }
    }
    if let Some(sequence) = entry.sequence {
        if sequence != data.sequence {
            return Err(NamesysError::InvalidIpnsRecord(
                "legacy sequence does not match signed data".into(),
            ));
        }
    }
    if let Some(ttl) = entry.ttl {
        if ttl != data.ttl {
            return Err(NamesysError::InvalidIpnsRecord(
                "legacy ttl does not match signed data".into(),
            ));
        }
    }
    Ok(())
}

fn required_bytes(map: &std::collections::BTreeMap<String, Ipld>, key: &str) -> Result<Vec<u8>> {
    match map.get(key) {
        Some(Ipld::Bytes(bytes)) => Ok(bytes.clone()),
        Some(_) => Err(NamesysError::InvalidIpnsRecord(format!(
            "{key} must be bytes"
        ))),
        None => Err(NamesysError::InvalidIpnsRecord(format!("missing {key}"))),
    }
}

fn required_u64(map: &std::collections::BTreeMap<String, Ipld>, key: &str) -> Result<u64> {
    match map.get(key) {
        Some(Ipld::Integer(value)) if *value >= 0 && *value <= u64::MAX as i128 => {
            Ok(*value as u64)
        }
        Some(_) => Err(NamesysError::InvalidIpnsRecord(format!(
            "{key} must be a non-negative integer"
        ))),
        None => Err(NamesysError::InvalidIpnsRecord(format!("missing {key}"))),
    }
}

fn unquote_txt(input: &str) -> String {
    let trimmed = input.trim();
    if !trimmed.starts_with('"') {
        return trimmed.to_string();
    }

    let mut output = String::new();
    let mut chars = trimmed.chars().peekable();
    let mut parsed_quoted_segment = false;
    while let Some(ch) = chars.next() {
        match ch {
            '"' => {
                parsed_quoted_segment = true;
                while let Some(ch) = chars.next() {
                    match ch {
                        '"' => break,
                        '\\' => {
                            if let Some(escaped) = chars.next() {
                                output.push(escaped);
                            }
                        }
                        other => output.push(other),
                    }
                }
            }
            other if other.is_whitespace() && parsed_quoted_segment => {}
            _ => return trimmed.to_string(),
        }
    }

    output
}

#[cfg(not(target_os = "wasi"))]
fn timeout_http_client(timeout: Duration) -> HttpClient {
    extra_roots::reqwest_builder()
        .connect_timeout(timeout)
        .timeout(timeout)
        .build()
        .expect("namesystem HTTP client config is valid")
}

#[cfg(target_os = "wasi")]
fn timeout_http_client(_timeout: Duration) -> HttpClient {}

#[derive(Debug, Deserialize)]
struct DohResponse {
    #[serde(rename = "Answer")]
    answer: Option<Vec<DohAnswer>>,
}

#[derive(Debug, Deserialize)]
struct DohAnswer {
    data: String,
    #[serde(rename = "TTL")]
    ttl: Option<u64>,
    #[serde(rename = "type")]
    record_type: Option<u16>,
}

impl DohAnswer {
    fn is_txt(&self) -> bool {
        self.record_type
            .is_none_or(|record_type| record_type == DNS_TYPE_TXT)
    }

    fn is_cname(&self) -> bool {
        self.record_type == Some(DNS_TYPE_CNAME)
    }
}

// reqwest's `.query(&[...])` (the native path) percent-encodes for us; the
// wasi client builds the query string itself. DoH query values here are
// always DNS names (letters, digits, '.', '-', '_'), so this only needs to
// cover the unreserved-character set (RFC 3986 §2.3), not full form-encoding.
#[cfg(target_os = "wasi")]
fn urlencode_query_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn min_ttl(left: Option<Duration>, right: Option<Duration>) -> Option<Duration> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(ttl), None) | (None, Some(ttl)) => Some(ttl),
        (None, None) => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IpnsRecord {
    pub value: String,
    pub sequence: u64,
    pub validity: Option<String>,
    pub ttl: u64,
    /// The record's protobuf bytes as received and verified; empty for a
    /// record that was not read from the wire.
    pub raw: Vec<u8>,
}

pub fn verify_ipns_record_placeholder(record: IpnsRecord) -> Result<IpnsRecord> {
    if record.value.starts_with("/ipfs/") || record.value.starts_with("/ipns/") {
        Ok(record)
    } else {
        Err(NamesysError::InvalidDnslink(record.value))
    }
}

#[derive(Debug)]
struct IpnsName {
    peer_id: PeerId,
    inline_public_key: Option<Vec<u8>>,
}

#[derive(Debug)]
struct IpnsRecordData {
    value: Vec<u8>,
    validity: Vec<u8>,
    validity_type: u64,
    sequence: u64,
    ttl: u64,
}

#[derive(Clone, PartialEq, Message)]
struct IpnsEntry {
    #[prost(bytes = "vec", optional, tag = "1")]
    value: Option<Vec<u8>>,
    #[prost(bytes = "vec", optional, tag = "2")]
    signature_v1: Option<Vec<u8>>,
    #[prost(enumeration = "ValidityType", optional, tag = "3")]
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
enum ValidityType {
    Eol = 0,
}

#[cfg(test)]
mod tests {
    use super::*;
    use ipld_core::ipld::Ipld;
    use libp2p_identity::Keypair;
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::net::TcpListener as StdTcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const FUTURE: &str = "2126-01-01T00:00:00.000000000Z";
    const PAST: &str = "2020-01-01T00:00:00.000000000Z";

    #[test]
    fn parses_dnslink_records() {
        assert_eq!(
            parse_dnslink_txt("dnslink=/ipfs/bafyexample").unwrap(),
            Some("/ipfs/bafyexample".to_string())
        );
        assert_eq!(parse_dnslink_txt("not-dnslink").unwrap(), None);
        assert!(parse_dnslink_txt("dnslink=https://example.com").is_err());
    }

    #[test]
    fn unquotes_split_dns_txt_character_strings() {
        assert_eq!(
            unquote_txt(r#""dnslink=/ipfs/bafkq" "addwgevxmmraojswg33smq""#),
            "dnslink=/ipfs/bafkqaddwgevxmmraojswg33smq"
        );
        assert_eq!(
            unquote_txt(r#""value with \"quote\"""#),
            "value with \"quote\""
        );
        assert_eq!(unquote_txt("not quoted"), "not quoted");
    }

    #[tokio::test]
    async fn default_name_resolver_uses_pluggable_dnslink_resolver() {
        let resolver = DefaultNameResolver::new(
            StaticDnsTxtResolver {
                expected_name: "_dnslink.example.test",
                records: vec![
                    DnsTxtRecord::new("unrelated=txt"),
                    DnsTxtRecord::new("dnslink=/ipfs/bafkqaddwgevxmmraojswg33smq"),
                ],
            },
            StaticIpnsResolver { record: None },
        );

        let resolved = resolver.resolve_name("example.test").await.unwrap();

        assert_eq!(resolved, "/ipfs/bafkqaddwgevxmmraojswg33smq");
    }

    #[tokio::test]
    async fn dnslink_resolution_preserves_dns_ttl() {
        let resolver = StaticDnsTxtResolver {
            expected_name: "_dnslink.example.test",
            records: vec![DnsTxtRecord::with_ttl(
                "dnslink=/ipfs/bafkqaddwgevxmmraojswg33smq",
                Duration::from_secs(42),
            )],
        };

        let resolved = resolve_dnslink_with_ttl(&resolver, "example.test")
            .await
            .unwrap();

        assert_eq!(resolved.value, "/ipfs/bafkqaddwgevxmmraojswg33smq");
        assert_eq!(resolved.ttl, Some(Duration::from_secs(42)));
    }

    #[tokio::test]
    async fn cloudflare_doh_resolver_preserves_answer_ttl() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 1024];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request)
                .await
                .unwrap();
            let body = r#"{"Answer":[{"data":"\"dnslink=/ipfs/bafkq\" \"addwgevxmmraojswg33smq\"","TTL":120}]}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/dns-json\r\ncontent-length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                .await
                .unwrap();
        });

        let resolver = CloudflareDohResolver::new(format!("http://{addr}/dns-query"));
        let records = resolver
            .txt_lookup_with_ttl("_dnslink.example.test")
            .await
            .unwrap();

        assert_eq!(
            records,
            vec![DnsTxtRecord::with_ttl(
                "dnslink=/ipfs/bafkqaddwgevxmmraojswg33smq",
                Duration::from_secs(120)
            )]
        );
    }

    #[tokio::test]
    async fn cloudflare_doh_resolver_follows_cname_to_txt_answer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = [0u8; 2048];
                let len = tokio::io::AsyncReadExt::read(&mut stream, &mut request)
                    .await
                    .unwrap();
                let request = String::from_utf8_lossy(&request[..len]);
                let body = if request.contains("name=_dnslink.example.test") {
                    r#"{"Answer":[{"data":"_dnslink.target.test.","TTL":60,"type":5}]}"#
                } else if request.contains("name=_dnslink.target.test") {
                    r#"{"Answer":[{"data":"\"dnslink=/ipfs/bafkqaddwgevxmmraojswg33smq\"","TTL":300,"type":16}]}"#
                } else {
                    r#"{"Answer":[]}"#
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/dns-json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                tokio::io::AsyncWriteExt::write_all(&mut stream, response.as_bytes())
                    .await
                    .unwrap();
            }
        });

        let resolver = CloudflareDohResolver::new(format!("http://{addr}/dns-query"));
        let records = resolver
            .txt_lookup_with_ttl("_dnslink.example.test")
            .await
            .unwrap();

        assert_eq!(
            records,
            vec![DnsTxtRecord::with_ttl(
                "dnslink=/ipfs/bafkqaddwgevxmmraojswg33smq",
                Duration::from_secs(60)
            )]
        );
    }

    #[tokio::test]
    async fn cached_name_resolver_reuses_successful_resolution() {
        let count = Arc::new(AtomicUsize::new(0));
        let resolver = CachedNameResolver::with_ttl(
            CountingNameResolver {
                count: count.clone(),
                ttl: None,
            },
            Duration::from_secs(60),
        );

        assert_eq!(
            resolver.resolve_name("example.test").await.unwrap(),
            "/ipfs/1"
        );
        assert_eq!(
            resolver.resolve_name("example.test").await.unwrap(),
            "/ipfs/1"
        );
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cached_name_resolver_honors_dynamic_zero_ttl() {
        let count = Arc::new(AtomicUsize::new(0));
        let resolver = CachedNameResolver::with_ttl(
            CountingNameResolver {
                count: count.clone(),
                ttl: Some(Duration::ZERO),
            },
            Duration::from_secs(60),
        );

        assert_eq!(
            resolver.resolve_name("example.test").await.unwrap(),
            "/ipfs/1"
        );
        assert_eq!(
            resolver.resolve_name("example.test").await.unwrap(),
            "/ipfs/2"
        );
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cached_name_resolver_caps_dynamic_ttl() {
        let count = Arc::new(AtomicUsize::new(0));
        let resolver = CachedNameResolver::with_ttl(
            CountingNameResolver {
                count: count.clone(),
                ttl: Some(Duration::from_secs(60)),
            },
            Duration::from_millis(1),
        );

        assert_eq!(
            resolver.resolve_name("example.test").await.unwrap(),
            "/ipfs/1"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            resolver.resolve_name("example.test").await.unwrap(),
            "/ipfs/2"
        );
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn fallback_ipns_resolver_uses_fallback_after_primary_failure() {
        let resolver = FallbackIpnsResolver::new(
            StaticIpnsResolver { record: None },
            StaticIpnsResolver {
                record: Some(IpnsRecord {
                    value: "/ipfs/bafkqaddwgevxmmraojswg33smq".to_string(),
                    sequence: 42,
                    validity: None,
                    ttl: 0,
                    raw: Vec::new(),
                }),
            },
        );

        let record = resolver.resolve_ipns("k51fallback").await.unwrap();

        assert_eq!(record.sequence, 42);
    }

    #[tokio::test]
    async fn delegated_ipns_resolver_tries_configured_endpoint_fallbacks() {
        let (name, record_bytes) = signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", FUTURE, true);
        let first_hits = Arc::new(AtomicUsize::new(0));
        let second_hits = Arc::new(AtomicUsize::new(0));
        let first =
            start_delegated_ipns_server("404 Not Found", None, Vec::new(), first_hits.clone());
        let second = start_delegated_ipns_server(
            "200 OK",
            Some(IPNS_RECORD_CONTENT_TYPE),
            record_bytes,
            second_hits.clone(),
        );
        let resolver = DelegatedIpnsResolver::with_endpoints([first, second]);

        let record = resolver.resolve_ipns(&name).await.unwrap();

        assert_eq!(record.value, "/ipfs/bafkqaddwgevxmmraojswg33smq");
        assert_eq!(first_hits.load(Ordering::SeqCst), 1);
        assert_eq!(second_hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn delegated_ipns_resolver_rejects_oversized_records_before_verification() {
        let (name, _record_bytes) =
            signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", FUTURE, true);
        let hits = Arc::new(AtomicUsize::new(0));
        let endpoint = start_delegated_ipns_server(
            "200 OK",
            Some(IPNS_RECORD_CONTENT_TYPE),
            vec![0u8; IPNS_RECORD_MAX_SIZE + 1],
            hits,
        );
        let resolver = DelegatedIpnsResolver::with_endpoints([endpoint]);

        assert!(matches!(
            resolver.resolve_ipns(&name).await,
            Err(NamesysError::InvalidIpnsRecord(_))
        ));
    }

    #[tokio::test]
    async fn default_name_resolver_returns_the_signed_record_bytes() {
        let (name, record_bytes) = signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", FUTURE, true);
        let hits = Arc::new(AtomicUsize::new(0));
        let endpoint = start_delegated_ipns_server(
            "200 OK",
            Some(IPNS_RECORD_CONTENT_TYPE),
            record_bytes.clone(),
            hits.clone(),
        );
        let resolver = DefaultNameResolver::new(
            StaticDnsTxtResolver {
                expected_name: "none",
                records: Vec::new(),
            },
            DelegatedIpnsResolver::with_endpoints([endpoint]),
        );

        let bytes = resolver.resolve_ipns_record(&name).await.unwrap();

        assert_eq!(bytes, record_bytes);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    /// An IPNS resolver that says where its record came from, as a node's own lookups do.
    struct Sourced(RecordSource);

    #[async_trait]
    impl IpnsResolver for Sourced {
        async fn resolve_ipns(&self, _name: &str) -> Result<IpnsRecord> {
            Ok(IpnsRecord {
                value: "/ipfs/bafkqaddwgevxmmraojswg33smq".to_string(),
                sequence: 4,
                validity: None,
                ttl: 0,
                raw: vec![4, 4],
            })
        }

        async fn resolve_ipns_sourced(&self, name: &str) -> Result<(IpnsRecord, RecordSource)> {
            self.resolve_ipns(name).await.map(|record| (record, self.0))
        }
    }

    struct Unsourced;

    #[async_trait]
    impl IpnsResolver for Unsourced {
        async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
            Sourced(RecordSource::Network).resolve_ipns(name).await
        }
    }

    #[tokio::test]
    async fn the_record_of_a_name_comes_with_where_it_came_from_and_a_resolver_that_does_not_say_read_the_network() {
        let (name, _) = signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", FUTURE, true);
        let dns = || StaticDnsTxtResolver { expected_name: "none", records: Vec::new() };
        for source in [RecordSource::Network, RecordSource::Kept, RecordSource::Seen] {
            let resolver = CachedNameResolver::new(DefaultNameResolver::new(dns(), Sourced(source)));
            assert_eq!(
                resolver.resolve_ipns_record_sourced(&name).await.unwrap(),
                (vec![4, 4], source),
                "the cache in front forwards it"
            );
        }
        let resolver = DefaultNameResolver::new(dns(), Unsourced);
        assert_eq!(
            resolver.resolve_ipns_record_sourced(&name).await.unwrap(),
            (vec![4, 4], RecordSource::Network)
        );
        assert!(matches!(
            resolver.resolve_ipns_record_sourced("docs.example.test").await,
            Err(NamesysError::InvalidIpnsName(_))
        ));
    }

    #[tokio::test]
    async fn default_name_resolver_refuses_the_record_of_a_domain_name() {
        let resolver = DefaultNameResolver::new(
            StaticDnsTxtResolver {
                expected_name: "none",
                records: Vec::new(),
            },
            DelegatedIpnsResolver::with_endpoints(["http://127.0.0.1:1"]),
        );

        assert!(matches!(
            resolver.resolve_ipns_record("docs.example.test").await,
            Err(NamesysError::InvalidIpnsName(_))
        ));
    }

    #[tokio::test]
    async fn record_lookups_skip_the_name_cache() {
        struct CountingIpns {
            calls: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl IpnsResolver for CountingIpns {
            async fn resolve_ipns(&self, _name: &str) -> Result<IpnsRecord> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(IpnsRecord {
                    value: "/ipfs/bafkqaddwgevxmmraojswg33smq".to_string(),
                    sequence: 1,
                    validity: None,
                    ttl: 0,
                    raw: vec![9, 8, 7],
                })
            }
        }

        let (name, _record) = signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", FUTURE, true);
        let calls = Arc::new(AtomicUsize::new(0));
        let resolver = CachedNameResolver::new(DefaultNameResolver::new(
            StaticDnsTxtResolver {
                expected_name: "none",
                records: Vec::new(),
            },
            CountingIpns {
                calls: calls.clone(),
            },
        ));

        resolver.resolve_name(&name).await.unwrap();
        resolver.resolve_name(&name).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(resolver.resolve_ipns_record(&name).await.unwrap(), vec![9, 8, 7]);
        assert_eq!(resolver.resolve_ipns_record(&name).await.unwrap(), vec![9, 8, 7]);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn verifies_v2_ipns_record_with_inline_ed25519_key() {
        let (name, record) = signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", FUTURE, true);
        let verified = verify_ipns_record(&name, &record).unwrap();
        assert_eq!(verified.value, "/ipfs/bafkqaddwgevxmmraojswg33smq");
        assert_eq!(verified.sequence, 7);
        assert_eq!(verified.ttl, 300_000_000_000);
    }

    #[test]
    fn rejects_tampered_ipns_signature() {
        let (name, mut record) = signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", FUTURE, true);
        let last = record.last_mut().unwrap();
        *last ^= 0x01;
        assert!(matches!(
            verify_ipns_record(&name, &record),
            Err(NamesysError::InvalidIpnsSignature) | Err(NamesysError::InvalidIpnsRecord(_))
        ));
    }

    #[test]
    fn rejects_expired_ipns_record() {
        let (name, record) = signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", PAST, true);
        assert!(matches!(
            verify_ipns_record(&name, &record),
            Err(NamesysError::ExpiredIpnsRecord)
        ));
    }

    #[test]
    fn rejects_legacy_field_mismatch() {
        let (name, record) = signed_record_with_legacy_value(
            "/ipfs/bafkqaddwgevxmmraojswg33smq",
            "/ipfs/bafkqahtwgevxmmrao5uxi2bamjzg623fnyqhg2lhnzqxi5lsmuqhmmi",
            FUTURE,
        );
        assert!(matches!(
            verify_ipns_record(&name, &record),
            Err(NamesysError::InvalidIpnsRecord(_))
        ));
    }

    #[test]
    fn verifies_v2_only_ipns_record() {
        let (name, record) = signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", FUTURE, false);
        let verified = verify_ipns_record(&name, &record).unwrap();
        assert_eq!(verified.value, "/ipfs/bafkqaddwgevxmmraojswg33smq");
    }

    #[test]
    fn builds_binary_ipns_dht_record_key() {
        let (name, _record) = signed_record("/ipfs/bafkqaddwgevxmmraojswg33smq", FUTURE, false);
        let key = ipns_dht_record_key(&name).unwrap();

        assert!(key.starts_with(b"/ipns/"));
        assert_eq!(
            &key[6..],
            ipns_name_as_cid(&name).unwrap().hash().to_bytes()
        );
    }

    #[test]
    fn a_name_has_one_canonical_form_whichever_way_it_is_written() {
        let keypair = Keypair::generate_ed25519();
        let peer = keypair.public().to_peer_id();
        let base36 = ipns_name_of(&keypair.public());
        let base32 = ipns_name_as_cid(&base36).unwrap().to_string();
        assert_ne!(base32, base36);
        for spelling in [peer.to_string(), base36.clone(), base32] {
            assert_eq!(canonical_ipns_name(&spelling).unwrap(), base36);
        }
        assert!(canonical_ipns_name("not a name").is_err());
    }

    fn signed_record(value: &str, validity: &str, include_legacy: bool) -> (String, Vec<u8>) {
        signed_record_inner(value, value, validity, include_legacy)
    }

    fn signed_record_with_legacy_value(
        value: &str,
        legacy_value: &str,
        validity: &str,
    ) -> (String, Vec<u8>) {
        signed_record_inner(value, legacy_value, validity, true)
    }

    fn signed_record_inner(
        value: &str,
        legacy_value: &str,
        validity: &str,
        include_legacy: bool,
    ) -> (String, Vec<u8>) {
        let keypair = Keypair::generate_ed25519();
        let public = keypair.public();
        let name = Cid::new_v1(
            LIBP2P_KEY_CODEC,
            Multihash::<64>::from_bytes(&public.to_peer_id().to_bytes()).unwrap(),
        )
        .to_string();
        let data = ipns_data(value, validity);
        let mut signed = IPNS_SIGNATURE_PREFIX.to_vec();
        signed.extend_from_slice(&data);
        let signature = keypair.sign(&signed).unwrap();

        let entry = IpnsEntry {
            value: include_legacy.then(|| legacy_value.as_bytes().to_vec()),
            signature_v1: None,
            validity_type: include_legacy.then_some(ValidityType::Eol as i32),
            validity: include_legacy.then(|| validity.as_bytes().to_vec()),
            sequence: include_legacy.then_some(7),
            ttl: include_legacy.then_some(300_000_000_000),
            pub_key: None,
            signature_v2: Some(signature),
            data: Some(data),
        };
        (name, entry.encode_to_vec())
    }

    fn ipns_data(value: &str, validity: &str) -> Vec<u8> {
        let mut map = BTreeMap::new();
        map.insert("Sequence".to_string(), Ipld::Integer(7));
        map.insert("TTL".to_string(), Ipld::Integer(300_000_000_000));
        map.insert(
            "Validity".to_string(),
            Ipld::Bytes(validity.as_bytes().to_vec()),
        );
        map.insert("ValidityType".to_string(), Ipld::Integer(0));
        map.insert("Value".to_string(), Ipld::Bytes(value.as_bytes().to_vec()));
        serde_ipld_dagcbor::to_vec(&Ipld::Map(map)).unwrap()
    }

    fn start_delegated_ipns_server(
        status: &'static str,
        content_type: Option<&'static str>,
        body: Vec<u8>,
        hits: Arc<AtomicUsize>,
    ) -> String {
        start_delayed_delegated_ipns_server(status, content_type, body, hits, Duration::ZERO)
    }

    fn start_delayed_delegated_ipns_server(
        status: &'static str,
        content_type: Option<&'static str>,
        body: Vec<u8>,
        hits: Arc<AtomicUsize>,
        delay: Duration,
    ) -> String {
        let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request);
            hits.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(delay);
            let content_type_header = content_type
                .map(|content_type| format!("Content-Type: {content_type}\r\n"))
                .unwrap_or_default();
            let header = format!(
                "HTTP/1.1 {status}\r\n{content_type_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(header.as_bytes()).unwrap();
            stream.write_all(&body).unwrap();
        });
        format!("http://{addr}/routing/v1")
    }

    struct CountingNameResolver {
        count: Arc<AtomicUsize>,
        ttl: Option<Duration>,
    }

    #[async_trait]
    impl NameResolver for CountingNameResolver {
        async fn resolve_name(&self, _name: &str) -> Result<String> {
            let value = self.count.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(format!("/ipfs/{value}"))
        }

        async fn resolve_name_with_ttl(&self, _name: &str) -> Result<ResolvedName> {
            let value = self.count.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(ResolvedName {
                value: format!("/ipfs/{value}"),
                ttl: self.ttl,
            })
        }
    }

    struct StaticIpnsResolver {
        record: Option<IpnsRecord>,
    }

    struct StaticDnsTxtResolver {
        expected_name: &'static str,
        records: Vec<DnsTxtRecord>,
    }

    #[async_trait]
    impl DnsTxtResolver for StaticDnsTxtResolver {
        async fn txt_lookup(&self, name: &str) -> Result<Vec<String>> {
            Ok(self
                .txt_lookup_with_ttl(name)
                .await?
                .into_iter()
                .map(|record| record.value)
                .collect())
        }

        async fn txt_lookup_with_ttl(&self, name: &str) -> Result<Vec<DnsTxtRecord>> {
            if name == self.expected_name {
                Ok(self.records.clone())
            } else {
                Err(NamesysError::NotFound(name.to_string()))
            }
        }
    }

    #[async_trait]
    impl IpnsResolver for StaticIpnsResolver {
        async fn resolve_ipns(&self, _name: &str) -> Result<IpnsRecord> {
            self.record
                .clone()
                .ok_or_else(|| NamesysError::NotFound("static".into()))
        }
    }

    const STALE_VALUE: &str = "/ipfs/bafkqaddwgevxmmraojswg33smq";

    enum Scripted {
        Record(IpnsRecord),
        NotFound,
        Failed,
        Never,
    }

    /// A source that gives its answer `after` it is asked.
    struct ScriptedIpnsResolver {
        after: Duration,
        answer: Scripted,
    }

    fn scripted(after_ms: u64, answer: Scripted) -> Arc<dyn IpnsResolver> {
        Arc::new(ScriptedIpnsResolver {
            after: Duration::from_millis(after_ms),
            answer,
        })
    }

    fn at_sequence(sequence: u64) -> Scripted {
        Scripted::Record(IpnsRecord {
            value: STALE_VALUE.to_string(),
            sequence,
            validity: None,
            ttl: 0,
            raw: Vec::new(),
        })
    }

    #[async_trait]
    impl IpnsResolver for ScriptedIpnsResolver {
        async fn resolve_ipns(&self, name: &str) -> Result<IpnsRecord> {
            tokio::time::sleep(self.after).await;
            match &self.answer {
                Scripted::Record(record) => Ok(record.clone()),
                Scripted::NotFound => Err(NamesysError::NotFound(name.to_string())),
                Scripted::Failed => Err(NamesysError::InvalidIpnsRecord("scripted".into())),
                Scripted::Never => std::future::pending().await,
            }
        }
    }

    /// Resolves through `routers` and `helpers`, and says how long it took by the paused clock.
    async fn settled(
        routers: Vec<Arc<dyn IpnsResolver>>,
        helpers: Vec<Arc<dyn IpnsResolver>>,
    ) -> (Result<IpnsRecord>, Duration) {
        let resolver = HighestSequenceIpnsResolver::new(routers, helpers);
        let started = tokio::time::Instant::now();
        let result = resolver.resolve_ipns("k51scripted").await;
        (result, started.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn a_newer_record_within_the_grace_beats_the_stale_one_that_came_first() {
        let (result, took) = settled(
            vec![scripted(100, at_sequence(1)), scripted(600, at_sequence(3))],
            vec![],
        )
        .await;

        assert_eq!(result.unwrap().sequence, 3);
        assert_eq!(
            took,
            Duration::from_millis(600),
            "ends once every source has answered"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_helper_that_answers_within_the_grace_can_win() {
        let (result, _) = settled(
            vec![scripted(50, at_sequence(1))],
            vec![scripted(900, at_sequence(5))],
        )
        .await;

        assert_eq!(result.unwrap().sequence, 5);
    }

    #[tokio::test(start_paused = true)]
    async fn a_single_answer_returns_once_the_grace_ends() {
        let (result, took) = settled(
            vec![scripted(100, at_sequence(2)), scripted(0, Scripted::Never)],
            vec![],
        )
        .await;

        assert_eq!(result.unwrap().sequence, 2);
        assert_eq!(took, Duration::from_millis(100) + IPNS_SETTLE_GRACE);
    }

    #[tokio::test(start_paused = true)]
    async fn a_newer_record_after_the_grace_does_not_delay_the_answer() {
        let late = 100 + IPNS_SETTLE_GRACE.as_millis() as u64 + 500;
        let (result, took) = settled(
            vec![
                scripted(100, at_sequence(1)),
                scripted(late, at_sequence(9)),
            ],
            vec![],
        )
        .await;

        assert_eq!(result.unwrap().sequence, 1);
        assert_eq!(took, Duration::from_millis(100) + IPNS_SETTLE_GRACE);
    }

    #[tokio::test(start_paused = true)]
    async fn the_grace_never_runs_past_the_timeout() {
        let near_the_end = DEFAULT_NAMESYS_HTTP_TIMEOUT.as_millis() as u64 - 200;
        let (result, took) = settled(
            vec![
                scripted(near_the_end, at_sequence(4)),
                scripted(0, Scripted::Never),
            ],
            vec![],
        )
        .await;

        assert_eq!(result.unwrap().sequence, 4);
        assert_eq!(took, DEFAULT_NAMESYS_HTTP_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn the_first_of_equal_sequences_stays() {
        let first = IpnsRecord {
            value: "/ipfs/first".to_string(),
            sequence: 2,
            validity: None,
            ttl: 0,
            raw: Vec::new(),
        };
        let (result, _) = settled(
            vec![
                scripted(10, Scripted::Record(first)),
                scripted(20, at_sequence(2)),
            ],
            vec![],
        )
        .await;

        assert_eq!(result.unwrap().value, "/ipfs/first");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failing_helper_does_not_hide_a_record_or_delay_it() {
        let (result, took) = settled(
            vec![scripted(100, at_sequence(4))],
            vec![scripted(0, Scripted::Failed)],
        )
        .await;

        assert_eq!(result.unwrap().sequence, 4);
        assert_eq!(took, Duration::from_millis(100));
    }

    #[tokio::test(start_paused = true)]
    async fn when_every_source_fails_the_routers_decide_the_error() {
        // A router failure that is not "not found" is kept, whatever the helpers say.
        let (result, _) = settled(
            vec![scripted(10, Scripted::Failed)],
            vec![scripted(0, Scripted::NotFound)],
        )
        .await;
        assert!(
            matches!(result, Err(NamesysError::InvalidIpnsRecord(_))),
            "{result:?}"
        );

        // Any router saying "not found" makes the answer "not found", as the delegated resolver did.
        let (result, _) = settled(
            vec![
                scripted(10, Scripted::Failed),
                scripted(20, Scripted::NotFound),
            ],
            vec![],
        )
        .await;
        assert!(matches!(result, Err(NamesysError::NotFound(name)) if name == "k51scripted"));
    }

    #[tokio::test]
    async fn the_delegated_resolver_waits_for_a_newer_record_from_another_endpoint() {
        let keypair = Keypair::generate_ed25519();
        let name = ipns_name_of(&keypair.public());
        let record = |sequence| {
            create_ipns_record(
                &keypair,
                &NewIpnsRecord {
                    value: STALE_VALUE.to_string(),
                    sequence,
                    valid_until: OffsetDateTime::now_utc() + time::Duration::hours(1),
                    ttl: Duration::from_secs(60),
                },
            )
            .unwrap()
        };
        let stale = start_delegated_ipns_server(
            "200 OK",
            Some(IPNS_RECORD_CONTENT_TYPE),
            record(1),
            Arc::new(AtomicUsize::new(0)),
        );
        let fresh = start_delayed_delegated_ipns_server(
            "200 OK",
            Some(IPNS_RECORD_CONTENT_TYPE),
            record(2),
            Arc::new(AtomicUsize::new(0)),
            Duration::from_millis(300),
        );

        let resolved = DelegatedIpnsResolver::with_endpoints([stale, fresh])
            .resolve_ipns(&name)
            .await
            .unwrap();

        assert_eq!(resolved.sequence, 2);
    }
}
