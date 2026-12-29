// An HTTP GET client with kept connections, standing in for the reqwest client
// that wasm32-wasip2 has no backend for (see the Cargo.toml comment on this
// crate's `[target.'cfg(not(target_os = "wasi"))'.dependencies]`). It is built
// on every target so its tests run natively; only wasm32-wasip2 uses it.
//
// reqwest itself already resolves hyper, tokio-rustls and webpki-roots into
// this workspace's Cargo.lock on native targets (via its own rustls-tls
// feature); this module drives the same crates directly, with a small
// process-wide pool in place of hyper-util's generic connector service.
//
// Why a pool: a TLS handshake costs several round trips, and a node that reads
// a site block by block asks the same provider hundreds of times. Every
// request would otherwise pay for a new TCP connection and a new TLS session.
//
// How a request travels. The pool key is (tls, host, port). TLS offers ALPN
// `h2` then `http/1.1`:
//
// - `h2`: one connection per key, every request a stream on it. Requests that
//   arrive while there is no connection share a single handshake: the first
//   one leads it and the others wait for its outcome, so sixteen requests
//   together open one connection. A failed handshake reaches every waiter and
//   leaves nothing behind. HTTP/2 PING frames run while a stream is open, so a
//   connection that went silent without closing (a resumed laptop, a changed
//   network) fails its requests within seconds instead of at their timeout.
// - `http/1.1`, and every plain `http://` request: connections are kept idle
//   per key (at most `MAX_IDLE_PER_KEY`) and reused. A request that finds none
//   idle opens its own, so a burst of sixteen requests opens sixteen connections
//   and keeps them for the next burst. A connection goes back to the pool only
//   after its body was read to the end.
//
// A connection is used again only under the roots its certificate was checked against
// (`extra_roots`): one kept from before others were installed is dropped like one that is too old.
//
// A connection can also be opened before its first request (`preconnect`): it is left where a
// finished request leaves one, a request that comes during its handshake joins it, and it is
// dropped when unused for `IDLE_LIMIT` like any other.
//
// A request can ask for a connection of its own, which never comes from the pool
// (`get_allow_plaintext_on_new_connection`): a duplicate of a request that is
// late has to travel apart from it, since on HTTP/2 it would ride the same
// connection and on a connection that died silently it would never be answered.
// Over HTTP/1.1 that connection returns to the idle set like any other. Over
// HTTP/2 it replaces the key's shared connection once its response head
// arrives; the old one is left to finish the requests running on it and is then
// dropped. A request that gives up before its head arrives leaves the shared
// connection as it was.
//
// A kept connection may have been closed by the server in the meantime. One
// idle for more than `IDLE_LIMIT` by either of two clocks (`Instant`, which can
// stand still while the computer sleeps, and the wall clock), or already
// reporting closed, is dropped: at checkout when a request meets it, and by a
// sweep that runs while anything is kept and drops them whatever their key. The
// pool as a whole keeps at most `MAX_KEPT_TOTAL` connections, and the one unused
// the longest, of any key, goes first. A kept connection that fails a request
// before any response head arrives is replaced, and the request is sent once
// more on a new connection. One that gives no head within the request's own
// time (its `timeout` or its silence limit) is not trusted again: the key's
// shared HTTP/2 connection is forgotten, and a key's idle HTTP/1.1 connections
// are dropped. A request its caller drops says nothing about its connection.
// A request that fails on a connection opened for it is never sent again.
//
// The `timeout` argument bounds the whole call: waiting for a shared
// handshake, DNS, connect, TLS, the request and its body. A request that gives
// up on HTTP/2 cancels its own stream and the connection stays in use; on
// HTTP/1.1 its connection is dropped.
//
// A caller that reads blocks of a size no fixed time suits (a large file on a
// slow line takes longer than any limit that is not huge, and a huge one waits
// out a server that stopped) passes `GetOptions` (`get_allow_plaintext_with`):
// a `ProgressMark` the request touches when its response head arrives and at
// each piece of its body, and a longest silence that ends the call when the
// mark has not moved for that long, counted from the call until the first
// movement. `timeout` is then only the ceiling for a body that never stops, and a
// request it ends is `TooSlow`, not `Timeout`: it was still arriving. The
// addresses of the server's name count as a movement for the silence, not for the
// caller's mark, so a lookup has the whole of it and the server has it again.
//
// `pieces.rs` reads a block through this client and goes past a line that cuts each connection
// short: what it asks for beside a silent connection travels on connections of its own that are
// never kept (`Target::send_apart`).
//
// This program runs on a single-threaded runtime under wasi and the native
// tests run on several threads, so the pool is a set of `std::sync::Mutex`
// guarded maps that are never held across an await.
//
// Layout: this file holds the public API and the request itself; `pool.rs`
// holds what each key keeps and how a request gets a connection from it;
// `connect.rs` opens new connections; `arriving.rs` is the answer as it comes in.
//
// Names are looked up by the host (src/host_lookup.rs), without holding the
// one thread a wasi build has.

mod arriving;
mod connect;
mod pool;
mod progress;
#[cfg(test)]
mod tests;

pub use pool::MAX_IDLE_PER_KEY;
pub use progress::ProgressMark;

pub(crate) use arriving::Arriving;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HOST};
use hyper::{Method, Request, Version};
use tokio_rustls::rustls::pki_types::ServerName;

use connect::Fresh;
use pool::{
    acquire, acquire_new, pool_entry, release_h1, take_over_h2, warm, Attempt, Conn, Entry,
};

type RequestBody = Empty<Bytes>;
type Sender1 = hyper::client::conn::http1::SendRequest<RequestBody>;
type Sender2 = hyper::client::conn::http2::SendRequest<RequestBody>;

#[derive(Debug, thiserror::Error)]
pub enum WasiHttpError {
    #[error("invalid url: {0}")]
    InvalidUrl(String),
    #[error("dns lookup failed for {host}: {source}")]
    Dns {
        host: String,
        source: std::io::Error,
    },
    #[error("no address found for {0}")]
    NoAddress(String),
    #[error("tcp connect failed: {0}")]
    Connect(std::io::Error),
    #[error("tls handshake failed: {0}")]
    Tls(std::io::Error),
    /// The server answered with a certificate that is not accepted.
    #[error("tls certificate refused: {0}")]
    Certificate(std::io::Error),
    #[error("http error: {0}")]
    Http(String),
    #[error("response exceeded {0} byte limit")]
    TooLarge(usize),
    #[error("request timed out")]
    Timeout,
    #[error("response still arriving at the time limit")]
    TooSlow,
}

#[derive(Debug)]
pub struct WasiHttpResponse {
    pub status: u16,
    pub headers: hyper::HeaderMap,
    pub body: Vec<u8>,
}

impl WasiHttpResponse {
    pub fn header_str(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|value| value.to_str().ok())
    }
}

/// Issue one HTTPS GET request and return its status, headers and full
/// (size-bounded) body, over a kept connection when one is open. `url` must be
/// `https://`; redirects are never followed (a 3xx is returned as the
/// response).
pub async fn get(
    url: &str,
    headers: &[(&str, &str)],
    timeout: Duration,
    max_body_bytes: usize,
) -> Result<WasiHttpResponse, WasiHttpError> {
    get_with(
        url,
        headers,
        max_body_bytes,
        false,
        GetOptions::new(timeout),
    )
    .await
}

/// Like `get`, and `http://` is accepted too. Only for a body the caller
/// verifies itself (a block checked against its CID): plaintext carries no
/// integrity of its own.
pub async fn get_allow_plaintext(
    url: &str,
    headers: &[(&str, &str)],
    timeout: Duration,
    max_body_bytes: usize,
) -> Result<WasiHttpResponse, WasiHttpError> {
    get_with(url, headers, max_body_bytes, true, GetOptions::new(timeout)).await
}

/// Like `get_allow_plaintext`, on a connection of its own: it never takes one
/// from the pool, and dials and handshakes a new one. For a request that
/// repeats one still running, which must not travel behind it. Over HTTP/2 the
/// new connection becomes the key's shared one when the response head arrives
/// (the old one finishes the requests on it and is dropped); over HTTP/1.1 it
/// goes to the idle set after its body, as any other. A new connection that
/// fails is an error, never retried on another.
pub async fn get_allow_plaintext_on_new_connection(
    url: &str,
    headers: &[(&str, &str)],
    timeout: Duration,
    max_body_bytes: usize,
) -> Result<WasiHttpResponse, WasiHttpError> {
    get_with(
        url,
        headers,
        max_body_bytes,
        true,
        GetOptions {
            on_new_connection: true,
            ..GetOptions::new(timeout)
        },
    )
    .await
}

/// Like `get`, limited by silence instead of by the whole transfer: the status and headers, and then
/// each piece of the body, must arrive within `silence`. A caller that wants a limit on the whole
/// puts one around this.
pub async fn get_while_moving(
    url: &str,
    headers: &[(&str, &str)],
    silence: Duration,
    max_body_bytes: usize,
) -> Result<WasiHttpResponse, WasiHttpError> {
    get_with(
        url,
        headers,
        max_body_bytes,
        false,
        GetOptions {
            max_silence: Some(silence),
            ..GetOptions::new(Duration::MAX)
        },
    )
    .await
}

/// Opens the connection a `get` of `url` would use, and sends no request: DNS, TCP, TLS and the HTTP
/// handshake, so that the first request finds a connection and pays none of them. The URL rules are
/// `get`'s (`https://` only). It does nothing when the key already holds a connection a request could
/// use, or a handshake is under way, and a request that arrives during one joins it. The connection
/// is kept as a finished request's is: the shared HTTP/2 connection, or an idle HTTP/1.1 one. It is
/// not kept alive: unused for `IDLE_LIMIT` it is dropped. A handshake that fails
/// or does not finish within `timeout` returns the error and leaves the key as a failed request's
/// handshake does.
pub async fn preconnect(url: &str, timeout: Duration) -> Result<(), WasiHttpError> {
    let target = Target::parse(url, false)?;
    let entry = pool_entry(&target.key);
    match tokio::time::timeout(timeout, warm(&entry, &target)).await {
        Ok(result) => result,
        Err(_) => Err(WasiHttpError::Timeout),
    }
}

/// How a request runs, beyond what `get` takes: the whole request's limit, a limit on silence, a
/// mark that shows the request moving, and a connection of its own.
#[derive(Clone, Debug)]
pub struct GetOptions {
    /// The whole request, from the call to the last byte of the body: what `get`'s `timeout`
    /// argument is. With `max_silence` set, a request that reaches it fails as `TooSlow`.
    pub timeout: Duration,
    /// The longest silence the request may show: no response head for this long, or no bytes of
    /// the body for this long after some arrived, counted from the call, and again from when
    /// the server's name was looked up, until the first movement. A request that exceeds it fails as one that timed out. `None` sets no such
    /// limit, and only `timeout` ends a request.
    pub max_silence: Option<Duration>,
    /// Touched when the response head arrives and at each piece of the body, so a caller holding
    /// a clone can tell a request that is slow from one that has stopped.
    pub progress: Option<ProgressMark>,
    /// The request takes no connection from the pool and dials its own, as
    /// `get_allow_plaintext_on_new_connection` says.
    pub on_new_connection: bool,
}

impl GetOptions {
    /// A request limited by `timeout` as a whole, as `get_allow_plaintext` is.
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            max_silence: None,
            progress: None,
            on_new_connection: false,
        }
    }
}

/// Like `get_allow_plaintext`, run as `options` say: this is the one function that takes them,
/// and the other three call it. For a body of a size that no whole-request time suits, a caller
/// sets `max_silence` and keeps `timeout` for a body that never stops.
pub async fn get_allow_plaintext_with(
    url: &str,
    headers: &[(&str, &str)],
    max_body_bytes: usize,
    options: GetOptions,
) -> Result<WasiHttpResponse, WasiHttpError> {
    get_with(url, headers, max_body_bytes, true, options).await
}

async fn get_with(
    url: &str,
    headers: &[(&str, &str)],
    max_body_bytes: usize,
    allow_plaintext: bool,
    options: GetOptions,
) -> Result<WasiHttpResponse, WasiHttpError> {
    let target = Target::parse(url, allow_plaintext)?;
    let arriving = Arriving::new(options.progress.clone());
    receive(&target, headers, max_body_bytes, &options, &arriving).await?;
    arriving.into_response()
}

/// One GET of `target`, written into `arriving` as it comes in, under the limits of `options`.
/// `options.progress` is `arriving`'s to move and not read here.
pub(crate) async fn receive(
    target: &Target,
    headers: &[(&str, &str)],
    max_body_bytes: usize,
    options: &GetOptions,
    arriving: &Arriving,
) -> Result<(), WasiHttpError> {
    // What the request waits on, for the two ways its own time can end it before the head. Held here:
    // the request is dropped when its time ends, and a caller that drops this call drops it too, and
    // that is no verdict on the connection.
    let attempt = Attempt::default();
    let request = get_inner(
        target,
        headers,
        max_body_bytes,
        options.on_new_connection,
        arriving,
        &attempt,
    );
    let run = async {
        match options.max_silence {
            Some(max_silence) => tokio::select! {
                biased;
                result = request => result,
                _ = arriving.silence(max_silence) => {
                    attempt.timed_out();
                    Err(WasiHttpError::Timeout)
                }
            },
            None => request.await,
        }
    };
    match tokio::time::timeout(options.timeout, run).await {
        Ok(result) => result,
        Err(_) => {
            attempt.timed_out();
            Err(match options.max_silence {
                Some(_) => WasiHttpError::TooSlow,
                None => WasiHttpError::Timeout,
            })
        }
    }
}

// ---------------------------------------------------------------------------
// The request
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum Protocol {
    Http1,
    Http2,
}

impl Protocol {
    fn name(self) -> &'static str {
        match self {
            Protocol::Http1 => "http/1.1",
            Protocol::Http2 => "h2",
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct PoolKey {
    tls: bool,
    host: String,
    port: u16,
}

/// A parsed URL: where to connect and what to ask for.
pub(crate) struct Target {
    key: PoolKey,
    /// Present for TLS: the name the certificate is checked against.
    server_name: Option<ServerName<'static>>,
    host_header: String,
    path_and_query: String,
}

/// An answer on a connection opened for it alone, and that connection.
pub(crate) struct Apart {
    pub(crate) response: hyper::Response<Incoming>,
    _connection: Fresh,
}

impl Target {
    pub(crate) fn parse(url: &str, allow_plaintext: bool) -> Result<Self, WasiHttpError> {
        let uri: hyper::Uri = url
            .parse()
            .map_err(|_| WasiHttpError::InvalidUrl(url.to_string()))?;
        let tls = match uri.scheme_str() {
            Some("https") => true,
            Some("http") if allow_plaintext => false,
            _ => {
                return Err(WasiHttpError::InvalidUrl(format!(
                    "{url}: only https:// is supported here"
                )))
            }
        };
        let host = uri
            .host()
            .ok_or_else(|| WasiHttpError::InvalidUrl(url.to_string()))?
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let port = uri.port_u16().unwrap_or(if tls { 443 } else { 80 });
        let server_name = if tls {
            Some(
                ServerName::try_from(host.clone())
                    .map_err(|_| WasiHttpError::InvalidUrl(url.to_string()))?,
            )
        } else {
            None
        };
        let path_and_query = uri
            .path_and_query()
            .map(|value| value.as_str())
            .unwrap_or("/")
            .to_string();
        let host_header = match uri.port_u16() {
            Some(port) => format!("{}:{port}", uri.host().unwrap_or_default()),
            None => uri.host().unwrap_or_default().to_string(),
        };
        Ok(Target {
            key: PoolKey { tls, host, port },
            server_name,
            host_header,
            path_and_query,
        })
    }

    /// The name and port the server is known by, as in a `Host` header.
    pub(crate) fn authority(&self) -> &str {
        &self.host_header
    }

    /// The addresses of the server's name, for `send_apart`.
    pub(crate) async fn addresses(&self) -> Result<Vec<SocketAddr>, WasiHttpError> {
        connect::addresses(self).await
    }

    /// Drops the connections kept for this server (`pool::drop_kept`).
    pub(crate) fn drop_kept_connections(&self) {
        pool::drop_kept(&self.key);
    }

    /// One GET on a connection opened for it, which the pool never sees.
    pub(crate) async fn send_apart(
        &self,
        addresses: &[SocketAddr],
        headers: &[(&str, &str)],
    ) -> Result<Apart, WasiHttpError> {
        let mut connection = connect::connect(self, addresses).await?;
        let response = match &mut connection {
            Fresh::H1(sender, _) => {
                sender
                    .send_request(self.request(Protocol::Http1, headers)?)
                    .await
            }
            Fresh::H2(sender, _) => {
                sender
                    .send_request(self.request(Protocol::Http2, headers)?)
                    .await
            }
        }
        .map_err(|err| http_error(&err))?;
        Ok(Apart {
            response,
            _connection: connection,
        })
    }

    /// HTTP/1.1 names the server in a `Host` header and sends the path alone;
    /// HTTP/2 carries scheme and authority in the request's own URI.
    fn request(
        &self,
        protocol: Protocol,
        headers: &[(&str, &str)],
    ) -> Result<Request<RequestBody>, WasiHttpError> {
        let mut builder = Request::builder().method(Method::GET);
        builder = match protocol {
            Protocol::Http1 => builder
                .uri(self.path_and_query.as_str())
                .header(HOST, self.host_header.as_str()),
            Protocol::Http2 => builder.uri(format!(
                "https://{}{}",
                self.host_header, self.path_and_query
            )),
        };
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        builder
            .body(Empty::new())
            .map_err(|err| WasiHttpError::Http(err.to_string()))
    }
}

/// Why an attempt failed: before the server answered, or after.
enum Failure {
    /// Nothing came back: the connection may simply have been stale.
    BeforeHead(WasiHttpError),
    Final(WasiHttpError),
}

async fn get_inner(
    target: &Target,
    headers: &[(&str, &str)],
    max_body_bytes: usize,
    on_new_connection: bool,
    arriving: &Arriving,
    attempt: &Attempt,
) -> Result<(), WasiHttpError> {
    let entry = pool_entry(&target.key);
    let started = Instant::now();
    // The one retry of a request that failed on a kept connection: it never
    // takes an idle connection again, so it cannot meet another stale one.
    let mut may_retry = true;
    let mut use_idle = true;
    loop {
        // While it waits for a connection the request waits on no kept one.
        attempt.clear();
        // A connection opened for this request is never `reused`, so a request
        // that asked for one does not come round again.
        let acquired = if on_new_connection {
            acquire_new(&entry, target, arriving).await?
        } else {
            acquire(&entry, target, use_idle, arriving).await?
        };
        let reused = acquired.reused;
        attempt.running_on(&entry, &acquired);
        match perform(
            &entry,
            acquired.conn,
            target,
            headers,
            max_body_bytes,
            arriving,
            attempt,
        )
        .await
        {
            Ok(status) => {
                // The longest gap says how close the answer came to being given up for silence.
                tracing::debug!(
                    host = %target.key.host,
                    reused,
                    status,
                    longest_gap_ms = arriving.longest_gap().as_millis() as u64,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "wasi_http: request"
                );
                return Ok(());
            }
            Err(Failure::BeforeHead(err)) => {
                if reused && may_retry {
                    may_retry = false;
                    use_idle = false;
                    tracing::debug!(
                        host = %target.key.host,
                        error = %err,
                        "wasi_http: a kept connection failed before any response, retrying on a new one"
                    );
                    continue;
                }
                return Err(err);
            }
            Err(Failure::Final(err)) => return Err(err),
        }
    }
}

/// Runs the request on `conn` and returns its status; the answer itself goes into `arriving`.
async fn perform(
    entry: &Arc<Entry>,
    conn: Conn,
    target: &Target,
    headers: &[(&str, &str)],
    max_body_bytes: usize,
    arriving: &Arriving,
    attempt: &Attempt,
) -> Result<u16, Failure> {
    match conn {
        Conn::H1(mut sender, line) => {
            arriving.sent_on(&line);
            let request = target
                .request(Protocol::Http1, headers)
                .map_err(Failure::Final)?;
            let response = sender
                .send_request(request)
                .await
                .map_err(|err| Failure::BeforeHead(http_error(&err)))?;
            attempt.clear();
            let status = response.status().as_u16();
            arriving.head(status, response.headers());
            let keep_alive = response.version() >= Version::HTTP_11
                && !response
                    .headers()
                    .get_all(CONNECTION)
                    .iter()
                    .any(connection_says_close);
            // Returning early on an error drops `sender`, which closes the
            // connection: one whose body was not read to the end cannot serve
            // another request.
            read_body_limited(response.into_body(), max_body_bytes, arriving)
                .await
                .map_err(Failure::Final)?;
            if keep_alive {
                release_h1(entry, sender, line);
            }
            Ok(status)
        }
        Conn::H2 {
            mut sender,
            line,
            mut claim,
            replaces_shared,
        } => {
            arriving.sent_on(&line);
            let request = target
                .request(Protocol::Http2, headers)
                .map_err(Failure::Final)?;
            let response = match sender.send_request(request).await {
                Ok(response) => response,
                Err(err) => {
                    if let Some(claim) = &claim {
                        claim.forget();
                    }
                    return Err(Failure::BeforeHead(http_error(&err)));
                }
            };
            attempt.clear();
            let status = response.status().as_u16();
            arriving.head(status, response.headers());
            if replaces_shared {
                tracing::debug!(
                    host = %target.key.host,
                    "wasi_http: a connection opened for one request answered and is now the shared one"
                );
                claim = Some(take_over_h2(entry, &sender, &line));
            }
            // Giving the body up early (the size limit, a timeout dropping this
            // future) resets only this stream; the connection carries on.
            if let Err(err) =
                read_body_limited(response.into_body(), max_body_bytes, arriving).await
            {
                if sender.is_closed() {
                    if let Some(claim) = &claim {
                        claim.forget();
                    }
                }
                return Err(Failure::Final(err));
            }
            Ok(status)
        }
    }
}

fn connection_says_close(value: &hyper::header::HeaderValue) -> bool {
    value
        .to_str()
        .map(|text| {
            text.split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("close"))
        })
        .unwrap_or(false)
}

/// The body, every piece of it into `arriving`.
async fn read_body_limited(
    mut body: Incoming,
    max_bytes: usize,
    arriving: &Arriving,
) -> Result<(), WasiHttpError> {
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|err| http_error(&err))?;
        if let Some(chunk) = frame.data_ref() {
            arriving.piece(chunk, max_bytes)?;
        }
    }
    Ok(())
}

/// hyper's own message names the failure and its source says why; both go in
/// the error so a report shows the cause.
fn http_error(err: &hyper::Error) -> WasiHttpError {
    let mut text = err.to_string();
    let mut source = std::error::Error::source(err);
    while let Some(inner) = source {
        text.push_str(": ");
        text.push_str(&inner.to_string());
        source = inner.source();
    }
    WasiHttpError::Http(text)
}

/// Several requests can wait on one handshake, and each gets its own error.
fn clone_error(err: &WasiHttpError) -> WasiHttpError {
    fn copy(err: &std::io::Error) -> std::io::Error {
        std::io::Error::new(err.kind(), err.to_string())
    }
    match err {
        WasiHttpError::InvalidUrl(message) => WasiHttpError::InvalidUrl(message.clone()),
        WasiHttpError::Dns { host, source } => WasiHttpError::Dns {
            host: host.clone(),
            source: copy(source),
        },
        WasiHttpError::NoAddress(host) => WasiHttpError::NoAddress(host.clone()),
        WasiHttpError::Connect(source) => WasiHttpError::Connect(copy(source)),
        WasiHttpError::Tls(source) => WasiHttpError::Tls(copy(source)),
        WasiHttpError::Certificate(source) => WasiHttpError::Certificate(copy(source)),
        WasiHttpError::Http(message) => WasiHttpError::Http(message.clone()),
        WasiHttpError::TooLarge(limit) => WasiHttpError::TooLarge(*limit),
        WasiHttpError::Timeout => WasiHttpError::Timeout,
        WasiHttpError::TooSlow => WasiHttpError::TooSlow,
    }
}
