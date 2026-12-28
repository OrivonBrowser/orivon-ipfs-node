// New connections: DNS, TCP, TLS with ALPN, and the HTTP/1.1 or HTTP/2 handshake.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::arriving::Line;
use super::{http_error, Protocol, Sender1, Sender2, Target, WasiHttpError};
use crate::{extra_roots, host_lookup};

/// HTTP/2 flow control. A block is up to 256 KB and a file can be 100 MB, so
/// a stream may hold about 2 MiB in flight and the connection 16 MiB across its
/// streams: no request waits for a window update inside one round trip.
const H2_STREAM_WINDOW: u32 = 2 * 1024 * 1024;
const H2_CONNECTION_WINDOW: u32 = 16 * 1024 * 1024;
/// While a stream is open the connection is pinged after this much silence,
/// and closed when the answer takes longer than the timeout.
const H2_PING_INTERVAL: Duration = Duration::from_secs(5);
const H2_PING_TIMEOUT: Duration = Duration::from_secs(5);

/// A new connection, as the protocol the server chose.
pub(super) enum Fresh {
    H1(Sender1, Line),
    H2(Sender2, Line),
}

/// The addresses of the target's name, as the host gives them (`host_lookup`).
pub(super) async fn addresses(target: &Target) -> Result<Vec<SocketAddr>, WasiHttpError> {
    let host = &target.key.host;
    let addresses = host_lookup::addresses(host)
        .await
        .map_err(|source| WasiHttpError::Dns {
            host: host.clone(),
            source,
        })?;
    if addresses.is_empty() {
        return Err(WasiHttpError::NoAddress(host.clone()));
    }
    Ok(addresses
        .into_iter()
        .map(|ip| SocketAddr::new(ip, target.key.port))
        .collect())
}

/// `addresses`, then a connection to one of them; `addresses_known` is called between the two.
pub(super) async fn establish(
    target: &Target,
    addresses_known: &(dyn Fn() + Sync),
) -> Result<Fresh, WasiHttpError> {
    let addresses = addresses(target).await?;
    addresses_known();
    connect(target, &addresses).await
}

/// TCP, TLS (when asked for) and the HTTP handshake. Every address is tried, in order.
pub(super) async fn connect(
    target: &Target,
    addresses: &[SocketAddr],
) -> Result<Fresh, WasiHttpError> {
    let host = &target.key.host;
    let port = target.key.port;
    let started = Instant::now();
    let mut last_error = None;
    let mut connected = None;
    for addr in addresses {
        match TcpStream::connect(addr).await {
            Ok(stream) => {
                connected = Some(stream);
                break;
            }
            Err(err) => last_error = Some(err),
        }
    }
    let tcp = match connected {
        Some(tcp) => tcp,
        None => {
            return Err(match last_error {
                Some(err) => WasiHttpError::Connect(err),
                None => WasiHttpError::NoAddress(host.clone()),
            })
        }
    };
    // Small writes (a request head, HTTP/2 control frames) go out at once.
    let _ = tcp.set_nodelay(true);
    let connect_ms = started.elapsed().as_millis() as u64;

    // Read before the configuration it goes with: roots installed in between make the connection
    // one that is not kept, never one that is trusted for the wrong ones.
    let line = Line::new(extra_roots::in_force());
    let Some(server_name) = target.server_name.clone() else {
        let sender = handshake_h1(TokioIo::new(tcp)).await?;
        tracing::info!(
            host = %host,
            port,
            protocol = Protocol::Http1.name(),
            connect_ms,
            tls_ms = 0u64,
            "wasi_http: new connection"
        );
        return Ok(Fresh::H1(sender, line));
    };

    let tls_started = Instant::now();
    let stream = TlsConnector::from(extra_roots::client_config())
        .connect(server_name, tcp)
        .await
        .map_err(|err| {
            if extra_roots::is_certificate_refusal(&err) {
                extra_roots::note_refusal();
                WasiHttpError::Certificate(err)
            } else {
                WasiHttpError::Tls(err)
            }
        })?;
    let tls_ms = tls_started.elapsed().as_millis() as u64;
    let protocol = if stream.get_ref().1.alpn_protocol() == Some(&b"h2"[..]) {
        Protocol::Http2
    } else {
        Protocol::Http1
    };
    let fresh = match protocol {
        Protocol::Http2 => Fresh::H2(handshake_h2(TokioIo::new(stream)).await?, line),
        Protocol::Http1 => Fresh::H1(handshake_h1(TokioIo::new(stream)).await?, line),
    };
    tracing::info!(
        host = %host,
        port,
        protocol = protocol.name(),
        connect_ms,
        tls_ms,
        "wasi_http: new connection"
    );
    Ok(fresh)
}

async fn handshake_h1<I>(io: I) -> Result<Sender1, WasiHttpError>
where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let (sender, connection) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|err| http_error(&err))?;
    // The Connection<T, B> driver future is Send (TokioIo<TlsStream<TcpStream>>
    // and Empty<Bytes> both are), so tokio::spawn accepts it even though this
    // whole program runs a `current_thread` runtime on one OS thread -- that
    // flavor still executes ordinary spawned tasks, it just never creates a
    // second worker thread for them. The driver ends when the connection
    // closes or the last sender is dropped.
    tokio::spawn(async move {
        if let Err(err) = connection.await {
            tracing::debug!(error = %err, "wasi_http: connection driver ended");
        }
    });
    Ok(sender)
}

async fn handshake_h2<I>(io: I) -> Result<Sender2, WasiHttpError>
where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let mut builder = hyper::client::conn::http2::Builder::new(TokioExecutor::new());
    builder
        .timer(TokioTimer::new())
        .initial_stream_window_size(H2_STREAM_WINDOW)
        .initial_connection_window_size(H2_CONNECTION_WINDOW)
        .keep_alive_interval(H2_PING_INTERVAL)
        .keep_alive_timeout(H2_PING_TIMEOUT)
        .keep_alive_while_idle(false);
    let (sender, connection) = builder
        .handshake(io)
        .await
        .map_err(|err| http_error(&err))?;
    tokio::spawn(async move {
        if let Err(err) = connection.await {
            tracing::debug!(error = %err, "wasi_http: connection driver ended");
        }
    });
    Ok(sender)
}
