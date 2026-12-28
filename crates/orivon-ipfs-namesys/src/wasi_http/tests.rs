// Tests of the client against local servers: plain HTTP/1.1, and TLS with HTTP/2 or HTTP/1.1.

use super::pool::lock;
use super::*;
use crate::extra_roots::TEST_ROOTS;
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::io::{Read, Write};
use std::net::TcpListener;

fn serve_once(response: Vec<u8>) -> (String, std::thread::JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0u8; 4096];
        let n = stream.read(&mut request).unwrap();
        let _ = stream.write_all(&response);
        String::from_utf8_lossy(&request[..n]).to_string()
    });
    (format!("http://{addr}"), handle)
}

fn http_response(status: &str, extra: &str, body: &[u8]) -> Vec<u8> {
    let mut out = format!(
        "HTTP/1.1 {status}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    out
}

const WAIT: Duration = Duration::from_secs(5);

/// Waits for something another thread or task does, as long as a loaded machine could take for it:
/// the test is about what happens, never how soon.
async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !condition() {
        assert!(Instant::now() < deadline, "gave up waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn plaintext_get_sends_the_headers_and_returns_status_headers_and_body() {
    let (base, server) = serve_once(http_response("200 OK", "X-Seen: yes\r\n", b"hello"));

    let response = get_allow_plaintext(
        &format!("{base}/ipfs/abc?format=raw"),
        &[("accept", "application/vnd.ipld.raw")],
        WAIT,
        1024,
    )
    .await
    .unwrap();

    assert_eq!(response.status, 200);
    assert_eq!(response.header_str("x-seen"), Some("yes"));
    assert_eq!(response.body, b"hello");
    let request = server.join().unwrap().to_ascii_lowercase();
    assert!(
        request.starts_with("get /ipfs/abc?format=raw http/1.1"),
        "{request}"
    );
    assert!(
        request.contains("accept: application/vnd.ipld.raw"),
        "{request}"
    );
    assert!(
        request.contains(&format!("host: {}", base.trim_start_matches("http://"))),
        "{request}"
    );
}

#[tokio::test]
async fn the_https_only_entry_point_refuses_plaintext() {
    let (base, _server) = serve_once(http_response("200 OK", "", b"x"));

    let err = get(&format!("{base}/"), &[], WAIT, 1024).await.unwrap_err();

    assert!(matches!(err, WasiHttpError::InvalidUrl(_)), "{err}");
}

#[tokio::test]
async fn a_redirect_is_returned_not_followed() {
    let (base, _server) = serve_once(http_response(
        "302 Found",
        "Location: http://127.0.0.1:1/elsewhere\r\n",
        b"",
    ));

    let response = get_allow_plaintext(&format!("{base}/"), &[], WAIT, 1024)
        .await
        .unwrap();

    assert_eq!(response.status, 302);
    assert!(response.body.is_empty());
}

#[tokio::test]
async fn a_body_over_the_limit_is_an_error() {
    let (base, _server) = serve_once(http_response("200 OK", "", &[7u8; 2048]));

    let err = get_allow_plaintext(&format!("{base}/"), &[], WAIT, 1024)
        .await
        .unwrap_err();

    assert!(matches!(err, WasiHttpError::TooLarge(1024)), "{err}");
}

#[tokio::test]
async fn a_silent_server_times_out() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let _held = std::thread::spawn(move || {
        let (_stream, _) = listener.accept().unwrap();
        std::thread::sleep(Duration::from_secs(2));
    });

    let err = get_allow_plaintext(
        &format!("http://{addr}/"),
        &[],
        Duration::from_millis(200),
        1024,
    )
    .await
    .unwrap_err();

    assert!(matches!(err, WasiHttpError::Timeout), "{err}");
}

// -- Kept connections over plain HTTP/1.1 --------------------------------

use std::sync::atomic::{AtomicUsize, Ordering};

/// What a scripted server does with a request.
enum Step {
    Answer,
    AnswerThenClose,
    /// Close the connection without answering.
    Hang,
    /// Read the request and answer nothing, with the connection open, until the client closes it.
    Silent,
}

struct RawServer {
    base: String,
    accepted: Arc<AtomicUsize>,
    /// Connections the client closed.
    closed: Arc<AtomicUsize>,
}

/// Reads one request head off the stream; false when the client closed.
fn read_head(stream: &mut std::net::TcpStream, pending: &mut Vec<u8>) -> bool {
    loop {
        if let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
            pending.drain(..end + 4);
            return true;
        }
        let mut chunk = [0u8; 1024];
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return false,
            Ok(n) => pending.extend_from_slice(&chunk[..n]),
        }
    }
}

/// A plain server that keeps connections open. `behaviour(connection,
/// request)` says what each request, counted per connection, gets.
fn raw_server(behaviour: fn(usize, usize) -> Step) -> RawServer {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let closed = Arc::new(AtomicUsize::new(0));
    let (count, closes) = (accepted.clone(), closed.clone());
    std::thread::spawn(move || {
        while let Ok((mut stream, _)) = listener.accept() {
            let connection = count.fetch_add(1, Ordering::SeqCst);
            let closes = closes.clone();
            std::thread::spawn(move || {
                let mut pending = Vec::new();
                for request in 0.. {
                    if !read_head(&mut stream, &mut pending) {
                        closes.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                    let step = behaviour(connection, request);
                    if matches!(step, Step::Hang) {
                        return;
                    }
                    if matches!(step, Step::Silent) {
                        while read_head(&mut stream, &mut pending) {}
                        closes.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
                    if matches!(step, Step::AnswerThenClose) {
                        return;
                    }
                }
            });
        }
    });
    RawServer {
        base: format!("http://{addr}"),
        accepted,
        closed,
    }
}

fn accepted(server: &RawServer) -> usize {
    server.accepted.load(Ordering::SeqCst)
}

fn closed_by_client(server: &RawServer) -> usize {
    server.closed.load(Ordering::SeqCst)
}

async fn plain_get(url: &str) -> Result<WasiHttpResponse, WasiHttpError> {
    get_allow_plaintext(url, &[], WAIT, 1024).await
}

#[tokio::test]
async fn five_requests_in_sequence_share_one_http1_connection() {
    let server = raw_server(|_, _| Step::Answer);

    for _ in 0..5 {
        let response = plain_get(&format!("{}/x", server.base)).await.unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"ok");
    }

    assert_eq!(accepted(&server), 1);
}

#[tokio::test]
async fn eight_requests_at_once_then_eight_more_open_no_new_connection() {
    let server = raw_server(|_, _| Step::Answer);
    let url = format!("{}/x", server.base);

    let first = futures::future::join_all((0..8).map(|_| plain_get(&url))).await;
    assert!(first.iter().all(|result| result.is_ok()), "{first:?}");
    assert_eq!(accepted(&server), 8);

    let second = futures::future::join_all((0..8).map(|_| plain_get(&url))).await;
    assert!(second.iter().all(|result| result.is_ok()), "{second:?}");
    assert_eq!(accepted(&server), 8);
}

#[tokio::test]
async fn sixteen_requests_at_once_then_sixteen_more_open_no_new_connection() {
    let server = raw_server(|_, _| Step::Answer);
    let url = format!("{}/x", server.base);

    let first = futures::future::join_all((0..16).map(|_| plain_get(&url))).await;
    assert!(first.iter().all(|result| result.is_ok()), "{first:?}");
    assert_eq!(accepted(&server), 16);

    let second = futures::future::join_all((0..16).map(|_| plain_get(&url))).await;
    assert!(second.iter().all(|result| result.is_ok()), "{second:?}");
    assert_eq!(accepted(&server), 16);
}

#[tokio::test]
async fn a_seventeenth_connection_released_is_not_kept() {
    let server = raw_server(|_, _| Step::Answer);
    let url = format!("{}/x", server.base);

    let first = futures::future::join_all((0..17).map(|_| plain_get(&url))).await;
    assert!(first.iter().all(|result| result.is_ok()), "{first:?}");
    assert_eq!(accepted(&server), 17);

    // Sixteen of the seventeen were kept: the next seventeen reuse them and open one.
    let second = futures::future::join_all((0..17).map(|_| plain_get(&url))).await;
    assert!(second.iter().all(|result| result.is_ok()), "{second:?}");
    assert_eq!(accepted(&server), 18);
}

#[tokio::test]
async fn a_connection_the_server_closed_while_idle_is_not_an_error() {
    let server = raw_server(|_, _| Step::AnswerThenClose);
    let url = format!("{}/x", server.base);

    plain_get(&url).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let response = plain_get(&url).await.unwrap();

    assert_eq!(response.body, b"ok");
    assert_eq!(accepted(&server), 2);
}

#[tokio::test]
async fn a_kept_connection_dropped_on_the_next_request_is_retried_once() {
    let server = raw_server(|connection, request| {
        if connection == 0 && request == 1 {
            Step::Hang
        } else {
            Step::Answer
        }
    });
    let url = format!("{}/x", server.base);

    plain_get(&url).await.unwrap();
    let response = plain_get(&url).await.unwrap();

    assert_eq!(response.body, b"ok");
    assert_eq!(accepted(&server), 2);
}

#[tokio::test]
async fn a_request_on_a_new_connection_is_not_retried() {
    let server = raw_server(|_, _| Step::Hang);

    let err = plain_get(&format!("{}/x", server.base)).await.unwrap_err();

    assert!(matches!(err, WasiHttpError::Http(_)), "{err}");
    assert_eq!(accepted(&server), 1);
}

// -- TLS, HTTP/2 and the shared handshake --------------------------------

use http_body_util::Full;
use hyper::service::service_fn;
use hyper::Response;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;

/// A server certificate for 127.0.0.1, which the client under test trusts.
fn tls_acceptor(alpn: &[&[u8]]) -> TlsAcceptor {
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
    lock(&TEST_ROOTS).push(cert.der().clone());
    let key = PrivateKeyDer::try_from(key_pair.serialize_der()).unwrap();
    let mut config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], key)
        .unwrap();
    config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
    TlsAcceptor::from(Arc::new(config))
}

/// `/big` is 8 MiB, `/slow` answers after three seconds, `/hang` never answers, anything else is
/// "ok". The answer says which protocol and authority the request used.
async fn answer(
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let body = match request.uri().path() {
        "/big" => Bytes::from(vec![7u8; 8 * 1024 * 1024]),
        "/slow" => {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Bytes::from_static(b"slow")
        }
        "/hang" => std::future::pending::<Bytes>().await,
        _ => Bytes::from_static(b"ok"),
    };
    let authority = request
        .uri()
        .authority()
        .map(|authority| authority.to_string())
        .unwrap_or_default();
    Ok(Response::builder()
        .header("x-version", format!("{:?}", request.version()))
        .header("x-authority", authority)
        .body(Full::new(body))
        .unwrap())
}

/// `answer`, with the number of the connection the request arrived on, in the
/// order the server accepted them from 0, in `x-connection`.
async fn answer_on(
    connection: usize,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    let mut response = answer(request).await?;
    response
        .headers_mut()
        .insert("x-connection", connection.to_string().parse().unwrap());
    Ok(response)
}

struct TlsServer {
    port: u16,
    accepted: Arc<AtomicUsize>,
}

impl TlsServer {
    fn url(&self, path: &str) -> String {
        format!("https://127.0.0.1:{}{path}", self.port)
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
}

/// Serves `answer` over TLS on `port` (0 picks one), as HTTP/2 or HTTP/1.1.
async fn tls_server(acceptor: TlsAcceptor, h2: bool, port: u16) -> TlsServer {
    tls_server_slow_to_shake_hands(acceptor, h2, port, Duration::ZERO).await
}

/// `tls_server`, which waits `handshake_delay` after it accepts a connection before it starts the
/// TLS handshake: the client's handshake is under way for that long.
async fn tls_server_slow_to_shake_hands(
    acceptor: TlsAcceptor,
    h2: bool,
    port: u16,
    handshake_delay: Duration,
) -> TlsServer {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = accepted.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let connection = count.fetch_add(1, Ordering::SeqCst);
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                tokio::time::sleep(handshake_delay).await;
                let Ok(tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let io = TokioIo::new(tls);
                let service = service_fn(move |request| answer_on(connection, request));
                if h2 {
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(io, service)
                        .await;
                } else {
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(io, service)
                        .await;
                }
            });
        }
    });
    TlsServer { port, accepted }
}

async fn tls_get(url: &str) -> Result<WasiHttpResponse, WasiHttpError> {
    get(url, &[], WAIT, 1024).await
}

#[tokio::test]
async fn sixteen_requests_at_once_share_one_http2_connection() {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;
    let url = server.url("/x");

    let results = futures::future::join_all((0..16).map(|_| tls_get(&url))).await;

    for result in &results {
        let response = result.as_ref().unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"ok");
        assert_eq!(response.header_str("x-version"), Some("HTTP/2.0"));
        assert_eq!(
            response.header_str("x-authority"),
            Some(format!("127.0.0.1:{}", server.port).as_str())
        );
    }
    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn later_http2_requests_reuse_the_same_connection() {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;

    for _ in 0..5 {
        tls_get(&server.url("/x")).await.unwrap();
    }

    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn an_http2_body_of_eight_mib_arrives_whole_and_the_limit_still_applies() {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;

    let whole = get(&server.url("/big"), &[], WAIT, 16 * 1024 * 1024)
        .await
        .unwrap();
    assert_eq!(whole.body.len(), 8 * 1024 * 1024);
    assert!(whole.body.iter().all(|byte| *byte == 7));

    let err = get(&server.url("/big"), &[], WAIT, 1024 * 1024)
        .await
        .unwrap_err();
    assert!(matches!(err, WasiHttpError::TooLarge(1048576)), "{err}");

    let next = tls_get(&server.url("/x")).await.unwrap();
    assert_eq!(next.body, b"ok");
    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn an_http2_request_that_times_out_before_its_head_retires_the_connection_and_leaves_the_requests_on_it_going(
) {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;
    tls_get(&server.url("/x")).await.unwrap();
    let running = tokio::spawn({
        let url = server.url("/slow");
        async move { get(&url, &[], Duration::from_secs(60), 1024).await }
    });
    // The request is on the shared connection before the one that times out is.
    wait_until("the slow request to reach the connection", || {
        pool::kept_total() == 0
    })
    .await;

    let err = get(&server.url("/hang"), &[], Duration::from_millis(300), 1024)
        .await
        .unwrap_err();
    assert!(matches!(err, WasiHttpError::Timeout), "{err}");

    let next = tls_get(&server.url("/x")).await.unwrap();
    assert_eq!(next.body, b"ok");
    assert_eq!(
        connection_of(&next),
        Some("1"),
        "a new connection served it"
    );
    let finished = running.await.unwrap().unwrap();
    assert_eq!(finished.body, b"slow");
    assert_eq!(
        connection_of(&finished),
        Some("0"),
        "the request already on the connection went on"
    );
    assert_eq!(server.accepted(), 2);
}

#[tokio::test]
async fn a_failed_handshake_errors_every_waiter_and_the_next_request_tries_again() {
    let port = {
        let probe = TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let url = format!("https://127.0.0.1:{port}/x");
    // A listener that closes every connection at once, so that the TLS handshake fails and the
    // listener counts the handshakes tried.
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port))
        .await
        .unwrap();
    let tried = Arc::new(AtomicUsize::new(0));
    let refusing = tokio::spawn({
        let tried = tried.clone();
        async move {
            while let Ok((tcp, _)) = listener.accept().await {
                tried.fetch_add(1, Ordering::SeqCst);
                drop(tcp);
            }
        }
    });

    let results = futures::future::join_all((0..4).map(|_| tls_get(&url))).await;

    for result in &results {
        assert!(matches!(result, Err(WasiHttpError::Tls(_))), "{result:?}");
    }
    assert_eq!(
        tried.load(Ordering::SeqCst),
        1,
        "the failure of the one handshake reached the other three: they tried none of their own"
    );
    refusing.abort();
    let _ = refusing.await;

    let server = tls_server(tls_acceptor(&[b"h2"]), true, port).await;
    let response = tls_get(&url).await.unwrap();
    assert_eq!(response.body, b"ok");
    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn a_tls_host_speaking_only_http1_gets_the_connections_it_needs_and_keeps_them() {
    let server = tls_server(tls_acceptor(&[b"http/1.1"]), false, 0).await;
    let url = server.url("/x");

    let first = futures::future::join_all((0..8).map(|_| tls_get(&url))).await;
    for result in &first {
        let response = result.as_ref().unwrap();
        assert_eq!(response.body, b"ok");
        assert_eq!(response.header_str("x-version"), Some("HTTP/1.1"));
    }
    assert_eq!(server.accepted(), 8);

    let second = futures::future::join_all((0..8).map(|_| tls_get(&url))).await;
    assert!(second.iter().all(|result| result.is_ok()), "{second:?}");
    assert_eq!(server.accepted(), 8);
}

/// A server that completes TLS and then neither reads nor writes. The pings notice it after the ping
/// interval plus the ping timeout (about ten seconds): the request's own limit is far past that, so
/// the error being the connection's, not the limit's, says the pings ended it.
#[tokio::test]
async fn a_silent_http2_server_is_noticed_by_the_keep_alive_pings() {
    let acceptor = tls_acceptor(&[b"h2"]);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let _held = acceptor.accept(tcp).await.unwrap();
        std::future::pending::<()>().await;
    });

    let err = get(
        &format!("https://127.0.0.1:{port}/x"),
        &[],
        Duration::from_secs(60),
        1024,
    )
    .await
    .unwrap_err();

    assert!(matches!(err, WasiHttpError::Http(_)), "{err}");
}

// -- A request on a connection of its own --------------------------------

async fn get_on_new_connection(
    url: &str,
    timeout: Duration,
) -> Result<WasiHttpResponse, WasiHttpError> {
    get_allow_plaintext_on_new_connection(url, &[], timeout, 1024).await
}

fn connection_of(response: &WasiHttpResponse) -> Option<&str> {
    response.header_str("x-connection")
}

#[tokio::test]
async fn over_http2_a_request_on_a_new_connection_opens_one_and_the_next_request_uses_it() {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;
    let first = tls_get(&server.url("/x")).await.unwrap();
    assert_eq!(connection_of(&first), Some("0"));
    assert_eq!(server.accepted(), 1);
    // A request is still running on the pooled connection when the new one answers.
    let running = tokio::spawn({
        let url = server.url("/slow");
        async move { get(&url, &[], WAIT, 1024).await }
    });
    tokio::time::sleep(Duration::from_millis(200)).await;

    let second = get_on_new_connection(&server.url("/x"), WAIT)
        .await
        .unwrap();

    assert_eq!(second.body, b"ok");
    assert_eq!(connection_of(&second), Some("1"));
    assert_eq!(second.header_str("x-version"), Some("HTTP/2.0"));
    assert_eq!(server.accepted(), 2);
    for _ in 0..3 {
        let next = tls_get(&server.url("/x")).await.unwrap();
        assert_eq!(
            connection_of(&next),
            Some("1"),
            "the new connection is the shared one"
        );
    }
    assert_eq!(server.accepted(), 2);
    let finished = running.await.unwrap().unwrap();
    assert_eq!(finished.body, b"slow");
    assert_eq!(
        connection_of(&finished),
        Some("0"),
        "the replaced connection finished the request running on it"
    );
}

#[tokio::test]
async fn a_new_connection_that_gives_up_before_its_answer_leaves_the_shared_one_in_place() {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;
    tls_get(&server.url("/x")).await.unwrap();

    let err = get_on_new_connection(&server.url("/slow"), Duration::from_millis(300))
        .await
        .unwrap_err();
    assert!(matches!(err, WasiHttpError::Timeout), "{err}");

    let next = tls_get(&server.url("/x")).await.unwrap();
    assert_eq!(connection_of(&next), Some("0"));
    assert_eq!(server.accepted(), 2);
}

#[tokio::test]
async fn a_new_connection_is_opened_when_nothing_is_pooled_and_then_serves_the_key() {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;

    let first = get_on_new_connection(&server.url("/x"), WAIT)
        .await
        .unwrap();
    let next = tls_get(&server.url("/x")).await.unwrap();

    assert_eq!(connection_of(&first), Some("0"));
    assert_eq!(connection_of(&next), Some("0"));
    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn over_http1_a_request_on_a_new_connection_opens_one_and_it_joins_the_idle_set() {
    let server = raw_server(|_, _| Step::Answer);
    let url = format!("{}/x", server.base);
    plain_get(&url).await.unwrap();
    assert_eq!(accepted(&server), 1);

    let response = get_on_new_connection(&url, WAIT).await.unwrap();

    assert_eq!(response.body, b"ok");
    assert_eq!(accepted(&server), 2, "the idle connection was not taken");
    let both = futures::future::join_all((0..2).map(|_| plain_get(&url))).await;
    assert!(both.iter().all(|result| result.is_ok()), "{both:?}");
    assert_eq!(
        accepted(&server),
        2,
        "both connections are idle and serve two requests"
    );
}

#[tokio::test]
async fn a_new_connection_that_fails_is_an_error_and_is_not_retried() {
    let server = raw_server(|connection, _| {
        if connection == 1 {
            Step::Hang
        } else {
            Step::Answer
        }
    });
    let url = format!("{}/x", server.base);
    plain_get(&url).await.unwrap();

    let err = get_on_new_connection(&url, WAIT).await.unwrap_err();

    assert!(matches!(err, WasiHttpError::Http(_)), "{err}");
    assert_eq!(accepted(&server), 2);
}

// -- A connection opened ahead of its first request ---------------------------------------------

/// A preconnect with a limit no test reaches.
async fn preconnect_to(url: &str) -> Result<(), WasiHttpError> {
    preconnect(url, WAIT).await
}

fn key_of(url: &str) -> PoolKey {
    Target::parse(url, false).unwrap().key
}

fn kept_by(url: &str) -> pool::KeyState {
    pool::key_state(&pool_entry(&key_of(url)))
}

/// A server that completes the TCP connection and then stays silent until `release` is sent, so a
/// TLS handshake with it never finishes. Returns its port and the thread, which ends on the release.
fn stalled_tls_server() -> (
    u16,
    std::sync::mpsc::Sender<()>,
    std::thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let held = std::thread::spawn(move || {
        let (_stream, _) = listener.accept().unwrap();
        let _ = released.recv();
    });
    (port, release, held)
}

#[tokio::test]
async fn over_http2_a_preconnect_then_a_get_use_one_connection() {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;

    preconnect_to(&server.url("/")).await.unwrap();
    assert_eq!(server.accepted(), 1);
    let response = tls_get(&server.url("/x")).await.unwrap();

    assert_eq!(response.body, b"ok");
    assert_eq!(response.header_str("x-version"), Some("HTTP/2.0"));
    assert_eq!(connection_of(&response), Some("0"));
    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn over_http1_a_preconnect_then_a_get_use_one_connection() {
    let server = tls_server(tls_acceptor(&[b"http/1.1"]), false, 0).await;

    preconnect_to(&server.url("/")).await.unwrap();
    assert_eq!(server.accepted(), 1);
    let response = tls_get(&server.url("/x")).await.unwrap();

    assert_eq!(response.body, b"ok");
    assert_eq!(response.header_str("x-version"), Some("HTTP/1.1"));
    assert_eq!(connection_of(&response), Some("0"));
    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn a_preconnect_sends_no_request() {
    let seen = Arc::new(AtomicUsize::new(0));
    // A server that counts the requests that reach it.
    let counting = {
        let acceptor = tls_acceptor(&[b"h2"]);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let counted = seen.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let (acceptor, counted) = (acceptor.clone(), counted.clone());
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let service = service_fn(move |request| {
                        counted.fetch_add(1, Ordering::SeqCst);
                        answer_on(0, request)
                    });
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(tls), service)
                        .await;
                });
            }
        });
        port
    };

    preconnect_to(&format!("https://127.0.0.1:{counting}/"))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(
        seen.load(Ordering::SeqCst),
        0,
        "the connection is open and nothing was asked on it"
    );
}

#[tokio::test]
async fn a_second_preconnect_and_one_on_a_key_a_request_opened_open_no_connection() {
    for h2 in [true, false] {
        let alpn: &[&[u8]] = if h2 { &[b"h2"] } else { &[b"http/1.1"] };
        let server = tls_server(tls_acceptor(alpn), h2, 0).await;

        preconnect_to(&server.url("/")).await.unwrap();
        preconnect_to(&server.url("/")).await.unwrap();
        assert_eq!(server.accepted(), 1, "h2 {h2}: twice");

        let other = tls_server(tls_acceptor(alpn), h2, 0).await;
        tls_get(&other.url("/x")).await.unwrap();
        preconnect_to(&other.url("/")).await.unwrap();
        assert_eq!(other.accepted(), 1, "h2 {h2}: after a request");

        let url = server.url("/");
        let together = futures::future::join_all((0..4).map(|_| preconnect_to(&url))).await;
        assert!(together.iter().all(|result| result.is_ok()));
        assert_eq!(server.accepted(), 1, "h2 {h2}: four at once");
    }
}

#[tokio::test]
async fn four_preconnects_at_once_to_a_new_key_open_one_connection() {
    for h2 in [true, false] {
        let alpn: &[&[u8]] = if h2 { &[b"h2"] } else { &[b"http/1.1"] };
        let server = tls_server(tls_acceptor(alpn), h2, 0).await;

        let url = server.url("/");
        let results = futures::future::join_all((0..4).map(|_| preconnect_to(&url))).await;

        assert!(
            results.iter().all(|result| result.is_ok()),
            "h2 {h2}: {results:?}"
        );
        assert_eq!(server.accepted(), 1, "h2 {h2}");
        let response = tls_get(&server.url("/x")).await.unwrap();
        assert_eq!(connection_of(&response), Some("0"));
        assert_eq!(server.accepted(), 1, "h2 {h2}: and the request uses it");
    }
}

#[tokio::test]
async fn a_get_that_starts_while_a_preconnect_is_in_its_handshake_joins_it() {
    for h2 in [true, false] {
        let alpn: &[&[u8]] = if h2 { &[b"h2"] } else { &[b"http/1.1"] };
        let server =
            tls_server_slow_to_shake_hands(tls_acceptor(alpn), h2, 0, Duration::from_millis(600))
                .await;
        let url = server.url("/x");
        let started = tokio::spawn({
            let url = url.clone();
            async move { preconnect_to(&url).await }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(server.accepted(), 1, "h2 {h2}: the handshake is under way");
        assert!(kept_by(&url).connecting, "h2 {h2}");

        let response = tls_get(&url).await.unwrap();

        assert_eq!(response.body, b"ok", "h2 {h2}");
        assert_eq!(connection_of(&response), Some("0"), "h2 {h2}");
        assert_eq!(server.accepted(), 1, "h2 {h2}: one connection for both");
        started.await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn a_get_waiting_on_a_preconnect_that_times_out_leads_the_handshake_and_is_answered() {
    let server =
        tls_server_slow_to_shake_hands(tls_acceptor(&[b"h2"]), true, 0, Duration::from_millis(500))
            .await;
    let url = server.url("/x");
    let started = tokio::spawn({
        let url = url.clone();
        async move { preconnect(&url, Duration::from_millis(250)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let response = tls_get(&url).await.unwrap();

    assert_eq!(response.body, b"ok");
    assert!(matches!(
        started.await.unwrap(),
        Err(WasiHttpError::Timeout)
    ));
    assert!(!kept_by(&url).connecting);
}

#[tokio::test]
async fn a_preconnect_to_a_port_nothing_listens_on_fails_and_a_get_once_a_server_is_there_is_answered(
) {
    let port = {
        let probe = TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let url = format!("https://127.0.0.1:{port}/x");
    pool::mark_h1_only(&pool_entry(&key_of(&url)), true);

    let err = preconnect_to(&url).await.unwrap_err();

    assert!(matches!(err, WasiHttpError::Connect(_)), "{err}");
    let state = kept_by(&url);
    assert!(!state.connecting, "nothing is left waiting for a handshake");
    assert!(state.h1_only, "what the key had learned is left as it was");
    assert!(!state.holds_a_connection);
    let server = tls_server(tls_acceptor(&[b"h2"]), true, port).await;
    let response = tls_get(&url).await.unwrap();
    assert_eq!(response.body, b"ok");
    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn a_preconnect_that_times_out_inside_its_handshake_fails_and_a_get_once_a_server_is_there_is_answered(
) {
    let (port, release, held) = stalled_tls_server();
    let url = format!("https://127.0.0.1:{port}/x");

    let started = Instant::now();
    let err = preconnect(&url, Duration::from_millis(300))
        .await
        .unwrap_err();

    assert!(matches!(err, WasiHttpError::Timeout), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    let state = kept_by(&url);
    assert!(!state.connecting, "nothing is left waiting for a handshake");
    assert!(!state.h1_only && !state.holds_a_connection);
    release.send(()).unwrap();
    held.join().unwrap();
    let server = tls_server(tls_acceptor(&[b"h2"]), true, port).await;
    let response = tls_get(&url).await.unwrap();
    assert_eq!(response.body, b"ok");
    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn a_preconnect_to_plain_http_is_refused_as_get_refuses_it() {
    let server = raw_server(|_, _| Step::Answer);

    let err = preconnect_to(&format!("{}/", server.base))
        .await
        .unwrap_err();

    assert!(matches!(err, WasiHttpError::InvalidUrl(_)), "{err}");
    assert_eq!(accepted(&server), 0);
}

#[tokio::test]
async fn a_preconnected_connection_left_longer_than_the_idle_limit_is_not_used() {
    for h2 in [true, false] {
        let alpn: &[&[u8]] = if h2 { &[b"h2"] } else { &[b"http/1.1"] };
        let server = tls_server(tls_acceptor(alpn), h2, 0).await;
        let url = server.url("/x");
        preconnect_to(&url).await.unwrap();
        assert_eq!(server.accepted(), 1);
        // The clock is not moved: the connection's age is, by a little more than the limit.
        pool::age_kept_connections(
            &pool_entry(&key_of(&url)),
            pool::IDLE_LIMIT + Duration::from_secs(1),
        );

        let response = tls_get(&url).await.unwrap();

        assert_eq!(response.body, b"ok", "h2 {h2}");
        assert_eq!(
            connection_of(&response),
            Some("1"),
            "h2 {h2}: a new connection served it"
        );
        assert_eq!(server.accepted(), 2, "h2 {h2}");
    }
}

#[tokio::test]
async fn a_preconnect_on_a_key_whose_connection_is_too_old_opens_a_new_one() {
    for h2 in [true, false] {
        let alpn: &[&[u8]] = if h2 { &[b"h2"] } else { &[b"http/1.1"] };
        let server = tls_server(tls_acceptor(alpn), h2, 0).await;
        let url = server.url("/x");
        preconnect_to(&url).await.unwrap();
        pool::age_kept_connections(
            &pool_entry(&key_of(&url)),
            pool::IDLE_LIMIT + Duration::from_secs(1),
        );

        preconnect_to(&url).await.unwrap();
        let response = tls_get(&url).await.unwrap();

        assert_eq!(connection_of(&response), Some("1"), "h2 {h2}");
        assert_eq!(server.accepted(), 2, "h2 {h2}");
    }
}

// -- A request is late when it is silent, never because its body is large or the line slow --------

/// What a server that writes its answer in pieces does after the last piece it was told to send.
#[derive(Clone, Copy)]
enum AfterPieces {
    /// The body ends complete.
    Complete,
    /// Nothing more is sent, and the connection stays open.
    Stall,
    /// More pieces, at the same pace, until the client goes away.
    Forever,
}

/// A plain HTTP/1.1 server for one request: after `head_after` it sends the response head, then
/// `pieces` pieces of eight bytes with `pause` before each, then what `after` says.
fn pieces_server(
    head_after: Duration,
    pieces: usize,
    pause: Duration,
    after: AfterPieces,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request).unwrap();
        std::thread::sleep(head_after);
        // The length the head promises: what is sent, and for the other two, more.
        let promised = match after {
            AfterPieces::Complete => pieces * 8,
            AfterPieces::Stall | AfterPieces::Forever => 1 << 20,
        };
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {promised}\r\n\r\n");
        if stream.write_all(head.as_bytes()).is_err() {
            return;
        }
        for _ in 0..pieces {
            std::thread::sleep(pause);
            if stream.write_all(b"12345678").is_err() {
                return;
            }
        }
        match after {
            AfterPieces::Complete => {}
            AfterPieces::Stall => std::thread::sleep(Duration::from_secs(4)),
            AfterPieces::Forever => {
                while {
                    std::thread::sleep(pause);
                    stream.write_all(b"12345678").is_ok()
                } {}
            }
        }
    });
    format!("http://{addr}/piece")
}

fn silence_options(max_silence: Duration, ceiling: Duration) -> GetOptions {
    GetOptions {
        max_silence: Some(max_silence),
        ..GetOptions::new(ceiling)
    }
}

/// A plain HTTP/1.1 server for one request that sends nothing until it is told to: one `release` lets
/// the response head out, and one more each of `pieces` pieces of eight bytes. Dropping `release`
/// ends it.
fn gated_pieces_server(pieces: usize) -> (String, std::sync::mpsc::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (release, released) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request).unwrap();
        if released.recv().is_err() {
            return;
        }
        let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", pieces * 8);
        if stream.write_all(head.as_bytes()).is_err() {
            return;
        }
        for _ in 0..pieces {
            if released.recv().is_err() || stream.write_all(b"12345678").is_err() {
                return;
            }
        }
    });
    (format!("http://{addr}/piece"), release)
}

/// A request that runs with `mark`, which `step` releases move: each `step` is let out and the mark
/// is waited on until it has moved that many times, so that no two pieces of the answer arrive
/// together and the count of movements is exact.
async fn count_movements_one_release_at_a_time(
    mark: &ProgressMark,
    steps: usize,
    mut release: impl FnMut(),
) {
    for step in 1..=steps {
        release();
        wait_until("the mark to move", || mark.touches() >= step).await;
    }
}

#[tokio::test]
async fn the_mark_moves_at_the_head_and_at_each_piece_of_a_body_written_in_pieces() {
    let (url, release) = gated_pieces_server(3);
    let mark = ProgressMark::new();
    let request = tokio::spawn({
        let (url, mark) = (url.clone(), mark.clone());
        async move {
            get_allow_plaintext_with(
                &url,
                &[],
                1024,
                GetOptions {
                    progress: Some(mark),
                    ..GetOptions::new(Duration::from_secs(60))
                },
            )
            .await
        }
    });

    count_movements_one_release_at_a_time(&mark, 4, || release.send(()).unwrap()).await;
    let response = request.await.unwrap().unwrap();

    assert_eq!(response.body.len(), 24);
    assert_eq!(mark.touches(), 4, "the head, then each of the three pieces");
}

#[tokio::test]
async fn over_http2_the_mark_moves_at_the_head_and_at_each_piece_of_a_body_written_in_pieces() {
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let server = tls_pieces_server(
        tls_acceptor(&[b"h2"]),
        3,
        Duration::ZERO,
        false,
        Some(gate.clone()),
    )
    .await;
    let mark = ProgressMark::new();
    let request = tokio::spawn({
        let (url, mark) = (server.url("/piece"), mark.clone());
        async move {
            get_allow_plaintext_with(
                &url,
                &[],
                1024,
                GetOptions {
                    progress: Some(mark),
                    ..GetOptions::new(Duration::from_secs(60))
                },
            )
            .await
        }
    });

    count_movements_one_release_at_a_time(&mark, 4, || gate.add_permits(1)).await;
    let response = request.await.unwrap().unwrap();

    assert_eq!(response.header_str("x-version"), Some("HTTP/2.0"));
    assert_eq!(response.body.len(), 15);
    assert_eq!(mark.touches(), 4, "the head, then each of the three pieces");
}

#[tokio::test]
async fn a_response_silent_past_the_limit_is_an_error_when_the_head_never_comes() {
    // The server sends its head only when released, and nothing releases it: the limit ended the
    // call while the head was still to come.
    let (url, release) = gated_pieces_server(1);

    let started = Instant::now();
    let err = get_allow_plaintext_with(
        &url,
        &[],
        1024,
        silence_options(Duration::from_millis(300), Duration::from_secs(60)),
    )
    .await
    .unwrap_err();

    assert!(matches!(err, WasiHttpError::Timeout), "{err}");
    assert!(
        started.elapsed() >= Duration::from_millis(280),
        "the call ended before the limit: {:?}",
        started.elapsed()
    );
    drop(release);
}

#[tokio::test]
async fn a_response_that_stops_after_some_bytes_is_an_error_after_the_limit() {
    let url = pieces_server(
        Duration::ZERO,
        2,
        Duration::from_millis(100),
        AfterPieces::Stall,
    );

    let started = Instant::now();
    let err = get_allow_plaintext_with(
        &url,
        &[],
        1024,
        silence_options(Duration::from_millis(400), WAIT),
    )
    .await
    .unwrap_err();

    assert!(matches!(err, WasiHttpError::Timeout), "{err}");
    assert!(
        started.elapsed() >= Duration::from_millis(550)
            && started.elapsed() < Duration::from_millis(2000),
        "the limit counts from the last piece, at 200 ms: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn over_http2_a_response_that_stops_after_some_bytes_is_an_error_after_the_limit() {
    let server = tls_pieces_server(
        tls_acceptor(&[b"h2"]),
        2,
        Duration::from_millis(100),
        true,
        None,
    )
    .await;

    let started = Instant::now();
    let err = get_allow_plaintext_with(
        &server.url("/piece"),
        &[],
        1024,
        silence_options(Duration::from_millis(400), WAIT),
    )
    .await
    .unwrap_err();

    assert!(matches!(err, WasiHttpError::Timeout), "{err}");
    assert!(
        started.elapsed() >= Duration::from_millis(550)
            && started.elapsed() < Duration::from_millis(2000),
        "{:?}",
        started.elapsed()
    );
    let next = tls_get(&server.url("/x")).await.unwrap();
    assert_eq!(next.body, b"ok");
    assert_eq!(server.accepted(), 1, "the connection stays in use");
}

#[tokio::test]
async fn a_response_slower_than_the_limit_in_all_but_in_pieces_closer_than_it_is_not_an_error() {
    // Eight pieces 100 ms apart take at least 800 ms: longer than the 500 ms limit in all, while no
    // two pieces are anywhere near 500 ms apart.
    let url = pieces_server(
        Duration::ZERO,
        8,
        Duration::from_millis(100),
        AfterPieces::Complete,
    );

    let started = Instant::now();
    let response = get_allow_plaintext_with(
        &url,
        &[],
        1024,
        silence_options(Duration::from_millis(500), Duration::from_secs(60)),
    )
    .await
    .unwrap();

    assert_eq!(response.body.len(), 64);
    assert!(
        started.elapsed() >= Duration::from_millis(500),
        "the body took longer than the limit in all: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn the_whole_request_limit_still_ends_a_body_that_never_stops() {
    let url = pieces_server(
        Duration::ZERO,
        0,
        Duration::from_millis(100),
        AfterPieces::Forever,
    );

    let started = Instant::now();
    let err = get_allow_plaintext_with(
        &url,
        &[],
        1 << 20,
        silence_options(Duration::from_millis(400), Duration::from_millis(900)),
    )
    .await
    .unwrap_err();

    // Still arriving: it says nothing against the server, as a silence would.
    assert!(matches!(err, WasiHttpError::TooSlow), "{err}");
    assert!(
        started.elapsed() >= Duration::from_millis(850)
            && started.elapsed() < Duration::from_millis(2000),
        "the pieces kept the silence limit from ending it: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn with_no_silence_limit_only_the_whole_request_limit_applies() {
    let url = pieces_server(
        Duration::ZERO,
        2,
        Duration::from_millis(100),
        AfterPieces::Stall,
    );

    let err =
        get_allow_plaintext_with(&url, &[], 1024, GetOptions::new(Duration::from_millis(600)))
            .await
            .unwrap_err();

    assert!(matches!(err, WasiHttpError::Timeout), "{err}");
}

struct PiecesServer {
    port: u16,
    accepted: Arc<AtomicUsize>,
}

impl PiecesServer {
    fn url(&self, path: &str) -> String {
        format!("https://127.0.0.1:{}{path}", self.port)
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
}

/// An HTTP/2 server whose `/piece` sends its head after 200 ms, then `pieces` pieces of five bytes
/// with `pause` before each, and then ends the body, or with `stall` sends nothing more; every
/// other path is "ok". With a `gate` the head and each piece wait for a permit of it instead of
/// the time.
async fn tls_pieces_server(
    acceptor: TlsAcceptor,
    pieces: usize,
    pause: Duration,
    stall: bool,
    gate: Option<Arc<tokio::sync::Semaphore>>,
) -> PiecesServer {
    use hyper::body::Frame;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let count = accepted.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::SeqCst);
            let acceptor = acceptor.clone();
            let gate = gate.clone();
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(tcp).await else {
                    return;
                };
                // What comes before the head and before each piece: the time, or a permit.
                async fn wait_for(gate: &Option<Arc<tokio::sync::Semaphore>>, time: Duration) {
                    match gate {
                        Some(gate) => gate.acquire().await.unwrap().forget(),
                        None => tokio::time::sleep(time).await,
                    }
                }
                let service = service_fn(move |request: Request<Incoming>| {
                    let gate = gate.clone();
                    async move {
                        let body = if request.uri().path() == "/piece" {
                            wait_for(&gate, Duration::from_millis(200)).await;
                            let stream = futures::stream::unfold(0usize, move |sent| {
                                let gate = gate.clone();
                                async move {
                                    if sent == pieces {
                                        if stall {
                                            std::future::pending::<()>().await;
                                        }
                                        return None;
                                    }
                                    wait_for(&gate, pause).await;
                                    Some((
                                        Ok::<_, std::convert::Infallible>(Frame::data(
                                            Bytes::from_static(b"piece"),
                                        )),
                                        sent + 1,
                                    ))
                                }
                            });
                            http_body_util::Either::Left(http_body_util::StreamBody::new(stream))
                        } else {
                            http_body_util::Either::Right(Full::new(Bytes::from_static(b"ok")))
                        };
                        Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .header("x-version", format!("{:?}", request.version()))
                                .body(body)
                                .unwrap(),
                        )
                    }
                });
                let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(tls), service)
                    .await;
            });
        }
    });
    PiecesServer { port, accepted }
}

// -- The pool as a whole: one cap over every host, a sweep, two clocks, a connection not trusted twice -----

fn plain_key_of(url: &str) -> PoolKey {
    Target::parse(url, true).unwrap().key
}

/// The connections kept for the host of `server`.
fn kept_for(server: &RawServer) -> usize {
    pool::kept_in(&plain_key_of(&server.base))
}

#[tokio::test]
async fn connections_kept_for_more_hosts_than_the_cap_never_pass_it_and_the_one_unused_longest_goes(
) {
    let over = 12;
    let servers: Vec<RawServer> = (0..pool::MAX_KEPT_TOTAL + over)
        .map(|_| raw_server(|_, _| Step::Answer))
        .collect();

    for (index, server) in servers.iter().enumerate() {
        plain_get(&format!("{}/x", server.base)).await.unwrap();
        assert!(
            pool::kept_total() <= pool::MAX_KEPT_TOTAL,
            "after the request to host {index}: {} kept",
            pool::kept_total()
        );
    }

    assert_eq!(pool::kept_total(), pool::MAX_KEPT_TOTAL);
    for (index, server) in servers.iter().enumerate() {
        assert_eq!(
            kept_for(server),
            usize::from(index >= over),
            "host {index}: the ones asked first are the ones unused the longest"
        );
    }
    for server in &servers[..over] {
        wait_until("the listener to see a dropped connection closed", || {
            closed_by_client(server) == 1
        })
        .await;
    }
    for server in &servers[over..] {
        assert_eq!(closed_by_client(server), 0, "a kept connection stays open");
    }
}

#[tokio::test]
async fn a_key_keeps_its_own_sixteen_and_a_connection_over_the_cap_takes_the_oldest_of_any_key() {
    let servers: Vec<RawServer> = (0..4).map(|_| raw_server(|_, _| Step::Answer)).collect();
    for server in &servers[..3] {
        let url = format!("{}/x", server.base);
        let burst = futures::future::join_all((0..pool::MAX_IDLE_PER_KEY).map(|_| plain_get(&url)));
        assert!(burst.await.iter().all(|result| result.is_ok()));
        assert_eq!(kept_for(server), pool::MAX_IDLE_PER_KEY);
    }
    assert_eq!(
        pool::kept_total(),
        pool::MAX_KEPT_TOTAL,
        "three keys at their own cap fit"
    );

    plain_get(&format!("{}/x", servers[3].base)).await.unwrap();

    assert_eq!(pool::kept_total(), pool::MAX_KEPT_TOTAL);
    let kept: Vec<usize> = servers.iter().map(kept_for).collect();
    assert_eq!(
        kept,
        [
            pool::MAX_IDLE_PER_KEY - 1,
            pool::MAX_IDLE_PER_KEY,
            pool::MAX_IDLE_PER_KEY,
            1
        ],
        "the first key, asked first, gave up one"
    );
}

#[tokio::test]
async fn an_http2_connection_with_no_request_counts_toward_the_cap_and_one_in_use_does_not() {
    let busy = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;
    let busy_url = busy.url("/hang");
    // A request that never ends, on the key's shared connection.
    let running = tokio::spawn({
        let url = busy_url.clone();
        async move { get(&url, &[], Duration::from_secs(60), 1024).await }
    });
    wait_until("the request to take the connection", || {
        kept_by(&busy_url).holds_a_connection
    })
    .await;
    let servers: Vec<RawServer> = (0..pool::MAX_KEPT_TOTAL)
        .map(|_| raw_server(|_, _| Step::Answer))
        .collect();

    for server in &servers {
        plain_get(&format!("{}/x", server.base)).await.unwrap();
    }
    assert_eq!(
        pool::kept_total(),
        pool::MAX_KEPT_TOTAL,
        "the connection a request runs on is not one of them"
    );
    assert_eq!(kept_for(&servers[0]), 1);

    // The caller gives the request up: the connection has no request on it and is kept.
    running.abort();
    let _ = running.await;

    assert_eq!(pool::kept_total(), pool::MAX_KEPT_TOTAL);
    assert_eq!(pool::kept_in(&key_of(&busy_url)), 1);
    assert_eq!(
        kept_for(&servers[0]),
        0,
        "the connection kept past the cap took the place of the one unused the longest"
    );
}

#[tokio::test]
async fn keys_of_hosts_that_never_answer_do_not_pile_up() {
    let ports: Vec<u16> = {
        let probes: Vec<TcpListener> = (0..pool::SWEEP_ABOVE_KEYS * 2)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        probes
            .iter()
            .map(|probe| probe.local_addr().unwrap().port())
            .collect()
    };

    for port in ports {
        let err = plain_get(&format!("http://127.0.0.1:{port}/x"))
            .await
            .unwrap_err();
        assert!(matches!(err, WasiHttpError::Connect(_)), "{err}");
    }

    assert!(
        pool::key_count() <= pool::SWEEP_ABOVE_KEYS,
        "{} keys",
        pool::key_count()
    );
}

#[tokio::test]
async fn a_sweep_at_a_time_past_the_idle_limit_drops_the_idle_connections_of_every_key_and_forgets_the_keys(
) {
    let asked_once = raw_server(|_, _| Step::Answer);
    let asked_twice = raw_server(|_, _| Step::Answer);
    for (server, requests) in [(&asked_once, 3), (&asked_twice, 2)] {
        let url = format!("{}/x", server.base);
        let burst = futures::future::join_all((0..requests).map(|_| plain_get(&url))).await;
        assert!(burst.iter().all(|result| result.is_ok()));
    }
    assert_eq!(kept_for(&asked_once) + kept_for(&asked_twice), 5);

    // At the time it is, every connection is young.
    pool::sweep(pool::the_pool(), pool::Moment::now());
    assert_eq!(kept_for(&asked_once) + kept_for(&asked_twice), 5);

    pool::sweep(
        pool::the_pool(),
        pool::Moment::now().later_by(pool::IDLE_LIMIT + Duration::from_secs(1)),
    );

    assert_eq!(kept_for(&asked_once) + kept_for(&asked_twice), 0);
    wait_until("the listeners to see the connections closed", || {
        closed_by_client(&asked_once) == 3 && closed_by_client(&asked_twice) == 2
    })
    .await;
    assert_eq!(pool::kept_total(), 0);
    assert!(
        !pool::has_key(&plain_key_of(&asked_once.base))
            && !pool::has_key(&plain_key_of(&asked_twice.base)),
        "a key left with nothing is gone"
    );
}

#[tokio::test]
async fn a_sweep_leaves_the_young_connections_and_a_request_still_uses_them() {
    let old = raw_server(|_, _| Step::Answer);
    let young = raw_server(|_, _| Step::Answer);
    for server in [&old, &young] {
        plain_get(&format!("{}/x", server.base)).await.unwrap();
    }
    pool::age_kept_connections(
        &pool_entry(&plain_key_of(&old.base)),
        pool::IDLE_LIMIT + Duration::from_secs(1),
    );

    pool::sweep(pool::the_pool(), pool::Moment::now());

    assert_eq!(kept_for(&old), 0);
    assert_eq!(kept_for(&young), 1);
    plain_get(&format!("{}/x", young.base)).await.unwrap();
    assert_eq!(accepted(&young), 1, "the young connection served it");
}

#[tokio::test]
async fn the_sweeper_runs_while_something_is_kept_ends_when_nothing_is_and_starts_again() {
    for h2 in [true, false] {
        let alpn: &[&[u8]] = if h2 { &[b"h2"] } else { &[b"http/1.1"] };
        let server = tls_server(tls_acceptor(alpn), h2, 0).await;
        let url = server.url("/x");
        pool::set_sweep_every(Duration::from_millis(20));
        assert!(!pool::sweeper_running(), "h2 {h2}: nothing is kept yet");

        tls_get(&url).await.unwrap();
        assert!(pool::sweeper_running(), "h2 {h2}: a connection is kept");
        pool::age_kept_connections(
            &pool_entry(&key_of(&url)),
            pool::IDLE_LIMIT + Duration::from_secs(1),
        );
        wait_until("the sweeper to end", || !pool::sweeper_running()).await;
        assert_eq!(pool::kept_in(&key_of(&url)), 0, "h2 {h2}");
        assert!(!pool::has_key(&key_of(&url)), "h2 {h2}");

        let next = tls_get(&url).await.unwrap();
        assert_eq!(
            connection_of(&next),
            Some("1"),
            "h2 {h2}: the old one is gone"
        );
        assert!(
            pool::sweeper_running(),
            "h2 {h2}: the next connection kept starts it"
        );
        pool::age_kept_connections(
            &pool_entry(&key_of(&url)),
            pool::IDLE_LIMIT + Duration::from_secs(1),
        );
        wait_until("the sweeper to end again", || !pool::sweeper_running()).await;
    }
}

#[tokio::test]
async fn a_connection_old_by_the_wall_clock_alone_is_not_reused() {
    for h2 in [true, false] {
        let alpn: &[&[u8]] = if h2 { &[b"h2"] } else { &[b"http/1.1"] };
        let server = tls_server(tls_acceptor(alpn), h2, 0).await;
        let url = server.url("/x");
        tls_get(&url).await.unwrap();
        // `Instant` says it is young: only the wall clock moved, as it does through a sleep.
        pool::age_kept_connections_by_wall_clock(
            &pool_entry(&key_of(&url)),
            pool::IDLE_LIMIT + Duration::from_secs(1),
        );

        let response = tls_get(&url).await.unwrap();

        assert_eq!(connection_of(&response), Some("1"), "h2 {h2}");
        assert_eq!(server.accepted(), 2, "h2 {h2}");
    }
}

#[tokio::test]
async fn a_connection_whose_wall_clock_went_backwards_is_judged_by_instant_alone() {
    for h2 in [true, false] {
        let alpn: &[&[u8]] = if h2 { &[b"h2"] } else { &[b"http/1.1"] };
        let server = tls_server(tls_acceptor(alpn), h2, 0).await;
        let url = server.url("/x");
        let hour = Duration::from_secs(3600);
        tls_get(&url).await.unwrap();

        // Young by `Instant`: the wall clock being an hour behind makes it neither older nor younger.
        pool::set_wall_clock_back(&pool_entry(&key_of(&url)), hour);
        let young = tls_get(&url).await.unwrap();
        assert_eq!(connection_of(&young), Some("0"), "h2 {h2}: reused");

        // Old by `Instant`: the wall clock is not allowed to make it young.
        let entry = pool_entry(&key_of(&url));
        pool::set_wall_clock_back(&entry, hour);
        pool::age_kept_connections(&entry, pool::IDLE_LIMIT + Duration::from_secs(1));
        drop(entry);
        let old = tls_get(&url).await.unwrap();
        assert_eq!(connection_of(&old), Some("1"), "h2 {h2}: not reused");
        assert_eq!(server.accepted(), 2, "h2 {h2}");
    }
}

/// A request that ends before its head: by the whole limit, or by the silence limit.
async fn get_ended_by_its_own_time(
    url: &str,
    by_silence: bool,
) -> Result<WasiHttpResponse, WasiHttpError> {
    let limit = Duration::from_millis(300);
    let options = if by_silence {
        silence_options(limit, Duration::from_secs(60))
    } else {
        GetOptions::new(limit)
    };
    get_allow_plaintext_with(url, &[], 1024, options).await
}

#[tokio::test]
async fn over_http2_a_request_that_times_out_before_its_head_makes_the_next_one_open_a_new_connection(
) {
    for by_silence in [false, true] {
        for kept_before in [false, true] {
            let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;
            if kept_before {
                tls_get(&server.url("/x")).await.unwrap();
            }

            let err = get_ended_by_its_own_time(&server.url("/hang"), by_silence)
                .await
                .unwrap_err();
            assert!(matches!(err, WasiHttpError::Timeout), "{err}");
            let next = tls_get(&server.url("/x")).await.unwrap();

            let label = format!("silence {by_silence}, kept before {kept_before}");
            assert_eq!(next.body, b"ok", "{label}");
            assert_eq!(
                connection_of(&next),
                Some("1"),
                "{label}: not the connection that never answered"
            );
            assert_eq!(server.accepted(), 2, "{label}");
        }
    }
}

#[tokio::test]
async fn over_http2_a_request_its_caller_drops_before_its_head_leaves_the_shared_connection_in_place(
) {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;
    tls_get(&server.url("/x")).await.unwrap();

    // The caller gives up on it, as one source does when another wins the race.
    let url = server.url("/hang");
    let dropped = tokio::time::timeout(
        Duration::from_millis(300),
        get(&url, &[], Duration::from_secs(60), 1024),
    )
    .await;
    assert!(dropped.is_err(), "the caller's limit ended it");
    let next = tls_get(&server.url("/x")).await.unwrap();

    assert_eq!(connection_of(&next), Some("0"));
    assert_eq!(server.accepted(), 1);
}

#[tokio::test]
async fn over_http1_a_request_that_times_out_before_its_head_drops_the_other_idle_connections_of_its_key(
) {
    for by_silence in [false, true] {
        let server = raw_server(|_, request| {
            if request == 1 {
                Step::Silent
            } else {
                Step::Answer
            }
        });
        let url = format!("{}/x", server.base);
        let both = futures::future::join_all((0..2).map(|_| plain_get(&url))).await;
        assert!(both.iter().all(|result| result.is_ok()), "{both:?}");
        assert_eq!(kept_for(&server), 2, "silence {by_silence}");

        let err = get_ended_by_its_own_time(&url, by_silence)
            .await
            .unwrap_err();

        assert!(matches!(err, WasiHttpError::Timeout), "{err}");
        assert_eq!(
            kept_for(&server),
            0,
            "silence {by_silence}: the other one is as old and as likely dead"
        );
        wait_until("the listener to see both connections closed", || {
            closed_by_client(&server) == 2
        })
        .await;
        plain_get(&url).await.unwrap();
        assert_eq!(accepted(&server), 3, "silence {by_silence}");
    }
}

#[tokio::test]
async fn over_http1_a_request_its_caller_drops_before_its_head_leaves_the_other_idle_connections() {
    let server = raw_server(|_, request| {
        if request == 1 {
            Step::Silent
        } else {
            Step::Answer
        }
    });
    let url = format!("{}/x", server.base);
    let both = futures::future::join_all((0..2).map(|_| plain_get(&url))).await;
    assert!(both.iter().all(|result| result.is_ok()), "{both:?}");

    let dropped = tokio::time::timeout(
        Duration::from_millis(300),
        get_allow_plaintext(&url, &[], Duration::from_secs(60), 1024),
    )
    .await;

    assert!(dropped.is_err(), "the caller's limit ended it");
    wait_until("the listener to see the dropped connection closed", || {
        closed_by_client(&server) == 1
    })
    .await;
    assert_eq!(kept_for(&server), 1, "the other connection is still kept");
}

#[tokio::test]
async fn over_http1_a_request_on_a_connection_opened_for_it_says_nothing_of_the_idle_ones() {
    let server = raw_server(|connection, _| {
        if connection == 1 {
            Step::Silent
        } else {
            Step::Answer
        }
    });
    let url = format!("{}/x", server.base);
    plain_get(&url).await.unwrap();

    let err = get_allow_plaintext_on_new_connection(&url, &[], Duration::from_millis(300), 1024)
        .await
        .unwrap_err();

    assert!(matches!(err, WasiHttpError::Timeout), "{err}");
    assert_eq!(kept_for(&server), 1);
}

#[tokio::test]
async fn a_kept_connection_is_not_used_under_other_roots_than_it_was_made_under() {
    for h2 in [true, false] {
        let alpn: &[&[u8]] = if h2 { &[b"h2"] } else { &[b"http/1.1"] };
        let server = tls_server(tls_acceptor(alpn), h2, 0).await;
        tls_get(&server.url("/x")).await.unwrap();
        tls_get(&server.url("/x")).await.unwrap();
        assert_eq!(server.accepted(), 1, "h2 {h2}");

        crate::extra_roots::install_from(std::path::Path::new("/nowhere/extra-roots.pem"));
        tls_get(&server.url("/x")).await.unwrap();
        assert_eq!(
            server.accepted(),
            2,
            "h2 {h2}: made again under the roots in force"
        );

        tls_get(&server.url("/x")).await.unwrap();
        assert_eq!(server.accepted(), 2, "h2 {h2}: and kept");
    }
}

#[tokio::test]
async fn a_certificate_that_is_not_accepted_is_told_from_a_server_that_does_not_answer() {
    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;
    let url = server.url("/x").replace("127.0.0.1", "localhost");
    let before = crate::extra_roots::refusals();

    // The certificate names 127.0.0.1 alone. Two at once share one handshake, and both are told.
    let (first, second) = tokio::join!(tls_get(&url), tls_get(&url));

    for err in [first.unwrap_err(), second.unwrap_err()] {
        assert!(matches!(err, WasiHttpError::Certificate(_)), "{err}");
    }
    assert!(crate::extra_roots::refusals() > before);
}

#[tokio::test]
async fn get_while_moving_takes_https_alone_and_ends_at_a_silence() {
    let err = get_while_moving("http://127.0.0.1:1/x", &[], WAIT, 1024)
        .await
        .unwrap_err();
    assert!(matches!(err, WasiHttpError::InvalidUrl(_)), "{err}");

    let server = tls_server(tls_acceptor(&[b"h2"]), true, 0).await;
    let err = get_while_moving(&server.url("/hang"), &[], Duration::from_millis(300), 1024)
        .await
        .unwrap_err();
    assert!(matches!(err, WasiHttpError::Timeout), "{err}");
}
