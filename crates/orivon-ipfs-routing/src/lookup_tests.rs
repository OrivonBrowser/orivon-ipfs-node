//! How long a delegated lookup is waited for, and what one that did not finish
//! is worth.

use super::tests::spawn_local_dht_provider;
use super::*;
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

const WANTED: &str = "bafybeiaql2jo3fu5b7c4lmpoi5drh5sam7yt652shwdgwbky4o7uw33u2u";
const ANOTHER: &str = "bafkreics6j5mseetgvdogstccj7zi7jypg53q5r6pco4u734nxhajujt3i";
const PROVIDER: &str = "{\"Providers\":[{\"Schema\":\"peer\",\"Addrs\":[\"/dns/example.com/tcp/443/https\"]}]}";

fn wanted() -> Cid {
    WANTED.parse().unwrap()
}

/// Answers every request with `body`, sent in `pieces` with `gap` before each.
/// Nothing is ever sent when there are no pieces.
async fn serve(body: &'static str, pieces: usize, gap: Duration) -> (String, Server) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let body: Arc<[u8]> = body.as_bytes().into();
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let body = body.clone();
            tokio::spawn(async move {
                let mut request = vec![0u8; 4096];
                let _ = stream.read(&mut request).await;
                if pieces == 0 {
                    return tokio::time::sleep(Duration::from_secs(120)).await;
                }
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                for piece in body.chunks(body.len().div_ceil(pieces)) {
                    tokio::time::sleep(gap).await;
                    let _ = stream.write_all(piece).await;
                }
            });
        }
    });
    (endpoint, Server(task))
}

struct Server(tokio::task::JoinHandle<()>);

impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[tokio::test]
async fn a_service_still_sending_after_fifteen_seconds_is_waited_for() {
    let (endpoint, _server) = serve(PROVIDER, 5, Duration::from_secs(3)).await;

    let providers = DelegatedRoutingClient::new(endpoint)
        .providers(&wanted())
        .await
        .unwrap();

    assert_eq!(providers.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_that_says_nothing_beside_an_empty_walk_is_not_nobody() {
    let (silent, _server) = serve("", 0, Duration::ZERO).await;
    let (peer, addr, dht_task) = spawn_local_dht_provider(ANOTHER.parse().unwrap()).await;
    let dht = LightDhtClient::new(vec![format!("{addr}/p2p/{peer}")])
        .with_query_timeout(Duration::from_secs(2))
        .with_max_providers(1);

    let answer = AutoRoutingClient::new(DelegatedRoutingClient::new(silent), dht)
        .providers(&wanted())
        .await;

    assert!(answer.is_err(), "{answer:?}");
    dht_task.abort();
}

#[tokio::test]
async fn one_empty_answer_beside_a_silent_service_is_not_nobody() {
    let (silent, _silent) = serve("", 0, Duration::ZERO).await;
    let (empty, _empty) = serve("{\"Providers\":[]}", 1, Duration::ZERO).await;

    let answer = DelegatedRoutingClient::with_endpoints(vec![empty, silent])
        .providers(&wanted())
        .await;

    assert!(answer.is_err(), "{answer:?}");
}

#[tokio::test]
async fn every_service_answering_none_is_nobody_at_once() {
    let (first, _first) = serve("{\"Providers\":[]}", 1, Duration::ZERO).await;
    let (second, _second) = serve("{\"Providers\":[]}", 1, Duration::ZERO).await;
    let started = Instant::now();

    let providers = DelegatedRoutingClient::with_endpoints(vec![first, second])
        .providers(&wanted())
        .await
        .unwrap();

    assert!(providers.is_empty());
    assert!(started.elapsed() < Duration::from_secs(2));
}
