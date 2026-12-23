//! Against a stand-in for the network: each connection carries so many bytes
//! of a body and then stays open and silent.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Copy)]
struct Behaviour {
    /// Bytes of an answer after which a connection goes silent.
    carries: usize,
    /// Whether the status is among them, as where one TLS record holds both.
    head_too: bool,
    ranges: bool,
    /// A pause in the middle of a plain answer, which then goes on.
    pause: Duration,
}

const CUTS: Behaviour = Behaviour {
    carries: 10_000,
    head_too: false,
    ranges: true,
    pause: Duration::ZERO,
};

struct StandIn {
    url: String,
    plain: Arc<AtomicUsize>,
    ranged: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for StandIn {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl StandIn {
    fn asked(&self) -> (usize, usize) {
        (
            self.plain.load(Ordering::SeqCst),
            self.ranged.load(Ordering::SeqCst),
        )
    }
}

async fn serve(body: Vec<u8>, behaviour: Behaviour) -> StandIn {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/ipfs/x", listener.local_addr().unwrap());
    let (plain, ranged) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let counts = (plain.clone(), ranged.clone());
    let body = Arc::new(body);
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let (body, counts) = (body.clone(), counts.clone());
            tokio::spawn(async move {
                let mut request = vec![0u8; 4096];
                let read = stream.read(&mut request).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&request[..read]).to_ascii_lowercase();
                let range = request
                    .lines()
                    .find_map(|line| line.strip_prefix("range: bytes="))
                    .and_then(|range| range.split_once('-'))
                    .map(|(start, end)| (start.parse().unwrap(), end.parse::<usize>().unwrap() + 1));
                let is_plain = range.is_none();
                if is_plain { &counts.0 } else { &counts.1 }.fetch_add(1, Ordering::SeqCst);
                let (start, end) = range.filter(|_| behaviour.ranges).unwrap_or((0, body.len()));
                let part = &body[start..end.min(body.len())];
                let head = if range.is_some() && behaviour.ranges {
                    format!("HTTP/1.1 206 P\r\ncontent-length: {}\r\ncontent-range: bytes {start}-{}/{}\r\n\r\n", part.len(), start + part.len() - 1, body.len())
                } else {
                    format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n", part.len())
                };
                if behaviour.head_too && part.len() > behaviour.carries {
                    return tokio::time::sleep(Duration::from_secs(30)).await;
                }
                let _ = stream.write_all(head.as_bytes()).await;
                let carried = part.len().min(behaviour.carries);
                if is_plain && !behaviour.pause.is_zero() {
                    let _ = stream.write_all(&part[..carried / 2]).await;
                    tokio::time::sleep(behaviour.pause).await;
                    let _ = stream.write_all(&part[carried / 2..carried]).await;
                } else {
                    let _ = stream.write_all(&part[..carried]).await;
                }
                if carried < part.len() {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
            });
        }
    });
    StandIn { url, plain, ranged, task }
}

fn body(length: usize) -> Vec<u8> {
    (0..length).map(|at| (at / 7 % 251) as u8).collect()
}

fn limits() -> Limits {
    Limits {
        silence: Duration::from_secs(2),
        cut_after: Duration::from_millis(200),
        piece_silence: Duration::from_secs(1),
        max_body_bytes: 2 * 1024 * 1024,
    }
}

async fn get(server: &StandIn) -> Result<WasiHttpResponse, WasiHttpError> {
    get_within(&server.url, &[("accept", "application/vnd.ipld.raw")], limits(), |_| {}).await
}

#[tokio::test]
async fn an_answer_longer_than_a_connection_carries_arrives_in_pieces() {
    let whole = body(300_000);
    let server = serve(whole.clone(), CUTS).await;
    let mut heard = Vec::new();
    let started = Instant::now();

    let response = get_within(&server.url, &[], limits(), |status| heard.push(status)).await.unwrap();

    assert_eq!((response.status, heard), (200, vec![200]));
    assert!(response.body == whole);
    assert!(started.elapsed() < Duration::from_secs(1), "{:?}", started.elapsed());
    assert_eq!(server.asked().0, 1);
}

#[tokio::test]
async fn the_next_answer_of_that_server_waits_for_no_silence() {
    let whole = body(40_000);
    let server = serve(whole.clone(), CUTS).await;
    get(&server).await.unwrap();
    let started = Instant::now();

    let response = get(&server).await.unwrap();

    assert!(response.body == whole);
    assert!(started.elapsed() < limits().cut_after, "{:?}", started.elapsed());
    assert_eq!(server.asked().0, 1);
}

#[tokio::test]
async fn an_answer_cut_before_its_status_arrives_too() {
    let whole = body(60_000);
    let server = serve(whole.clone(), Behaviour { head_too: true, ..CUTS }).await;

    assert!(get(&server).await.unwrap().body == whole);
}

#[tokio::test]
async fn a_piece_cut_sooner_than_the_first_answer_is_made_smaller() {
    // The first connection carries 10,000 bytes, the later ones 3,000.
    let whole = body(50_000);
    let server = serve(whole.clone(), Behaviour { carries: 3_000, ..CUTS }).await;
    lock(cut()).insert(server.url.split('/').nth(2).unwrap().into(), (7_500, Instant::now() + REMEMBERED_FOR));

    assert!(get(&server).await.unwrap().body == whole);
}

#[tokio::test]
async fn a_server_that_gives_no_ranges_fails_at_the_silence_as_before() {
    let server = serve(body(40_000), Behaviour { ranges: false, ..CUTS }).await;
    let started = Instant::now();

    let err = get(&server).await.unwrap_err();

    assert!(matches!(err, WasiHttpError::Timeout), "{err}");
    assert!(started.elapsed() >= limits().silence - limits().cut_after);
    assert_eq!(server.asked(), (1, 1));
}

#[tokio::test]
async fn a_short_answer_and_a_whole_one_are_asked_for_once() {
    for (length, carries) in [(9_000, 10_000), (500_000, usize::MAX)] {
        let whole = body(length);
        let server = serve(whole.clone(), Behaviour { carries, ..CUTS }).await;

        assert!(get(&server).await.unwrap().body == whole);
        assert_eq!(server.asked(), (1, 0));
    }
}

#[tokio::test]
async fn an_answer_that_only_paused_is_read_to_its_end() {
    let whole = body(40_000);
    let pause = limits().cut_after / 2;
    let server = serve(whole.clone(), Behaviour { carries: usize::MAX, pause, ..CUTS }).await;

    assert!(get(&server).await.unwrap().body == whole);
    assert_eq!(server.asked(), (1, 0));
}

#[tokio::test]
async fn an_error_status_is_the_answer() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/ipfs/x", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = [0u8; 1024];
            let _ = stream.read(&mut request).await;
            let _ = stream.write_all(b"HTTP/1.1 429 X\r\nretry-after: 7\r\ncontent-length: 0\r\n\r\n").await;
        }
    });
    for known in [false, true] {
        if known {
            lock(cut()).insert(url.split('/').nth(2).unwrap().into(), (7_500, Instant::now() + REMEMBERED_FOR));
        }

        let response = get_within(&url, &[], limits(), |_| {}).await.unwrap();

        assert_eq!((response.status, response.header_str("retry-after")), (429, Some("7")));
    }
}

#[tokio::test]
async fn a_body_past_the_limit_is_refused_in_pieces_as_well() {
    let server = serve(body(40_000), CUTS).await;
    let small = Limits { max_body_bytes: 30_000, ..limits() };

    let err = get_within(&server.url, &[], small, |_| {}).await.unwrap_err();

    assert!(matches!(err, WasiHttpError::TooLarge(30_000)), "{err}");
}

#[test]
fn a_piece_is_a_little_less_than_a_connection_carried() {
    assert_eq!(piece_after(0), FIRST_PIECE);
    assert_eq!(piece_after(9_600), 7_200);
    assert_eq!(piece_after(100), SMALLEST_PIECE);
    assert_eq!(piece_after(900_000), LARGEST_PIECE);
}

#[test]
fn a_content_range_that_does_not_say_where_it_is_is_none() {
    let of = |value: &'static str| {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_RANGE, value.parse().unwrap());
        content_range(&headers)
    };
    assert_eq!(of("bytes 12000-23999/40396"), Some((12_000, 40_396)));
    for wrong in ["bytes */40396", "bytes 0-9/*", "items 0-9/10", "0-9/10"] {
        assert_eq!(of(wrong), None);
    }
}
