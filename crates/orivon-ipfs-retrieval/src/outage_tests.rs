//! What a server's failure costs the requests that follow it.

use super::*;
use orivon_ipfs_core::{cid_from_data, CODEC_RAW};
use std::sync::atomic::AtomicBool;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

const FIRST: &[u8] = b"first block of the site";
const SECOND: &[u8] = b"second block of the site";

pub(crate) enum Answer {
    Hang,
    Drop,
    Status(u16, &'static str),
    Body(Vec<u8>),
    Late(Duration, Vec<u8>),
}

pub(crate) struct Server {
    pub(crate) addr: std::net::SocketAddr,
    pub(crate) requests: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// `answer` gets the request line and how many requests came before it.
pub(crate) async fn serve(answer: impl Fn(&str, u64) -> Answer + Send + Sync + 'static) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicU64::new(0));
    let counted = requests.clone();
    let answer = Arc::new(answer);
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let (answer, counted) = (answer.clone(), counted.clone());
            tokio::spawn(async move {
                let mut request = vec![0u8; 4096];
                let Ok(read) = stream.read(&mut request).await else {
                    return;
                };
                let request = String::from_utf8_lossy(&request[..read]).into_owned();
                let line = request.lines().next().unwrap_or_default();
                let (status, header, body) =
                    match answer(line, counted.fetch_add(1, Ordering::SeqCst)) {
                        Answer::Hang => return tokio::time::sleep(Duration::from_secs(60)).await,
                        Answer::Drop => return,
                        Answer::Status(status, header) => (status, header, Vec::new()),
                        Answer::Body(body) => (200, "", body),
                        Answer::Late(after, body) => {
                            tokio::time::sleep(after).await;
                            (200, "", body)
                        }
                    };
                let head = format!(
                    "HTTP/1.1 {status} X\r\n{header}content-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            });
        }
    });
    Server {
        addr,
        requests,
        task,
    }
}

fn block_asked_for(line: &str) -> Answer {
    for data in [FIRST, SECOND] {
        if line.contains(&cid_from_data(CODEC_RAW, data).to_string()) {
            return Answer::Body(data.to_vec());
        }
    }
    Answer::Status(404, "")
}

fn retriever(store: SqliteBlockStore) -> HttpRetriever {
    HttpRetriever::new(
        orivon_ipfs_routing::DelegatedRoutingClient::new("http://127.0.0.1:9/routing/v1"),
        store,
    )
}

/// A retriever whose lookup cache already names `servers` for both blocks.
fn knowing(store: SqliteBlockStore, servers: &[&Server]) -> HttpRetriever {
    let records: Vec<_> = servers
        .iter()
        .map(|server| CachedProviderRecord {
            id: None,
            addrs: vec![format!(
                "/ip4/{}/tcp/{}/http",
                server.addr.ip(),
                server.addr.port()
            )],
        })
        .collect();
    for data in [FIRST, SECOND] {
        store
            .put_provider_records(
                &cid_from_data(CODEC_RAW, data),
                &records,
                Duration::from_secs(60),
            )
            .unwrap();
    }
    retriever(store)
}

fn memory() -> SqliteBlockStore {
    SqliteBlockStore::in_memory(1024 * 1024).unwrap()
}

async fn fetch(retriever: &HttpRetriever, data: &[u8]) -> Result<Block> {
    retriever.fetch_block(&cid_from_data(CODEC_RAW, data)).await
}

#[tokio::test]
async fn resets_then_an_answer_from_the_only_server_cost_one_request_nothing() {
    let server = serve(|line, before| match before {
        0 | 1 => Answer::Drop,
        _ => block_asked_for(line),
    })
    .await;
    let retriever = knowing(memory(), &[&server]);

    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);
    assert_eq!(fetch(&retriever, SECOND).await.unwrap().data(), SECOND);
}

#[tokio::test]
async fn an_only_server_down_for_five_seconds_is_waited_out() {
    let started = Instant::now();
    let server = serve(move |line, _| {
        if started.elapsed() < Duration::from_secs(5) {
            Answer::Drop
        } else {
            block_asked_for(line)
        }
    })
    .await;
    let retriever = knowing(memory(), &[&server]);

    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);
    assert!(started.elapsed() < Duration::from_secs(12));
}

#[tokio::test]
async fn an_only_server_that_stays_down_is_given_up_within_the_window() {
    let server = serve(|_, _| Answer::Status(502, "")).await;
    let retriever = knowing(memory(), &[&server]);
    let started = Instant::now();

    assert!(fetch(&retriever, FIRST).await.is_err());
    assert!(started.elapsed() > Duration::from_secs(20));
    assert!(started.elapsed() < Duration::from_secs(32));
}

#[tokio::test]
async fn a_server_that_hangs_is_cut_off_before_a_callers_45_seconds() {
    let server = serve(|_, _| Answer::Hang).await;
    let retriever = knowing(memory(), &[&server]);
    let started = Instant::now();

    assert!(fetch(&retriever, FIRST).await.is_err());
    assert!(started.elapsed() < Duration::from_secs(42));
}

#[tokio::test]
async fn when_every_server_is_set_aside_they_are_asked_anyway() {
    let down = Arc::new(AtomicBool::new(true));
    let answer = |down: Arc<AtomicBool>| {
        move |line: &str, _| {
            if down.load(Ordering::SeqCst) {
                Answer::Drop
            } else {
                block_asked_for(line)
            }
        }
    };
    let first = serve(answer(down.clone())).await;
    let second = serve(answer(down.clone())).await;
    let retriever = knowing(memory(), &[&first, &second]);
    let cid = cid_from_data(CODEC_RAW, SECOND);
    let providers = retriever.cached_providers(&cid).unwrap().unwrap();
    assert!(retriever
        .fetch_from_providers(&cid, &providers)
        .await
        .is_err());
    down.store(false, Ordering::SeqCst);

    let block = retriever.fetch_from_providers(&cid, &providers).await;

    assert_eq!(block.unwrap().data(), SECOND);
}

#[tokio::test]
async fn a_server_that_sent_wrong_bytes_is_never_asked_again() {
    let server = serve(|_, _| Answer::Body(b"not the block".to_vec())).await;
    let retriever = knowing(memory(), &[&server]);
    let started = Instant::now();

    assert!(fetch(&retriever, FIRST).await.is_err());
    assert!(fetch(&retriever, SECOND).await.is_err());
    assert_eq!(server.requests.load(Ordering::SeqCst), 1);
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn a_missing_block_says_nothing_about_the_servers_others() {
    let server = serve(|line, _| {
        if line.contains(&cid_from_data(CODEC_RAW, FIRST).to_string()) {
            Answer::Status(404, "")
        } else {
            block_asked_for(line)
        }
    })
    .await;
    let retriever = knowing(memory(), &[&server]);
    let started = Instant::now();

    assert!(fetch(&retriever, FIRST).await.is_err());
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(fetch(&retriever, SECOND).await.unwrap().data(), SECOND);
}

#[tokio::test]
async fn a_server_that_says_it_lacks_the_block_is_asked_once() {
    for status in [404, 410, 451] {
        let server = serve(move |_, _| Answer::Status(status, "")).await;
        let retriever = knowing(memory(), &[&server]);

        assert!(fetch(&retriever, FIRST).await.is_err());
        assert_eq!(server.requests.load(Ordering::SeqCst), 1, "{status}");
    }
}

#[tokio::test]
async fn retry_after_is_waited_for() {
    let server = serve(|line, before| match before {
        0 => Answer::Status(429, "retry-after: 3\r\n"),
        _ => block_asked_for(line),
    })
    .await;
    let retriever = knowing(memory(), &[&server]);
    let started = Instant::now();

    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);
    assert!(started.elapsed() >= Duration::from_secs(3));
    assert_eq!(server.requests.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn set_aside_rows_an_older_build_stored_block_nobody() {
    let server = serve(|line, _| block_asked_for(line)).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    drop(SqliteBlockStore::open(&path, 1024 * 1024).unwrap());
    let old = rusqlite::Connection::open(&path).unwrap();
    old.execute_batch(
        "CREATE TABLE IF NOT EXISTS bad_providers (
             peer_or_url TEXT PRIMARY KEY NOT NULL,
             reason TEXT NOT NULL,
             expires_at INTEGER NOT NULL
         );",
    )
    .unwrap();
    old.execute(
        "INSERT INTO bad_providers VALUES (?1, 'timeout', 9999999999)",
        [format!("http://{}/", server.addr)],
    )
    .unwrap();
    drop(old);
    let retriever = knowing(
        SqliteBlockStore::open(&path, 1024 * 1024).unwrap(),
        &[&server],
    );

    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);
}

/// Sends the headers, then the block in pieces `gap` apart.
async fn serve_slowly(data: &'static [u8], pieces: usize, gap: Duration) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(AtomicU64::new(0));
    let counted = requests.clone();
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let counted = counted.clone();
            tokio::spawn(async move {
                let mut request = vec![0u8; 4096];
                if stream.read(&mut request).await.is_err() {
                    return;
                }
                counted.fetch_add(1, Ordering::SeqCst);
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    data.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                for piece in data.chunks(data.len().div_ceil(pieces)) {
                    tokio::time::sleep(gap).await;
                    if stream.write_all(piece).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    Server {
        addr,
        requests,
        task,
    }
}

#[tokio::test]
async fn a_block_that_keeps_arriving_is_not_cut_off() {
    let server = serve_slowly(FIRST, 5, Duration::from_secs(5)).await;
    let retriever = knowing(memory(), &[&server]);

    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);
    assert_eq!(server.requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_caller_that_goes_away_leaves_the_transfer_to_the_next_one() {
    let server = serve_slowly(FIRST, 4, Duration::from_secs(1)).await;
    let retriever = knowing(memory(), &[&server]);
    let gone = tokio::time::timeout(Duration::from_secs(2), fetch(&retriever, FIRST)).await;
    assert!(gone.is_err());
    let started = Instant::now();

    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);
    assert!(started.elapsed() < Duration::from_secs(3));
    assert_eq!(server.requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn the_wasi_client_waits_out_a_slow_body_and_drops_a_silent_one() {
    let slow = serve_slowly(FIRST, 4, Duration::from_millis(400)).await;
    let silence = Duration::from_millis(900);
    let get = |server: &Server| {
        let url = format!("http://{}/", server.addr);
        async move {
            let options = GetOptions {
                max_silence: Some(silence),
                ..GetOptions::new(Duration::from_secs(60))
            };
            orivon_ipfs_namesys::wasi_http::get_allow_plaintext_with(&url, &[], 1024, options).await
        }
    };
    assert_eq!(get(&slow).await.unwrap().body, FIRST);

    let silent = serve_slowly(FIRST, 1, Duration::from_secs(5)).await;
    assert!(matches!(
        get(&silent).await,
        Err(orivon_ipfs_namesys::wasi_http::WasiHttpError::Timeout)
    ));
}

/// A routing service that stays silent for requests arriving within
/// `silent_for` of its start, and then answers with `body`.
async fn router(silent_for: Duration, body: String) -> Server {
    let started = Instant::now();
    serve(move |_, _| {
        if started.elapsed() < silent_for {
            Answer::Hang
        } else {
            Answer::Body(body.clone().into_bytes())
        }
    })
    .await
}

fn routed_by(routers: &[&Server], store: SqliteBlockStore) -> HttpRetriever {
    HttpRetriever::new(
        orivon_ipfs_routing::DelegatedRoutingClient::with_endpoints(
            routers
                .iter()
                .map(|router| format!("http://{}/routing/v1", router.addr)),
        ),
        store,
    )
}

fn names(server: &Server) -> String {
    format!(
        "{{\"Providers\":[{{\"Schema\":\"peer\",\"Addrs\":[\"/ip4/{}/tcp/{}/http\"]}}]}}",
        server.addr.ip(),
        server.addr.port()
    )
}

fn says_nobody(err: &RetrievalError) -> bool {
    err.to_string().contains("no HTTP-capable providers found")
}

#[tokio::test]
async fn a_lookup_that_times_out_is_made_again_inside_the_request() {
    let server = serve(|line, _| block_asked_for(line)).await;
    let router = router(Duration::from_secs(2), names(&server)).await;
    let retriever = routed_by(&[&router], memory());

    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);
}

#[tokio::test]
async fn a_lookup_that_times_out_is_neither_nobody_nor_remembered() {
    let silent = router(Duration::from_secs(120), String::new()).await;
    let empty = router(Duration::ZERO, "{\"Providers\":[]}".into()).await;
    let store = memory();
    let retriever = routed_by(&[&empty, &silent], store.clone());

    let err = fetch(&retriever, FIRST).await.unwrap_err();

    assert!(!says_nobody(&err), "answered as nobody: {err}");
    assert!(store
        .get_provider_records(&cid_from_data(CODEC_RAW, FIRST))
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_name_nobody_hosts_is_answered_at_once() {
    let empty = router(Duration::ZERO, "{\"Providers\":[]}".into()).await;
    let retriever = routed_by(&[&empty], memory());
    let started = Instant::now();

    let err = fetch(&retriever, FIRST).await.unwrap_err();

    assert!(says_nobody(&err), "{err}");
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test]
async fn two_entries_of_one_host_are_one_server() {
    let server = serve_slowly(FIRST, 2, Duration::from_millis(200)).await;
    let store = memory();
    let base = format!("/ip4/{}/tcp/{}/http", server.addr.ip(), server.addr.port());
    let provider =
        orivon_ipfs_routing::Provider::from_parts(None, vec![base.clone(), base]).unwrap();
    let retriever = retriever(store);

    let (block, _) = retriever
        .fetch_from_providers_with_source(&cid_from_data(CODEC_RAW, FIRST), &[provider], None)
        .await
        .unwrap();

    assert_eq!(block.data(), FIRST);
    assert_eq!(server.requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_server_still_answering_is_not_asked_for_the_block_again() {
    let server = serve_slowly(FIRST, 4, Duration::from_millis(300)).await;
    let retriever = knowing(memory(), &[&server]);
    let cid = cid_from_data(CODEC_RAW, FIRST);
    let provider = orivon_ipfs_routing::Provider::from_parts(
        None,
        vec![format!(
            "/ip4/{}/tcp/{}/http",
            server.addr.ip(),
            server.addr.port()
        )],
    )
    .unwrap();
    let providers = [provider];

    let (one, two) = tokio::join!(
        retriever.fetch_from_providers_with_source(&cid, &providers, None),
        retriever.fetch_from_providers_with_source(&cid, &providers, None),
    );

    assert_eq!(one.unwrap().0.data(), FIRST);
    assert_eq!(two.unwrap().0.data(), FIRST);
    assert_eq!(server.requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn the_second_server_is_dropped_at_the_first_ones_headers() {
    let coming = serve_slowly(FIRST, 4, Duration::from_millis(300)).await;
    let late = serve(|_, _| Answer::Hang).await;
    let retriever = knowing(memory(), &[&coming, &late]);

    let started = Instant::now();
    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);

    assert!(started.elapsed() < Duration::from_secs(4));
    assert_eq!(coming.requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_server_dropped_at_the_others_headers_is_asked_when_that_one_fails() {
    // headers at once, then a block that is not the one asked for
    let wrong = serve_slowly(SECOND, 2, Duration::from_millis(100)).await;
    let right = serve(|line, _| {
        std::thread::sleep(Duration::from_millis(50));
        block_asked_for(line)
    })
    .await;
    let retriever = knowing(memory(), &[&wrong, &right]);

    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);
}

#[tokio::test]
async fn a_hanging_server_does_not_delay_the_other() {
    let hanging = serve(|_, _| Answer::Hang).await;
    let answering = serve(|line, _| block_asked_for(line)).await;
    let retriever = knowing(memory(), &[&hanging, &answering]);

    let started = Instant::now();
    assert_eq!(fetch(&retriever, FIRST).await.unwrap().data(), FIRST);
    assert!(started.elapsed() < Duration::from_secs(2));
}

/// What a directory says when it names `servers`.
fn naming(servers: &[&Server]) -> Vec<u8> {
    let records: Vec<_> = servers
        .iter()
        .map(|server| {
            format!(
                r#"{{"Schema":"peer","Addrs":["/ip4/127.0.0.1/tcp/{}/http"]}}"#,
                server.addr.port()
            )
        })
        .collect();
    format!(r#"{{"Providers":[{}]}}"#, records.join(",")).into_bytes()
}

fn asking(directories: &[&Server]) -> HttpRetriever {
    let endpoints = directories
        .iter()
        .map(|directory| format!("http://{}/routing/v1", directory.addr));
    HttpRetriever::new(
        orivon_ipfs_routing::DelegatedRoutingClient::with_endpoints(endpoints),
        memory(),
    )
}

async fn refusing() -> Server {
    serve(|_, _| Answer::Status(404, "")).await
}

/// A directory that answers with `body` once the other's answer has been used.
pub(crate) async fn slow_directory(body: Vec<u8>) -> Server {
    serve(move |_, _| Answer::Late(Duration::from_millis(1500), body.clone())).await
}

pub(crate) async fn quick_directory(body: Vec<u8>) -> Server {
    serve(move |_, _| Answer::Body(body.clone())).await
}

#[tokio::test]
async fn hosts_named_after_the_first_answers_hosts_all_refused_are_asked() {
    let refuses = refusing().await;
    let holds = serve(|line, _| block_asked_for(line)).await;
    let quick = quick_directory(naming(&[&refuses])).await;
    let slow = slow_directory(naming(&[&holds])).await;

    let block = fetch(&asking(&[&quick, &slow]), FIRST).await.unwrap();

    assert_eq!(block.data(), FIRST);
}

#[tokio::test]
async fn a_directory_that_names_the_host_only_when_asked_again_is_heard() {
    let refuses = refusing().await;
    let holds = serve(|line, _| block_asked_for(line)).await;
    let quick = quick_directory(naming(&[&refuses])).await;
    let good = naming(&[&holds]);
    let varies = serve(move |_, before| match before {
        0 => Answer::Body(naming(&[])),
        _ => Answer::Late(Duration::from_millis(1500), good.clone()),
    })
    .await;

    let block = fetch(&asking(&[&quick, &varies]), FIRST).await.unwrap();

    assert_eq!(block.data(), FIRST);
}

#[tokio::test]
async fn hosts_named_later_are_asked_beside_first_hosts_that_stay_silent() {
    let silent = serve(|_, _| Answer::Hang).await;
    let holds = serve(|line, _| block_asked_for(line)).await;
    let quick = quick_directory(naming(&[&silent])).await;
    let slow = slow_directory(naming(&[&holds])).await;
    let retriever = asking(&[&quick, &slow]);
    let started = Instant::now();

    let block = fetch(&retriever, FIRST).await.unwrap();

    assert_eq!(block.data(), FIRST);
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "{:?}",
        started.elapsed()
    );
}

/// The first answer is a peer that lets nobody in, as the network's often is.
#[tokio::test]
async fn a_server_named_later_is_asked_at_once_where_only_peers_were_named() {
    let silent = serve(|_, _| Answer::Hang).await;
    let holds = serve(|line, _| block_asked_for(line)).await;
    let peer = format!(
        r#"{{"Providers":[{{"Schema":"peer","ID":"{}","Addrs":["/ip4/127.0.0.1/tcp/{}"]}}]}}"#,
        libp2p::PeerId::random(),
        silent.addr.port()
    );
    let quick = quick_directory(peer.into_bytes()).await;
    let slow = slow_directory(naming(&[&holds])).await;
    let retriever = asking(&[&quick, &slow]);
    let started = Instant::now();

    let block = fetch(&retriever, FIRST).await.unwrap();

    assert_eq!(block.data(), FIRST);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_block_is_not_given_up_as_absent_while_a_directory_has_not_answered() {
    let refuses = refusing().await;
    let quick = quick_directory(naming(&[&refuses])).await;
    let broken = serve(|_, _| Answer::Status(500, "")).await;

    let failed = fetch(&asking(&[&quick, &broken]), FIRST).await;

    // The words the gateway answers 503 and `Retry-After` for.
    let failed = failed.unwrap_err().to_string();
    assert!(
        failed.contains("the provider lookup did not finish"),
        "{failed}"
    );
}

#[tokio::test]
async fn a_block_nobody_has_is_given_up_at_once() {
    let first = quick_directory(naming(&[])).await;
    let second = quick_directory(naming(&[])).await;
    let started = Instant::now();

    let failed = fetch(&asking(&[&first, &second]), FIRST).await;

    let failed = failed.unwrap_err().to_string();
    assert!(
        failed.contains("no HTTP-capable providers found"),
        "{failed}"
    );
    assert!(!failed.contains("did not finish"), "{failed}");
    assert!(started.elapsed() < Duration::from_secs(2));
}
