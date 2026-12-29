use axum::Router;
use orivon_ipfs_core::{cid_from_data, encode_car_v1, CarBlock, CODEC_RAW};
use http::StatusCode;
use std::fs;
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;

#[tokio::test]
async fn explicit_offline_routing_runs_cache_only_gateway() {
    let body = b"cli offline fixture";
    let cid = cid_from_data(CODEC_RAW, body);
    let car = encode_car_v1(&[CarBlock {
        cid,
        data: body.to_vec(),
    }]);

    let tempdir = tempfile::tempdir().expect("create tempdir");
    let car_path = tempdir.path().join("fixture.car");
    fs::write(&car_path, car).expect("write fixture CAR");
    let delegated_router_hits = Arc::new(AtomicUsize::new(0));
    let delegated_router_addr =
        start_counting_delegated_router(delegated_router_hits.clone()).await;

    let mut child = ChildGuard::spawn(
        Command::new(env!("CARGO_BIN_EXE_orivon-ipfs-gateway"))
            .arg("--online")
            .arg("--routing-mode")
            .arg("offline")
            .arg("--delegated-router")
            .arg(format!("http://{delegated_router_addr}/routing/v1"))
            .arg("--import-car")
            .arg(&car_path)
            .stdout(Stdio::null())
            .stderr(Stdio::piped()),
    );
    let stderr = child
        .0
        .stderr
        .take()
        .expect("gateway stderr should be piped");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            if tx.send(line.unwrap_or_default()).is_err() {
                break;
            }
        }
    });

    let addr = wait_for_gateway_addr(&mut child, &rx);
    let client = reqwest::Client::new();
    let health = client
        .get(format!("http://{addr}/health"))
        .send()
        .await
        .expect("health from CLI gateway");
    assert_eq!(health.status(), reqwest::StatusCode::OK);

    // The imported block sits in the shared partition. The node serves only
    // trustless requests, and those read the partition they name (or none at
    // all), so neither form finds it, and the rendered page is refused.
    let rendered = client
        .get(format!("http://{addr}/ipfs/{cid}"))
        .send()
        .await
        .expect("rendered request to CLI gateway");
    assert_eq!(rendered.status(), reqwest::StatusCode::NOT_FOUND);
    for partition in [None, Some("site-a")] {
        let mut request = client.get(format!("http://{addr}/ipfs/{cid}?format=raw"));
        if let Some(partition) = partition {
            request = request.header("x-orivon-partition", partition);
        }
        let response = request.send().await.expect("raw request to CLI gateway");
        assert_eq!(
            response.status(),
            reqwest::StatusCode::NOT_FOUND,
            "{partition:?}"
        );
    }
    let bad = client
        .get(format!("http://{addr}/ipfs/{cid}?format=raw"))
        .header("x-orivon-partition", "not valid!")
        .send()
        .await
        .expect("raw request with a bad partition");
    assert_eq!(bad.status(), reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(delegated_router_hits.load(Ordering::SeqCst), 0);
}

struct ChildGuard(Child);

impl ChildGuard {
    fn spawn(command: &mut Command) -> Self {
        Self(command.spawn().expect("spawn gateway"))
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().expect("poll gateway").is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn wait_for_gateway_addr(child: &mut ChildGuard, rx: &mpsc::Receiver<String>) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(line) => {
                if let Some(addr) = line.strip_prefix("gateway listening on http://") {
                    return addr.to_string();
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Some(status) = child.0.try_wait().expect("poll gateway") {
                    panic!("gateway exited before listening: {status}");
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                panic!("gateway stderr closed before listening");
            }
        }
    }

    panic!("timed out waiting for gateway listen address");
}

async fn start_counting_delegated_router(hits: Arc<AtomicUsize>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind delegated router");
    let addr = listener.local_addr().expect("delegated router addr");
    let app = Router::new().fallback(move || {
        let hits = hits.clone();
        async move {
            hits.fetch_add(1, Ordering::SeqCst);
            StatusCode::INTERNAL_SERVER_ERROR
        }
    });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    addr.to_string()
}

/// Starts the node with `args` and waits for the address it listens on.
fn start_node(args: &[&std::ffi::OsStr]) -> (ChildGuard, String) {
    let mut child = ChildGuard::spawn(
        Command::new(env!("CARGO_BIN_EXE_orivon-ipfs-gateway"))
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped()),
    );
    let stderr = child.0.stderr.take().expect("gateway stderr should be piped");
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            if tx.send(line.unwrap_or_default()).is_err() {
                break;
            }
        }
    });
    let addr = wait_for_gateway_addr(&mut child, &rx);
    (child, addr)
}

fn features_of(response: &reqwest::Response) -> String {
    response
        .headers()
        .get("x-orivon-node-features")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

/// A node started without `--publish` answers the routes that dial out, makes its swarm only when a
/// put needs it, and announces nothing.
#[tokio::test]
async fn a_node_started_without_publish_puts_a_record_through_a_swarm_made_when_the_put_needs_it() {
    use libp2p_identity::Keypair;
    use orivon_ipfs_namesys::{create_ipns_record, ipns_name_of, NewIpnsRecord};

    // A listener that stands for the one peer the DHT starts from: it counts who dials it.
    let bootstrap = TcpListener::bind("127.0.0.1:0").await.expect("bind the bootstrap stand-in");
    let bootstrap_port = bootstrap.local_addr().unwrap().port();
    let dialled = Arc::new(AtomicUsize::new(0));
    let counted = dialled.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = bootstrap.accept().await else { break };
            counted.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });
    let peer = Keypair::generate_ed25519().public().to_peer_id();
    let bootstrap_address = format!("/ip4/127.0.0.1/tcp/{bootstrap_port}/p2p/{peer}");

    let dir = tempfile::tempdir().expect("create tempdir");
    let db = dir.path().join("blocks.db");
    let (_node, addr) = start_node(&[
        "--keep".as_ref(),
        "--online".as_ref(),
        "--routing-mode".as_ref(),
        "light-dht".as_ref(),
        "--keys-in-memory".as_ref(),
        "--db".as_ref(),
        db.as_os_str(),
        "--allow-local-dial".as_ref(),
        "--test-bootstrap".as_ref(),
        bootstrap_address.as_ref(),
    ]);
    let client = reqwest::Client::new();
    let health = client.get(format!("http://{addr}/health")).send().await.expect("health");
    assert_eq!(
        features_of(&health),
        "add,pin,car,ipns,sealed-keys,providers,ipns-put,ipns-not-found-checked,ipns-put-once,ipns-put-background,ipns-lifetime,ipns-publish-background"
    );

    // Nothing has asked for the swarm: the node holds no connection and walks no DHT.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(dialled.load(Ordering::SeqCst), 0, "a node that only reads makes no swarm");

    let made = client
        .post(format!("http://{addr}/orivon/ipns/keys"))
        .header("x-orivon-keys", "site-keys")
        .body(r#"{"label":"site"}"#)
        .send()
        .await
        .expect("make a key");
    assert_eq!(made.status(), reqwest::StatusCode::OK, "the key routes answer with no --publish");

    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let record = create_ipns_record(
        &keypair,
        &NewIpnsRecord {
            value: "/ipfs/bafkqaddwgevxmmraojswg33smq".to_string(),
            sequence: 1,
            valid_until: time::OffsetDateTime::now_utc() + time::Duration::hours(24),
            ttl: Duration::from_secs(300),
        },
    )
    .expect("sign a record");
    let put = client
        .post(format!("http://{addr}/orivon/ipns/put"))
        .body(
            serde_json::json!({
                "name": name,
                "record": data_encoding::BASE64.encode(&record),
                "republishSeconds": 0,
                "background": true,
            })
            .to_string(),
        )
        .send()
        .await
        .expect("put a record");
    // No peer holds it (the stand-in answers nothing), so the put is pending or ended with none.
    assert!(
        matches!(put.status().as_u16(), 200 | 504),
        "the put reached the network code: {}",
        put.status()
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while dialled.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(dialled.load(Ordering::SeqCst) > 0, "the put made the swarm, which dialled the DHT's peer");

    for (path, headers) in [
        ("/orivon/provided", Some("x-orivon-partition")),
        ("/orivon/addresses", None),
    ] {
        let mut request = client.get(format!("http://{addr}{path}"));
        if let Some(header) = headers {
            request = request.header(header, "site-a");
        }
        assert_eq!(request.send().await.expect(path).status(), reqwest::StatusCode::NOT_FOUND, "{path}");
    }
}

#[tokio::test]
async fn a_node_started_without_publish_or_a_key_flag_has_no_key_routes_and_does_not_name_them() {
    let (_node, addr) = start_node(&["--keep".as_ref(), "--online".as_ref(), "--routing-mode".as_ref(), "auto".as_ref()]);
    let client = reqwest::Client::new();
    let health = client.get(format!("http://{addr}/health")).send().await.expect("health");
    assert_eq!(
        features_of(&health),
        "add,pin,car,providers,ipns-put,ipns-not-found-checked,ipns-put-once,ipns-put-background"
    );
    let kept = client.get(format!("http://{addr}/orivon/ipns/kept")).send().await.expect("kept");
    assert_eq!(kept.status(), reqwest::StatusCode::OK);
    let keys = client
        .get(format!("http://{addr}/orivon/ipns/keys"))
        .header("x-orivon-keys", "site-keys")
        .send()
        .await
        .expect("keys");
    assert_eq!(keys.status(), reqwest::StatusCode::NOT_FOUND, "no vault, no key routes");
}

#[tokio::test]
async fn a_node_that_is_not_online_with_a_dht_names_none_of_the_routes_that_dial_out() {
    let (_node, addr) = start_node(&["--keep".as_ref()]);
    let client = reqwest::Client::new();
    let health = client.get(format!("http://{addr}/health")).send().await.expect("health");
    assert_eq!(features_of(&health), "add,pin,car");
    let kept = client.get(format!("http://{addr}/orivon/ipns/kept")).send().await.expect("kept");
    assert_eq!(kept.status(), reqwest::StatusCode::NOT_FOUND);
}

/// A node started without `--keep` reads and serves: the routes that write into its store are not
/// there and `/health` names no features; with it they are.
#[tokio::test]
async fn a_node_started_without_keep_has_none_of_the_routes_that_write_into_its_store() {
    let client = reqwest::Client::new();
    let writes = |addr: &str| {
        let uri = |path: &str| format!("http://{addr}{path}");
        let cid = cid_from_data(CODEC_RAW, b"x");
        [
            client.post(uri("/orivon/add")).body("a small file"),
            client.post(uri(&format!("/orivon/pin/{cid}"))),
            client.delete(uri(&format!("/orivon/pin/{cid}"))),
            client.get(uri("/orivon/pins")),
            client.post(uri("/orivon/import")).body("a CAR"),
        ]
        .map(|request| request.header("x-orivon-partition", "site-a"))
    };

    let (_without, addr) = start_node(&[]);
    let health = client.get(format!("http://{addr}/health")).send().await.expect("health");
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    assert_eq!(features_of(&health), "");
    for request in writes(&addr) {
        let answered = request.send().await.expect("a route");
        assert_eq!(answered.status(), reqwest::StatusCode::NOT_FOUND);
        assert!(answered.bytes().await.expect("a body").is_empty(), "the router's own 404");
    }

    let (_with, addr) = start_node(&["--keep".as_ref()]);
    let health = client.get(format!("http://{addr}/health")).send().await.expect("health");
    assert_eq!(features_of(&health), "add,pin,car");
    let pins = client
        .get(format!("http://{addr}/orivon/pins"))
        .header("x-orivon-partition", "site-a")
        .send()
        .await
        .expect("pins");
    assert_eq!(pins.status(), reqwest::StatusCode::OK);
}
