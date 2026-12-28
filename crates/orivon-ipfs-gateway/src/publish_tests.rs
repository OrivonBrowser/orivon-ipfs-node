//! Tests of the routes in `publish.rs`, over loopback, against a network that records what it is
//! asked and answers as the test says.

use super::*;
use orivon_ipfs_core::{cid_from_data, CODEC_RAW};
use orivon_ipfs_namesys::verify_ipns_record;
use orivon_ipfs_routing::{DhtIpnsResolver, Provider};
use orivon_ipfs_serve::{ProvidingEntry, PunchState, PutSnapshot, PutWatch, Reachability};
use orivon_ipfs_store::{KeySecret, KeyVault};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use tokio::net::TcpListener;

/// The gateway of a node started with `--keep`, which the routes under test are merged into.
fn kept_router(store: SqliteBlockStore) -> Router {
    let config = super::super::GatewayConfig::default().with_keep(true);
    super::super::router_with_provider_config(Arc::new(store), config)
}

#[derive(Default)]
struct MockNet {
    provided: Mutex<Vec<Cid>>,
    unprovided: Mutex<Vec<Cid>>,
    puts: Mutex<Vec<(Vec<u8>, Vec<u8>)>>,
    /// Puts that answer "no peer" before one succeeds; `usize::MAX` for always.
    empty_puts: AtomicUsize,
    peers: AtomicUsize,
    /// How long a put takes, in milliseconds.
    put_millis: AtomicU64,
    too_many: AtomicBool,
    /// The node has no DHT: every put is refused.
    no_dht: AtomicBool,
    status: Mutex<Option<NodeStatus>>,
    /// The providers the DHT names, as (peer, addresses), and whether the walk ran to its end.
    found: Mutex<Vec<(String, Vec<String>)>>,
    found_complete: AtomicBool,
    /// How long a provider lookup takes, in milliseconds, and whether it cannot be made.
    lookup_millis: AtomicU64,
    lookup_down: AtomicBool,
    /// The (time, number) each lookup was asked for.
    asked_providers: Mutex<Vec<(Duration, usize)>>,
    /// The highest sequence the network holds of any name, and whether it cannot be read.
    network_sequence: Mutex<Option<u64>>,
    network_down: AtomicBool,
    /// Puts that report their progress as the test says: each one waits on a watch the test holds.
    staged: AtomicBool,
    started: Mutex<Vec<tokio::sync::watch::Sender<PutSnapshot>>>,
    /// The names the routes said the network holds, and at which sequence.
    noted: Mutex<Vec<(String, u64)>>,
    /// The records the routes said the node holds, as (name, sequence, kept), and the names it let go.
    held: Mutex<Vec<(String, u64, bool)>>,
    forgotten: Mutex<Vec<String>>,
}

impl MockNet {
    fn new() -> Arc<Self> {
        let net = Arc::new(Self::default());
        net.peers.store(3, Ordering::SeqCst);
        net
    }

    fn provided(&self) -> Vec<Cid> {
        self.provided.lock().unwrap().clone()
    }

    fn unprovided(&self) -> Vec<Cid> {
        self.unprovided.lock().unwrap().clone()
    }

    fn puts(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.puts.lock().unwrap().clone()
    }

    /// Reports how a staged put stands: `peers` hold the record, and the put is over or not.
    fn stage(&self, which: usize, peers: usize, done: bool) {
        let started = self.started.lock().unwrap();
        started[which].send_replace(PutSnapshot { peers, done });
    }
}

#[async_trait]
impl PublishNet for MockNet {
    async fn provide(&self, root: Cid) -> Result<(), NetError> {
        if self.too_many.load(Ordering::SeqCst) {
            return Err(NetError::TooMany);
        }
        self.provided.lock().unwrap().push(root);
        Ok(())
    }

    async fn unprovide(&self, root: Cid) {
        self.unprovided.lock().unwrap().push(root);
    }

    async fn put_record(&self, key: Vec<u8>, value: Vec<u8>) -> Result<usize, NetError> {
        if self.no_dht.load(Ordering::SeqCst) {
            return Err(NetError::NoDht);
        }
        self.puts.lock().unwrap().push((key, value));
        let wait = self.put_millis.load(Ordering::SeqCst);
        if wait > 0 {
            tokio::time::sleep(Duration::from_millis(wait)).await;
        }
        let empty = self.empty_puts.load(Ordering::SeqCst);
        if empty > 0 {
            if empty != usize::MAX {
                self.empty_puts.fetch_sub(1, Ordering::SeqCst);
            }
            return Ok(0);
        }
        Ok(self.peers.load(Ordering::SeqCst))
    }

    async fn start_put(&self, key: Vec<u8>, value: Vec<u8>) -> Result<PutWatch, NetError> {
        if !self.staged.load(Ordering::SeqCst) {
            let peers = self.put_record(key, value).await?;
            let (_, watch) = tokio::sync::watch::channel(PutSnapshot { peers, done: true });
            return Ok(watch);
        }
        if self.no_dht.load(Ordering::SeqCst) {
            return Err(NetError::NoDht);
        }
        self.puts.lock().unwrap().push((key, value));
        let (sender, watch) = tokio::sync::watch::channel(PutSnapshot::default());
        self.started.lock().unwrap().push(sender);
        Ok(watch)
    }

    fn note_sequence(&self, name: &str, sequence: u64) {
        self.noted.lock().unwrap().push((name.to_string(), sequence));
    }

    fn note_record(&self, name: &str, record: &IpnsRecord, kept: bool) {
        self.held.lock().unwrap().push((name.to_string(), record.sequence, kept));
    }

    fn forget_kept(&self, name: &str) {
        self.forgotten.lock().unwrap().push(name.to_string());
    }

    async fn status(&self) -> Option<NodeStatus> {
        self.status.lock().unwrap().clone()
    }

    async fn providers(
        &self,
        _cid: Cid,
        within: Duration,
        max: usize,
    ) -> Result<ProviderLookup, NetError> {
        self.asked_providers.lock().unwrap().push((within, max));
        let wait = self.lookup_millis.load(Ordering::SeqCst);
        if wait > 0 {
            tokio::time::sleep(Duration::from_millis(wait)).await;
        }
        if self.lookup_down.load(Ordering::SeqCst) {
            return Err(NetError::Unavailable("the DHT is down".into()));
        }
        let providers = self
            .found
            .lock()
            .unwrap()
            .iter()
            .map(|(peer, addrs)| Provider::from_parts(Some(peer.clone()), addrs.clone()).unwrap())
            .collect();
        Ok(ProviderLookup {
            providers,
            complete: self.found_complete.load(Ordering::SeqCst),
        })
    }

    async fn highest_sequence(&self, _name: &str, _within: Duration) -> Result<Option<u64>, NetError> {
        if self.network_down.load(Ordering::SeqCst) {
            return Err(NetError::Unavailable("the routers do not answer".into()));
        }
        Ok(*self.network_sequence.lock().unwrap())
    }
}

/// A caller that names a partition only: for the routes that work on pins.
const A: [(&str, &str); 1] = [("x-orivon-partition", "site-a")];
const B: [(&str, &str); 1] = [("x-orivon-partition", "site-b")];
/// A caller that names a key scope only: for the routes that work on keys.
const KA: [(&str, &str); 1] = [("x-orivon-keys", "keys-a")];
const KB: [(&str, &str); 1] = [("x-orivon-keys", "keys-b")];
/// A caller that names both: the publish route checks the root in the partition and the key in
/// the scope.
const AK: [(&str, &str); 2] = [("x-orivon-partition", "site-a"), ("x-orivon-keys", "keys-a")];
const BK: [(&str, &str); 2] = [("x-orivon-partition", "site-b"), ("x-orivon-keys", "keys-b")];

fn quick() -> Limits {
    Limits {
        deadline: Duration::from_millis(60),
        retry: Duration::from_millis(5),
        ..Limits::default()
    }
}

struct Rig {
    store: SqliteBlockStore,
    net: Arc<MockNet>,
    publisher: Publisher,
}

impl Rig {
    fn new() -> Self {
        Self::with(quick())
    }

    fn with(limits: Limits) -> Self {
        Self::on(SqliteBlockStore::in_memory(64 * 1024 * 1024).unwrap(), limits)
    }

    fn on(store: SqliteBlockStore, limits: Limits) -> Self {
        let net = MockNet::new();
        let publisher = Publisher::new(store.clone(), net.clone(), limits);
        Self {
            store,
            net,
            publisher,
        }
    }

    fn app(&self) -> Router {
        routes(self.publisher.clone())
    }

    /// Pins one raw block in `partition` and returns its CID.
    fn pin(&self, partition: &str, bytes: &[u8]) -> Cid {
        let store = self.store.scoped(BlockPartition::keyed(partition).unwrap());
        let cid = cid_from_data(CODEC_RAW, bytes);
        store.put_block(&cid, bytes).unwrap();
        store.pin(&cid, &[cid], u64::MAX).unwrap();
        cid
    }

    async fn call(
        &self,
        method: reqwest::Method,
        uri: &str,
        headers: &[(&str, &str)],
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        call(self.app(), method, uri, headers, body).await
    }

    async fn post(
        &self,
        uri: &str,
        headers: &[(&str, &str)],
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        self.call(reqwest::Method::POST, uri, headers, body).await
    }

    async fn get(&self, uri: &str, headers: &[(&str, &str)]) -> (StatusCode, serde_json::Value) {
        self.call(reqwest::Method::GET, uri, headers, serde_json::Value::Null)
            .await
    }

    async fn delete(&self, uri: &str, headers: &[(&str, &str)]) -> (StatusCode, serde_json::Value) {
        self.call(
            reqwest::Method::DELETE,
            uri,
            headers,
            serde_json::Value::Null,
        )
        .await
    }

    async fn key(&self, headers: &[(&str, &str)], label: &str) -> String {
        let (status, body) = self
            .post("/orivon/ipns/keys", headers, serde_json::json!({ "label": label }))
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["name"].as_str().unwrap().to_string()
    }
}

async fn call(
    app: Router,
    method: reqwest::Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let mut request = reqwest::Client::new().request(method, format!("http://{addr}{uri}"));
    if !body.is_null() {
        request = request.body(body.to_string());
    }
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = request.send().await.unwrap();
    let status = response.status();
    let text = response.text().await.unwrap();
    server.abort();
    (
        status,
        serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text)),
    )
}

fn status_with(announced: &[(&Cid, Option<u64>)], relays: bool) -> NodeStatus {
    NodeStatus {
        peer: libp2p_identity::PeerId::random(),
        listen: Vec::new(),
        external: Vec::new(),
        relays: if relays {
            vec!["/ip4/203.0.113.7/tcp/4001/p2p-circuit".parse().unwrap()]
        } else {
            Vec::new()
        },
        reachability: Reachability::Unknown,
        providing: announced
            .iter()
            .map(|(cid, announced)| ProvidingEntry {
                cid: cid.to_string(),
                announced: *announced,
            })
            .collect(),
        punch: None,
    }
}

#[tokio::test]
async fn every_route_needs_the_header_it_works_on() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"site");
    let provide = format!("/orivon/provide/{cid}");
    let publish = serde_json::json!({ "label": "site", "cid": cid.to_string() });
    let routes: [(reqwest::Method, String, serde_json::Value); 7] = [
        (reqwest::Method::POST, provide.clone(), serde_json::json!({})),
        (reqwest::Method::DELETE, provide, serde_json::json!({})),
        (reqwest::Method::GET, "/orivon/provided".to_string(), serde_json::json!({})),
        (reqwest::Method::POST, "/orivon/ipns/keys".to_string(), serde_json::json!({ "label": "site" })),
        (reqwest::Method::GET, "/orivon/ipns/keys".to_string(), serde_json::json!({})),
        (reqwest::Method::DELETE, "/orivon/ipns/keys/site".to_string(), serde_json::json!({})),
        (reqwest::Method::POST, "/orivon/ipns/publish".to_string(), publish),
    ];
    // What each route needs: the pin routes the partition, the key routes the key scope, and the
    // publish route both.
    let needs: [(&[(&str, &str)], &[(&str, &str)]); 7] = [
        (&A[..], &KA[..]),
        (&A[..], &KA[..]),
        (&A[..], &KA[..]),
        (&KA[..], &A[..]),
        (&KA[..], &A[..]),
        (&KA[..], &A[..]),
        (&AK[..], &A[..]),
    ];
    for ((method, uri, body), (needed, other)) in routes.iter().zip(needs) {
        let (status, _) = rig.call(method.clone(), uri, &[], body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {uri} without a header");
        let (status, _) = rig.call(method.clone(), uri, other, body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {uri} with the other header only");
        assert_ne!(
            rig.call(method.clone(), uri, needed, body.clone()).await.0,
            StatusCode::BAD_REQUEST,
            "{method} {uri} with its header"
        );
    }
    let (status, _) = rig
        .post(
            "/orivon/ipns/publish",
            &KA,
            serde_json::json!({ "label": "site", "cid": cid.to_string() }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "publish needs the partition as well");
    assert!(rig.net.puts().is_empty());
}

#[tokio::test]
async fn a_key_scope_is_a_header_of_the_same_shape_as_a_partition() {
    let rig = Rig::new();
    let body = serde_json::json!({ "label": "site" });
    for bad in ["", "has space", "with.dot", &"x".repeat(129)] {
        let (status, _) = rig.post("/orivon/ipns/keys", &[("x-orivon-keys", bad)], body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad:?}");
    }
    let (status, _) = rig
        .post("/orivon/ipns/keys", &[("x-orivon-keys", "a"), ("x-orivon-keys", "b")], body.clone())
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "two of the header");
    for good in ["a", "Scope_9-z", &"x".repeat(128)] {
        let (status, reply) = rig.post("/orivon/ipns/keys", &[("x-orivon-keys", good)], body.clone()).await;
        assert_eq!(status, StatusCode::OK, "{good:?}: {reply}");
    }
}

#[tokio::test]
async fn only_a_root_the_caller_pinned_can_be_provided() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"the site");
    let (status, _) = rig.post(&format!("/orivon/provide/{cid}"), &B, serde_json::Value::Null).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "another partition's pin is not the caller's");
    assert!(rig.net.provided().is_empty(), "nothing is announced for a refused call");

    let (status, body) = rig.post(&format!("/orivon/provide/{cid}"), &A, serde_json::Value::Null).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["cid"], cid.to_string());
    assert_eq!(body["blocks"], 1);
    assert_eq!(rig.net.provided(), vec![cid]);

    let loose = cid_from_data(CODEC_RAW, b"cached only");
    rig.store
        .scoped(BlockPartition::keyed("site-a").unwrap())
        .put_block(&loose, b"cached only")
        .unwrap();
    let (status, _) = rig.post(&format!("/orivon/provide/{loose}"), &A, serde_json::Value::Null).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "a cached block is not a pin");
    let (status, _) = rig.post("/orivon/provide/not-a-cid", &A, serde_json::Value::Null).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_partition_provides_no_more_roots_than_its_cap() {
    let rig = Rig::with(Limits {
        provided_per_partition: 1,
        ..quick()
    });
    let one = rig.pin("site-a", b"one");
    let two = rig.pin("site-a", b"two");
    let other = rig.pin("site-b", b"other");
    assert_eq!(rig.post(&format!("/orivon/provide/{one}"), &A, serde_json::Value::Null).await.0, StatusCode::ACCEPTED);
    assert_eq!(rig.post(&format!("/orivon/provide/{two}"), &A, serde_json::Value::Null).await.0, StatusCode::INSUFFICIENT_STORAGE);
    assert_eq!(rig.post(&format!("/orivon/provide/{one}"), &A, serde_json::Value::Null).await.0, StatusCode::ACCEPTED, "a repeat is not a second root");
    assert_eq!(rig.post(&format!("/orivon/provide/{other}"), &B, serde_json::Value::Null).await.0, StatusCode::ACCEPTED, "the cap is each partition's own");
    assert_eq!(rig.net.provided().iter().filter(|cid| **cid == two).count(), 0);
}

#[tokio::test]
async fn a_node_that_announces_as_many_as_it_may_refuses_and_keeps_no_row() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"site");
    rig.net.too_many.store(true, Ordering::SeqCst);
    let (status, _) = rig.post(&format!("/orivon/provide/{cid}"), &A, serde_json::Value::Null).await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    let (_, body) = rig.get("/orivon/provided", &A).await;
    assert_eq!(body["provided"], serde_json::json!([]));
}

#[tokio::test]
async fn the_list_is_the_callers_own_and_says_when_a_root_was_announced() {
    let rig = Rig::new();
    let mine = rig.pin("site-a", b"mine");
    let theirs = rig.pin("site-b", b"theirs");
    rig.post(&format!("/orivon/provide/{mine}"), &A, serde_json::Value::Null).await;
    rig.post(&format!("/orivon/provide/{theirs}"), &B, serde_json::Value::Null).await;

    let (_, body) = rig.get("/orivon/provided", &A).await;
    assert_eq!(body["provided"].as_array().unwrap().len(), 1);
    assert_eq!(body["provided"][0]["cid"], mine.to_string());
    assert_eq!(body["provided"][0]["announced"], serde_json::Value::Null);
    assert_eq!(body["reachable"], false);

    *rig.net.status.lock().unwrap() = Some(status_with(&[(&mine, Some(1_700_000_000_000))], true));
    let (_, body) = rig.get("/orivon/provided", &A).await;
    assert_eq!(body["provided"][0]["announced"], 1_700_000_000_000u64);
    assert_eq!(body["reachable"], true);
    let (_, body) = rig.get("/orivon/provided", &B).await;
    assert_eq!(body["provided"][0]["cid"], theirs.to_string());
    assert_eq!(body["provided"][0]["announced"], serde_json::Value::Null);
}

#[tokio::test]
async fn unproviding_stops_the_announcement_unless_another_partition_still_provides_the_root() {
    let rig = Rig::new();
    let in_a = rig.pin("site-a", b"same bytes");
    let in_b = rig.pin("site-b", b"same bytes");
    assert_eq!(in_a, in_b);
    rig.post(&format!("/orivon/provide/{in_a}"), &A, serde_json::Value::Null).await;
    rig.post(&format!("/orivon/provide/{in_a}"), &B, serde_json::Value::Null).await;

    let (status, _) = rig.delete(&format!("/orivon/provide/{in_a}"), &A).await;
    assert_eq!(status, StatusCode::OK);
    assert!(rig.net.unprovided().is_empty(), "b still provides it");
    let (status, _) = rig.delete(&format!("/orivon/provide/{in_a}"), &A).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "a no longer provides it");
    let (status, _) = rig.delete(&format!("/orivon/provide/{in_a}"), &B).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rig.net.unprovided(), vec![in_a]);
}

#[tokio::test]
async fn a_caller_cannot_unprovide_what_only_another_partition_provides() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"site");
    rig.post(&format!("/orivon/provide/{cid}"), &A, serde_json::Value::Null).await;
    let (status, _) = rig.delete(&format!("/orivon/provide/{cid}"), &B).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(rig.net.unprovided().is_empty());
    assert_eq!(
        rig.get("/orivon/provided", &A).await.1["provided"].as_array().unwrap().len(),
        1
    );
}

#[tokio::test]
async fn a_root_whose_pin_was_dropped_is_no_longer_provided() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"site");
    rig.post(&format!("/orivon/provide/{cid}"), &A, serde_json::Value::Null).await;
    rig.store
        .scoped(BlockPartition::keyed("site-a").unwrap())
        .unpin(&cid)
        .unwrap();
    assert!(rig.store.provided_block(&cid).unwrap().is_none(), "its blocks are not served at once");
    let (_, body) = rig.get("/orivon/provided", &A).await;
    assert_eq!(body["provided"], serde_json::json!([]));
    assert_eq!(rig.net.unprovided(), vec![cid]);
}

#[tokio::test]
async fn a_node_that_starts_announces_what_is_still_provided_and_pinned() {
    let rig = Rig::new();
    let kept = rig.pin("site-a", b"kept");
    let lost = rig.pin("site-b", b"lost");
    for (partition, cid) in [("site-a", kept), ("site-b", lost)] {
        rig.store
            .scoped(BlockPartition::keyed(partition).unwrap())
            .provide(&cid, 4)
            .unwrap();
    }
    rig.store
        .scoped(BlockPartition::keyed("site-b").unwrap())
        .unpin(&lost)
        .unwrap();
    let again = Publisher::new(rig.store.clone(), rig.net.clone(), quick());
    again.resume().await;
    assert_eq!(rig.net.provided(), vec![kept]);
    assert_eq!(rig.net.unprovided(), vec![lost]);
}

#[tokio::test]
async fn a_key_is_made_once_per_label_belongs_to_its_scope_and_is_capped() {
    let rig = Rig::with(Limits {
        keys_per_partition: 2,
        ..quick()
    });
    let first = rig.key(&KA, "site").await;
    assert_eq!(rig.key(&KA, "site").await, first, "asking twice is one key");
    assert_ne!(rig.key(&KB, "site").await, first, "b's key of that label is its own");
    assert!(first.starts_with("k51"));
    rig.key(&KA, "other").await;
    let (status, _) = rig
        .post("/orivon/ipns/keys", &KA, serde_json::json!({ "label": "third" }))
        .await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);

    let (_, body) = rig.get("/orivon/ipns/keys", &KA).await;
    assert_eq!(body["keys"].as_array().unwrap().len(), 2);
    let (_, body) = rig.get("/orivon/ipns/keys", &KB).await;
    assert_eq!(body["keys"].as_array().unwrap().len(), 1);

    assert_eq!(rig.delete("/orivon/ipns/keys/site", &KA).await.0, StatusCode::OK);
    assert_eq!(rig.delete("/orivon/ipns/keys/site", &KA).await.0, StatusCode::NOT_FOUND);
    assert_eq!(rig.get("/orivon/ipns/keys", &KB).await.1["keys"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn bad_labels_and_bodies_are_refused() {
    let rig = Rig::new();
    for body in [
        serde_json::json!({}),
        serde_json::json!({ "label": "" }),
        serde_json::json!({ "label": "has space" }),
        serde_json::json!({ "label": "x".repeat(65) }),
        serde_json::json!({ "label": 7 }),
    ] {
        assert_eq!(rig.post("/orivon/ipns/keys", &KA, body).await.0, StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn publishing_signs_a_record_the_name_verifies_and_sends_it_to_the_peers_closest_to_it() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"the site");
    let name = rig.key(&KA, "site").await;
    let (status, body) = rig
        .post(
            "/orivon/ipns/publish",
            &AK,
            serde_json::json!({ "label": "site", "cid": cid.to_string() }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["name"], name);
    assert_eq!(body["cid"], cid.to_string());
    assert_eq!(body["sequence"], 0);
    assert_eq!(body["peers"], 3);

    let puts = rig.net.puts();
    assert_eq!(puts.len(), 1);
    assert_eq!(puts[0].0, ipns_dht_record_key(&name).unwrap());
    let read = verify_ipns_record(&name, &puts[0].1).unwrap();
    assert_eq!(read.value, format!("/ipfs/{cid}"));
    assert_eq!(read.sequence, 0);
    let ends = body["validUntil"].as_u64().unwrap();
    assert!(ends > now_secs() + 47 * 3600 && ends <= now_secs() + 48 * 3600);

    let (_, listed) = rig.get("/orivon/ipns/keys", &KA).await;
    assert_eq!(listed["keys"][0]["cid"], cid.to_string());
    assert_eq!(listed["keys"][0]["sequence"], 0);
    assert!(listed["keys"][0]["published"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn every_publish_of_a_key_has_a_higher_sequence() {
    let rig = Rig::new();
    let one = rig.pin("site-a", b"version one");
    let two = rig.pin("site-a", b"version two");
    let name = rig.key(&KA, "site").await;
    for (cid, sequence) in [(one, 0), (two, 1), (one, 2)] {
        let (status, body) = rig
            .post(
                "/orivon/ipns/publish",
                &AK,
                serde_json::json!({ "label": "site", "cid": cid.to_string() }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["sequence"], sequence);
    }
    let last = rig.net.puts().pop().unwrap().1;
    let read = verify_ipns_record(&name, &last).unwrap();
    assert_eq!((read.sequence, read.value), (2, format!("/ipfs/{one}")));
}

#[tokio::test]
async fn a_name_is_published_only_for_the_scopes_key_and_the_partitions_pin() {
    let rig = Rig::new();
    let mine = rig.pin("site-a", b"mine");
    let theirs = rig.pin("site-b", b"theirs");
    rig.key(&KA, "site").await;
    let publish = |headers: &'static [(&'static str, &'static str)], label: &str, cid: &Cid| {
        let body = serde_json::json!({ "label": label, "cid": cid.to_string() });
        let rig = &rig;
        async move { rig.post("/orivon/ipns/publish", headers, body).await.0 }
    };
    assert_eq!(publish(&BK, "site", &theirs).await, StatusCode::NOT_FOUND, "scope b has no key of scope a");
    assert_eq!(publish(&AK, "site", &theirs).await, StatusCode::NOT_FOUND, "partition a has not pinned b's root");
    assert_eq!(publish(&AK, "nope", &mine).await, StatusCode::NOT_FOUND);
    assert!(rig.net.puts().is_empty(), "nothing was sent for a refused call");
    assert_eq!(publish(&AK, "site", &mine).await, StatusCode::OK);
}

#[tokio::test]
async fn one_scope_cannot_list_delete_or_publish_with_the_keys_of_another() {
    let rig = Rig::new();
    let pinned = rig.pin("site-a", b"site");
    let name = rig.key(&KA, "site").await;
    let (status, listed) = rig.get("/orivon/ipns/keys", &KB).await;
    assert_eq!((status, listed["keys"].as_array().unwrap().len()), (StatusCode::OK, 0));
    assert_eq!(rig.delete("/orivon/ipns/keys/site", &KB).await.0, StatusCode::NOT_FOUND);
    let both = [("x-orivon-partition", "site-a"), ("x-orivon-keys", "keys-b")];
    let (status, _) = rig
        .post("/orivon/ipns/publish", &both, serde_json::json!({ "label": "site", "cid": pinned.to_string() }))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "the partition owns the pin, not the key");
    assert!(rig.net.puts().is_empty());
    assert_eq!(rig.get("/orivon/ipns/keys", &KA).await.1["keys"][0]["name"], name, "a's key is untouched");

    // The two headers are independent: a key of one scope publishes a root pinned in any partition
    // the request names, and the same root pinned in none of them is refused.
    let elsewhere = rig.pin("site-b", b"another partition's site");
    let in_b = [("x-orivon-partition", "site-b"), ("x-orivon-keys", "keys-a")];
    let (status, body) = rig
        .post("/orivon/ipns/publish", &in_b, serde_json::json!({ "label": "site", "cid": elsewhere.to_string() }))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _) = rig
        .post("/orivon/ipns/publish", &AK, serde_json::json!({ "label": "site", "cid": elsewhere.to_string() }))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "pinned in b, not in a");
}

#[tokio::test]
async fn a_publish_tries_again_while_the_dht_has_no_peer_to_store_at() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"site");
    rig.key(&KA, "site").await;
    rig.net.empty_puts.store(3, Ordering::SeqCst);
    let (status, body) = rig
        .post(
            "/orivon/ipns/publish",
            &AK,
            serde_json::json!({ "label": "site", "cid": cid.to_string() }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(rig.net.puts().len(), 4);
}

#[tokio::test]
async fn a_publish_no_peer_took_answers_504_keeps_the_record_and_the_node_sends_it_again() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"site");
    let name = rig.key(&KA, "site").await;
    rig.net.empty_puts.store(usize::MAX, Ordering::SeqCst);
    let (status, _) = rig
        .post(
            "/orivon/ipns/publish",
            &AK,
            serde_json::json!({ "label": "site", "cid": cid.to_string() }),
        )
        .await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    let (_, listed) = rig.get("/orivon/ipns/keys", &KA).await;
    assert_eq!(listed["keys"][0]["cid"], cid.to_string(), "the record is kept");
    assert_eq!(listed["keys"][0]["published"], serde_json::Value::Null);

    let before = rig.net.puts().len();
    rig.net.empty_puts.store(0, Ordering::SeqCst);
    rig.publisher.republish_due().await;
    assert_eq!(rig.net.puts().len(), before + 1, "a record no peer took is due at once");
    let last = rig.net.puts().pop().unwrap().1;
    assert_eq!(verify_ipns_record(&name, &last).unwrap().sequence, 1);
    assert!(rig.get("/orivon/ipns/keys", &KA).await.1["keys"][0]["published"].as_u64().is_some());
}

#[tokio::test]
async fn a_record_that_was_taken_is_made_again_only_when_it_is_due() {
    let rig = Rig::with(Limits {
        republish_every: Duration::from_secs(3600),
        ..quick()
    });
    let cid = rig.pin("site-a", b"site");
    let name = rig.key(&KA, "site").await;
    rig.post(
        "/orivon/ipns/publish",
        &AK,
        serde_json::json!({ "label": "site", "cid": cid.to_string() }),
    )
    .await;
    rig.publisher.republish_due().await;
    assert_eq!(rig.net.puts().len(), 1, "not due an hour before it is");

    // The node starts again with the same database: its run has sent nothing yet.
    let restarted = Publisher::new(rig.store.clone(), rig.net.clone(), quick());
    restarted.republish_due().await;
    let puts = rig.net.puts();
    assert_eq!(puts.len(), 2);
    let again = verify_ipns_record(&name, &puts[1].1).unwrap();
    assert_eq!((again.sequence, again.value), (1, format!("/ipfs/{cid}")));
}

#[tokio::test]
async fn a_record_is_republished_with_the_period_it_is_configured_with() {
    let rig = Rig::with(Limits {
        republish_every: Duration::ZERO,
        ..quick()
    });
    let cid = rig.pin("site-a", b"site");
    rig.key(&KA, "site").await;
    rig.post(
        "/orivon/ipns/publish",
        &AK,
        serde_json::json!({ "label": "site", "cid": cid.to_string() }),
    )
    .await;
    rig.publisher.republish_due().await;
    rig.publisher.republish_due().await;
    assert_eq!(rig.net.puts().len(), 3);
}

#[tokio::test]
async fn a_key_that_never_published_is_never_sent() {
    let rig = Rig::new();
    rig.key(&KA, "site").await;
    rig.publisher.republish_due().await;
    assert!(rig.net.puts().is_empty());
}

#[tokio::test]
async fn a_deleted_key_is_not_republished() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"site");
    rig.key(&KA, "site").await;
    rig.post(
        "/orivon/ipns/publish",
        &AK,
        serde_json::json!({ "label": "site", "cid": cid.to_string() }),
    )
    .await;
    rig.delete("/orivon/ipns/keys/site", &KA).await;
    let restarted = Publisher::new(rig.store.clone(), rig.net.clone(), quick());
    restarted.republish_due().await;
    assert_eq!(rig.net.puts().len(), 1);
}

#[tokio::test]
async fn health_names_provide_ipns_sealed_keys_providers_ipns_put_and_addresses_after_the_features_the_node_already_has() {
    let rig = Rig::new();
    let app = with_features(kept_router(rig.store.clone()).merge(routes(rig.publisher.clone())));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let response = reqwest::get(format!("http://{addr}/health")).await.unwrap();
    server.abort();
    assert_eq!(
        response.headers().get("x-orivon-node-features").unwrap(),
        "add,pin,car,provide,ipns,sealed-keys,providers,ipns-put,addresses,ipns-not-found-checked,ipns-put-once,ipns-put-background,ipns-lifetime,ipns-publish-background"
    );
}

#[tokio::test]
async fn health_names_punch_last_when_the_node_was_started_to_punch() {
    let rig = Rig::new();
    let app = with_punch_feature(with_features(
        kept_router(rig.store.clone()).merge(routes(rig.publisher.clone())),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let response = reqwest::get(format!("http://{addr}/health")).await.unwrap();
    server.abort();
    assert_eq!(
        response.headers().get("x-orivon-node-features").unwrap(),
        "add,pin,car,provide,ipns,sealed-keys,providers,ipns-put,addresses,ipns-not-found-checked,ipns-put-once,ipns-put-background,ipns-lifetime,ipns-publish-background,punch"
    );
}

#[test]
fn a_lookup_that_did_not_finish_is_not_a_network_that_holds_no_record() {
    let record = IpnsRecord {
        value: "/ipfs/bafkqaddwgevxmmraojswg33smq".into(),
        sequence: 7,
        validity: None,
        ttl: 0,
        raw: Vec::new(),
    };
    assert_eq!(sequence_read(Ok(record)).unwrap(), Some(7));
    assert_eq!(
        sequence_read(Err(NamesysError::NotFound("k51a".into()))).unwrap(),
        None
    );
    for failure in [
        NamesysError::LookupIncomplete("DHT record lookup timed out".into()),
        NamesysError::LookupIncomplete("no valid DHT bootstrap peers".into()),
    ] {
        assert!(matches!(
            sequence_read(Err(failure)),
            Err(NetError::Unavailable(_))
        ));
    }
}

fn punch_status(state: PunchState, candidate: Option<&str>) -> NodeStatus {
    let mut status = status_with(&[], false);
    status.punch = Some(orivon_ipfs_serve::PunchStatus {
        state,
        candidate: candidate.map(|address| address.parse().unwrap()),
        relays_known: 12,
        relays_held: 2,
        punched: 3,
        failed: 1,
    });
    status
}

#[tokio::test]
async fn the_list_says_whether_a_punch_can_work_and_the_counts_name_no_address() {
    let rig = Rig::new();
    let (_, body) = rig.get("/orivon/provided", &A).await;
    assert_eq!(body["punch"], "off", "a node that was not started to punch");
    let (_, shown) = rig.get("/orivon/publishing", &[]).await;
    assert!(shown.get("punch").is_none(), "{shown}");

    for (state, name) in [
        (PunchState::Checking, "checking"),
        (PunchState::Ready, "ready"),
        (PunchState::SymmetricNat, "symmetric-nat"),
        (PunchState::NoPublicRelay, "no-public-relay"),
    ] {
        *rig.net.status.lock().unwrap() = Some(punch_status(state, Some("/ip4/198.51.100.9/tcp/4242")));
        let (_, body) = rig.get("/orivon/provided", &A).await;
        assert_eq!(body["punch"], name);
    }

    let (_, shown) = rig.get("/orivon/publishing", &[]).await;
    assert_eq!(
        shown["punch"],
        serde_json::json!({
            "state": "no-public-relay", "relaysKnown": 12, "relaysHeld": 2, "punched": 3, "failed": 1
        })
    );
    assert!(!shown.to_string().contains("198.51.100.9"), "{shown}");
}

#[tokio::test]
async fn a_peers_want_is_answered_only_from_the_blocks_of_a_root_that_is_provided() {
    let rig = Rig::new();
    let provided = rig.pin("site-a", b"a provided page");
    let pinned_only = rig.pin("site-a", b"pinned and kept private");
    let other = rig.pin("site-b", b"another site");
    let kept = orivon_ipfs_serve::KeptBlocks::default().with_lender(lender(rig.store.clone()));
    assert!(kept.get(&provided).is_none(), "nothing is offered before a provide");
    rig.post(&format!("/orivon/provide/{provided}"), &A, serde_json::Value::Null).await;
    assert_eq!(&kept.get(&provided).unwrap()[..], b"a provided page");
    assert!(kept.get(&pinned_only).is_none());
    assert!(kept.get(&other).is_none());
    rig.delete(&format!("/orivon/provide/{provided}"), &A).await;
    assert!(kept.get(&provided).is_none(), "and nothing once it is withdrawn");
}

#[tokio::test]
async fn a_tick_while_a_first_publish_is_being_sent_makes_no_second_record() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"site");
    let name = rig.key(&KA, "site").await;
    rig.net.put_millis.store(40, Ordering::SeqCst);
    let body = serde_json::json!({ "label": "site", "cid": cid.to_string() });
    let publish = rig.post("/orivon/ipns/publish", &AK, body);
    let tick = async {
        tokio::time::sleep(Duration::from_millis(10)).await;
        rig.publisher.republish_due().await;
    };
    let ((status, _), ()) = tokio::join!(publish, tick);
    assert_eq!(status, StatusCode::OK);
    let puts = rig.net.puts();
    assert_eq!(puts.len(), 1, "the tick left the key to the send under way");
    assert_eq!(verify_ipns_record(&name, &puts[0].1).unwrap().sequence, 0);
    rig.publisher.republish_due().await;
    assert_eq!(rig.net.puts().len(), 1, "and the key is not due afterwards");
}

#[tokio::test]
async fn two_publishes_of_one_key_at_once_take_two_sequence_numbers_in_turn() {
    let rig = Rig::new();
    let first = rig.pin("site-a", b"one");
    let second = rig.pin("site-a", b"two");
    let name = rig.key(&KA, "site").await;
    rig.net.put_millis.store(20, Ordering::SeqCst);
    let one = rig.post(
        "/orivon/ipns/publish",
        &AK,
        serde_json::json!({ "label": "site", "cid": first.to_string() }),
    );
    let two = rig.post(
        "/orivon/ipns/publish",
        &AK,
        serde_json::json!({ "label": "site", "cid": second.to_string() }),
    );
    let ((a, _), (b, _)) = tokio::join!(one, two);
    assert_eq!((a, b), (StatusCode::OK, StatusCode::OK));
    let mut sequences: Vec<u64> = rig
        .net
        .puts()
        .iter()
        .map(|(_, value)| verify_ipns_record(&name, value).unwrap().sequence)
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, vec![0, 1]);
}

fn unpin(rig: &Rig, partition: &str, cid: &Cid) {
    rig.store
        .scoped(BlockPartition::keyed(partition).unwrap())
        .unpin(cid)
        .unwrap();
}

async fn publish_site(rig: &Rig, headers: &[(&str, &str)], cid: &Cid) {
    let (status, body) = rig
        .post(
            "/orivon/ipns/publish",
            headers,
            serde_json::json!({ "label": "site", "cid": cid.to_string() }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn counts(rig: &Rig) -> serde_json::Value {
    rig.get("/orivon/publishing", &[]).await.1["republishes"].clone()
}

// T8
#[tokio::test]
async fn a_key_whose_root_is_no_longer_pinned_is_kept_and_not_sent_until_it_is_pinned_again() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"the site");
    let name = rig.key(&KA, "site").await;
    publish_site(&rig, &AK, &cid).await;
    assert_eq!(rig.net.puts().len(), 1);

    unpin(&rig, "site-a", &cid);
    // A restart: the run has sent nothing, so the key is due at once.
    let restarted = Publisher::new(rig.store.clone(), rig.net.clone(), quick());
    restarted.republish_due().await;
    restarted.republish_due().await;
    assert_eq!(rig.net.puts().len(), 1, "nothing is sent for a root nobody pins");
    let kept = rig.get("/orivon/ipns/keys", &KA).await.1;
    assert_eq!(kept["keys"][0]["name"], name, "the key and its record are kept");
    assert_eq!(kept["keys"][0]["cid"], cid.to_string());
    let shown = publishing_of(&restarted).await;
    assert_eq!(shown["republishes"]["skipped"], 1, "counted once for the time it was left");
    assert_eq!(shown["names"], 0);

    rig.pin("site-a", b"the site");
    restarted.republish_due().await;
    let puts = rig.net.puts();
    assert_eq!(puts.len(), 2, "sent again as soon as the root is pinned again");
    let again = verify_ipns_record(&name, &puts[1].1).unwrap();
    assert_eq!((again.sequence, again.value), (1, format!("/ipfs/{cid}")));
    let shown = publishing_of(&restarted).await;
    assert_eq!((shown["republishes"]["ok"].clone(), shown["names"].clone()), (1.into(), 1.into()));
}

async fn publishing_of(publisher: &Publisher) -> serde_json::Value {
    call(
        routes(publisher.clone()),
        reqwest::Method::GET,
        "/orivon/publishing",
        &[],
        serde_json::Value::Null,
    )
    .await
    .1
}

#[tokio::test]
async fn a_root_pinned_in_any_partition_keeps_the_name_republished() {
    let rig = Rig::with(Limits {
        republish_every: Duration::ZERO,
        ..quick()
    });
    let cid = rig.pin("site-a", b"shared bytes");
    rig.pin("site-b", b"shared bytes");
    rig.key(&KA, "site").await;
    publish_site(&rig, &AK, &cid).await;
    unpin(&rig, "site-a", &cid);
    rig.publisher.republish_due().await;
    assert_eq!(rig.net.puts().len(), 2, "b still pins the root");
    unpin(&rig, "site-b", &cid);
    rig.publisher.republish_due().await;
    assert_eq!(rig.net.puts().len(), 2, "and now nobody does");
    assert_eq!(counts(&rig).await["skipped"], 1);
}

// T12
#[tokio::test]
async fn publishing_says_how_the_keys_are_kept_and_counts_without_naming_anything() {
    let rig = Rig::with(Limits {
        republish_every: Duration::ZERO,
        ..quick()
    });
    let (status, empty) = rig.get("/orivon/publishing", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        empty,
        serde_json::json!({
            "keys": "memory", "plainLeft": false, "roots": 0, "names": 0,
            "republishes": { "ok": 0, "no-peer": 0, "failed": 0, "skipped": 0 }
        })
    );

    let site = rig.pin("site-a", b"the site");
    let other = rig.pin("site-b", b"another site");
    let name = rig.key(&KA, "my-label").await;
    for (cid, headers) in [(&site, &A), (&other, &B)] {
        assert_eq!(rig.post(&format!("/orivon/provide/{cid}"), headers, serde_json::Value::Null).await.0, StatusCode::ACCEPTED);
    }
    publish_site_labelled(&rig, "my-label", &AK, &site).await;
    rig.publisher.republish_due().await;
    rig.net.empty_puts.store(usize::MAX, Ordering::SeqCst);
    rig.publisher.republish_due().await;

    let (_, shown) = rig.get("/orivon/publishing", &[]).await;
    assert_eq!(shown["keys"], "memory");
    assert_eq!((shown["roots"].clone(), shown["names"].clone()), (2.into(), 1.into()));
    assert_eq!(shown["republishes"], serde_json::json!({ "ok": 1, "no-peer": 1, "failed": 0, "skipped": 0 }));
    let text = shown.to_string();
    for secret in [site.to_string(), other.to_string(), name, "my-label".into(), "keys-a".into(), "site-a".into(), "site-b".into()] {
        assert!(!text.contains(&secret), "{secret} must not be in {text}");
    }
    let mut fields: Vec<&str> = shown.as_object().unwrap().keys().map(String::as_str).collect();
    fields.sort_unstable();
    assert_eq!(fields, ["keys", "names", "plainLeft", "republishes", "roots"]);

    unpin(&rig, "site-b", &other);
    let (_, shown) = rig.get("/orivon/publishing", &[]).await;
    assert_eq!(shown["roots"], 1, "a root whose pin is gone is not counted");
}

async fn publish_site_labelled(rig: &Rig, label: &str, headers: &[(&str, &str)], cid: &Cid) {
    let (status, body) = rig
        .post(
            "/orivon/ipns/publish",
            headers,
            serde_json::json!({ "label": label, "cid": cid.to_string() }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn a_key_that_does_not_open_is_counted_as_failed_and_the_others_are_still_sent() {
    let dir = tempfile::tempdir().unwrap();
    let vault = KeyVault::open_sealed(&dir.path().join("keys.db"), &KeySecret::from_hex(&"ab".repeat(32)).unwrap()).unwrap();
    let store = SqliteBlockStore::in_memory(64 * 1024 * 1024).unwrap().with_keys(vault);
    let rig = Rig::on(
        store,
        Limits {
            republish_every: Duration::ZERO,
            ..quick()
        },
    );
    let cid = rig.pin("site-a", b"the site");
    let broken = rig.key(&KA, "broken").await;
    let fine = rig.key(&KA, "fine").await;
    for label in ["broken", "fine"] {
        publish_site_labelled(&rig, label, &AK, &cid).await;
    }
    assert_eq!(rig.net.puts().len(), 2);
    // A sealed value that no longer opens, as a damaged file leaves one.
    let raw = rusqlite::Connection::open(dir.path().join("keys.db")).unwrap();
    raw.execute("UPDATE ipns_keys SET sealed = x'00' WHERE label = 'broken'", []).unwrap();
    rig.publisher.republish_due().await;
    let puts = rig.net.puts();
    assert_eq!(puts.len(), 3, "the key that opens is sent");
    assert_eq!(puts[2].0, ipns_dht_record_key(&fine).unwrap());
    assert_ne!(puts[2].0, ipns_dht_record_key(&broken).unwrap());
    let shown = counts(&rig).await;
    assert_eq!((shown["ok"].clone(), shown["failed"].clone()), (1.into(), 1.into()));
    let (_, shown) = rig.get("/orivon/publishing", &[]).await;
    assert_eq!(shown["keys"], "sealed");
}

#[tokio::test]
async fn publishing_reports_a_plain_key_left_in_the_cache_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    {
        let raw = rusqlite::Connection::open(&path).unwrap();
        raw.execute_batch(
            "CREATE TABLE node_identity (id INTEGER PRIMARY KEY CHECK (id = 1), keypair BLOB NOT NULL);
             INSERT INTO node_identity VALUES (1, x'0801124000');",
        )
        .unwrap();
    }
    let store = SqliteBlockStore::open(&path, 64 * 1024 * 1024).unwrap();
    assert!(store.settle_legacy_keys().plain_left);
    let rig = Rig::on(store, quick());
    let (_, shown) = rig.get("/orivon/publishing", &[]).await;
    assert_eq!((shown["keys"].clone(), shown["plainLeft"].clone()), ("memory".into(), true.into()));
}

#[tokio::test]
async fn locked_keys_refuse_every_key_route_and_the_pin_routes_still_work() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys.db");
    let first = KeySecret::from_hex(&"11".repeat(32)).unwrap();
    {
        let vault = KeyVault::open_sealed(&path, &first).unwrap();
        vault.ipns_key_create("keys-a", "site", b"a key", 8).unwrap();
    }
    let before = std::fs::read(&path).unwrap();
    let vault = KeyVault::open_sealed(&path, &KeySecret::from_hex(&"22".repeat(32)).unwrap()).unwrap();
    let store = SqliteBlockStore::in_memory(64 * 1024 * 1024).unwrap().with_keys(vault);
    let rig = Rig::on(store, quick());
    let cid = rig.pin("site-a", b"the site");

    let publish = serde_json::json!({ "label": "site", "cid": cid.to_string() });
    let calls: [(reqwest::Method, &str, &[(&str, &str)], serde_json::Value); 8] = [
        (reqwest::Method::POST, "/orivon/ipns/keys", &KA[..], serde_json::json!({ "label": "new" })),
        (reqwest::Method::GET, "/orivon/ipns/keys", &KA[..], serde_json::Value::Null),
        (reqwest::Method::DELETE, "/orivon/ipns/keys/site", &KA[..], serde_json::Value::Null),
        (reqwest::Method::POST, "/orivon/ipns/publish", &AK[..], publish.clone()),
        (reqwest::Method::POST, "/orivon/ipns/keys", &[][..], serde_json::json!({})),
        (reqwest::Method::GET, "/orivon/ipns/keys", &A[..], serde_json::Value::Null),
        (reqwest::Method::DELETE, "/orivon/ipns/keys/site", &[][..], serde_json::Value::Null),
        (reqwest::Method::POST, "/orivon/ipns/publish", &A[..], publish),
    ];
    for (method, uri, headers, body) in calls {
        let (status, reply) = rig.call(method.clone(), uri, headers, body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method} {uri}");
        assert_eq!(reply, serde_json::json!({ "error": "keys-locked" }), "{method} {uri}");
    }
    assert!(rig.net.puts().is_empty());

    assert_eq!(rig.post(&format!("/orivon/provide/{cid}"), &A, serde_json::Value::Null).await.0, StatusCode::ACCEPTED);
    assert_eq!(rig.get("/orivon/provided", &A).await.1["provided"].as_array().unwrap().len(), 1);
    assert_eq!(rig.delete(&format!("/orivon/provide/{cid}"), &A).await.0, StatusCode::OK);
    rig.publisher.republish_due().await;
    let (status, shown) = rig.get("/orivon/publishing", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(shown["keys"], "locked");
    assert!(std::fs::read(&path).unwrap() == before, "keys.db is as it was");
}

#[tokio::test]
async fn sealed_keys_are_reported_and_survive_the_node_starting_again() {
    let dir = tempfile::tempdir().unwrap();
    let secret = KeySecret::from_hex(&"cd".repeat(32)).unwrap();
    let open = || {
        let vault = KeyVault::open_sealed(&dir.path().join("keys.db"), &secret).unwrap();
        SqliteBlockStore::open(dir.path().join("blocks.db"), 64 * 1024 * 1024).unwrap().with_keys(vault)
    };
    let name = {
        let rig = Rig::on(open(), quick());
        assert_eq!(rig.get("/orivon/publishing", &[]).await.1["keys"], "sealed");
        rig.key(&KA, "site").await
    };
    let rig = Rig::on(open(), quick());
    assert_eq!(rig.key(&KA, "site").await, name, "the same key, so the same name");
}

// The lookup of who provides a CID.

const FOUND_CID: &str = "bafkreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy";

fn found(rig: &Rig, providers: &[(&str, &[&str])], complete: bool) {
    *rig.net.found.lock().unwrap() = providers
        .iter()
        .map(|(peer, addrs)| (peer.to_string(), addrs.iter().map(|addr| addr.to_string()).collect()))
        .collect();
    rig.net.found_complete.store(complete, Ordering::SeqCst);
}

#[tokio::test]
async fn the_providers_of_a_cid_are_listed_with_their_addresses_counted_and_need_no_header() {
    let rig = Rig::new();
    found(
        &rig,
        &[
            ("12D3KooWPeerB", &["/ip4/203.0.113.9/tcp/4001", "/ip4/203.0.113.9/udp/4001/quic-v1"]),
            ("12D3KooWPeerA", &[]),
        ],
        true,
    );
    let (status, body) = rig.get(&format!("/orivon/providers/{FOUND_CID}"), &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        serde_json::json!({
            "providers": [
                { "peer": "12D3KooWPeerA", "addrs": [] },
                { "peer": "12D3KooWPeerB", "addrs": ["/ip4/203.0.113.9/tcp/4001", "/ip4/203.0.113.9/udp/4001/quic-v1"] },
            ],
            "count": 2,
            "complete": true,
        })
    );
}

#[tokio::test]
async fn a_lookup_that_found_nothing_is_an_empty_list_that_says_whether_the_walk_ended() {
    let rig = Rig::new();
    found(&rig, &[], false);
    let (status, body) = rig.get(&format!("/orivon/providers/{FOUND_CID}"), &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, serde_json::json!({ "providers": [], "count": 0, "complete": false }));
    found(&rig, &[], true);
    let (_, body) = rig.get(&format!("/orivon/providers/{FOUND_CID}"), &[]).await;
    assert_eq!(body["complete"], true, "a walk that ended and found no one: nobody provides it");
}

#[tokio::test]
async fn a_provider_named_twice_is_listed_once() {
    let rig = Rig::new();
    found(
        &rig,
        &[("12D3KooWPeerA", &["/ip4/203.0.113.9/tcp/4001"]), ("12D3KooWPeerA", &[])],
        false,
    );
    let (_, body) = rig.get(&format!("/orivon/providers/{FOUND_CID}"), &[]).await;
    assert_eq!(body["count"], 1, "{body}");
}

#[tokio::test]
async fn the_time_and_the_number_a_lookup_may_take_are_bounded() {
    let rig = Rig::new();
    let uri = |query: &str| format!("/orivon/providers/{FOUND_CID}{query}");
    for (query, asked) in [
        ("", (Duration::from_secs(15), 20)),
        ("?timeoutMs=2500&max=3", (Duration::from_millis(2500), 3)),
        ("?timeoutMs=999999&max=999", (Duration::from_secs(30), 32)),
        ("?timeoutMs=1&max=0", (Duration::from_secs(1), 1)),
    ] {
        let (status, body) = rig.get(&uri(query), &[]).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        assert_eq!(rig.net.asked_providers.lock().unwrap().pop(), Some(asked), "{query}");
    }
    for query in ["?timeoutMs=soon", "?max=-1", "?max=2.5"] {
        let (status, _) = rig.get(&uri(query), &[]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}");
    }
    assert!(rig.net.asked_providers.lock().unwrap().is_empty(), "a bad request asks no one");
}

#[tokio::test]
async fn a_bad_cid_is_refused_before_anyone_is_asked() {
    let rig = Rig::new();
    let (status, _) = rig.get("/orivon/providers/not-a-cid", &[]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(rig.net.asked_providers.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_node_that_cannot_ask_the_dht_says_so() {
    let rig = Rig::new();
    rig.net.lookup_down.store(true, Ordering::SeqCst);
    let (status, _) = rig.get(&format!("/orivon/providers/{FOUND_CID}"), &[]).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn lookups_beyond_the_ones_allowed_at_once_are_told_to_wait() {
    let rig = Rig::with(Limits {
        provider_lookups: 1,
        ..quick()
    });
    rig.net.lookup_millis.store(300, Ordering::SeqCst);
    let uri = format!("/orivon/providers/{FOUND_CID}");
    let (first, second) = tokio::join!(rig.get(&uri, &[]), rig.get(&uri, &[]));
    let mut statuses = [first.0, second.0];
    statuses.sort();
    assert_eq!(statuses, [StatusCode::OK, StatusCode::TOO_MANY_REQUESTS]);
    let (status, _) = rig.get(&uri, &[]).await;
    assert_eq!(status, StatusCode::OK, "the place is free again once the lookup ended");
}

// The addresses a peer can dial the node at.

fn addressed(external: &[&str], relays: &[String], listen: &[&str]) -> NodeStatus {
    let mut status = status_with(&[], false);
    status.external = external.iter().map(|text| text.parse().unwrap()).collect();
    status.relays = relays.iter().map(|text| text.parse().unwrap()).collect();
    status.listen = listen.iter().map(|text| text.parse().unwrap()).collect();
    status
}

#[tokio::test]
async fn the_addresses_are_the_external_then_the_relays_then_the_listened_ones_each_ending_in_the_peer_and_need_no_header() {
    let rig = Rig::new();
    let relay_id = libp2p_identity::PeerId::random();
    let mut status = addressed(
        &["/ip4/203.0.113.9/tcp/4001", "/ip6/2001:db8::9/tcp/4001"],
        &[],
        &["/ip4/192.168.1.20/tcp/4001", "/ip4/127.0.0.1/tcp/4001"],
    );
    let peer = status.peer.to_string();
    status.relays = vec![format!(
        "/ip4/198.51.100.5/tcp/4001/p2p/{relay_id}/p2p-circuit/p2p/{peer}"
    )
    .parse()
    .unwrap()];
    *rig.net.status.lock().unwrap() = Some(status);
    let (status, body) = rig.get("/orivon/addresses", &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        serde_json::json!({
            "peer": peer,
            "addresses": [
                format!("/ip4/203.0.113.9/tcp/4001/p2p/{peer}"),
                format!("/ip6/2001:db8::9/tcp/4001/p2p/{peer}"),
                format!("/ip4/198.51.100.5/tcp/4001/p2p/{relay_id}/p2p-circuit/p2p/{peer}"),
                format!("/ip4/192.168.1.20/tcp/4001/p2p/{peer}"),
                format!("/ip4/127.0.0.1/tcp/4001/p2p/{peer}"),
            ],
        })
    );
}

#[tokio::test]
async fn an_address_is_listed_once_and_one_that_cannot_be_dialled_is_left_out() {
    let rig = Rig::new();
    let mut status = addressed(
        &["/ip4/203.0.113.9/tcp/4001"],
        &[],
        &[
            "/ip4/0.0.0.0/tcp/4001",
            "/ip6/::/tcp/4001",
            "/ip4/203.0.113.9/tcp/4001",
            "/ip4/10.0.0.4/tcp/4001",
        ],
    );
    let peer = status.peer.to_string();
    // A circuit address a relay gave without the peer at its end gets it; the same one complete
    // is the same address.
    status.relays = vec![
        "/ip4/198.51.100.5/tcp/4001/p2p-circuit".parse().unwrap(),
        format!("/ip4/198.51.100.5/tcp/4001/p2p-circuit/p2p/{peer}")
            .parse()
            .unwrap(),
    ];
    // An address that already ends in another peer is not the node's.
    let other = libp2p_identity::PeerId::random();
    status
        .listen
        .push(format!("/ip4/192.0.2.1/tcp/4001/p2p/{other}").parse().unwrap());
    *rig.net.status.lock().unwrap() = Some(status);
    let (_, body) = rig.get("/orivon/addresses", &[]).await;
    assert_eq!(
        body["addresses"],
        serde_json::json!([
            format!("/ip4/203.0.113.9/tcp/4001/p2p/{peer}"),
            format!("/ip4/198.51.100.5/tcp/4001/p2p-circuit/p2p/{peer}"),
            format!("/ip4/10.0.0.4/tcp/4001/p2p/{peer}"),
        ])
    );
}

#[tokio::test]
async fn a_node_that_listens_nowhere_yet_lists_no_address_and_still_names_its_peer() {
    let rig = Rig::new();
    let status = addressed(&[], &[], &[]);
    let peer = status.peer.to_string();
    *rig.net.status.lock().unwrap() = Some(status);
    let (code, body) = rig.get("/orivon/addresses", &[]).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(body, serde_json::json!({ "peer": peer, "addresses": [] }));
}

#[tokio::test]
async fn at_most_64_addresses_are_listed() {
    let rig = Rig::new();
    let many: Vec<String> = (1..=100).map(|port| format!("/ip4/203.0.113.9/tcp/{}", 4000 + port)).collect();
    let listen: Vec<&str> = many.iter().map(String::as_str).collect();
    let status = addressed(&[], &[], &listen);
    let peer = status.peer.to_string();
    *rig.net.status.lock().unwrap() = Some(status);
    let (_, body) = rig.get("/orivon/addresses", &[]).await;
    let listed = body["addresses"].as_array().unwrap();
    assert_eq!(listed.len(), MAX_ADDRESSES);
    assert_eq!(listed[0], format!("/ip4/203.0.113.9/tcp/4001/p2p/{peer}"));
    assert_eq!(listed[63], format!("/ip4/203.0.113.9/tcp/4064/p2p/{peer}"));
}

#[tokio::test]
async fn a_node_whose_swarm_cannot_report_says_so() {
    let rig = Rig::new();
    let (status, body) = rig.get("/orivon/addresses", &[]).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
}

// Putting a record the caller signed.

fn signed(keypair: &Keypair, value: &str, sequence: u64, lasts: time::Duration) -> Vec<u8> {
    create_ipns_record(
        keypair,
        &NewIpnsRecord {
            value: value.to_string(),
            sequence,
            valid_until: OffsetDateTime::now_utc() + lasts,
            ttl: Duration::from_secs(300),
        },
    )
    .unwrap()
}

const SITE: &str = "/ipfs/bafkqaddwgevxmmraojswg33smq";

fn day(sequence: u64, keypair: &Keypair) -> Vec<u8> {
    signed(keypair, SITE, sequence, time::Duration::hours(24))
}

fn body_of(name: &str, record: &[u8]) -> serde_json::Value {
    serde_json::json!({ "name": name, "record": BASE64.encode(record) })
}

async fn put(rig: &Rig, name: &str, record: &[u8]) -> (StatusCode, serde_json::Value) {
    rig.post("/orivon/ipns/put", &[], body_of(name, record)).await
}

fn kept_of(rig: &Rig) -> usize {
    rig.publisher.inner.kept.lock().unwrap().len()
}

#[tokio::test]
async fn a_signed_record_is_put_exactly_as_given_and_kept() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let record = day(4, &keypair);

    let (status, body) = put(&rig, &name, &record).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["name"], name);
    assert_eq!(body["value"], SITE);
    assert_eq!(body["sequence"], 4);
    assert_eq!(body["peers"], 3);
    assert_eq!(body["republishSeconds"], 12 * 3600, "twelve hours when the request names no period");
    assert_eq!(body["sequenceChecked"], "network");
    let ends = body["validUntil"].as_u64().unwrap();
    assert!(ends > now_secs() + 23 * 3600 && ends <= now_secs() + 24 * 3600, "{ends}");

    let puts = rig.net.puts();
    assert_eq!(puts.len(), 1);
    assert_eq!(puts[0].0, ipns_dht_record_key(&name).unwrap());
    assert_eq!(puts[0].1, record, "the bytes the caller signed, not a record made again");

    let (status, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed["cap"], 256);
    let item = &listed["kept"][0];
    assert_eq!((item["name"].clone(), item["value"].clone(), item["sequence"].clone()), (name.clone().into(), SITE.into(), 4.into()));
    assert_eq!(item["republishSeconds"], 12 * 3600);
    assert_eq!(item["peers"], 3);
    assert!(item["published"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn one_name_written_two_ways_is_one_kept_record() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let peer = keypair.public().to_peer_id().to_string();
    assert_eq!(put(&rig, &peer, &day(1, &keypair)).await.0, StatusCode::OK);
    let (status, body) = put(&rig, &name, &day(2, &keypair)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["name"], name, "named in its canonical form");
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!(listed["kept"].as_array().unwrap().len(), 1);
    assert_eq!(listed["kept"][0]["sequence"], 2);
}

#[tokio::test]
async fn a_record_that_does_not_verify_is_refused_and_nothing_is_put_or_kept() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let other = Keypair::generate_ed25519();

    // Signed by another key than the one the name is of.
    let (status, body) = put(&rig, &name, &day(1, &other)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.as_str().unwrap().contains("signature"), "{body}");

    // The bytes changed after they were signed.
    let mut tampered = day(1, &keypair);
    *tampered.last_mut().unwrap() ^= 1;
    let (status, body) = put(&rig, &name, &tampered).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body.as_str().unwrap().contains("verify"), "{body}");

    // Ended already.
    let ended = signed(&keypair, SITE, 1, time::Duration::seconds(-60));
    assert_eq!(put(&rig, &name, &ended).await.0, StatusCode::BAD_REQUEST);

    // Not a record, not a name, not base64, not the fields.
    assert_eq!(put(&rig, &name, b"not a record").await.0, StatusCode::BAD_REQUEST);
    assert_eq!(put(&rig, "not-a-name", &day(1, &keypair)).await.0, StatusCode::BAD_REQUEST);
    let (status, _) = rig
        .post(
            "/orivon/ipns/put",
            &[],
            serde_json::json!({ "name": name, "record": "not base64!" }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    for body in [
        serde_json::json!({ "name": name }),
        serde_json::json!({ "record": BASE64.encode(&day(1, &keypair)) }),
        serde_json::json!({ "name": 7, "record": "AA==" }),
        serde_json::json!([]),
    ] {
        assert_eq!(rig.post("/orivon/ipns/put", &[], body).await.0, StatusCode::BAD_REQUEST);
    }

    assert!(rig.net.puts().is_empty());
    assert_eq!(kept_of(&rig), 0);
}

#[tokio::test]
async fn a_record_behind_the_highest_sequence_known_is_refused_naming_the_sequence_that_beats_it() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    *rig.net.network_sequence.lock().unwrap() = Some(5);

    let (status, body) = put(&rig, &name, &day(4, &keypair)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body,
        serde_json::json!({ "error": "stale-sequence", "sequence": 4, "highest": 5, "source": "network" })
    );
    assert!(rig.net.puts().is_empty());
    assert_eq!(kept_of(&rig), 0, "a refused record is not kept");

    assert_eq!(put(&rig, &name, &day(5, &keypair)).await.0, StatusCode::OK, "as high as the highest is enough");
    assert_eq!(put(&rig, &name, &day(6, &keypair)).await.0, StatusCode::OK);

    // The node's own copy now leads the network's.
    let (status, body) = put(&rig, &name, &day(5, &keypair)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!((body["highest"].clone(), body["source"].clone()), (6.into(), "kept".into()));
    assert_eq!(rig.net.puts().len(), 2);
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!(listed["kept"][0]["sequence"], 6, "the refused record did not replace the kept one");
    assert_eq!(put(&rig, &name, &day(6, &keypair)).await.0, StatusCode::OK, "the same sequence again is put again");
}

#[tokio::test]
async fn a_network_that_cannot_be_read_is_reported_and_the_kept_record_is_still_checked() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    rig.net.network_down.store(true, Ordering::SeqCst);

    let (status, body) = put(&rig, &name, &day(3, &keypair)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["sequenceChecked"], "local");
    let (status, body) = put(&rig, &name, &day(2, &keypair)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["source"], "kept");
}

#[tokio::test]
async fn a_kept_record_is_put_again_as_it_was_signed_when_its_period_has_passed() {
    let rig = Rig::with(Limits {
        kept_every: Duration::ZERO,
        ..quick()
    });
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let record = day(7, &keypair);
    assert_eq!(put(&rig, &name, &record).await.0, StatusCode::OK);
    rig.publisher.republish_kept_due().await;
    rig.publisher.republish_kept_due().await;
    let puts = rig.net.puts();
    assert_eq!(puts.len(), 3);
    assert!(puts.iter().all(|(key, bytes)| key == &ipns_dht_record_key(&name).unwrap() && bytes == &record));
    let (_, shown) = rig.get("/orivon/publishing", &[]).await;
    assert_eq!(shown["republishes"]["ok"], 2, "the timer's puts are counted with the node's own");
}

#[tokio::test]
async fn a_kept_record_is_not_put_again_before_the_period_the_request_named() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let (status, body) = rig
        .post(
            "/orivon/ipns/put",
            &[],
            serde_json::json!({
                "name": name,
                "record": BASE64.encode(&day(1, &keypair)),
                "republishSeconds": 7200,
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["republishSeconds"], 7200);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 1, "two hours is not up");
    // A node that has just started and a kept record that no peer took are the cases that are due.
    rig.publisher.inner.kept.lock().unwrap().get_mut(&name).unwrap().last = None;
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 2);
}

#[tokio::test]
async fn a_period_outside_the_range_is_refused_and_the_edges_are_not() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let record = BASE64.encode(&day(1, &keypair));
    for (period, accepted) in [
        (serde_json::json!(3599), false),
        (serde_json::json!(86401), false),
        (serde_json::json!("12h"), false),
        (serde_json::json!(-1), false),
        (serde_json::json!(3600), true),
        (serde_json::json!(86400), true),
        (serde_json::Value::Null, true),
    ] {
        let (status, _) = rig
            .post(
                "/orivon/ipns/put",
                &[],
                serde_json::json!({ "name": name, "record": record, "republishSeconds": period }),
            )
            .await;
        assert_eq!(status == StatusCode::OK, accepted, "{period}");
    }
}

#[tokio::test]
async fn a_record_no_peer_took_answers_504_is_kept_and_put_again() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    rig.net.empty_puts.store(usize::MAX, Ordering::SeqCst);
    let (status, _) = put(&rig, &name, &day(1, &keypair)).await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!(listed["kept"][0]["peers"], 0, "kept, and no peer has it");
    assert_eq!(listed["kept"][0]["published"], serde_json::Value::Null);

    let before = rig.net.puts().len();
    rig.net.empty_puts.store(0, Ordering::SeqCst);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), before + 1, "a record no peer took is due at once");
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!(listed["kept"][0]["peers"], 3);
    assert!(listed["kept"][0]["published"].as_u64().is_some());
}

#[tokio::test]
async fn a_node_with_no_dht_refuses_a_put_and_leaves_the_kept_record_as_it_was() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    rig.net.no_dht.store(true, Ordering::SeqCst);
    let (status, _) = put(&rig, &name, &day(1, &keypair)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(kept_of(&rig), 0);

    rig.net.no_dht.store(false, Ordering::SeqCst);
    assert_eq!(put(&rig, &name, &day(1, &keypair)).await.0, StatusCode::OK);
    rig.net.no_dht.store(true, Ordering::SeqCst);
    assert_eq!(put(&rig, &name, &day(2, &keypair)).await.0, StatusCode::SERVICE_UNAVAILABLE);
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!(listed["kept"][0]["sequence"], 1, "the earlier record is still the kept one");
}

#[tokio::test]
async fn a_kept_record_can_be_removed_under_any_spelling_of_its_name_and_is_then_not_put_again() {
    let rig = Rig::with(Limits {
        kept_every: Duration::ZERO,
        ..quick()
    });
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let peer = keypair.public().to_peer_id().to_string();
    assert_eq!(put(&rig, &name, &day(1, &keypair)).await.0, StatusCode::OK);

    let (status, body) = rig.delete(&format!("/orivon/ipns/kept/{peer}"), &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, serde_json::json!({ "name": name, "kept": false }));
    assert_eq!(rig.delete(&format!("/orivon/ipns/kept/{name}"), &[]).await.0, StatusCode::NOT_FOUND);
    assert_eq!(rig.delete("/orivon/ipns/kept/not-a-name", &[]).await.0, StatusCode::BAD_REQUEST);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 1);
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!(listed["kept"], serde_json::json!([]));
}

#[tokio::test]
async fn a_record_that_has_ended_is_let_go_and_not_put() {
    let rig = Rig::with(Limits {
        kept_every: Duration::ZERO,
        ..quick()
    });
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    assert_eq!(put(&rig, &name, &day(1, &keypair)).await.0, StatusCode::OK);
    rig.publisher.inner.kept.lock().unwrap().get_mut(&name).unwrap().valid_until = now_secs() - 1;
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 1, "an ended record is not put");
    assert_eq!(kept_of(&rig), 0);
}

#[tokio::test]
async fn the_node_keeps_no_more_records_than_its_cap_and_a_new_record_of_a_kept_name_is_not_a_new_place() {
    let rig = Rig::with(Limits {
        kept_records: 2,
        ..quick()
    });
    let keys: Vec<Keypair> = (0..3).map(|_| Keypair::generate_ed25519()).collect();
    let names: Vec<String> = keys.iter().map(|key| ipns_name_of(&key.public())).collect();
    assert_eq!(put(&rig, &names[0], &day(1, &keys[0])).await.0, StatusCode::OK);
    assert_eq!(put(&rig, &names[1], &day(1, &keys[1])).await.0, StatusCode::OK);
    let (status, _) = put(&rig, &names[2], &day(1, &keys[2])).await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    assert_eq!(put(&rig, &names[0], &day(2, &keys[0])).await.0, StatusCode::OK);
    assert_eq!(kept_of(&rig), 2);
    rig.delete(&format!("/orivon/ipns/kept/{}", names[0]), &[]).await;
    assert_eq!(put(&rig, &names[2], &day(1, &keys[2])).await.0, StatusCode::OK, "a place was freed");
}

#[tokio::test]
async fn the_timer_leaves_a_name_alone_while_a_put_of_it_is_under_way() {
    let rig = Rig::with(Limits {
        kept_every: Duration::ZERO,
        ..quick()
    });
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    assert_eq!(put(&rig, &name, &day(1, &keypair)).await.0, StatusCode::OK);
    let held = rig.publisher.begin_putting(&name, false).await.unwrap();
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 1, "the put in hand is not doubled");
    assert!(rig.publisher.begin_putting(&name, false).await.is_err());
    drop(held);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 2);
}

#[tokio::test]
async fn the_put_and_the_lists_answer_while_the_keys_are_sealed_by_another_secret() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys.db");
    {
        let vault = KeyVault::open_sealed(&path, &KeySecret::from_hex(&"11".repeat(32)).unwrap()).unwrap();
        vault.ipns_key_create("keys-a", "site", b"a key", 8).unwrap();
    }
    let vault = KeyVault::open_sealed(&path, &KeySecret::from_hex(&"22".repeat(32)).unwrap()).unwrap();
    let store = SqliteBlockStore::in_memory(64 * 1024 * 1024).unwrap().with_keys(vault);
    let rig = Rig::on(store, quick());
    assert_eq!(rig.get("/orivon/ipns/keys", &KA).await.0, StatusCode::SERVICE_UNAVAILABLE, "the keys are locked");

    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    assert_eq!(put(&rig, &name, &day(1, &keypair)).await.0, StatusCode::OK, "the node holds no key of this caller's");
    assert_eq!(rig.get("/orivon/ipns/kept", &[]).await.0, StatusCode::OK);
    assert_eq!(rig.get(&format!("/orivon/providers/{FOUND_CID}"), &[]).await.0, StatusCode::OK);
}

// A put that goes on after it answers.

/// A request to put a record, with the body fields a test names.
async fn put_with(rig: &Rig, name: &str, record: &[u8], extra: serde_json::Value) -> (StatusCode, serde_json::Value) {
    let mut body = body_of(name, record);
    for (field, value) in extra.as_object().unwrap() {
        body[field] = value.clone();
    }
    rig.post("/orivon/ipns/put", &[], body).await
}

/// Lets a spawned put start and its request be read before the test goes on.
async fn settle_a_moment() {
    tokio::time::sleep(Duration::from_millis(25)).await;
}

#[tokio::test]
async fn a_put_answers_when_five_peers_hold_the_record_and_the_put_goes_on_to_the_rest() {
    let rig = Rig::with(Limits {
        deadline: Duration::from_secs(5),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let record = day(4, &keypair);
    let asked = put_with(&rig, &name, &record, serde_json::json!({}));
    let reported = async {
        settle_a_moment().await;
        rig.net.stage(0, 2, false);
        settle_a_moment().await;
        let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
        assert_eq!((listed["kept"][0]["putting"].clone(), listed["kept"][0]["peers"].clone()), (true.into(), 2.into()), "{listed}");
        rig.net.stage(0, 5, false);
    };
    let ((status, body), ()) = tokio::join!(asked, reported);
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["peers"].clone(), body["put"].clone(), body["putting"].clone()), (5.into(), "done".into(), true.into()), "{body}");
    assert_eq!(rig.net.noted.lock().unwrap().as_slice(), &[(name.clone(), 4)], "the accepted sequence is told to the check's memory");

    rig.net.stage(0, 18, true);
    settle_a_moment().await;
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    let item = &listed["kept"][0];
    assert_eq!((item["putting"].clone(), item["peers"].clone()), (false.into(), 18.into()), "{listed}");
    assert!(item["published"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn a_put_that_ends_before_five_peers_answers_with_the_peers_it_had() {
    let rig = Rig::new();
    rig.net.peers.store(2, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let (status, body) = put(&rig, &name, &day(1, &keypair)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["peers"].clone(), body["put"].clone(), body["putting"].clone()), (2.into(), "done".into(), false.into()));
}

#[tokio::test]
async fn a_put_in_the_background_answers_pending_when_no_peer_took_the_record_in_time() {
    let rig = Rig::with(Limits {
        first_peer: Duration::from_millis(30),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let (status, body) = put_with(&rig, &name, &day(2, &keypair), serde_json::json!({ "background": true })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["put"].clone(), body["peers"].clone(), body["putting"].clone()), ("pending".into(), 0.into(), true.into()), "{body}");
    assert!(rig.net.noted.lock().unwrap().len() == 1, "the record is accepted and kept");
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!((listed["kept"][0]["putting"].clone(), listed["kept"][0]["peers"].clone()), (true.into(), 0.into()), "{listed}");

    rig.net.stage(0, 7, true);
    settle_a_moment().await;
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!((listed["kept"][0]["putting"].clone(), listed["kept"][0]["peers"].clone()), (false.into(), 7.into()), "{listed}");
}

#[tokio::test]
async fn a_put_in_the_background_answers_done_when_a_peer_took_the_record_in_time() {
    let rig = Rig::with(Limits {
        first_peer: Duration::from_secs(5),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let record = day(2, &keypair);
    let asked = put_with(&rig, &name, &record, serde_json::json!({ "background": true }));
    let reported = async {
        settle_a_moment().await;
        rig.net.stage(0, 1, false);
    };
    let ((status, body), ()) = tokio::join!(asked, reported);
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["put"].clone(), body["peers"].clone(), body["putting"].clone()), ("done".into(), 1.into(), true.into()), "{body}");
}

#[tokio::test]
async fn a_put_that_ends_with_no_peer_is_a_504_in_the_background_too_and_a_kept_record_stays_kept() {
    let rig = Rig::new();
    rig.net.empty_puts.store(usize::MAX, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let (status, body) = put_with(&rig, &name, &day(1, &keypair), serde_json::json!({ "background": true })).await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
    assert_eq!(kept_of(&rig), 1, "the record is kept, and the node puts it again");
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!((listed["kept"][0]["putting"].clone(), listed["kept"][0]["peers"].clone()), (false.into(), 0.into()));
}

#[tokio::test]
async fn republish_seconds_of_zero_puts_once_and_keeps_nothing_beyond_ten_minutes_and_never_puts_it_again() {
    let rig = Rig::with(Limits {
        kept_every: Duration::ZERO,
        once_listed: Duration::from_millis(80),
        ..quick()
    });
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let (status, body) = put_with(&rig, &name, &day(3, &keypair), serde_json::json!({ "republishSeconds": 0 })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["republishSeconds"].clone(), body["peers"].clone()), (0.into(), 3.into()));
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    assert_eq!(listed["kept"][0]["republishSeconds"], 0, "listed, so that how it ended can be read: {listed}");
    assert_eq!(listed["kept"][0]["peers"], 3);

    // Not even a put that reached nobody is put again by the timer.
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 1, "a record put once is never put again");

    tokio::time::sleep(Duration::from_millis(120)).await;
    rig.publisher.republish_kept_due().await;
    assert_eq!(kept_of(&rig), 0, "and it leaves the list after its time");
}

#[tokio::test]
async fn a_put_once_that_reached_nobody_leaves_nothing_behind() {
    let rig = Rig::new();
    rig.net.empty_puts.store(usize::MAX, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let (status, body) = put_with(&rig, &name, &day(1, &keypair), serde_json::json!({ "republishSeconds": 0 })).await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
    assert!(body.to_string().contains("not kept"), "{body}");
    assert_eq!(kept_of(&rig), 0);
}

#[tokio::test]
async fn a_put_once_does_not_use_up_a_place_and_does_not_stop_a_name_the_node_keeps_being_kept() {
    let rig = Rig::with(Limits {
        kept_records: 1,
        ..quick()
    });
    let keys: Vec<Keypair> = (0..3).map(|_| Keypair::generate_ed25519()).collect();
    let names: Vec<String> = keys.iter().map(|key| ipns_name_of(&key.public())).collect();
    assert_eq!(put_with(&rig, &names[0], &day(1, &keys[0]), serde_json::json!({ "republishSeconds": 0 })).await.0, StatusCode::OK);
    assert_eq!(put_with(&rig, &names[1], &day(1, &keys[1]), serde_json::json!({})).await.0, StatusCode::OK, "the single place is free: the put once holds none");
    assert_eq!(put(&rig, &names[2], &day(1, &keys[2])).await.0, StatusCode::INSUFFICIENT_STORAGE);

    // A put once of a newer record of a name that is kept updates it and keeps it.
    let (status, body) = put_with(&rig, &names[1], &day(2, &keys[1]), serde_json::json!({ "republishSeconds": 0 })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_ne!(body["republishSeconds"], 0, "{body}");
    let (_, listed) = rig.get("/orivon/ipns/kept", &[]).await;
    let kept: Vec<_> = listed["kept"].as_array().unwrap().iter().filter(|item| item["name"] == names[1]).collect();
    assert_eq!((kept[0]["sequence"].clone(), kept[0]["republishSeconds"].clone()), (2.into(), (12 * 3600).into()), "{listed}");
}

#[tokio::test]
async fn the_timer_does_not_put_a_record_again_while_its_first_put_is_still_collecting_answers() {
    let rig = Rig::with(Limits {
        kept_every: Duration::ZERO,
        first_peer: Duration::from_millis(20),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let (status, body) = put_with(&rig, &name, &day(1, &keypair), serde_json::json!({ "background": true })).await;
    assert_eq!((status, body["put"].clone()), (StatusCode::OK, "pending".into()));
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 1, "a put that goes on is not doubled");
    rig.net.stage(0, 4, true);
    settle_a_moment().await;
    rig.net.staged.store(false, Ordering::SeqCst);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 2, "once it is over and its period has passed, it is put again");
}

#[tokio::test]
async fn a_period_that_is_neither_zero_nor_in_range_and_a_background_that_is_not_a_bool_are_refused() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    for extra in [
        serde_json::json!({ "republishSeconds": 59 }),
        serde_json::json!({ "republishSeconds": 24 * 3600 + 1 }),
        serde_json::json!({ "background": "yes" }),
    ] {
        let (status, body) = put_with(&rig, &name, &day(1, &keypair), extra.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{extra}: {body}");
    }
    assert!(rig.net.puts().is_empty());
}

// A publish by a key the node holds goes on after it answers, as a put does.

/// A request to publish `cid` with the key `site`, with the body fields a test names.
async fn publish_with(rig: &Rig, cid: &Cid, extra: serde_json::Value) -> (StatusCode, serde_json::Value) {
    let mut body = serde_json::json!({ "label": "site", "cid": cid.to_string() });
    for (field, value) in extra.as_object().unwrap() {
        body[field] = value.clone();
    }
    rig.post("/orivon/ipns/publish", &AK, body).await
}

/// What the key list says of the key `site`: its peers so far, whether it is still putting, and
/// when a peer last took it.
async fn key_put(rig: &Rig) -> (serde_json::Value, serde_json::Value, serde_json::Value) {
    let (_, listed) = rig.get("/orivon/ipns/keys", &KA).await;
    let item = &listed["keys"][0];
    (item["peers"].clone(), item["putting"].clone(), item["published"].clone())
}

#[tokio::test]
async fn a_publish_answers_when_five_peers_hold_the_record_and_the_put_goes_on_to_the_rest() {
    let rig = Rig::with(Limits {
        deadline: Duration::from_secs(5),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let cid = rig.pin("site-a", b"the site");
    rig.key(&KA, "site").await;
    let asked = publish_with(&rig, &cid, serde_json::json!({}));
    let reported = async {
        settle_a_moment().await;
        rig.net.stage(0, 2, false);
        settle_a_moment().await;
        let (peers, putting, published) = key_put(&rig).await;
        assert_eq!((peers, putting), (2.into(), true.into()), "the peers so far are readable while the walk goes on");
        assert!(published.as_u64().is_some(), "{published}");
        rig.net.stage(0, 5, false);
    };
    let ((status, body), ()) = tokio::join!(asked, reported);
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["peers"].clone(), body["put"].clone(), body["putting"].clone()), (5.into(), "done".into(), true.into()), "{body}");
    assert_eq!(body["sequence"], 0);

    rig.net.stage(0, 18, true);
    settle_a_moment().await;
    let (peers, putting, published) = key_put(&rig).await;
    assert_eq!((peers, putting), (18.into(), false.into()));
    assert!(published.as_u64().unwrap() > 0);
}

#[tokio::test]
async fn a_publish_that_ends_before_five_peers_answers_with_the_peers_it_had() {
    let rig = Rig::new();
    rig.net.peers.store(2, Ordering::SeqCst);
    let cid = rig.pin("site-a", b"the site");
    rig.key(&KA, "site").await;
    let (status, body) = publish_with(&rig, &cid, serde_json::json!({})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["peers"].clone(), body["put"].clone(), body["putting"].clone()), (2.into(), "done".into(), false.into()));
    assert_eq!(key_put(&rig).await.0, 2);
}

#[tokio::test]
async fn a_publish_in_the_background_answers_pending_before_any_peer_and_the_peers_are_read_later() {
    let rig = Rig::with(Limits {
        first_peer: Duration::from_millis(30),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let cid = rig.pin("site-a", b"the site");
    let name = rig.key(&KA, "site").await;
    let (status, body) = publish_with(&rig, &cid, serde_json::json!({ "background": true })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["put"].clone(), body["peers"].clone(), body["putting"].clone()), ("pending".into(), 0.into(), true.into()), "{body}");
    assert_eq!(body["name"], name);
    let (_, listed) = rig.get("/orivon/ipns/keys", &KA).await;
    assert_eq!(listed["keys"][0]["cid"], cid.to_string(), "the record is signed and kept at the answer");
    assert_eq!(listed["keys"][0]["sequence"], 0);
    assert_eq!(key_put(&rig).await, (0.into(), true.into(), serde_json::Value::Null));

    rig.net.stage(0, 7, true);
    settle_a_moment().await;
    let (peers, putting, published) = key_put(&rig).await;
    assert_eq!((peers, putting), (7.into(), false.into()));
    assert!(published.as_u64().unwrap() > 0, "and the key is published once a peer holds it");
}

#[tokio::test]
async fn a_publish_in_the_background_answers_done_when_a_peer_took_the_record_in_time() {
    let rig = Rig::with(Limits {
        first_peer: Duration::from_secs(5),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let cid = rig.pin("site-a", b"the site");
    rig.key(&KA, "site").await;
    let asked = publish_with(&rig, &cid, serde_json::json!({ "background": true }));
    let reported = async {
        settle_a_moment().await;
        rig.net.stage(0, 1, false);
    };
    let ((status, body), ()) = tokio::join!(asked, reported);
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["put"].clone(), body["peers"].clone(), body["putting"].clone()), ("done".into(), 1.into(), true.into()), "{body}");
}

#[tokio::test]
async fn a_publish_that_ends_with_no_peer_is_a_504_in_the_background_too_and_the_record_is_kept() {
    let rig = Rig::new();
    rig.net.empty_puts.store(usize::MAX, Ordering::SeqCst);
    let cid = rig.pin("site-a", b"the site");
    rig.key(&KA, "site").await;
    let (status, body) = publish_with(&rig, &cid, serde_json::json!({ "background": true })).await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{body}");
    assert_eq!(rig.net.puts().len(), 1, "a put in the background is not tried again until the deadline");
    let (_, listed) = rig.get("/orivon/ipns/keys", &KA).await;
    assert_eq!(listed["keys"][0]["cid"], cid.to_string());
    assert_eq!(key_put(&rig).await, (0.into(), false.into(), serde_json::Value::Null));
}

#[tokio::test]
async fn the_timer_makes_no_new_record_of_a_key_while_its_publish_is_still_collecting_answers() {
    let rig = Rig::with(Limits {
        republish_every: Duration::ZERO,
        first_peer: Duration::from_millis(20),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let cid = rig.pin("site-a", b"the site");
    let name = rig.key(&KA, "site").await;
    let (status, body) = publish_with(&rig, &cid, serde_json::json!({ "background": true })).await;
    assert_eq!((status, body["put"].clone()), (StatusCode::OK, "pending".into()));
    rig.publisher.republish_due().await;
    assert_eq!(rig.net.puts().len(), 1, "a put that goes on is not doubled by a record with the next sequence");

    rig.net.stage(0, 4, true);
    settle_a_moment().await;
    rig.net.staged.store(false, Ordering::SeqCst);
    rig.publisher.republish_due().await;
    let puts = rig.net.puts();
    assert_eq!(puts.len(), 2, "once it is over and the period has passed, a new record is made");
    assert_eq!(verify_ipns_record(&name, &puts[1].1).unwrap().sequence, 1);
}

#[tokio::test]
async fn the_end_of_an_older_put_of_a_key_says_nothing_of_the_record_that_followed_it() {
    let rig = Rig::with(Limits {
        first_peer: Duration::from_millis(20),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let one = rig.pin("site-a", b"one");
    let two = rig.pin("site-a", b"two");
    rig.key(&KA, "site").await;
    let background = serde_json::json!({ "background": true });
    assert_eq!(publish_with(&rig, &one, background.clone()).await.1["sequence"], 0);
    assert_eq!(publish_with(&rig, &two, background).await.1["sequence"], 1);

    rig.net.stage(0, 9, true);
    settle_a_moment().await;
    assert_eq!(key_put(&rig).await.0, 0, "the first record's nine peers are not the second's");
    assert_eq!(key_put(&rig).await.1, true);
    rig.net.stage(1, 3, true);
    settle_a_moment().await;
    assert_eq!((key_put(&rig).await.0, key_put(&rig).await.1), (3.into(), false.into()));
}

#[tokio::test]
async fn a_put_that_ends_after_its_key_was_deleted_leaves_nothing_behind() {
    let rig = Rig::with(Limits {
        first_peer: Duration::from_millis(20),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let cid = rig.pin("site-a", b"the site");
    rig.key(&KA, "site").await;
    let (status, _) = publish_with(&rig, &cid, serde_json::json!({ "background": true })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rig.delete("/orivon/ipns/keys/site", &KA).await.0, StatusCode::OK);
    rig.net.stage(0, 6, true);
    settle_a_moment().await;
    assert!(rig.publisher.inner.sent.lock().unwrap().is_empty(), "no record of a send of a key that is gone");
}

#[tokio::test]
async fn a_node_that_cannot_put_leaves_the_last_send_of_the_key_as_it_was() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"the site");
    rig.key(&KA, "site").await;
    assert_eq!(publish_with(&rig, &cid, serde_json::json!({})).await.0, StatusCode::OK);
    rig.net.no_dht.store(true, Ordering::SeqCst);
    let (status, _) = publish_with(&rig, &cid, serde_json::json!({ "background": true })).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (peers, putting, published) = key_put(&rig).await;
    assert_eq!((peers, putting), (3.into(), false.into()));
    assert!(published.as_u64().is_some(), "the earlier send still stands");
}

#[tokio::test]
async fn a_background_that_is_not_a_bool_is_refused_before_the_key_and_the_pin_are_looked_for() {
    let rig = Rig::new();
    let (status, _) = rig
        .post(
            "/orivon/ipns/publish",
            &AK,
            serde_json::json!({ "label": "none", "cid": FOUND_CID, "background": "yes" }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

// A put that reached fewer peers than its aim.

#[tokio::test]
async fn a_put_that_reached_some_peers_but_fewer_than_its_aim_is_put_again_a_few_times_after_a_wait() {
    let rig = Rig::with(Limits {
        short_retry: Duration::ZERO,
        short_retries: 2,
        ..quick()
    });
    assert_eq!(rig.net.peers.load(Ordering::SeqCst), 3, "the mock reaches three peers: under the aim of five");
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let record = day(1, &keypair);
    assert_eq!(put(&rig, &name, &record).await.0, StatusCode::OK);
    assert_eq!(rig.net.puts().len(), 1);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 2, "three of five is put again once the short wait has passed");
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 3);
    rig.publisher.republish_kept_due().await;
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 3, "after the tries it names, the record's own period governs");
    assert!(rig.net.puts().iter().all(|(_, bytes)| bytes == &record), "put again as it was signed");
}

#[tokio::test]
async fn a_put_that_reached_a_few_peers_is_not_put_again_before_the_short_wait_has_passed() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    assert_eq!(put(&rig, &name, &day(1, &keypair)).await.0, StatusCode::OK);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 1, "five minutes have not passed");
    rig.publisher.inner.kept.lock().unwrap().get_mut(&name).unwrap().last.as_mut().unwrap().at_ms -=
        SHORT_PUT_RETRY.as_millis() as u64 + 1;
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 2, "and when they have, it is");
}

#[tokio::test]
async fn a_put_that_reached_its_aim_is_left_to_its_period_and_a_new_record_starts_the_count_again() {
    let rig = Rig::with(Limits {
        short_retry: Duration::ZERO,
        short_retries: 1,
        ..quick()
    });
    rig.net.peers.store(5, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    assert_eq!(put(&rig, &name, &day(1, &keypair)).await.0, StatusCode::OK);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 1, "five of five is enough");

    rig.net.peers.store(2, Ordering::SeqCst);
    assert_eq!(put(&rig, &name, &day(2, &keypair)).await.0, StatusCode::OK);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 3, "the newer record reached two, and is put again once");
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 3);
    assert_eq!(put(&rig, &name, &day(3, &keypair)).await.0, StatusCode::OK);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 5, "a record of a newer sequence has its own tries");
}

#[tokio::test]
async fn a_record_put_once_is_not_put_again_whatever_it_reached() {
    let rig = Rig::with(Limits {
        short_retry: Duration::ZERO,
        ..quick()
    });
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let (status, _) = put_with(&rig, &name, &day(1, &keypair), serde_json::json!({ "republishSeconds": 0 })).await;
    assert_eq!(status, StatusCode::OK);
    rig.publisher.republish_kept_due().await;
    assert_eq!(rig.net.puts().len(), 1, "the caller asked for one put");
}

// How long a record the node makes lasts.

/// When the `which`th record put on the network ends, in Unix seconds, as the record says.
fn record_ends(rig: &Rig, name: &str, which: usize) -> i64 {
    let bytes = rig.net.puts()[which].1.clone();
    let read = verify_ipns_record(name, &bytes).unwrap();
    OffsetDateTime::parse(read.validity.as_deref().unwrap(), &Rfc3339).unwrap().unix_timestamp()
}

#[tokio::test]
async fn a_publish_says_how_long_the_record_lasts_and_the_node_makes_it_again_as_long() {
    let rig = Rig::with(Limits {
        republish_every: Duration::ZERO,
        ..quick()
    });
    let cid = rig.pin("site-a", b"the site");
    let name = rig.key(&KA, "site").await;
    let (status, body) = rig
        .post(
            "/orivon/ipns/publish",
            &AK,
            serde_json::json!({ "label": "site", "cid": cid.to_string(), "lifetimeSeconds": 3600 }),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let ends = body["validUntil"].as_u64().unwrap();
    assert!(ends >= now_secs() + 3599 && ends <= now_secs() + 3600, "an hour from now: {ends}");
    assert_eq!(record_ends(&rig, &name, 0), ends as i64, "the answer is what the record says");

    rig.publisher.republish_due().await;
    assert_eq!(rig.net.puts().len(), 2);
    let again = record_ends(&rig, &name, 1);
    assert!(
        again >= now_secs() as i64 + 3599 && again <= now_secs() as i64 + 3600,
        "made again for an hour, not for 48: {again}"
    );
}

#[tokio::test]
async fn a_publish_with_no_lifetime_lasts_the_default_and_a_year_is_the_longest() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"the site");
    rig.key(&KA, "site").await;
    let publish = |extra: serde_json::Value| {
        let mut body = serde_json::json!({ "label": "site", "cid": cid.to_string() });
        for (field, value) in extra.as_object().unwrap() {
            body[field] = value.clone();
        }
        rig.post("/orivon/ipns/publish", &AK, body)
    };
    for (lifetime, accepted) in [
        (serde_json::json!(0), false),
        (serde_json::json!(365 * 86400 + 1), false),
        (serde_json::json!(-5), false),
        (serde_json::json!(1.5), false),
        (serde_json::json!("1h"), false),
        (serde_json::json!(1), true),
        (serde_json::json!(365 * 86400), true),
        (serde_json::Value::Null, true),
    ] {
        let (status, body) = publish(serde_json::json!({ "lifetimeSeconds": lifetime })).await;
        assert_eq!(status == StatusCode::OK, accepted, "{lifetime}: {body}");
        if !accepted {
            assert_eq!(status, StatusCode::BAD_REQUEST, "{lifetime}");
        }
    }
    let (_, body) = publish(serde_json::json!({})).await;
    let ends = body["validUntil"].as_u64().unwrap();
    assert!(ends > now_secs() + 47 * 3600 && ends <= now_secs() + 48 * 3600, "48 hours without a lifetime");
    let (_, year) = publish(serde_json::json!({ "lifetimeSeconds": 365 * 86400 })).await;
    assert!(year["validUntil"].as_u64().unwrap() > now_secs() + 364 * 86400);
}

#[tokio::test]
async fn a_lifetime_is_judged_before_the_key_and_the_pin_are() {
    let rig = Rig::new();
    let (status, _) = rig
        .post(
            "/orivon/ipns/publish",
            &AK,
            serde_json::json!({ "label": "none", "cid": FOUND_CID, "lifetimeSeconds": 0 }),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "a bad number is the caller's to fix, whatever else is missing");
}

// The routes of a node that does not publish.

fn requested_app(rig: &Rig, keys: bool) -> Router {
    requested_routes(rig.publisher.clone(), keys)
}

#[tokio::test]
async fn a_node_that_does_not_publish_answers_a_put_the_kept_list_and_the_providers_with_no_header() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let record = day(3, &keypair);
    let app = requested_app(&rig, false);
    let (status, body) = call(app.clone(), reqwest::Method::POST, "/orivon/ipns/put", &[], body_of(&name, &record)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["sequence"], 3);
    assert_eq!(rig.net.puts().len(), 1);
    let (status, listed) = call(app.clone(), reqwest::Method::GET, "/orivon/ipns/kept", &[], serde_json::Value::Null).await;
    assert_eq!((status, listed["kept"][0]["name"].clone()), (StatusCode::OK, name.clone().into()));
    found(&rig, &[("12D3KooWPeer", &["/ip4/203.0.113.9/tcp/4001"])], true);
    let (status, providers) = call(
        app.clone(),
        reqwest::Method::GET,
        &format!("/orivon/providers/{FOUND_CID}"),
        &[],
        serde_json::Value::Null,
    )
    .await;
    assert_eq!((status, providers["count"].clone()), (StatusCode::OK, 1.into()));
    let (status, _) = call(app, reqwest::Method::DELETE, &format!("/orivon/ipns/kept/{name}"), &[], serde_json::Value::Null).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn a_put_in_the_background_answers_before_the_put_ends_on_a_node_that_does_not_publish() {
    let rig = Rig::with(Limits {
        deadline: Duration::from_secs(5),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let mut body = body_of(&name, &day(1, &keypair));
    body["republishSeconds"] = 0.into();
    body["background"] = true.into();
    let (status, answer) = call(requested_app(&rig, false), reqwest::Method::POST, "/orivon/ipns/put", &[], body).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!((answer["put"].clone(), answer["putting"].clone()), ("pending".into(), true.into()));
}

#[tokio::test]
async fn without_a_vault_the_node_that_does_not_publish_has_no_key_route_and_announces_nothing() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"the site");
    let app = requested_app(&rig, false);
    for (method, uri, headers) in [
        (reqwest::Method::POST, "/orivon/ipns/keys".to_string(), &KA[..]),
        (reqwest::Method::GET, "/orivon/ipns/keys".to_string(), &KA[..]),
        (reqwest::Method::POST, "/orivon/ipns/publish".to_string(), &AK[..]),
        (reqwest::Method::GET, "/orivon/publishing".to_string(), &[][..]),
        (reqwest::Method::POST, format!("/orivon/provide/{cid}"), &A[..]),
        (reqwest::Method::GET, "/orivon/provided".to_string(), &A[..]),
        (reqwest::Method::GET, "/orivon/addresses".to_string(), &[][..]),
    ] {
        let (status, _) = call(app.clone(), method.clone(), &uri, headers, serde_json::json!({ "label": "site" })).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}");
    }
    assert!(rig.net.provided().is_empty() && rig.net.puts().is_empty());
}

#[tokio::test]
async fn with_a_vault_the_node_that_does_not_publish_makes_keys_and_publishes_with_them_and_still_announces_nothing() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"the site");
    let app = requested_app(&rig, true);
    async fn post(
        app: &Router,
        uri: &str,
        headers: &[(&str, &str)],
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        call(app.clone(), reqwest::Method::POST, uri, headers, body).await
    }
    let (status, made) = post(&app, "/orivon/ipns/keys", &KA, serde_json::json!({ "label": "site" })).await;
    assert_eq!(status, StatusCode::OK, "{made}");
    let (status, listed) = call(app.clone(), reqwest::Method::GET, "/orivon/ipns/keys", &KA, serde_json::Value::Null).await;
    assert_eq!((status, listed["keys"][0]["label"].clone()), (StatusCode::OK, "site".into()));
    let (status, published) = post(
        &app,
        "/orivon/ipns/publish",
        &AK,
        serde_json::json!({ "label": "site", "cid": cid.to_string(), "lifetimeSeconds": 7200 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{published}");
    assert_eq!(published["name"], made["name"]);
    let (status, shown) = call(app.clone(), reqwest::Method::GET, "/orivon/publishing", &[], serde_json::Value::Null).await;
    assert_eq!((status, shown["keys"].clone()), (StatusCode::OK, "memory".into()));
    for (method, uri, headers) in [
        (reqwest::Method::POST, format!("/orivon/provide/{cid}"), &A[..]),
        (reqwest::Method::GET, "/orivon/provided".to_string(), &A[..]),
        (reqwest::Method::GET, "/orivon/addresses".to_string(), &[][..]),
    ] {
        let (status, _) = call(app.clone(), method.clone(), &uri, headers, serde_json::json!({})).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}: the node announces nothing");
    }
    assert!(rig.net.provided().is_empty());
}

#[tokio::test]
async fn a_node_that_does_not_publish_answers_a_publish_in_the_background_before_the_put_ends() {
    let rig = Rig::with(Limits {
        first_peer: Duration::from_millis(20),
        ..quick()
    });
    rig.net.staged.store(true, Ordering::SeqCst);
    let cid = rig.pin("site-a", b"the site");
    let app = requested_app(&rig, true);
    let (status, _) = call(app.clone(), reqwest::Method::POST, "/orivon/ipns/keys", &KA, serde_json::json!({ "label": "site" })).await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = call(
        app.clone(),
        reqwest::Method::POST,
        "/orivon/ipns/publish",
        &AK,
        serde_json::json!({ "label": "site", "cid": cid.to_string(), "background": true }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!((body["put"].clone(), body["putting"].clone()), ("pending".into(), true.into()));
    let (_, listed) = call(app, reqwest::Method::GET, "/orivon/ipns/keys", &KA, serde_json::Value::Null).await;
    assert_eq!((listed["keys"][0]["peers"].clone(), listed["keys"][0]["putting"].clone()), (0.into(), true.into()), "{listed}");
}

#[tokio::test]
async fn the_routes_that_dial_out_answer_while_the_keys_are_sealed_by_another_secret() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys.db");
    {
        let vault = KeyVault::open_sealed(&path, &KeySecret::from_hex(&"11".repeat(32)).unwrap()).unwrap();
        vault.ipns_key_create("keys-a", "site", b"a key", 8).unwrap();
    }
    let vault = KeyVault::open_sealed(&path, &KeySecret::from_hex(&"22".repeat(32)).unwrap()).unwrap();
    let rig = Rig::on(SqliteBlockStore::in_memory(64 * 1024 * 1024).unwrap().with_keys(vault), quick());
    let app = requested_app(&rig, true);
    let (status, _) = call(app.clone(), reqwest::Method::GET, "/orivon/ipns/keys", &KA, serde_json::Value::Null).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "the keys are locked");
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let (status, _) = call(app, reqwest::Method::POST, "/orivon/ipns/put", &[], body_of(&name, &day(1, &keypair))).await;
    assert_eq!(status, StatusCode::OK);
}

async fn health_words(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let response = reqwest::get(format!("http://{addr}/health")).await.unwrap();
    server.abort();
    response.headers().get("x-orivon-node-features").unwrap().to_str().unwrap().to_string()
}

#[tokio::test]
async fn health_names_the_words_of_the_routes_a_node_that_does_not_publish_answers() {
    let rig = Rig::new();
    let base = || kept_router(rig.store.clone());
    let plain = health_words(with_requested_features(base().merge(requested_app(&rig, false)), false)).await;
    assert_eq!(plain, "add,pin,car,providers,ipns-put,ipns-not-found-checked,ipns-put-once,ipns-put-background");
    let keyed = health_words(with_requested_features(base().merge(requested_app(&rig, true)), true)).await;
    assert_eq!(
        keyed,
        "add,pin,car,ipns,sealed-keys,providers,ipns-put,ipns-not-found-checked,ipns-put-once,ipns-put-background,ipns-lifetime,ipns-publish-background"
    );
    for words in [&plain, &keyed] {
        assert!(!words.split(',').any(|word| ["provide", "addresses", "punch"].contains(&word)), "{words}");
    }
    let checked = health_words(with_checked_feature(base())).await;
    assert_eq!(checked, "add,pin,car,ipns-not-found-checked");
}

#[tokio::test]
async fn health_names_none_of_add_pin_or_car_on_a_node_started_without_keep() {
    let rig = Rig::new();
    let base = || super::super::router(rig.store.clone());
    let plain = health_words(with_requested_features(base().merge(requested_app(&rig, false)), false)).await;
    assert_eq!(plain, REQUESTED_FEATURES);
    let checked = health_words(with_checked_feature(base())).await;
    assert_eq!(checked, CHECKED_FEATURE);
}

#[test]
fn the_words_of_a_node_that_publishes_are_those_of_one_that_does_not_and_the_ones_that_need_a_listener() {
    let words = |text: &'static str| text.split(',').collect::<std::collections::BTreeSet<_>>();
    let mut union = words(REQUESTED_KEY_FEATURES);
    union.extend(["provide", "addresses"]);
    assert_eq!(union, words(FEATURES), "publishing adds provide and addresses and nothing else");
    assert!(words(REQUESTED_FEATURES).is_subset(&words(REQUESTED_KEY_FEATURES)));
}

#[tokio::test]
async fn the_timer_of_a_node_that_does_not_publish_puts_again_what_was_kept_and_makes_no_record_of_its_own() {
    let rig = Rig::new();
    let cid = rig.pin("site-a", b"the site");
    rig.key(&KA, "site").await;
    let (status, _) = rig
        .post("/orivon/ipns/publish", &AK, serde_json::json!({ "label": "site", "cid": cid.to_string() }))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rig.net.puts().len(), 1);

    // The node starts again with the same database: the key's record would be due at once.
    let restarted = Publisher::new(rig.store.clone(), rig.net.clone(), quick());
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    let record = day(1, &keypair);
    let (status, _) = call(
        requested_routes(restarted.clone(), true),
        reqwest::Method::POST,
        "/orivon/ipns/put",
        &[],
        body_of(&name, &record),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rig.net.puts().len(), 2);
    restarted.inner.kept.lock().unwrap().get_mut(&name).unwrap().last = None;

    let running = tokio::spawn(restarted.clone().run_kept());
    tokio::time::sleep(Duration::from_millis(150)).await;
    running.abort();
    let puts = rig.net.puts();
    assert_eq!(puts.len(), 3, "the kept record was put again, the key's record was not made");
    assert_eq!(puts[2].1, record);
}

// Where a swarm comes from.

#[tokio::test]
async fn a_deferred_swarm_is_made_once_when_first_needed_and_a_failed_start_is_tried_again() {
    let starts = Arc::new(AtomicUsize::new(0));
    let fail = Arc::new(AtomicBool::new(true));
    let source = NodeSource::Deferred(Deferred::new({
        let (starts, fail) = (starts.clone(), fail.clone());
        move || {
            starts.fetch_add(1, Ordering::SeqCst);
            let fail = fail.load(Ordering::SeqCst);
            async move {
                if fail {
                    Err("no way out".to_string())
                } else {
                    ServeNode::start_with(KeptBlocks::default(), true).await.map_err(|err| err.to_string())
                }
            }
        }
    }));
    assert!(source.started().is_none());
    assert_eq!(starts.load(Ordering::SeqCst), 0, "asking what exists makes nothing");

    let Err(NetError::Unavailable(reason)) = source.get().await else { panic!("the start failed") };
    assert!(reason.contains("did not start") && reason.contains("no way out"), "{reason}");
    assert!(source.started().is_none());
    fail.store(false, Ordering::SeqCst);
    assert!(source.get().await.is_ok());
    assert!(source.get().await.is_ok());
    assert_eq!(starts.load(Ordering::SeqCst), 2, "one failure, one start, and the start is kept");
    assert!(source.started().is_some());
}

#[tokio::test]
async fn a_swarm_not_made_yet_is_not_made_by_asking_it_for_its_status_or_to_stop_announcing() {
    let starts = Arc::new(AtomicUsize::new(0));
    let net = SwarmNet {
        node: NodeSource::Deferred(Deferred::new({
            let starts = starts.clone();
            move || {
                starts.fetch_add(1, Ordering::SeqCst);
                async { Err("not wanted".to_string()) }
            }
        })),
        kept: KeptBlocks::default(),
        dht: LightDhtClient::new(Vec::new()),
        names: Arc::new(DhtIpnsResolver::new(LightDhtClient::new(Vec::new()))),
        seen: None,
    };
    assert!(net.status().await.is_none());
    net.unprovide(cid_from_data(CODEC_RAW, b"x")).await;
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    let put = net.put_record(b"/ipns/x".to_vec(), b"v".to_vec()).await;
    assert!(matches!(put, Err(NetError::Unavailable(_))), "a put needs the swarm, and says why it has none");
    assert_eq!(starts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_record_put_on_request_is_told_to_the_lookups_as_kept_and_a_put_once_as_not_kept() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    assert_eq!(put(&rig, &name, &day(2, &keypair)).await.0, StatusCode::OK);
    let (status, _) = put_with(&rig, &name, &day(3, &keypair), serde_json::json!({ "republishSeconds": 0 })).await;
    assert_eq!(status, StatusCode::OK);
    let other = Keypair::generate_ed25519();
    let once = ipns_name_of(&other.public());
    let (status, _) = put_with(&rig, &once, &day(1, &other), serde_json::json!({ "republishSeconds": 0 })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        rig.net.held.lock().unwrap().as_slice(),
        &[
            (name.clone(), 2, true),
            (name.clone(), 3, true),
            (once, 1, false),
        ],
        "a name the node keeps stays kept when a newer record is put once"
    );
}

#[tokio::test]
async fn a_record_no_peer_took_is_still_kept_and_told_but_a_put_once_that_reached_nobody_is_not() {
    let rig = Rig::new();
    rig.net.empty_puts.store(usize::MAX, Ordering::SeqCst);
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    assert_eq!(put(&rig, &name, &day(1, &keypair)).await.0, StatusCode::GATEWAY_TIMEOUT);
    let other = Keypair::generate_ed25519();
    let once = ipns_name_of(&other.public());
    let (status, _) = put_with(&rig, &once, &day(1, &other), serde_json::json!({ "republishSeconds": 0 })).await;
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(rig.net.held.lock().unwrap().as_slice(), &[(name, 1, true)]);
}

#[tokio::test]
async fn removing_a_kept_record_tells_the_lookups_and_publishing_a_key_tells_them_its_record_is_kept() {
    let rig = Rig::new();
    let keypair = Keypair::generate_ed25519();
    let name = ipns_name_of(&keypair.public());
    assert_eq!(put(&rig, &name, &day(1, &keypair)).await.0, StatusCode::OK);
    assert_eq!(rig.delete(&format!("/orivon/ipns/kept/{name}"), &[]).await.0, StatusCode::OK);
    assert_eq!(rig.net.forgotten.lock().unwrap().as_slice(), &[name]);

    let cid = rig.pin("site-a", b"the site");
    let made = rig.key(&KA, "site").await;
    let (status, _) = rig
        .post("/orivon/ipns/publish", &AK, serde_json::json!({ "label": "site", "cid": cid.to_string() }))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        rig.net.held.lock().unwrap().last(),
        Some(&(made, 0, true)),
        "the record a node key made is the one the node keeps"
    );
}
