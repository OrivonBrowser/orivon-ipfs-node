//! Tests of the routes in `orivon.rs`, over loopback.

use super::*;
use axum::http::header::CONTENT_TYPE;
use orivon_ipfs_core::{cid_from_data, encode_varint, CODEC_DAG_PB, CODEC_RAW};
use orivon_ipfs_unixfs::{
    block_links, build_file, UnixfsResolver, DEFAULT_CHUNK_SIZE, DEFAULT_MAX_LINKS,
};
use crate::orivon::{ask_until_it_arrives, PinFetchFailure, PinProgress};
use std::time::Instant;

async fn plain_call(
    app: Router,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Bytes) {
    orivon_call(app, method, uri, headers, Vec::new()).await
}

async fn orivon_call(
    app: Router,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: Vec<u8>,
) -> (StatusCode, HeaderMap, Bytes) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let mut request = reqwest::Client::new()
        .request(method, format!("http://{addr}{uri}"))
        .body(body);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = request.send().await.unwrap();
    let status = response.status();
    let response_headers = response.headers().clone();
    let body = response.bytes().await.unwrap();
    server.abort();
    (status, response_headers, body)
}

fn json(body: &Bytes) -> serde_json::Value {
    serde_json::from_slice(body)
        .unwrap_or_else(|err| panic!("not JSON ({err}): {}", String::from_utf8_lossy(body)))
}

/// The config of a node started with `--keep`: the routes that write into its store are mounted.
fn keeping() -> GatewayConfig {
    GatewayConfig::new(DEFAULT_GATEWAY_MAX_CONCURRENT_REQUESTS).with_keep(true)
}

fn kept_router(store: SqliteBlockStore) -> Router {
    router_with_provider_config(Arc::new(store), keeping())
}

const SITE_A: [(&str, &str); 1] = [("x-orivon-partition", "site-a")];
const SITE_B: [(&str, &str); 1] = [("x-orivon-partition", "site-b")];

fn file_bytes(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 7 % 253) as u8).collect()
}

async fn add_file(app: &Router, headers: &[(&str, &str)], data: &[u8]) -> Cid {
    let (status, _, body) = orivon_call(
        app.clone(),
        Method::POST,
        "/orivon/add",
        headers,
        data.to_vec(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    json(&body)["cid"].as_str().unwrap().parse().unwrap()
}

#[tokio::test]
async fn health_names_the_orivon_features() {
    let app = kept_router(SqliteBlockStore::in_memory(1024).unwrap());
    let (status, headers, body) = plain_call(app, Method::GET, "/health", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, Bytes::from_static(b"ok\n"));
    assert_eq!(headers.get("x-orivon-node-features").unwrap(), "add,pin,car");
    assert_names_its_roots(&headers);
}

/// The browser reads these at every node, whether it keeps anything or not.
fn assert_names_its_roots(headers: &HeaderMap) {
    for name in ["extra-roots", "extra-roots-skipped", "certificate-refusals"] {
        let value = headers.get(format!("x-orivon-node-{name}")).unwrap();
        value.to_str().unwrap().parse::<u64>().unwrap();
    }
}

#[tokio::test]
async fn a_node_started_without_keep_answers_the_routers_own_404_on_every_route_that_writes_into_its_store() {
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let app = router(store.clone());
    let site = folder();
    let cid = cid_from_data(CODEC_RAW, b"x");
    let routes = [
        (Method::POST, "/orivon/add".to_string(), b"a small file".to_vec()),
        (Method::POST, format!("/orivon/pin/{cid}"), Vec::new()),
        (Method::DELETE, format!("/orivon/pin/{cid}"), Vec::new()),
        (Method::GET, "/orivon/pins".to_string(), Vec::new()),
        (Method::POST, "/orivon/import".to_string(), car_of(&[site.root], &site.blocks)),
    ];
    let mut answered = Vec::new();
    for (method, uri, body) in routes {
        let (status, _, said) = orivon_call(app.clone(), method.clone(), &uri, &SITE_A, body).await;
        // The router's own 404 has no body; a handler's 404 says why.
        if status != StatusCode::NOT_FOUND || !said.is_empty() {
            answered.push(format!("{method} {uri}: {status}, {} bytes", said.len()));
        }
    }
    assert!(answered.is_empty(), "these routes are mounted: {answered:#?}");
    assert_eq!(store.block_count().unwrap(), 0);
}

#[test]
fn keep_is_off_in_a_new_config_and_on_when_asked() {
    assert!(!GatewayConfig::new(1).keep());
    assert!(!GatewayConfig::default().keep());
    assert!(GatewayConfig::new(1).with_keep(true).keep());
    assert!(!GatewayConfig::new(1).with_keep(true).with_keep(false).keep());
}

#[tokio::test]
async fn a_node_started_without_keep_answers_health_with_no_features_header() {
    let app = router(SqliteBlockStore::in_memory(1024).unwrap());
    let (status, headers, body) = plain_call(app, Method::GET, "/health", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, Bytes::from_static(b"ok\n"));
    assert!(headers.get("x-orivon-node-features").is_none(), "{headers:?}");
    assert_names_its_roots(&headers);
}

#[tokio::test]
async fn add_keeps_a_small_file_as_its_raw_leaf_for_the_caller_only() {
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let data = b"a file small enough for one chunk";

    let cid = add_file(&app, &SITE_A, data).await;

    assert_eq!(cid, cid_from_data(CODEC_RAW, data));
    let (status, _, body) = plain_call(
        app.clone(),
        Method::GET,
        &format!("/ipfs/{cid}?format=raw"),
        &SITE_A,
    )
    .await;
    assert_eq!((status, body), (StatusCode::OK, Bytes::from_static(data)));
    let (other, _, _) = plain_call(
        app,
        Method::GET,
        &format!("/ipfs/{cid}?format=raw"),
        &SITE_B,
    )
    .await;
    assert_eq!(other, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn add_builds_a_unixfs_dag_that_reads_back() {
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let data = file_bytes(600 * 1024);

    let cid = add_file(&app, &SITE_A, &data).await;

    assert_eq!(cid.codec(), CODEC_DAG_PB);
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    let read = UnixfsResolver::new().read_file(&a, &cid, "").unwrap();
    assert_eq!(read, data);
    // Three leaves and the root, none visible to another partition.
    assert_eq!(store.block_count().unwrap(), 4);
    let b = store.scoped(BlockPartition::keyed("site-b").unwrap());
    assert!(UnixfsResolver::new().read_file(&b, &cid, "").is_err());
}

#[tokio::test]
async fn add_answers_the_same_cid_for_the_same_bytes() {
    let app = kept_router(SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap());
    let data = file_bytes(300 * 1024);
    assert_eq!(
        add_file(&app, &SITE_A, &data).await,
        add_file(&app, &SITE_B, &data).await
    );
}

#[tokio::test]
async fn the_orivon_routes_require_a_well_formed_partition() {
    let app = kept_router(SqliteBlockStore::in_memory(1024 * 1024).unwrap());
    let cid = cid_from_data(CODEC_RAW, b"x");
    let routes = [
        (Method::POST, "/orivon/add".to_string()),
        (Method::POST, format!("/orivon/pin/{cid}")),
        (Method::DELETE, format!("/orivon/pin/{cid}")),
        (Method::GET, "/orivon/pins".to_string()),
        (Method::POST, "/orivon/import".to_string()),
    ];
    for (method, uri) in routes {
        for headers in [
            vec![],
            vec![("x-orivon-partition", "has space")],
            vec![("x-orivon-partition", "")],
        ] {
            let (status, _, _) =
                orivon_call(app.clone(), method.clone(), &uri, &headers, b"x".to_vec()).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "{method} {uri} {headers:?}"
            );
        }
    }
}

#[tokio::test]
async fn add_refuses_a_body_over_the_limit() {
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let app = router_with_provider_config(
        Arc::new(store.clone()),
        keeping().with_add_max_body_bytes(1000),
    );
    let (status, _, _) = orivon_call(
        app.clone(),
        Method::POST,
        "/orivon/add",
        &SITE_A,
        vec![1; 1001],
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(store.block_count().unwrap(), 0);
    let (status, _, _) =
        orivon_call(app, Method::POST, "/orivon/add", &SITE_A, vec![1; 1000]).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn pin_keeps_what_was_added_through_eviction_and_unpin_lets_it_go() {
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    let kept = file_bytes(600 * 1024);
    let kept_cid = add_file(&app, &SITE_A, &kept).await;

    let (status, headers, body) = orivon_call(
        app.clone(),
        Method::POST,
        &format!("/orivon/pin/{kept_cid}"),
        &SITE_A,
        Vec::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(headers.get(CONTENT_TYPE).unwrap(), "application/json");
    let pinned = json(&body);
    assert_eq!(pinned["cid"], kept_cid.to_string());
    assert_eq!(pinned["blocks"], 4);
    assert_eq!(pinned["bytes"], a.total_bytes().unwrap());

    let other_cid = add_file(&app, &SITE_A, &file_bytes(600 * 1024 + 1)).await;
    assert_ne!(other_cid, kept_cid);
    // A trim to nothing takes every block that is not pinned.
    store.trim_blocks_to(0).unwrap();
    assert_eq!(
        UnixfsResolver::new().read_file(&a, &kept_cid, "").unwrap(),
        kept
    );
    assert!(UnixfsResolver::new().read_file(&a, &other_cid, "").is_err());
    assert_eq!(a.total_bytes().unwrap(), pinned["bytes"].as_u64().unwrap());

    let (status, _, body) = orivon_call(
        app.clone(),
        Method::GET,
        "/orivon/pins",
        &SITE_A,
        Vec::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let listed = json(&body);
    assert_eq!(listed["pins"][0]["cid"], kept_cid.to_string());
    assert_eq!(listed["pins"].as_array().unwrap().len(), 1);
    assert_eq!(listed["bytes"], pinned["bytes"]);
    assert_eq!(listed["capBytes"], DEFAULT_GATEWAY_PIN_CAP_BYTES);

    let uri = format!("/orivon/pin/{kept_cid}");
    let (status, _, _) = orivon_call(app.clone(), Method::DELETE, &uri, &SITE_A, Vec::new()).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, _) = orivon_call(app.clone(), Method::DELETE, &uri, &SITE_A, Vec::new()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, _, body) = orivon_call(
        app.clone(),
        Method::GET,
        "/orivon/pins",
        &SITE_A,
        Vec::new(),
    )
    .await;
    assert!(json(&body)["pins"].as_array().unwrap().is_empty());

    // Unpinned, the file is cache again.
    store.trim_blocks_to(0).unwrap();
    assert!(UnixfsResolver::new().read_file(&a, &kept_cid, "").is_err());
}

#[tokio::test]
async fn pins_are_partitioned() {
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = kept_router(store);
    let data = file_bytes(300 * 1024);
    let cid = add_file(&app, &SITE_A, &data).await;
    let uri = format!("/orivon/pin/{cid}");

    // Site B holds no copy: nothing for it to pin, and it cannot see A's pin.
    let (status, _, _) = orivon_call(app.clone(), Method::POST, &uri, &SITE_B, Vec::new()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, _) = orivon_call(app.clone(), Method::POST, &uri, &SITE_A, Vec::new()).await;
    assert_eq!(status, StatusCode::OK);
    let (_, _, body) = orivon_call(
        app.clone(),
        Method::GET,
        "/orivon/pins",
        &SITE_B,
        Vec::new(),
    )
    .await;
    assert!(json(&body)["pins"].as_array().unwrap().is_empty());
    let (status, _, _) = orivon_call(app.clone(), Method::DELETE, &uri, &SITE_B, Vec::new()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, _, body) = orivon_call(app, Method::GET, "/orivon/pins", &SITE_A, Vec::new()).await;
    assert_eq!(json(&body)["pins"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn pin_over_the_cap_answers_507_and_pins_nothing() {
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = router_with_provider_config(
        Arc::new(store),
        keeping().with_pin_cap_bytes(300 * 1024),
    );
    let small = add_file(&app, &SITE_A, &file_bytes(200 * 1024)).await;
    let large = add_file(&app, &SITE_A, &file_bytes(600 * 1024)).await;

    let (status, _, _) = orivon_call(
        app.clone(),
        Method::POST,
        &format!("/orivon/pin/{small}"),
        &SITE_A,
        Vec::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _, body) = orivon_call(
        app.clone(),
        Method::POST,
        &format!("/orivon/pin/{large}"),
        &SITE_A,
        Vec::new(),
    )
    .await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    assert!(String::from_utf8_lossy(&body).contains("cap of 307200"));

    let (_, _, body) = orivon_call(app, Method::GET, "/orivon/pins", &SITE_A, Vec::new()).await;
    let listed = json(&body);
    assert_eq!(listed["pins"].as_array().unwrap().len(), 1);
    assert_eq!(listed["pins"][0]["cid"], small.to_string());
}

#[tokio::test]
async fn pin_refuses_a_block_it_cannot_follow() {
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let cbor = Cid::new_v1(0x71, *cid_from_data(CODEC_RAW, b"{}").hash());
    store
        .scoped(BlockPartition::keyed("site-a").unwrap())
        .put_block(&cbor, b"{}")
        .unwrap();
    let app = kept_router(store);

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{cbor}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&body).contains("only raw and dag-pb"));
}

#[tokio::test]
async fn pin_of_a_bad_cid_is_a_bad_request() {
    let app = kept_router(SqliteBlockStore::in_memory(1024).unwrap());
    let (status, _, _) = orivon_call(
        app,
        Method::POST,
        "/orivon/pin/not-a-cid",
        &SITE_A,
        Vec::new(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// A routing service and an HTTP block provider in one server: it names
/// itself as the provider of every CID and serves `blocks` raw.
async fn spawn_block_network(
    blocks: HashMap<String, Vec<u8>>,
) -> (String, tokio::task::JoinHandle<()>) {
    spawn_block_network_slowing(blocks, None).await
}

/// `slow` is a CID that is answered at once; every other block waits for the
/// delay first.
async fn spawn_block_network_slowing(
    blocks: HashMap<String, Vec<u8>>,
    slow: Option<(String, Duration)>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let blocks = Arc::new(blocks);
    let app = Router::new()
        .route(
            "/routing/v1/providers/{cid}",
            get(move || async move {
                format!(
                    r#"{{"Providers":[{{"Schema":"peer","ID":"12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP","Addrs":["/ip4/127.0.0.1/tcp/{}/http"],"Protocols":["transport-ipfs-gateway-http"]}}]}}"#,
                    addr.port()
                )
            }),
        )
        .route(
            "/ipfs/{cid}",
            get(move |Path(cid): Path<String>| {
                let blocks = blocks.clone();
                let slow = slow.clone();
                async move {
                    if let Some((fast, delay)) = slow {
                        if cid != fast {
                            tokio::time::sleep(delay).await;
                        }
                    }
                    match blocks.get(&cid) {
                        Some(data) => (StatusCode::OK, data.clone()).into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            }),
        );
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}/routing/v1"), task)
}

/// Like `spawn_block_network`, but `missing` is a CID the provider answers 404 for the first
/// `misses` times it is asked, then serves like any other.
async fn spawn_block_network_missing_at_first(
    blocks: HashMap<String, Vec<u8>>,
    missing: String,
    misses: usize,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let blocks = Arc::new(blocks);
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/routing/v1/providers/{cid}",
            get(move || async move {
                format!(
                    r#"{{"Providers":[{{"Schema":"peer","ID":"12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP","Addrs":["/ip4/127.0.0.1/tcp/{}/http"],"Protocols":["transport-ipfs-gateway-http"]}}]}}"#,
                    addr.port()
                )
            }),
        )
        .route(
            "/ipfs/{cid}",
            get(move |Path(cid): Path<String>| {
                let blocks = blocks.clone();
                let missing = missing.clone();
                let asked = asked.clone();
                async move {
                    if cid == missing
                        && asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < misses
                    {
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    match blocks.get(&cid) {
                        Some(data) => (StatusCode::OK, data.clone()).into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            }),
        );
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}/routing/v1"), task)
}

fn network_node(router_url: &str, store: &SqliteBlockStore) -> Router {
    let provider = FetchingBlockProvider::new(
        store.clone(),
        orivon_ipfs_routing::DelegatedRoutingClient::new(router_url),
    );
    router_with_provider_config(Arc::new(provider), keeping())
}

/// The blocks of a file as `add` would make them, by CID string.
fn dag_of(data: &[u8]) -> (Cid, HashMap<String, Vec<u8>>) {
    let mut blocks = HashMap::new();
    let root = build_file(data, DEFAULT_CHUNK_SIZE, DEFAULT_MAX_LINKS, |block| {
        blocks.insert(block.cid().to_string(), block.data().to_vec());
        Ok::<(), ()>(())
    })
    .unwrap();
    (root, blocks)
}

#[tokio::test]
async fn pin_fetches_and_verifies_every_block_from_the_network() {
    let data = file_bytes(700 * 1024);
    let (root, blocks) = dag_of(&data);
    let block_count = blocks.len();
    let (router_url, server) = spawn_block_network(blocks).await;
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = network_node(&router_url, &store);

    let (status, _, body) = orivon_call(
        app.clone(),
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let pinned = json(&body);
    assert_eq!(pinned["blocks"], block_count);
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert_eq!(
        UnixfsResolver::new().read_file(&a, &root, "").unwrap(),
        data
    );
    assert_eq!(a.pinned_bytes().unwrap(), a.total_bytes().unwrap());
    // Kept for the caller alone.
    let b = store.scoped(BlockPartition::keyed("site-b").unwrap());
    assert!(UnixfsResolver::new().read_file(&b, &root, "").is_err());
    assert!(b.pins().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn a_failed_pin_keeps_the_blocks_it_fetched_and_pins_nothing() {
    let data = file_bytes(700 * 1024);
    let (root, mut blocks) = dag_of(&data);
    // The provider has the root and the first leaf but not the others.
    let leaves: Vec<String> = blocks
        .keys()
        .filter(|key| **key != root.to_string())
        .cloned()
        .collect();
    for key in &leaves[1..] {
        blocks.remove(key);
    }
    let missing: Vec<String> = leaves[1..].to_vec();
    let (router_url, server) = spawn_block_network(blocks).await;
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let provider = FetchingBlockProvider::new(
        store.clone(),
        orivon_ipfs_routing::DelegatedRoutingClient::new(&router_url),
    );
    let app = router_with_provider_config(
        Arc::new(provider),
        keeping().with_pin_timeout(Duration::from_secs(14)),
    );

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    // The provider lacks the blocks and nothing says it never will: the pin asks again until its own time ends
    // (one try of a fetch takes about ten seconds here, where the provider has no Bitswap), and the answer says
    // how far it got and names a block it could not fetch.
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    let said = String::from_utf8_lossy(&body);
    assert!(said.contains("blocks fetched, could not fetch block"), "{said}");
    assert!(missing.iter().any(|cid| said.contains(cid.as_str())), "{said}");
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert!(a.block_count().unwrap() >= 1, "fetched blocks stay cached");
    assert!(a.pins().unwrap().is_empty());
    assert_eq!(a.pinned_bytes().unwrap(), 0);
    server.abort();
}

#[tokio::test]
async fn a_provider_that_sends_wrong_bytes_is_not_pinned() {
    let data = file_bytes(100);
    let root = cid_from_data(CODEC_RAW, &data);
    let forged = HashMap::from([(root.to_string(), b"forged bytes".to_vec())]);
    let (router_url, server) = spawn_block_network(forged).await;
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let provider = FetchingBlockProvider::new(
        store.clone(),
        orivon_ipfs_routing::DelegatedRoutingClient::new(&router_url),
    );
    let app = router_with_provider_config(
        Arc::new(provider),
        keeping().with_pin_timeout(Duration::from_secs(14)),
    );

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    // The bytes are dropped, the block counts as one that has not arrived, and the pin says which.
    let said = String::from_utf8_lossy(&body);
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{said}");
    assert!(said.contains(&format!("could not fetch block {root}")), "{said}");
    assert_eq!(store.block_count().unwrap(), 0);
    server.abort();
}

#[tokio::test]
async fn a_block_that_arrives_on_a_later_ask_does_not_end_the_pin() {
    let data = file_bytes(700 * 1024);
    let (root, blocks) = dag_of(&data);
    let block_count = blocks.len();
    let leaf = blocks
        .keys()
        .find(|key| **key != root.to_string())
        .cloned()
        .unwrap();
    // The first two times a leaf is asked for the provider says it has none: a peer that has not got
    // to it yet, or one that answered too slowly.
    let (router_url, server) = spawn_block_network_missing_at_first(blocks, leaf, 2).await;
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = network_node(&router_url, &store);

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(json(&body)["blocks"], block_count);
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert_eq!(a.pins().unwrap().len(), 1);
    assert_eq!(
        UnixfsResolver::new().read_file(&a, &root, "").unwrap(),
        data
    );
    server.abort();
}

#[tokio::test]
async fn the_orivon_routes_do_not_open_the_kubo_api() {
    let app = kept_router(SqliteBlockStore::in_memory(1024).unwrap());
    for (method, uri) in [
        (Method::GET, "/orivon/add"),
        (
            Method::GET,
            "/orivon/pin/bafkreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy",
        ),
        (Method::POST, "/orivon/pins"),
        (Method::POST, "/api/v0/pin/add"),
    ] {
        let (status, _, _) =
            orivon_call(app.clone(), method.clone(), uri, &SITE_A, Vec::new()).await;
        assert!(
            status == StatusCode::NOT_FOUND || status == StatusCode::METHOD_NOT_ALLOWED,
            "{method} {uri}: {status}"
        );
    }
}

#[tokio::test]
async fn a_pin_that_takes_too_long_answers_504_and_keeps_what_it_fetched() {
    let data = file_bytes(700 * 1024);
    let (root, blocks) = dag_of(&data);
    let (router_url, server) =
        spawn_block_network_slowing(blocks, Some((root.to_string(), Duration::from_secs(5)))).await;
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let provider = FetchingBlockProvider::new(
        store.clone(),
        orivon_ipfs_routing::DelegatedRoutingClient::new(&router_url),
    );
    let app = router_with_provider_config(
        Arc::new(provider),
        keeping().with_pin_timeout(Duration::from_millis(500)),
    );

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
    assert!(String::from_utf8_lossy(&body).contains(" blocks fetched, "));
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert!(a.block_count().unwrap() >= 1, "the root stays cached");
    assert!(a.pins().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn a_pin_larger_than_the_pin_budget_answers_507_not_a_retry() {
    let data = file_bytes(900 * 1024);
    let (root, blocks) = dag_of(&data);
    let (router_url, server) = spawn_block_network(blocks).await;
    // Pins may hold half of a 1 MiB store; the file is larger than that.
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let app = network_node(&router_url, &store);

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    assert!(String::from_utf8_lossy(&body).contains("budget of 524288"));
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert!(a.pins().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn pins_of_every_partition_share_the_pin_budget() {
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let first = add_file(&app, &SITE_A, &file_bytes(300 * 1024)).await;
    let second = add_file(&app, &SITE_B, &file_bytes(300 * 1024 + 1)).await;
    let (status, _, _) = orivon_call(
        app.clone(),
        Method::POST,
        &format!("/orivon/pin/{first}"),
        &SITE_A,
        Vec::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, _) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{second}"),
        &SITE_B,
        Vec::new(),
    )
    .await;

    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    assert!(store
        .scoped(BlockPartition::keyed("site-b").unwrap())
        .pins()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn add_while_pins_fill_the_store_answers_507_not_a_cid_without_leaves() {
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let pinned = add_file(&app, &SITE_A, &file_bytes(300 * 1024)).await;
    let (status, _, _) = orivon_call(
        app.clone(),
        Method::POST,
        &format!("/orivon/pin/{pinned}"),
        &SITE_A,
        Vec::new(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _, _) = orivon_call(
        app.clone(),
        Method::POST,
        "/orivon/add",
        &SITE_A,
        file_bytes(300 * 1024 + 1),
    )
    .await;

    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert_eq!(a.pins().unwrap().len(), 1);
    assert!(UnixfsResolver::new().read_file(&a, &pinned, "").is_ok());
}

#[tokio::test]
async fn a_second_pin_while_one_runs_answers_429() {
    let data = file_bytes(700 * 1024);
    let (root, blocks) = dag_of(&data);
    let (router_url, server) =
        spawn_block_network_slowing(blocks, Some((root.to_string(), Duration::from_secs(2)))).await;
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = network_node(&router_url, &store);
    let uri = format!("/orivon/pin/{root}");
    let running = (app.clone(), uri.clone());
    let first = tokio::spawn(async move {
        orivon_call(running.0, Method::POST, &running.1, &SITE_A, Vec::new()).await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    let (status, _, _) = orivon_call(app, Method::POST, &uri, &SITE_B, Vec::new()).await;

    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    first.abort();
    server.abort();
}

/// A network whose first ask for any block hangs for `stall` and whose later asks are answered at once.
async fn spawn_block_network_stalling_first(
    blocks: HashMap<String, Vec<u8>>,
    stall: Duration,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let blocks = Arc::new(blocks);
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/routing/v1/providers/{cid}",
            get(move || async move {
                format!(
                    r#"{{"Providers":[{{"Schema":"peer","ID":"12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP","Addrs":["/ip4/127.0.0.1/tcp/{}/http"],"Protocols":["transport-ipfs-gateway-http"]}}]}}"#,
                    addr.port()
                )
            }),
        )
        .route(
            "/ipfs/{cid}",
            get(move |Path(cid): Path<String>| {
                let blocks = blocks.clone();
                let asked = asked.clone();
                async move {
                    if asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                        tokio::time::sleep(stall).await;
                    }
                    match blocks.get(&cid) {
                        Some(data) => (StatusCode::OK, data.clone()).into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            }),
        );
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}/routing/v1"), task)
}

/// A node over `router_url` whose pins give up after `window` with no block landing.
fn network_node_stalling_after(
    router_url: &str,
    store: &SqliteBlockStore,
    window: Duration,
) -> Router {
    let provider = FetchingBlockProvider::new(
        store.clone(),
        orivon_ipfs_routing::DelegatedRoutingClient::new(router_url),
    );
    router_with_provider_config(
        Arc::new(provider),
        keeping().with_pin_stall_window(window),
    )
}

#[tokio::test]
async fn a_pin_with_no_block_landing_for_the_stall_window_answers_504_with_the_count() {
    let data = file_bytes(700 * 1024);
    let (root, blocks) = dag_of(&data);
    // The root answers at once; the leaves hang far longer than the window.
    let (router_url, server) =
        spawn_block_network_slowing(blocks, Some((root.to_string(), Duration::from_secs(60)))).await;
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = network_node_stalling_after(&router_url, &store, Duration::from_millis(1500));
    let started = Instant::now();

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    // The default pin timeout is ten minutes: this answer came from the window.
    let said = String::from_utf8_lossy(&body);
    assert!(started.elapsed() < Duration::from_secs(10), "{said}");
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{said}");
    assert!(said.contains("stalled"), "{said}");
    assert!(said.contains("1 blocks fetched, waiting for block"), "{said}");
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert!(a.block_count().unwrap() >= 1, "the root stays cached");
    assert!(a.pins().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn a_pin_of_a_cid_nobody_has_answers_404_at_the_stall_window() {
    let data = file_bytes(100);
    let root = cid_from_data(CODEC_RAW, &data);
    // The provider is named and answers 404 for it, as a peer that does not hold it does.
    let (router_url, server) = spawn_block_network(HashMap::new()).await;
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let app = network_node_stalling_after(&router_url, &store, Duration::from_millis(1500));
    let started = Instant::now();

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    let said = String::from_utf8_lossy(&body);
    assert!(started.elapsed() < Duration::from_secs(10), "{said}");
    assert_eq!(status, StatusCode::NOT_FOUND, "{said}");
    assert!(said.contains(&format!("no block of {root} arrived")), "{said}");
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert!(a.pins().unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn a_pin_whose_client_hangs_up_frees_the_pin_turn_and_the_next_pin_runs() {
    let data = file_bytes(700 * 1024);
    let (root, blocks) = dag_of(&data);
    let block_count = blocks.len();
    // The first ask hangs; every later one is answered at once.
    let (router_url, server) =
        spawn_block_network_stalling_first(blocks, Duration::from_secs(60)).await;
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = network_node(&router_url, &store);
    let uri = format!("/orivon/pin/{root}");
    let running = (app.clone(), uri.clone());
    let first = tokio::spawn(async move {
        orivon_call(running.0, Method::POST, &running.1, &SITE_A, Vec::new()).await
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    // The caller gives up: the connection closes with the pin unfinished.
    first.abort();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let started = Instant::now();

    let (status, _, body) = orivon_call(app, Method::POST, &uri, &SITE_A, Vec::new()).await;

    // Not 429 (the turn was freed), and the block the first pin abandoned is asked for again
    // rather than waited on through a fetch nobody drives.
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(json(&body)["blocks"], block_count);
    assert!(started.elapsed() < Duration::from_secs(20));
    server.abort();
}

/// The shape of a tree with two blocks under every block above the leaves.
fn narrow_tree_dag() -> (Cid, HashMap<String, Vec<u8>>, Vec<Cid>) {
    let data = file_bytes(8 * 1024);
    let mut blocks = HashMap::new();
    let root = build_file(&data, 1024, 2, |block| {
        blocks.insert(block.cid().to_string(), block.data().to_vec());
        Ok::<(), ()>(())
    })
    .unwrap();
    let below_root = block_links(&root, &blocks[&root.to_string()]).unwrap();
    (root, blocks, below_root)
}

/// How many blocks sit under `cid`, itself included.
fn blocks_under(blocks: &HashMap<String, Vec<u8>>, cid: &Cid) -> usize {
    1 + block_links(cid, &blocks[&cid.to_string()])
        .unwrap()
        .iter()
        .map(|child| blocks_under(blocks, child))
        .sum::<usize>()
}

#[tokio::test]
async fn a_block_that_never_arrives_holds_back_only_its_own_subtree() {
    let (root, mut blocks, below_root) = narrow_tree_dag();
    assert_eq!(below_root.len(), 2);
    let total = blocks.len();
    // One side's top block is nowhere; the other side's whole subtree is served.
    let stuck = below_root[0];
    let other_side = blocks_under(&blocks, &below_root[1]);
    blocks.remove(&stuck.to_string());
    assert!(other_side > 2, "the other side has levels of its own");
    let (router_url, server) = spawn_block_network(blocks).await;
    let store = SqliteBlockStore::in_memory(8 * 1024 * 1024).unwrap();
    let app = network_node_stalling_after(&router_url, &store, Duration::from_millis(2500));

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    // The root and every block of the other side landed while the stuck one was asked for again;
    // a walk that went a level at a time would have stopped at the root and the two blocks below.
    let said = String::from_utf8_lossy(&body);
    assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{said}");
    assert!(
        said.contains(&format!("{} blocks fetched", 1 + other_side)),
        "{said} (of {total} blocks)"
    );
    assert!(said.contains(&stuck.to_string()), "{said}");
    server.abort();
}

#[tokio::test]
async fn a_failure_asking_again_cannot_mend_ends_the_pin_at_once() {
    let cid = cid_from_data(CODEC_RAW, b"a block");
    let progress = PinProgress::new();
    let asked = std::sync::atomic::AtomicUsize::new(0);

    let result = ask_until_it_arrives(&cid, &progress, || {
        asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async {
            Err(PinFetchFailure {
                error: GatewayError::Internal("the node could not fetch the block: store".into()),
                may_arrive_later: false,
            })
        }
    })
    .await;

    assert!(matches!(result, Err(GatewayError::Internal(_))));
    assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(progress.fetched(), 0);
}

#[tokio::test]
async fn a_failure_that_may_mend_is_asked_again_until_the_block_arrives() {
    let cid = cid_from_data(CODEC_RAW, b"a block");
    let progress = PinProgress::new();
    let asked = std::sync::atomic::AtomicUsize::new(0);

    let result = ask_until_it_arrives(&cid, &progress, || {
        let ask = asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        async move {
            if ask < 2 {
                Err(PinFetchFailure {
                    error: GatewayError::NotFound("no provider has it yet".into()),
                    may_arrive_later: true,
                })
            } else {
                Ok(b"a block".to_vec())
            }
        }
    })
    .await;

    assert_eq!(result.unwrap(), b"a block".to_vec());
    assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(progress.fetched(), 1);
}

/// A CID whose multihash is blake3, which this node cannot check.
fn cid_of_unreadable_hash() -> Cid {
    let mut bytes = vec![0x01, 0x55, 0x1e, 0x20];
    bytes.extend_from_slice(&[5u8; 32]);
    Cid::try_from(bytes.as_slice()).unwrap()
}

#[tokio::test]
async fn a_pin_of_a_cid_whose_hash_the_node_cannot_check_is_refused_at_once() {
    let root = cid_of_unreadable_hash();
    // A provider is named and would answer 404, so a pin that went looking would run to the window.
    let (router_url, server) = spawn_block_network(HashMap::new()).await;
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let app = network_node_stalling_after(&router_url, &store, Duration::from_millis(1500));
    let started = Instant::now();

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    let said = String::from_utf8_lossy(&body);
    assert!(started.elapsed() < Duration::from_millis(1200), "{said}");
    assert_eq!(status, StatusCode::BAD_REQUEST, "{said}");
    assert!(said.contains("sha2-256"), "{said}");
    server.abort();
}

#[tokio::test]
async fn a_read_of_a_cid_whose_hash_the_node_cannot_check_answers_400_in_plain_words() {
    let cid = cid_of_unreadable_hash();
    let (router_url, server) = spawn_block_network(HashMap::new()).await;
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let app = network_node_stalling_after(&router_url, &store, Duration::from_millis(1500));
    let started = Instant::now();

    let (status, _, body) = plain_call(
        app,
        Method::GET,
        &format!("/ipfs/{cid}?format=raw"),
        &SITE_A,
    )
    .await;

    let said = String::from_utf8_lossy(&body);
    assert!(started.elapsed() < Duration::from_millis(1200), "{said}");
    assert_eq!(status, StatusCode::BAD_REQUEST, "{said}");
    assert!(said.contains("sha2-256"), "{said}");
    server.abort();
}

#[tokio::test]
async fn a_pin_whose_dag_links_to_a_hash_the_node_cannot_check_is_refused_at_once() {
    let leaf = cid_of_unreadable_hash();
    let root_data = directory_node(&[("big.bin", leaf, 10)]);
    let root = cid_from_data(CODEC_DAG_PB, &root_data);
    let (router_url, server) =
        spawn_block_network(HashMap::from([(root.to_string(), root_data)])).await;
    let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
    let app = network_node_stalling_after(&router_url, &store, Duration::from_millis(1500));
    let started = Instant::now();

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    let said = String::from_utf8_lossy(&body);
    assert!(started.elapsed() < Duration::from_millis(1200), "{said}");
    assert_eq!(status, StatusCode::BAD_REQUEST, "{said}");
    assert!(said.contains(&leaf.to_string()), "{said}");
    assert!(said.contains("sha2-256"), "{said}");
    server.abort();
}

#[tokio::test]
async fn a_pin_whose_store_cannot_write_answers_500_at_once_not_a_missing_block_at_the_window() {
    let data = file_bytes(100);
    let root = cid_from_data(CODEC_RAW, &data);
    let (router_url, server) =
        spawn_block_network(HashMap::from([(root.to_string(), data)])).await;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("blocks.db");
    let store = SqliteBlockStore::open(&db, 1024 * 1024).unwrap();
    // The disk fills: every write of a block is refused.
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER refuse BEFORE INSERT ON blocks BEGIN SELECT RAISE(ABORT, 'disk full'); END;",
        )
        .unwrap();
    let app = network_node_stalling_after(&router_url, &store, Duration::from_secs(4));
    let started = Instant::now();

    let (status, _, body) = orivon_call(
        app,
        Method::POST,
        &format!("/orivon/pin/{root}"),
        &SITE_A,
        Vec::new(),
    )
    .await;

    let said = String::from_utf8_lossy(&body);
    assert!(started.elapsed() < Duration::from_secs(3), "{said}");
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{said}");
    assert!(said.contains("disk full"), "{said}");
    server.abort();
}

// ---- POST /orivon/import ----

/// The dag-pb directory node `ipfs add -r` makes: UnixFS type 1 and one named
/// link per entry, in the order given (sorted by the caller).
fn directory_node(entries: &[(&str, Cid, u64)]) -> Vec<u8> {
    let varint = |value: u64| encode_varint(value as usize);
    let mut node = Vec::new();
    for (name, cid, tsize) in entries {
        let cid_bytes = cid.to_bytes();
        let mut link = vec![0x0a];
        link.extend(varint(cid_bytes.len() as u64));
        link.extend(cid_bytes);
        link.push(0x12);
        link.extend(varint(name.len() as u64));
        link.extend_from_slice(name.as_bytes());
        link.push(0x18);
        link.extend(varint(*tsize));
        node.push(0x12);
        node.extend(varint(link.len() as u64));
        node.extend(link);
    }
    node.extend_from_slice(&[0x0a, 0x02, 0x08, 0x01]);
    node
}

/// A CAR v1 as the common writers make it: the header with the roots, then
/// one section per block.
fn car_of(roots: &[Cid], blocks: &[(Cid, Vec<u8>)]) -> Vec<u8> {
    let mut header = vec![0xa2, 0x65];
    header.extend_from_slice(b"roots");
    header.push(0x80 + roots.len() as u8);
    for root in roots {
        let mut payload = vec![0u8];
        payload.extend(root.to_bytes());
        header.extend_from_slice(&[0xd8, 0x2a, 0x58, payload.len() as u8]);
        header.extend(payload);
    }
    header.push(0x67);
    header.extend_from_slice(b"version");
    header.push(0x01);
    let mut car = encode_varint(header.len());
    car.extend(header);
    for (cid, data) in blocks {
        let mut section = cid.to_bytes();
        section.extend_from_slice(data);
        car.extend(encode_varint(section.len()));
        car.extend(section);
    }
    car
}

struct Folder {
    root: Cid,
    blocks: Vec<(Cid, Vec<u8>)>,
    files: Vec<(&'static str, Vec<u8>)>,
}

/// `index.html` and `app.js` as raw leaves and `media/photo.bin` as a file of
/// three chunks, under two directories.
fn folder() -> Folder {
    let files = vec![
        ("app.js", b"console.log('hello')".to_vec()),
        ("index.html", b"<!doctype html><title>site</title>".to_vec()),
        ("media/photo.bin", file_bytes(600 * 1024)),
    ];
    let mut blocks: Vec<(Cid, Vec<u8>)> = Vec::new();
    let entry = |data: &[u8], blocks: &mut Vec<(Cid, Vec<u8>)>| {
        let mut size = 0;
        let root = build_file(data, DEFAULT_CHUNK_SIZE, DEFAULT_MAX_LINKS, |block| {
            size += block.data().len() as u64;
            blocks.push((*block.cid(), block.data().to_vec()));
            Ok::<(), ()>(())
        })
        .unwrap();
        (root, size)
    };
    let (js, js_size) = entry(&files[0].1, &mut blocks);
    let (html, html_size) = entry(&files[1].1, &mut blocks);
    let (photo, photo_size) = entry(&files[2].1, &mut blocks);
    let media = directory_node(&[("photo.bin", photo, photo_size)]);
    let media_cid = cid_from_data(CODEC_DAG_PB, &media);
    let media_size = media.len() as u64 + photo_size;
    blocks.push((media_cid, media));
    let top = directory_node(&[
        ("app.js", js, js_size),
        ("index.html", html, html_size),
        ("media", media_cid, media_size),
    ]);
    let root = cid_from_data(CODEC_DAG_PB, &top);
    blocks.push((root, top));
    Folder { root, blocks, files }
}

async fn import_car_call(
    app: &Router,
    headers: &[(&str, &str)],
    car: Vec<u8>,
) -> (StatusCode, Bytes) {
    let (status, _, body) = orivon_call(app.clone(), Method::POST, "/orivon/import", headers, car).await;
    (status, body)
}

fn blocks_bytes(blocks: &[(Cid, Vec<u8>)]) -> u64 {
    blocks.iter().map(|(_, data)| data.len() as u64).sum()
}

#[tokio::test]
async fn import_keeps_a_folder_pinned_for_the_caller_only_and_it_reads_back() {
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let site = folder();
    let car = car_of(&[site.root], &site.blocks);

    let (status, body) = import_car_call(&app, &SITE_A, car).await;

    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let answered = json(&body);
    assert_eq!(answered["cid"], site.root.to_string());
    assert_eq!(answered["blocks"], site.blocks.len());
    assert_eq!(answered["bytes"], blocks_bytes(&site.blocks));
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    for (path, data) in &site.files {
        assert_eq!(&UnixfsResolver::new().read_file(&a, &site.root, path).unwrap(), data, "{path}");
    }
    let b = store.scoped(BlockPartition::keyed("site-b").unwrap());
    assert!(UnixfsResolver::new().read_file(&b, &site.root, "index.html").is_err());

    // It is a pin: it is listed, it survives a trim to nothing, and an unpin makes it cache again.
    let (_, _, listed) = orivon_call(app.clone(), Method::GET, "/orivon/pins", &SITE_A, Vec::new()).await;
    assert_eq!(json(&listed)["pins"][0]["cid"], site.root.to_string());
    store.trim_blocks_to(0).unwrap();
    assert_eq!(
        UnixfsResolver::new().read_file(&a, &site.root, "app.js").unwrap(),
        site.files[0].1
    );
    let uri = format!("/orivon/pin/{}", site.root);
    let (status, _, _) = orivon_call(app.clone(), Method::DELETE, &uri, &SITE_A, Vec::new()).await;
    assert_eq!(status, StatusCode::OK);
    store.trim_blocks_to(0).unwrap();
    assert!(UnixfsResolver::new().read_file(&a, &site.root, "app.js").is_err());
}

#[tokio::test]
async fn import_of_the_same_car_twice_changes_nothing_and_each_site_keeps_its_own_copy() {
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let site = folder();
    let car = car_of(&[site.root], &site.blocks);

    let (first, _) = import_car_call(&app, &SITE_A, car.clone()).await;
    let (again, body) = import_car_call(&app, &SITE_A, car.clone()).await;
    let (other, _) = import_car_call(&app, &SITE_B, car).await;

    assert_eq!((first, again, other), (StatusCode::OK, StatusCode::OK, StatusCode::OK));
    assert_eq!(json(&body)["blocks"], site.blocks.len());
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert_eq!(a.pins().unwrap().len(), 1);
    let b = store.scoped(BlockPartition::keyed("site-b").unwrap());
    assert_eq!(b.pins().unwrap().len(), 1);
    assert_eq!(a.pinned_bytes().unwrap(), blocks_bytes(&site.blocks));
}

#[tokio::test]
async fn import_takes_a_single_file_and_an_identity_link() {
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let (file_root, blocks) = dag_of(&file_bytes(600 * 1024));
    let listed: Vec<(Cid, Vec<u8>)> = blocks
        .iter()
        .map(|(cid, data)| (cid.parse().unwrap(), data.clone()))
        .collect();
    let (status, body) = import_car_call(&app, &SITE_A, car_of(&[file_root], &listed)).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(json(&body)["cid"], file_root.to_string());

    // A directory whose one entry is an identity CID: its bytes are in the CID, so the CAR has no section for it.
    let inline = Cid::try_from(&[&[0x01, 0x55, 0x00, 6][..], b"inline"].concat()[..]).unwrap();
    let node = directory_node(&[("inline.txt", inline, 6)]);
    let root = cid_from_data(CODEC_DAG_PB, &node);
    let (status, body) = import_car_call(&app, &SITE_B, car_of(&[root], &[(root, node)])).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let b = store.scoped(BlockPartition::keyed("site-b").unwrap());
    assert_eq!(UnixfsResolver::new().read_file(&b, &root, "inline.txt").unwrap(), b"inline");
}

#[tokio::test]
async fn import_refuses_what_is_not_a_complete_dag_under_one_root_and_stores_nothing() {
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let site = folder();
    let good = car_of(&[site.root], &site.blocks);

    let top = site.blocks.last().unwrap().clone();
    let without_root: Vec<_> = site.blocks[..site.blocks.len() - 1].to_vec();
    let without_a_leaf: Vec<_> = site.blocks.iter().filter(|(cid, _)| *cid != site.blocks[0].0).cloned().collect();
    let mut with_a_stranger = site.blocks.clone();
    let stranger = cid_from_data(CODEC_RAW, b"nothing links here");
    with_a_stranger.push((stranger, b"nothing links here".to_vec()));
    let mut wrong_bytes = site.blocks.clone();
    wrong_bytes[0].1 = b"not what the CID names".to_vec();
    let not_the_dag = cid_from_data(CODEC_RAW, b"x");
    let cbor = Cid::new_v1(0x71, *not_the_dag.hash());

    let cases: Vec<(&str, Vec<u8>, &str)> = vec![
        ("empty body", Vec::new(), ""),
        ("garbage", b"not a car at all".to_vec(), "invalid"),
        ("cut short", good[..good.len() - 7].to_vec(), ""),
        ("root absent from the CAR", car_of(&[site.root], &without_root), "lacks the block"),
        ("a block the root reaches is absent", car_of(&[site.root], &without_a_leaf), "lacks the block"),
        ("a block the root does not reach", car_of(&[site.root], &with_a_stranger), "does not reach"),
        ("a block that is not its CID", car_of(&[site.root], &wrong_bytes), "hash"),
        ("no root", car_of(&[], &site.blocks), "0 roots"),
        ("two roots", car_of(&[site.root, top.0], &site.blocks), "2 roots"),
        ("a codec it cannot follow", car_of(&[cbor], &[(cbor, b"x".to_vec())]), "only raw and dag-pb"),
    ];
    for (name, car, words) in cases {
        let (status, body) = import_car_call(&app, &SITE_A, car).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{name}: {}", String::from_utf8_lossy(&body));
        assert!(String::from_utf8_lossy(&body).contains(words), "{name}: {}", String::from_utf8_lossy(&body));
        assert_eq!(store.block_count().unwrap(), 0, "{name}");
    }
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert!(a.pins().unwrap().is_empty());
}

/// The folder cut in two: the `media` directory with its photo is a DAG of its own, and the rest of
/// the folder names it by CID and leaves its blocks out.
struct Parts {
    media: (Cid, Vec<(Cid, Vec<u8>)>),
    rest: Vec<(Cid, Vec<u8>)>,
}

fn in_two_parts(site: &Folder) -> Parts {
    let last = site.blocks.len() - 1;
    Parts {
        media: (site.blocks[last - 1].0, site.blocks[2..last].to_vec()),
        rest: vec![site.blocks[0].clone(), site.blocks[1].clone(), site.blocks[last].clone()],
    }
}

#[tokio::test]
async fn import_takes_a_folder_in_two_parts_when_the_second_leaves_out_what_the_first_pinned() {
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let site = folder();
    let bytes = blocks_bytes(&site.blocks);
    // A cap that holds the folder once and no more: the part left out is counted once, not twice.
    let app = router_with_provider_config(
        Arc::new(store.clone()),
        keeping().with_pin_cap_bytes(bytes),
    );
    let parts = in_two_parts(&site);

    let (status, body) = import_car_call(&app, &SITE_A, car_of(&[parts.media.0], &parts.media.1)).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(json(&body)["blocks"], parts.media.1.len());
    let (status, body) = import_car_call(&app, &SITE_A, car_of(&[site.root], &parts.rest)).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let answered = json(&body);
    assert_eq!(answered["cid"], site.root.to_string());
    assert_eq!(answered["blocks"], site.blocks.len(), "the whole DAG, the blocks left out counted");
    assert_eq!(answered["bytes"], bytes);

    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert_eq!(a.pins().unwrap().len(), 2, "the part and the folder are two pins");
    assert_eq!(a.pinned_bytes().unwrap(), bytes, "every block counted once in the partition's total");
    assert_eq!(store.block_count().unwrap(), site.blocks.len() as u64);
    store.trim_blocks_to(0).unwrap();
    for (path, data) in &site.files {
        assert_eq!(&UnixfsResolver::new().read_file(&a, &site.root, path).unwrap(), data, "{path}");
    }
    // Unpinning the folder keeps the part's blocks pinned by the part.
    let uri = format!("/orivon/pin/{}", site.root);
    let (status, _, _) = orivon_call(app.clone(), Method::DELETE, &uri, &SITE_A, Vec::new()).await;
    assert_eq!(status, StatusCode::OK);
    store.trim_blocks_to(0).unwrap();
    assert!(UnixfsResolver::new().read_file(&a, &parts.media.0, "photo.bin").is_ok());
    assert!(UnixfsResolver::new().read_file(&a, &site.root, "app.js").is_err());
}

#[tokio::test]
async fn a_part_that_leaves_out_a_block_nobody_pinned_is_refused_and_a_site_cannot_lean_on_anothers_pins() {
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let app = kept_router(store.clone());
    let site = folder();
    let parts = in_two_parts(&site);
    let second = car_of(&[site.root], &parts.rest);

    // Nothing pinned yet.
    let (status, body) = import_car_call(&app, &SITE_A, second.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{}", String::from_utf8_lossy(&body));
    assert!(String::from_utf8_lossy(&body).contains("lacks the block"));
    assert_eq!(store.block_count().unwrap(), 0, "a refused part stores nothing, not even its own blocks");

    // The blocks are in the cache, which is not a pin.
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    for (cid, data) in &parts.media.1 {
        a.put_block(cid, data).unwrap();
    }
    let (status, _) = import_car_call(&app, &SITE_A, second.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "cached is not pinned");

    // Another site pinned them: they are not this site's.
    let (status, _) = import_car_call(&app, &SITE_B, car_of(&[parts.media.0], &parts.media.1)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = import_car_call(&app, &SITE_A, second.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "a pin of site-b is not a pin of site-a");
    assert!(a.pins().unwrap().is_empty());

    // Pinned in the site's own partition, the same second part comes in.
    let (status, _) = import_car_call(&app, &SITE_A, car_of(&[parts.media.0], &parts.media.1)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = import_car_call(&app, &SITE_A, second).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn a_second_part_over_the_pin_cap_answers_507_and_a_cap_that_holds_the_folder_takes_it() {
    let site = folder();
    let bytes = blocks_bytes(&site.blocks);
    let parts = in_two_parts(&site);
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let app = router_with_provider_config(
        Arc::new(store.clone()),
        keeping().with_pin_cap_bytes(bytes - 1),
    );
    let (first, _) = import_car_call(&app, &SITE_A, car_of(&[parts.media.0], &parts.media.1)).await;
    assert_eq!(first, StatusCode::OK);
    let (status, body) = import_car_call(&app, &SITE_A, car_of(&[site.root], &parts.rest)).await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{}", String::from_utf8_lossy(&body));
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert_eq!(a.pins().unwrap().len(), 1, "the part stays, the folder was not pinned");
    assert_eq!(store.block_count().unwrap(), parts.media.1.len() as u64, "and none of its blocks was stored");
}

#[tokio::test]
async fn import_over_the_pin_cap_answers_507_and_keeps_nothing() {
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let site = folder();
    let bytes = blocks_bytes(&site.blocks);
    let app = router_with_provider_config(
        Arc::new(store.clone()),
        keeping().with_pin_cap_bytes(bytes - 1),
    );

    let (status, body) = import_car_call(&app, &SITE_A, car_of(&[site.root], &site.blocks)).await;

    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    assert!(String::from_utf8_lossy(&body).contains(&format!("cap of {}", bytes - 1)));
    assert_eq!(store.block_count().unwrap(), 0);
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert!(a.pins().unwrap().is_empty());
}

#[tokio::test]
async fn import_counts_against_what_the_caller_already_pins_and_what_every_site_pins() {
    let site = folder();
    let bytes = blocks_bytes(&site.blocks);
    // A cap that holds the folder once: the partition's first pin fits and a second, different folder does not.
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let app = router_with_provider_config(
        Arc::new(store.clone()),
        keeping().with_pin_cap_bytes(bytes + 100),
    );
    let (status, _) = import_car_call(&app, &SITE_A, car_of(&[site.root], &site.blocks)).await;
    assert_eq!(status, StatusCode::OK);
    let (other_root, other_blocks) = dag_of(&file_bytes(200 * 1024));
    let other: Vec<(Cid, Vec<u8>)> = other_blocks
        .iter()
        .map(|(cid, data)| (cid.parse().unwrap(), data.clone()))
        .collect();
    let (status, _) = import_car_call(&app, &SITE_A, car_of(&[other_root], &other)).await;
    assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
    let a = store.scoped(BlockPartition::keyed("site-a").unwrap());
    assert_eq!(a.pins().unwrap().len(), 1);

    // The pins of every site together may hold half the store: a store of twice the folder takes it once and refuses another site's.
    let small = SqliteBlockStore::in_memory(bytes * 2).unwrap();
    let app = kept_router(small.clone());
    let (first, _) = import_car_call(&app, &SITE_A, car_of(&[site.root], &site.blocks)).await;
    let (second, body) = import_car_call(&app, &SITE_B, car_of(&[other_root], &other)).await;
    assert_eq!(first, StatusCode::OK);
    assert_eq!(second, StatusCode::INSUFFICIENT_STORAGE);
    assert!(String::from_utf8_lossy(&body).contains("across all partitions"));
}

#[tokio::test]
async fn import_refuses_a_body_over_the_limit_before_reading_it() {
    let store = SqliteBlockStore::in_memory(16 * 1024 * 1024).unwrap();
    let app = router_with_provider_config(
        Arc::new(store.clone()),
        keeping().with_pin_cap_bytes(1000),
    );
    // The limit is the cap and half of it again.
    assert_eq!(GatewayConfig::default().with_pin_cap_bytes(1000).import_max_body_bytes(), 1500);
    let (status, _) = import_car_call(&app, &SITE_A, vec![0; 1501]).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(store.block_count().unwrap(), 0);
}
