use anyhow::{Context, Result};
use axum::Router;
use clap::{ArgGroup, Parser, ValueEnum};
use libp2p_identity::Keypair;
use orivon_ipfs_core::parse_cid;
use orivon_ipfs_gateway::flusher::{self, InFlight};
use orivon_ipfs_gateway::{
    router_with_provider_and_name_resolver_config, serve_api, serve_conn, GatewayConfig,
    GatewayHtmlDirectoryPrefetchConfig, GatewayHtmlPrefetchConfig, GatewayHtmlRangeWarmConfig,
    PersistentNameResolver, DEFAULT_GATEWAY_MAX_CONCURRENT_REQUESTS, DEFAULT_GATEWAY_PIN_CAP_BYTES,
    DEFAULT_GATEWAY_REQUEST_QUEUE_TIMEOUT_MS, DEFAULT_GATEWAY_SMALL_BODY_CACHE_MAX_BYTES,
    DEFAULT_GATEWAY_STORE_CAP_BYTES,
};
use orivon_ipfs_namesys::{
    CachedNameResolver, CloudflareDohResolver, DefaultNameResolver, DelegatedIpnsResolver,
    HighestSequenceIpnsResolver, IpnsRecord, IpnsResolver, NamesysError,
};
use orivon_ipfs_retrieval::FetchingBlockProvider;
use orivon_ipfs_routing::{
    AutoRoutingClient, DelegatedRoutingClient, DhtIpnsResolver, LightDhtClient,
    ProviderRoutingClient, DEFAULT_BOOTSTRAP_PEERS, DEFAULT_DELEGATED_ROUTER,
    DEFAULT_DHT_QUERY_TIMEOUT, DEFAULT_MAX_DHT_PROVIDERS,
};
use orivon_ipfs_gateway::publish::{self, Deferred, NodeSource, Publisher, SwarmNet};
use orivon_ipfs_gateway::seen::{Seen, SeenIpns};
use orivon_ipfs_gateway::truth::TruthIpns;
use orivon_ipfs_serve::{KeptBlocks, P2pConfig, ServeNode};
use orivon_ipfs_store::{KeyMode, KeySecret, KeyVault, SqliteBlockStore};
use std::fmt;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

mod routing_preconnect;

const DEFAULT_TRACE_FILTER: &str =
    "orivon_ipfs_gateway=info,orivon_ipfs_retrieval=info,orivon_ipfs_namesys=info,orivon_ipfs_routing=info,warn";
const HTML_PREFETCH_MAX_ASSETS_ENV: &str = "ORIVON_IPFS_GATEWAY_HTML_PREFETCH_MAX_ASSETS";
const HTML_PREFETCH_MAX_BYTES_ENV: &str = "ORIVON_IPFS_GATEWAY_HTML_PREFETCH_MAX_BYTES";
const HTML_PREFETCH_CONCURRENCY_ENV: &str = "ORIVON_IPFS_GATEWAY_HTML_PREFETCH_CONCURRENCY";
const HTML_DIRECTORY_PREFETCH_MAX_DIRS_ENV: &str =
    "ORIVON_IPFS_GATEWAY_HTML_DIRECTORY_PREFETCH_MAX_DIRS";
const HTML_DIRECTORY_PREFETCH_MAX_BYTES_ENV: &str =
    "ORIVON_IPFS_GATEWAY_HTML_DIRECTORY_PREFETCH_MAX_BYTES";
const HTML_DIRECTORY_PREFETCH_CONCURRENCY_ENV: &str =
    "ORIVON_IPFS_GATEWAY_HTML_DIRECTORY_PREFETCH_CONCURRENCY";
const HTML_RANGE_WARM_MAX_BYTES_ENV: &str = "ORIVON_IPFS_GATEWAY_HTML_RANGE_WARM_MAX_BYTES";
const HTML_RANGE_WARM_CONCURRENCY_ENV: &str = "ORIVON_IPFS_GATEWAY_HTML_RANGE_WARM_CONCURRENCY";
const RAW_LINK_TSIZE_FAST_HEADERS_ENV: &str = "ORIVON_IPFS_ENABLE_RAW_LINK_TSIZE_FAST_HEADERS";
const STREAM_SMALL_BODIES_ENV: &str = "ORIVON_IPFS_GATEWAY_STREAM_SMALL_BODIES";

#[derive(Debug, Parser)]
#[command(author, version, about = "Orivon IPFS node")]
#[command(group(ArgGroup::new("swarm").multiple(true).args(["serve", "publish"])))]
struct Args {
    #[arg(long, default_value = "127.0.0.1:0")]
    addr: SocketAddr,
    #[arg(long)]
    db: Option<PathBuf>,
    #[arg(long)]
    import_car: Option<PathBuf>,
    #[arg(long)]
    export_car: Option<PathBuf>,
    #[arg(long)]
    root: Option<String>,
    #[arg(long)]
    online: bool,
    #[arg(long, default_value = DEFAULT_DELEGATED_ROUTER)]
    delegated_router: String,
    #[arg(long, value_enum, default_value_t = RoutingMode::Auto)]
    routing_mode: RoutingMode,
    #[arg(long, default_value_t = DEFAULT_GATEWAY_MAX_CONCURRENT_REQUESTS)]
    max_concurrent_requests: usize,
    #[arg(long, default_value_t = DEFAULT_GATEWAY_REQUEST_QUEUE_TIMEOUT_MS)]
    request_queue_timeout_ms: u64,
    #[arg(long, default_value_t = DEFAULT_GATEWAY_SMALL_BODY_CACHE_MAX_BYTES)]
    small_body_cache_max_bytes: usize,
    /// The block store's size in bytes; pins of all partitions together may
    /// hold at most half of it.
    #[arg(long, default_value_t = DEFAULT_GATEWAY_STORE_CAP_BYTES)]
    store_cap_bytes: u64,
    /// What the pins of one partition may hold, in bytes.
    #[arg(long, default_value_t = DEFAULT_GATEWAY_PIN_CAP_BYTES)]
    pin_cap_bytes: u64,
    /// Answer the routes that add, pin, list and import content into this node's store
    /// (`POST /orivon/add`, `POST` and `DELETE /orivon/pin/<cid>`, `GET /orivon/pins`,
    /// `POST /orivon/import`), and name `add,pin,car` in `x-orivon-node-features` at `/health`.
    /// Without it the node reads and serves, nothing else.
    #[arg(long)]
    keep: bool,
    #[arg(long, default_value_t = DEFAULT_DHT_QUERY_TIMEOUT.as_secs())]
    dht_query_timeout_secs: u64,
    #[arg(long, default_value_t = DEFAULT_MAX_DHT_PROVIDERS)]
    dht_max_providers: usize,
    #[arg(long)]
    trace_output: Option<PathBuf>,
    #[arg(long)]
    trace_filter: Option<String>,
    #[arg(long)]
    trace_span_list: bool,
    /// Accept blocks over HTTP (`POST /blocks`), dial peers (`POST /dial`) and offer the blocks
    /// to them over Bitswap. Off by default.
    #[arg(long, requires = "api_key")]
    serve: bool,
    /// 64 hex characters; every `/id`, `/blocks` and `/dial` request must send it as
    /// `x-orivon-key`.
    #[arg(long, value_parser = parse_api_key)]
    api_key: Option<String>,
    /// Provide the DAGs callers pinned, and publish IPNS names for them, in the callers' partitions
    /// (`/orivon/provide`, `/orivon/provided`, `/orivon/ipns/...`). Needs `--db`, `--online` with a
    /// routing mode of `auto` or `light-dht`, a way to be reached (`--relay`, `--p2p-port` or
    /// `--punch-port`), and exactly one of `--key-secret` and `--keys-in-memory`. Adds
    /// `provide,ipns,sealed-keys` to `x-orivon-node-features`. Not combined with `--serve`.
    #[arg(long, requires_all = ["db", "online"], conflicts_with = "serve")]
    publish: bool,
    /// 32 to 128 hexadecimal characters. The keys (the node's own and the IPNS keys) are sealed
    /// under it in `keys.db`, beside `--db`, which clearing the cache does not delete. It is never
    /// printed or logged. With `--publish`, or `--online` with a routing mode of `auto` or
    /// `light-dht`, which then answers the key routes without publishing.
    #[arg(long, conflicts_with = "keys_in_memory", value_name = "HEX", value_parser = secret_arg)]
    key_secret: Option<SecretArg>,
    /// Keep the keys in memory for this run: nothing is written, and the keys are gone when the
    /// node stops. Where `--key-secret` is allowed.
    #[arg(long)]
    keys_in_memory: bool,
    /// Lets `POST /dial` reach loopback and private addresses. For tests and local setups only.
    #[arg(long, hide = true)]
    allow_local_dial: bool,
    /// Accept libp2p connections on this TCP port (IPv4 and IPv6, every interface), and with an
    /// online `--routing-mode` of `auto` or `light-dht` announce `POST /provide` CIDs on the DHT
    /// while the computer is reachable from outside. Adds `POST /provide`, `DELETE /provide/<cid>`
    /// and `GET /status`, and the `x-orivon-node-features` header on `/health`.
    #[arg(long, requires = "swarm", value_parser = clap::value_parser!(u16).range(1..))]
    p2p_port: Option<u16>,
    /// A circuit relay v2 to hold a reservation on, `<address>/p2p/<relay id>` with `<address>`
    /// of the form `/ip4|ip6|dns4|dns6/<host>/tcp/<port>`. Repeat it for more relays. While a
    /// relay holds a reservation the node announces its circuit address, even when AutoNAT says
    /// the computer cannot be reached directly. Adds `relay` to `x-orivon-node-features` and
    /// `relays` to `GET /status`.
    #[arg(long, requires = "swarm", value_name = "MULTIADDR", value_parser = parse_relay)]
    relay: Vec<String>,
    /// Open a direct connection to a visitor by a hole punch, with no listener: every connection
    /// the node opens leaves from this local TCP port, so a relay sees one address of the node and a
    /// visitor can be told it. The node finds relays by the hop protocol they advertise, holds a
    /// reservation on two of them, and says through `GET /orivon/provided` (and `GET /status`)
    /// whether a punch can work. Needs `--publish`, and not `--p2p-port`. Adds `punch` to
    /// `x-orivon-node-features`.
    #[arg(long, requires = "publish", conflicts_with = "p2p_port", value_parser = clap::value_parser!(u16).range(1..))]
    punch_port: Option<u16>,
    /// `<address>/p2p/<peer id>,...` the DHT starts from instead of the public bootstrap peers.
    /// For tests only.
    #[arg(long, hide = true, value_delimiter = ',')]
    test_bootstrap: Vec<String>,
}

/// The value of `--key-secret` as it was typed. Its `Debug` shows nothing of it, so neither a
/// printed `Args` nor an error that holds one can leak it.
#[derive(Clone)]
struct SecretArg(String);

impl fmt::Debug for SecretArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretArg(<redacted>)")
    }
}

/// Any value is taken here and judged in `Args::check`, because clap quotes a value it refuses in
/// its error.
fn secret_arg(value: &str) -> Result<SecretArg, std::convert::Infallible> {
    Ok(SecretArg(value.to_string()))
}

const KEY_SECRET_REQUIRED: &str =
    "--publish needs --key-secret <hex> or --keys-in-memory: a key is never kept in plain";
const KEY_SECRET_FORMAT: &str = "--key-secret must be 32 to 128 hexadecimal characters, an even number of them";

impl Args {
    /// Whether a start without `--publish` answers the routes that only dial out (a put of a
    /// record, the kept list, the providers of a CID, and with a key flag the key routes): it is
    /// online with a routing mode that includes the DHT. Its swarm is made when a put first needs
    /// it.
    fn has_requested_routes(&self) -> bool {
        !self.publish
            && !self.serve
            && should_start_online_gateway(self)
            && matches!(self.routing_mode, RoutingMode::Auto | RoutingMode::LightDht)
    }

    /// Whether the node has a vault for its keys.
    fn has_keys(&self) -> bool {
        self.publish || self.key_secret.is_some() || self.keys_in_memory
    }

    /// What clap cannot say: how the swarm is reached in each mode.
    fn check(&self) -> Result<(), String> {
        if let Some(secret) = &self.key_secret {
            KeySecret::from_hex(&secret.0).map_err(|_| KEY_SECRET_FORMAT.to_string())?;
            if self.db.is_none() {
                return Err("--key-secret keeps the keys in keys.db beside --db".into());
            }
        }
        if !self.publish && (self.key_secret.is_some() || self.keys_in_memory) && !self.has_requested_routes() {
            return Err(
                "--key-secret and --keys-in-memory need --publish, or --online with --routing-mode auto or light-dht"
                    .into(),
            );
        }
        if self.publish {
            if self.key_secret.is_none() && !self.keys_in_memory {
                return Err(KEY_SECRET_REQUIRED.into());
            }
            if self.p2p_port.is_none() && self.relay.is_empty() && self.punch_port.is_none() {
                return Err("--publish needs --relay, --p2p-port or --punch-port to be reached".into());
            }
            if !should_start_online_gateway(self)
                || !matches!(self.routing_mode, RoutingMode::Auto | RoutingMode::LightDht)
            {
                return Err("--publish needs --online with --routing-mode auto or light-dht".into());
            }
        } else if self.p2p_port.is_none()
            && !(self.relay.is_empty() && (self.test_bootstrap.is_empty() || self.has_requested_routes()))
        {
            return Err("--relay and --test-bootstrap need --p2p-port".into());
        }
        Ok(())
    }
}

/// The listener and DHT settings for `--p2p-port`. The DHT needs the node online with a routing
/// mode that includes the DHT; otherwise the node only accepts connections.
fn p2p_config(args: &Args) -> Option<P2pConfig> {
    // A node that does not publish and has the routes that only dial out has no listener and no
    // way to be reached, and needs none: it puts and reads records.
    if args.has_requested_routes() {
        return Some(P2pConfig::dialing(bootstrap_peers(args)));
    }
    // A node that publishes may have no listener at all: a peer then reaches it through a relay.
    let port = match args.p2p_port {
        Some(port) => port,
        None if args.publish => 0,
        None => return None,
    };
    let mut config = P2pConfig::new(port).with_relays(args.relay.clone());
    if let Some(punch) = args.punch_port {
        config = config.with_punch_port(punch);
    }
    if should_start_online_gateway(args)
        && matches!(args.routing_mode, RoutingMode::Auto | RoutingMode::LightDht)
    {
        config = config.with_dht(bootstrap_peers(args));
    }
    Some(config)
}

/// The peers the DHT starts from.
fn bootstrap_peers(args: &Args) -> Vec<String> {
    if args.test_bootstrap.is_empty() {
        DEFAULT_BOOTSTRAP_PEERS.iter().map(|peer| peer.to_string()).collect()
    } else {
        args.test_bootstrap.clone()
    }
}

/// The shape of a relay address; whether it is public is checked when the node starts.
fn parse_relay(value: &str) -> Result<String, String> {
    orivon_ipfs_serve::parse_relay_addr(value, true).map(|_| value.to_string())
}

fn parse_api_key(value: &str) -> Result<String, String> {
    if serve_api::is_valid_api_key(value) {
        Ok(value.to_string())
    } else {
        Err("expected 64 hex characters".to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum RoutingMode {
    Auto,
    Delegated,
    LightDht,
    Offline,
}

// wasm32-wasip2 has no real OS threads (this port is single-threaded by
// design), so the runtime must be `current_thread` there; every other
// target keeps the default multi-thread flavor unchanged.
#[cfg_attr(not(target_os = "wasi"), tokio::main)]
#[cfg_attr(target_os = "wasi", tokio::main(flavor = "current_thread"))]
async fn main() -> Result<()> {
    let args = Args::parse();
    args.check().map_err(|reason| anyhow::anyhow!(reason))?;
    init_tracing(
        args.trace_output.as_deref(),
        args.trace_filter.as_deref(),
        args.trace_span_list,
    )?;
    // Before any client is built. Only a node with a database has a data folder.
    if let Some(folder) = args.db.as_deref().and_then(std::path::Path::parent) {
        orivon_ipfs_namesys::extra_roots::install_from(
            &folder.join(orivon_ipfs_namesys::extra_roots::FILE_NAME),
        );
    }
    let start_online_gateway = should_start_online_gateway(&args);
    let requested_routes = args.has_requested_routes();
    let has_keys = args.has_keys();
    let p2p = p2p_config(&args);
    let store = if let Some(path) = args.db.clone() {
        SqliteBlockStore::open(path, args.store_cap_bytes)?
    } else {
        SqliteBlockStore::in_memory(args.store_cap_bytes)?
    };
    let store = if has_keys {
        store.with_keys(open_keys(&args)?)
    } else {
        store
    };
    let publish_store = (args.publish || requested_routes).then(|| store.clone());
    let ending_store = store.clone();
    let in_flight = InFlight::default();
    flusher::spawn_flusher(&store, in_flight.clone());

    if let Some(car_path) = args.import_car {
        let bytes = fs::read(&car_path).with_context(|| format!("read {}", car_path.display()))?;
        let imported = store.import_car(&bytes)?;
        eprintln!("imported {} CAR blocks", imported.len());
    }

    if let Some(car_path) = args.export_car {
        let bytes = store.export_car()?;
        fs::write(&car_path, bytes).with_context(|| format!("write {}", car_path.display()))?;
        eprintln!("exported cache CAR to {}", car_path.display());
    }

    if let Some(root) = args.root {
        let root = parse_cid(&root)?;
        eprintln!("root: {root}");
    }

    let gateway_config = GatewayConfig::new(args.max_concurrent_requests)
        .with_request_queue_timeout(Duration::from_millis(args.request_queue_timeout_ms))
        .with_small_body_cache_max_bytes(args.small_body_cache_max_bytes)
        .with_html_prefetch(gateway_html_prefetch_config())
        .with_html_directory_prefetch(gateway_html_directory_prefetch_config())
        .with_html_range_warm(gateway_html_range_warm_config())
        .with_raw_link_tsize_fast_headers(raw_link_tsize_fast_headers_enabled())
        .with_stream_small_bodies(stream_small_bodies_enabled())
        // Orivon keeps every cache per partition; the rendered pages read and
        // write one block store shared by all callers, so this node answers
        // the trustless requests (which name their partition) and nothing else.
        .with_trustless_only(true)
        .with_pin_cap_bytes(args.pin_cap_bytes)
        .with_keep(args.keep);
    let delegated_endpoints = delegated_router_endpoints(&args.delegated_router);
    let dht = light_dht_client(args.dht_query_timeout_secs, args.dht_max_providers);
    // What the name lookups read lately, shared by the gateway and by the sequence check of a put,
    // so that a put does not look a name up again a moment after the page that asked for it did.
    let seen = Arc::new(Seen::default());
    let names: Arc<dyn IpnsResolver> = Arc::new(SeenIpns::new(
        ipns_resolver(args.routing_mode, delegated_endpoints.clone(), dht.clone()),
        seen.clone(),
    ));
    // What a lookup answers: the highest of what the walk finds and what this node keeps and has seen.
    let lookups: Arc<dyn IpnsResolver> = Arc::new(TruthIpns::new(names.clone(), seen.clone()));
    let router = if start_online_gateway {
        let delegated = delegated_routing_client(delegated_endpoints.clone());
        let routing = match args.routing_mode {
            RoutingMode::Auto => {
                ProviderRoutingClient::from(AutoRoutingClient::new(delegated, dht.clone()))
            }
            RoutingMode::Delegated => ProviderRoutingClient::from(delegated),
            RoutingMode::LightDht => ProviderRoutingClient::from(dht.clone()),
            RoutingMode::Offline => ProviderRoutingClient::Offline,
        };
        let provider = FetchingBlockProvider::new(store.clone(), routing);
        let name_resolver = CachedNameResolver::new(PersistentNameResolver::new(
            DefaultNameResolver::new(
                CloudflareDohResolver::default(),
                lookups,
            ),
            store,
        ));
        router_with_provider_and_name_resolver_config(
            Arc::new(provider),
            Arc::new(name_resolver),
            gateway_config,
        )
    } else {
        router_with_provider_and_name_resolver_config(
            Arc::new(store.clone()),
            Arc::new(PersistentNameResolver::cache_only(store)),
            gateway_config,
        )
    };
    let router = if args.publish {
        let kept_store = publish_store.clone().context("--publish keeps its rows in --db")?;
        report_keys(&kept_store);
        let kept = KeptBlocks::default().with_lender(publish::lender(kept_store.clone()));
        let keypair = node_identity(&kept_store);
        let node = ServeNode::start_with_identity(kept.clone(), args.allow_local_dial, p2p, keypair)
            .await
            .map_err(|err| anyhow::anyhow!("start the node's swarm: {err}"))?;
        let publisher = Publisher::new(
            kept_store,
            Arc::new(SwarmNet {
                node: NodeSource::Started(node),
                kept,
                names,
                seen: Some(seen),
                dht,
            }),
            publish::Limits::default(),
        );
        publisher.resume().await;
        tokio::spawn(publisher.clone().run());
        let router = publish::with_features(router.merge(publish::routes(publisher)));
        if args.punch_port.is_some() {
            publish::with_punch_feature(router)
        } else {
            router
        }
    } else if requested_routes {
        // The routes that only dial out. The swarm is made when a put first needs it, so a node
        // that only reads holds no connection and walks no DHT for them.
        let kept_store = publish_store.clone().context("these routes keep their rows in the store")?;
        let keys = has_keys;
        if keys {
            report_keys(&kept_store);
        }
        let keypair = node_identity(&kept_store);
        let kept = KeptBlocks::default();
        let allow_local = args.allow_local_dial;
        let start_kept = kept.clone();
        let deferred = Deferred::new(move || {
            let (kept, config, keypair) = (start_kept.clone(), p2p.clone(), keypair.clone());
            async move {
                tracing::info!(phase = "swarm_start", "a put needs the swarm: starting a node that only dials out");
                ServeNode::start_with_identity(kept, allow_local, config, keypair)
                    .await
                    .map_err(|err| {
                        tracing::warn!(phase = "swarm_start", %err, "the swarm did not start");
                        err.to_string()
                    })
            }
        });
        let publisher = Publisher::new(
            kept_store,
            Arc::new(SwarmNet {
                node: NodeSource::Deferred(deferred),
                kept,
                names,
                seen: Some(seen),
                dht,
            }),
            publish::Limits::default(),
        );
        tokio::spawn(publisher.clone().run_kept());
        publish::with_requested_features(router.merge(publish::requested_routes(publisher, keys)), keys)
    } else if args.serve {
        let kept = KeptBlocks::default();
        let node = ServeNode::start_with_p2p(kept.clone(), args.allow_local_dial, p2p)
            .await
            .map_err(|err| anyhow::anyhow!("start the serve node: {err}"))?;
        let features = node.features();
        let router = router.merge(serve_api::routes(serve_api::ServeApiState::new(
            kept,
            node,
            args.api_key.clone().unwrap_or_default(),
        )));
        match features {
            Some(features) => serve_api::with_features_header(router, features),
            None => router,
        }
    } else if start_online_gateway {
        // Online with no DHT to put on: a lookup of a record still finishes against its routers.
        publish::with_checked_feature(router)
    } else {
        router
    };
    // The tasks run when the accept loop first waits, so the bind is not delayed by them.
    routing_preconnect::spawn(
        start_online_gateway,
        args.routing_mode,
        &delegated_endpoints,
    );
    let served = serve_router(flusher::track(router, in_flight), args.addr).await;
    // The tasks that hold the store end with the runtime; this does not wait for them.
    if let Err(err) = ending_store.flush() {
        tracing::warn!(%err, "the block store's last batch did not commit");
    }
    served?;
    Ok(())
}

/// The keys of a node that publishes: sealed in `keys.db`, beside `--db`, under `--key-secret`,
/// or in memory for this run. A `keys.db` sealed by another secret is left as it is and the keys
/// are locked.
fn open_keys(args: &Args) -> Result<KeyVault> {
    let Some(secret) = &args.key_secret else {
        return Ok(KeyVault::memory());
    };
    let secret = KeySecret::from_hex(&secret.0).map_err(|_| anyhow::anyhow!(KEY_SECRET_FORMAT))?;
    let db = args.db.as_deref().context("the keys are kept beside --db")?;
    let dir = db
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    KeyVault::open_sealed(&dir.join("keys.db"), &secret).context("open keys.db")
}

/// Moves the plain keys an earlier version left in the cache database, and says what is not as it
/// should be. Nothing here names a key.
fn report_keys(store: &SqliteBlockStore) {
    let legacy = store.settle_legacy_keys();
    if store.keys().mode() == KeyMode::Locked {
        tracing::warn!("keys.db is sealed by another secret: it is left as it is, the keys are locked and the node's own key lasts this run only");
    }
    if legacy.plain_left {
        tracing::warn!("a plain key of an earlier version is still in the cache database; it is moved at the next start that opens keys.db with its secret");
    }
}

/// The node's key: made on the first start and kept in the keys, so the node has one name on the
/// network for as long as it has them. A key that does not open or decode is not a reason for the
/// node to stay down: this run has a key of its own and the kept one is left as it is.
fn node_identity(store: &SqliteBlockStore) -> Keypair {
    let fresh = Keypair::generate_ed25519();
    let encoded = match fresh.to_protobuf_encoding() {
        Ok(encoded) => encoded,
        Err(_) => return fresh,
    };
    match store
        .node_identity(&encoded)
        .ok()
        .and_then(|kept| Keypair::from_protobuf_encoding(&kept).ok())
    {
        Some(kept) => kept,
        None => {
            tracing::warn!("the node's kept key does not open: this run has a key of its own");
            fresh
        }
    }
}

fn init_tracing(
    trace_output: Option<&std::path::Path>,
    trace_filter: Option<&str>,
    trace_span_list: bool,
) -> Result<()> {
    let filter = if let Some(trace_filter) = trace_filter {
        tracing_subscriber::EnvFilter::try_new(trace_filter)
            .with_context(|| format!("parse trace filter {trace_filter:?}"))?
    } else if trace_output.is_some() {
        tracing_subscriber::EnvFilter::new(DEFAULT_TRACE_FILTER)
    } else {
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn"))
    };

    if let Some(path) = trace_output {
        let file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open trace output {}", path.display()))?;
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .flatten_event(true)
            .with_current_span(true)
            .with_span_list(trace_span_list)
            .with_writer(TraceFileWriter(Arc::new(file)))
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
    Ok(())
}

#[derive(Clone)]
struct TraceFileWriter(Arc<fs::File>);

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for TraceFileWriter {
    type Writer = &'a fs::File;

    fn make_writer(&'a self) -> Self::Writer {
        self.0.as_ref()
    }
}

async fn serve_router(router: Router, addr: SocketAddr) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    let bound = listener.local_addr()?;
    eprintln!("gateway listening on http://{bound}");
    serve_conn::serve_connections(listener, router).await
}

fn should_start_online_gateway(args: &Args) -> bool {
    args.online && args.routing_mode != RoutingMode::Offline
}

fn gateway_html_prefetch_config() -> GatewayHtmlPrefetchConfig {
    let max_assets = env_usize(HTML_PREFETCH_MAX_ASSETS_ENV, 0);
    let max_bytes = env_u64(HTML_PREFETCH_MAX_BYTES_ENV, 64 * 1024);
    let concurrency = env_usize(HTML_PREFETCH_CONCURRENCY_ENV, 2);
    GatewayHtmlPrefetchConfig::new(max_assets, max_bytes, concurrency)
}

fn gateway_html_directory_prefetch_config() -> GatewayHtmlDirectoryPrefetchConfig {
    let max_dirs = env_usize(HTML_DIRECTORY_PREFETCH_MAX_DIRS_ENV, 0);
    let max_bytes = env_u64(HTML_DIRECTORY_PREFETCH_MAX_BYTES_ENV, 64 * 1024);
    let concurrency = env_usize(HTML_DIRECTORY_PREFETCH_CONCURRENCY_ENV, 1);
    GatewayHtmlDirectoryPrefetchConfig::new(max_dirs, max_bytes, concurrency)
}

fn gateway_html_range_warm_config() -> GatewayHtmlRangeWarmConfig {
    let max_bytes = env_u64(HTML_RANGE_WARM_MAX_BYTES_ENV, 0);
    let concurrency = env_usize(HTML_RANGE_WARM_CONCURRENCY_ENV, 1);
    GatewayHtmlRangeWarmConfig::new(max_bytes, concurrency)
}

fn raw_link_tsize_fast_headers_enabled() -> bool {
    std::env::var_os(RAW_LINK_TSIZE_FAST_HEADERS_ENV).is_some()
}

fn stream_small_bodies_enabled() -> bool {
    std::env::var_os(STREAM_SMALL_BODIES_ENV).is_some()
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn light_dht_client(dht_query_timeout_secs: u64, dht_max_providers: usize) -> LightDhtClient {
    LightDhtClient::default()
        .with_query_timeout(Duration::from_secs(dht_query_timeout_secs))
        .with_max_providers(dht_max_providers)
}

fn delegated_routing_client(delegated_routers: Vec<String>) -> DelegatedRoutingClient {
    DelegatedRoutingClient::with_endpoints(delegated_routers)
}

fn delegated_router_endpoints(delegated_routers: &str) -> Vec<String> {
    delegated_routers
        .split(',')
        .map(str::trim)
        .filter(|endpoint| !endpoint.is_empty())
        .map(str::to_string)
        .collect()
}

fn ipns_resolver(
    routing_mode: RoutingMode,
    delegated_routers: Vec<String>,
    dht: LightDhtClient,
) -> Arc<dyn IpnsResolver> {
    match routing_mode {
        RoutingMode::Auto => {
            let routers = DelegatedIpnsResolver::with_endpoints(delegated_routers)
                .endpoint_resolvers()
                .into_iter()
                .map(|router| Arc::new(router) as Arc<dyn IpnsResolver>)
                .collect();
            Arc::new(HighestSequenceIpnsResolver::new(
                routers,
                vec![Arc::new(DhtIpnsResolver::new(dht))],
            ))
        }
        RoutingMode::Delegated => {
            Arc::new(DelegatedIpnsResolver::with_endpoints(delegated_routers))
        }
        RoutingMode::LightDht => Arc::new(DhtIpnsResolver::new(dht)),
        RoutingMode::Offline => Arc::new(OfflineIpnsResolver),
    }
}

#[derive(Debug, Clone)]
struct OfflineIpnsResolver;

#[async_trait::async_trait]
impl IpnsResolver for OfflineIpnsResolver {
    async fn resolve_ipns(&self, name: &str) -> orivon_ipfs_namesys::Result<IpnsRecord> {
        Err(NamesysError::NotFound(name.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_comma_separated_delegated_router_endpoints() {
        assert_eq!(
            delegated_router_endpoints(" https://one.example/routing/v1, ,https://two.example "),
            vec![
                "https://one.example/routing/v1".to_string(),
                "https://two.example".to_string()
            ]
        );
    }

    #[test]
    fn offline_routing_mode_disables_online_gateway() {
        let args = Args::try_parse_from([
            "orivon-ipfs-gateway",
            "--online",
            "--routing-mode",
            "offline",
        ])
        .expect("parse offline routing mode");

        assert!(!should_start_online_gateway(&args));
    }

    #[test]
    fn punch_port_is_a_way_to_be_reached_for_a_node_that_publishes() {
        let parse = |extra: &[&str]| {
            let mut all = vec![
                "orivon-ipfs-gateway", "--db", "blocks.db", "--online", "--publish", "--keys-in-memory",
            ];
            all.extend_from_slice(extra);
            Args::try_parse_from(all)
        };
        let no_way = parse(&[]).unwrap().check().unwrap_err();
        assert!(no_way.contains("--punch-port"), "{no_way}");
        assert_eq!(parse(&["--punch-port", "4242"]).unwrap().check(), Ok(()));
        assert!(parse(&["--punch-port", "0"]).is_err(), "port 0 names no port");
        assert!(parse(&["--punch-port", "4242", "--p2p-port", "4001"]).is_err());
        let alone = Args::try_parse_from(["orivon-ipfs-gateway", "--db", "blocks.db", "--online", "--punch-port", "4242"]);
        assert!(alone.is_err(), "it needs --publish");
    }

    #[test]
    fn serve_needs_a_valid_api_key() {
        let key = "ab".repeat(32);
        let args = |extra: &[&str]| {
            let mut all = vec!["orivon-ipfs-gateway"];
            all.extend_from_slice(extra);
            Args::try_parse_from(all)
        };
        assert!(args(&["--serve"]).is_err());
        assert!(args(&["--serve", "--api-key", "short"]).is_err());
        let parsed = args(&["--serve", "--api-key", &key]).unwrap();
        assert!(parsed.serve);
        assert!(!args(&[]).unwrap().serve);
    }

    #[test]
    fn p2p_port_needs_serve_and_a_real_port() {
        let key = "ab".repeat(32);
        let parse = |extra: &[&str]| {
            let mut all = vec!["orivon-ipfs-gateway", "--api-key", &key];
            all.extend_from_slice(extra);
            Args::try_parse_from(all)
        };
        assert!(parse(&["--p2p-port", "4801"]).is_err(), "needs --serve");
        assert!(parse(&["--serve", "--p2p-port", "0"]).is_err());
        assert!(parse(&["--serve", "--p2p-port", "70000"]).is_err());
        assert_eq!(parse(&["--serve", "--p2p-port", "4801"]).unwrap().p2p_port, Some(4801));
        assert_eq!(parse(&["--serve"]).unwrap().p2p_port, None);
        let bootstrap = parse(&["--serve", "--test-bootstrap", "/ip4/1.2.3.4/tcp/1/p2p/x"]);
        assert!(bootstrap.unwrap().check().is_err(), "needs --p2p-port");
    }

    #[test]
    fn relay_needs_a_listener_and_a_tcp_address_with_the_relay_id() {
        let key = "ab".repeat(32);
        let relay = "/ip4/93.184.216.34/tcp/4001/p2p/12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP";
        let other = "/dns4/relay.example/tcp/443/p2p/12D3KooWJdw4Tux8MAkbsVY6nLNtLnM25jS2EGNC7AFiJRQ6H7Cu";
        let parse = |extra: &[&str]| {
            let mut all = vec!["orivon-ipfs-gateway", "--serve", "--api-key", &key];
            all.extend_from_slice(extra);
            Args::try_parse_from(all)
        };
        assert!(parse(&["--relay", relay]).unwrap().check().is_err(), "needs --p2p-port");
        assert!(parse(&["--p2p-port", "4801", "--relay", "/ip4/93.184.216.34/tcp/4001"]).is_err());
        assert!(parse(&["--p2p-port", "4801", "--relay", "not an address"]).is_err());
        assert!(parse(&["--p2p-port", "4801", "--relay"]).is_err());
        assert!(parse(&["--p2p-port", "4801"]).unwrap().relay.is_empty());
        let args = parse(&["--p2p-port", "4801", "--relay", relay, "--relay", other]).unwrap();
        assert_eq!(args.relay, [relay, other]);
        assert_eq!(p2p_config(&args).unwrap().relays, [relay, other]);
        assert_eq!(p2p_config(&args).unwrap().features(), "serve,listen,relay");
    }

    #[test]
    fn the_dht_needs_an_online_routing_mode_that_includes_it() {
        let key = "ab".repeat(32);
        let config = |extra: &[&str]| {
            let mut all = vec!["orivon-ipfs-gateway", "--serve", "--api-key", &key, "--p2p-port", "4801"];
            all.extend_from_slice(extra);
            p2p_config(&Args::try_parse_from(all).unwrap()).unwrap()
        };
        assert!(config(&["--online", "--routing-mode", "auto"]).dht.is_some());
        assert!(config(&["--online", "--routing-mode", "light-dht"]).dht.is_some());
        assert!(config(&["--online", "--routing-mode", "delegated"]).dht.is_none());
        assert!(config(&["--online", "--routing-mode", "offline"]).dht.is_none());
        assert!(config(&["--routing-mode", "auto"]).dht.is_none(), "not online");
        let default_peers = config(&["--online"]).dht.unwrap().bootstrap;
        assert_eq!(default_peers.len(), DEFAULT_BOOTSTRAP_PEERS.len());
        let test_peers = config(&["--online", "--test-bootstrap", "/ip4/127.0.0.1/tcp/1/p2p/x,/ip4/127.0.0.1/tcp/2/p2p/y"]);
        assert_eq!(test_peers.dht.unwrap().bootstrap.len(), 2);
    }

    // T11
    #[test]
    fn publish_needs_a_key_secret_or_keys_in_memory_and_never_shows_the_secret() {
        let secret = "0123456789abcdef".repeat(4);
        let relay = "/ip4/93.184.216.34/tcp/4001/p2p/12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP";
        let parse = |extra: &[&str]| {
            let mut all = vec![
                "orivon-ipfs-gateway", "--db", "blocks.db", "--online", "--publish", "--relay", relay,
            ];
            all.extend_from_slice(extra);
            Args::try_parse_from(all)
        };
        let bare = parse(&[]).unwrap().check().unwrap_err();
        assert!(bare.contains("--key-secret") && bare.contains("--keys-in-memory"), "{bare}");
        assert!(parse(&["--keys-in-memory"]).unwrap().check().is_ok());
        let sealed = parse(&["--key-secret", &secret]).unwrap();
        assert!(sealed.check().is_ok());
        assert!(sealed.key_secret.is_some() && !sealed.keys_in_memory);
        assert!(parse(&["--key-secret", &secret, "--keys-in-memory"]).is_err(), "one or the other");

        let shown = format!("{sealed:?}");
        assert!(!shown.contains(&secret) && !shown.contains("0123456789abcdef"), "{shown}");
        for bad in ["short", &"g".repeat(40), &"a".repeat(33), &"a".repeat(130)] {
            let args = parse(&["--key-secret", bad]).unwrap();
            let refused = args.check().unwrap_err();
            assert_eq!(refused, KEY_SECRET_FORMAT);
            assert!(!refused.contains(bad) && !format!("{args:?}").contains(bad), "{bad}");
        }
        for flags in [&["--key-secret", &secret][..], &["--keys-in-memory"][..]] {
            let mut all = vec!["orivon-ipfs-gateway"];
            all.extend_from_slice(flags);
            let refused = Args::try_parse_from(all).unwrap().check().unwrap_err();
            assert!(!refused.contains(&secret), "needs somewhere to be used: {refused}");
        }
    }

    #[test]
    fn a_node_that_does_not_publish_answers_the_routes_that_only_dial_out_when_online_with_a_dht() {
        let parse = |extra: &[&str]| {
            let mut all = vec!["orivon-ipfs-gateway"];
            all.extend_from_slice(extra);
            Args::try_parse_from(all).unwrap()
        };
        for mode in ["auto", "light-dht"] {
            let args = parse(&["--online", "--routing-mode", mode]);
            assert!(args.has_requested_routes(), "{mode}");
            assert_eq!(args.check(), Ok(()));
            let config = p2p_config(&args).expect("a swarm to make when a put needs one");
            assert!(config.dial_only && config.port == 0 && config.relays.is_empty(), "{mode}: no listener, no relay");
            assert_eq!(config.dht.unwrap().bootstrap.len(), DEFAULT_BOOTSTRAP_PEERS.len());
        }
        for none in [
            &["--online", "--routing-mode", "delegated"][..],
            &["--online", "--routing-mode", "offline"][..],
            &["--routing-mode", "auto"][..],
            &[][..],
        ] {
            let args = parse(none);
            assert!(!args.has_requested_routes(), "{none:?}");
            assert!(p2p_config(&args).is_none(), "{none:?}");
        }
        let relay = "/ip4/93.184.216.34/tcp/4001/p2p/12D3KooWNDpFqyse9kR7aZwgEzh4U1mL6Zz6jEuRNFXJxL5D2KPP";
        let publishing = parse(&["--db", "blocks.db", "--online", "--publish", "--keys-in-memory", "--relay", relay]);
        assert!(!publishing.has_requested_routes(), "a node that publishes has all its routes");
        assert!(!p2p_config(&publishing).unwrap().dial_only);
        let key = "ab".repeat(32);
        let serving = parse(&["--online", "--serve", "--api-key", &key, "--p2p-port", "4801"]);
        assert!(!serving.has_requested_routes(), "serve mode has its own routes");
        assert!(!p2p_config(&serving).unwrap().dial_only);
        assert_eq!(
            parse(&["--online", "--test-bootstrap", "/ip4/127.0.0.1/tcp/1/p2p/x"]).check(),
            Ok(()),
            "a test bootstrap needs no listener here"
        );
        let relayed = parse(&["--online", "--serve", "--api-key", &key, "--relay", relay]);
        assert!(relayed.check().is_err(), "a relay still needs a listener");
    }

    #[test]
    fn the_key_flags_work_without_publish_where_the_routes_that_dial_out_are_and_keep_the_keys_beside_a_db() {
        let secret = "0123456789abcdef".repeat(4);
        let parse = |extra: &[&str]| {
            let mut all = vec!["orivon-ipfs-gateway"];
            all.extend_from_slice(extra);
            Args::try_parse_from(all).unwrap()
        };
        let sealed = parse(&["--online", "--routing-mode", "light-dht", "--db", "blocks.db", "--key-secret", &secret]);
        assert_eq!(sealed.check(), Ok(()));
        assert!(sealed.has_keys() && sealed.has_requested_routes());
        let memory = parse(&["--online", "--keys-in-memory"]);
        assert_eq!(memory.check(), Ok(()));
        assert!(memory.has_keys());
        assert!(!parse(&["--online"]).has_keys(), "no flag, no vault, no key routes");
        let no_db = parse(&["--online", "--key-secret", &secret]).check().unwrap_err();
        assert!(no_db.contains("--db") && !no_db.contains(&secret), "{no_db}");
        let offline = parse(&["--online", "--routing-mode", "offline", "--db", "blocks.db", "--keys-in-memory"]);
        assert!(offline.check().is_err(), "keys need the routes that use them");
        let short = parse(&["--online", "--db", "blocks.db", "--key-secret", "short"]).check().unwrap_err();
        assert_eq!(short, KEY_SECRET_FORMAT);
    }

    #[test]
    fn keep_is_off_unless_it_is_given() {
        let parse = |extra: &[&str]| {
            let mut all = vec!["orivon-ipfs-gateway"];
            all.extend_from_slice(extra);
            Args::try_parse_from(all).unwrap()
        };
        assert!(!parse(&[]).keep);
        assert!(parse(&["--keep"]).keep);
        assert!(parse(&["--online", "--routing-mode", "auto", "--keep"]).keep);
    }

    #[test]
    fn online_gateway_requires_online_flag() {
        let args = Args::try_parse_from(["orivon-ipfs-gateway", "--routing-mode", "auto"])
            .expect("parse auto routing mode");

        assert!(!should_start_online_gateway(&args));
    }

    #[test]
    fn auto_routing_mode_starts_online_gateway_when_enabled() {
        let args =
            Args::try_parse_from(["orivon-ipfs-gateway", "--online", "--routing-mode", "auto"])
                .expect("parse online auto routing mode");

        assert!(should_start_online_gateway(&args));
    }
}
