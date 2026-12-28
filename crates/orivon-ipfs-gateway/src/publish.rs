//! Publishing, for a caller that keeps a site in its partition: provide a pinned DAG so peers can
//! find and fetch it from this computer, and publish an IPNS name that points at it.
//!
//! Two routes serve a caller that signs its own IPNS records and keeps its keys itself: one lists
//! who provides a CID, and one takes a signed record exactly as it is, puts it on the DHT and puts
//! it again on a timer, so the node never sees that caller's key.
//!
//! The pin routes name the partition in `x-orivon-partition` and work on that partition's rows
//! alone. The key routes name a key scope in `x-orivon-keys`, which the host keeps stable where
//! the partition changes whenever the cache is cleared, and work on that scope's keys alone.
//! Publishing names both: the root is checked in the partition and the key in the scope.
//! Nothing is announced that a caller did not ask for by CID, and a name is published only for a
//! key the caller made in its own scope and a CID it pinned in the partition it names.

use super::{
    gateway_error, partition_from_headers, GatewayError, X_ORIVON_KEYS, X_ORIVON_PARTITION,
};
use async_trait::async_trait;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::Router;
use cid::Cid;
use libp2p_identity::Keypair;
use orivon_ipfs_core::parse_cid;
use data_encoding::BASE64;
use orivon_ipfs_namesys::{
    canonical_ipns_name, create_ipns_record, ipns_dht_record_key, ipns_name_of,
    verify_ipns_record, IpnsRecord, IpnsResolver, NamesysError, NewIpnsRecord,
};
use orivon_ipfs_routing::{LightDhtClient, ProviderLookup};
use crate::seen::Seen;
use orivon_ipfs_serve::{
    announce_set, KeptBlocks, NodeStatus, ProvideError, PunchState, PutSnapshot,
    PutWatch, ServeNode,
};
use orivon_ipfs_store::{
    BlockPartition, IpnsKeyRow, KeyMode, SqliteBlockStore, StoreError, StoredIpnsRecord,
};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::sync::Semaphore;

/// Roots one partition may provide at once.
pub const MAX_PROVIDED_PER_PARTITION: usize = 16;
/// IPNS keys one key scope may hold.
pub const MAX_IPNS_KEYS_PER_PARTITION: usize = 8;
/// Blocks announced with a provided root, the root included. One: a peer that finds the root and
/// reaches this node asks it for the rest of the folder, and every block announced costs the node a
/// walk of the DHT of about 1.4 MiB received, again every 12 hours.
pub const ANNOUNCED_WITH_ROOT: usize = 1;
/// How long a record the node makes stays valid when the request names no lifetime. A DHT server
/// keeps an IPNS record 48 hours at most, so a longer validity does not make a peer hold it
/// longer: it only lets the record be read as valid for as long, wherever a copy is found, and it
/// is put again every `REPUBLISH_EVERY` while the node runs.
pub const RECORD_LIFETIME: Duration = Duration::from_secs(48 * 60 * 60);
/// The shortest and the longest lifetime a publish may name for the record the node makes.
pub const RECORD_LIFETIME_MIN: Duration = Duration::from_secs(1);
pub const RECORD_LIFETIME_MAX: Duration = Duration::from_secs(365 * 24 * 60 * 60);
/// How often a record is made again and sent again while the node runs: with a lifetime of 48
/// hours, a new record before a tenth of it has passed, so the peers closest to the name hold a
/// recent one however the network changes.
pub const REPUBLISH_EVERY: Duration = Duration::from_secs(4 * 60 * 60);
/// How long a reader may cache a record.
pub const RECORD_TTL: Duration = Duration::from_secs(5 * 60);
/// How long a publish waits for a peer to take the record before it answers that none did.
pub const PUBLISH_DEADLINE: Duration = Duration::from_secs(60);
/// The pause between two tries of one publish, while the DHT has too few peers to store at.
pub const PUBLISH_RETRY: Duration = Duration::from_secs(3);
/// How often the node looks for a record or a provided root that is due.
const TICK: Duration = Duration::from_secs(30);
/// Longest label of a key.
const MAX_LABEL_LEN: usize = 64;
const MAX_BODY_BYTES: usize = 4 * 1024;
/// The body of a put: a record of 10 KiB at most in base64, and its name.
const MAX_PUT_BODY_BYTES: usize = 16 * 1024;
/// How often a record put on request is put again when the request names no period. A DHT server
/// keeps a record 36 to 48 hours, so twelve leaves three chances in each.
pub const KEPT_EVERY: Duration = Duration::from_secs(12 * 60 * 60);
/// The shortest and the longest period a request may name: a walk of the DHT costs about 1.4 MiB,
/// and a period over a day would let a record lapse between two puts.
pub const KEPT_EVERY_MIN: Duration = Duration::from_secs(60 * 60);
pub const KEPT_EVERY_MAX: Duration = Duration::from_secs(24 * 60 * 60);
/// Records the node keeps and puts again, over all callers: one browser node is shared by every
/// site, and a reader that keeps the names it reads takes a good many of them.
pub const MAX_KEPT_RECORDS: usize = 256;
/// How long a put waits to read what the network holds of the name, so as to refuse a record that
/// is behind it. A read that does not end in this time is reported and does not stop the put.
pub const SEQUENCE_CHECK: Duration = Duration::from_secs(15);

/// How many peers must hold a record before a put on request answers. The record has gone to the
/// twenty peers closest to its key by then, and the answer need not wait for the slowest of them:
/// a put used to answer when all twenty had, which took most of a minute for the last few.
pub const EARLY_PEERS: usize = 5;
/// How long a put asked to run in the background waits for its first peer before it answers that it
/// is still going. The walk to the closest peers takes seconds, so this is only the time a put that is
/// over at once (the closest peers already hold the record) needs to say so.
pub const BACKGROUND_FIRST_PEER: Duration = Duration::from_millis(200);
/// How long a record put once (`republishSeconds: 0`) stays in the list of kept records after its
/// put ends, so that whoever asked can read how it ended. It is never put again.
pub const ONCE_LISTED: Duration = Duration::from_secs(10 * 60);
/// How long a put that ended with some peers but fewer than `EARLY_PEERS` waits before the node puts
/// the record again, and how many times in a row it does so before the record's own period
/// governs. A put again reaches fewer new peers each time (a server that holds the record refuses
/// the same one), so the tries are few and apart.
pub const SHORT_PUT_RETRY: Duration = Duration::from_secs(5 * 60);
pub const SHORT_PUT_RETRIES: u32 = 3;
/// How long a provider lookup runs when the request names no time, and the longest it may name.
pub const PROVIDERS_WITHIN: Duration = Duration::from_secs(15);
pub const PROVIDERS_WITHIN_MAX: Duration = Duration::from_secs(30);
/// The most providers a lookup lists when the request names no number, and the most it may name.
pub const PROVIDERS_LISTED: usize = 20;
pub const PROVIDERS_LISTED_MAX: usize = 32;
/// Provider lookups that run at once: each opens a swarm of its own.
pub const PROVIDER_LOOKUPS: usize = 2;
/// What a provider lookup may take past its own time, for the swarm to be made.
const PROVIDERS_SETUP: Duration = Duration::from_secs(3);

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub provided_per_partition: usize,
    pub keys_per_partition: usize,
    pub lifetime: Duration,
    pub republish_every: Duration,
    pub ttl: Duration,
    pub deadline: Duration,
    pub retry: Duration,
    /// The period a record put on request is put again at, when the request names none, and the
    /// shortest and longest it may name.
    pub kept_every: Duration,
    pub kept_every_min: Duration,
    pub kept_every_max: Duration,
    /// Records put on request that the node keeps at once.
    pub kept_records: usize,
    pub sequence_check: Duration,
    /// Peers that must hold a record before a put on request answers, how long a put asked to run
    /// in the background waits for the first, and how long a record put once stays listed.
    pub early_peers: usize,
    pub first_peer: Duration,
    pub once_listed: Duration,
    /// The wait before, and the number of, puts again of a kept record whose put reached some peers
    /// but fewer than `early_peers`.
    pub short_retry: Duration,
    pub short_retries: u32,
    pub providers_within: Duration,
    pub providers_within_max: Duration,
    pub providers_listed: usize,
    pub providers_listed_max: usize,
    pub provider_lookups: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            provided_per_partition: MAX_PROVIDED_PER_PARTITION,
            keys_per_partition: MAX_IPNS_KEYS_PER_PARTITION,
            lifetime: RECORD_LIFETIME,
            republish_every: REPUBLISH_EVERY,
            ttl: RECORD_TTL,
            deadline: PUBLISH_DEADLINE,
            retry: PUBLISH_RETRY,
            kept_every: KEPT_EVERY,
            kept_every_min: KEPT_EVERY_MIN,
            kept_every_max: KEPT_EVERY_MAX,
            kept_records: MAX_KEPT_RECORDS,
            sequence_check: SEQUENCE_CHECK,
            early_peers: EARLY_PEERS,
            first_peer: BACKGROUND_FIRST_PEER,
            once_listed: ONCE_LISTED,
            short_retry: SHORT_PUT_RETRY,
            short_retries: SHORT_PUT_RETRIES,
            providers_within: PROVIDERS_WITHIN,
            providers_within_max: PROVIDERS_WITHIN_MAX,
            providers_listed: PROVIDERS_LISTED,
            providers_listed_max: PROVIDERS_LISTED_MAX,
            provider_lookups: PROVIDER_LOOKUPS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetError {
    /// The node announces as many CIDs as it may.
    TooMany,
    /// The node was started without a DHT.
    NoDht,
    /// The node cannot do it now, with the reason.
    Unavailable(String),
}

/// What the routes need of the network. The node's swarm is one implementation; a test brings its
/// own.
#[async_trait]
pub trait PublishNet: Send + Sync {
    /// Starts announcing `root`, and the blocks listed under it, whenever the node can be reached.
    async fn provide(&self, root: Cid) -> Result<(), NetError>;
    async fn unprovide(&self, root: Cid);
    /// Stores a record under `key` on the peers closest to it; the count of peers that took it.
    async fn put_record(&self, key: Vec<u8>, value: Vec<u8>) -> Result<usize, NetError>;
    /// Starts storing a record and returns at once with what to watch: how many peers hold it so
    /// far, and `done` when the put is over. The put goes on whether or not anyone watches. A
    /// network that cannot report progress puts to the end first and reports one finished step.
    async fn start_put(&self, key: Vec<u8>, value: Vec<u8>) -> Result<PutWatch, NetError> {
        let peers = self.put_record(key, value).await?;
        let (_, watch) = tokio::sync::watch::channel(PutSnapshot { peers, done: true });
        Ok(watch)
    }
    /// Says that the network holds a record of `name` of this sequence: a put was accepted.
    fn note_sequence(&self, _name: &str, _sequence: u64) {}
    /// Says that this node holds `record` of `name`, so that a lookup is never answered with less:
    /// `kept` when the node keeps it and puts it again, otherwise it was only put or read.
    fn note_record(&self, _name: &str, _record: &IpnsRecord, _kept: bool) {}
    /// Says that the node no longer keeps the record of `name`.
    fn forget_kept(&self, _name: &str) {}
    async fn status(&self) -> Option<NodeStatus>;
    /// Who provides `cid`, as the DHT names them, asked for `within` in all and at most `max`
    /// of them.
    async fn providers(
        &self,
        cid: Cid,
        within: Duration,
        max: usize,
    ) -> Result<ProviderLookup, NetError>;
    /// The highest sequence of a record of `name` that verifies, on the routers and the DHT, or
    /// none when the network holds none. `Err` when it could not be read in `within`.
    async fn highest_sequence(&self, name: &str, within: Duration) -> Result<Option<u64>, NetError>;
}

/// Where the network the routes publish to gets its swarm.
pub enum NodeSource {
    /// A swarm made when the node started.
    Started(ServeNode),
    /// A swarm made when something first needs it: a node that only reads makes none, and a put
    /// or a publish makes it then.
    Deferred(Deferred),
}

/// A swarm made on first use, from `start`, and kept for the run. A start that fails is not kept:
/// the next use tries again.
pub struct Deferred {
    node: tokio::sync::OnceCell<ServeNode>,
    start: Box<dyn Fn() -> futures::future::BoxFuture<'static, Result<ServeNode, String>> + Send + Sync>,
}

impl Deferred {
    pub fn new<F, Fut>(start: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<ServeNode, String>> + Send + 'static,
    {
        Self {
            node: tokio::sync::OnceCell::new(),
            start: Box::new(move || Box::pin(start())),
        }
    }
}

impl NodeSource {
    /// The swarm, made now when it is deferred and was not made yet.
    async fn get(&self) -> Result<ServeNode, NetError> {
        match self {
            Self::Started(node) => Ok(node.clone()),
            Self::Deferred(deferred) => deferred
                .node
                .get_or_try_init(|| (deferred.start)())
                .await
                .cloned()
                .map_err(|reason| NetError::Unavailable(format!("the node's swarm did not start: {reason}"))),
        }
    }

    /// The swarm if it exists: asking what it holds never makes one.
    fn started(&self) -> Option<ServeNode> {
        match self {
            Self::Started(node) => Some(node.clone()),
            Self::Deferred(deferred) => deferred.node.get().cloned(),
        }
    }
}

/// The node's swarm as the network the routes publish to.
pub struct SwarmNet {
    pub node: NodeSource,
    pub kept: KeptBlocks,
    /// The light DHT a provider lookup asks. Each lookup makes a swarm of its own from it.
    pub dht: LightDhtClient,
    /// What reads the records of a name, so that a put is checked against what the network holds.
    pub names: Arc<dyn IpnsResolver>,
    /// What `names` read lately, so that a put does not read the same name again a moment after
    /// the page that asks for it did. None: every check reads the network.
    pub seen: Option<Arc<Seen>>,
}

#[async_trait]
impl PublishNet for SwarmNet {
    async fn provide(&self, root: Cid) -> Result<(), NetError> {
        let (set, _) = announce_set(&self.kept, &root, ANNOUNCED_WITH_ROOT);
        let members = set.into_iter().skip(1).collect();
        self.node
            .get()
            .await?
            .provide_tree(root, members)
            .await
            .map(|_| ())
            .map_err(net_error)
    }

    async fn unprovide(&self, root: Cid) {
        if let Some(node) = self.node.started() {
            let _ = node.unprovide(root).await;
        }
    }

    async fn put_record(&self, key: Vec<u8>, value: Vec<u8>) -> Result<usize, NetError> {
        self.node.get().await?.put_record(key, value).await.map_err(net_error)
    }

    async fn start_put(&self, key: Vec<u8>, value: Vec<u8>) -> Result<PutWatch, NetError> {
        self.node.get().await?.start_put(key, value).await.map_err(net_error)
    }

    fn note_sequence(&self, name: &str, sequence: u64) {
        if let Some(seen) = &self.seen {
            seen.note(name, Some(sequence));
        }
    }

    fn note_record(&self, name: &str, record: &IpnsRecord, kept: bool) {
        if let Some(seen) = &self.seen {
            if kept {
                seen.keep(name, record);
            } else {
                seen.note_record(name, record);
            }
        }
    }

    fn forget_kept(&self, name: &str) {
        if let Some(seen) = &self.seen {
            seen.unkeep(name);
        }
    }

    async fn status(&self) -> Option<NodeStatus> {
        self.node.started()?.status().await.ok()
    }

    async fn providers(
        &self,
        cid: Cid,
        within: Duration,
        max: usize,
    ) -> Result<ProviderLookup, NetError> {
        let dht = self.dht.clone().with_query_timeout(within).with_max_providers(max);
        // The walk keeps to its own time. The limit here is for what has none: making the swarm.
        match tokio::time::timeout(within + PROVIDERS_SETUP, dht.lookup(&cid)).await {
            Ok(found) => found.map_err(|err| NetError::Unavailable(err.to_string())),
            Err(_) => Err(NetError::Unavailable("the DHT did not answer in time".into())),
        }
    }

    async fn highest_sequence(&self, name: &str, within: Duration) -> Result<Option<u64>, NetError> {
        // A read of this name that finished a moment ago stands for the check: it is the network's
        // answer, from the same lookup the page asked for.
        if let Some(sequence) = self.seen.as_ref().and_then(|seen| seen.fresh(name)) {
            tracing::info!(phase = "ipns_sequence_seen", name, "the sequence check used a read of the name from a moment ago");
            return Ok(sequence);
        }
        match tokio::time::timeout(within, self.names.resolve_ipns(name)).await {
            Ok(read) => sequence_read(read),
            Err(_) => Err(NetError::Unavailable("the name was not read in time".into())),
        }
    }
}

/// What a read of a name's record says of the network: its sequence, none when a lookup finished
/// and found no record, and `Err` when the lookup did not finish, which says nothing of a record.
fn sequence_read(read: orivon_ipfs_namesys::Result<IpnsRecord>) -> Result<Option<u64>, NetError> {
    match read {
        Ok(record) => Ok(Some(record.sequence)),
        Err(NamesysError::NotFound(_)) => Ok(None),
        Err(err) => Err(NetError::Unavailable(err.to_string())),
    }
}

fn net_error(err: ProvideError) -> NetError {
    match err {
        ProvideError::TooMany => NetError::TooMany,
        ProvideError::NoDht | ProvideError::NotEnabled => NetError::NoDht,
        other => NetError::Unavailable(other.to_string()),
    }
}

/// When a record was last taken by a peer, and by how many.
#[derive(Debug, Clone, Copy)]
struct Sent {
    at_ms: u64,
    peers: usize,
    /// The put is still collecting answers: `peers` is how many hold the record so far.
    putting: bool,
    /// The sequence of the record this is about: a put that ends after a newer record was sent
    /// says nothing of it.
    sequence: u64,
}

/// What the node's own republish passes came to since it started.
#[derive(Debug, Clone, Copy, Default)]
struct Republishes {
    /// A peer took the record.
    ok: u64,
    /// No peer did.
    no_peer: u64,
    /// The record could not be made or the key could not be opened.
    failed: u64,
    /// The root was no longer pinned, so nothing was made. Counted once for each time a key is
    /// left, not at every pass.
    skipped: u64,
}

/// A record a caller signed and had the node put, kept to be put again while the node runs. The
/// bytes are the caller's, exactly as given: the node never makes or changes one.
struct Kept {
    bytes: Vec<u8>,
    /// What the record says: `/ipfs/<cid>`.
    value: String,
    sequence: u64,
    /// When the record ends, in Unix seconds. Every DHT server refuses it after.
    valid_until: u64,
    every: Duration,
    /// The last put, whether a peer took it or not; none before the first. While a put is under
    /// way, how many peers hold the record so far.
    last: Option<Sent>,
    /// A put of this record is under way.
    putting: bool,
    /// Put on request once and not kept: it is never put again, and is listed only until
    /// `Limits::once_listed` after its put ended.
    once: bool,
    /// When the put of a record put once ended.
    ended_ms: Option<u64>,
    /// Puts in a row, the first included, that ended with some peers but fewer than the aim
    /// (`Limits::early_peers`): the puts again that follow are at most `Limits::short_retries`.
    short: u32,
}

struct Inner {
    store: SqliteBlockStore,
    net: Arc<dyn PublishNet>,
    limits: Limits,
    /// Records put on request, by name in its canonical form.
    kept: Mutex<HashMap<String, Kept>>,
    /// Names whose record is being put now, so that a put on request and the timer's never send
    /// one name twice at once.
    putting: Mutex<HashSet<String>>,
    /// Provider lookups under way: each makes a swarm.
    lookups: Semaphore,
    /// Records sent since the node started, by (scope, label). A key with no entry is due.
    sent: Mutex<HashMap<(String, String), Sent>>,
    /// Keys whose next record is being made or sent now, by (scope, label): a second record
    /// made meanwhile would take the same sequence number, or send the key twice.
    sending: Mutex<HashSet<(String, String)>>,
    /// Keys left unsent because their root is not pinned, by (scope, label): due again at every
    /// pass until the root is pinned and the record is sent.
    waiting: Mutex<HashSet<(String, String)>>,
    republishes: Mutex<Republishes>,
}

/// Holds a key as being sent until dropped.
struct Sending<'a> {
    set: &'a Mutex<HashSet<(String, String)>>,
    slot: (String, String),
}

impl Drop for Sending<'_> {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.slot);
    }
}

/// Holds a name as being put until dropped.
struct Putting<'a> {
    set: &'a Mutex<HashSet<String>>,
    name: String,
}

impl Drop for Putting<'_> {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.name);
    }
}

/// The state of the publishing routes, and the work the node does by itself while it runs.
#[derive(Clone)]
pub struct Publisher {
    inner: Arc<Inner>,
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_secs())
        .unwrap_or(0)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_millis() as u64)
        .unwrap_or(0)
}

fn partition_handle(store: &SqliteBlockStore, partition: &str) -> SqliteBlockStore {
    store.scoped(BlockPartition::keyed(partition).unwrap_or(BlockPartition::Shared))
}

impl Publisher {
    /// `store` is the node's own, shared handle; each request scopes it to its partition.
    pub fn new(store: SqliteBlockStore, net: Arc<dyn PublishNet>, limits: Limits) -> Self {
        Self {
            inner: Arc::new(Inner {
                store,
                net,
                limits,
                kept: Mutex::new(HashMap::new()),
                putting: Mutex::new(HashSet::new()),
                lookups: Semaphore::new(limits.provider_lookups),
                sent: Mutex::new(HashMap::new()),
                sending: Mutex::new(HashSet::new()),
                waiting: Mutex::new(HashSet::new()),
                republishes: Mutex::new(Republishes::default()),
            }),
        }
    }

    /// Announces again every root that is still provided and pinned, and forgets one whose pin is
    /// gone. Run once when the node starts.
    pub async fn resume(&self) {
        self.sweep().await;
        let provided = self.inner.store.provided_everywhere().unwrap_or_default();
        for (_, root) in provided {
            let _ = self.inner.net.provide(root).await;
        }
    }

    /// Drops the provided roots whose pin is gone, and stops announcing those no other partition
    /// still provides.
    async fn sweep(&self) {
        let Ok(gone) = self.inner.store.drop_unpinned_provides() else {
            return;
        };
        for (_, root) in gone {
            self.stop_if_unneeded(&root).await;
        }
    }

    async fn stop_if_unneeded(&self, root: &Cid) {
        let still = self
            .inner
            .store
            .provided_everywhere()
            .unwrap_or_default()
            .iter()
            .any(|(_, other)| other.hash() == root.hash());
        if !still {
            self.inner.net.unprovide(*root).await;
        }
    }

    /// The work of a running node: make and send again the records that are due, and let go of
    /// roots whose pin is gone. Never returns.
    pub async fn run(self) {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            self.sweep().await;
            self.republish_due().await;
            self.republish_kept_due().await;
        }
    }

    /// The work of a node started without `--publish`: only the records a caller asked it to keep
    /// are put again. It makes no record of its own and announces nothing, so a start that does
    /// not publish never does by itself what it was not asked. Never returns.
    pub async fn run_kept(self) {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            self.republish_kept_due().await;
        }
    }

    /// Makes a new record of every key that is due and sends it. A key is due when this run of the
    /// node has not sent it, or when its last send is older than the republish period. A key whose
    /// root no partition pins any more is kept and left unsent, and is due again at every pass
    /// until the root is pinned.
    pub async fn republish_due(&self) {
        let records = self
            .inner
            .store
            .keys()
            .ipns_records_everywhere()
            .unwrap_or_default();
        for (scope, label, record) in records {
            let slot = (scope.clone(), label.clone());
            if self.inner.sending.lock().unwrap_or_else(|e| e.into_inner()).contains(&slot) {
                continue;
            }
            let waiting = self
                .inner
                .waiting
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&slot);
            let due = waiting || {
                let sent = self.inner.sent.lock().unwrap_or_else(|e| e.into_inner());
                match sent.get(&slot) {
                    None => true,
                    // A put that goes on after its caller was answered is not doubled.
                    Some(last) if last.putting => false,
                    Some(last) => {
                        now_ms().saturating_sub(last.at_ms)
                            >= self.inner.limits.republish_every.as_millis() as u64
                            || last.peers == 0
                    }
                }
            };
            if !due {
                continue;
            }
            let Ok(root) = record
                .value
                .strip_prefix("/ipfs/")
                .map(parse_cid)
                .unwrap_or_else(|| Err(orivon_ipfs_core::CoreError::InvalidCid(record.value.clone())))
            else {
                self.count(|counts| counts.failed += 1);
                continue;
            };
            if !self.inner.store.is_root_pinned_anywhere(&root).unwrap_or(false) {
                let first = self
                    .inner
                    .waiting
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(slot);
                if first {
                    self.count(|counts| counts.skipped += 1);
                }
                continue;
            }
            // The record is made again as long as it was asked to last.
            let lifetime = Duration::from_secs(record.valid_until.saturating_sub(record.made_at))
                .clamp(RECORD_LIFETIME_MIN, RECORD_LIFETIME_MAX);
            match self.make_and_send(&scope, &label, root, lifetime, false, false).await {
                Ok(made) if made.peers > 0 => self.count(|counts| counts.ok += 1),
                Ok(_) => self.count(|counts| counts.no_peer += 1),
                Err(_) => self.count(|counts| counts.failed += 1),
            }
        }
    }

    fn count(&self, change: impl FnOnce(&mut Republishes)) {
        change(&mut self.inner.republishes.lock().unwrap_or_else(|e| e.into_inner()));
    }

    /// Takes the key for one send. `wait` waits up to the deadline for a send already under way to
    /// end; without it a key that is being sent is left to that send.
    async fn begin_sending(
        &self,
        scope: &str,
        label: &str,
        wait: bool,
    ) -> Result<Sending<'_>, GatewayError> {
        let slot = (scope.to_string(), label.to_string());
        let started = tokio::time::Instant::now();
        loop {
            let taken = self
                .inner
                .sending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(slot.clone());
            if taken {
                return Ok(Sending {
                    set: &self.inner.sending,
                    slot,
                });
            }
            if !wait || started.elapsed() >= self.inner.limits.deadline {
                return Err(GatewayError::Unavailable(
                    "a record for this key is being sent".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Makes the next record of the key `label` of `scope` for `root`, valid for `lifetime`, keeps
    /// it, and sends it as a put on request is sent: it answers when `early_peers` peers hold the
    /// record or the put is over, or with `background` once the record is kept and a first peer has
    /// had `first_peer` to take it, and the put goes on collecting answers after that. `wait` makes
    /// the send try for the deadline (not in the background, where the node tries again by itself);
    /// a send that is not waited for tries once.
    async fn make_and_send(
        &self,
        scope: &str,
        label: &str,
        root: Cid,
        lifetime: Duration,
        wait: bool,
        background: bool,
    ) -> Result<Made, GatewayError> {
        let _sending = self.begin_sending(scope, label, wait).await?;
        self.inner
            .waiting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(scope.to_string(), label.to_string()));
        let keys = self.inner.store.keys();
        let row = keys.ipns_key(scope, label).map_err(store_error)?.ok_or_else(|| {
            GatewayError::NotFound(format!("this scope holds no key named {label:?}"))
        })?;
        let row = &row;
        let keypair = Keypair::from_protobuf_encoding(&row.keypair)
            .map_err(|err| GatewayError::Internal(format!("a kept key does not decode: {err}")))?;
        let name = ipns_name_of(&keypair.public());
        let sequence = row.record.as_ref().map_or(0, |record| record.sequence + 1);
        let valid_until =
            OffsetDateTime::now_utc() + time::Duration::seconds(lifetime.as_secs() as i64);
        let value = format!("/ipfs/{root}");
        let bytes = create_ipns_record(
            &keypair,
            &NewIpnsRecord {
                value: value.clone(),
                sequence,
                valid_until,
                ttl: self.inner.limits.ttl,
            },
        )
        .map_err(|err| GatewayError::Internal(format!("could not make the record: {err}")))?;
        let made_at = now_secs();
        let stored = StoredIpnsRecord {
            value,
            sequence,
            valid_until: valid_until.unix_timestamp().max(0) as u64,
            made_at,
            bytes: bytes.clone(),
        };
        keys.ipns_record_put(scope, label, &stored).map_err(store_error)?;
        if let Ok(record) = verify_ipns_record(&name, &bytes) {
            self.inner.net.note_record(&name, &record, true);
        }
        let key = ipns_dht_record_key(&name)
            .map_err(|err| GatewayError::Internal(format!("no record key: {err}")))?;
        let slot = (scope.to_string(), label.to_string());
        let track = Track::Key {
            scope: slot.0.clone(),
            label: slot.1.clone(),
            sequence,
        };
        let before = self.inner.sent.lock().unwrap_or_else(|e| e.into_inner()).insert(
            slot.clone(),
            Sent {
                at_ms: now_ms(),
                peers: 0,
                putting: true,
                sequence,
            },
        );
        let goal = self.answer_goal(background);
        let stood = match self.put_started(&track, &key, &bytes, wait && !background, goal).await {
            Ok(stood) => stood,
            Err(err) => {
                // The node cannot put at all: the key's last send stands as it was.
                let mut sent = self.inner.sent.lock().unwrap_or_else(|e| e.into_inner());
                match before {
                    Some(previous) => sent.insert(slot, previous),
                    None => sent.remove(&slot),
                };
                return Err(err);
            }
        };
        if !stood.putting {
            // A put that is over says how it ended; one that goes on is followed until it does.
            self.note_progress(&track, &bytes, PutSnapshot { peers: stood.peers, done: true });
        }
        Ok(Made {
            name,
            value: stored.value,
            sequence,
            valid_until: stored.valid_until,
            peers: stood.peers,
            putting: stood.putting,
        })
    }
}

impl Publisher {
    /// What a put waits for before it answers its caller: `early_peers` peers, or with `background`
    /// a first peer for at most `first_peer`. The one rule of a put on request and of a publish.
    fn answer_goal(&self, background: bool) -> Goal {
        if background {
            Goal::First(self.inner.limits.first_peer)
        } else {
            Goal::Peers(self.inner.limits.early_peers)
        }
    }

    /// Takes the name for one put. `wait` waits up to the deadline for a put already under way to
    /// end; without it a name that is being put is left to that put.
    async fn begin_putting(&self, name: &str, wait: bool) -> Result<Putting<'_>, GatewayError> {
        let started = tokio::time::Instant::now();
        loop {
            let taken = self
                .inner
                .putting
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(name.to_string());
            if taken {
                return Ok(Putting {
                    set: &self.inner.putting,
                    name: name.to_string(),
                });
            }
            if !wait || started.elapsed() >= self.inner.limits.deadline {
                return Err(GatewayError::Unavailable(
                    "a record of this name is being put".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Puts again every kept record that is due, and lets go of those that have ended. A record is
    /// due when this run has not put it, when its last put is older than its period, when no peer
    /// took its last put, or when its last put reached some peers but fewer than the aim
    /// (`Limits::early_peers`) and `Limits::short_retry` has passed, up to `Limits::short_retries`
    /// times in a row.
    pub async fn republish_kept_due(&self) {
        let now = now_secs();
        let putting = self
            .inner
            .putting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let due: Vec<String> = {
            let mut kept = self.inner.kept.lock().unwrap_or_else(|e| e.into_inner());
            // Every DHT server refuses a record that has ended, so putting it would be noise.
            kept.retain(|_, record| {
                record.valid_until > now
                    && record.ended_ms.is_none_or(|ended| {
                        now_ms().saturating_sub(ended) < self.inner.limits.once_listed.as_millis() as u64
                    })
            });
            kept.iter()
                .filter(|(name, record)| {
                    !putting.contains(*name)
                        && !record.putting
                        && !record.once
                        && match &record.last {
                            None => true,
                            Some(last) => {
                                let since = now_ms().saturating_sub(last.at_ms);
                                since >= record.every.as_millis() as u64
                                    || last.peers == 0
                                    || (last.peers < self.inner.limits.early_peers
                                        && record.short <= self.inner.limits.short_retries
                                        && since >= self.inner.limits.short_retry.as_millis() as u64)
                            }
                        }
                })
                .map(|(name, _)| name.clone())
                .collect()
        };
        for name in due {
            let Ok(_putting) = self.begin_putting(&name, false).await else {
                continue;
            };
            let Some(bytes) = self
                .inner
                .kept
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&name)
                .map(|record| record.bytes.clone())
            else {
                continue;
            };
            let Ok(key) = ipns_dht_record_key(&name) else {
                self.count(|counts| counts.failed += 1);
                continue;
            };
            let early = Goal::Peers(self.inner.limits.early_peers);
            match self.put_started(&Track::Kept(name.clone()), &key, &bytes, false, early).await {
                Ok(Stood { peers, .. }) => {
                    if peers > 0 {
                        self.count(|counts| counts.ok += 1);
                    } else {
                        self.count(|counts| counts.no_peer += 1);
                    }
                }
                Err(_) => self.count(|counts| counts.failed += 1),
            }
        }
    }

    /// Notes how the put of `track` stands, if it is still the record that is being put: a record
    /// taken off the list meanwhile stays off, and a newer record that replaced it is not touched by
    /// the end of an older put.
    fn note_progress(&self, track: &Track, bytes: &[u8], now: PutSnapshot) {
        let name = match track {
            Track::Kept(name) => name,
            Track::Key { scope, label, sequence } => {
                let mut sent = self.inner.sent.lock().unwrap_or_else(|e| e.into_inner());
                let slot = (scope.clone(), label.clone());
                if let Some(last) = sent.get_mut(&slot).filter(|last| last.sequence == *sequence) {
                    *last = Sent {
                        at_ms: now_ms(),
                        peers: now.peers,
                        putting: !now.done,
                        sequence: *sequence,
                    };
                }
                return;
            }
        };
        let mut kept = self.inner.kept.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(record) = kept.get_mut(name).filter(|record| record.bytes == bytes) {
            // A put ends once: the step that ends it counts it, as short or as enough.
            if record.putting && now.done && now.peers > 0 {
                record.short = if now.peers < self.inner.limits.early_peers {
                    record.short + 1
                } else {
                    0
                };
            }
            record.putting = !now.done;
            record.last = Some(Sent {
                at_ms: now_ms(),
                peers: now.peers,
                putting: !now.done,
                sequence: record.sequence,
            });
            if now.done && record.once {
                record.ended_ms = Some(now_ms());
            }
        }
    }

    /// Follows a put that goes on after its caller was answered, and notes how it ends.
    fn follow(&self, track: &Track, bytes: &[u8], mut watch: PutWatch) {
        let publisher = self.clone();
        let (track, bytes) = (track.clone(), bytes.to_vec());
        tokio::spawn(async move {
            loop {
                let now = *watch.borrow_and_update();
                publisher.note_progress(&track, &bytes, now);
                if now.done {
                    break;
                }
                if watch.changed().await.is_err() {
                    let last = *watch.borrow();
                    publisher.note_progress(&track, &bytes, PutSnapshot { done: true, ..last });
                    break;
                }
            }
        });
    }

    /// Waits until `peers` peers hold the record or the put is over, noting how it stands each time
    /// it changes, so that the list of kept records shows the put as it goes.
    async fn wait_noting(&self, track: &Track, bytes: &[u8], watch: &mut PutWatch, peers: usize) -> PutSnapshot {
        loop {
            let now = *watch.borrow_and_update();
            self.note_progress(track, bytes, now);
            if now.done || now.peers >= peers {
                return now;
            }
            if watch.changed().await.is_err() {
                let last = *watch.borrow();
                return PutSnapshot { done: true, ..last };
            }
        }
    }

    /// Puts the record of `track` and answers once `goal` is met, while the put goes on to the rest
    /// of the peers. `retry` puts again, up to the deadline, while a put ends with no peer.
    async fn put_started(
        &self,
        track: &Track,
        key: &[u8],
        bytes: &[u8],
        retry: bool,
        goal: Goal,
    ) -> Result<Stood, GatewayError> {
        let started = tokio::time::Instant::now();
        loop {
            let watch = match self.inner.net.start_put(key.to_vec(), bytes.to_vec()).await {
                Ok(watch) => Some(watch),
                Err(NetError::NoDht) => {
                    return Err(GatewayError::Unavailable(
                        "this node has no DHT to publish on".into(),
                    ))
                }
                Err(_) => None,
            };
            let Some(mut watch) = watch else {
                if retry && started.elapsed() < self.inner.limits.deadline {
                    tokio::time::sleep(self.inner.limits.retry).await;
                    continue;
                }
                return Ok(Stood { peers: 0, putting: false });
            };
            self.note_progress(track, bytes, PutSnapshot::default());
            let now = match goal {
                Goal::Peers(peers) => self.wait_noting(track, bytes, &mut watch, peers).await,
                Goal::First(within) => {
                    match tokio::time::timeout(within, self.wait_noting(track, bytes, &mut watch, 1)).await {
                        Ok(now) => now,
                        Err(_) => *watch.borrow(),
                    }
                }
            };
            self.note_progress(track, bytes, now);
            if retry
                && now.done
                && now.peers == 0
                && started.elapsed() < self.inner.limits.deadline
            {
                tokio::time::sleep(self.inner.limits.retry).await;
                continue;
            }
            if !now.done {
                self.follow(track, bytes, watch);
            }
            return Ok(Stood {
                peers: now.peers,
                putting: !now.done,
            });
        }
    }
}

/// Whose put it is, so that its progress is noted where it is listed.
#[derive(Debug, Clone)]
enum Track {
    /// A record a caller signed and the node keeps, by name: `GET /orivon/ipns/kept` lists it.
    Kept(String),
    /// A record the node signed with one of its keys, by scope, label and sequence: `GET
    /// /orivon/ipns/keys` lists it.
    Key {
        scope: String,
        label: String,
        sequence: u64,
    },
}

/// What a put on request waits for before it answers.
#[derive(Debug, Clone, Copy)]
enum Goal {
    /// This many peers hold the record, or the put is over.
    Peers(usize),
    /// A first peer holds it, or the put is over, or this long has passed.
    First(Duration),
}

/// How a put stood when its caller was answered.
#[derive(Debug, Clone, Copy)]
struct Stood {
    peers: usize,
    /// The put goes on to the rest of the peers.
    putting: bool,
}

struct Made {
    name: String,
    value: String,
    sequence: u64,
    valid_until: u64,
    /// How many peers held the record when the answer was made.
    peers: usize,
    /// The put goes on to the rest of the peers.
    putting: bool,
}

/// The routes of a node that publishes. They need no key: like the add and pin routes they answer
/// on the loopback API port the host guards.
pub fn routes(publisher: Publisher) -> Router {
    announce_routes()
        .merge(key_routes())
        .merge(record_routes())
        .with_state(publisher)
}

/// The routes of a node started without `--publish`: they only dial out, so none needs a listener
/// or a way to be reached. The routes about records (a put, the kept list, the providers of a
/// CID) are always there; the key routes are there when `keys` says the node has a vault, which
/// is when it was given `--key-secret` or `--keys-in-memory`. Nothing is announced by these
/// routes.
pub fn requested_routes(publisher: Publisher, keys: bool) -> Router {
    let routes = if keys {
        record_routes().merge(key_routes())
    } else {
        record_routes()
    };
    routes.with_state(publisher)
}

/// What a node announces to be found: the roots it provides and where it can be dialled.
fn announce_routes() -> Router<Publisher> {
    Router::new()
        .route("/orivon/provide/{cid}", post(provide).delete(unprovide))
        .route("/orivon/provided", get(provided))
        .route("/orivon/addresses", get(addresses))
}

/// The node's own keys: made, listed, deleted, and published with, and what `GET
/// /orivon/publishing` says of them.
fn key_routes() -> Router<Publisher> {
    Router::new()
        .route("/orivon/publishing", get(publishing))
        .route(
            "/orivon/ipns/keys",
            post(key_create)
                .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
                .get(keys),
        )
        .route("/orivon/ipns/keys/{label}", delete(key_delete))
        .route(
            "/orivon/ipns/publish",
            post(publish).layer(DefaultBodyLimit::max(MAX_BODY_BYTES)),
        )
}

/// Records a caller signed and the providers of a CID: no key, no header, no listener.
fn record_routes() -> Router<Publisher> {
    Router::new()
        .route("/orivon/providers/{cid}", get(providers))
        .route(
            "/orivon/ipns/put",
            post(put).layer(DefaultBodyLimit::max(MAX_PUT_BODY_BYTES)),
        )
        .route("/orivon/ipns/kept", get(kept_list))
        .route("/orivon/ipns/kept/{name}", delete(kept_delete))
}

/// What `/health` adds to the features a node names when it publishes. `providers` is the lookup
/// of who provides a CID, `ipns-put` the put of a record the caller signed, `addresses` the
/// route that says where the node can be dialled, and `ipns-not-found-checked` that a 404 from
/// `GET /ipns/<key>?format=ipns-record` means a lookup finished against peers and found no record
/// (one that timed out, reached nobody or had none to ask answers 504). `ipns-put-once` is
/// `republishSeconds: 0` on a put and `ipns-put-background` its `background: true`, with the
/// `put` and `putting` answers and the `putting` of the kept list: the two ship together.
/// `ipns-publish-background` is the same on `POST /orivon/ipns/publish`, with the `peers` and
/// `putting` of `GET /orivon/ipns/keys`: it is on every start that answers the key routes.
pub const FEATURES: &str =
    "provide,ipns,sealed-keys,providers,ipns-put,addresses,ipns-not-found-checked,ipns-put-once,ipns-put-background,ipns-lifetime,ipns-publish-background";

/// What `/health` adds on a node started without `--publish` that is online with a routing mode
/// that includes the DHT: the routes that only dial out. With the key routes (`--key-secret` or
/// `--keys-in-memory`) it adds `ipns`, `sealed-keys` and `ipns-lifetime` as well. `provide` and
/// `addresses` are only on a node that publishes, which holds a root and can be dialled.
pub const REQUESTED_FEATURES: &str =
    "providers,ipns-put,ipns-not-found-checked,ipns-put-once,ipns-put-background";
pub const REQUESTED_KEY_FEATURES: &str =
    "ipns,sealed-keys,providers,ipns-put,ipns-not-found-checked,ipns-put-once,ipns-put-background,ipns-lifetime,ipns-publish-background";
/// What `/health` adds on an online node that has no DHT to put on: its lookups still finish
/// against the routers it asks, so a 404 of the record route still means they found none.
pub const CHECKED_FEATURE: &str = "ipns-not-found-checked";

/// What `/health` adds after those when the node was started with `--punch-port`.
pub const PUNCH_FEATURE: &str = "punch";

/// The blocks a peer's Bitswap want may be answered from: those of a pinned DAG whose root some
/// partition provides, and no others.
pub fn lender(store: SqliteBlockStore) -> orivon_ipfs_serve::Lender {
    Arc::new(move |cid| store.provided_block(cid).ok().flatten().map(Bytes::from))
}

/// `router` with the `FEATURES` added to the features `/health` names.
pub fn with_features(router: Router) -> Router {
    crate::serve_api::with_features_header(router, FEATURES)
}

/// `router` with the words of a node started without `--publish` added to the features `/health`
/// names: `keys` says whether it has a vault, and so the key routes.
pub fn with_requested_features(router: Router, keys: bool) -> Router {
    let words = if keys { REQUESTED_KEY_FEATURES } else { REQUESTED_FEATURES };
    crate::serve_api::with_features_header(router, words)
}

/// `router` with `ipns-not-found-checked` added, for an online node whose routing has no DHT.
pub fn with_checked_feature(router: Router) -> Router {
    crate::serve_api::with_features_header(router, CHECKED_FEATURE)
}

/// `router` with `punch` added after the features `/health` names, for a node started with
/// `--punch-port`.
pub fn with_punch_feature(router: Router) -> Router {
    crate::serve_api::with_features_header(router, PUNCH_FEATURE)
}

fn required_partition(headers: &HeaderMap) -> Result<String, GatewayError> {
    if !headers.contains_key(X_ORIVON_PARTITION) {
        return Err(GatewayError::BadRequest(
            "x-orivon-partition is required".into(),
        ));
    }
    match partition_from_headers(headers)? {
        BlockPartition::Keyed(key) => Ok(key.to_string()),
        _ => Err(GatewayError::BadRequest(
            "x-orivon-partition is required".into(),
        )),
    }
}

/// The key scope a request names. It has the format of a partition key, which is the check made.
fn required_scope(headers: &HeaderMap) -> Result<String, GatewayError> {
    let mut values = headers.get_all(X_ORIVON_KEYS).iter();
    let Some(value) = values.next() else {
        return Err(GatewayError::BadRequest("x-orivon-keys is required".into()));
    };
    if values.next().is_some() {
        return Err(GatewayError::BadRequest("x-orivon-keys may appear once".into()));
    }
    match value.to_str().ok().and_then(BlockPartition::keyed) {
        Some(BlockPartition::Keyed(scope)) => Ok(scope.to_string()),
        _ => Err(GatewayError::BadRequest(
            "x-orivon-keys must be 1 to 128 characters of A-Z a-z 0-9 _ -".into(),
        )),
    }
}

/// What every key route answers while the keys are sealed by another secret.
fn keys_locked() -> Response {
    json(
        StatusCode::SERVICE_UNAVAILABLE,
        serde_json::json!({ "error": "keys-locked" }),
    )
}

fn store_error(err: StoreError) -> GatewayError {
    match err {
        StoreError::NotPinned(cid) => {
            GatewayError::NotFound(format!("{cid} is not pinned in this partition"))
        }
        StoreError::PublishCap { what, max } => {
            GatewayError::InsufficientStorage(format!("a partition may hold {max} {what} at most"))
        }
        StoreError::KeyCap { max } => GatewayError::InsufficientStorage(format!(
            "a key scope may hold {max} IPNS keys at most"
        )),
        StoreError::NoSuchKey(label) => {
            GatewayError::NotFound(format!("this scope holds no key named {label:?}"))
        }
        StoreError::KeysLocked => GatewayError::Unavailable("keys-locked".into()),
        other => GatewayError::Internal(other.to_string()),
    }
}

fn json(status: StatusCode, value: serde_json::Value) -> Response {
    let body = value.to_string();
    let mut response = Response::new(axum::body::Body::from(body.clone()));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(CONTENT_LENGTH, HeaderValue::from(body.len()));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    response
}

fn parse_root(text: &str) -> Result<Cid, GatewayError> {
    parse_cid(text).map_err(|err| GatewayError::BadRequest(err.to_string()))
}

fn label_of(value: &serde_json::Value) -> Result<String, GatewayError> {
    let label = value.get("label").and_then(|label| label.as_str()).ok_or_else(|| {
        GatewayError::BadRequest("body must carry a string \"label\"".into())
    })?;
    let valid = !label.is_empty()
        && label.len() <= MAX_LABEL_LEN
        && label
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'));
    if !valid {
        return Err(GatewayError::BadRequest(format!(
            "a label is 1 to {MAX_LABEL_LEN} characters of A-Z, a-z, 0-9, '_', '-' and '.'"
        )));
    }
    Ok(label.to_string())
}

fn body_json(body: &Bytes) -> Result<serde_json::Value, GatewayError> {
    serde_json::from_slice(body)
        .map_err(|_| GatewayError::BadRequest("body must be a JSON object".into()))
}

/// `POST /orivon/provide/<cid>`: provides a root this partition pinned. Answers 202
/// `{"cid","blocks","bytes"}`: the node announces it as soon as it can be reached, and
/// `GET /orivon/provided` says when it did. 404 when the CID is not the root of one of the caller's
/// pins, 507 past the caller's cap or the node's.
async fn provide(
    State(publisher): State<Publisher>,
    Path(cid): Path<String>,
    headers: HeaderMap,
) -> Response {
    provide_inner(publisher, cid, headers)
        .await
        .unwrap_or_else(gateway_error)
}

async fn provide_inner(
    publisher: Publisher,
    cid: String,
    headers: HeaderMap,
) -> Result<Response, GatewayError> {
    let partition = required_partition(&headers)?;
    let root = parse_root(&cid)?;
    let store = partition_handle(&publisher.inner.store, &partition);
    let added = store
        .provide(&root, publisher.inner.limits.provided_per_partition)
        .map_err(store_error)?;
    if let Err(err) = publisher.inner.net.provide(root).await {
        if added {
            let _ = store.unprovide(&root);
        }
        return Err(match err {
            NetError::TooMany => GatewayError::InsufficientStorage(
                "this node already announces as many CIDs as it may".into(),
            ),
            NetError::NoDht => {
                GatewayError::Unavailable("this node has no DHT to announce on".into())
            }
            NetError::Unavailable(reason) => GatewayError::Unavailable(reason),
        });
    }
    let summary = store
        .pins()
        .map_err(store_error)?
        .into_iter()
        .find(|pin| pin.root.hash() == root.hash());
    Ok(json(
        StatusCode::ACCEPTED,
        serde_json::json!({
            "cid": root.to_string(),
            "blocks": summary.as_ref().map_or(0, |pin| pin.blocks),
            "bytes": summary.as_ref().map_or(0, |pin| pin.bytes),
        }),
    ))
}

/// `DELETE /orivon/provide/<cid>`: stops providing it. The blocks stay pinned. 404 when this
/// partition was not providing it. Another partition that provides the same root keeps it
/// announced.
async fn unprovide(
    State(publisher): State<Publisher>,
    Path(cid): Path<String>,
    headers: HeaderMap,
) -> Response {
    unprovide_inner(publisher, cid, headers)
        .await
        .unwrap_or_else(gateway_error)
}

async fn unprovide_inner(
    publisher: Publisher,
    cid: String,
    headers: HeaderMap,
) -> Result<Response, GatewayError> {
    let partition = required_partition(&headers)?;
    let root = parse_root(&cid)?;
    let store = partition_handle(&publisher.inner.store, &partition);
    if !store.unprovide(&root).map_err(store_error)? {
        return Err(GatewayError::NotFound(format!("{root} is not provided")));
    }
    publisher.stop_if_unneeded(&root).await;
    Ok(json(
        StatusCode::OK,
        serde_json::json!({ "cid": root.to_string(), "provided": false }),
    ))
}

/// `GET /orivon/provided`: what this partition provides, with the time each root was last
/// announced to a peer (`null` before the first), and whether the node can be reached now, which
/// is when it announces.
async fn provided(State(publisher): State<Publisher>, headers: HeaderMap) -> Response {
    provided_inner(publisher, headers)
        .await
        .unwrap_or_else(gateway_error)
}

async fn provided_inner(publisher: Publisher, headers: HeaderMap) -> Result<Response, GatewayError> {
    let partition = required_partition(&headers)?;
    publisher.sweep().await;
    let store = partition_handle(&publisher.inner.store, &partition);
    let roots = store.provided().map_err(store_error)?;
    let status = publisher.inner.net.status().await;
    let mut items = Vec::new();
    for entry in roots {
        let announced = status.as_ref().and_then(|status| {
            status
                .providing
                .iter()
                .find(|item| {
                    parse_cid(&item.cid)
                        .map(|cid| cid.hash() == entry.root.hash())
                        .unwrap_or(false)
                })
                .and_then(|item| item.announced)
        });
        items.push(serde_json::json!({
            "cid": entry.root.to_string(),
            "announced": announced,
        }));
    }
    let reachable = status.as_ref().is_some_and(|status| {
        !status.relays.is_empty() || status.reachability == orivon_ipfs_serve::Reachability::Public
    });
    let punch = status
        .as_ref()
        .and_then(|status| status.punch.as_ref())
        .map_or(PunchState::Off, |punch| punch.state);
    Ok(json(
        StatusCode::OK,
        serde_json::json!({
            "provided": items,
            "reachable": reachable,
            "punch": punch.as_str(),
            "capRoots": publisher.inner.limits.provided_per_partition,
        }),
    ))
}

/// Most addresses `GET /orivon/addresses` lists.
pub const MAX_ADDRESSES: usize = 64;

/// `GET /orivon/addresses`: where a peer can dial this node, as
/// `{"peer":"<peer id>","addresses":["<multiaddr>/p2p/<peer id>",...]}`. The addresses are those
/// the swarm confirmed as external, the circuit addresses relays hold a reservation for, and those
/// it listens on, in that order, each once and each ending in `/p2p/<peer id>`; a wildcard address
/// (`0.0.0.0`, `::`) is left out, since no peer can dial it. At most `MAX_ADDRESSES`. Needs no
/// header: it reads the swarm and touches no partition. 503 when the swarm cannot report.
async fn addresses(State(publisher): State<Publisher>) -> Response {
    match publisher.inner.net.status().await {
        Some(status) => json(
            StatusCode::OK,
            serde_json::json!({
                "peer": status.peer.to_string(),
                "addresses": dialable_addresses(&status),
            }),
        ),
        None => gateway_error(GatewayError::Unavailable(
            "the node cannot report its addresses".into(),
        )),
    }
}

/// The addresses of `status` as `GET /orivon/addresses` lists them.
fn dialable_addresses(status: &NodeStatus) -> Vec<String> {
    let peer = status.peer.to_string();
    let mut seen = HashSet::new();
    let mut listed = Vec::new();
    for address in status
        .external
        .iter()
        .chain(&status.relays)
        .chain(&status.listen)
    {
        let Some(text) = ending_in_peer(address.to_string(), &peer) else {
            continue;
        };
        if seen.insert(text.clone()) {
            listed.push(text);
            if listed.len() == MAX_ADDRESSES {
                break;
            }
        }
    }
    listed
}

/// `text` ending in `/p2p/<peer>`: as it is when it already does, with the peer added when it
/// names no peer last (a circuit address ends in `/p2p-circuit` before it). None for a wildcard
/// address and for one that ends in another peer's id.
fn ending_in_peer(mut text: String, peer: &str) -> Option<String> {
    if text.starts_with("/ip4/0.0.0.0/") || text.starts_with("/ip6/::/") {
        return None;
    }
    let own = format!("/p2p/{peer}");
    if text.ends_with(&own) {
        return Some(text);
    }
    match text.rfind("/p2p/") {
        Some(at) if !text[at + "/p2p/".len()..].contains('/') => None,
        _ => {
            text.push_str(&own);
            Some(text)
        }
    }
}

/// `GET /orivon/publishing`: how the keys are kept and what the node holds, as counts. It names
/// no key, CID, label, scope, name or partition. `keys` is `sealed`, `memory` or `locked`;
/// `plainLeft` whether a plain key of an earlier version is still in the cache database; `roots`
/// the provided roots that are still pinned; `names` the keys with a record whose root is still
/// pinned; `republishes` what the node's own republish passes came to since it started.
async fn publishing(State(publisher): State<Publisher>) -> Response {
    let store = &publisher.inner.store;
    let roots = store.provided_pinned_count().unwrap_or(0);
    let names = store
        .keys()
        .ipns_records_everywhere()
        .unwrap_or_default()
        .into_iter()
        .filter(|(_, _, record)| {
            record
                .value
                .strip_prefix("/ipfs/")
                .and_then(|root| parse_cid(root).ok())
                .is_some_and(|root| store.is_root_pinned_anywhere(&root).unwrap_or(false))
        })
        .count();
    let counts = *publisher
        .inner
        .republishes
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let punch = publisher
        .inner
        .net
        .status()
        .await
        .and_then(|status| status.punch)
        .map(|punch| {
            serde_json::json!({
                "state": punch.state.as_str(),
                "relaysKnown": punch.relays_known,
                "relaysHeld": punch.relays_held,
                "punched": punch.punched,
                "failed": punch.failed,
            })
        });
    let mut shown = serde_json::json!({
        "keys": store.keys().mode().as_str(),
        "plainLeft": store.keys().plain_left(),
        "roots": roots,
        "names": names,
        "republishes": {
            "ok": counts.ok,
            "no-peer": counts.no_peer,
            "failed": counts.failed,
            "skipped": counts.skipped,
        },
    });
    if let Some(punch) = punch {
        shown["punch"] = punch;
    }
    json(StatusCode::OK, shown)
}

/// The reply of a key route while the keys are locked, if they are.
fn locked(publisher: &Publisher) -> Option<Response> {
    (publisher.inner.store.keys().mode() == KeyMode::Locked).then(keys_locked)
}

/// `POST /orivon/ipns/keys`, body `{"label"}`: makes the key scope a key under that label, or
/// returns the one it has. The key never leaves the node. Answers `{"label","name"}`. 507 past the
/// scope's cap. 503 `{"error":"keys-locked"}` while the keys are sealed by another secret.
async fn key_create(
    State(publisher): State<Publisher>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(refused) = locked(&publisher) {
        return refused;
    }
    key_create_inner(publisher, headers, body)
        .await
        .unwrap_or_else(gateway_error)
}

async fn key_create_inner(
    publisher: Publisher,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, GatewayError> {
    let scope = required_scope(&headers)?;
    let label = label_of(&body_json(&body)?)?;
    let fresh = Keypair::generate_ed25519()
        .to_protobuf_encoding()
        .map_err(|err| GatewayError::Internal(format!("could not encode a key: {err}")))?;
    let row = publisher
        .inner
        .store
        .keys()
        .ipns_key_create(&scope, &label, &fresh, publisher.inner.limits.keys_per_partition)
        .map_err(store_error)?;
    Ok(json(
        StatusCode::OK,
        serde_json::json!({ "label": row.label, "name": name_of(&row)? }),
    ))
}

fn name_of(row: &IpnsKeyRow) -> Result<String, GatewayError> {
    let keypair = Keypair::from_protobuf_encoding(&row.keypair)
        .map_err(|err| GatewayError::Internal(format!("a kept key does not decode: {err}")))?;
    Ok(ipns_name_of(&keypair.public()))
}

/// `GET /orivon/ipns/keys`: the scope's keys, each with the CID and sequence of its last record,
/// when that record ends, when a peer last took it (`null` since the node started, until it does),
/// how many peers the last put holds it at so far (`null` before the first), and `putting` while
/// that put is still collecting answers.
async fn keys(State(publisher): State<Publisher>, headers: HeaderMap) -> Response {
    if let Some(refused) = locked(&publisher) {
        return refused;
    }
    keys_inner(publisher, headers)
        .await
        .unwrap_or_else(gateway_error)
}

async fn keys_inner(publisher: Publisher, headers: HeaderMap) -> Result<Response, GatewayError> {
    let scope = required_scope(&headers)?;
    let rows = publisher
        .inner
        .store
        .keys()
        .ipns_keys(&scope)
        .map_err(store_error)?;
    let sent = publisher.inner.sent.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let mut items = Vec::new();
    for row in rows {
        let last = sent.get(&(scope.clone(), row.label.clone()));
        let record = row.record.as_ref();
        items.push(serde_json::json!({
            "label": row.label,
            "name": name_of(&row)?,
            "cid": record.and_then(|record| record.value.strip_prefix("/ipfs/")),
            "sequence": record.map(|record| record.sequence),
            "validUntil": record.map(|record| record.valid_until),
            "published": last.filter(|last| last.peers > 0).map(|last| last.at_ms),
            "peers": last.map(|last| last.peers),
            "putting": last.is_some_and(|last| last.putting),
        }));
    }
    Ok(json(
        StatusCode::OK,
        serde_json::json!({
            "keys": items,
            "capKeys": publisher.inner.limits.keys_per_partition,
        }),
    ))
}

/// `DELETE /orivon/ipns/keys/<label>`: deletes the key and its record. The name stops being
/// republished; a record already out lives until it ends.
async fn key_delete(
    State(publisher): State<Publisher>,
    Path(label): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Some(refused) = locked(&publisher) {
        return refused;
    }
    key_delete_inner(publisher, label, headers)
        .await
        .unwrap_or_else(gateway_error)
}

async fn key_delete_inner(
    publisher: Publisher,
    label: String,
    headers: HeaderMap,
) -> Result<Response, GatewayError> {
    let scope = required_scope(&headers)?;
    if !publisher
        .inner
        .store
        .keys()
        .ipns_key_delete(&scope, &label)
        .map_err(store_error)?
    {
        return Err(GatewayError::NotFound(format!(
            "this scope holds no key named {label:?}"
        )));
    }
    let slot = (scope, label.clone());
    publisher.inner.sent.lock().unwrap_or_else(|e| e.into_inner()).remove(&slot);
    publisher.inner.waiting.lock().unwrap_or_else(|e| e.into_inner()).remove(&slot);
    Ok(json(
        StatusCode::OK,
        serde_json::json!({ "label": label, "deleted": true }),
    ))
}

/// `POST /orivon/ipns/publish`, body `{"label","cid"}` and optionally `"lifetimeSeconds"` and
/// `"background"`: signs a record that points the key's name at a CID the partition pinned, valid for
/// that long from now (48 hours without it; 1 second to 365 days, else 400), and sends it to the
/// peers closest to the name. The node makes it again, as long, every four hours while it runs.
///
/// It answers as a put on request does (`put_inner`): when `EARLY_PEERS` peers hold the record or the
/// put is over, whichever is first, and with `background: true` once the record is signed and kept,
/// waiting at most `BACKGROUND_FIRST_PEER` for a first peer. The walk goes on collecting answers
/// after that, and `GET /orivon/ipns/keys` shows the peers so far and `putting`.
///
/// Answers `{"name","cid","sequence","validUntil","peers","put","putting"}`: `put` is `done` when a
/// peer holds the record and `pending` when none has yet and the put goes on. 404 when the key is
/// not the scope's or the pin is not the partition's; 504 when the put ended with no peer taking it
/// (without `background`, after trying until the deadline; the record is kept and sent again by the
/// node itself).
async fn publish(
    State(publisher): State<Publisher>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(refused) = locked(&publisher) {
        return refused;
    }
    publish_inner(publisher, headers, body)
        .await
        .unwrap_or_else(gateway_error)
}

async fn publish_inner(
    publisher: Publisher,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, GatewayError> {
    let scope = required_scope(&headers)?;
    let partition = required_partition(&headers)?;
    let request = body_json(&body)?;
    let label = label_of(&request)?;
    let root = parse_root(
        request
            .get("cid")
            .and_then(|cid| cid.as_str())
            .ok_or_else(|| GatewayError::BadRequest("body must carry a string \"cid\"".into()))?,
    )?;
    let lifetime = seconds_field(&request, "lifetimeSeconds")?.unwrap_or(publisher.inner.limits.lifetime);
    let background = background_field(&request)?;
    publisher
        .inner
        .store
        .keys()
        .ipns_key(&scope, &label)
        .map_err(store_error)?
        .ok_or_else(|| GatewayError::NotFound(format!("this scope holds no key named {label:?}")))?;
    let store = partition_handle(&publisher.inner.store, &partition);
    if !store.is_pin_root(&root).map_err(store_error)? {
        return Err(GatewayError::NotFound(format!(
            "{root} is not pinned in this partition"
        )));
    }
    let made = publisher
        .make_and_send(&scope, &label, root, lifetime, true, background)
        .await?;
    if made.peers == 0 && !made.putting {
        return Err(GatewayError::GatewayTimeout(format!(
            "no peer took the record for {} within {} s; it is kept and the node sends it again",
            made.name,
            publisher.inner.limits.deadline.as_secs()
        )));
    }
    Ok(json(
        StatusCode::OK,
        serde_json::json!({
            "name": made.name,
            "cid": made.value.strip_prefix("/ipfs/").unwrap_or(&made.value),
            "sequence": made.sequence,
            "validUntil": made.valid_until,
            "peers": made.peers,
            "put": if made.peers > 0 { "done" } else { "pending" },
            "putting": made.putting,
        }),
    ))
}

/// The lifetime a publish request names, in whole seconds, or `None` when it leaves it out.
fn seconds_field(request: &serde_json::Value, name: &str) -> Result<Option<Duration>, GatewayError> {
    match request.get(name) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Duration::from_secs)
            .filter(|lifetime| (RECORD_LIFETIME_MIN..=RECORD_LIFETIME_MAX).contains(lifetime))
            .map(Some)
            .ok_or_else(|| {
                GatewayError::BadRequest(format!(
                    "{name} must be a whole number of seconds, {} to {}",
                    RECORD_LIFETIME_MIN.as_secs(),
                    RECORD_LIFETIME_MAX.as_secs()
                ))
            }),
    }
}

/// Whether a request asks to be answered in the background: false when it leaves it out.
fn background_field(request: &serde_json::Value) -> Result<bool, GatewayError> {
    match request.get("background") {
        None | Some(serde_json::Value::Null) => Ok(false),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| GatewayError::BadRequest("background must be true or false".into())),
    }
}

/// A number in the query of a request, or `None` when the request leaves it out.
fn query_number(query: &HashMap<String, String>, name: &str) -> Result<Option<u64>, GatewayError> {
    query
        .get(name)
        .map(|value| {
            value
                .parse::<u64>()
                .map_err(|_| GatewayError::BadRequest(format!("{name} must be a whole number")))
        })
        .transpose()
}

/// `GET /orivon/providers/<cid>`, optionally `?timeoutMs=<n>&max=<n>`: asks the DHT who provides
/// the CID and answers `{"providers":[{"peer","addrs"}],"count","complete"}` within the time
/// asked for (15 s without `timeoutMs`, 30 s at most; 20 providers without `max`, 32 at most).
/// `complete` is true when the walk ran to its end by itself, false when it was stopped by the
/// time or the number, so that more providers may exist. Nothing found is an empty list, not an
/// error. Needs no header: it reads the network and touches no partition. 429 while two lookups
/// are running, 503 when the node cannot ask the DHT.
async fn providers(
    State(publisher): State<Publisher>,
    Path(cid): Path<String>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    providers_inner(publisher, cid, query)
        .await
        .unwrap_or_else(gateway_error)
}

async fn providers_inner(
    publisher: Publisher,
    cid: String,
    query: HashMap<String, String>,
) -> Result<Response, GatewayError> {
    let root = parse_root(&cid)?;
    let limits = publisher.inner.limits;
    let within = match query_number(&query, "timeoutMs")? {
        Some(millis) => Duration::from_millis(millis).clamp(
            Duration::from_secs(1).min(limits.providers_within_max),
            limits.providers_within_max,
        ),
        None => limits.providers_within,
    };
    let max = match query_number(&query, "max")? {
        Some(max) => (max as usize).clamp(1, limits.providers_listed_max),
        None => limits.providers_listed,
    };
    let Ok(_permit) = publisher.inner.lookups.try_acquire() else {
        return Ok(json(
            StatusCode::TOO_MANY_REQUESTS,
            serde_json::json!({ "error": "busy" }),
        ));
    };
    let found = publisher
        .inner
        .net
        .providers(root, within, max)
        .await
        .map_err(|err| match err {
            NetError::NoDht => GatewayError::Unavailable("this node has no DHT to ask".into()),
            NetError::TooMany => GatewayError::Unavailable("too many lookups".into()),
            NetError::Unavailable(reason) => GatewayError::Unavailable(reason),
        })?;
    let mut listed: Vec<(String, Vec<String>)> = found
        .providers
        .into_iter()
        .filter_map(|provider| provider.id.map(|peer| (peer, provider.addrs)))
        .collect();
    listed.sort();
    listed.dedup_by(|later, earlier| later.0 == earlier.0);
    let count = listed.len();
    Ok(json(
        StatusCode::OK,
        serde_json::json!({
            "providers": listed
                .into_iter()
                .map(|(peer, addrs)| serde_json::json!({ "peer": peer, "addrs": addrs }))
                .collect::<Vec<_>>(),
            "count": count,
            "complete": found.complete,
        }),
    ))
}

/// `POST /orivon/ipns/put`, body `{"name","record","republishSeconds"?,"background"?}`: `record` is
/// the protobuf bytes of an IPNS record the caller signed, in base64, put exactly as given. The node
/// checks that the record verifies (its signature, that the name is the one of the key that
/// signed it, that it has not ended) and that its sequence is at least the highest it knows of
/// the name: the record it keeps, and what the routers and the DHT hold (a read of the name from
/// the last minute stands for the check). It then puts the record on the DHT and keeps it, putting
/// it again every `republishSeconds` (12 hours without it; 1 to 24 hours) while the node runs.
/// `republishSeconds: 0` puts it once and keeps nothing: the record is listed for ten minutes after
/// its put ends, so that how it ended can be read, and is never put again (a name the node already
/// keeps stays kept, with the newer record).
///
/// The put answers when `EARLY_PEERS` peers hold the record, or when the put is over, whichever is
/// first: the record has gone to every peer that is closest to its key, and the node goes on
/// collecting their answers. With `background: true` it answers once the sequence is compared and the
/// record is kept, waiting at most `BACKGROUND_FIRST_PEER` for a first peer.
///
/// Answers `{"name","value","sequence","validUntil","peers","republishSeconds","sequenceChecked",
/// "put","putting"}`. `put` is `done` when a peer holds the record and `pending` when none has yet
/// and the put goes on; `putting` says the put is still collecting answers, and `peers` is how many
/// held the record when the answer was made (`GET /orivon/ipns/kept` has the count as it goes on).
/// `sequenceChecked` is `network` when the routers and the DHT were read, and `local` when they
/// could not be, so that only the kept record was checked against. 400 for a record that does not
/// verify, 409 `{"error":"stale-sequence",...}` for one behind a known sequence, 507 past the cap of
/// kept records, 504 when the put ended with no peer taking it (the record is kept and the node
/// puts it again, unless it was put once). It needs no key or header: the record is public by
/// nature, and the node holds no private key of the caller's.
async fn put(State(publisher): State<Publisher>, body: Bytes) -> Response {
    put_inner(publisher, body).await.unwrap_or_else(gateway_error)
}

async fn put_inner(publisher: Publisher, body: Bytes) -> Result<Response, GatewayError> {
    let request = body_json(&body)?;
    let text = |field: &str| {
        request
            .get(field)
            .and_then(|value| value.as_str())
            .ok_or_else(|| GatewayError::BadRequest(format!("body must carry a string \"{field}\"")))
    };
    let named = text("name")?;
    let bytes = BASE64
        .decode(text("record")?.as_bytes())
        .map_err(|_| GatewayError::BadRequest("record must be base64".into()))?;
    let limits = publisher.inner.limits;
    let background = background_field(&request)?;
    let (every, once) = match request.get("republishSeconds") {
        None | Some(serde_json::Value::Null) => (limits.kept_every, false),
        Some(value) => {
            let seconds = value.as_u64().ok_or_else(|| {
                GatewayError::BadRequest("republishSeconds must be a whole number".into())
            })?;
            let every = Duration::from_secs(seconds);
            if seconds == 0 {
                (limits.kept_every, true)
            } else if every < limits.kept_every_min || every > limits.kept_every_max {
                return Err(GatewayError::BadRequest(format!(
                    "republishSeconds is 0 (put once, keep nothing) or {} to {}",
                    limits.kept_every_min.as_secs(),
                    limits.kept_every_max.as_secs()
                )));
            } else {
                (every, false)
            }
        }
    };
    // The record's own signature and name, and that it has not ended, whatever the network holds.
    let record = verify_ipns_record(named, &bytes)
        .map_err(|err| GatewayError::BadRequest(format!("the record does not verify: {err}")))?;
    let name = canonical_ipns_name(named)
        .map_err(|err| GatewayError::BadRequest(err.to_string()))?;
    let key = ipns_dht_record_key(&name)
        .map_err(|err| GatewayError::Internal(format!("no record key: {err}")))?;
    let valid_until = record
        .validity
        .as_deref()
        .and_then(|validity| OffsetDateTime::parse(validity, &Rfc3339).ok())
        .map_or(0, |ends| ends.unix_timestamp().max(0) as u64);

    let _putting = publisher.begin_putting(&name, true).await?;
    let kept_sequence = publisher
        .inner
        .kept
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&name)
        .map(|record| record.sequence);
    let (network_sequence, checked) = match publisher
        .inner
        .net
        .highest_sequence(&name, limits.sequence_check)
        .await
    {
        Ok(sequence) => (sequence, "network"),
        Err(_) => (None, "local"),
    };
    let known = [("kept", kept_sequence), ("network", network_sequence)]
        .into_iter()
        .filter_map(|(source, sequence)| sequence.map(|sequence| (sequence, source)))
        .max();
    if let Some((highest, source)) = known.filter(|(highest, _)| record.sequence < *highest) {
        return Ok(json(
            StatusCode::CONFLICT,
            serde_json::json!({
                "error": "stale-sequence",
                "sequence": record.sequence,
                "highest": highest,
                "source": source,
            }),
        ));
    }

    let (before, once, every) = {
        let mut kept = publisher.inner.kept.lock().unwrap_or_else(|e| e.into_inner());
        // A name the node already keeps stays kept: a put once of a newer record updates it.
        let keeps = kept.get(&name).is_some_and(|record| !record.once);
        let once = once && !keeps;
        let every = match kept.get(&name) {
            Some(record) if keeps && request_names_no_period(&request) => record.every,
            _ => every,
        };
        let listed = kept.values().filter(|record| !record.once).count();
        if !once && !keeps && listed >= limits.kept_records {
            return Err(GatewayError::InsufficientStorage(format!(
                "this node keeps {} records at most",
                limits.kept_records
            )));
        }
        let before = kept.insert(
            name.clone(),
            Kept {
                bytes: bytes.clone(),
                value: record.value.clone(),
                sequence: record.sequence,
                valid_until,
                every,
                last: None,
                putting: false,
                once,
                ended_ms: None,
                short: 0,
            },
        );
        (before, once, every)
    };
    let goal = publisher.answer_goal(background);
    let stood = match publisher
        .put_started(&Track::Kept(name.clone()), &key, &bytes, !background, goal)
        .await
    {
        Ok(stood) => stood,
        Err(err) => {
            // The node cannot put at all: leave the list as it was.
            let mut kept = publisher.inner.kept.lock().unwrap_or_else(|e| e.into_inner());
            match before {
                Some(previous) => kept.insert(name.clone(), previous),
                None => kept.remove(&name),
            };
            return Err(err);
        }
    };
    if stood.peers == 0 && !stood.putting {
        if !once {
            // A record the node keeps is still the highest it knows, whether or not a peer took it.
            publisher.inner.net.note_record(&name, &record, true);
        }
        if once {
            // Nothing keeps a record put once, so a put that reached nobody leaves nothing behind.
            let mut kept = publisher.inner.kept.lock().unwrap_or_else(|e| e.into_inner());
            if kept.get(&name).is_some_and(|record| record.bytes == bytes) {
                match before {
                    Some(previous) => kept.insert(name.clone(), previous),
                    None => kept.remove(&name),
                };
            }
        }
        return Err(GatewayError::GatewayTimeout(format!(
            "no peer took the record for {name} within {} s{}",
            limits.deadline.as_secs(),
            if once {
                "; it is not kept"
            } else {
                "; it is kept and the node puts it again"
            }
        )));
    }
    publisher.inner.net.note_sequence(&name, record.sequence);
    publisher.inner.net.note_record(&name, &record, !once);
    Ok(json(
        StatusCode::OK,
        serde_json::json!({
            "name": name,
            "value": record.value,
            "sequence": record.sequence,
            "validUntil": valid_until,
            "peers": stood.peers,
            "republishSeconds": if once { 0 } else { every.as_secs() },
            "sequenceChecked": checked,
            "put": if stood.peers > 0 { "done" } else { "pending" },
            "putting": stood.putting,
        }),
    ))
}

/// Whether a put request left its period out.
fn request_names_no_period(request: &serde_json::Value) -> bool {
    matches!(
        request.get("republishSeconds"),
        None | Some(serde_json::Value::Null)
    )
}

/// `GET /orivon/ipns/kept`: the records the node keeps and puts again, each with its name, what it
/// says, its sequence, when it ends (Unix seconds), its period (0 for a record put once, which is
/// listed for ten minutes after its put ends and never put again), when a peer last took it (`null`
/// before one has), how many peers hold it as the put goes on or the last put reached (`null`
/// before the first), and `putting` while a put is still collecting answers.
async fn kept_list(State(publisher): State<Publisher>) -> Response {
    let mut items: Vec<serde_json::Value> = publisher
        .inner
        .kept
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(name, record)| {
            serde_json::json!({
                "name": name,
                "value": record.value,
                "sequence": record.sequence,
                "validUntil": record.valid_until,
                "republishSeconds": if record.once { 0 } else { record.every.as_secs() },
                "published": record.last.filter(|last| last.peers > 0).map(|last| last.at_ms),
                "peers": record.last.map(|last| last.peers),
                "putting": record.putting,
            })
        })
        .collect();
    items.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    json(
        StatusCode::OK,
        serde_json::json!({
            "kept": items,
            "cap": publisher.inner.limits.kept_records,
        }),
    )
}

/// `DELETE /orivon/ipns/kept/<name>`: stops putting the record of that name again. A record
/// already out lives until it ends. 404 when the node keeps none of that name.
async fn kept_delete(State(publisher): State<Publisher>, Path(name): Path<String>) -> Response {
    kept_delete_inner(publisher, name)
        .await
        .unwrap_or_else(gateway_error)
}

async fn kept_delete_inner(publisher: Publisher, name: String) -> Result<Response, GatewayError> {
    let name = canonical_ipns_name(&name).map_err(|err| GatewayError::BadRequest(err.to_string()))?;
    if publisher
        .inner
        .kept
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&name)
        .is_none()
    {
        return Err(GatewayError::NotFound(format!("this node keeps no record of {name}")));
    }
    publisher.inner.net.forget_kept(&name);
    Ok(json(
        StatusCode::OK,
        serde_json::json!({ "name": name, "kept": false }),
    ))
}

#[cfg(test)]
#[path = "publish_tests.rs"]
mod tests;
