//! The routes Orivon adds to the node: add a file, pin a DAG so the cache
//! keeps it, and import a CAR as a pinned DAG. Every one names its partition in
//! `x-orivon-partition`, keeps blocks for that partition alone, and works on
//! this node's own store; none of them announces anything or opens a way for a
//! peer to ask for a block. The router mounts them only for a node started with
//! `--keep` (`GatewayConfig::with_keep`).

use super::{
    acquire_gateway_request_permit, fetch_raw_block, gateway_error, partition_from_headers,
    raw_block_fetch_error, GatewayError, GatewayState, NEXT_REQUEST_ID, X_ORIVON_PARTITION, RAW_BLOCK_ANSWER_WITHIN,
};
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use cid::Cid;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use orivon_ipfs_core::{
    can_verify_hash, parse_cid, read_car_v1, BlockProvider, CoreError, CODEC_DAG_PB, CODEC_RAW,
    HASH_IDENTITY,
};
use orivon_ipfs_retrieval::{
    with_retrieval_request_context, FetchingBlockProvider, RetrievalError, RetrievalRequestContext,
};
use orivon_ipfs_store::{BlockPartition, SqliteBlockStore, StoreError};
use orivon_ipfs_unixfs::{
    block_links, build_file, UnixfsError, DEFAULT_CHUNK_SIZE, DEFAULT_MAX_LINKS,
};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Blocks of one pin fetched at the same time.
const PIN_FETCH_CONCURRENCY: usize = 8;

/// The wait before a block the pin could not fetch is asked for again, doubling to the longest.
const PIN_RETRY_FIRST: Duration = Duration::from_millis(250);
const PIN_RETRY_LONGEST: Duration = Duration::from_secs(5);

/// `POST /orivon/add`: the body as a UnixFS file (raw leaves of 256 KiB under
/// a balanced tree), kept in the caller's partition. Answers `{"cid": ...}`.
/// The blocks are ordinary cache until a pin takes them.
pub(super) async fn add(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    add_inner(state, headers, body)
        .await
        .unwrap_or_else(gateway_error)
}

async fn add_inner(
    state: GatewayState,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, GatewayError> {
    let partition = required_partition(&headers)?;
    let store = partition_store(state.provider.as_ref(), partition)?;
    let _permit = request_permit(&state).await?;
    let budget = pin_budget(&store);
    let root = tokio::task::spawn_blocking(move || add_blocks(&store, &body, budget))
        .await
        .map_err(|err| GatewayError::Internal(format!("add task failed: {err}")))??;
    Ok(json_response(
        StatusCode::OK,
        format!("{{\"cid\":\"{root}\"}}"),
    ))
}

/// Builds the file's blocks into `store`, each held against eviction until
/// every block is in, and refuses when they and the pins would not fit in the
/// store's pin budget or when any block did not stay stored.
fn add_blocks(store: &SqliteBlockStore, body: &[u8], budget: u64) -> Result<Cid, GatewayError> {
    let mut retention = Retention {
        store: store.clone(),
        held: Vec::new(),
    };
    let mut kept = store.pinned_bytes_total().map_err(store_error)?;
    let root = build_file(body, DEFAULT_CHUNK_SIZE, DEFAULT_MAX_LINKS, |block| {
        kept += block.data().len() as u64;
        if kept > budget {
            return Err(add_budget_error(kept, budget));
        }
        retention.hold(*block.cid())?;
        store.put(&block).map_err(store_error)
    })?;
    for cid in &retention.held {
        if !store.has_block(cid).map_err(store_error)? {
            return Err(add_budget_error(kept, budget));
        }
    }
    // What the person gave cannot be fetched again: it is on disk before the node answers.
    store.flush().map_err(store_error)?;
    Ok(root)
}

/// `POST /orivon/pin/<cid>`: fetches and verifies every block under the CID
/// into the caller's partition, then pins them. Answers
/// `{"cid", "blocks", "bytes"}`. 507 when the partition's pins would pass the
/// cap or all pins would pass half the store, 400 when the CID or a link of the DAG is under a hash this
/// node cannot check, 504 when the whole pin times out
/// or no block lands for the stall window (the blocks fetched so far stay
/// cached, unpinned; the answer says how many and names a block it could not
/// fetch), 404 when no block landed in the stall window at all, 400 when a
/// block that did arrive is not one a pin can follow, 500 when this node
/// cannot fetch a block (its store failed), 429 while another pin runs. A block
/// no peer answers for, or that fails to arrive, is asked for again, with a
/// growing wait, until the pin's own timeout or stall window ends.
pub(super) async fn pin(
    State(state): State<GatewayState>,
    Path(cid): Path<String>,
    headers: HeaderMap,
) -> Response {
    pin_inner(state, cid, headers)
        .await
        .unwrap_or_else(gateway_error)
}

async fn pin_inner(
    state: GatewayState,
    cid: String,
    headers: HeaderMap,
) -> Result<Response, GatewayError> {
    let partition = required_partition(&headers)?;
    let root = parse_cid(&cid).map_err(|err| GatewayError::BadRequest(err.to_string()))?;
    refuse_unverifiable_hash(&root)?;
    let store = partition_store(state.provider.as_ref(), partition.clone())?;
    // A pin is not a request permit: a long one must not starve the reads.
    let _pin_permit = state
        .pin_limiter
        .clone()
        .try_acquire_owned()
        .map_err(|_| GatewayError::PinBusy)?;
    let cap = state.pin_cap_bytes;
    let budget = pin_budget(&store);
    let context = RetrievalRequestContext::gateway_request_with_top_level(
        None,
        Some(format!("/orivon/pin/{root}")),
    )
    .patient();
    let progress = PinProgress::new();
    let window = state.pin_stall_window;
    // A walk that no longer ends on its own (a connection that dropped unseen) must not keep the
    // pin turn: the window answers and frees it while a page's own deadline is still running.
    let walk = async {
        tokio::select! {
            walked = with_retrieval_request_context(context, async {
                collect_dag(&state, &store, partition, root, cap, budget, &progress).await
            }) => walked,
            () = progress.stalled(window) => Err(progress.stall_error(&root, window)),
        }
    };
    let order = tokio::time::timeout(state.pin_timeout, walk)
        .await
        .map_err(|_| {
            GatewayError::GatewayTimeout(format!(
                "pinning {root} took longer than {} s: {}; the blocks fetched so far stay cached, pin again to continue",
                state.pin_timeout.as_secs(),
                progress.describe()
            ))
        })??;
    let CollectedDag { cids, retention } = order;
    let pin_store = store.clone();
    let summary =
        tokio::task::spawn_blocking(move || pin_store.pin_within(&root, &cids, cap, budget))
            .await
            .map_err(|err| GatewayError::Internal(format!("pin task failed: {err}")))?
            .map_err(|err| match err {
                StoreError::PinCapExceeded { would_keep, cap } => pin_cap_error(would_keep, cap),
                StoreError::PinBudgetExceeded { would_keep, budget } => {
                    pin_budget_error(would_keep, budget)
                }
                StoreError::PinBlockMissing(missing) => GatewayError::BadGateway(format!(
                    "block {missing} left the cache before the pin finished; pin again"
                )),
                err => GatewayError::Internal(err.to_string()),
            })?;
    drop(retention);
    Ok(json_response(
        StatusCode::OK,
        format!(
            "{{\"cid\":\"{root}\",\"blocks\":{},\"bytes\":{}}}",
            summary.blocks, summary.bytes
        ),
    ))
}

/// The most blocks one CAR may carry: a site of thousands of files fits, and
/// the table of its blocks stays small.
const IMPORT_MAX_BLOCKS: usize = 65_536;

/// `POST /orivon/import`: the body is a CAR (v1) holding one folder or file as
/// a complete DAG under its single root. Every block is checked against its
/// CID, every block must be reachable from the root and every link must
/// resolve inside the CAR or to a block the caller's partition already keeps
/// pinned (a folder that does not fit one CAR comes in as parts, each leaving
/// out what an earlier one brought), and the DAG is kept pinned in the
/// caller's partition. Answers `{"cid", "blocks", "bytes"}` like a pin: the
/// blocks and bytes of the whole DAG, the ones left out of the CAR counted.
/// 400 when the CAR does not decode, names other than one root, lacks a block
/// the root reaches that the partition does not keep pinned, or carries one
/// the root does not reach, 507 when the partition's pins would
/// pass the cap or all pins would pass half the store, 429 while a pin or
/// another import runs. Nothing is stored when it is refused.
pub(super) async fn import(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    import_inner(state, headers, body)
        .await
        .unwrap_or_else(gateway_error)
}

async fn import_inner(
    state: GatewayState,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, GatewayError> {
    let partition = required_partition(&headers)?;
    let store = partition_store(state.provider.as_ref(), partition)?;
    // An import changes pins as a pin does, so it takes the same turn.
    let _pin_permit = state
        .pin_limiter
        .clone()
        .try_acquire_owned()
        .map_err(|_| GatewayError::PinBusy)?;
    let cap = state.pin_cap_bytes;
    let budget = pin_budget(&store);
    let summary = tokio::task::spawn_blocking(move || import_car(&store, &body, cap, budget))
        .await
        .map_err(|err| GatewayError::Internal(format!("import task failed: {err}")))??;
    Ok(json_response(
        StatusCode::OK,
        format!(
            "{{\"cid\":\"{}\",\"blocks\":{},\"bytes\":{}}}",
            summary.root, summary.blocks, summary.bytes
        ),
    ))
}

/// Checks `body` as a complete DAG under one root, then stores and pins it.
fn import_car(
    store: &SqliteBlockStore,
    body: &[u8],
    cap: u64,
    budget: u64,
) -> Result<orivon_ipfs_store::PinSummary, GatewayError> {
    let car = read_car_v1(body, IMPORT_MAX_BLOCKS).map_err(|err| match err {
        CoreError::BlockTooLarge { actual, max } => GatewayError::BadRequest(format!(
            "a block of {actual} bytes is over the {max} a block may hold"
        )),
        err => GatewayError::BadRequest(err.to_string()),
    })?;
    let [root] = car.roots[..] else {
        return Err(GatewayError::BadRequest(format!(
            "the CAR names {} roots, and an import takes exactly one",
            car.roots.len()
        )));
    };
    let mut blocks: HashMap<Cid, &[u8]> = HashMap::with_capacity(car.sections.len());
    for (cid, data) in &car.sections {
        if !matches!(cid.codec(), CODEC_RAW | CODEC_DAG_PB) {
            return Err(GatewayError::BadRequest(format!(
                "{cid} uses codec {:#x}; only raw and dag-pb blocks can be kept",
                cid.codec()
            )));
        }
        blocks.insert(*cid, data);
    }
    // Walk the DAG from the root. A link the CAR does not hold and the partition
    // does not keep pinned, or a block nothing links to, makes the CAR something
    // other than the DAG it names. A block the partition keeps pinned may be left
    // out of the CAR: its bytes are read from the partition to follow its links.
    let mut order = vec![root];
    let mut seen = HashSet::from([root]);
    let mut next = 0;
    while next < order.len() {
        let cid = order[next];
        next += 1;
        let pinned = match block_data(&blocks, &cid) {
            Some(_) => None,
            None => pinned_block(store, &cid)?,
        };
        let Some(data) = block_data(&blocks, &cid).or(pinned.as_deref()) else {
            return Err(GatewayError::BadRequest(format!(
                "the CAR lacks the block {cid}, which the root reaches"
            )));
        };
        let links = block_links(&cid, data).map_err(|err| match err {
            UnixfsError::UnsupportedCodec(codec) => GatewayError::BadRequest(format!(
                "{cid} uses codec {codec:#x}; only raw and dag-pb blocks can be kept"
            )),
            err => GatewayError::BadRequest(format!("{cid} is not a readable dag-pb node: {err}")),
        })?;
        order.extend(links.into_iter().filter(|link| seen.insert(*link)));
    }
    let unreached = blocks.keys().filter(|cid| !seen.contains(cid)).count();
    if unreached > 0 {
        return Err(GatewayError::BadRequest(format!(
            "the CAR carries {unreached} blocks the root does not reach"
        )));
    }

    // Everything the DAG would add to the pins is counted before anything is stored.
    let held_everywhere = store.pinned_bytes_total().map_err(store_error)?;
    let held_here = store.pinned_bytes().map_err(store_error)?;
    let mut new_bytes = 0u64;
    for cid in &order {
        if !store.is_pinned(cid).map_err(store_error)? {
            new_bytes += block_data(&blocks, cid).map_or(0, <[u8]>::len) as u64;
        }
    }
    if held_here + new_bytes > cap {
        return Err(pin_cap_error(held_here + new_bytes, cap));
    }
    if held_everywhere + new_bytes > budget {
        return Err(pin_budget_error(held_everywhere + new_bytes, budget));
    }

    let mut retention = Retention {
        store: store.clone(),
        held: Vec::new(),
    };
    for cid in &order {
        retention.hold(*cid)?;
        // A block the CAR leaves out is one the partition already keeps.
        if let Some(data) = block_data(&blocks, cid) {
            store.put_block(cid, data).map_err(store_error)?;
        }
    }
    // What the person gave cannot be fetched again: it is on disk before the node answers.
    store.flush().map_err(store_error)?;
    for cid in &retention.held {
        if !store.has_block(cid).map_err(store_error)? {
            return Err(pin_budget_error(held_everywhere + new_bytes, budget));
        }
    }
    let summary = store
        .pin_within(&root, &order, cap, budget)
        .map_err(|err| match err {
            StoreError::PinCapExceeded { would_keep, cap } => pin_cap_error(would_keep, cap),
            StoreError::PinBudgetExceeded { would_keep, budget } => {
                pin_budget_error(would_keep, budget)
            }
            StoreError::PinBlockMissing(missing) => GatewayError::BadGateway(format!(
                "block {missing} left the cache before the import finished; import again"
            )),
            err => GatewayError::Internal(err.to_string()),
        })?;
    drop(retention);
    Ok(summary)
}

/// The bytes of a block the partition keeps pinned, or none when it does not keep it pinned.
fn pinned_block(store: &SqliteBlockStore, cid: &Cid) -> Result<Option<Vec<u8>>, GatewayError> {
    if !store.is_pinned(cid).map_err(store_error)? {
        return Ok(None);
    }
    Ok(store
        .get(cid)
        .map_err(store_error)?
        .map(|block| block.data().to_vec()))
}

/// The bytes of `cid`: its section of the CAR, or the digest itself for an
/// identity CID, which carries its block and has no section.
fn block_data<'a>(blocks: &HashMap<Cid, &'a [u8]>, cid: &'a Cid) -> Option<&'a [u8]> {
    blocks.get(cid).copied().or_else(|| {
        (cid.hash().code() == HASH_IDENTITY).then(|| cid.hash().digest())
    })
}

/// `DELETE /orivon/pin/<cid>`: drops the pin; its blocks stay as cache.
pub(super) async fn unpin(
    State(state): State<GatewayState>,
    Path(cid): Path<String>,
    headers: HeaderMap,
) -> Response {
    unpin_inner(state, cid, headers)
        .await
        .unwrap_or_else(gateway_error)
}

async fn unpin_inner(
    state: GatewayState,
    cid: String,
    headers: HeaderMap,
) -> Result<Response, GatewayError> {
    let partition = required_partition(&headers)?;
    let root = parse_cid(&cid).map_err(|err| GatewayError::BadRequest(err.to_string()))?;
    let store = partition_store(state.provider.as_ref(), partition)?;
    if !store.unpin(&root).map_err(store_error)? {
        return Err(GatewayError::NotFound(format!("{root} is not pinned")));
    }
    Ok(json_response(
        StatusCode::OK,
        format!("{{\"cid\":\"{root}\",\"unpinned\":true}}"),
    ))
}

/// `GET /orivon/pins`: the caller's pins, oldest first, and what they hold.
pub(super) async fn pins(State(state): State<GatewayState>, headers: HeaderMap) -> Response {
    pins_inner(state, headers)
        .await
        .unwrap_or_else(gateway_error)
}

async fn pins_inner(state: GatewayState, headers: HeaderMap) -> Result<Response, GatewayError> {
    let partition = required_partition(&headers)?;
    let store = partition_store(state.provider.as_ref(), partition)?;
    let list = store.pins().map_err(store_error)?;
    let bytes = store.pinned_bytes().map_err(store_error)?;
    let items: Vec<String> = list
        .iter()
        .map(|pin| {
            format!(
                "{{\"cid\":\"{}\",\"blocks\":{},\"bytes\":{}}}",
                pin.root, pin.blocks, pin.bytes
            )
        })
        .collect();
    Ok(json_response(
        StatusCode::OK,
        format!(
            "{{\"pins\":[{}],\"bytes\":{bytes},\"capBytes\":{}}}",
            items.join(","),
            state.pin_cap_bytes
        ),
    ))
}

struct CollectedDag {
    cids: Vec<Cid>,
    /// Keeps the blocks out of eviction until the pin is recorded.
    retention: Retention,
}

/// Where a pin stands, kept outside the future its timeout drops, so that the
/// answer to a pin that ran out of time or stalled can say how far it got and
/// which blocks it was still waiting for.
pub(super) struct PinProgress {
    started: Instant,
    fetched: AtomicUsize,
    /// Milliseconds after `started` at which a block last landed; 0 before the first.
    last_landed_ms: AtomicU64,
    /// The blocks asked for that have not landed, by CID text, each with why its
    /// last try failed (empty while its first try is still running).
    waiting: Mutex<BTreeMap<String, String>>,
}

impl PinProgress {
    pub(super) fn new() -> Self {
        Self {
            started: Instant::now(),
            fetched: AtomicUsize::new(0),
            last_landed_ms: AtomicU64::new(0),
            waiting: Mutex::new(BTreeMap::new()),
        }
    }

    pub(super) fn fetched(&self) -> usize {
        self.fetched.load(Ordering::Relaxed)
    }

    fn asking(&self, cid: &Cid) {
        if let Ok(mut waiting) = self.waiting.lock() {
            waiting.entry(cid.to_string()).or_default();
        }
    }

    fn failed(&self, cid: &Cid, err: &GatewayError) {
        if let Ok(mut waiting) = self.waiting.lock() {
            waiting.insert(cid.to_string(), failure_reason(err));
        }
    }

    fn landed(&self, cid: &Cid) {
        if let Ok(mut waiting) = self.waiting.lock() {
            waiting.remove(&cid.to_string());
        }
        self.fetched.fetch_add(1, Ordering::Relaxed);
        self.last_landed_ms
            .store(self.elapsed_ms(), Ordering::Relaxed);
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// How long ago a block last landed, or the pin began when none has.
    fn idle(&self) -> Duration {
        Duration::from_millis(
            self.elapsed_ms()
                .saturating_sub(self.last_landed_ms.load(Ordering::Relaxed)),
        )
    }

    /// Ends when no block has landed for `window`.
    async fn stalled(&self, window: Duration) {
        loop {
            let idle = self.idle();
            if idle >= window {
                return;
            }
            tokio::time::sleep(window - idle).await;
        }
    }

    /// How far the pin got and a block it is waiting for, naming one that failed a try
    /// in preference to one still on its first.
    fn describe(&self) -> String {
        let fetched = self.fetched();
        let waiting = self
            .waiting
            .lock()
            .map(|map| map.clone())
            .unwrap_or_default();
        let named = waiting
            .iter()
            .find(|(_, reason)| !reason.is_empty())
            .or_else(|| waiting.iter().next());
        let Some((cid, reason)) = named else {
            return format!("{fetched} blocks fetched, the rest still arriving");
        };
        let and_more = match waiting.len() - 1 {
            0 => String::new(),
            more => format!(" and {more} more"),
        };
        if reason.is_empty() {
            format!("{fetched} blocks fetched, waiting for block {cid}{and_more}")
        } else {
            format!("{fetched} blocks fetched, could not fetch block {cid}{and_more} ({reason})")
        }
    }

    /// The answer of a pin that went `window` with no block landing: 404 when none had
    /// landed (no provider delivered the root), 504 with the count when some had.
    fn stall_error(&self, root: &Cid, window: Duration) -> GatewayError {
        let seconds = window.as_secs_f64();
        if self.fetched() == 0 {
            return GatewayError::NotFound(format!(
                "no block of {root} arrived in {seconds} s: {}",
                self.describe()
            ));
        }
        GatewayError::GatewayTimeout(format!(
            "pinning {root} stalled, no block arrived for {seconds} s: {}; the blocks fetched so far stay cached, pin again to continue",
            self.describe()
        ))
    }
}

/// The text of a failed fetch's answer, for the pin's own answer.
fn failure_reason(err: &GatewayError) -> String {
    match err {
        GatewayError::NotFound(text)
        | GatewayError::BadGateway(text)
        | GatewayError::GatewayTimeout(text)
        | GatewayError::LookupUnfinished(text)
        | GatewayError::Unavailable(text) => text.clone(),
        _ => "the fetch failed".into(),
    }
}

/// A block under a hash this node cannot check (blake2b-256, blake3, sha2-512) is neither fetched nor
/// pinned: its bytes cannot be told from forged ones, and a pin would wait for it for ever.
fn refuse_unverifiable_hash(cid: &Cid) -> Result<(), GatewayError> {
    if can_verify_hash(cid) {
        return Ok(());
    }
    Err(GatewayError::BadRequest(format!(
        "{cid} is hashed with multihash code {:#x}, and this node reads and pins blocks hashed with sha2-256 only: it cannot tell the bytes of such a block from forged ones",
        cid.hash().code()
    )))
}

/// A failed ask for one block of a pin, and whether asking again may mend it.
pub(super) struct PinFetchFailure {
    pub(super) error: GatewayError,
    pub(super) may_arrive_later: bool,
}

/// One ask for one block. Through a fetching provider the failure keeps its class: no provider
/// yet, a timeout, a peer that failed or sent wrong bytes may come right when asked again; a
/// failure of this node (its store, a URL, a closed limiter) cannot, and answers 500 at once.
/// A node that fetches nothing (a bare store) has nowhere to ask again.
async fn fetch_block_once(
    provider: &dyn BlockProvider,
    partition: BlockPartition,
    cid: &Cid,
) -> Result<Vec<u8>, PinFetchFailure> {
    if let Some(fetching) = provider.as_any().downcast_ref::<FetchingBlockProvider>() {
        return fetching
            .scoped(partition)
            .fetch_verified_block(cid)
            .await
            .map(|block| block.into_parts().1)
            .map_err(|err| {
                let may_arrive_later = err.kind().may_arrive_later();
                let cannot_check = matches!(err, RetrievalError::Core(CoreError::UnsupportedHash(_)));
                let error = if may_arrive_later || cannot_check {
                    raw_block_fetch_error(err)
                } else {
                    GatewayError::Internal(format!("the node could not fetch block {cid}: {err}"))
                };
                PinFetchFailure {
                    error,
                    may_arrive_later,
                }
            });
    }
    let answer_by = tokio::time::Instant::now() + RAW_BLOCK_ANSWER_WITHIN;
    fetch_raw_block(provider, partition, cid, answer_by)
        .await
        .map_err(|error| PinFetchFailure {
            error,
            may_arrive_later: false,
        })
}

/// One block of a pin: asked for again, with a growing wait, while it does not
/// arrive; the other blocks of the pin go on meanwhile. Only the pin's own
/// timeout or stall window ends it, or a failure that asking again cannot mend.
async fn fetch_block_for_pin(
    provider: &dyn BlockProvider,
    partition: BlockPartition,
    cid: &Cid,
    progress: &PinProgress,
) -> Result<Vec<u8>, GatewayError> {
    ask_until_it_arrives(cid, progress, || {
        fetch_block_once(provider, partition.clone(), cid)
    })
    .await
}

/// The retry loop of `fetch_block_for_pin`, over whatever asks once.
pub(super) async fn ask_until_it_arrives<F, Fut>(
    cid: &Cid,
    progress: &PinProgress,
    mut ask: F,
) -> Result<Vec<u8>, GatewayError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>, PinFetchFailure>>,
{
    progress.asking(cid);
    let mut wait = PIN_RETRY_FIRST;
    loop {
        match ask().await {
            Ok(data) => {
                progress.landed(cid);
                return Ok(data);
            }
            Err(failed) if !failed.may_arrive_later => return Err(failed.error),
            Err(failed) => {
                progress.failed(cid, &failed.error);
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(PIN_RETRY_LONGEST);
            }
        }
    }
}

/// Fetches every block of the DAG under `root` into the partition, `PIN_FETCH_CONCURRENCY` at
/// a time from one queue that takes each block's children as the block arrives, so one stuck
/// block holds back only its own subtree. Refuses as soon as the blocks not yet pinned would
/// pass `cap`.
async fn collect_dag(
    state: &GatewayState,
    store: &SqliteBlockStore,
    partition: BlockPartition,
    root: Cid,
    cap: u64,
    budget: u64,
    progress: &PinProgress,
) -> Result<CollectedDag, GatewayError> {
    let already_pinned = store.pinned_bytes().map_err(store_error)?;
    let already_pinned_everywhere = store.pinned_bytes_total().map_err(store_error)?;
    let mut retention = Retention {
        store: store.clone(),
        held: Vec::new(),
    };
    let mut seen = HashSet::from([root]);
    let mut cids = Vec::new();
    let mut queue = VecDeque::from([root]);
    let mut in_flight = FuturesUnordered::new();
    let mut new_bytes = 0u64;
    loop {
        while in_flight.len() < PIN_FETCH_CONCURRENCY {
            let Some(cid) = queue.pop_front() else {
                break;
            };
            let provider = state.provider.clone();
            let partition = partition.clone();
            in_flight.push(async move {
                fetch_block_for_pin(provider.as_ref(), partition, &cid, progress)
                    .await
                    .map(|data| (cid, data))
            });
        }
        let Some(fetched) = in_flight.next().await else {
            break;
        };
        let (cid, data) = fetched?;
        retention.hold(cid)?;
        let links = block_links(&cid, &data).map_err(|err| match err {
            UnixfsError::UnsupportedCodec(codec) => GatewayError::BadRequest(format!(
                "{cid} uses codec {codec:#x}; only raw and dag-pb blocks can be pinned"
            )),
            err => GatewayError::BadRequest(format!("{cid} is not a readable dag-pb node: {err}")),
        })?;
        for link in &links {
            refuse_unverifiable_hash(link)?;
        }
        if !store.is_pinned(&cid).map_err(store_error)? {
            new_bytes += data.len() as u64;
            if already_pinned + new_bytes > cap {
                return Err(pin_cap_error(already_pinned + new_bytes, cap));
            }
            if already_pinned_everywhere + new_bytes > budget {
                return Err(pin_budget_error(
                    already_pinned_everywhere + new_bytes,
                    budget,
                ));
            }
        }
        cids.push(cid);
        queue.extend(links.into_iter().filter(|link| seen.insert(*link)));
    }
    Ok(CollectedDag { cids, retention })
}

/// Blocks held against eviction while a pin is being made; released on drop,
/// so a failed or abandoned pin leaves them as plain cache.
struct Retention {
    store: SqliteBlockStore,
    held: Vec<Cid>,
}

impl Retention {
    fn hold(&mut self, cid: Cid) -> Result<(), GatewayError> {
        self.store
            .retain_block(&cid)
            .map_err(|err| GatewayError::Internal(err.to_string()))?;
        self.held.push(cid);
        Ok(())
    }
}

impl Drop for Retention {
    fn drop(&mut self) {
        for cid in self.held.drain(..) {
            self.store.release_block(&cid);
        }
    }
}

/// These routes always name their partition: with none there is nowhere to
/// keep anything.
fn required_partition(headers: &HeaderMap) -> Result<BlockPartition, GatewayError> {
    if !headers.contains_key(X_ORIVON_PARTITION) {
        return Err(GatewayError::BadRequest(
            "x-orivon-partition is required".into(),
        ));
    }
    partition_from_headers(headers)
}

/// The node's own store, confined to `partition`.
fn partition_store(
    provider: &dyn BlockProvider,
    partition: BlockPartition,
) -> Result<SqliteBlockStore, GatewayError> {
    if let Some(fetching) = provider.as_any().downcast_ref::<FetchingBlockProvider>() {
        return Ok(fetching.block_store().scoped(partition));
    }
    if let Some(store) = provider.as_any().downcast_ref::<SqliteBlockStore>() {
        return Ok(store.scoped(partition));
    }
    Err(GatewayError::Internal(
        "this node's block provider keeps no blocks".into(),
    ))
}

async fn request_permit(
    state: &GatewayState,
) -> Result<tokio::sync::OwnedSemaphorePermit, GatewayError> {
    let request_id = NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
    acquire_gateway_request_permit(
        state.request_limiter.clone(),
        state.request_queue_timeout,
        request_id,
    )
    .await
    .ok_or(GatewayError::Busy)
}

fn store_error(err: StoreError) -> GatewayError {
    GatewayError::Internal(err.to_string())
}

/// What every partition's pins together may hold: half the store, so blocks
/// being fetched or added always have room beside them and are never evicted
/// as they arrive.
fn pin_budget(store: &SqliteBlockStore) -> u64 {
    store.max_bytes() / 2
}

fn pin_budget_error(would_keep: u64, budget: u64) -> GatewayError {
    GatewayError::InsufficientStorage(format!(
        "pinning would keep {would_keep} bytes across all partitions, over the budget of {budget}"
    ))
}

fn add_budget_error(would_keep: u64, budget: u64) -> GatewayError {
    GatewayError::InsufficientStorage(format!(
        "the file and the pins would take {would_keep} bytes of the store, over the budget of {budget}"
    ))
}

fn pin_cap_error(would_keep: u64, cap: u64) -> GatewayError {
    GatewayError::InsufficientStorage(format!(
        "pinning would keep {would_keep} bytes in this partition, over the cap of {cap}"
    ))
}

fn json_response(status: StatusCode, body: String) -> Response {
    let len = body.len();
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(CONTENT_LENGTH, HeaderValue::from(len));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    response
}
