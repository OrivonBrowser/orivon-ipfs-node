use cid::Cid;
use orivon_ipfs_core::{
    block_data_range, encode_car_v1, parse_car_v1, verify_block, Block, BlockProvider, CarBlock,
    CoreError, Result as CoreResult,
};
use parking_lot::Mutex;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Cursor;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;

mod batch;
mod keys;
mod publish;

use batch::{Db, BATCH_DIRTY_KIB};
pub use batch::{BATCH_MAX_AGE, BATCH_MAX_BYTES, BATCH_QUIET};
pub use keys::{KeyMode, KeySecret, KeySecretError, KeyVault};
pub use publish::{IpnsKeyRow, LegacyKeys, ProvidedRoot, StoredIpnsRecord};

const DEFAULT_CACHE_BYTES: u64 = 256 * 1024 * 1024;
const DEFAULT_HOT_CACHE_BYTES: u64 = 16 * 1024 * 1024;
const HOT_CACHE_TOUCH_INTERVAL: Duration = Duration::from_secs(30);
const MAX_NAME_CACHE_RECORDS: i64 = 128;
/// Bumped whenever the layout of the cached rows changes. A database with
/// another version is only a cache: its tables are dropped and recreated.
const SCHEMA_VERSION: &str = "2";
/// The longest a provider list is kept, and the longest the answer that there
/// is none. A row that expires further ahead than this was written by a clock
/// that has since been set back, and counts as expired.
pub const PROVIDER_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
pub const PROVIDER_NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(30);
const MAX_PARTITION_KEY_LEN: usize = 128;

/// The tables whose rows carry an `expires_at`: what a lookup or a resolution is worth until.
const EXPIRING_TABLES: [&str; 2] = ["provider_cache", "name_cache"];

/// A pass that finds the store over its limit evicts until the store is this much under it, not
/// only back to it: the next puts find room, so a pass runs once per margin of new blocks and not
/// once per block. The price is that a store holds up to that much less than its limit. The margin
/// is 1/32 of the limit, and no more than 16 MiB, so that a large limit does not empty a large
/// part of the cache at once.
const EVICTION_MARGIN_FRACTION: u64 = 32;
const EVICTION_MARGIN_MAX_BYTES: u64 = 16 * 1024 * 1024;

fn eviction_margin(limit: u64) -> u64 {
    (limit / EVICTION_MARGIN_FRACTION).min(EVICTION_MARGIN_MAX_BYTES)
}

/// The blocks an eviction pass may take, oldest first, in one cursor. A block of a pin is kept. Equal
/// access times fall to the order the rows were written (the row id), which the index of access times
/// already holds: a sort of every row of one second would have to read all of them before the first.
const OLDEST_UNPINNED_SQL: &str = r#"
    SELECT cid, size FROM blocks
    WHERE NOT EXISTS (SELECT 1 FROM pin_blocks WHERE pin_blocks.cid = blocks.cid)
    ORDER BY last_accessed_at ASC, rowid ASC
"#;

/// Whose blocks a store handle reads and writes. Every block row is keyed by
/// (partition, cid), so a block kept for one partition is invisible to every
/// other one. The size cap stays global.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum BlockPartition {
    /// The single partition of a library user or a test that has none. Rows
    /// keep the bare CID as their key.
    Shared,
    /// An opaque key chosen by the caller: 1 to 128 characters of
    /// `[A-Za-z0-9_-]` (see `BlockPartition::keyed`).
    Keyed(Arc<str>),
    /// Nothing is read and nothing is kept: a read always misses and a write
    /// verifies the block and drops it.
    Discard,
}

impl BlockPartition {
    /// `None` when `key` is not 1 to 128 characters of `[A-Za-z0-9_-]`.
    pub fn keyed(key: &str) -> Option<Self> {
        let valid = !key.is_empty()
            && key.len() <= MAX_PARTITION_KEY_LEN
            && key
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');
        valid.then(|| Self::Keyed(Arc::from(key)))
    }

    fn key_prefix(&self) -> Vec<u8> {
        match self {
            // A v1 CID key starts with 0x01 and a keyed prefix with 'P', and
            // a partition key holds no 0x00, so the three never collide.
            Self::Keyed(key) => {
                let mut prefix = Vec::with_capacity(key.len() + 2);
                prefix.push(b'P');
                prefix.extend_from_slice(key.as_bytes());
                prefix.push(0);
                prefix
            }
            Self::Shared | Self::Discard => Vec::new(),
        }
    }
}

/// How a process holds `blocks.db`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Locking {
    /// SQLite's default: the file is locked while a statement runs, so that another process may use it.
    Shared,
    /// This process is the file's only user: it is locked once, for as long as the connection lives.
    Exclusive,
}

impl Locking {
    /// The build for WASI has one process, and a file layer that locks with a directory and looks for a
    /// journal and a log on every statement: about nine path calls a statement through a host's broker.
    /// Other builds keep the default, which lets a second process (the CLI beside a running node) read.
    pub(crate) const fn of_this_build() -> Self {
        if cfg!(target_os = "wasi") {
            Self::Exclusive
        } else {
            Self::Shared
        }
    }
}

/// How long an exclusive open waits for a lock another process holds. The holder never lets go before
/// it ends, so a longer wait only delays the refusal.
const EXCLUSIVE_LOCK_WAIT: Duration = Duration::from_secs(1);

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("core: {0}")]
    Core(#[from] CoreError),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("pins need a partition: a discarding handle keeps nothing")]
    PinWithoutPartition,
    #[error("block to pin is not in the store: {0}")]
    PinBlockMissing(Cid),
    #[error("pinning would keep {would_keep} bytes in this partition, over the cap of {cap}")]
    PinCapExceeded { would_keep: u64, cap: u64 },
    #[error("pinning would keep {would_keep} bytes across all partitions, over the budget of {budget}")]
    PinBudgetExceeded { would_keep: u64, budget: u64 },
    #[error("{0} is not the root of one of this partition's pins")]
    NotPinned(Cid),
    #[error("a partition may hold {max} {what} at most")]
    PublishCap { what: &'static str, max: usize },
    #[error("a key scope may hold {max} IPNS keys at most")]
    KeyCap { max: usize },
    #[error("this scope holds no IPNS key named {0:?}")]
    NoSuchKey(String),
    #[error("the keys are sealed by another secret")]
    KeysLocked,
    #[error("a kept key does not open")]
    KeyUnreadable,
    #[error("keys: {0}")]
    Keys(String),
    /// Another process holds the database, or a node that was killed left its lock behind.
    #[error("the block store {path} is in use: another node holds it, or a node that was killed left its lock directory {path}.lock behind (safe to delete when no node of this store runs)")]
    Locked { path: String },
}

pub type Result<T> = std::result::Result<T, StoreError>;

#[derive(Clone)]
pub struct SqliteBlockStore {
    conn: Arc<Mutex<Db>>,
    /// Counts the batches that failed to commit; shared with `conn` and `hot` (see `Db`).
    commit_failures: Arc<AtomicU64>,
    max_bytes: u64,
    /// How far under `max_bytes` an eviction pass that a put starts leaves the store.
    eviction_margin: u64,
    hot: Arc<Mutex<VerifiedHotCache>>,
    retained: Arc<Mutex<HashMap<Vec<u8>, usize>>>,
    partition: BlockPartition,
    /// The keys of the node. Not in the cache database: a cache that is cleared keeps them.
    keys: KeyVault,
}

/// One pin: the root it was made for and what it keeps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinSummary {
    pub root: Cid,
    /// Distinct blocks of the pinned DAG.
    pub blocks: u64,
    /// Their total size.
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedProviderRecord {
    pub id: Option<String>,
    pub addrs: Vec<String>,
}

/// What a database of another version drops: it is only a cache, and `CREATE_TABLES` makes the tables again.
const DROP_OLD_TABLES: &str = r#"
    DROP TABLE IF EXISTS blocks;
    DROP TABLE IF EXISTS provider_cache;
    DROP TABLE IF EXISTS name_cache;
    DROP TABLE IF EXISTS pin_blocks;
    DROP TABLE IF EXISTS pins;
"#;

/// Every table and index of the cache, each made only when it is missing. `publish::create_tables`
/// adds the table of what a partition provides.
const CREATE_TABLES: &str = r#"
    -- Who is set aside is kept in memory; an older build's rows are dropped.
    DROP TABLE IF EXISTS bad_providers;
    DROP TABLE IF EXISTS misbehaving_providers;
    CREATE TABLE IF NOT EXISTS metadata (
        key TEXT PRIMARY KEY NOT NULL,
        value TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS blocks (
        cid BLOB PRIMARY KEY NOT NULL,
        codec INTEGER NOT NULL,
        size INTEGER NOT NULL,
        data BLOB NOT NULL,
        inserted_at INTEGER NOT NULL,
        last_accessed_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS blocks_last_accessed
        ON blocks(last_accessed_at);
    -- The one sum of sizes a run needs reads this index, not the rows (which hold the blocks).
    CREATE INDEX IF NOT EXISTS blocks_size ON blocks(size);
    -- A cache row is deleted when it is read after it expired, so a row nobody reads again stays;
    -- the indexes of `expires_at` let `sweep_expired` find those without reading the tables.
    CREATE TABLE IF NOT EXISTS provider_cache (
        cid BLOB PRIMARY KEY NOT NULL,
        providers_json TEXT NOT NULL,
        expires_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS provider_cache_expires_at ON provider_cache(expires_at);
    CREATE TABLE IF NOT EXISTS name_cache (
        name TEXT PRIMARY KEY NOT NULL,
        resolved_target TEXT NOT NULL,
        expires_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS name_cache_updated_at
        ON name_cache(updated_at);
    CREATE INDEX IF NOT EXISTS name_cache_expires_at ON name_cache(expires_at);
    CREATE TABLE IF NOT EXISTS pins (
        partition TEXT NOT NULL,
        root BLOB NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (partition, root)
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS pin_blocks (
        partition TEXT NOT NULL,
        root BLOB NOT NULL,
        cid BLOB NOT NULL,
        PRIMARY KEY (partition, root, cid)
    ) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS pin_blocks_cid ON pin_blocks(cid);
"#;

/// The schema version the database says it has; `None` when it has no `metadata` table or no row.
fn stored_version(conn: &Connection) -> rusqlite::Result<Option<String>> {
    let has_metadata: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'metadata')",
        [],
        |row| row.get(0),
    )?;
    if !has_metadata {
        return Ok(None);
    }
    conn.query_row(
        "SELECT value FROM metadata WHERE key = 'schema_version'",
        [],
        |row| row.get(0),
    )
    .optional()
}

impl SqliteBlockStore {
    pub fn open(path: impl AsRef<Path>, max_bytes: u64) -> Result<Self> {
        Self::open_with(path, max_bytes, Locking::of_this_build(), None)
    }

    /// `open` with the way the file is held and the SQLite file layer named. `vfs` is `None` for the
    /// build's own; a test names `unix-dotfile`, the one the build for WASI has, to see its files.
    pub(crate) fn open_with(
        path: impl AsRef<Path>,
        max_bytes: u64,
        locking: Locking,
        vfs: Option<&str>,
    ) -> Result<Self> {
        let path = path.as_ref();
        let store = Self::connect(path, max_bytes, locking, vfs)?;
        store.init(locking).map_err(|err| match err {
            StoreError::Sqlite(rusqlite::Error::SqliteFailure(failure, _))
                if matches!(
                    failure.code,
                    rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                ) =>
            {
                StoreError::Locked {
                    path: path.display().to_string(),
                }
            }
            other => other,
        })?;
        let journal = store
            .conn
            .lock()
            .read()
            .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
            .unwrap_or_default();
        tracing::debug!(path = %path.display(), ?locking, %journal, "block store opened");
        Ok(store)
    }

    /// The connection to the file and the handle around it, with no schema yet: `open_with` runs
    /// `init` next, and a test that counts what `init` commits installs its hook in between.
    fn connect(path: &Path, max_bytes: u64, locking: Locking, vfs: Option<&str>) -> Result<Self> {
        let conn = match vfs {
            Some(vfs) => Connection::open_with_flags_and_vfs(path, OpenFlags::default(), vfs)?,
            None => Connection::open(path)?,
        };
        if locking == Locking::Exclusive {
            conn.busy_timeout(EXCLUSIVE_LOCK_WAIT)?;
        }
        let max_bytes = if max_bytes == 0 {
            DEFAULT_CACHE_BYTES
        } else {
            max_bytes
        };
        let commit_failures = Arc::new(AtomicU64::new(0));
        let hot_cache = VerifiedHotCache::new(hot_cache_bytes(max_bytes), commit_failures.clone());
        Ok(Self {
            conn: Arc::new(Mutex::new(Db::new(
                conn,
                locking == Locking::Exclusive,
                locking == Locking::Shared,
                commit_failures.clone(),
            ))),
            commit_failures,
            max_bytes,
            eviction_margin: eviction_margin(max_bytes),
            hot: Arc::new(Mutex::new(hot_cache)),
            retained: Arc::new(Mutex::new(HashMap::new())),
            partition: BlockPartition::Shared,
            keys: KeyVault::memory(),
        })
    }

    pub fn in_memory(max_bytes: u64) -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let max_bytes = if max_bytes == 0 {
            DEFAULT_CACHE_BYTES
        } else {
            max_bytes
        };
        let commit_failures = Arc::new(AtomicU64::new(0));
        let hot_cache = VerifiedHotCache::new(hot_cache_bytes(max_bytes), commit_failures.clone());
        let store = Self {
            conn: Arc::new(Mutex::new(Db::new(
                conn,
                false,
                false,
                commit_failures.clone(),
            ))),
            commit_failures,
            max_bytes,
            eviction_margin: eviction_margin(max_bytes),
            hot: Arc::new(Mutex::new(hot_cache)),
            retained: Arc::new(Mutex::new(HashMap::new())),
            partition: BlockPartition::Shared,
            keys: KeyVault::memory(),
        };
        store.init(Locking::Shared)?;
        Ok(store)
    }

    /// The same store with its keys kept in `keys`. Handles made from it by `scoped` share them.
    pub fn with_keys(mut self, keys: KeyVault) -> Self {
        self.keys = keys;
        self
    }

    /// The keys of the node: its identity and the IPNS keys of each scope.
    pub fn keys(&self) -> &KeyVault {
        &self.keys
    }

    /// A handle on the same database and caches that reads and writes blocks
    /// for `partition` only. Provider and name rows stay shared.
    pub fn scoped(&self, partition: BlockPartition) -> Self {
        Self {
            partition,
            ..self.clone()
        }
    }

    pub fn partition(&self) -> &BlockPartition {
        &self.partition
    }

    fn row_key(&self, cid: &Cid) -> Vec<u8> {
        let mut key = self.partition.key_prefix();
        key.extend_from_slice(&block_key(cid));
        key
    }

    fn init(&self, locking: Locking) -> Result<()> {
        // Held exclusively, the lock is taken by the first statement and kept until the connection
        // closes, so a statement makes no path call of its own. The journal stays a rollback journal,
        // not a write-ahead log: a file in WAL mode cannot be opened by an earlier build on WASI (no
        // shared memory), and a store has to stay readable by the build a host pinned before this one.
        // Held exclusively SQLite keeps the journal open and zeroes its header at each commit instead
        // of deleting it, so DELETE would leave the pages of earlier states in a file that outlives a
        // kill; TRUNCATE empties it, and syncs least of the modes that keep it (104 against 155 per 50
        // writes, measured).
        // Held exclusively a batch is one transaction that the commit alone writes to the file, so the
        // page cache may keep that many dirty pages before it spills (see `BATCH_DIRTY_KIB`).
        let (locking_mode, journal_mode, cache_spill) = match locking {
            Locking::Exclusive => (
                "PRAGMA locking_mode = EXCLUSIVE;",
                "PRAGMA journal_mode = TRUNCATE;",
                format!("PRAGMA cache_spill = -{BATCH_DIRTY_KIB};"),
            ),
            Locking::Shared => ("", "PRAGMA journal_mode = WAL;", String::new()),
        };
        // The modes cannot change inside a transaction, so they come first and apart.
        let mut db = self.conn.lock();
        db.write()?.execute_batch(&format!(
            "{locking_mode} {journal_mode} {cache_spill} PRAGMA synchronous = NORMAL;"
        ))?;
        // The schema is one transaction, not a commit for each statement: a commit syncs the disk
        // twice. The write lock is taken first, so that a node opening the same file waits instead of
        // racing the version check.
        let tx = db
            .write()?
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let cookie = |tx: &Connection| -> rusqlite::Result<i64> {
            tx.query_row("PRAGMA schema_version", [], |row| row.get(0))
        };
        let cookie_before = cookie(&tx)?;
        let current = stored_version(&tx)?.as_deref() == Some(SCHEMA_VERSION);
        if !current {
            tx.execute_batch(DROP_OLD_TABLES)?;
        }
        tx.execute_batch(CREATE_TABLES)?;
        publish::create_tables(&tx)?;
        if !current {
            tx.execute(
                "INSERT INTO metadata(key, value) VALUES ('schema_version', ?1)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![SCHEMA_VERSION],
            )?;
        }
        // A store that is complete and at this version made no change (every statement above is
        // `IF EXISTS` or `IF NOT EXISTS`, and the schema's cookie moves with each one that did something): there
        // is nothing to commit, and the file is left as it was.
        if current && cookie(&tx)? == cookie_before {
            tx.rollback()?;
        } else {
            tx.commit()?;
        }
        Ok(())
    }

    pub fn put_block(&self, cid: &Cid, data: &[u8]) -> Result<()> {
        verify_block(cid, data)?;
        if self.partition == BlockPartition::Discard {
            return Ok(());
        }
        let cid_bytes = self.row_key(cid);
        let now = now_secs();
        let generation = self.generation();
        self.joined(Some(data.len()), |conn| {
            // The row the put replaces, if the store holds the block: it adds nothing to the total.
            let held: Option<i64> = conn
                .query_row(
                    "SELECT size FROM blocks WHERE cid = ?1",
                    params![&cid_bytes],
                    |row| row.get(0),
                )
                .optional()?;
            conn.execute(
                r#"
                INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?5)
                ON CONFLICT(cid) DO UPDATE SET
                    codec = excluded.codec,
                    size = excluded.size,
                    data = excluded.data,
                    last_accessed_at = excluded.last_accessed_at
                "#,
                params![
                    &cid_bytes,
                    cid.codec() as i64,
                    data.len() as i64,
                    data,
                    now as i64
                ],
            )?;
            Ok(((), data.len() as i64 - held.unwrap_or(0)))
        })?;
        let inserted_block_evicted = self.evict_if_needed_tracking(&cid_bytes)?;
        if inserted_block_evicted {
            self.hot.lock().remove(&cid_bytes);
        } else {
            self.hot
                .lock()
                .put_verified(cid_bytes, data.to_vec(), now, generation);
        }
        Ok(())
    }

    pub fn put(&self, block: &Block) -> Result<()> {
        self.put_block(block.cid(), block.data())
    }

    pub fn get(&self, cid: &Cid) -> Result<Option<Block>> {
        if self.partition == BlockPartition::Discard {
            return Ok(None);
        }
        let cid_bytes = self.row_key(cid);
        let now = now_secs();
        let generation = self.generation();
        if let Some(hit) = self.hot.lock().get_verified(&cid_bytes, now) {
            if hit.touch_persistent {
                self.touch_at(cid, now)?;
            }
            return Ok(Some(Block::unchecked(*cid, hit.data)));
        }

        let row = self
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT data FROM blocks WHERE cid = ?1",
                params![cid_bytes],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;

        match row {
            Some(data) => {
                verify_block(cid, &data)?;
                self.touch_at(cid, now)?;
                self.hot
                    .lock()
                    .put_verified(cid_bytes, data.clone(), now, generation);
                Ok(Some(Block::unchecked(*cid, data)))
            }
            None => Ok(None),
        }
    }

    pub fn get_range(&self, cid: &Cid, start: u64, end: u64) -> Result<Option<Vec<u8>>> {
        if self.partition == BlockPartition::Discard {
            return Ok(None);
        }
        let cid_bytes = self.row_key(cid);
        let now = now_secs();
        let generation = self.generation();
        if let Some(hit) = self
            .hot
            .lock()
            .get_verified_range(&cid_bytes, now, start, end)
        {
            if hit.touch_persistent {
                self.touch_at(cid, now)?;
            }
            return Ok(Some(hit.data));
        }

        let row = self
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT data FROM blocks WHERE cid = ?1",
                params![&cid_bytes],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;

        match row {
            Some(data) => {
                verify_block(cid, &data)?;
                self.touch_at(cid, now)?;
                let range = block_data_range(&data, start, end);
                self.hot
                    .lock()
                    .put_verified(cid_bytes, data, now, generation);
                Ok(Some(range))
            }
            None => Ok(None),
        }
    }

    pub fn import_car(&self, bytes: &[u8]) -> Result<Vec<Cid>> {
        let car = parse_car_v1(bytes)?;
        let mut imported = Vec::with_capacity(car.blocks.len());
        for block in car.blocks {
            self.put_block(&block.cid, &block.data)?;
            imported.push(block.cid);
        }
        // What the person gave is not fetched again: it is on disk before this returns.
        self.flush()?;
        Ok(imported)
    }

    pub fn export_car(&self) -> Result<Vec<u8>> {
        let db = self.conn.lock();
        let conn = db.read();
        let mut stmt = conn.prepare("SELECT cid, data FROM blocks ORDER BY inserted_at ASC")?;
        let blocks = stmt
            .query_map([], |row| {
                let cid_bytes = row.get::<_, Vec<u8>>(0)?;
                let data = row.get::<_, Vec<u8>>(1)?;
                Ok((cid_bytes, data))
            })?
            .map(|row| {
                let (cid_bytes, data) = row?;
                let cid_bytes = match cid_bytes.first() {
                    Some(b'P') => cid_bytes
                        .iter()
                        .position(|byte| *byte == 0)
                        .map(|end| cid_bytes[end + 1..].to_vec())
                        .unwrap_or(cid_bytes),
                    _ => cid_bytes,
                };
                let cid = Cid::read_bytes(&mut Cursor::new(cid_bytes))
                    .map_err(|err| CoreError::InvalidCid(err.to_string()))?;
                Ok(CarBlock { cid, data })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(encode_car_v1(&blocks))
    }

    pub fn put_provider_records(
        &self,
        cid: &Cid,
        providers: &[CachedProviderRecord],
        ttl: Duration,
    ) -> Result<()> {
        let kept = ttl.min(provider_cache_longest(providers));
        let expires_at = now_secs().saturating_add(kept.as_secs());
        let providers_json = serde_json::to_string(providers)?;
        self.joined(None, |conn| {
            conn.execute(
                r#"
                INSERT INTO provider_cache(cid, providers_json, expires_at)
                VALUES (?1, ?2, ?3)
                ON CONFLICT(cid) DO UPDATE SET
                    providers_json = excluded.providers_json,
                    expires_at = excluded.expires_at
                "#,
                params![provider_cache_key(cid), providers_json, expires_at as i64],
            )?;
            Ok(((), 0))
        })
    }

    pub fn get_provider_records(&self, cid: &Cid) -> Result<Option<Vec<CachedProviderRecord>>> {
        let cid_bytes = provider_cache_key(cid);
        let row = self
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT providers_json, expires_at FROM provider_cache WHERE cid = ?1",
                params![cid_bytes],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;

        let Some((providers_json, expires_at)) = row else {
            return Ok(None);
        };
        let providers: Vec<CachedProviderRecord> = serde_json::from_str(&providers_json)?;
        let now = now_secs() as i64;
        let latest = now.saturating_add(provider_cache_longest(&providers).as_secs() as i64);
        if expires_at <= now || expires_at > latest {
            self.joined(None, |conn| {
                let gone = conn.execute(
                    "DELETE FROM provider_cache WHERE cid = ?1",
                    params![provider_cache_key(cid)],
                )?;
                Ok((gone, 0))
            })?;
            return Ok(None);
        }
        Ok(Some(providers))
    }

    pub fn put_name_record(&self, name: &str, resolved_target: &str, ttl: Duration) -> Result<()> {
        if ttl.is_zero() {
            return Ok(());
        }
        let now = now_secs();
        let expires_at = now.saturating_add(ttl.as_secs());
        self.joined(None, |conn| {
            conn.execute(
                r#"
                INSERT INTO name_cache(name, resolved_target, expires_at, updated_at)
                VALUES (?1, ?2, ?3, ?4)
                ON CONFLICT(name) DO UPDATE SET
                    resolved_target = excluded.resolved_target,
                    expires_at = excluded.expires_at,
                    updated_at = excluded.updated_at
                "#,
                params![name, resolved_target, expires_at as i64, now as i64],
            )?;
            prune_name_cache(conn, now as i64)?;
            Ok(((), 0))
        })
    }

    pub fn get_name_record(&self, name: &str) -> Result<Option<String>> {
        let row = self
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT resolved_target, expires_at, updated_at FROM name_cache WHERE name = ?1",
                params![name],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?;

        let Some((resolved_target, expires_at, updated_at)) = row else {
            return Ok(None);
        };
        // A row written later than now is from a clock since set back, and
        // would outlive its own lifetime.
        let now = now_secs() as i64;
        if expires_at <= now || updated_at > now {
            self.joined(None, |conn| {
                let gone = conn.execute("DELETE FROM name_cache WHERE name = ?1", params![name])?;
                Ok((gone, 0))
            })?;
            return Ok(None);
        }
        Ok(Some(resolved_target))
    }

    /// The pin tables' key for this handle's partition; `None` for a discarding handle.
    fn pin_partition(&self) -> Option<String> {
        match &self.partition {
            BlockPartition::Shared => Some(String::new()),
            BlockPartition::Keyed(key) => Some(key.to_string()),
            BlockPartition::Discard => None,
        }
    }

    /// Keeps every block of `cids` out of eviction for as long as the pin
    /// lasts, under the name `root`. Pinning a root again replaces its block
    /// set. The blocks must already be stored in this partition. Fails, and
    /// changes nothing, when the partition's pinned blocks (each counted once,
    /// however many pins hold it) would exceed `cap_bytes`.
    pub fn pin(&self, root: &Cid, cids: &[Cid], cap_bytes: u64) -> Result<PinSummary> {
        self.pin_within(root, cids, cap_bytes, u64::MAX)
    }

    /// `pin`, and also fails, changing nothing, when the pinned blocks of every
    /// partition together would exceed `budget_bytes`.
    pub fn pin_within(
        &self,
        root: &Cid,
        cids: &[Cid],
        cap_bytes: u64,
        budget_bytes: u64,
    ) -> Result<PinSummary> {
        let partition = self.pin_partition().ok_or(StoreError::PinWithoutPartition)?;
        let root_key = block_key(root);
        let mut db = self.conn.lock();
        // The batch commits first, so the pin and every block it names are on disk at return.
        let tx = db.write()?.transaction()?;
        tx.execute(
            "DELETE FROM pin_blocks WHERE partition = ?1 AND root = ?2",
            params![&partition, &root_key],
        )?;
        tx.execute(
            "INSERT INTO pins(partition, root, created_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(partition, root) DO UPDATE SET created_at = excluded.created_at",
            params![&partition, &root_key, now_secs() as i64],
        )?;
        for cid in cids {
            let key = self.row_key(cid);
            let stored = tx
                .query_row("SELECT 1 FROM blocks WHERE cid = ?1", params![&key], |_| Ok(()))
                .optional()?;
            if stored.is_none() {
                return Err(StoreError::PinBlockMissing(*cid));
            }
            tx.execute(
                "INSERT OR IGNORE INTO pin_blocks(partition, root, cid) VALUES (?1, ?2, ?3)",
                params![&partition, &root_key, &key],
            )?;
        }
        let would_keep = pinned_bytes_in(&tx, &partition)?;
        if would_keep > cap_bytes {
            return Err(StoreError::PinCapExceeded {
                would_keep,
                cap: cap_bytes,
            });
        }
        let would_keep_total = pinned_bytes_total_in(&tx)?;
        if would_keep_total > budget_bytes {
            return Err(StoreError::PinBudgetExceeded {
                would_keep: would_keep_total,
                budget: budget_bytes,
            });
        }
        let summary = pin_summary(&tx, &partition, &root_key, root)?;
        tx.commit()?;
        Ok(summary)
    }

    /// Drops a pin; its blocks stay as ordinary cache and can be evicted
    /// unless another pin holds them. `false` when there was no such pin.
    pub fn unpin(&self, root: &Cid) -> Result<bool> {
        let partition = self.pin_partition().ok_or(StoreError::PinWithoutPartition)?;
        let root_key = block_key(root);
        let mut db = self.conn.lock();
        let tx = db.write()?.transaction()?;
        tx.execute(
            "DELETE FROM pin_blocks WHERE partition = ?1 AND root = ?2",
            params![&partition, &root_key],
        )?;
        let removed = tx.execute(
            "DELETE FROM pins WHERE partition = ?1 AND root = ?2",
            params![&partition, &root_key],
        )?;
        tx.commit()?;
        Ok(removed > 0)
    }

    /// The pins of this partition, oldest first.
    pub fn pins(&self) -> Result<Vec<PinSummary>> {
        let partition = self.pin_partition().ok_or(StoreError::PinWithoutPartition)?;
        let db = self.conn.lock();
        let conn = db.read();
        let mut stmt = conn.prepare(
            "SELECT root FROM pins WHERE partition = ?1 ORDER BY created_at ASC, root ASC",
        )?;
        let roots = stmt
            .query_map(params![&partition], |row| row.get::<_, Vec<u8>>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        roots
            .into_iter()
            .map(|root_key| {
                let root = Cid::try_from(root_key.as_slice())
                    .map_err(|err| CoreError::InvalidCid(err.to_string()))?;
                pin_summary(conn, &partition, &root_key, &root)
            })
            .collect()
    }

    /// Bytes held by this partition's pins, each block counted once.
    pub fn pinned_bytes(&self) -> Result<u64> {
        let partition = self.pin_partition().ok_or(StoreError::PinWithoutPartition)?;
        pinned_bytes_in(self.conn.lock().read(), &partition)
    }

    /// Bytes held by the pins of every partition, each block counted once.
    pub fn pinned_bytes_total(&self) -> Result<u64> {
        pinned_bytes_total_in(self.conn.lock().read())
    }

    /// The size this store trims its blocks to.
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    /// Whether the block is stored in this handle's partition.
    pub fn has_block(&self, cid: &Cid) -> Result<bool> {
        if self.partition == BlockPartition::Discard {
            return Ok(false);
        }
        let found = self
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT 1 FROM blocks WHERE cid = ?1",
                params![self.row_key(cid)],
                |_| Ok(()),
            )
            .optional()?;
        Ok(found.is_some())
    }

    /// Whether any pin of this partition holds the block.
    pub fn is_pinned(&self, cid: &Cid) -> Result<bool> {
        if self.pin_partition().is_none() {
            return Ok(false);
        }
        Ok(self
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT 1 FROM pin_blocks WHERE cid = ?1 LIMIT 1",
                params![self.row_key(cid)],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// The bytes the blocks hold, from the number the store keeps: no read of the table.
    pub fn total_bytes(&self) -> Result<u64> {
        self.conn.lock().blocks_bytes()
    }

    pub fn block_count(&self) -> Result<u64> {
        let count =
            self.conn
                .lock()
                .read()
                .query_row("SELECT COUNT(*) FROM blocks", [], |row| {
                    row.get::<_, i64>(0)
                })?;
        Ok(count.max(0) as u64)
    }

    pub fn clear(&self) -> Result<()> {
        {
            let mut db = self.conn.lock();
            db.write()?.execute("DELETE FROM pin_blocks", [])?;
            db.write()?.execute("DELETE FROM pins", [])?;
            // The kept size follows the statement that emptied `blocks`, whatever the later ones do.
            if let Err(err) = db.write()?.execute("DELETE FROM blocks", []) {
                db.forget_bytes();
                return Err(err.into());
            }
            db.blocks_emptied();
            let conn = db.write()?;
            conn.execute("DELETE FROM provider_cache", [])?;
            conn.execute("DELETE FROM name_cache", [])?;
        }
        self.hot.lock().clear();
        Ok(())
    }

    pub fn clear_provider_metadata(&self) -> Result<()> {
        let mut db = self.conn.lock();
        let conn = db.write()?;
        conn.execute("DELETE FROM provider_cache", [])?;
        conn.execute("DELETE FROM name_cache", [])?;
        Ok(())
    }

    pub fn trim_blocks_to(&self, max_bytes: u64) -> Result<()> {
        self.evict_until(max_bytes)
    }

    fn touch_at(&self, cid: &Cid, now: u64) -> Result<()> {
        self.joined(None, |conn| {
            let touched = conn.execute(
                "UPDATE blocks SET last_accessed_at = ?1 WHERE cid = ?2",
                params![now as i64, self.row_key(cid)],
            )?;
            Ok((touched, 0))
        })?;
        Ok(())
    }

    /// Runs `write`, a statement that joins the open batch (and opens one when none is): `put_block`
    /// (with the size of the block, as `block`), a touch, an eviction, a cache row, a sweep. `write` also
    /// returns by how many bytes it changed what `blocks` holds. Every other write goes through
    /// `Db::write`.
    fn joined<T>(
        &self,
        block: Option<usize>,
        write: impl FnOnce(&Connection) -> rusqlite::Result<(T, i64)>,
    ) -> Result<T> {
        self.conn.lock().run(block, write)
    }

    /// What the batch of fetched blocks has not yet committed is committed now. Commits nothing when
    /// no batch is open. A block the node fetched can be fetched again; what a person gave it cannot,
    /// so a route that stores that ends with this before it answers.
    pub fn flush(&self) -> Result<()> {
        self.conn.lock().commit()
    }

    /// Calls `opened` each time a batch opens, and once now when one is open. It runs under the
    /// store's lock and must not use the store. A host commits a batch that nothing else commits by
    /// calling `flush` once nothing waits for the node (`BATCH_QUIET` after its last answer), and in
    /// any case `BATCH_MAX_AGE` after the batch opened (see `batch_age`).
    pub fn on_batch_opened(&self, opened: Arc<dyn Fn() + Send + Sync>) {
        self.conn.lock().on_opened(opened);
    }

    /// How long the open batch has been open; `None` when none is.
    pub fn batch_age(&self) -> Option<Duration> {
        self.conn.lock().batch_age()
    }

    /// Deletes the cache rows (providers found for a CID, resolved names) that have expired and that nobody has read since: at most `limit` of each table,
    /// the oldest first, found by an index of `expires_at`. The deletes join the batch, so a host that
    /// calls this just before it commits the batch pays no sync for it. Returns how many rows went.
    pub fn sweep_expired(&self, limit: usize) -> Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        let now = now_secs() as i64;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.joined(None, |conn| {
            let mut gone = 0;
            for table in EXPIRING_TABLES {
                gone += conn
                    .prepare_cached(&format!(
                        "DELETE FROM {table} WHERE rowid IN
                         (SELECT rowid FROM {table} WHERE expires_at <= ?1 ORDER BY expires_at LIMIT ?2)"
                    ))?
                    .execute(params![now, limit])?;
            }
            Ok((gone, 0))
        })
    }

    /// Moves each time a batch fails to commit. A block read from the database or written to it
    /// is cached only if this has not moved since.
    fn generation(&self) -> u64 {
        self.commit_failures.load(Ordering::Acquire)
    }

    /// A put's eviction: when the store is over its limit, down to `eviction_margin` under it.
    fn evict_if_needed_tracking(&self, tracked_cid_bytes: &[u8]) -> Result<bool> {
        self.evict_pass(self.max_bytes, self.eviction_margin, tracked_cid_bytes)
    }

    /// Down to `max_bytes` and no further (a caller that names a size wants that size).
    fn evict_until(&self, max_bytes: u64) -> Result<()> {
        self.evict_pass(max_bytes, 0, &[]).map(|_| ())
    }

    /// When the store holds more than `max_bytes`, evicts its oldest blocks that no pin and no reader
    /// keeps until it holds `margin` bytes less than `max_bytes`, or until nothing more can go. One
    /// cursor walks the blocks in the order of their last access and yields the victims with their
    /// sizes, and the deletes run in the batch; a pass does not read the table for the store's size
    /// and does not start again for each block it takes. Returns whether the block named by
    /// `tracked_cid_bytes` was among those evicted, and forgets every victim in the hot cache.
    fn evict_pass(&self, max_bytes: u64, margin: u64, tracked_cid_bytes: &[u8]) -> Result<bool> {
        // The common put finds room: that is one comparison with the kept size, and no clone of
        // what readers hold.
        if self.conn.lock().blocks_bytes()? <= max_bytes {
            return Ok(false);
        }
        let retained = self.retained.lock().clone();
        let evicted = {
            let mut db = self.conn.lock();
            let total = db.blocks_bytes()?;
            if total <= max_bytes {
                return Ok(false);
            }
            // At least this many bytes have to go.
            let to_free = total - max_bytes.saturating_sub(margin);
            #[cfg(test)]
            {
                db.eviction_passes += 1;
                db.eviction_cursors += 1;
            }
            let mut victims: Vec<(Vec<u8>, u64)> = Vec::new();
            let mut freed = 0u64;
            {
                let mut stmt = db.read().prepare(OLDEST_UNPINNED_SQL)?;
                let mut rows = stmt.query([])?;
                while freed < to_free {
                    let Some(row) = rows.next()? else { break };
                    let cid_bytes = row.get::<_, Vec<u8>>(0)?;
                    if retained.contains_key(&cid_bytes) {
                        continue;
                    }
                    let size = row.get::<_, i64>(1)?.max(0) as u64;
                    freed += size;
                    victims.push((cid_bytes, size));
                }
            }
            if victims.is_empty() {
                return Ok(false);
            }
            db.run(None, |conn| {
                // Held shared nothing batches, and the deletes of a pass are one commit, not one each.
                let tx = if conn.is_autocommit() {
                    Some(conn.unchecked_transaction()?)
                } else {
                    None
                };
                let mut gone = Vec::with_capacity(victims.len());
                let mut removed = 0u64;
                {
                    let mut delete = conn.prepare_cached("DELETE FROM blocks WHERE cid = ?1")?;
                    for (cid_bytes, size) in victims {
                        // Another process may have taken the row already: it is not counted twice.
                        if delete.execute(params![&cid_bytes])? > 0 {
                            removed += size;
                            gone.push(cid_bytes);
                        }
                    }
                }
                if let Some(tx) = tx {
                    tx.commit()?;
                }
                Ok((gone, -(removed as i64)))
            })?
        };
        let mut tracked_block_evicted = false;
        let mut hot = self.hot.lock();
        for cid_bytes in &evicted {
            if !tracked_cid_bytes.is_empty() && cid_bytes.as_slice() == tracked_cid_bytes {
                tracked_block_evicted = true;
            }
            hot.remove(cid_bytes);
        }
        Ok(tracked_block_evicted)
    }

    fn retain_cid_bytes(&self, cid_bytes: Vec<u8>) {
        let mut retained = self.retained.lock();
        *retained.entry(cid_bytes).or_insert(0) += 1;
    }

    fn release_cid_bytes(&self, cid_bytes: &[u8]) {
        let mut retained = self.retained.lock();
        let Some(count) = retained.get_mut(cid_bytes) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count == 0 {
            retained.remove(cid_bytes);
        }
    }
}

impl BlockProvider for SqliteBlockStore {
    fn get_block(&self, cid: &Cid) -> CoreResult<Option<Block>> {
        self.get(cid)
            .map_err(|err| CoreError::Storage(err.to_string()))
    }

    fn get_block_range(&self, cid: &Cid, start: u64, end: u64) -> CoreResult<Option<Vec<u8>>> {
        self.get_range(cid, start, end)
            .map_err(|err| CoreError::Storage(err.to_string()))
    }

    fn retain_block(&self, cid: &Cid) -> CoreResult<()> {
        self.retain_cid_bytes(self.row_key(cid));
        Ok(())
    }

    fn release_block(&self, cid: &Cid) {
        self.release_cid_bytes(&self.row_key(cid));
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn pinned_bytes_in(conn: &Connection, partition: &str) -> Result<u64> {
    let total = conn.query_row(
        "SELECT COALESCE(SUM(size), 0) FROM blocks WHERE cid IN
         (SELECT DISTINCT cid FROM pin_blocks WHERE partition = ?1)",
        params![partition],
        |row| row.get::<_, i64>(0),
    )?;
    Ok(total.max(0) as u64)
}

fn pinned_bytes_total_in(conn: &Connection) -> Result<u64> {
    let total = conn.query_row(
        "SELECT COALESCE(SUM(size), 0) FROM blocks WHERE cid IN
         (SELECT DISTINCT cid FROM pin_blocks)",
        [],
        |row| row.get::<_, i64>(0),
    )?;
    Ok(total.max(0) as u64)
}

fn pin_summary(
    conn: &Connection,
    partition: &str,
    root_key: &[u8],
    root: &Cid,
) -> Result<PinSummary> {
    let (blocks, bytes) = conn.query_row(
        "SELECT COUNT(*), COALESCE(SUM(blocks.size), 0)
         FROM pin_blocks JOIN blocks ON blocks.cid = pin_blocks.cid
         WHERE pin_blocks.partition = ?1 AND pin_blocks.root = ?2",
        params![partition, root_key],
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
    )?;
    Ok(PinSummary {
        root: *root,
        blocks: blocks.max(0) as u64,
        bytes: bytes.max(0) as u64,
    })
}

fn provider_cache_longest(providers: &[CachedProviderRecord]) -> Duration {
    if providers.is_empty() {
        PROVIDER_NEGATIVE_CACHE_TTL
    } else {
        PROVIDER_CACHE_TTL
    }
}

/// What a name's cache keeps after a put: no expired row, and at most `MAX_NAME_CACHE_RECORDS` rows.
fn prune_name_cache(conn: &Connection, now: i64) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM name_cache WHERE expires_at <= ?1",
        params![now],
    )?;
    conn.execute(
        r#"
        DELETE FROM name_cache
        WHERE name IN (
            SELECT name FROM name_cache
            ORDER BY updated_at DESC, name DESC
            LIMIT -1 OFFSET ?1
        )
        "#,
        params![MAX_NAME_CACHE_RECORDS],
    )?;
    Ok(())
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn provider_cache_key(cid: &Cid) -> Vec<u8> {
    cid.hash().to_bytes()
}

fn block_key(cid: &Cid) -> Vec<u8> {
    Cid::new_v1(cid.codec(), *cid.hash()).to_bytes()
}

fn hot_cache_bytes(max_bytes: u64) -> u64 {
    max_bytes.min(DEFAULT_HOT_CACHE_BYTES)
}

// Private cache for block bytes that were already verified on put or cold read.
struct VerifiedHotCache {
    max_bytes: u64,
    bytes: u64,
    clock: u64,
    entries: HashMap<Vec<u8>, VerifiedHotBlock>,
    /// The store's count of batches that failed to commit, and the count this cache last saw. A block
    /// the cache holds may be in a batch that was dropped, so when the count moves every block goes.
    commit_failures: Arc<AtomicU64>,
    seen_failures: u64,
}

struct VerifiedHotBlock {
    data: Vec<u8>,
    last_accessed: u64,
    last_persistent_touch: u64,
}

struct VerifiedHotCacheHit {
    data: Vec<u8>,
    touch_persistent: bool,
}

impl VerifiedHotCache {
    fn new(max_bytes: u64, commit_failures: Arc<AtomicU64>) -> Self {
        Self {
            max_bytes,
            bytes: 0,
            clock: 0,
            entries: HashMap::new(),
            commit_failures,
            seen_failures: 0,
        }
    }

    /// The count of failed batches now; the cache is emptied first when it has moved since the last look.
    fn generation(&mut self) -> u64 {
        let failures = self.commit_failures.load(Ordering::Acquire);
        if failures != self.seen_failures {
            self.clear();
            self.seen_failures = failures;
        }
        failures
    }

    fn get_verified(&mut self, cid: &[u8], now: u64) -> Option<VerifiedHotCacheHit> {
        self.generation();
        let entry = self.entries.get_mut(cid)?;
        self.clock = self.clock.saturating_add(1);
        entry.last_accessed = self.clock;
        let touch_persistent =
            now.saturating_sub(entry.last_persistent_touch) >= HOT_CACHE_TOUCH_INTERVAL.as_secs();
        if touch_persistent {
            entry.last_persistent_touch = now;
        }
        Some(VerifiedHotCacheHit {
            data: entry.data.clone(),
            touch_persistent,
        })
    }

    fn get_verified_range(
        &mut self,
        cid: &[u8],
        now: u64,
        start: u64,
        end: u64,
    ) -> Option<VerifiedHotCacheHit> {
        self.generation();
        let entry = self.entries.get_mut(cid)?;
        self.clock = self.clock.saturating_add(1);
        entry.last_accessed = self.clock;
        let touch_persistent =
            now.saturating_sub(entry.last_persistent_touch) >= HOT_CACHE_TOUCH_INTERVAL.as_secs();
        if touch_persistent {
            entry.last_persistent_touch = now;
        }
        Some(VerifiedHotCacheHit {
            data: block_data_range(&entry.data, start, end),
            touch_persistent,
        })
    }

    /// Caches a block that was verified. `read_at` is the store's `generation` from before the block was
    /// read from the database or written to it: a block of a batch that failed since is not kept.
    fn put_verified(&mut self, cid: Vec<u8>, data: Vec<u8>, now: u64, read_at: u64) {
        if self.generation() != read_at {
            self.remove(&cid);
            return;
        }
        if self.max_bytes == 0 || data.len() as u64 > self.max_bytes {
            self.remove(&cid);
            return;
        }
        if let Some(existing) = self.entries.remove(&cid) {
            self.bytes = self.bytes.saturating_sub(existing.data.len() as u64);
        }
        self.clock = self.clock.saturating_add(1);
        self.bytes = self.bytes.saturating_add(data.len() as u64);
        self.entries.insert(
            cid,
            VerifiedHotBlock {
                data,
                last_accessed: self.clock,
                last_persistent_touch: now,
            },
        );
        self.evict_if_needed();
    }

    fn remove(&mut self, cid: &[u8]) {
        if let Some(block) = self.entries.remove(cid) {
            self.bytes = self.bytes.saturating_sub(block.data.len() as u64);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }

    fn evict_if_needed(&mut self) {
        while self.bytes > self.max_bytes {
            let Some(cid) = self
                .entries
                .iter()
                .min_by_key(|(_, block)| block.last_accessed)
                .map(|(cid, _)| cid.clone())
            else {
                self.bytes = 0;
                return;
            };
            self.remove(&cid);
        }
    }
}

#[cfg(test)]
#[path = "exclusive_tests.rs"]
mod exclusive_tests;

#[cfg(test)]
#[path = "kept_size_tests.rs"]
mod kept_size_tests;

#[cfg(test)]
#[path = "cache_rows_tests.rs"]
mod cache_rows_tests;

#[cfg(test)]
#[path = "open_tests.rs"]
mod open_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use orivon_ipfs_core::{cid_from_data, CODEC_DAG_PB, CODEC_RAW};

    #[test]
    fn stores_and_verifies_blocks() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"cached block";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();

        let block = store.get(&cid).unwrap().unwrap();
        assert_eq!(block.data(), data);
        assert_eq!(block.cid(), &cid);
        assert_eq!(store.block_count().unwrap(), 1);
    }

    #[test]
    fn rejected_put_does_not_populate_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"valid block");

        assert!(store.put_block(&cid, b"invalid block").is_err());
        assert!(!store.hot.lock().entries.contains_key(&block_key(&cid)));
    }

    #[test]
    fn evicted_put_does_not_populate_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1).unwrap();
        let data = b"larger than cache budget";
        let cid = cid_from_data(CODEC_RAW, data);

        store.put_block(&cid, data).unwrap();

        assert_eq!(store.block_count().unwrap(), 0);
        assert!(!store.hot.lock().entries.contains_key(&block_key(&cid)));
    }

    #[test]
    fn cold_read_verifies_before_populating_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"valid block");
        let cid_bytes = block_key(&cid);
        store
            .conn
            .lock()
            .write()
            .unwrap()
            .execute(
                r#"
                INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?5)
                "#,
                params![
                    &cid_bytes,
                    cid.codec() as i64,
                    13i64,
                    b"invalid block".as_slice(),
                    now_secs() as i64
                ],
            )
            .unwrap();

        let err = store.get(&cid).unwrap_err();
        assert!(matches!(
            err,
            StoreError::Core(CoreError::HashMismatch { .. })
        ));
        assert!(!store.hot.lock().entries.contains_key(&cid_bytes));
    }

    #[test]
    fn range_read_verifies_cold_block_before_populating_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"valid block");
        let cid_bytes = block_key(&cid);
        store
            .conn
            .lock()
            .write()
            .unwrap()
            .execute(
                r#"
                INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?5)
                "#,
                params![
                    &cid_bytes,
                    cid.codec() as i64,
                    13i64,
                    b"invalid block".as_slice(),
                    now_secs() as i64
                ],
            )
            .unwrap();

        let err = store.get_range(&cid, 0, 4).unwrap_err();
        assert!(matches!(
            err,
            StoreError::Core(CoreError::HashMismatch { .. })
        ));
        assert!(!store.hot.lock().entries.contains_key(&cid_bytes));
    }

    #[test]
    fn hot_cache_range_hit_returns_requested_bytes() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"0123456789";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        set_block_last_accessed_at(&store, &cid, 1);

        assert_eq!(store.get_range(&cid, 2, 5).unwrap().unwrap(), b"2345");
        assert_eq!(block_last_accessed_at(&store, &cid), 1);
    }

    #[test]
    fn cold_range_read_populates_verified_hot_cache() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"cold range block";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        store.hot.lock().clear();

        assert_eq!(store.get_range(&cid, 5, 9).unwrap().unwrap(), b"range");

        assert!(store.hot.lock().entries.contains_key(&block_key(&cid)));
    }

    #[test]
    fn dag_pb_blocks_are_addressable_by_cidv0_and_cidv1() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"dag-pb alias block";
        let cidv1 = cid_from_data(CODEC_DAG_PB, data);
        let cidv0 = Cid::new_v0(*cidv1.hash()).unwrap();

        store.put_block(&cidv0, data).unwrap();

        assert_eq!(store.get(&cidv0).unwrap().unwrap().data(), data);
        let block = store.get(&cidv1).unwrap().unwrap();
        assert_eq!(block.cid(), &cidv1);
        assert_eq!(block.data(), data);
        assert_eq!(store.block_count().unwrap(), 1);
    }

    #[test]
    fn cidv0_cidv1_aliases_share_retention_state() {
        let store = SqliteBlockStore::in_memory(20).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let first_cidv1 = cid_from_data(CODEC_DAG_PB, &first);
        let first_cidv0 = Cid::new_v0(*first_cidv1.hash()).unwrap();
        let second_cid = cid_from_data(CODEC_RAW, &second);

        store.put_block(&first_cidv0, &first).unwrap();
        store.retain_block(&first_cidv1).unwrap();
        store.put_block(&second_cid, &second).unwrap();

        assert_eq!(store.get(&first_cidv0).unwrap().unwrap().data(), first);
        assert!(store.get(&second_cid).unwrap().is_none());

        store.release_block(&first_cidv1);
        store.put_block(&second_cid, &second).unwrap();

        assert!(store.get(&first_cidv0).unwrap().is_none());
        assert_eq!(store.get(&second_cid).unwrap().unwrap().data(), second);
    }

    #[test]
    fn evicts_lru_blocks_when_over_budget() {
        let store = SqliteBlockStore::in_memory(20).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let first_cid = cid_from_data(CODEC_RAW, &first);
        let second_cid = cid_from_data(CODEC_RAW, &second);
        store.put_block(&first_cid, &first).unwrap();
        store.put_block(&second_cid, &second).unwrap();

        assert!(store.total_bytes().unwrap() <= 20);
        assert_eq!(store.get(&second_cid).unwrap().unwrap().data(), second);
    }

    #[test]
    fn clear_removes_hot_cache_entries() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"hot cache clear";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        store
            .put_name_record(
                "example.test",
                "/ipfs/bafkqaddwgevxmmraojswg33smq",
                Duration::from_secs(60),
            )
            .unwrap();
        assert_eq!(store.get(&cid).unwrap().unwrap().data(), data);
        assert!(store.get_name_record("example.test").unwrap().is_some());

        store.clear().unwrap();

        assert!(store.get(&cid).unwrap().is_none());
        assert!(store.get_name_record("example.test").unwrap().is_none());
    }

    #[test]
    fn hot_cache_hit_skips_redundant_sqlite_touch() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"hot cache touch skip";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        set_block_last_accessed_at(&store, &cid, 1);

        assert_eq!(store.get(&cid).unwrap().unwrap().data(), data);

        assert_eq!(block_last_accessed_at(&store, &cid), 1);
    }

    #[test]
    fn hot_cache_hit_periodically_refreshes_sqlite_touch() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"hot cache touch refresh";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        set_block_last_accessed_at(&store, &cid, 1);
        store
            .hot
            .lock()
            .entries
            .get_mut(&block_key(&cid))
            .unwrap()
            .last_persistent_touch = 0;

        assert_eq!(store.get(&cid).unwrap().unwrap().data(), data);

        assert!(block_last_accessed_at(&store, &cid) > 1);
    }

    #[test]
    fn trim_removes_hot_cache_entries() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"hot cache trim";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        assert_eq!(store.get(&cid).unwrap().unwrap().data(), data);

        store.trim_blocks_to(0).unwrap();

        assert_eq!(store.block_count().unwrap(), 0);
        assert!(store.get(&cid).unwrap().is_none());
    }

    #[test]
    fn trims_blocks_to_requested_budget() {
        let store = SqliteBlockStore::in_memory(1024).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let first_cid = cid_from_data(CODEC_RAW, &first);
        let second_cid = cid_from_data(CODEC_RAW, &second);
        store.put_block(&first_cid, &first).unwrap();
        store.put_block(&second_cid, &second).unwrap();

        store.trim_blocks_to(20).unwrap();

        assert!(store.total_bytes().unwrap() <= 20);
        assert_eq!(store.block_count().unwrap(), 1);
    }

    #[test]
    fn retained_blocks_are_not_evicted_until_released() {
        let store = SqliteBlockStore::in_memory(20).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let third = vec![3u8; 16];
        let first_cid = cid_from_data(CODEC_RAW, &first);
        let second_cid = cid_from_data(CODEC_RAW, &second);
        let third_cid = cid_from_data(CODEC_RAW, &third);

        store.put_block(&first_cid, &first).unwrap();
        store.retain_block(&first_cid).unwrap();
        store.put_block(&second_cid, &second).unwrap();

        assert_eq!(store.get(&first_cid).unwrap().unwrap().data(), first);
        assert!(store.get(&second_cid).unwrap().is_none());

        store.release_block(&first_cid);
        store.put_block(&third_cid, &third).unwrap();

        assert!(store.get(&first_cid).unwrap().is_none());
        assert_eq!(store.get(&third_cid).unwrap().unwrap().data(), third);
    }

    #[test]
    fn trim_skips_retained_blocks() {
        let store = SqliteBlockStore::in_memory(1024).unwrap();
        let first = vec![1u8; 16];
        let second = vec![2u8; 16];
        let first_cid = cid_from_data(CODEC_RAW, &first);
        let second_cid = cid_from_data(CODEC_RAW, &second);
        store.put_block(&first_cid, &first).unwrap();
        store.put_block(&second_cid, &second).unwrap();
        store.retain_block(&first_cid).unwrap();

        store.trim_blocks_to(0).unwrap();

        assert_eq!(store.get(&first_cid).unwrap().unwrap().data(), first);
        assert!(store.get(&second_cid).unwrap().is_none());

        store.release_block(&first_cid);
        store.trim_blocks_to(0).unwrap();

        assert_eq!(store.block_count().unwrap(), 0);
    }

    fn set_block_last_accessed_at(store: &SqliteBlockStore, cid: &Cid, value: i64) {
        store
            .conn
            .lock()
            .write()
            .unwrap()
            .execute(
                "UPDATE blocks SET last_accessed_at = ?1 WHERE cid = ?2",
                params![value, block_key(cid)],
            )
            .unwrap();
    }

    fn block_last_accessed_at(store: &SqliteBlockStore, cid: &Cid) -> i64 {
        store
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT last_accessed_at FROM blocks WHERE cid = ?1",
                params![block_key(cid)],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[test]
    fn caches_name_records_with_ttl() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();

        store
            .put_name_record(
                "example.test",
                "/ipfs/bafkqaddwgevxmmraojswg33smq",
                Duration::from_secs(60),
            )
            .unwrap();

        assert_eq!(
            store.get_name_record("example.test").unwrap().as_deref(),
            Some("/ipfs/bafkqaddwgevxmmraojswg33smq")
        );
        assert!(store.get_name_record("missing.test").unwrap().is_none());
    }

    #[test]
    fn skips_zero_ttl_name_records() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();

        store
            .put_name_record("example.test", "/ipfs/bafyroot", Duration::ZERO)
            .unwrap();

        assert!(store.get_name_record("example.test").unwrap().is_none());
    }

    #[test]
    fn bounds_name_cache_records() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();

        for index in 0..(MAX_NAME_CACHE_RECORDS + 2) {
            store
                .put_name_record(
                    &format!("name-{index:03}.test"),
                    "/ipfs/bafyroot",
                    Duration::from_secs(60),
                )
                .unwrap();
        }

        let count = store
            .conn
            .lock()
            .read()
            .query_row("SELECT COUNT(*) FROM name_cache", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap();
        assert_eq!(count, MAX_NAME_CACHE_RECORDS);
    }

    fn partition(key: &str) -> BlockPartition {
        BlockPartition::keyed(key).unwrap()
    }

    #[test]
    fn a_block_kept_for_one_partition_is_invisible_to_the_others() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"kept for partition a";
        let cid = cid_from_data(CODEC_RAW, data);
        let a = store.scoped(partition("site-a"));
        let b = store.scoped(partition("site-b"));
        a.put_block(&cid, data).unwrap();

        assert_eq!(a.get(&cid).unwrap().unwrap().data(), data);
        // The second read is served from the hot cache; it is still A's.
        assert!(a.get(&cid).unwrap().is_some());
        assert!(b.get(&cid).unwrap().is_none());
        assert!(b.get_range(&cid, 0, 3).unwrap().is_none());
        assert!(store.get(&cid).unwrap().is_none());
        assert!(store
            .scoped(BlockPartition::Discard)
            .get(&cid)
            .unwrap()
            .is_none());
    }

    #[test]
    fn partitions_hold_their_own_copy_of_the_same_block() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"same bytes in two places";
        let cid = cid_from_data(CODEC_RAW, data);
        store.scoped(partition("one")).put_block(&cid, data).unwrap();
        store.scoped(partition("two")).put_block(&cid, data).unwrap();

        assert_eq!(store.block_count().unwrap(), 2);
        assert_eq!(store.total_bytes().unwrap(), 2 * data.len() as u64);
        assert!(store.scoped(partition("two")).get(&cid).unwrap().is_some());
    }

    #[test]
    fn partition_keys_that_share_a_prefix_stay_apart() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"prefix test";
        let cid = cid_from_data(CODEC_RAW, data);
        store.scoped(partition("ab")).put_block(&cid, data).unwrap();

        assert!(store.scoped(partition("a")).get(&cid).unwrap().is_none());
        assert!(store.scoped(partition("abc")).get(&cid).unwrap().is_none());
    }

    #[test]
    fn the_size_cap_is_global_across_partitions() {
        let first = [1u8; 600];
        let second = [2u8; 600];
        let first_cid = cid_from_data(CODEC_RAW, &first);
        let second_cid = cid_from_data(CODEC_RAW, &second);
        let store = SqliteBlockStore::in_memory(1000).unwrap();
        let a = store.scoped(partition("a"));
        let b = store.scoped(partition("b"));
        a.put_block(&first_cid, &first).unwrap();
        set_partition_block_last_accessed_at(&a, &first_cid, 1);

        b.put_block(&second_cid, &second).unwrap();

        assert!(a.get(&first_cid).unwrap().is_none(), "oldest row goes first");
        assert!(b.get(&second_cid).unwrap().is_some());
        assert_eq!(store.block_count().unwrap(), 1);
    }

    fn set_partition_block_last_accessed_at(store: &SqliteBlockStore, cid: &Cid, value: i64) {
        store
            .conn
            .lock()
            .write()
            .unwrap()
            .execute(
                "UPDATE blocks SET last_accessed_at = ?1 WHERE cid = ?2",
                params![value, store.row_key(cid)],
            )
            .unwrap();
    }

    #[test]
    fn a_discarding_handle_keeps_nothing_and_reads_nothing() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"not kept";
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        let discard = store.scoped(BlockPartition::Discard);

        assert!(discard.get(&cid).unwrap().is_none());
        discard.put_block(&cid, data).unwrap();
        assert!(discard.put_block(&cid, b"wrong bytes").is_err());
        assert_eq!(store.block_count().unwrap(), 1);
        assert!(discard.hot.lock().entries.len() <= 1);
    }

    #[test]
    fn partition_keys_are_checked() {
        assert!(BlockPartition::keyed("abc_DEF-123").is_some());
        assert!(BlockPartition::keyed(&"a".repeat(128)).is_some());
        assert!(BlockPartition::keyed("").is_none());
        assert!(BlockPartition::keyed(&"a".repeat(129)).is_none());
        for bad in ["a b", "a/b", "a.b", "a:b", "a\0b", "\u{e9}", "a\n"] {
            assert!(BlockPartition::keyed(bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn a_retained_block_of_one_partition_is_not_retained_for_another() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"retention is per partition";
        let cid = cid_from_data(CODEC_RAW, data);
        let a = store.scoped(partition("a"));
        a.put_block(&cid, data).unwrap();
        a.retain_block(&cid).unwrap();

        assert!(store.retained.lock().contains_key(&a.row_key(&cid)));
        assert!(!store
            .retained
            .lock()
            .contains_key(&store.scoped(partition("b")).row_key(&cid)));
        a.release_block(&cid);
        assert!(store.retained.lock().is_empty());
    }

    #[test]
    fn an_old_database_is_dropped_and_recreated() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        let data = b"from the old layout";
        let cid = cid_from_data(CODEC_RAW, data);
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                r#"
                CREATE TABLE blocks (
                    cid BLOB PRIMARY KEY NOT NULL,
                    codec INTEGER NOT NULL,
                    size INTEGER NOT NULL,
                    data BLOB NOT NULL,
                    inserted_at INTEGER NOT NULL,
                    last_accessed_at INTEGER NOT NULL
                );
                CREATE TABLE metadata (key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL);
                "#,
            )
            .unwrap();
            conn.execute(
                "INSERT INTO blocks VALUES (?1, ?2, ?3, ?4, 1, 1)",
                params![block_key(&cid), CODEC_RAW as i64, data.len() as i64, data.as_slice()],
            )
            .unwrap();
        }

        let store = SqliteBlockStore::open(&path, 1024 * 1024).unwrap();
        assert_eq!(store.block_count().unwrap(), 0);
        assert!(store.get(&cid).unwrap().is_none());
        store.scoped(partition("a")).put_block(&cid, data).unwrap();
        drop(store);

        let reopened = SqliteBlockStore::open(&path, 1024 * 1024).unwrap();
        assert_eq!(reopened.block_count().unwrap(), 1);
        assert!(reopened.scoped(partition("a")).get(&cid).unwrap().is_some());
        assert!(reopened.scoped(partition("b")).get(&cid).unwrap().is_none());
    }

    #[test]
    fn export_reads_keyed_rows_back_as_plain_cids() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"exported from a partition";
        let cid = cid_from_data(CODEC_RAW, data);
        store.scoped(partition("a")).put_block(&cid, data).unwrap();

        let car = store.export_car().unwrap();
        let other = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        assert_eq!(other.import_car(&car).unwrap(), vec![cid]);
        assert!(other.get(&cid).unwrap().is_some());
    }

    #[test]
    fn exports_cache_as_importable_car() {
        let source = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let data = b"car export block";
        let cid = cid_from_data(CODEC_RAW, data);
        source.put_block(&cid, data).unwrap();

        let car = source.export_car().unwrap();
        let target = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let imported = target.import_car(&car).unwrap();

        assert_eq!(imported, vec![cid]);
        assert_eq!(target.get(&cid).unwrap().unwrap().data(), data);
    }

    #[test]
    fn caches_provider_records_until_ttl_expires() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"provider cache key");
        let providers = vec![CachedProviderRecord {
            id: Some("peer".to_string()),
            addrs: vec!["/ip4/127.0.0.1/tcp/4001".to_string()],
        }];

        store
            .put_provider_records(&cid, &providers, Duration::from_secs(60))
            .unwrap();
        assert_eq!(store.get_provider_records(&cid).unwrap(), Some(providers));

        store
            .put_provider_records(
                &cid,
                &[CachedProviderRecord {
                    id: None,
                    addrs: vec![],
                }],
                Duration::ZERO,
            )
            .unwrap();
        assert_eq!(store.get_provider_records(&cid).unwrap(), None);
    }

    #[test]
    fn caches_empty_provider_records_until_ttl_expires() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"empty provider cache key");

        store
            .put_provider_records(&cid, &[], Duration::from_secs(60))
            .unwrap();
        assert_eq!(store.get_provider_records(&cid).unwrap(), Some(Vec::new()));

        store
            .put_provider_records(&cid, &[], Duration::ZERO)
            .unwrap();
        assert_eq!(store.get_provider_records(&cid).unwrap(), None);
    }

    #[test]
    fn provider_cache_key_is_cid_representation_independent() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cidv1 = cid_from_data(orivon_ipfs_core::CODEC_DAG_PB, b"provider multihash key");
        let cidv0 = Cid::new_v0(*cidv1.hash()).unwrap();
        let providers = vec![CachedProviderRecord {
            id: Some("peer".to_string()),
            addrs: vec!["/ip4/127.0.0.1/tcp/4001".to_string()],
        }];

        store
            .put_provider_records(&cidv1, &providers, Duration::from_secs(60))
            .unwrap();

        assert_eq!(store.get_provider_records(&cidv0).unwrap(), Some(providers));
    }

    #[test]
    fn cache_rows_from_a_clock_since_set_back_are_expired() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"written ten days ahead");
        let ahead = now_secs() as i64 + 10 * 24 * 60 * 60;
        store
            .conn
            .lock()
            .write()
            .unwrap()
            .execute(
                "INSERT INTO provider_cache VALUES (?1, '[]', ?2)",
                params![provider_cache_key(&cid), ahead + 30],
            )
            .unwrap();
        store
            .conn
            .lock()
            .write()
            .unwrap()
            .execute(
                "INSERT INTO name_cache(name, resolved_target, expires_at, updated_at)
                 VALUES ('example.test', '/ipfs/old', ?1, ?2)",
                params![ahead + 60, ahead],
            )
            .unwrap();

        assert_eq!(store.get_provider_records(&cid).unwrap(), None);
        assert_eq!(store.get_name_record("example.test").unwrap(), None);
    }

    #[test]
    fn clears_provider_metadata_without_removing_blocks() {
        let store = SqliteBlockStore::in_memory(1024 * 1024).unwrap();
        let cid = cid_from_data(CODEC_RAW, b"provider metadata");
        store.put_block(&cid, b"provider metadata").unwrap();
        store
            .put_provider_records(
                &cid,
                &[CachedProviderRecord {
                    id: Some("peer".to_string()),
                    addrs: vec!["/ip4/127.0.0.1/tcp/4001".to_string()],
                }],
                Duration::from_secs(60),
            )
            .unwrap();

        store.clear_provider_metadata().unwrap();

        assert!(store.get(&cid).unwrap().is_some());
        assert_eq!(store.get_provider_records(&cid).unwrap(), None);
    }

    fn raw(byte: u8, len: usize) -> (Cid, Vec<u8>) {
        let data = vec![byte; len];
        (cid_from_data(CODEC_RAW, &data), data)
    }

    #[test]
    fn a_pinned_block_is_not_evicted_and_an_unpinned_one_is() {
        let store = SqliteBlockStore::in_memory(40).unwrap().scoped(partition("a"));
        let (pinned, pinned_data) = raw(1, 16);
        store.put_block(&pinned, &pinned_data).unwrap();
        set_partition_block_last_accessed_at(&store, &pinned, 1);
        let summary = store.pin(&pinned, &[pinned], 1024).unwrap();
        assert_eq!((summary.blocks, summary.bytes), (1, 16));
        for byte in 2..8 {
            let (cid, data) = raw(byte, 16);
            store.put_block(&cid, &data).unwrap();
        }
        assert!(store.get(&pinned).unwrap().is_some());
        assert!(store.is_pinned(&pinned).unwrap());

        assert!(store.unpin(&pinned).unwrap());
        assert!(!store.is_pinned(&pinned).unwrap());
        set_partition_block_last_accessed_at(&store, &pinned, 1);
        let (cid, data) = raw(9, 16);
        store.put_block(&cid, &data).unwrap();
        let (cid, data) = raw(10, 16);
        store.put_block(&cid, &data).unwrap();
        assert!(store.get(&pinned).unwrap().is_none());
        assert!(!store.unpin(&pinned).unwrap());
    }

    #[test]
    fn a_block_held_by_two_pins_survives_until_both_are_gone() {
        let store = SqliteBlockStore::in_memory(32).unwrap().scoped(partition("a"));
        let (shared, shared_data) = raw(1, 16);
        let (root_a, root_a_data) = raw(2, 4);
        let (root_b, root_b_data) = raw(3, 4);
        for (cid, data) in [
            (&shared, &shared_data),
            (&root_a, &root_a_data),
            (&root_b, &root_b_data),
        ] {
            store.put_block(cid, data).unwrap();
        }
        set_partition_block_last_accessed_at(&store, &shared, 1);
        store.pin(&root_a, &[root_a, shared], 1024).unwrap();
        store.pin(&root_b, &[root_b, shared], 1024).unwrap();
        assert_eq!(store.pinned_bytes().unwrap(), 24, "the shared block counts once");

        store.unpin(&root_a).unwrap();
        assert!(store.is_pinned(&shared).unwrap());
        for byte in 4..9 {
            let (cid, data) = raw(byte, 16);
            store.put_block(&cid, &data).unwrap();
        }
        assert!(store.get(&shared).unwrap().is_some());

        store.unpin(&root_b).unwrap();
        assert!(!store.is_pinned(&shared).unwrap());
        assert_eq!(store.pinned_bytes().unwrap(), 0);
    }

    #[test]
    fn pinning_again_replaces_the_block_set() {
        let store = SqliteBlockStore::in_memory(1024).unwrap().scoped(partition("a"));
        let (root, root_data) = raw(1, 8);
        let (first, first_data) = raw(2, 8);
        let (second, second_data) = raw(3, 8);
        for (cid, data) in [(&root, &root_data), (&first, &first_data), (&second, &second_data)] {
            store.put_block(cid, data).unwrap();
        }
        store.pin(&root, &[root, first], 1024).unwrap();
        let summary = store.pin(&root, &[root, second], 1024).unwrap();
        assert_eq!((summary.blocks, summary.bytes), (2, 16));
        assert!(!store.is_pinned(&first).unwrap());
        assert_eq!(store.pins().unwrap(), vec![summary]);
    }

    #[test]
    fn the_pin_cap_is_per_partition_and_a_refused_pin_changes_nothing() {
        let shared = SqliteBlockStore::in_memory(1024).unwrap();
        let a = shared.scoped(partition("a"));
        let b = shared.scoped(partition("b"));
        let (one, one_data) = raw(1, 10);
        let (two, two_data) = raw(2, 10);
        let (three, three_data) = raw(3, 10);
        for store in [&a, &b] {
            for (cid, data) in [(&one, &one_data), (&two, &two_data), (&three, &three_data)] {
                store.put_block(cid, data).unwrap();
            }
        }
        a.pin(&one, &[one, two], 25).unwrap();
        let refused = a.pin(&three, &[three, one], 25);
        assert!(matches!(
            refused,
            Err(StoreError::PinCapExceeded { would_keep: 30, cap: 25 })
        ));
        assert_eq!(a.pinned_bytes().unwrap(), 20);
        assert_eq!(a.pins().unwrap().len(), 1);
        assert!(!a.is_pinned(&three).unwrap());

        // Another partition has its own budget and its own pins.
        b.pin(&three, &[three, one, two], 30).unwrap();
        assert_eq!(b.pinned_bytes().unwrap(), 30);
        assert_eq!(a.pins().unwrap().len(), 1);
        assert_eq!(b.pins().unwrap().len(), 1);
    }

    #[test]
    fn a_pin_needs_stored_blocks_and_a_partition() {
        let store = SqliteBlockStore::in_memory(1024).unwrap();
        let (cid, data) = raw(1, 8);
        let a = store.scoped(partition("a"));
        assert!(matches!(
            a.pin(&cid, &[cid], 1024),
            Err(StoreError::PinBlockMissing(missing)) if missing == cid
        ));
        assert!(a.pins().unwrap().is_empty());
        // Stored for another partition does not count.
        store.scoped(partition("b")).put_block(&cid, &data).unwrap();
        assert!(a.pin(&cid, &[cid], 1024).is_err());
        assert!(matches!(
            store.scoped(BlockPartition::Discard).pin(&cid, &[cid], 1024),
            Err(StoreError::PinWithoutPartition)
        ));
    }

    #[test]
    fn clear_drops_the_pins_with_the_blocks() {
        let store = SqliteBlockStore::in_memory(1024).unwrap().scoped(partition("a"));
        let (cid, data) = raw(1, 8);
        store.put_block(&cid, &data).unwrap();
        store.pin(&cid, &[cid], 1024).unwrap();
        store.clear().unwrap();
        assert!(store.pins().unwrap().is_empty());
        assert_eq!(store.pinned_bytes().unwrap(), 0);
    }

    #[test]
    fn a_database_without_pin_tables_gains_them_and_keeps_its_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        let (cid, data) = raw(1, 8);
        {
            let store = SqliteBlockStore::open(&path, 1024).unwrap();
            store.put_block(&cid, &data).unwrap();
            let mut db = store.conn.lock();
            let conn = db.write().unwrap();
            conn.execute_batch("DROP TABLE pin_blocks; DROP TABLE pins;").unwrap();
        }
        let store = SqliteBlockStore::open(&path, 1024).unwrap();
        assert!(store.get(&cid).unwrap().is_some());
        let a = store.scoped(partition("a"));
        a.put_block(&cid, &data).unwrap();
        a.pin(&cid, &[cid], 1024).unwrap();
    }

    #[test]
    fn a_schema_change_drops_the_pins_with_the_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        let (cid, data) = raw(1, 8);
        {
            let store = SqliteBlockStore::open(&path, 1024).unwrap();
            let a = store.scoped(partition("a"));
            a.put_block(&cid, &data).unwrap();
            a.pin(&cid, &[cid], 1024).unwrap();
            store
                .conn
                .lock()
                .write()
                .unwrap()
                .execute("UPDATE metadata SET value = 'older' WHERE key = 'schema_version'", [])
                .unwrap();
        }
        let store = SqliteBlockStore::open(&path, 1024).unwrap();
        let a = store.scoped(partition("a"));
        assert!(a.pins().unwrap().is_empty());
        assert_eq!(store.pinned_bytes_total().unwrap(), 0);
    }

    #[test]
    fn the_pin_budget_counts_every_partition() {
        let store = SqliteBlockStore::in_memory(1024).unwrap();
        let a = store.scoped(partition("a"));
        let b = store.scoped(partition("b"));
        let (one, one_data) = raw(1, 20);
        let (two, two_data) = raw(2, 20);
        a.put_block(&one, &one_data).unwrap();
        b.put_block(&two, &two_data).unwrap();
        a.pin_within(&one, &[one], 1024, 30).unwrap();
        assert!(matches!(
            b.pin_within(&two, &[two], 1024, 30),
            Err(StoreError::PinBudgetExceeded { would_keep: 40, budget: 30 })
        ));
        assert_eq!(store.pinned_bytes_total().unwrap(), 20);
        assert!(b.pins().unwrap().is_empty());
        assert_eq!(store.max_bytes(), 1024);
        assert!(a.has_block(&one).unwrap());
        assert!(!b.has_block(&one).unwrap());
    }
}
