//! The connection to `blocks.db`, and the batch of writes it may hold open.
//!
//! Held exclusively (the build for WASI), a commit syncs the disk, and the node has one thread: a
//! write committed alone stops every other request for the time of a sync, and a sync that finds the
//! disk busy takes half a second now and then. So the writes that come with a fetch, and that a fetch
//! can make again, join one open transaction: the block, the touch a read of a block makes, the
//! eviction that makes room, and the cache rows (a provider lookup's result, a name's resolution, a
//! mark on a provider that was slow or forged, the delete of such a row that has expired, and the
//! sweep of expired rows). A kill loses at most the batch, and every row in it is made again by the
//! next fetch. Every other write commits the batch first and then runs as it always did: what a pin, a
//! key, a publish record, or anything a person gave the node has written is on disk when it returns.
//! Held shared (the other builds, where a second process may read the file) nothing joins and every
//! write commits alone.
//!
//! The batch commits when it holds `BATCH_MAX_BYTES` of blocks, at the first join after
//! `BATCH_MAX_AGE`, before any write that does not join, when the store's `flush` is called, and when
//! the last handle ends. A host that knows when nothing is waiting for the node commits it then (the
//! gateway does, `BATCH_QUIET` after its last request has been answered), so that a page load makes
//! no sync while its requests are in flight. A batch is written to the file by its commit alone: the
//! pages SQLite may keep dirty are enough for a batch of the ceiling's size (`BATCH_DIRTY_KIB`),
//! because a transaction whose dirty pages pass that limit syncs the journal and writes pages out
//! before it commits.
//!
//! The connection lives in a `Db` and is reached by three ways in, so that a write cannot reach it
//! without choosing: `read` (a statement that only reads, which sees what the batch holds),
//! `join` (a write that goes into the batch) and `write` (any other write, after the batch has
//! committed).
//!
//! The `Db` also keeps the number of bytes the `blocks` table holds, so that the store's size is
//! never a scan of the table. It is taken from the database the first time it is asked for, and
//! each statement that adds or removes a row of `blocks` moves it. It is taken from the database
//! again after a batch is dropped, and, when another process may write the same file, whenever
//! SQLite reports that the file changed under this connection.

use crate::{Result, StoreError};
use orivon_ipfs_core::DEFAULT_MAX_BLOCK_SIZE;
use rusqlite::Connection;
use std::fmt::Display;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long a batch may stay open when nothing ends it sooner: the first write to join it past this
/// age commits it, and a host that runs a flusher commits it this long after it opened when its
/// requests never stop. A longer bound syncs less often under a load that does not pause. What a
/// kill loses is at most this long of fetched blocks and cache rows, every one of which is made
/// again by the next fetch; what the commit of a full batch stops the node for does not depend on it.
pub const BATCH_MAX_AGE: Duration = Duration::from_secs(5);

/// The ceiling: how many block bytes a batch holds before it commits. A large file's stream syncs
/// once per ceiling, so a larger one syncs less often. A kill loses at most this many bytes of
/// fetched blocks (and the cache rows beside them). An open batch holds about this much and a block
/// more in memory (`BATCH_DIRTY_KIB`). Its commit writes the batch to the file in one stretch, which
/// stops the node for as long as writing and syncing that much takes: more for a larger one.
pub const BATCH_MAX_BYTES: u64 = 16 * 1024 * 1024;

/// How long a host sees nothing in flight before it commits an open batch (`SqliteBlockStore::
/// flush`): the load that opened it is over, and nothing is waiting to be stopped by the commit.
/// Shorter wastes a sync on a pause between two requests of one page; longer leaves fetched blocks
/// uncommitted for no reason, and loses them to a kill.
pub const BATCH_QUIET: Duration = Duration::from_millis(250);

/// How many KiB of dirty pages SQLite keeps in memory inside a transaction before it spills: syncs
/// the journal and writes pages to the database file ahead of the commit. Set for a store held
/// exclusively as `PRAGMA cache_spill = -BATCH_DIRTY_KIB`, which bounds dirty pages and nothing
/// else: the pages a read leaves in the cache stay as few as the default cache size keeps (a
/// `cache_size` this large kept 31 MiB of them after a `clear` of a 64 MiB store, and
/// `cache_spill = OFF` let a transaction of 80 MiB take 91 MiB).
///
/// It is twice the data a batch under the ceiling can hold, the ceiling and the one block that
/// crosses it: a batch's block pages measure 1.04 times its bytes, and the rest is what an eviction
/// pass frees inside the batch (at most `EVICTION_MARGIN_MAX_BYTES` a pass) and the pages of the
/// trees and the cache rows. So an open batch takes at worst this much memory above what the node
/// holds otherwise (36 MiB), and nearly always about its bytes; a transaction outside the batch that
/// goes past it (a pin of a large set, `clear`) spills as before.
pub(crate) const BATCH_DIRTY_KIB: u64 =
    2 * (BATCH_MAX_BYTES + DEFAULT_MAX_BLOCK_SIZE as u64) / 1024;

struct Batch {
    since: Instant,
    bytes: u64,
    blocks: u64,
}

/// The bytes held in `blocks`, and the state of the file they were taken from.
#[derive(Default)]
struct KeptSize {
    /// `None` until the first time it is asked for, and again after a batch is dropped.
    bytes: Option<u64>,
    /// `PRAGMA data_version` when `bytes` was taken. Only a connection that watches for another
    /// process's writes reads it.
    version: Option<i64>,
}

pub(crate) struct Db {
    conn: Connection,
    /// Whether joined writes share a transaction: only when this process holds the file exclusively.
    batching: bool,
    batch: Option<Batch>,
    /// Called each time a batch opens, so that a host can commit it when nothing else does.
    opened: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Moves each time a batch is dropped instead of committed. The hot cache forgets every block
    /// it holds when it sees this move, because one of them may be in the batch that was dropped.
    failures: Arc<AtomicU64>,
    size: KeptSize,
    /// Whether another process may write this file (`Locking::Shared` on a file). Held exclusively,
    /// and in memory, no other connection can exist, so the kept size needs no check.
    pub(crate) watch_other_writers: bool,
    pub(crate) max_age: Duration,
    pub(crate) max_bytes: u64,
    /// What the tests count: eviction passes that found the store over its limit, and the cursors
    /// they opened.
    #[cfg(test)]
    pub(crate) eviction_passes: u64,
    #[cfg(test)]
    pub(crate) eviction_cursors: u64,
}

impl Db {
    pub(crate) fn new(
        conn: Connection,
        batching: bool,
        watch_other_writers: bool,
        failures: Arc<AtomicU64>,
    ) -> Self {
        Self {
            conn,
            batching,
            batch: None,
            opened: None,
            failures,
            size: KeptSize::default(),
            watch_other_writers,
            max_age: BATCH_MAX_AGE,
            max_bytes: BATCH_MAX_BYTES,
            #[cfg(test)]
            eviction_passes: 0,
            #[cfg(test)]
            eviction_cursors: 0,
        }
    }

    /// For a statement that only reads. It sees the blocks of an open batch, and commits nothing.
    pub(crate) fn read(&self) -> &Connection {
        &self.conn
    }

    /// For any write that is not one of the three that join (`put_block`, a touch, an eviction):
    /// the open batch commits first, so that an explicit transaction never meets it and what was
    /// durable at return stays durable at return. The batch's own error is this write's.
    pub(crate) fn write(&mut self) -> Result<&mut Connection> {
        self.commit()?;
        Ok(&mut self.conn)
    }

    /// For the writes that join the batch; opens one when none is open (also when SQLite ended the
    /// one that was, `lose_if_ended`). Call `joined` after the statement ran.
    pub(crate) fn join(&mut self) -> Result<&Connection> {
        self.lose_if_ended();
        if self.batching && self.batch.is_none() {
            self.conn.execute_batch("BEGIN IMMEDIATE")?;
            self.batch = Some(Batch {
                since: Instant::now(),
                bytes: 0,
                blocks: 0,
            });
            if let Some(opened) = &self.opened {
                opened();
            }
        }
        Ok(&self.conn)
    }

    /// Runs `write`, a statement (or the statements of one pass) that joins the batch: opens one when
    /// none is open, and commits it when it is old or large enough. `write` returns what it made and
    /// by how many bytes it changed what `blocks` holds; `block` is the size of the block it stored,
    /// if it stored one.
    pub(crate) fn run<T>(
        &mut self,
        block: Option<usize>,
        write: impl FnOnce(&Connection) -> rusqlite::Result<(T, i64)>,
    ) -> Result<T> {
        let out = match write(self.join()?) {
            Ok((out, change)) => {
                self.change_bytes(change);
                out
            }
            Err(err) => {
                // A pass that stopped halfway has changed rows the total was not told of.
                self.forget_bytes();
                self.lose_if_ended();
                return Err(err.into());
            }
        };
        self.joined(block)?;
        Ok(out)
    }

    /// The bytes `blocks` holds. Taken from the database the first time, and again when a batch was
    /// dropped or, where another process may write the file, when the file changed under this
    /// connection since it was taken; otherwise the kept number, with no read of the table.
    pub(crate) fn blocks_bytes(&mut self) -> Result<u64> {
        let version = if self.watch_other_writers {
            // Read before the sum: a write that lands in between is seen by the next check.
            Some(
                self.conn
                    .query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))?,
            )
        } else {
            None
        };
        if let Some(bytes) = self.size.bytes {
            if version == self.size.version {
                return Ok(bytes);
            }
        }
        let bytes =
            self.conn
                .query_row("SELECT COALESCE(SUM(size), 0) FROM blocks", [], |row| {
                    row.get::<_, i64>(0)
                })?;
        let bytes = bytes.max(0) as u64;
        self.size = KeptSize {
            bytes: Some(bytes),
            version,
        };
        Ok(bytes)
    }

    /// `blocks` was emptied.
    pub(crate) fn blocks_emptied(&mut self) {
        if self.size.bytes.is_some() {
            self.size.bytes = Some(0);
        }
    }

    /// The kept size is no longer known: the next `blocks_bytes` reads the table.
    pub(crate) fn forget_bytes(&mut self) {
        self.size = KeptSize::default();
    }

    fn change_bytes(&mut self, change: i64) {
        if let Some(bytes) = &mut self.size.bytes {
            *bytes = bytes.saturating_add_signed(change);
        }
    }

    /// A joined statement ran; `block` is the size of the block it stored, if it stored one. Commits
    /// the batch when it is old or large enough.
    pub(crate) fn joined(&mut self, block: Option<usize>) -> Result<()> {
        let Some(batch) = &mut self.batch else {
            return Ok(());
        };
        if let Some(len) = block {
            batch.bytes += len as u64;
            batch.blocks += 1;
        }
        if batch.bytes >= self.max_bytes || batch.since.elapsed() >= self.max_age {
            self.commit()?;
        }
        Ok(())
    }

    /// On some failures of a statement (a full disk, an I/O error, no memory) SQLite ends the
    /// transaction by itself, and the batch with it: a statement that only reads does it as well,
    /// and `read` cannot tell the `Db`. So wherever a batch is next joined, written to or
    /// committed, and after a joined statement fails, this looks before anything is added. A batch
    /// that is gone is lost as a failed commit loses it (`lose`), and the call goes on as if none
    /// had been open: its caller is never given an error for a batch that was already gone.
    fn lose_if_ended(&mut self) {
        if self.batch.is_some() && self.conn.is_autocommit() {
            self.lose(&"SQLite ended the transaction");
        }
    }

    /// Commits the batch, if one is open. A commit that fails rolls the batch back: its blocks
    /// are gone from the database and from the hot cache, and can be fetched again.
    pub(crate) fn commit(&mut self) -> Result<()> {
        self.lose_if_ended();
        let Some(batch) = &self.batch else {
            return Ok(());
        };
        let (blocks, bytes, age) = (batch.blocks, batch.bytes, batch.since.elapsed());
        match self.conn.execute_batch("COMMIT") {
            Ok(()) => {
                self.batch = None;
                tracing::debug!(
                    blocks,
                    bytes,
                    age_ms = age.as_millis() as u64,
                    "block store batch committed"
                );
                Ok(())
            }
            Err(err) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                self.lose(&err);
                Err(StoreError::Sqlite(err))
            }
        }
    }

    /// How long the open batch has been open.
    pub(crate) fn batch_age(&self) -> Option<Duration> {
        self.batch.as_ref().map(|batch| batch.since.elapsed())
    }

    #[cfg(test)]
    pub(crate) fn batch_open(&self) -> bool {
        self.batch.is_some()
    }

    /// Calls `opened` each time a batch opens, and now when one is open already.
    pub(crate) fn on_opened(&mut self, opened: Arc<dyn Fn() + Send + Sync>) {
        if self.batch.is_some() {
            opened();
        }
        self.opened = Some(opened);
    }

    fn lose(&mut self, why: &dyn Display) {
        let blocks = self.batch.take().map_or(0, |batch| batch.blocks);
        // The rows the batch held are gone, and the kept size counted them.
        self.forget_bytes();
        self.failures.fetch_add(1, Ordering::AcqRel);
        tracing::warn!(
            blocks,
            %why,
            "the block store could not commit a batch of fetched blocks: they are dropped, and fetched again when asked for"
        );
    }
}

impl Drop for Db {
    /// The last handle ends: SQLite rolls an open transaction back when its connection closes.
    fn drop(&mut self) {
        let _ = self.commit();
    }
}
