//! What the node keeps in the cache database so that a site can be published: the roots a
//! partition provides. Every row names its partition, and every method works on the handle's
//! partition alone, so one partition's rows are invisible to another. The table is created beside
//! the cache tables and is not dropped when the cache's schema version changes.
//!
//! The keys (the node's identity and the IPNS keys) are not here but in `keys.db` (see `keys.rs`).
//! An earlier version kept them in this database as plain bytes; `settle_legacy_keys` moves them.

use crate::{block_key, now_secs, BlockPartition, KeyMode, Result, SqliteBlockStore, StoreError};
use cid::Cid;
use orivon_ipfs_core::CoreError;
use rusqlite::{params, Connection, OptionalExtension};
use std::fmt;

/// A root a partition provides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvidedRoot {
    pub root: Cid,
    /// Unix seconds.
    pub created_at: u64,
}

/// The last record published under a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredIpnsRecord {
    /// The path the record points at, `/ipfs/<cid>`.
    pub value: String,
    pub sequence: u64,
    /// Unix seconds: the record is not valid after this.
    pub valid_until: u64,
    /// Unix seconds: when the record was made, and so when it was last sent out for the first
    /// time; a republish sends the same record again and keeps it.
    pub made_at: u64,
    /// The signed record, as the DHT stores it.
    pub bytes: Vec<u8>,
}

/// A key a scope holds, with its last record if it has published.
#[derive(Clone, PartialEq, Eq)]
pub struct IpnsKeyRow {
    pub label: String,
    /// The key's protobuf encoding. It leaves the store only to sign.
    pub keypair: Vec<u8>,
    pub created_at: u64,
    pub record: Option<StoredIpnsRecord>,
}

impl fmt::Debug for IpnsKeyRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IpnsKeyRow")
            .field("label", &self.label)
            .field("keypair", &"<redacted>")
            .field("created_at", &self.created_at)
            .field("record", &self.record)
            .finish()
    }
}

/// What the move of the plain keys of an earlier version came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LegacyKeys {
    /// Keys sealed into `keys.db` and taken out of the cache database.
    pub moved: usize,
    /// A plain key is still in the cache database, or may still be in its journal.
    pub plain_left: bool,
}

pub(crate) fn create_tables(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS provided (
            partition TEXT NOT NULL,
            root BLOB NOT NULL,
            created_at INTEGER NOT NULL,
            PRIMARY KEY (partition, root)
        ) WITHOUT ROWID;
        "#,
    )
}

impl SqliteBlockStore {
    fn publish_partition(&self) -> Result<String> {
        match &self.partition {
            BlockPartition::Shared => Ok(String::new()),
            BlockPartition::Keyed(key) => Ok(key.to_string()),
            BlockPartition::Discard => Err(StoreError::PinWithoutPartition),
        }
    }

    /// The node's own key, kept so the node keeps its name on the network across starts. The first
    /// call keeps `fresh` and every later one returns that first key. A key that an earlier version
    /// left in this database and that could not be moved is used as it is until it can be.
    pub fn node_identity(&self, fresh: &[u8]) -> Result<Vec<u8>> {
        if self.keys.mode() == KeyMode::Sealed {
            if let Some(kept) = self.keys.identity()? {
                return Ok(kept);
            }
            if let Some(legacy) = legacy_identity(self.conn.lock().read()) {
                return Ok(legacy);
            }
        }
        self.keys.node_identity(fresh)
    }

    /// Roots that a partition provides and still pins.
    pub fn provided_pinned_count(&self) -> Result<usize> {
        let count: i64 = self.conn.lock().read().query_row(
            "SELECT COUNT(*) FROM provided p
             WHERE EXISTS (SELECT 1 FROM pins WHERE partition = p.partition AND root = p.root)",
            [],
            |row| row.get(0),
        )?;
        Ok(count.max(0) as usize)
    }

    /// Whether any partition still pins `root`.
    pub fn is_root_pinned_anywhere(&self, root: &Cid) -> Result<bool> {
        Ok(self
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT 1 FROM pins WHERE root = ?1 LIMIT 1",
                params![block_key(root)],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// Whether `root` is the root of one of this partition's pins.
    pub fn is_pin_root(&self, root: &Cid) -> Result<bool> {
        let partition = self.publish_partition()?;
        Ok(self
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT 1 FROM pins WHERE partition = ?1 AND root = ?2",
                params![partition, block_key(root)],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// Marks `root` as provided by this partition. `root` must be the root of one of its pins, and
    /// the partition may provide `max` roots at most; providing a root again changes nothing.
    /// `false` when it was already provided.
    pub fn provide(&self, root: &Cid, max: usize) -> Result<bool> {
        let partition = self.publish_partition()?;
        let root_key = block_key(root);
        let mut db = self.conn.lock();
        let tx = db.write()?.transaction()?;
        let pinned = tx
            .query_row(
                "SELECT 1 FROM pins WHERE partition = ?1 AND root = ?2",
                params![&partition, &root_key],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if !pinned {
            return Err(StoreError::NotPinned(*root));
        }
        let held = tx
            .query_row(
                "SELECT 1 FROM provided WHERE partition = ?1 AND root = ?2",
                params![&partition, &root_key],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if held {
            return Ok(false);
        }
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM provided WHERE partition = ?1",
            params![&partition],
            |row| row.get(0),
        )?;
        if count as usize >= max {
            return Err(StoreError::PublishCap {
                what: "provided roots",
                max,
            });
        }
        tx.execute(
            "INSERT INTO provided(partition, root, created_at) VALUES (?1, ?2, ?3)",
            params![&partition, &root_key, now_secs() as i64],
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Stops providing `root`; `false` when this partition was not providing it.
    pub fn unprovide(&self, root: &Cid) -> Result<bool> {
        let partition = self.publish_partition()?;
        let removed = self.conn.lock().write()?.execute(
            "DELETE FROM provided WHERE partition = ?1 AND root = ?2",
            params![partition, block_key(root)],
        )?;
        Ok(removed > 0)
    }

    /// The roots this partition provides, oldest first.
    pub fn provided(&self) -> Result<Vec<ProvidedRoot>> {
        let partition = self.publish_partition()?;
        let db = self.conn.lock();
        let mut stmt = db.read().prepare(
            "SELECT root, created_at FROM provided WHERE partition = ?1 ORDER BY created_at ASC, root ASC",
        )?;
        let rows = stmt
            .query_map(params![partition], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(root, created_at)| {
                Ok(ProvidedRoot {
                    root: parse_cid(&root)?,
                    created_at: created_at.max(0) as u64,
                })
            })
            .collect()
    }

    /// Every root provided by any partition, with its partition. For the node's own start, which
    /// announces them all again; no caller reads another partition's rows through this.
    pub fn provided_everywhere(&self) -> Result<Vec<(String, Cid)>> {
        let db = self.conn.lock();
        let mut stmt = db
            .read()
            .prepare("SELECT partition, root FROM provided ORDER BY created_at ASC")?;
        let rows = stmt
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(partition, root)| Ok((partition, parse_cid(&root)?)))
            .collect()
    }

    /// Drops the provided roots whose pin is gone (a cache that was reset keeps no pins), and
    /// returns them.
    pub fn drop_unpinned_provides(&self) -> Result<Vec<(String, Cid)>> {
        let mut db = self.conn.lock();
        let tx = db.write()?.transaction()?;
        let gone: Vec<(String, Vec<u8>)> = {
            let mut stmt = tx.prepare(
                "SELECT p.partition, p.root FROM provided p
                 WHERE NOT EXISTS (SELECT 1 FROM pins WHERE partition = p.partition AND root = p.root)",
            )?;
            let rows = stmt
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            rows
        };
        for (partition, root) in &gone {
            tx.execute(
                "DELETE FROM provided WHERE partition = ?1 AND root = ?2",
                params![partition, root],
            )?;
        }
        tx.commit()?;
        gone.into_iter()
            .map(|(partition, root)| Ok((partition, parse_cid(&root)?)))
            .collect()
    }

    /// The bytes of a block that some partition provides, found by its CID: a block of a pinned
    /// DAG whose root is provided. A block that is only cached, or pinned but not provided, is
    /// never returned. This is what the node answers a peer's want from.
    pub fn provided_block(&self, cid: &Cid) -> Result<Option<Vec<u8>>> {
        let key = block_key(cid);
        let db = self.conn.lock();
        let conn = db.read();
        let partitions: Vec<String> = {
            let mut stmt = conn.prepare("SELECT DISTINCT partition FROM provided")?;
            let rows = stmt
                .query_map([], |row| row.get(0))?
                .collect::<std::result::Result<Vec<String>, _>>()?;
            rows
        };
        for partition in partitions {
            let row_key = BlockPartition::keyed(&partition)
                .unwrap_or(BlockPartition::Shared)
                .key_prefix()
                .into_iter()
                .chain(key.iter().copied())
                .collect::<Vec<u8>>();
            let data = conn
                .query_row(
                    "SELECT b.data FROM blocks b WHERE b.cid = ?1 AND EXISTS (
                         SELECT 1 FROM pin_blocks pb
                         JOIN provided pr ON pr.partition = pb.partition AND pr.root = pb.root
                         WHERE pb.partition = ?2 AND pb.cid = ?1)",
                    params![row_key, partition],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .optional()?;
            if data.is_some() {
                return Ok(data);
            }
        }
        Ok(None)
    }

    /// Moves the plain keys an earlier version kept in this database into `keys.db`, sealed. A
    /// row is taken out of this database only after its sealed copy was read back from `keys.db`
    /// and equals it byte for byte; a row that cannot be moved stays, untouched, and is tried at
    /// the next start. Nothing is touched when the keys are not `Sealed`. After the move the
    /// emptied tables are dropped with `secure_delete` on and the journal is truncated, so the
    /// plain bytes are not left in freed pages or in the journal.
    pub fn settle_legacy_keys(&self) -> LegacyKeys {
        let mut db = self.conn.lock();
        // It writes, so an open batch commits first; when that fails the tables are left as they are.
        let Ok(conn) = db.write() else {
            self.keys.set_plain_left(true);
            return LegacyKeys {
                moved: 0,
                plain_left: true,
            };
        };
        let conn: &Connection = conn;
        let tables = [table_exists(conn, "node_identity"), table_exists(conn, "ipns_keys")];
        if tables == [false, false] {
            self.keys.set_plain_left(false);
            return LegacyKeys {
                moved: 0,
                plain_left: false,
            };
        }
        if self.keys.mode() != KeyMode::Sealed {
            let left = legacy_rows(conn) > 0;
            self.keys.set_plain_left(left);
            return LegacyKeys {
                moved: 0,
                plain_left: left,
            };
        }
        let secure_before = conn
            .query_row("PRAGMA secure_delete", [], |row| row.get::<_, i64>(0))
            .unwrap_or(0);
        let scrubbing = conn.execute_batch("PRAGMA secure_delete = ON").is_ok();
        let mut moved = 0;
        if tables[0] {
            if let Some(plain) = legacy_identity(conn) {
                let sealed = self.keys.import_identity(&plain).unwrap_or(false);
                if sealed && conn.execute("DELETE FROM node_identity WHERE id = 1", []).is_ok() {
                    moved += 1;
                }
            }
        }
        if tables[1] {
            for row in legacy_ipns_rows(conn) {
                let sealed = self
                    .keys
                    .import_key(&row.scope, &row.label, &row.keypair, row.created_at, row.record.as_ref())
                    .unwrap_or(false);
                if sealed
                    && conn
                        .execute(
                            "DELETE FROM ipns_keys WHERE partition = ?1 AND label = ?2",
                            params![row.scope, row.label],
                        )
                        .is_ok()
                {
                    moved += 1;
                }
            }
        }
        for (table, present) in [("node_identity", tables[0]), ("ipns_keys", tables[1])] {
            if present && table_rows(conn, table) == 0 {
                let _ = conn.execute_batch(&format!("DROP TABLE {table}"));
            }
        }
        let truncated = conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get::<_, i64>(0))
            .map(|busy| busy == 0)
            .unwrap_or(false);
        if scrubbing {
            let _ = conn.execute_batch(&format!("PRAGMA secure_delete = {secure_before}"));
        }
        let left = legacy_rows(conn) > 0 || !truncated || !scrubbing;
        self.keys.set_plain_left(left);
        LegacyKeys {
            moved,
            plain_left: left,
        }
    }
}

pub(crate) struct LegacyIpnsRow {
    pub(crate) scope: String,
    pub(crate) label: String,
    pub(crate) keypair: Vec<u8>,
    pub(crate) created_at: u64,
    pub(crate) record: Option<StoredIpnsRecord>,
}

pub(crate) fn table_exists(conn: &Connection, name: &str) -> bool {
    conn.query_row(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
        params![name],
        |_| Ok(()),
    )
    .optional()
    .ok()
    .flatten()
    .is_some()
}

pub(crate) fn table_rows(conn: &Connection, table: &str) -> i64 {
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row.get(0))
        .unwrap_or(1)
}

/// Rows of the earlier version's tables that are still here.
fn legacy_rows(conn: &Connection) -> i64 {
    ["node_identity", "ipns_keys"]
        .into_iter()
        .filter(|table| table_exists(conn, table))
        .map(|table| table_rows(conn, table))
        .sum()
}

fn legacy_identity(conn: &Connection) -> Option<Vec<u8>> {
    if !table_exists(conn, "node_identity") {
        return None;
    }
    conn.query_row("SELECT keypair FROM node_identity WHERE id = 1", [], |row| row.get(0))
        .optional()
        .ok()
        .flatten()
}

pub(crate) fn legacy_ipns_rows(conn: &Connection) -> Vec<LegacyIpnsRow> {
    let Ok(mut stmt) = conn.prepare(
        "SELECT partition, label, keypair, created_at, value, sequence, valid_until, made_at, record
         FROM ipns_keys ORDER BY created_at ASC, partition ASC, label ASC",
    ) else {
        return Vec::new();
    };
    let rows = stmt.query_map([], |row| {
        let record: Option<Vec<u8>> = row.get(8)?;
        let record = match record {
            Some(bytes) => Some(StoredIpnsRecord {
                value: row.get(4)?,
                sequence: row.get::<_, i64>(5)?.max(0) as u64,
                valid_until: row.get::<_, i64>(6)?.max(0) as u64,
                made_at: row.get::<_, i64>(7)?.max(0) as u64,
                bytes,
            }),
            None => None,
        };
        Ok(LegacyIpnsRow {
            scope: row.get(0)?,
            label: row.get(1)?,
            keypair: row.get(2)?,
            created_at: row.get::<_, i64>(3)?.max(0) as u64,
            record,
        })
    });
    match rows {
        Ok(rows) => rows.filter_map(|row| row.ok()).collect(),
        Err(_) => Vec::new(),
    }
}

fn parse_cid(bytes: &[u8]) -> Result<Cid> {
    Cid::try_from(bytes).map_err(|err| CoreError::InvalidCid(err.to_string()).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use orivon_ipfs_core::{cid_from_data, CODEC_RAW};

    fn store() -> SqliteBlockStore {
        SqliteBlockStore::in_memory(64 * 1024 * 1024).unwrap()
    }

    fn part(store: &SqliteBlockStore, key: &str) -> SqliteBlockStore {
        store.scoped(BlockPartition::keyed(key).unwrap())
    }

    /// A one-block pin in `store`'s partition.
    fn pinned(store: &SqliteBlockStore, text: &[u8]) -> Cid {
        let cid = cid_from_data(CODEC_RAW, text);
        store.put_block(&cid, text).unwrap();
        store.pin(&cid, &[cid], u64::MAX).unwrap();
        cid
    }

    #[test]
    fn only_a_pinned_root_can_be_provided_and_a_repeat_changes_nothing() {
        let store = store();
        let a = part(&store, "a");
        let loose = cid_from_data(CODEC_RAW, b"loose");
        a.put_block(&loose, b"loose").unwrap();
        assert!(matches!(a.provide(&loose, 4), Err(StoreError::NotPinned(_))));
        let root = pinned(&a, b"site");
        assert!(a.provide(&root, 4).unwrap());
        assert!(!a.provide(&root, 4).unwrap());
        assert_eq!(a.provided().unwrap().len(), 1);
        assert!(a.unprovide(&root).unwrap());
        assert!(!a.unprovide(&root).unwrap());
    }

    #[test]
    fn a_partition_provides_no_more_than_its_cap() {
        let store = store();
        let a = part(&store, "a");
        let one = pinned(&a, b"one");
        let two = pinned(&a, b"two");
        assert!(a.provide(&one, 1).unwrap());
        assert!(matches!(
            a.provide(&two, 1),
            Err(StoreError::PublishCap { max: 1, .. })
        ));
        assert!(a.provide(&one, 1).is_ok(), "a root already provided is not counted again");
        let b = part(&store, "b");
        let other = pinned(&b, b"other");
        assert!(b.provide(&other, 1).unwrap(), "the cap is each partition's own");
    }

    #[test]
    fn a_partition_sees_only_what_it_provides() {
        let store = store();
        let a = part(&store, "a");
        let b = part(&store, "b");
        let mine = pinned(&a, b"mine");
        a.provide(&mine, 4).unwrap();
        assert!(b.provided().unwrap().is_empty());
        assert!(!b.unprovide(&mine).unwrap());
        assert!(matches!(b.provide(&mine, 4), Err(StoreError::NotPinned(_))));
        assert_eq!(a.provided().unwrap().len(), 1);
    }

    #[test]
    fn only_the_blocks_of_a_provided_pin_can_be_read_by_cid() {
        let store = store();
        let a = part(&store, "a");
        let provided = pinned(&a, b"provided block");
        let pinned_only = pinned(&a, b"pinned only");
        let cached = cid_from_data(CODEC_RAW, b"cached");
        a.put_block(&cached, b"cached").unwrap();
        a.provide(&provided, 4).unwrap();
        assert_eq!(
            store.provided_block(&provided).unwrap().as_deref(),
            Some(&b"provided block"[..])
        );
        assert!(store.provided_block(&pinned_only).unwrap().is_none());
        assert!(store.provided_block(&cached).unwrap().is_none());
        a.unprovide(&provided).unwrap();
        assert!(store.provided_block(&provided).unwrap().is_none());
    }

    #[test]
    fn a_block_provided_by_one_partition_is_not_read_through_another_that_only_pins_it() {
        let store = store();
        let a = part(&store, "a");
        let b = part(&store, "b");
        let in_a = pinned(&a, b"same bytes");
        let in_b = pinned(&b, b"same bytes");
        assert_eq!(in_a, in_b);
        a.provide(&in_a, 4).unwrap();
        assert!(store.provided_block(&in_a).unwrap().is_some());
        a.unprovide(&in_a).unwrap();
        assert!(store.provided_block(&in_a).unwrap().is_none(), "b only pins it");
    }

    #[test]
    fn provides_whose_pin_is_gone_are_dropped() {
        let store = store();
        let a = part(&store, "a");
        let root = pinned(&a, b"site");
        a.provide(&root, 4).unwrap();
        assert!(store.drop_unpinned_provides().unwrap().is_empty());
        a.unpin(&root).unwrap();
        assert_eq!(
            store.drop_unpinned_provides().unwrap(),
            vec![("a".to_string(), root)]
        );
        assert!(a.provided().unwrap().is_empty());
    }

    #[test]
    fn a_root_is_counted_and_found_pinned_in_any_partition_until_the_last_pin_goes() {
        let store = store();
        let a = part(&store, "a");
        let b = part(&store, "b");
        let in_a = pinned(&a, b"same bytes");
        let in_b = pinned(&b, b"same bytes");
        assert_eq!(in_a, in_b);
        let alone = pinned(&b, b"alone");
        assert_eq!(store.provided_pinned_count().unwrap(), 0);
        a.provide(&in_a, 4).unwrap();
        b.provide(&alone, 4).unwrap();
        assert_eq!(store.provided_pinned_count().unwrap(), 2);
        assert!(store.is_root_pinned_anywhere(&in_a).unwrap());
        a.unpin(&in_a).unwrap();
        assert!(store.is_root_pinned_anywhere(&in_a).unwrap(), "b still pins it");
        assert_eq!(store.provided_pinned_count().unwrap(), 1, "a's provide has no pin left");
        b.unpin(&in_b).unwrap();
        assert!(!store.is_root_pinned_anywhere(&in_a).unwrap());
        let loose = cid_from_data(CODEC_RAW, b"loose");
        assert!(!store.is_root_pinned_anywhere(&loose).unwrap());
    }
}
