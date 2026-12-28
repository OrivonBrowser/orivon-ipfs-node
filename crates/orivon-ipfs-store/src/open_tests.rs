//! Tests of how a store opens: a new one is made in one commit, one that is up to date is not
//! written to, and one that was left unfinished, lacks a part or has another version is completed in
//! one commit. The file layer is `unix-dotfile`, the one the build for WASI has.

use super::*;
use orivon_ipfs_core::{cid_from_data, CODEC_RAW};
use std::collections::BTreeSet;
use std::sync::atomic::AtomicUsize;

const CAP: u64 = 64 * 1024 * 1024;
const DOTFILE: Option<&str> = Some("unix-dotfile");

/// Every way a store is held through the file layer of the build for WASI: exclusively, as that
/// build holds it, and shared, as an earlier build did.
const WAYS: [(Locking, Option<&str>); 2] =
    [(Locking::Exclusive, DOTFILE), (Locking::Shared, DOTFILE)];

const OBJECTS: [&str; 13] = [
    "metadata",
    "blocks",
    "blocks_last_accessed",
    "blocks_size",
    "provider_cache",
    "provider_cache_expires_at",
    "name_cache",
    "name_cache_updated_at",
    "name_cache_expires_at",
    "pins",
    "pin_blocks",
    "pin_blocks_cid",
    "provided",
];

/// How many commits `init` makes on the file at `path`: the connection is made, the hook goes on it,
/// and then `init` runs, as `open_with` runs it. The store is returned open.
fn init_commits(path: &Path, locking: Locking, vfs: Option<&str>) -> (SqliteBlockStore, usize) {
    let store = SqliteBlockStore::connect(path, CAP, locking, vfs).unwrap();
    let commits = Arc::new(AtomicUsize::new(0));
    let counted = commits.clone();
    store
        .conn
        .lock()
        .read()
        .commit_hook(Some(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            false
        }))
        .unwrap();
    store.init(locking).unwrap();
    let made = commits.load(Ordering::SeqCst);
    (store, made)
}

fn open(path: &Path, locking: Locking, vfs: Option<&str>) -> SqliteBlockStore {
    SqliteBlockStore::open_with(path, CAP, locking, vfs).unwrap()
}

/// Every table and index the store keeps, by name; the ones SQLite makes for a key are left out.
fn objects(store: &SqliteBlockStore) -> BTreeSet<String> {
    let db = store.conn.lock();
    let mut statement = db
        .read()
        .prepare("SELECT name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'")
        .unwrap();
    statement
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(|name| name.unwrap())
        .collect()
}

fn expected_objects() -> BTreeSet<String> {
    OBJECTS.iter().map(|name| name.to_string()).collect()
}

/// What the schema is: each object and the statement that made it, its spaces and line breaks
/// aside (the statements of two builds are indented as their sources are).
fn schema(store: &SqliteBlockStore) -> Vec<(String, String, String, Option<String>)> {
    let db = store.conn.lock();
    let mut statement = db
        .read()
        .prepare("SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY name")
        .unwrap();
    statement
        .query_map([], |row| {
            let sql: Option<String> = row.get(3)?;
            let sql = sql.map(|sql| sql.split_whitespace().collect::<Vec<_>>().join(" "));
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, sql))
        })
        .unwrap()
        .map(|row| row.unwrap())
        .collect()
}

fn version(store: &SqliteBlockStore) -> Option<String> {
    store
        .conn
        .lock()
        .read()
        .query_row(
            "SELECT value FROM metadata WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .optional()
        .unwrap()
}

fn block(n: usize) -> (Cid, Vec<u8>) {
    let data = format!("block number {n}").repeat(40).into_bytes();
    (cid_from_data(CODEC_RAW, &data), data)
}

/// A store with a block, a pin, a provider row and a name row in it, closed.
fn filled(path: &Path, locking: Locking, vfs: Option<&str>) {
    let store = open(path, locking, vfs);
    let (cid, data) = block(1);
    let site = store.scoped(BlockPartition::keyed("site").unwrap());
    site.put_block(&cid, &data).unwrap();
    site.pin(&cid, &[cid], 1 << 20).unwrap();
    store
        .put_provider_records(&cid, &[], Duration::from_secs(60))
        .unwrap();
    store
        .put_name_record(
            "example.eth",
            "/ipfs/bafkqaddwgevxmmraojswg33smq",
            Duration::from_secs(60),
        )
        .unwrap();
    store.flush().unwrap();
}

fn raw(path: &Path, vfs: Option<&str>) -> Connection {
    match vfs {
        Some(vfs) => Connection::open_with_flags_and_vfs(path, OpenFlags::default(), vfs).unwrap(),
        None => Connection::open(path).unwrap(),
    }
}

#[test]
fn a_new_store_is_made_in_one_commit_and_has_every_table_and_index() {
    for (locking, vfs) in WAYS {
        let dir = tempfile::tempdir().unwrap();
        let (store, commits) = init_commits(&dir.path().join("blocks.db"), locking, vfs);
        assert_eq!(commits, 1, "{locking:?} {vfs:?}");
        assert_eq!(objects(&store), expected_objects(), "{locking:?} {vfs:?}");
        assert_eq!(version(&store).as_deref(), Some(SCHEMA_VERSION));
        let (cid, data) = block(2);
        store.put_block(&cid, &data).unwrap();
        assert_eq!(store.block_count().unwrap(), 1, "{locking:?} {vfs:?}");
    }
}

#[test]
fn held_shared_in_a_write_ahead_log_the_schema_is_still_one_commit() {
    // The build's own file layer keeps a store held shared in a write-ahead log, and the switch to it is
    // a pragma, which cannot be in a transaction: it is the one commit that comes before.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    {
        let conn = raw(&path, None);
        let mode: String = conn
            .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
    }

    let (store, commits) = init_commits(&path, Locking::Shared, None);

    assert_eq!(commits, 1);
    assert_eq!(objects(&store), expected_objects());
    let (_, again) = init_commits(&path, Locking::Shared, None);
    assert_eq!(
        again, 0,
        "and a store that is up to date commits nothing in this mode either"
    );
}

#[test]
fn a_store_at_the_current_version_opens_without_a_commit_and_leaves_its_file_as_it_was() {
    for (locking, vfs) in WAYS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        filled(&path, locking, vfs);
        let before = std::fs::read(&path).unwrap();

        let (store, commits) = init_commits(&path, locking, vfs);

        assert_eq!(commits, 0, "{locking:?} {vfs:?}");
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "{locking:?} {vfs:?}: the open wrote nothing to the file"
        );
        assert_eq!(store.block_count().unwrap(), 1, "its rows are kept");
        assert_eq!(objects(&store), expected_objects());
    }
}

#[test]
fn a_file_cut_short_after_its_metadata_table_opens_and_is_completed_in_one_commit() {
    for (locking, vfs) in WAYS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        raw(&path, vfs)
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL);",
            )
            .unwrap();

        let (store, commits) = init_commits(&path, locking, vfs);

        assert_eq!(commits, 1, "{locking:?} {vfs:?}");
        assert_eq!(objects(&store), expected_objects(), "{locking:?} {vfs:?}");
        assert_eq!(version(&store).as_deref(), Some(SCHEMA_VERSION));
    }
}

#[test]
fn a_file_with_tables_and_no_version_row_opens_and_is_completed_in_one_commit() {
    for (locking, vfs) in WAYS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        filled(&path, locking, vfs);
        {
            // The file as a creation cut short left it: some tables, metadata without the version row,
            // and the tables a later statement makes missing.
            let store = open(&path, locking, vfs);
            let mut db = store.conn.lock();
            db.write()
                .unwrap()
                .execute_batch(
                    "DELETE FROM metadata WHERE key = 'schema_version';
                     DROP TABLE name_cache; DROP TABLE pin_blocks; DROP TABLE pins; DROP TABLE provided;",
                )
                .unwrap();
        }

        let (store, commits) = init_commits(&path, locking, vfs);

        assert_eq!(commits, 1, "{locking:?} {vfs:?}");
        assert_eq!(objects(&store), expected_objects(), "{locking:?} {vfs:?}");
        assert_eq!(version(&store).as_deref(), Some(SCHEMA_VERSION));
        assert_eq!(
            store.block_count().unwrap(),
            0,
            "its rows are gone, as with any version but this one"
        );
    }
}

#[test]
fn a_file_at_an_older_version_loses_its_rows_and_is_completed_in_one_commit() {
    for (locking, vfs) in WAYS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        filled(&path, locking, vfs);
        {
            let store = open(&path, locking, vfs);
            store
                .conn
                .lock()
                .write()
                .unwrap()
                .execute(
                    "UPDATE metadata SET value = '1' WHERE key = 'schema_version'",
                    [],
                )
                .unwrap();
        }

        let (store, commits) = init_commits(&path, locking, vfs);

        assert_eq!(commits, 1, "{locking:?} {vfs:?}");
        assert_eq!(objects(&store), expected_objects(), "{locking:?} {vfs:?}");
        assert_eq!(version(&store).as_deref(), Some(SCHEMA_VERSION));
        assert_eq!(store.block_count().unwrap(), 0);
        let rows: i64 = store
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT (SELECT COUNT(*) FROM provider_cache) + (SELECT COUNT(*) FROM name_cache) + (SELECT COUNT(*) FROM pin_blocks)",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rows, 0, "the rows of the older version are gone");
    }
}

#[test]
fn a_file_that_lacks_an_index_or_a_table_keeps_its_rows_and_gets_them_in_one_commit() {
    for (locking, vfs) in WAYS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        filled(&path, locking, vfs);
        {
            // The same schema version, as a build without the index of sizes and the indexes of
            // expiry times left it, and a pin table dropped.
            let store = open(&path, locking, vfs);
            let mut db = store.conn.lock();
            db.write()
                .unwrap()
                .execute_batch(
                    "DROP INDEX blocks_size; DROP INDEX name_cache_expires_at;
                     DROP INDEX provider_cache_expires_at; DROP TABLE pin_blocks;",
                )
                .unwrap();
        }

        let (store, commits) = init_commits(&path, locking, vfs);

        assert_eq!(commits, 1, "{locking:?} {vfs:?}");
        assert_eq!(objects(&store), expected_objects(), "{locking:?} {vfs:?}");
        assert_eq!(store.block_count().unwrap(), 1, "its blocks are kept");
        assert!(store.get_name_record("example.eth").unwrap().is_some());
    }
}

// What the build before this one runs on a store it opens, statement by statement.
const EARLIER_BUILD_SCHEMA: &str = r#"
    CREATE TABLE IF NOT EXISTS metadata (
        key TEXT PRIMARY KEY NOT NULL,
        value TEXT NOT NULL
    );
    INSERT INTO metadata(key, value) VALUES ('schema_version', '2')
        ON CONFLICT(key) DO UPDATE SET value = excluded.value;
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
    DROP TABLE IF EXISTS bad_providers;
    DROP TABLE IF EXISTS misbehaving_providers;
    CREATE TABLE IF NOT EXISTS provider_cache (
        cid BLOB PRIMARY KEY NOT NULL,
        providers_json TEXT NOT NULL,
        expires_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS name_cache (
        name TEXT PRIMARY KEY NOT NULL,
        resolved_target TEXT NOT NULL,
        expires_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS name_cache_updated_at
        ON name_cache(updated_at);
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
    CREATE TABLE IF NOT EXISTS provided (
        partition TEXT NOT NULL,
        root BLOB NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (partition, root)
    ) WITHOUT ROWID;
"#;

// The tables an older build kept its marks on providers in.
const OLDER_BUILD_MARKS: &str = r#"
    CREATE TABLE bad_providers (
        peer_or_url TEXT PRIMARY KEY NOT NULL,
        reason TEXT NOT NULL,
        expires_at INTEGER NOT NULL
    );
    CREATE TABLE misbehaving_providers (
        peer_or_url TEXT PRIMARY KEY NOT NULL,
        reason TEXT NOT NULL,
        expires_at INTEGER NOT NULL
    );
    INSERT INTO bad_providers VALUES ('peer', 'timeout', 9999999999);
    INSERT INTO misbehaving_providers VALUES ('forger', 'wrong bytes', 9999999999);
"#;

#[test]
fn the_build_before_this_one_opens_its_store_and_this_one_opens_theirs() {
    for (locking, vfs) in WAYS {
        // This build makes a store, then the build before it runs its statements on it.
        let dir = tempfile::tempdir().unwrap();
        let ours = dir.path().join("ours.db");
        let made = open(&ours, locking, vfs);
        let (cid, data) = block(3);
        made.put_block(&cid, &data).unwrap();
        made.flush().unwrap();
        let ours_before = schema(&made);
        made.conn
            .lock()
            .write()
            .unwrap()
            .execute_batch(EARLIER_BUILD_SCHEMA)
            .unwrap();
        assert_eq!(
            schema(&made),
            ours_before,
            "{locking:?} {vfs:?}: the earlier build finds nothing to change"
        );
        assert_eq!(made.block_count().unwrap(), 1);
        drop(made);

        // The build before it makes a store: this one adds the indexes it lacks, in one commit, and
        // does so once.
        let theirs = dir.path().join("theirs.db");
        {
            let earlier = raw(&theirs, vfs);
            earlier.execute_batch(EARLIER_BUILD_SCHEMA).unwrap();
        }
        let (opened, commits) = init_commits(&theirs, locking, vfs);
        assert_eq!(commits, 1, "{locking:?} {vfs:?}");
        assert_eq!(
            schema(&opened),
            ours_before,
            "{locking:?} {vfs:?}: the same store from both"
        );
        drop(opened);
        assert_eq!(init_commits(&theirs, locking, vfs).1, 0);
    }
}

#[test]
fn a_store_with_an_older_builds_marks_loses_them_and_nothing_else() {
    for (locking, vfs) in WAYS {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        filled(&path, locking, vfs);
        {
            let store = open(&path, locking, vfs);
            let mut db = store.conn.lock();
            let conn = db.write().unwrap();
            conn.execute_batch(OLDER_BUILD_MARKS).unwrap();
        }

        let (store, commits) = init_commits(&path, locking, vfs);

        assert_eq!(commits, 1, "{locking:?} {vfs:?}");
        assert_eq!(objects(&store), expected_objects(), "{locking:?} {vfs:?}");
        assert_eq!(store.block_count().unwrap(), 1);
        let site = store.scoped(BlockPartition::keyed("site").unwrap());
        assert_eq!(site.pins().unwrap().len(), 1);
        assert!(store.get_name_record("example.eth").unwrap().is_some());
    }
}
