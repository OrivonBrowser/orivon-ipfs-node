//! Tests of the cache rows (providers found for a CID, resolved names) and the
//! batch: they join it where the store is held exclusively and commit alone where it is held shared,
//! an expired row is deleted inside the batch, and `sweep_expired` removes what nobody reads again.

use super::*;
use crate::kept_size_tests::{no_sync, steps_of};
use orivon_ipfs_core::{cid_from_data, CODEC_RAW};
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;

const CAP: u64 = 64 * 1024 * 1024;
const DOTFILE: Option<&str> = Some("unix-dotfile");
const TARGET: &str = "/ipfs/bafkqaddwgevxmmraojswg33smq";
const LONG: Duration = Duration::from_secs(600);

fn open(path: &Path, locking: Locking) -> SqliteBlockStore {
    SqliteBlockStore::open_with(path, CAP, locking, DOTFILE).unwrap()
}

fn lock_of(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.lock", path.display()))
}

fn block(n: usize) -> (Cid, Vec<u8>) {
    let data = format!("cache rows test block {n}").repeat(20).into_bytes();
    (cid_from_data(CODEC_RAW, &data), data)
}

fn commits_of(store: &SqliteBlockStore) -> Arc<AtomicUsize> {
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
    commits
}

fn never_old(store: &SqliteBlockStore) {
    store.conn.lock().max_age = Duration::from_secs(3600);
}

fn batch_open(store: &SqliteBlockStore) -> bool {
    store.conn.lock().batch_open()
}

/// How many rows a table holds, read inside the transaction that may be open.
fn rows_in(store: &SqliteBlockStore, table: &str) -> i64 {
    store
        .conn
        .lock()
        .read()
        .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
}

/// A copy of what is on disk right now, the lock directory included: what a kill leaves.
fn image_of(dir: &Path) -> tempfile::TempDir {
    let image = tempfile::tempdir().unwrap();
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let to = image.path().join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            std::fs::create_dir(&to).unwrap();
        } else {
            std::fs::copy(entry.path(), &to).unwrap();
        }
    }
    image
}

/// The cache writes, each with what reads the row back.
type Write = fn(&SqliteBlockStore, &Cid);
type Read = fn(&SqliteBlockStore, &Cid) -> bool;

fn cache_writes() -> Vec<(&'static str, Write, Read)> {
    vec![
        (
            "put_provider_records",
            |store, cid| store.put_provider_records(cid, &[], LONG).unwrap(),
            |store, cid| store.get_provider_records(cid).unwrap().is_some(),
        ),
        (
            "put_name_record",
            |store, _| store.put_name_record("example.eth", TARGET, LONG).unwrap(),
            |store, _| store.get_name_record("example.eth").unwrap().is_some(),
        ),
    ]
}

#[test]
fn a_cache_row_joins_the_open_batch_and_commits_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    let store = open(&path, Locking::Exclusive);
    never_old(&store);
    let commits = commits_of(&store);
    let (cid, data) = block(0);
    store.put_block(&cid, &data).unwrap();
    assert!(batch_open(&store));
    for (what, write, read) in cache_writes() {
        write(&store, &cid);
        assert_eq!(commits.load(Ordering::SeqCst), 0, "{what} commits nothing");
        assert!(batch_open(&store), "{what}: the batch is still open");
        assert!(
            read(&store, &cid),
            "{what}: the row is read back through the same store"
        );
    }
    assert_eq!(
        commits.load(Ordering::SeqCst),
        0,
        "and the reads commit nothing"
    );
    // Before the commit a copy of the disk has none of it.
    let image = image_of(dir.path());
    let copy = image.path().join("blocks.db");
    std::fs::remove_dir(lock_of(&copy)).unwrap();
    let earlier = open(&copy, Locking::Exclusive);
    assert_eq!(
        rows_in(&earlier, "provider_cache") + rows_in(&earlier, "name_cache"),
        0,
        "not on disk yet"
    );
    drop(earlier);

    store.flush().unwrap();
    assert_eq!(
        commits.load(Ordering::SeqCst),
        1,
        "one commit for the block and its cache rows"
    );
    let image = image_of(dir.path());
    let copy = image.path().join("blocks.db");
    std::fs::remove_dir(lock_of(&copy)).unwrap();
    let next = open(&copy, Locking::Exclusive);
    for (what, _, read) in cache_writes() {
        assert!(read(&next, &cid), "{what}: on disk after the commit");
    }
}

#[test]
fn a_cache_row_alone_opens_a_batch_and_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("blocks.db"), Locking::Exclusive);
    never_old(&store);
    let opened = Arc::new(AtomicUsize::new(0));
    let counted = opened.clone();
    store.on_batch_opened(Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    let commits = commits_of(&store);
    let (cid, _) = block(1);
    assert!(store.batch_age().is_none());
    store.put_provider_records(&cid, &[], LONG).unwrap();
    store.put_name_record("example.eth", TARGET, LONG).unwrap();
    assert_eq!(
        opened.load(Ordering::SeqCst),
        1,
        "two rows, one batch, announced once"
    );
    assert!(batch_open(&store) && store.batch_age().is_some());
    assert_eq!(commits.load(Ordering::SeqCst), 0);
    store.flush().unwrap();
    assert!(store.batch_age().is_none());
}

#[test]
fn an_expired_row_is_deleted_inside_the_batch_by_the_read_that_finds_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("blocks.db"), Locking::Exclusive);
    never_old(&store);
    let (cid, data) = block(2);
    store
        .put_provider_records(&cid, &[], Duration::ZERO)
        .unwrap();
    store
        .put_name_record("gone.eth", TARGET, Duration::from_secs(1))
        .unwrap();
    store.put_block(&cid, &data).unwrap();
    store
        .conn
        .lock()
        .read()
        .execute("UPDATE name_cache SET expires_at = 0", [])
        .unwrap();
    store.flush().unwrap();
    let commits = commits_of(&store);
    // A block put opens the batch the deletes below must not end.
    let (other, other_data) = block(3);
    store.put_block(&other, &other_data).unwrap();
    assert!(batch_open(&store));

    assert!(store.get_provider_records(&cid).unwrap().is_none());
    assert!(store.get_name_record("gone.eth").unwrap().is_none());
    assert_eq!(
        commits.load(Ordering::SeqCst),
        0,
        "no delete committed the batch"
    );
    assert!(batch_open(&store));
    for table in EXPIRING_TABLES {
        assert_eq!(rows_in(&store, table), 0, "{table}: the row went");
    }
    store.flush().unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 1);
}

#[test]
fn held_shared_each_cache_write_commits_alone_and_a_second_connection_sees_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    let first = open(&path, Locking::Shared);
    let second = open(&path, Locking::Shared);
    let commits = commits_of(&first);
    let (cid, _) = block(4);
    for (what, write, read) in cache_writes() {
        let before = commits.load(Ordering::SeqCst);
        write(&first, &cid);
        assert!(commits.load(Ordering::SeqCst) > before, "{what} commits");
        assert!(!batch_open(&first), "{what}: nothing is batched");
        assert!(
            read(&second, &cid),
            "{what}: another connection sees the row when the call returns"
        );
    }
    // An expired row's delete commits too.
    first
        .put_provider_records(&cid, &[], Duration::ZERO)
        .unwrap();
    let before = commits.load(Ordering::SeqCst);
    assert!(first.get_provider_records(&cid).unwrap().is_none());
    assert!(commits.load(Ordering::SeqCst) > before);
    assert_eq!(rows_in(&second, "provider_cache"), 0);
    assert_eq!(first.sweep_expired(10).unwrap(), 0);
}

#[test]
fn a_batch_that_is_dropped_takes_its_cache_rows_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("blocks.db"), Locking::Exclusive);
    never_old(&store);
    let (kept, _) = block(5);
    store.put_provider_records(&kept, &[], LONG).unwrap();
    store.put_name_record("kept.eth", TARGET, LONG).unwrap();
    store.flush().unwrap();

    store.conn.lock().read().commit_hook(Some(|| true)).unwrap();
    let (lost, lost_data) = block(6);
    store.put_block(&lost, &lost_data).unwrap();
    for (_, write, read) in cache_writes() {
        write(&store, &lost);
        assert!(read(&store, &lost), "the batch that is open holds the row");
    }
    assert!(
        store.flush().is_err(),
        "the commit is refused and the batch dropped"
    );
    assert!(!batch_open(&store));
    for (what, _, read) in cache_writes() {
        assert!(
            !read(&store, &lost),
            "{what}: the store answers as if it was never written"
        );
    }
    assert!(!store.has_block(&lost).unwrap());
    assert!(
        store.get_provider_records(&kept).unwrap().is_some(),
        "what an earlier batch committed stays"
    );
    assert!(store.get_name_record("kept.eth").unwrap().is_some());
    store
        .conn
        .lock()
        .read()
        .commit_hook(None::<fn() -> bool>)
        .unwrap();
    assert_eq!(
        store.total_bytes().unwrap(),
        0,
        "the dropped batch's block is not counted"
    );
}

#[test]
fn a_kill_loses_the_open_batchs_cache_rows_and_keeps_every_committed_one() {
    let live = tempfile::tempdir().unwrap();
    let store = open(&live.path().join("blocks.db"), Locking::Exclusive);
    never_old(&store);
    let (cid, data) = block(7);
    store.put_block(&cid, &data).unwrap();
    store
        .put_name_record("committed.eth", TARGET, LONG)
        .unwrap();
    store.flush().unwrap();
    store.put_name_record("open.eth", TARGET, LONG).unwrap();
    let (looked_up, _) = block(8);
    store.put_provider_records(&looked_up, &[], LONG).unwrap();
    assert!(batch_open(&store));
    let image = image_of(live.path());
    drop(store);

    let dead = image.path().join("blocks.db");
    std::fs::remove_dir(lock_of(&dead)).unwrap();
    let next = open(&dead, Locking::Exclusive);
    assert!(next.has_block(&cid).unwrap());
    assert!(next.get_name_record("committed.eth").unwrap().is_some());
    assert!(next.get_name_record("open.eth").unwrap().is_none());
    assert!(next.get_provider_records(&looked_up).unwrap().is_none());
}

/// Puts `count` rows into each table that expire at `expires_at`, in one transaction.
fn fill(store: &SqliteBlockStore, prefix: &str, count: u64, expires_at: i64) {
    let mut db = store.conn.lock();
    let tx = db.write().unwrap().transaction().unwrap();
    // A row written later than now is of a clock since set back.
    let written = expires_at.min(now_secs() as i64);
    for n in 0..count {
        tx.execute(
            "INSERT INTO provider_cache(cid, providers_json, expires_at) VALUES (?1, '[]', ?2)",
            params![format!("{prefix}-{n}").into_bytes(), expires_at],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO name_cache(name, resolved_target, expires_at, updated_at) VALUES (?1, ?2, ?3, ?4)",
            params![format!("{prefix}-{n}"), TARGET, expires_at, written],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

#[test]
fn sweep_expired_removes_only_expired_rows_at_most_the_limit_a_table() {
    for locking in [Locking::Exclusive, Locking::Shared] {
        let dir = tempfile::tempdir().unwrap();
        let store = open(&dir.path().join("blocks.db"), locking);
        let now = now_secs() as i64;
        fill(&store, "expired", 10, now - 5);
        fill(&store, "live", 7, now + 600);
        fill(&store, "edge", 1, now);
        for table in EXPIRING_TABLES {
            assert_eq!(rows_in(&store, table), 18, "{locking:?} {table}");
        }
        assert_eq!(store.sweep_expired(0).unwrap(), 0);
        assert_eq!(
            store.sweep_expired(3).unwrap(),
            6,
            "{locking:?}: three of each of the two tables"
        );
        for table in EXPIRING_TABLES {
            assert_eq!(rows_in(&store, table), 15, "{locking:?} {table}");
        }
        // The oldest go first, and the live rows are never touched.
        assert_eq!(
            store.sweep_expired(256).unwrap(),
            2 * 8,
            "{locking:?}: the rest of the expired rows"
        );
        for table in EXPIRING_TABLES {
            assert_eq!(
                rows_in(&store, table),
                7,
                "{locking:?} {table}: only the live rows"
            );
            let live: i64 = store
                .conn
                .lock()
                .read()
                .query_row(
                    &format!("SELECT COUNT(*) FROM {table} WHERE expires_at > ?1"),
                    [now],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(live, 7);
        }
        assert_eq!(
            store.sweep_expired(256).unwrap(),
            0,
            "nothing left to sweep"
        );
        assert!(store.get_name_record("live-0").unwrap().is_some());
    }
}

#[test]
fn a_sweep_joins_the_batch_and_costs_no_commit_of_its_own() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("blocks.db"), Locking::Exclusive);
    never_old(&store);
    fill(&store, "expired", 5, now_secs() as i64 - 5);
    let commits = commits_of(&store);
    let (cid, data) = block(8);
    store.put_block(&cid, &data).unwrap();
    assert_eq!(store.sweep_expired(256).unwrap(), 10);
    assert_eq!(commits.load(Ordering::SeqCst), 0);
    assert!(batch_open(&store));
    store.flush().unwrap();
    assert_eq!(
        commits.load(Ordering::SeqCst),
        1,
        "the sweep and the block, one commit"
    );
}

fn plan(store: &SqliteBlockStore, sql: &str) -> Vec<String> {
    let db = store.conn.lock();
    let mut stmt = db
        .read()
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap();
    stmt.query_map(params![0i64, 1i64], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap()
}

#[test]
fn a_sweep_finds_the_expired_rows_by_an_index_and_its_work_does_not_grow_with_the_live_ones() {
    let store = SqliteBlockStore::in_memory(CAP).unwrap();
    for table in EXPIRING_TABLES {
        let sql = format!(
            "DELETE FROM {table} WHERE rowid IN
             (SELECT rowid FROM {table} WHERE expires_at <= ?1 ORDER BY expires_at LIMIT ?2)"
        );
        let lines = plan(&store, &sql);
        assert!(
            lines
                .iter()
                .any(|line| line.contains(&format!("INDEX {table}_expires_at"))),
            "{table}: the sweep reads the index of expiry times: {lines:?}"
        );
        assert!(
            !lines
                .iter()
                .any(|line| line.starts_with("SCAN") || line.contains("TEMP B-TREE")),
            "{table}: no scan of the table and no sort: {lines:?}"
        );
    }

    let steps_with = |live: u64| -> u64 {
        let dir = tempfile::tempdir().unwrap();
        let store = no_sync(open(&dir.path().join("blocks.db"), Locking::Exclusive));
        let now = now_secs() as i64;
        fill(&store, "live", live, now + 600);
        fill(&store, "expired", 40, now - 5);
        let steps = steps_of(&store, || assert_eq!(store.sweep_expired(256).unwrap(), 80));
        store.flush().unwrap();
        steps
    };
    let (small, large) = (steps_with(200), steps_with(20_000));
    eprintln!("a sweep of 80 expired rows took {small} steps among 200 live rows a table and {large} among 20,000");
    assert!(small > 0);
    assert!(
        large <= 2 * small,
        "{small} steps among 200 live rows, {large} among 20,000"
    );
}

#[test]
fn an_earlier_builds_file_opens_and_gets_the_indexes_of_expiry_times() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    {
        let store = open(&path, Locking::Exclusive);
        let now = now_secs() as i64;
        fill(&store, "expired", 6, now - 5);
        fill(&store, "live", 3, now + 600);
        // The file as a build without the indexes left it: the same schema version, no index of expiry times.
        let mut db = store.conn.lock();
        for table in EXPIRING_TABLES {
            db.write()
                .unwrap()
                .execute_batch(&format!("DROP INDEX {table}_expires_at"))
                .unwrap();
        }
    }
    let indexes = |path: &Path| -> Vec<String> {
        let conn = Connection::open_with_flags_and_vfs(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY,
            DOTFILE.unwrap(),
        )
        .unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE '%_expires_at'",
            )
            .unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|row| row.unwrap())
            .collect()
    };
    assert!(indexes(&path).is_empty());

    let store = open(&path, Locking::Exclusive);
    let version: String = store
        .conn
        .lock()
        .read()
        .query_row(
            "SELECT value FROM metadata WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        version, SCHEMA_VERSION,
        "the schema version is the one an earlier build has"
    );
    for table in EXPIRING_TABLES {
        assert_eq!(rows_in(&store, table), 9, "{table}: its rows are kept");
    }
    assert_eq!(store.sweep_expired(256).unwrap(), 12);
    drop(store);
    let made = indexes(&path);
    for table in EXPIRING_TABLES {
        assert!(
            made.contains(&format!("{table}_expires_at")),
            "{table}: {made:?}"
        );
    }
    // An earlier build opens it again, and SQLite keeps the indexes it does not know current for it.
    let earlier = open(&path, Locking::Shared);
    earlier
        .put_provider_records(&block(9).0, &[], LONG)
        .unwrap();
    assert_eq!(rows_in(&earlier, "provider_cache"), 4);
}
