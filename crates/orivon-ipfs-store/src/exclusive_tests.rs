//! Tests of the block store held exclusively, as the build for WASI holds it. They open the file
//! through `unix-dotfile`, the file layer that build has, so that the files it makes are the files
//! here: a lock directory beside the database instead of byte-range locks. `Locking::Shared` through
//! that layer is how an earlier build opened the file.

use super::*;
use orivon_ipfs_core::{cid_from_data, CODEC_RAW};
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;

const CAP: u64 = 64 * 1024 * 1024;
const DOTFILE: Option<&str> = Some("unix-dotfile");

fn open(path: &Path, locking: Locking) -> Result<SqliteBlockStore> {
    SqliteBlockStore::open_with(path, CAP, locking, DOTFILE)
}

fn block(n: usize) -> (Cid, Vec<u8>) {
    let data = format!("block number {n}").repeat(40).into_bytes();
    (cid_from_data(CODEC_RAW, &data), data)
}

fn lock_of(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.lock", path.display()))
}

fn journal_mode(store: &SqliteBlockStore) -> String {
    store
        .conn
        .lock()
        .read()
        .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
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

/// Counts the commits of the store's connection from now on: one a write for a store held shared,
/// one a batch for a store held exclusively.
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

/// A store whose batch is never closed by the clock, so that a test sees exactly what it asks for.
fn never_old(store: &SqliteBlockStore) {
    store.conn.lock().max_age = Duration::from_secs(3600);
}

fn batch_open(store: &SqliteBlockStore) -> bool {
    store.conn.lock().batch_open()
}

fn big_block(n: u8) -> (Cid, Vec<u8>) {
    let data = vec![n; 1 << 20];
    (cid_from_data(CODEC_RAW, &data), data)
}

#[test]
fn a_shared_store_locks_for_each_statement_and_keeps_no_log() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    let store = open(&path, Locking::Shared).unwrap();
    let (cid, data) = block(0);
    store.put_block(&cid, &data).unwrap();
    assert!(!lock_of(&path).exists(), "the lock is let go after each statement");
    assert_eq!(journal_mode(&store), "delete", "the file layer has no shared memory for a log's index");
}

#[test]
fn an_exclusive_store_takes_its_lock_once_and_keeps_a_rollback_journal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    let store = open(&path, Locking::Exclusive).unwrap();
    assert_eq!(journal_mode(&store), "truncate");
    assert!(lock_of(&path).is_dir(), "taken when the store opened");

    let (cid, data) = block(0);
    store.put_block(&cid, &data).unwrap();
    assert!(lock_of(&path).is_dir(), "still held after a write");
    assert_eq!(store.block_count().unwrap(), 1);
    assert_eq!(store.get_provider_records(&cid).unwrap(), None);
    store
        .put_name_record("example.eth", "/ipfs/bafkqaddwgevxmmraojswg33smq", Duration::from_secs(60))
        .unwrap();
    assert!(store.get_name_record("example.eth").unwrap().is_some());
    assert!(store.provided_block(&cid).unwrap().is_none());
    assert!(lock_of(&path).is_dir(), "and after reads: nothing was taken or let go in between");
    assert!(!path.with_file_name("blocks.db-wal").exists(), "no write-ahead log: an earlier build could not open the file");
    // The block and the name's row are one open batch, whose journal holds the pages it changed.
    store.flush().unwrap();
    let journal = path.with_file_name("blocks.db-journal");
    assert_eq!(
        std::fs::metadata(&journal).map(|m| m.len()).unwrap_or(0),
        0,
        "the journal is emptied at each commit, so it holds no page of an earlier state"
    );

    drop(store);
    assert!(!lock_of(&path).exists(), "let go when the store closes");
    let reopened = open(&path, Locking::Exclusive).unwrap();
    assert!(reopened.get(&cid).unwrap().is_some(), "what was written is there");
}

#[test]
fn a_second_node_on_a_held_store_is_refused_and_the_first_is_unharmed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    let first = open(&path, Locking::Exclusive).unwrap();
    let (cid, data) = block(1);
    first.put_block(&cid, &data).unwrap();

    let refused = open(&path, Locking::Exclusive).err().expect("a held store is not opened twice");
    assert!(matches!(refused, StoreError::Locked { .. }), "{refused:?}");
    let words = refused.to_string();
    assert!(words.contains("blocks.db") && words.contains("lock"), "says what holds it: {words}");

    let (other, other_data) = block(2);
    first.put_block(&other, &other_data).unwrap();
    assert_eq!(first.block_count().unwrap(), 2);
    drop(first);
    let again = open(&path, Locking::Exclusive).unwrap();
    assert_eq!(again.block_count().unwrap(), 2);
}

/// What a node killed in the middle of a write leaves, whatever it kept the file in: the committed
/// rows, a write that never committed and had spilled to disk, and the lock.
fn write_cut_short(store: &SqliteBlockStore) {
    // The blocks put so far are committed, as they are when a node is killed some time after them.
    store.flush().unwrap();
    let db = store.conn.lock();
    let conn = db.read();
    // A cache this small, with spilling at its smallest threshold (a store held exclusively raises it
    // to hold a batch), writes pages of the open transaction into the file before it commits.
    conn.execute_batch("PRAGMA cache_size = 1; PRAGMA cache_spill = 1; BEGIN IMMEDIATE;").unwrap();
    for n in 0..400 {
        conn.execute(
            "INSERT INTO metadata(key, value) VALUES (?1, hex(zeroblob(1500)))",
            params![format!("phantom-{n}")],
        )
        .unwrap();
    }
}

fn phantoms(store: &SqliteBlockStore) -> i64 {
    store
        .conn
        .lock()
        .read()
        .query_row("SELECT COUNT(*) FROM metadata WHERE key LIKE 'phantom-%'", [], |row| row.get(0))
        .unwrap()
}

#[test]
fn a_node_killed_in_the_middle_of_a_write_opens_again_when_its_lock_is_cleared() {
    let live = tempfile::tempdir().unwrap();
    let path = live.path().join("blocks.db");
    let store = open(&path, Locking::Exclusive).unwrap();
    for n in 0..5 {
        let (cid, data) = block(n);
        store.put_block(&cid, &data).unwrap();
    }
    write_cut_short(&store);
    let image = image_of(live.path());
    drop(store);

    let dead = image.path().join("blocks.db");
    assert!(lock_of(&dead).is_dir(), "a kill leaves the lock directory");
    let refused = open(&dead, Locking::Exclusive).err().expect("it is not taken for free");
    assert!(matches!(refused, StoreError::Locked { .. }), "{refused:?}");

    // What each supervisor does at a start, since only it knows that no node of the store runs.
    std::fs::remove_dir(lock_of(&dead)).unwrap();
    let next = open(&dead, Locking::Exclusive).unwrap();
    assert_eq!(next.block_count().unwrap(), 5, "every committed block is there");
    assert_eq!(phantoms(&next), 0, "the write that never committed is not");
    let (cid, data) = block(9);
    next.put_block(&cid, &data).unwrap();
    assert_eq!(next.block_count().unwrap(), 6);
}

#[test]
fn a_node_killed_between_statements_leaves_its_lock_and_loses_at_most_its_open_batch() {
    let live = tempfile::tempdir().unwrap();
    let path = live.path().join("blocks.db");
    let store = open(&path, Locking::Exclusive).unwrap();
    // The clock cannot close the batch under this test: what it holds at the kill is what it asks for.
    never_old(&store);

    // Blocks fetched, then pinned and provided: the pin and the record commit them with themselves.
    let fetched: Vec<_> = (0..5).map(block).collect();
    for (cid, data) in &fetched {
        store.put_block(cid, data).unwrap();
    }
    let cids: Vec<Cid> = fetched.iter().map(|(cid, _)| *cid).collect();
    store.pin(&cids[0], &cids, CAP).unwrap();
    assert!(store.provide(&cids[0], 8).unwrap());
    store
        .put_name_record("example.eth", "/ipfs/bafkqaddwgevxmmraojswg33smq", Duration::from_secs(60))
        .unwrap();
    // Content the person gave: a route that stores it ends with `flush`.
    let added: Vec<_> = (10..12).map(block).collect();
    for (cid, data) in &added {
        store.put_block(cid, data).unwrap();
    }
    store.flush().unwrap();
    // Blocks fetched after that, in the batch that is open when the node is killed.
    let open_batch: Vec<_> = (20..23).map(block).collect();
    for (cid, data) in &open_batch {
        store.put_block(cid, data).unwrap();
    }
    assert!(store.conn.lock().batch_open());
    let image = image_of(live.path());
    drop(store);

    let dead = image.path().join("blocks.db");
    assert!(lock_of(&dead).is_dir(), "the lock is held between statements, so a kill leaves it");
    let refused = open(&dead, Locking::Exclusive).err().expect("it is not taken for free");
    assert!(matches!(refused, StoreError::Locked { .. }), "{refused:?}");

    std::fs::remove_dir(lock_of(&dead)).unwrap();
    let next = open(&dead, Locking::Exclusive).unwrap();
    for (cid, data) in fetched.iter().chain(&added) {
        assert_eq!(next.get(cid).unwrap().unwrap().data(), data.as_slice(), "every block committed before");
    }
    assert_eq!(next.block_count().unwrap(), 7);
    for (cid, _) in &open_batch {
        assert!(!next.has_block(cid).unwrap(), "the open batch is what a kill loses");
    }
    let pins = next.pins().unwrap();
    assert_eq!((pins.len(), pins[0].blocks), (1, 5), "every pin");
    assert_eq!(next.provided().unwrap().len(), 1, "every publish record");
    assert!(next.get_name_record("example.eth").unwrap().is_some());
}

/// The first two bytes after the page size and the sizes in a database header say how the file is
/// kept: 1 is rollback journal, 2 is write-ahead log, which an earlier build cannot open on WASI.
fn format_versions(path: &Path) -> [u8; 2] {
    let header = std::fs::read(path).unwrap();
    [header[18], header[19]]
}

#[test]
fn a_store_this_build_wrote_opens_the_way_an_earlier_build_opens_it() {
    // An earlier build is `Locking::Shared` through the file layer of WASI: it asks for a write-ahead
    // log, which that file layer cannot give, and finds rollback-journal mode.
    let live = tempfile::tempdir().unwrap();
    let path = live.path().join("blocks.db");
    let store = open(&path, Locking::Exclusive).unwrap();
    for n in 0..5 {
        let (cid, data) = block(n);
        store.put_block(&cid, &data).unwrap();
    }
    write_cut_short(&store);
    // What a node leaves when it is stopped: nothing in the middle of a write, or a write that had spilled
    // to the file and never committed (the case between two statements has a test of its own).
    let killed_mid_write = image_of(live.path());
    drop(store);
    let ended = image_of(live.path());
    assert_eq!(format_versions(&ended.path().join("blocks.db")), [1, 1], "a rollback-journal file, not a log");

    for (image, name) in [(&ended, "ended"), (&killed_mid_write, "killed mid-write")] {
        let theirs = image.path().join("blocks.db");
        // Whoever starts the earlier build clears the lock first, as each host does.
        let _ = std::fs::remove_dir(lock_of(&theirs));
        let earlier = open(&theirs, Locking::Shared).unwrap_or_else(|err| panic!("{name}: {err:?}"));
        assert_eq!(journal_mode(&earlier), "delete", "{name}");
        assert_eq!(earlier.block_count().unwrap(), 5, "{name}: every committed block");
        assert_eq!(phantoms(&earlier), 0, "{name}: nothing of a write that never committed");
        let (cid, data) = block(9);
        earlier.put_block(&cid, &data).unwrap();
        assert_eq!(earlier.block_count().unwrap(), 6, "{name}");
    }
}

#[test]
fn a_database_an_earlier_build_left_in_rollback_mode_opens_and_keeps_its_rows() {
    let live = tempfile::tempdir().unwrap();
    let path = live.path().join("blocks.db");
    {
        let earlier = open(&path, Locking::Shared).unwrap();
        for n in 0..5 {
            let (cid, data) = block(n);
            earlier.put_block(&cid, &data).unwrap();
        }
        assert_eq!(journal_mode(&earlier), "delete");
    }
    let now = open(&path, Locking::Exclusive).unwrap();
    assert_eq!(journal_mode(&now), "truncate");
    assert_eq!(now.block_count().unwrap(), 5);
}

#[test]
fn a_write_an_earlier_build_cut_short_is_rolled_back_by_the_next_start() {
    let live = tempfile::tempdir().unwrap();
    let path = live.path().join("blocks.db");
    let earlier = open(&path, Locking::Shared).unwrap();
    for n in 0..5 {
        let (cid, data) = block(n);
        earlier.put_block(&cid, &data).unwrap();
    }
    write_cut_short(&earlier);
    let image = image_of(live.path());
    drop(earlier);

    let dead = image.path().join("blocks.db");
    assert!(dead.with_file_name("blocks.db-journal").exists(), "the kill left a rollback journal");
    // The earlier build's lock is cleared by the supervisor, as it was.
    let _ = std::fs::remove_dir(lock_of(&dead));
    let next = open(&dead, Locking::Exclusive).unwrap();
    assert_eq!(next.block_count().unwrap(), 5);
    assert_eq!(phantoms(&next), 0);
    assert_eq!(journal_mode(&next), "truncate");
}

#[test]
fn what_a_store_does_is_the_same_held_exclusively() {
    for locking in [Locking::Shared, Locking::Exclusive] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        let store = open(&path, locking).unwrap();
        let partition = BlockPartition::keyed("site-a").unwrap();
        let mine = store.scoped(partition);
        let blocks: Vec<_> = (0..6).map(block).collect();
        for (cid, data) in &blocks {
            mine.put_block(cid, data).unwrap();
        }
        let cids: Vec<Cid> = blocks.iter().take(3).map(|(cid, _)| *cid).collect();
        let summary = mine.pin(&cids[0], &cids, 1 << 20).unwrap();
        assert_eq!(summary.blocks, 3, "{locking:?}");
        assert!(mine.is_pinned(&cids[1]).unwrap());
        assert!(!mine.is_pinned(&blocks[5].0).unwrap());
        assert!(mine.unpin(&cids[0]).unwrap());
        mine.put_provider_records(&cids[0], &[], Duration::from_secs(60)).unwrap();
        assert_eq!(mine.get_provider_records(&cids[0]).unwrap(), Some(vec![]));
        store.trim_blocks_to(2 * blocks[0].1.len() as u64).unwrap();
        assert!(store.block_count().unwrap() <= 2, "{locking:?}");
        store.clear().unwrap();
        assert_eq!(store.block_count().unwrap(), 0);
    }
}

// The batch: fetched blocks commit together, every other write commits what is pending first.

#[test]
fn fifty_puts_in_a_row_commit_far_fewer_times_than_fifty() {
    let dir = tempfile::tempdir().unwrap();
    let held = open(&dir.path().join("blocks.db"), Locking::Exclusive).unwrap();
    let commits = commits_of(&held);
    for n in 0..50 {
        let (cid, data) = block(n);
        held.put_block(&cid, &data).unwrap();
    }
    held.flush().unwrap();
    let batched = commits.load(Ordering::SeqCst);
    assert!((1..10).contains(&batched), "50 puts made {batched} commits");

    let shared_dir = tempfile::tempdir().unwrap();
    let shared = open(&shared_dir.path().join("blocks.db"), Locking::Shared).unwrap();
    let commits = commits_of(&shared);
    for n in 0..50 {
        let (cid, data) = block(n);
        shared.put_block(&cid, &data).unwrap();
    }
    assert_eq!(commits.load(Ordering::SeqCst), 50, "a store held shared commits each write: nothing batches there");
}

#[test]
fn a_block_put_and_not_yet_committed_is_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("blocks.db"), Locking::Exclusive).unwrap();
    never_old(&store);
    let commits = commits_of(&store);
    let (cid, data) = block(1);
    store.put_block(&cid, &data).unwrap();
    // The hot cache would answer from memory: empty it, so that every read goes to the connection.
    store.hot.lock().clear();
    assert!(batch_open(&store));
    assert!(store.has_block(&cid).unwrap());
    assert_eq!(store.get(&cid).unwrap().unwrap().data(), data.as_slice());
    store.hot.lock().clear();
    assert_eq!(store.get_range(&cid, 2, 9).unwrap(), Some(block_data_range(&data, 2, 9)));
    assert_eq!(store.block_count().unwrap(), 1);
    assert_eq!(commits.load(Ordering::SeqCst), 0, "no read commits: the touch of a read joins the batch");
    store.flush().unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 1);
}

#[test]
fn a_pin_right_after_puts_finds_its_blocks_on_disk_when_it_returns() {
    let live = tempfile::tempdir().unwrap();
    let store = open(&live.path().join("blocks.db"), Locking::Exclusive).unwrap();
    never_old(&store);
    let blocks: Vec<_> = (0..3).map(block).collect();
    for (cid, data) in &blocks {
        store.put_block(cid, data).unwrap();
    }
    let cids: Vec<Cid> = blocks.iter().map(|(cid, _)| *cid).collect();
    let summary = store.pin(&cids[0], &cids, CAP).unwrap();
    assert_eq!(summary.blocks, 3);
    assert!(!batch_open(&store), "the pin committed the batch before its own transaction");

    // What a kill right now leaves, with the store still open.
    let image = image_of(live.path());
    let dead = image.path().join("blocks.db");
    std::fs::remove_dir(lock_of(&dead)).unwrap();
    let next = open(&dead, Locking::Exclusive).unwrap();
    assert_eq!(next.pins().unwrap().len(), 1);
    for cid in &cids {
        assert!(next.has_block(cid).unwrap() && next.is_pinned(cid).unwrap());
    }
}

#[test]
fn a_store_copied_in_the_middle_of_a_batch_opens_with_every_earlier_batch_and_pin() {
    let live = tempfile::tempdir().unwrap();
    let path = live.path().join("blocks.db");
    let store = open(&path, Locking::Exclusive).unwrap();
    never_old(&store);
    let earlier: Vec<_> = (0..5).map(block).collect();
    for (cid, data) in &earlier {
        store.put_block(cid, data).unwrap();
    }
    let cids: Vec<Cid> = earlier.iter().map(|(cid, _)| *cid).collect();
    store.pin(&cids[0], &cids, CAP).unwrap();
    let (sealed, sealed_data) = block(5);
    store.put_block(&sealed, &sealed_data).unwrap();
    store.flush().unwrap();

    // A batch big enough, against a cache this small, that SQLite writes some of it into the file
    // before it commits: the copy holds pages of a batch that never finished, and a journal to undo them.
    store.conn.lock().read().execute_batch("PRAGMA cache_size = 1; PRAGMA cache_spill = 1").unwrap();
    let half: Vec<_> = (30..33u8).map(|n| (n, vec![n; 300 * 1024])).collect();
    let mut half_cids = Vec::new();
    for (_, data) in &half {
        let cid = cid_from_data(CODEC_RAW, data);
        store.put_block(&cid, data).unwrap();
        half_cids.push(cid);
    }
    assert!(batch_open(&store));
    let journal = path.with_file_name("blocks.db-journal");
    assert!(std::fs::metadata(&journal).unwrap().len() > 0, "the open batch has spilled to the file");
    let image = image_of(live.path());
    drop(store);

    let dead = image.path().join("blocks.db");
    std::fs::remove_dir(lock_of(&dead)).unwrap();
    let next = open(&dead, Locking::Exclusive).unwrap();
    assert_eq!(next.block_count().unwrap(), 6, "every block of the batches committed before, and nothing else");
    for cid in half_cids.iter() {
        assert!(!next.has_block(cid).unwrap(), "no block of a half-written batch");
    }
    let pins = next.pins().unwrap();
    assert_eq!((pins.len(), pins[0].blocks), (1, 5), "every pin");
}

#[test]
fn flush_commits_what_is_pending_and_a_batch_announces_itself_once() {
    let live = tempfile::tempdir().unwrap();
    let store = open(&live.path().join("blocks.db"), Locking::Exclusive).unwrap();
    never_old(&store);
    let commits = commits_of(&store);
    let opened = Arc::new(AtomicUsize::new(0));
    let counted = opened.clone();
    store.on_batch_opened(Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    assert_eq!(opened.load(Ordering::SeqCst), 0, "no batch is open, so nothing is announced yet");

    for n in 0..5 {
        let (cid, data) = block(n);
        store.put_block(&cid, &data).unwrap();
    }
    assert_eq!(opened.load(Ordering::SeqCst), 1, "five puts, one batch");
    store.flush().unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 1);
    let image = image_of(live.path());
    let copy = image.path().join("blocks.db");
    std::fs::remove_dir(lock_of(&copy)).unwrap();
    assert_eq!(open(&copy, Locking::Exclusive).unwrap().block_count().unwrap(), 5, "flushed means on disk");

    store.flush().unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 1, "a flush with no batch open commits nothing");
    assert_eq!(opened.load(Ordering::SeqCst), 1);
    let (cid, data) = block(9);
    store.put_block(&cid, &data).unwrap();
    assert_eq!(opened.load(Ordering::SeqCst), 2, "the next put opens the next batch");

    // A callback set while a batch is open hears of it at once.
    let late = Arc::new(AtomicUsize::new(0));
    let counted = late.clone();
    store.on_batch_opened(Arc::new(move || {
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    assert_eq!(late.load(Ordering::SeqCst), 1);
}

/// The blocks of one mebibyte that make a batch's ceiling.
const CEILING_BLOCKS: u8 = (BATCH_MAX_BYTES / (1 << 20)) as u8;

#[test]
fn a_batch_under_the_ceiling_stays_open_and_the_put_that_reaches_it_commits() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("blocks.db"), Locking::Exclusive).unwrap();
    // A batch younger than the age: the clock plays no part below, the bytes alone decide.
    never_old(&store);
    assert_eq!(store.conn.lock().max_bytes, BATCH_MAX_BYTES);
    let commits = commits_of(&store);
    for n in 0..CEILING_BLOCKS - 1 {
        let (cid, data) = big_block(n);
        store.put_block(&cid, &data).unwrap();
    }
    assert_eq!(commits.load(Ordering::SeqCst), 0, "{} bytes are under the ceiling", (CEILING_BLOCKS as u64 - 1) << 20);
    assert!(batch_open(&store));
    let (cid, data) = big_block(CEILING_BLOCKS - 1);
    store.put_block(&cid, &data).unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 1, "the last reaches {BATCH_MAX_BYTES} bytes");
    assert!(!batch_open(&store));
    let (cid, data) = big_block(CEILING_BLOCKS);
    store.put_block(&cid, &data).unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 1);
    assert!(batch_open(&store), "the next one opens the next batch");
    assert_eq!(store.block_count().unwrap(), CEILING_BLOCKS as u64 + 1);
}

#[test]
fn the_rules_of_the_batch_are_the_constants() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("blocks.db"), Locking::Exclusive).unwrap();
    let db = store.conn.lock();
    assert_eq!((db.max_age, db.max_bytes), (BATCH_MAX_AGE, BATCH_MAX_BYTES));
    assert!(BATCH_QUIET < BATCH_MAX_AGE, "a host's quiet wait is shorter than the bound it stays inside");
}

/// What the database file is: its length, its modification time and what it holds.
fn file_state(path: &Path) -> (u64, Option<std::time::SystemTime>, Vec<u8>) {
    let meta = std::fs::metadata(path).unwrap();
    (meta.len(), meta.modified().ok(), std::fs::read(path).unwrap())
}

#[test]
fn the_database_file_does_not_change_while_a_batch_is_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    let store = open(&path, Locking::Exclusive).unwrap();
    never_old(&store);
    store.flush().unwrap();
    let before = file_state(&path);
    // Fifteen blocks of one mebibyte, one under the ceiling, joined to a batch. A page cache that fills
    // inside the transaction writes pages to the file (after syncing the journal): this is the test
    // that fails when it does.
    let blocks: Vec<_> = (0..CEILING_BLOCKS - 1).map(big_block).collect();
    for (n, (cid, data)) in blocks.iter().enumerate() {
        store.put_block(cid, data).unwrap();
        let now = file_state(&path);
        assert_eq!((now.0, now.1), (before.0, before.1), "the file's length and time after {} MiB", n + 1);
        assert!(now.2 == before.2, "the file's bytes after {} MiB", n + 1);
    }
    assert!(batch_open(&store));
    store.flush().unwrap();
    assert!(file_state(&path).0 > before.0, "the commit wrote the batch");
    store.hot.lock().clear();
    for (cid, data) in &blocks {
        assert_eq!(store.get(cid).unwrap().unwrap().data(), data.as_slice(), "after the commit the blocks are there");
    }
}

#[test]
fn a_store_held_exclusively_keeps_a_batchs_pages_and_one_held_shared_keeps_the_default() {
    let pages = |store: &SqliteBlockStore| -> i64 {
        store.conn.lock().read().query_row("PRAGMA cache_spill", [], |row| row.get(0)).unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let exclusive = open(&dir.path().join("exclusive.db"), Locking::Exclusive).unwrap();
    let shared = open(&dir.path().join("shared.db"), Locking::Shared).unwrap();
    let in_memory = SqliteBlockStore::in_memory(CAP).unwrap();
    assert!(
        pages(&exclusive) > 5 * pages(&shared),
        "the exclusive store spills after {} pages and the shared one after {}",
        pages(&exclusive),
        pages(&shared)
    );
    assert_eq!(pages(&in_memory), pages(&shared), "nothing changes where nothing batches");
    // A write outside the batch that is larger than a batch still spills: its memory is bounded.
    let mut db = exclusive.conn.lock();
    let before = file_state(&dir.path().join("exclusive.db"));
    let tx = db.write().unwrap().transaction().unwrap();
    for n in 0..40u8 {
        let (_, data) = big_block(n);
        tx.execute("INSERT INTO metadata(key, value) VALUES (?1, ?2)", params![format!("big-{n}"), data]).unwrap();
    }
    let during = file_state(&dir.path().join("exclusive.db"));
    assert!(during.0 > before.0, "{} MiB written to the file before the commit", during.0 >> 20);
    drop(tx);
}

#[test]
fn a_write_to_a_batch_that_is_old_commits_it() {
    let live = tempfile::tempdir().unwrap();
    let store = open(&live.path().join("blocks.db"), Locking::Exclusive).unwrap();
    // The clock plays no part until the test says the batch is old: the age is lowered to nothing
    // after the first put, so that the batch is older than the age without a wait.
    never_old(&store);
    let commits = commits_of(&store);
    let (first, first_data) = block(1);
    store.put_block(&first, &first_data).unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 0);
    assert!(batch_open(&store));
    store.conn.lock().max_age = Duration::ZERO;
    let (second, second_data) = block(2);
    store.put_block(&second, &second_data).unwrap();
    assert_eq!(
        commits.load(Ordering::SeqCst),
        1,
        "the write that finds the batch old joins it and commits it"
    );
    assert!(!batch_open(&store));
    assert!(store.has_block(&first).unwrap() && store.has_block(&second).unwrap());
}

#[test]
fn every_write_a_fetch_cannot_make_again_commits_the_batch_first() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir.path().join("blocks.db"), Locking::Exclusive).unwrap();
    never_old(&store);
    let commits = commits_of(&store);
    let pinned: Vec<_> = (0..3).map(block).collect();
    for (cid, data) in &pinned {
        store.put_block(cid, data).unwrap();
    }
    let cids: Vec<Cid> = pinned.iter().map(|(cid, _)| *cid).collect();
    let root = cids[0];
    let mut next = 100;
    macro_rules! write_after_a_put {
        ($what:expr, $op:expr) => {{
            let (cid, data) = block(next);
            next += 1;
            store.put_block(&cid, &data).unwrap();
            assert!(batch_open(&store), "{}: a put opens a batch", $what);
            let before = commits.load(Ordering::SeqCst);
            let _ = $op;
            assert!(!batch_open(&store), "{}: the batch is committed", $what);
            assert!(commits.load(Ordering::SeqCst) > before, "{}: and it was committed first", $what);
            assert!(store.has_block(&cid).unwrap(), "{}", $what);
        }};
    }
    write_after_a_put!("pin", store.pin(&root, &cids, CAP).unwrap());
    write_after_a_put!("provide", store.provide(&root, 8).unwrap());
    write_after_a_put!("unprovide", store.unprovide(&root).unwrap());
    write_after_a_put!("provide again", store.provide(&root, 8).unwrap());
    write_after_a_put!("drop_unpinned_provides", store.drop_unpinned_provides().unwrap());
    write_after_a_put!("unpin", store.unpin(&root).unwrap());
    write_after_a_put!("clear_provider_metadata", store.clear_provider_metadata().unwrap());
    write_after_a_put!("settle_legacy_keys", store.settle_legacy_keys());

    let (cid, data) = block(next);
    store.put_block(&cid, &data).unwrap();
    store.clear().unwrap();
    assert!(!batch_open(&store));
    assert_eq!(store.block_count().unwrap(), 0);
}

#[test]
fn a_store_that_ends_commits_its_open_batch() {
    let live = tempfile::tempdir().unwrap();
    let path = live.path().join("blocks.db");
    let store = open(&path, Locking::Exclusive).unwrap();
    never_old(&store);
    let blocks: Vec<_> = (0..3).map(block).collect();
    for (cid, data) in &blocks {
        store.put_block(cid, data).unwrap();
    }
    // A handle made by `scoped` is the same store: the batch commits when the last one ends.
    let scoped = store.scoped(BlockPartition::keyed("site").unwrap());
    drop(store);
    assert!(batch_open(&scoped));
    drop(scoped);
    let image = image_of(live.path());
    assert!(!lock_of(&image.path().join("blocks.db")).exists());
    let next = open(&image.path().join("blocks.db"), Locking::Exclusive).unwrap();
    assert_eq!(next.block_count().unwrap(), 3);
}

#[test]
fn a_commit_that_fails_leaves_get_and_has_block_agreeing() {
    let live = tempfile::tempdir().unwrap();
    let store = open(&live.path().join("blocks.db"), Locking::Exclusive).unwrap();
    never_old(&store);
    let (kept, kept_data) = block(0);
    store.put_block(&kept, &kept_data).unwrap();
    store.flush().unwrap();

    // The next commit is refused, as a disk that is full or fails would refuse it.
    store.conn.lock().read().commit_hook(Some(|| true)).unwrap();
    let lost: Vec<_> = (1..4).map(block).collect();
    for (cid, data) in &lost {
        store.put_block(cid, data).unwrap();
        assert!(store.hot.lock().entries.contains_key(&block_key(cid)), "the hot cache has what was put");
    }
    assert!(store.flush().is_err(), "the commit's error reaches the caller");
    assert!(!batch_open(&store));
    for (cid, _) in &lost {
        assert!(!store.has_block(cid).unwrap());
        assert!(store.get(cid).unwrap().is_none(), "no block is served from memory that the database lacks");
        assert!(!store.hot.lock().entries.contains_key(&block_key(cid)));
    }
    assert!(store.has_block(&kept).unwrap());
    assert_eq!(store.get(&kept).unwrap().unwrap().data(), kept_data.as_slice(), "what was committed stays");

    // Any write that finds a batch to commit returns its error, and runs no further.
    let (cid, data) = block(7);
    store.put_block(&cid, &data).unwrap();
    assert!(store.pin(&kept, &[kept], CAP).is_err());
    assert!(store.pins().unwrap().is_empty());
    assert!(!store.has_block(&cid).unwrap());

    // So does the put that fills a batch.
    for n in 0..CEILING_BLOCKS - 1 {
        let (cid, data) = big_block(n);
        store.put_block(&cid, &data).unwrap();
    }
    let (cid, data) = big_block(CEILING_BLOCKS - 1);
    assert!(store.put_block(&cid, &data).is_err());
    for n in 0..CEILING_BLOCKS {
        let (cid, _) = big_block(n);
        assert!(!store.has_block(&cid).unwrap() && store.get(&cid).unwrap().is_none());
    }

    // The store goes on as it was once the disk is back.
    store.conn.lock().read().commit_hook(None::<fn() -> bool>).unwrap();
    let (again, again_data) = lost[0].clone();
    store.put_block(&again, &again_data).unwrap();
    store.flush().unwrap();
    assert_eq!(store.get(&again).unwrap().unwrap().data(), again_data.as_slice());
    assert_eq!(store.block_count().unwrap(), 2);
}

/// SQLite ends the transaction behind the store's back, as it does when a statement that only reads
/// fails inside it (an I/O error, a full disk, no memory): the batch is open as far as the store
/// knows, and the connection is in autocommit mode.
fn sqlite_ends_the_transaction(store: &SqliteBlockStore) {
    store.conn.lock().read().execute_batch("ROLLBACK").unwrap();
}

#[test]
fn a_batch_sqlite_ended_is_lost_and_the_next_join_starts_a_new_one() {
    let live = tempfile::tempdir().unwrap();
    let store = open(&live.path().join("blocks.db"), Locking::Exclusive).unwrap();
    never_old(&store);
    let commits = commits_of(&store);
    let (kept, kept_data) = block(0);
    store.put_block(&kept, &kept_data).unwrap();
    store.flush().unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 1);

    let (lost, lost_data) = block(1);
    store.put_block(&lost, &lost_data).unwrap();
    assert!(batch_open(&store));
    assert!(store.hot.lock().entries.contains_key(&block_key(&lost)));
    let failures = store.commit_failures.load(Ordering::SeqCst);
    sqlite_ends_the_transaction(&store);
    assert!(batch_open(&store), "the store has not looked yet");

    // The next write finds the batch gone: it opens a new one, and its block is kept.
    let (next, next_data) = block(2);
    store.put_block(&next, &next_data).unwrap();
    assert!(batch_open(&store), "a new batch holds the block");
    assert_eq!(
        store.commit_failures.load(Ordering::SeqCst),
        failures + 1,
        "the lost batch is counted once"
    );
    assert!(
        !store.hot.lock().entries.contains_key(&block_key(&lost)),
        "the hot cache holds no block of the lost batch"
    );
    assert!(store.get(&lost).unwrap().is_none(), "and serves none");
    assert!(!store.has_block(&lost).unwrap());
    store.flush().unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 2, "the new batch committed");
    assert!(!batch_open(&store));
    assert_eq!(
        store.get(&next).unwrap().unwrap().data(),
        next_data.as_slice()
    );
    assert_eq!(
        store.get(&kept).unwrap().unwrap().data(),
        kept_data.as_slice(),
        "what was committed stays"
    );
    assert_eq!(store.block_count().unwrap(), 2);
    assert_eq!(
        store.conn.lock().blocks_bytes().unwrap(),
        (kept_data.len() + next_data.len()) as u64,
        "the kept size no longer counts the lost block"
    );
}

#[test]
fn a_commit_or_a_write_right_after_sqlite_ended_a_batch_returns_no_error() {
    let live = tempfile::tempdir().unwrap();
    let store = open(&live.path().join("blocks.db"), Locking::Exclusive).unwrap();
    never_old(&store);
    let (kept, kept_data) = block(0);
    store.put_block(&kept, &kept_data).unwrap();
    store.flush().unwrap();

    let (lost, lost_data) = block(1);
    store.put_block(&lost, &lost_data).unwrap();
    sqlite_ends_the_transaction(&store);
    store
        .flush()
        .expect("a batch that was already gone is no commit's error");
    assert!(!batch_open(&store));
    assert!(!store.has_block(&lost).unwrap());
    assert!(store.get(&lost).unwrap().is_none());
    store.flush().unwrap();

    // A write that commits the batch first runs as if none had been open.
    let (lost, lost_data) = block(2);
    store.put_block(&lost, &lost_data).unwrap();
    sqlite_ends_the_transaction(&store);
    store
        .pin(&kept, &[kept], CAP)
        .expect("a pin is not refused for a batch that was already gone");
    assert_eq!(store.pins().unwrap().len(), 1);
    assert!(!store.has_block(&lost).unwrap());

    // And the store goes on batching.
    let commits = commits_of(&store);
    for n in 3..6 {
        let (cid, data) = block(n);
        store.put_block(&cid, &data).unwrap();
    }
    assert_eq!(
        commits.load(Ordering::SeqCst),
        0,
        "later writes join one batch again"
    );
    assert!(batch_open(&store));
    store.flush().unwrap();
    assert_eq!(commits.load(Ordering::SeqCst), 1);
    assert_eq!(store.block_count().unwrap(), 4);
}
