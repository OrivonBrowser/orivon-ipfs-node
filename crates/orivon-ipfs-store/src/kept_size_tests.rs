//! Tests of the size the store keeps, and of the eviction pass that uses it: the total stays exact
//! through every write that changes `blocks`, and what a put or a read does does not grow with the
//! number of rows. They open files through `unix-dotfile` as `exclusive_tests` does.

use super::*;
use orivon_ipfs_core::{cid_from_data, CODEC_RAW};

const CAP: u64 = 64 * 1024 * 1024;
const DOTFILE: Option<&str> = Some("unix-dotfile");

fn sized(n: u64, len: usize) -> (Cid, Vec<u8>) {
    let mut data = vec![(n % 251) as u8; len.max(8)];
    data[..8].copy_from_slice(&n.to_le_bytes());
    (cid_from_data(CODEC_RAW, &data), data)
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// What the table holds, read by a statement of its own.
fn sum_in_db(store: &SqliteBlockStore) -> u64 {
    store
        .conn
        .lock()
        .read()
        .query_row("SELECT COALESCE(SUM(size), 0) FROM blocks", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap() as u64
}

fn passes(store: &SqliteBlockStore) -> (u64, u64) {
    let db = store.conn.lock();
    (db.eviction_passes, db.eviction_cursors)
}

/// How many virtual-machine steps SQLite takes for what `op` does.
pub(crate) fn steps_of(store: &SqliteBlockStore, op: impl FnOnce()) -> u64 {
    let steps = Arc::new(AtomicU64::new(0));
    let counted = steps.clone();
    store
        .conn
        .lock()
        .read()
        .progress_handler(
            1,
            Some(move || {
                counted.fetch_add(1, Ordering::Relaxed);
                false
            }),
        )
        .unwrap();
    op();
    store
        .conn
        .lock()
        .read()
        .progress_handler(1, None::<fn() -> bool>)
        .unwrap();
    steps.load(Ordering::Relaxed)
}

/// A test that commits a few hundred times asks for no sync: what it checks is the count, and the disk
/// is shared with other work.
pub(crate) fn no_sync(store: SqliteBlockStore) -> SqliteBlockStore {
    store
        .conn
        .lock()
        .read()
        .execute_batch("PRAGMA synchronous = OFF")
        .unwrap();
    store
}

fn fail_commits(store: &SqliteBlockStore, failing: bool) {
    let db = store.conn.lock();
    if failing {
        db.read().commit_hook(Some(|| true)).unwrap();
    } else {
        db.read().commit_hook(None::<fn() -> bool>).unwrap();
    }
}

/// A few hundred writes of every kind that changes `blocks`, the total checked after each.
fn mixed_operations(store: &SqliteBlockStore, what: &str) {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut seen: Vec<(Cid, Vec<u8>)> = Vec::new();
    let mut pinned_roots: Vec<Cid> = Vec::new();
    let mut counter = 0u64;
    let mut kinds = [0usize; 10];
    for step in 0..400 {
        let kind = rng.below(14) as usize;
        match kind {
            0..=4 => {
                counter += 1;
                let (cid, data) = sized(counter, 50 + rng.below(1450) as usize);
                store.put_block(&cid, &data).unwrap();
                seen.push((cid, data));
                kinds[0] += 1;
            }
            5 | 6 => {
                if !seen.is_empty() {
                    // A block the store may hold: it adds nothing. One it evicted is new again.
                    let (cid, data) = seen[rng.below(seen.len() as u64) as usize].clone();
                    store.put_block(&cid, &data).unwrap();
                    kinds[1] += 1;
                }
            }
            7 => {
                if !seen.is_empty() {
                    if rng.below(2) == 0 {
                        store.hot.lock().clear();
                    }
                    let (cid, _) = &seen[rng.below(seen.len() as u64) as usize];
                    let _ = store.get(cid).unwrap();
                    kinds[2] += 1;
                }
            }
            8 => {
                let cids: Vec<Cid> = seen
                    .iter()
                    .rev()
                    .filter(|(cid, _)| store.has_block(cid).unwrap())
                    .take(1 + rng.below(3) as usize)
                    .map(|(cid, _)| *cid)
                    .collect();
                if !cids.is_empty() {
                    store.pin(&cids[0], &cids, 1 << 20).unwrap();
                    pinned_roots.push(cids[0]);
                    kinds[3] += 1;
                }
            }
            9 | 10 => {
                if !pinned_roots.is_empty() {
                    let at = rng.below(pinned_roots.len() as u64) as usize;
                    let root = pinned_roots.swap_remove(at);
                    store.unpin(&root).unwrap();
                    kinds[4] += 1;
                }
            }
            11 => {
                let total = store.total_bytes().unwrap();
                store.trim_blocks_to(total * rng.below(100) / 100).unwrap();
                kinds[5] += 1;
            }
            12 => {
                let mut car = Vec::new();
                if let Some((cid, data)) = seen.last() {
                    car.push(CarBlock {
                        cid: *cid,
                        data: data.clone(),
                    });
                }
                for _ in 0..3 {
                    counter += 1;
                    let (cid, data) = sized(counter, 50 + rng.below(900) as usize);
                    seen.push((cid, data.clone()));
                    car.push(CarBlock { cid, data });
                }
                store.import_car(&encode_car_v1(&car)).unwrap();
                kinds[6] += 1;
            }
            _ => {
                if rng.below(6) == 0 {
                    store.clear().unwrap();
                    pinned_roots.clear();
                    kinds[7] += 1;
                }
            }
        }
        assert_eq!(
            store.total_bytes().unwrap(),
            sum_in_db(store),
            "{what}: after step {step}, a kind {kind}"
        );
        if step % 97 == 96 {
            // A commit that fails: the batch is rolled back, or the write is refused, and the total
            // is whatever the database holds.
            fail_commits(store, true);
            for _ in 0..3 {
                counter += 1;
                let (cid, data) = sized(counter, 700);
                let _ = store.put_block(&cid, &data);
            }
            let _ = store.flush();
            fail_commits(store, false);
            kinds[8] += 1;
            assert_eq!(
                store.total_bytes().unwrap(),
                sum_in_db(store),
                "{what}: after a failed commit at step {step}"
            );
        }
    }
    store.flush().unwrap();
    assert_eq!(
        store.total_bytes().unwrap(),
        sum_in_db(store),
        "{what}: at the end"
    );
    for (kind, count) in kinds.iter().take(9).enumerate() {
        assert!(
            *count > 0,
            "{what}: the run never did a kind {kind} of write"
        );
    }
    assert!(passes(store).0 > 0, "{what}: the run never evicted");
}

#[test]
fn the_total_stays_exact_through_every_kind_of_write_held_any_way() {
    let dir = tempfile::tempdir().unwrap();
    let limit = 40_000;
    let exclusive = SqliteBlockStore::open_with(
        dir.path().join("exclusive.db"),
        limit,
        Locking::Exclusive,
        DOTFILE,
    )
    .unwrap();
    mixed_operations(&no_sync(exclusive), "exclusive");
    let shared = SqliteBlockStore::open_with(
        dir.path().join("shared.db"),
        limit,
        Locking::Shared,
        DOTFILE,
    )
    .unwrap();
    mixed_operations(&no_sync(shared), "shared");
    mixed_operations(&SqliteBlockStore::in_memory(limit).unwrap(), "in memory");
}

#[test]
fn a_put_of_a_block_the_store_holds_adds_nothing() {
    let store = SqliteBlockStore::in_memory(CAP).unwrap();
    let (cid, data) = sized(1, 300);
    for _ in 0..3 {
        store.put_block(&cid, &data).unwrap();
    }
    assert_eq!(store.total_bytes().unwrap(), 300);
    assert_eq!(store.block_count().unwrap(), 1);
    let other = store.scoped(BlockPartition::keyed("site").unwrap());
    other.put_block(&cid, &data).unwrap();
    assert_eq!(
        store.total_bytes().unwrap(),
        600,
        "a partition keeps its own copy"
    );
    assert_eq!(store.total_bytes().unwrap(), sum_in_db(&store));
}

#[test]
fn the_total_is_taken_from_the_database_once_and_then_kept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    {
        let store = SqliteBlockStore::open_with(&path, CAP, Locking::Exclusive, DOTFILE).unwrap();
        for n in 0..5 {
            let (cid, data) = sized(n, 200);
            store.put_block(&cid, &data).unwrap();
        }
    }
    let store = SqliteBlockStore::open_with(&path, CAP, Locking::Exclusive, DOTFILE).unwrap();
    assert_eq!(
        store.total_bytes().unwrap(),
        1000,
        "taken from what the file holds"
    );
    // Held exclusively nothing else writes the file: a row put behind the store's back is not seen.
    store
        .conn
        .lock()
        .read()
        .execute(
            "INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at) VALUES (x'01', 85, 77, x'00', 1, 1)",
            [],
        )
        .unwrap();
    assert_eq!(
        store.total_bytes().unwrap(),
        1000,
        "a kept number, not a scan"
    );
    assert_eq!(sum_in_db(&store), 1077);
    store.conn.lock().forget_bytes();
    assert_eq!(
        store.total_bytes().unwrap(),
        1077,
        "and taken again when it is forgotten"
    );
}

#[test]
fn a_store_held_shared_sees_what_another_connection_wrote() {
    for vfs in [None, DOTFILE] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blocks.db");
        let first = SqliteBlockStore::open_with(&path, CAP, Locking::Shared, vfs).unwrap();
        assert!(first.conn.lock().watch_other_writers);
        for n in 0..4 {
            let (cid, data) = sized(n, 100);
            first.put_block(&cid, &data).unwrap();
        }
        assert_eq!(first.total_bytes().unwrap(), 400, "{vfs:?}");

        // The CLI's import beside a running native node: a second connection, a second process's way.
        let second = SqliteBlockStore::open_with(&path, CAP, Locking::Shared, vfs).unwrap();
        let (cid, data) = sized(10, 250);
        second.put_block(&cid, &data).unwrap();
        assert_eq!(
            first.total_bytes().unwrap(),
            650,
            "{vfs:?}: the next total counts the row"
        );
        // One more put of its own: the kept number is moved from a total that is right.
        let (own, own_data) = sized(11, 50);
        first.put_block(&own, &own_data).unwrap();
        assert_eq!(first.total_bytes().unwrap(), 700, "{vfs:?}");
        second.trim_blocks_to(0).unwrap();
        assert_eq!(
            first.total_bytes().unwrap(),
            0,
            "{vfs:?}: what the other connection evicted is not counted"
        );
        assert_eq!(first.total_bytes().unwrap(), sum_in_db(&first));
    }
}

#[test]
fn only_a_store_another_process_may_write_watches_for_it() {
    let dir = tempfile::tempdir().unwrap();
    let exclusive =
        SqliteBlockStore::open_with(dir.path().join("a.db"), CAP, Locking::Exclusive, DOTFILE)
            .unwrap();
    assert!(!exclusive.conn.lock().watch_other_writers);
    assert!(
        SqliteBlockStore::open_with(dir.path().join("b.db"), CAP, Locking::Shared, DOTFILE)
            .unwrap()
            .conn
            .lock()
            .watch_other_writers
    );
    assert!(
        !SqliteBlockStore::in_memory(CAP)
            .unwrap()
            .conn
            .lock()
            .watch_other_writers
    );
}

/// The steps of a put under the limit, of a put that evicts, and of a read of a stored block, in a
/// store of `rows` rows.
fn work_at(rows: u64, locking: Locking) -> (u64, u64, u64) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = no_sync(
        SqliteBlockStore::open_with(dir.path().join("blocks.db"), CAP, locking, DOTFILE).unwrap(),
    );
    // Every row is written in the same second, as a walk's or an import's are, in one transaction.
    {
        let mut db = store.conn.lock();
        let tx = db.write().unwrap().transaction().unwrap();
        for n in 0..rows {
            let (cid, data) = sized(n, 64);
            tx.execute(
                "INSERT INTO blocks(cid, codec, size, data, inserted_at, last_accessed_at) VALUES (?1, 85, 64, ?2, ?3, ?3)",
                params![store.row_key(&cid), data, now_secs() as i64],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        db.forget_bytes();
    }
    assert_eq!(store.block_count().unwrap(), rows);
    // The first time the total is asked for it is read from the database, an index of sizes and no more;
    // after that it is kept.
    let first = steps_of(&store, || {
        assert_eq!(store.total_bytes().unwrap(), rows * 64)
    });
    eprintln!("{locking:?}: the first total in {rows} rows took {first} steps");

    let (cid, data) = sized(rows, 64);
    let under = steps_of(&store, || store.put_block(&cid, &data).unwrap());
    store.flush().unwrap();

    // Just over the limit: it is what the store holds now, and a put leaves it one block over.
    store.max_bytes = store.total_bytes().unwrap();
    store.eviction_margin = 0;
    let before = passes(&store);
    let (cid, data) = sized(rows + 1, 64);
    let evicting = steps_of(&store, || store.put_block(&cid, &data).unwrap());
    store.flush().unwrap();
    let after = passes(&store);
    assert_eq!(
        (after.0 - before.0, after.1 - before.1),
        (1, 1),
        "one pass, one cursor"
    );
    assert_eq!(store.total_bytes().unwrap(), store.max_bytes);
    assert!(
        !store.has_block(&sized(0, 64).0).unwrap(),
        "the oldest block went"
    );
    assert!(store.has_block(&cid).unwrap());

    let (stored, stored_data) = sized(rows / 2, 64);
    store.hot.lock().clear();
    let read = steps_of(&store, || {
        assert_eq!(
            store.get(&stored).unwrap().unwrap().data(),
            stored_data.as_slice()
        );
    });
    (under, evicting, read)
}

#[test]
fn a_puts_work_does_not_grow_with_the_table() {
    for locking in [Locking::Exclusive, Locking::Shared] {
        let small = work_at(200, locking);
        let large = work_at(20_000, locking);
        eprintln!("{locking:?} steps (put under the limit, put that evicts, read): 200 rows {small:?}, 20,000 rows {large:?}");
        for (what, a, b) in [
            ("a put under the limit", small.0, large.0),
            ("a put that evicts", small.1, large.1),
            ("a read of a stored block", small.2, large.2),
        ] {
            assert!(a > 0 && b > 0, "{locking:?}: {what}: steps were counted");
            let (low, high) = (a.min(b), a.max(b));
            assert!(
                high <= 2 * low,
                "{locking:?}: {what} took {a} steps in 200 rows and {b} in 20,000"
            );
        }
    }
}

#[test]
fn the_sum_of_sizes_reads_an_index_and_the_eviction_cursor_sorts_nothing() {
    let store = SqliteBlockStore::in_memory(CAP).unwrap();
    let plan = |sql: &str| -> Vec<String> {
        let db = store.conn.lock();
        let mut stmt = db
            .read()
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap();
        stmt.query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap()
    };
    let sum = plan("SELECT COALESCE(SUM(size), 0) FROM blocks");
    assert!(
        sum.iter()
            .any(|line| line.contains("COVERING INDEX blocks_size")),
        "the sum reads the index of sizes: {sum:?}"
    );
    let cursor = plan(OLDEST_UNPINNED_SQL);
    assert!(
        cursor
            .iter()
            .any(|line| line.contains("INDEX blocks_last_accessed")),
        "the cursor walks the index of access times: {cursor:?}"
    );
    assert!(
        !cursor.iter().any(|line| line.contains("TEMP B-TREE")),
        "and sorts no group of rows with the same access time: {cursor:?}"
    );
}

#[test]
fn a_store_at_its_limit_evicts_in_passes_and_keeps_pins_and_readers() {
    for locking in [Locking::Exclusive, Locking::Shared] {
        let dir = tempfile::tempdir().unwrap();
        let limit = 1_000_000;
        let store = no_sync(
            SqliteBlockStore::open_with(dir.path().join("blocks.db"), limit, locking, DOTFILE)
                .unwrap(),
        );
        assert_eq!(store.eviction_margin, limit / 32);
        let mut rng = Rng(0xDEAD_BEEF_1234_5678);
        let mut order: Vec<Cid> = Vec::new();
        let put = |store: &SqliteBlockStore, rng: &mut Rng, order: &mut Vec<Cid>| {
            let (cid, data) = sized(order.len() as u64 + 1, 100 + rng.below(1900) as usize);
            store.put_block(&cid, &data).unwrap();
            order.push(cid);
        };
        // The oldest blocks: three pinned, two read from, and the rest ordinary.
        for _ in 0..6 {
            put(&store, &mut rng, &mut order);
        }
        let early: Vec<Cid> = order.clone();
        store.pin(&early[0], &early[..3], 1 << 20).unwrap();
        store.retain_block(&early[3]).unwrap();
        store.retain_block(&early[4]).unwrap();
        for _ in 0..800 {
            put(&store, &mut rng, &mut order);
        }
        let before = passes(&store);
        let mut held = 0;
        for _ in 0..500 {
            put(&store, &mut rng, &mut order);
            let total = store.total_bytes().unwrap();
            assert!(
                total <= limit,
                "{locking:?}: {total} bytes after a put, over the limit of {limit}"
            );
            held = held.max(total);
        }
        let ran = passes(&store).0 - before.0;
        eprintln!("{locking:?}: 500 puts at the limit ran {ran} passes; the store held up to {held} of {limit}");
        assert!(ran > 0, "{locking:?}: the run evicts");
        assert!(ran <= 500 / 10, "{locking:?}: {ran} passes for 500 puts");
        assert_eq!(passes(&store).0, passes(&store).1, "a cursor a pass");
        assert_eq!(store.total_bytes().unwrap(), sum_in_db(&store));

        for cid in &early[..5] {
            assert!(
                store.has_block(cid).unwrap(),
                "{locking:?}: a pinned or retained block stays"
            );
        }
        // The blocks that went are the oldest of those that could: every one that is gone is older than
        // every one that is left.
        let evictable = |index: usize| index >= 5;
        let gone: Vec<usize> = (0..order.len())
            .filter(|i| evictable(*i) && !store.has_block(&order[*i]).unwrap())
            .collect();
        let left: Vec<usize> = (0..order.len())
            .filter(|i| evictable(*i) && store.has_block(&order[*i]).unwrap())
            .collect();
        assert!(!gone.is_empty() && !left.is_empty());
        assert!(
            gone.last().unwrap() < left.first().unwrap(),
            "{locking:?}: the oldest went first"
        );
        for cid in &early[3..5] {
            store.release_block(cid);
        }
    }
}

#[test]
fn a_pass_leaves_the_store_the_margin_under_its_limit() {
    let store = SqliteBlockStore::in_memory(10_000).unwrap();
    assert_eq!(store.eviction_margin, 10_000 / 32);
    for n in 0..100 {
        let (cid, data) = sized(n, 100);
        store.put_block(&cid, &data).unwrap();
    }
    assert_eq!(
        store.total_bytes().unwrap(),
        10_000,
        "a store at its limit is not over it"
    );
    let (cid, data) = sized(100, 100);
    store.put_block(&cid, &data).unwrap();
    // 10,100 bytes held; down to 10,000 - 312 takes five blocks of 100.
    assert_eq!(store.total_bytes().unwrap(), 9_600);
    assert_eq!(passes(&store), (1, 1));
    for n in 0..5 {
        assert!(!store.has_block(&sized(n, 100).0).unwrap());
    }
    assert!(store.has_block(&sized(5, 100).0).unwrap());
    // The next four puts find room: no pass.
    for n in 101..105 {
        let (cid, data) = sized(n, 100);
        store.put_block(&cid, &data).unwrap();
    }
    assert_eq!(passes(&store), (1, 1));
}

#[test]
fn the_margin_is_a_32nd_of_the_limit_and_at_most_16_mib() {
    assert_eq!(eviction_margin(256 * 1024 * 1024), 8 * 1024 * 1024);
    assert_eq!(eviction_margin(512 * 1024 * 1024), 16 * 1024 * 1024);
    assert_eq!(eviction_margin(8 * 1024 * 1024 * 1024), 16 * 1024 * 1024);
    assert_eq!(eviction_margin(31), 0);
    assert_eq!(eviction_margin(0), 0);
}

#[test]
fn trimming_goes_down_to_the_size_named_and_no_further() {
    // A limit with a margin of 2 MiB: a trim has none.
    let store = SqliteBlockStore::in_memory(CAP).unwrap();
    assert!(store.eviction_margin > 0);
    for n in 0..10 {
        let (cid, data) = sized(n, 1000);
        store.put_block(&cid, &data).unwrap();
    }
    store.trim_blocks_to(5_000).unwrap();
    assert_eq!(store.total_bytes().unwrap(), 5_000);
    assert_eq!(store.block_count().unwrap(), 5);
    store.trim_blocks_to(5_500).unwrap();
    assert_eq!(
        store.block_count().unwrap(),
        5,
        "a trim to a size above what it holds does nothing"
    );
    store.trim_blocks_to(0).unwrap();
    assert_eq!(store.total_bytes().unwrap(), 0);
}

#[test]
fn many_pinned_blocks_older_than_every_unpinned_one_cost_one_cursor() {
    let store = SqliteBlockStore::in_memory(CAP).unwrap();
    let pinned: Vec<(Cid, Vec<u8>)> = (0..300).map(|n| sized(n, 100)).collect();
    for (cid, data) in &pinned {
        store.put_block(cid, data).unwrap();
    }
    let cids: Vec<Cid> = pinned.iter().map(|(cid, _)| *cid).collect();
    store.pin(&cids[0], &cids, 1 << 20).unwrap();
    for n in 1000..1010 {
        let (cid, data) = sized(n, 100);
        store.put_block(&cid, &data).unwrap();
    }
    // Every pinned block is older than every other one.
    store
        .conn
        .lock()
        .read()
        .execute(
            "UPDATE blocks SET last_accessed_at = last_accessed_at - 1000
             WHERE cid IN (SELECT cid FROM pin_blocks)",
            [],
        )
        .unwrap();
    let total = store.total_bytes().unwrap();
    let mut store = store;
    store.max_bytes = total;
    store.eviction_margin = 0;
    let (cid, data) = sized(2000, 100);
    let before = passes(&store);
    store.put_block(&cid, &data).unwrap();
    assert_eq!(passes(&store).0 - before.0, 1);
    assert_eq!(
        passes(&store).1 - before.1,
        1,
        "one cursor, past 300 pinned blocks"
    );
    assert!(
        !store.has_block(&sized(1000, 100).0).unwrap(),
        "the oldest unpinned block went"
    );
    assert!(store.has_block(&sized(1001, 100).0).unwrap());
    for cid in &cids {
        assert!(store.has_block(cid).unwrap(), "a pinned block stays");
    }
    assert_eq!(store.total_bytes().unwrap(), sum_in_db(&store));
}

#[test]
fn an_earlier_builds_file_gets_the_index_and_reports_the_right_total() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blocks.db");
    {
        let store = SqliteBlockStore::open_with(&path, CAP, Locking::Exclusive, DOTFILE).unwrap();
        for n in 0..50 {
            let (cid, data) = sized(n, 120 + n as usize);
            store.put_block(&cid, &data).unwrap();
        }
        // The file as a build without the index left it: the same schema version, no index of sizes.
        store
            .conn
            .lock()
            .write()
            .unwrap()
            .execute_batch("DROP INDEX blocks_size")
            .unwrap();
    }
    let indexes = |path: &Path| -> Vec<String> {
        let conn = Connection::open_with_flags_and_vfs(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY,
            "unix-dotfile",
        )
        .unwrap();
        let mut stmt = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'blocks'")
            .unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|row| row.unwrap())
            .collect()
    };
    assert!(!indexes(&path).contains(&"blocks_size".to_string()));
    let version = |store: &SqliteBlockStore| -> String {
        store
            .conn
            .lock()
            .read()
            .query_row(
                "SELECT value FROM metadata WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };

    let store = SqliteBlockStore::open_with(&path, CAP, Locking::Exclusive, DOTFILE).unwrap();
    assert_eq!(
        version(&store),
        SCHEMA_VERSION,
        "the schema version is the one an earlier build has"
    );
    assert_eq!(store.block_count().unwrap(), 50, "its rows are kept");
    assert_eq!(
        store.total_bytes().unwrap(),
        (0..50).map(|n| 120 + n).sum::<u64>()
    );
    drop(store);
    assert!(
        indexes(&path).contains(&"blocks_size".to_string()),
        "this build made the index"
    );

    // An earlier build opens it again: it knows no index of sizes, and SQLite keeps this one up to date.
    let earlier = SqliteBlockStore::open_with(&path, CAP, Locking::Shared, DOTFILE).unwrap();
    let (cid, data) = sized(100, 500);
    earlier.put_block(&cid, &data).unwrap();
    assert_eq!(earlier.total_bytes().unwrap(), sum_in_db(&earlier));
}

#[test]
fn a_batch_that_fails_to_commit_is_not_counted() {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteBlockStore::open_with(
        dir.path().join("blocks.db"),
        CAP,
        Locking::Exclusive,
        DOTFILE,
    )
    .unwrap();
    store.conn.lock().max_age = Duration::from_secs(3600);
    let (kept, kept_data) = sized(0, 400);
    store.put_block(&kept, &kept_data).unwrap();
    store.flush().unwrap();
    assert_eq!(store.total_bytes().unwrap(), 400);

    fail_commits(&store, true);
    for n in 1..4 {
        let (cid, data) = sized(n, 400);
        store.put_block(&cid, &data).unwrap();
    }
    assert_eq!(
        store.total_bytes().unwrap(),
        1600,
        "a batch that is open is counted"
    );
    assert!(store.flush().is_err());
    assert_eq!(
        store.total_bytes().unwrap(),
        400,
        "and no longer when it is dropped"
    );
    fail_commits(&store, false);
    assert_eq!(store.total_bytes().unwrap(), sum_in_db(&store));
}
