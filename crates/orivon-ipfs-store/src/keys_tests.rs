//! Tests of the sealed keys: what is in the files, what a wrong secret does, and the move of the
//! plain keys an earlier version kept in the cache database.

use super::*;
use crate::publish::{legacy_ipns_rows, table_exists, table_rows};
use crate::{BlockPartition, LegacyKeys, SqliteBlockStore};
use std::path::PathBuf;

const CAP: u64 = 64 * 1024 * 1024;

fn secret(byte: u8) -> KeySecret {
    KeySecret::from_hex(&format!("{byte:02x}").repeat(32)).unwrap()
}

/// What `Keypair::to_protobuf_encoding` makes of an Ed25519 key: a 4 byte header, 32 bytes of
/// secret and 32 of public key.
fn keypair() -> Vec<u8> {
    let mut bytes = vec![0x08, 0x01, 0x12, 0x40];
    bytes.extend_from_slice(&random_bytes::<64>().unwrap());
    bytes
}

/// What a leak of `plain` looks like in a file: the whole encoding, or the secret half alone.
fn needles(plain: &[u8]) -> Vec<Vec<u8>> {
    vec![plain.to_vec(), plain[4..36].to_vec()]
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|window| window == needle)
}

/// The files of `dir` that hold any of the `needles`, by name.
fn leaks(dir: &Path, needles: &[Vec<u8>]) -> Vec<String> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let bytes = std::fs::read(entry.path()).unwrap_or_default();
        if needles.iter().any(|needle| contains(&bytes, needle)) {
            found.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    found.sort();
    found
}

fn file_bytes(path: &Path) -> Vec<u8> {
    std::fs::read(path).unwrap()
}

fn checkpoint(conn: &Connection) {
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
}

fn record(cid: &str) -> StoredIpnsRecord {
    StoredIpnsRecord {
        value: format!("/ipfs/{cid}"),
        sequence: 3,
        valid_until: 2_000_000_000,
        made_at: 1_000_000_000,
        bytes: b"a signed record, public by nature".to_vec(),
    }
}

const LEGACY_SCHEMA: &str = r#"
    CREATE TABLE node_identity (id INTEGER PRIMARY KEY CHECK (id = 1), keypair BLOB NOT NULL);
    CREATE TABLE ipns_keys (
        partition TEXT NOT NULL, label TEXT NOT NULL, keypair BLOB NOT NULL, created_at INTEGER NOT NULL,
        value TEXT, sequence INTEGER, valid_until INTEGER, made_at INTEGER, record BLOB,
        PRIMARY KEY (partition, label)
    ) WITHOUT ROWID;
"#;

struct Legacy {
    identity: Vec<u8>,
    /// (scope, label, key, record)
    keys: Vec<(&'static str, &'static str, Vec<u8>, Option<StoredIpnsRecord>)>,
}

impl Legacy {
    fn new() -> Self {
        Self {
            identity: keypair(),
            keys: vec![
                ("scope-a", "site", keypair(), Some(record("bafkqaddwgevxmmraojswg33smq"))),
                ("scope-a", "blog", keypair(), None),
                ("scope-b", "site", keypair(), None),
            ],
        }
    }

    /// Writes the rows as the earlier version did, then closes the database. `wal` is the journal
    /// mode it was in: the build for WASI has no WAL, and a native one does.
    fn plant(&self, db: &Path, wal: bool) {
        let conn = Connection::open(db).unwrap();
        if wal {
            conn.execute_batch("PRAGMA journal_mode = WAL").unwrap();
        }
        conn.execute_batch(LEGACY_SCHEMA).unwrap();
        conn.execute("INSERT INTO node_identity(id, keypair) VALUES (1, ?1)", params![self.identity])
            .unwrap();
        for (n, (scope, label, key, record)) in self.keys.iter().enumerate() {
            conn.execute(
                "INSERT INTO ipns_keys(partition, label, keypair, created_at, value, sequence, valid_until, made_at, record)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    scope,
                    label,
                    key,
                    1_000 + n as i64,
                    record.as_ref().map(|r| r.value.clone()),
                    record.as_ref().map(|r| r.sequence as i64),
                    record.as_ref().map(|r| r.valid_until as i64),
                    record.as_ref().map(|r| r.made_at as i64),
                    record.as_ref().map(|r| r.bytes.clone()),
                ],
            )
            .unwrap();
        }
    }

    fn needles(&self) -> Vec<Vec<u8>> {
        std::iter::once(&self.identity)
            .chain(self.keys.iter().map(|(_, _, key, _)| key))
            .flat_map(|plain| needles(plain))
            .collect()
    }
}

fn open_sealed_store(dir: &Path, secret: &KeySecret) -> SqliteBlockStore {
    SqliteBlockStore::open(dir.join("blocks.db"), CAP)
        .unwrap()
        .with_keys(KeyVault::open_sealed(&dir.join("keys.db"), secret).unwrap())
}

fn legacy_row_count(store: &SqliteBlockStore, table: &str) -> i64 {
    let db = store.conn.lock();
    let conn = db.read();
    if !table_exists(conn, table) {
        return -1;
    }
    table_rows(conn, table)
}

#[test]
fn a_secret_is_32_to_128_hex_characters_and_never_shows_in_debug() {
    for bad in ["", &"a".repeat(30), &"a".repeat(31), &"a".repeat(33), &"a".repeat(130), &"g".repeat(32), &"é".repeat(16)] {
        assert!(KeySecret::from_hex(bad).is_err(), "{bad:?}");
    }
    for good in [32, 64, 128] {
        assert!(KeySecret::from_hex(&"Ab".repeat(good / 2)).is_ok());
    }
    let text = "0123456789abcdef".repeat(4);
    let shown = format!("{:?}", KeySecret::from_hex(&text).unwrap());
    assert!(!shown.contains("0123") && !shown.contains("456789"), "{shown}");
    let row = IpnsKeyRow {
        label: "site".into(),
        keypair: vec![0xAB; 68],
        created_at: 1,
        record: None,
    };
    assert!(!format!("{row:?}").contains("171"), "a key never shows in Debug");
}

// T1
#[test]
fn a_created_key_and_the_identity_are_not_in_keys_db_in_plain() {
    let dir = tempfile::tempdir().unwrap();
    let vault = KeyVault::open_sealed(&dir.path().join("keys.db"), &secret(1)).unwrap();
    assert_eq!(vault.mode(), KeyMode::Sealed);
    let (key, identity) = (keypair(), keypair());
    vault.ipns_key_create("scope", "site", &key, 8).unwrap();
    vault.node_identity(&identity).unwrap();
    vault.ipns_record_put("scope", "site", &record("bafkqaddwgevxmmraojswg33smq")).unwrap();

    let all: Vec<Vec<u8>> = needles(&key).into_iter().chain(needles(&identity)).collect();
    assert_eq!(leaks(dir.path(), &all), Vec::<String>::new(), "before a checkpoint");
    checkpoint(&vault.vault.lock().conn);
    assert_eq!(leaks(dir.path(), &all), Vec::<String>::new(), "after a checkpoint");

    // The scan reads what is there: the record is public and is found.
    assert_eq!(leaks(dir.path(), &[b"a signed record".to_vec()]), vec!["keys.db".to_string()]);
    assert_eq!(vault.ipns_key("scope", "site").unwrap().unwrap().keypair, key);
    assert_eq!(vault.node_identity(&keypair()).unwrap(), identity);
}

// T2
#[test]
fn a_wrong_secret_locks_the_keys_and_leaves_keys_db_as_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys.db");
    let (key, identity) = (keypair(), keypair());
    {
        let vault = KeyVault::open_sealed(&path, &secret(1)).unwrap();
        vault.ipns_key_create("scope", "site", &key, 8).unwrap();
        vault.node_identity(&identity).unwrap();
    }
    let before = file_bytes(&path);

    let locked = KeyVault::open_sealed(&path, &secret(2)).unwrap();
    assert_eq!(locked.mode(), KeyMode::Locked);
    assert!(matches!(locked.ipns_key_create("scope", "new", &keypair(), 8), Err(StoreError::KeysLocked)));
    assert!(matches!(locked.ipns_key("scope", "site"), Err(StoreError::KeysLocked)));
    assert!(matches!(locked.ipns_keys("scope"), Err(StoreError::KeysLocked)));
    assert!(matches!(locked.ipns_key_delete("scope", "site"), Err(StoreError::KeysLocked)));
    assert!(matches!(
        locked.ipns_record_put("scope", "site", &record("bafkqaddwgevxmmraojswg33smq")),
        Err(StoreError::KeysLocked)
    ));
    assert!(locked.ipns_records_everywhere().unwrap().is_empty());
    let ephemeral = keypair();
    assert_eq!(locked.node_identity(&ephemeral).unwrap(), ephemeral, "the identity lasts this run");
    assert_ne!(ephemeral, identity);
    drop(locked);

    assert!(file_bytes(&path) == before, "keys.db is byte for byte what it was");
    let again = KeyVault::open_sealed(&path, &secret(1)).unwrap();
    assert_eq!(again.mode(), KeyMode::Sealed);
    assert_eq!(again.ipns_key("scope", "site").unwrap().unwrap().keypair, key);
    assert_eq!(again.node_identity(&keypair()).unwrap(), identity, "and the right secret still opens it");
}

#[test]
fn a_wrong_secret_leaves_a_database_with_a_journal_in_use_as_it_was() {
    let live = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let key = keypair();
    let vault = KeyVault::open_sealed(&live.path().join("keys.db"), &secret(1)).unwrap();
    vault.ipns_key_create("scope", "site", &key, 8).unwrap();
    // What a node that was stopped without closing the database leaves: the journal holds the key.
    for name in ["keys.db", "keys.db-wal"] {
        std::fs::copy(live.path().join(name), image.path().join(name)).unwrap();
    }
    assert!(!file_bytes(&image.path().join("keys.db-wal")).is_empty());
    let before = file_bytes(&image.path().join("keys.db"));

    let locked = KeyVault::open_sealed(&image.path().join("keys.db"), &secret(2)).unwrap();
    assert_eq!(locked.mode(), KeyMode::Locked);
    drop(locked);
    assert!(file_bytes(&image.path().join("keys.db")) == before);

    let opened = KeyVault::open_sealed(&image.path().join("keys.db"), &secret(1)).unwrap();
    assert_eq!(opened.mode(), KeyMode::Sealed);
    assert_eq!(opened.ipns_key("scope", "site").unwrap().unwrap().keypair, key, "the journal was not lost");
}

#[test]
fn a_write_cut_short_is_rolled_back_and_the_right_secret_still_opens_the_keys() {
    let live = tempfile::tempdir().unwrap();
    let image = tempfile::tempdir().unwrap();
    let key = keypair();
    {
        let vault = KeyVault::open_sealed(&live.path().join("keys.db"), &secret(1)).unwrap();
        vault.ipns_key_create("scope", "site", &key, 8).unwrap();
    }
    // Rollback-journal mode, as the build for WASI runs, and a write that spills its pages to the
    // file before it commits: the files at that moment are what a kill leaves.
    let writer = Connection::open(live.path().join("keys.db")).unwrap();
    writer.execute_batch("PRAGMA journal_mode = DELETE; PRAGMA cache_size = 1; BEGIN IMMEDIATE;").unwrap();
    for n in 0..400 {
        writer
            .execute(
                "INSERT INTO ipns_keys(scope, label, sealed, created_at) VALUES ('scope', ?1, zeroblob(1500), 1)",
                params![format!("phantom-{n}")],
            )
            .unwrap();
    }
    for name in ["keys.db", "keys.db-journal"] {
        std::fs::copy(live.path().join(name), image.path().join(name)).expect("the write left a journal");
    }
    drop(writer);

    for (wrong, copy) in [(2u8, "wrong"), (1, "right")] {
        let dir = tempfile::tempdir().unwrap();
        for name in ["keys.db", "keys.db-journal"] {
            std::fs::copy(image.path().join(name), dir.path().join(name)).unwrap();
        }
        let vault = KeyVault::open_sealed(&dir.path().join("keys.db"), &secret(wrong)).unwrap();
        if copy == "right" {
            assert_eq!(vault.mode(), KeyMode::Sealed);
            assert_eq!(vault.ipns_key("scope", "site").unwrap().unwrap().keypair, key);
            assert_eq!(vault.ipns_keys("scope").unwrap().len(), 1, "the cut-short write is gone");
        } else {
            assert_eq!(vault.mode(), KeyMode::Locked);
        }
    }
}

#[test]
fn a_file_that_is_not_ours_is_locked_and_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys.db");
    for content in [b"not a database at all, just text, long enough to be a page".to_vec(), {
        let other = Connection::open(&path).unwrap();
        other.execute_batch("CREATE TABLE meta(key TEXT PRIMARY KEY, value BLOB); INSERT INTO meta VALUES ('version', x'32');").unwrap();
        drop(other);
        file_bytes(&path)
    }] {
        std::fs::write(&path, &content).unwrap();
        let vault = KeyVault::open_sealed(&path, &secret(1)).unwrap();
        assert_eq!(vault.mode(), KeyMode::Locked);
        drop(vault);
        assert!(file_bytes(&path) == content);
    }
}

// T3
#[test]
fn a_sealed_value_copied_to_another_row_does_not_open() {
    let dir = tempfile::tempdir().unwrap();
    let vault = KeyVault::open_sealed(&dir.path().join("keys.db"), &secret(1)).unwrap();
    for (scope, label) in [("a", "x"), ("b", "x"), ("a", "y")] {
        vault.ipns_key_create(scope, label, &keypair(), 8).unwrap();
    }
    vault.node_identity(&keypair()).unwrap();
    let take = |scope: &str, label: &str| -> Vec<u8> {
        vault
            .vault
            .lock()
            .conn
            .query_row("SELECT sealed FROM ipns_keys WHERE scope = ?1 AND label = ?2", params![scope, label], |row| row.get(0))
            .unwrap()
    };
    let from_a_x = take("a", "x");
    let from_identity: Vec<u8> = vault
        .vault
        .lock()
        .conn
        .query_row("SELECT sealed FROM node_identity WHERE id = 1", [], |row| row.get(0))
        .unwrap();

    let key = vault.vault.lock().key;
    assert!(unseal(&key, &associated_data(Kind::Ipns, "a", "x"), &from_a_x).is_some(), "the control opens");
    for (kind, scope, label) in [
        (Kind::Ipns, "b", "x"),
        (Kind::Ipns, "a", "y"),
        (Kind::Identity, "", ""),
        (Kind::Check, "", ""),
    ] {
        assert!(unseal(&key, &associated_data(kind, scope, label), &from_a_x).is_none());
    }
    assert!(unseal(&key, &associated_data(Kind::Ipns, "a", "x"), &from_identity).is_none());

    let put = |sql: &str, blob: &[u8], scope: &str, label: &str| {
        vault.vault.lock().conn.execute(sql, params![blob, scope, label]).unwrap();
    };
    put("UPDATE ipns_keys SET sealed = ?1 WHERE scope = ?2 AND label = ?3", &from_a_x, "b", "x");
    assert!(matches!(vault.ipns_key("b", "x"), Err(StoreError::KeyUnreadable)), "another scope");
    put("UPDATE ipns_keys SET sealed = ?1 WHERE scope = ?2 AND label = ?3", &from_a_x, "a", "y");
    assert!(matches!(vault.ipns_key("a", "y"), Err(StoreError::KeyUnreadable)), "another label");
    vault.vault.lock().conn.execute("UPDATE node_identity SET sealed = ?1", params![from_a_x]).unwrap();
    assert!(matches!(vault.identity(), Err(StoreError::KeyUnreadable)), "another kind");
    put("UPDATE ipns_keys SET sealed = ?1 WHERE scope = ?2 AND label = ?3", &from_identity, "a", "x");
    assert!(matches!(vault.ipns_key("a", "x"), Err(StoreError::KeyUnreadable)), "an identity as a key");
}

#[test]
fn a_sealed_value_changed_by_a_bit_does_not_open() {
    let dir = tempfile::tempdir().unwrap();
    let vault = KeyVault::open_sealed(&dir.path().join("keys.db"), &secret(1)).unwrap();
    vault.ipns_key_create("a", "x", &keypair(), 8).unwrap();
    let mut sealed: Vec<u8> = vault
        .vault
        .lock()
        .conn
        .query_row("SELECT sealed FROM ipns_keys", [], |row| row.get(0))
        .unwrap();
    *sealed.last_mut().unwrap() ^= 1;
    vault.vault.lock().conn.execute("UPDATE ipns_keys SET sealed = ?1", params![sealed]).unwrap();
    assert!(matches!(vault.ipns_key("a", "x"), Err(StoreError::KeyUnreadable)));
}

#[test]
fn a_key_is_made_once_per_label_belongs_to_its_scope_and_is_capped() {
    let vault = KeyVault::memory();
    let first = vault.ipns_key_create("a", "site", b"key-one", 2).unwrap();
    let again = vault.ipns_key_create("a", "site", b"key-two", 2).unwrap();
    assert_eq!(first.keypair, b"key-one");
    assert_eq!(again.keypair, b"key-one", "asking twice is one key");
    assert_eq!(vault.ipns_key_create("b", "site", b"key-three", 2).unwrap().keypair, b"key-three");
    assert!(vault.ipns_key("b", "other").unwrap().is_none());
    vault.ipns_key_create("a", "other", b"k2", 2).unwrap();
    assert!(matches!(vault.ipns_key_create("a", "third", b"k3", 2), Err(StoreError::KeyCap { max: 2 })));
    assert!(vault.ipns_key_create("a", "site", b"k9", 2).is_ok(), "an existing label is not a new key");
    assert!(vault.ipns_key_create("b", "other", b"k4", 2).is_ok(), "the cap is each scope's own");
    assert_eq!(vault.ipns_keys("a").unwrap().len(), 2);
    assert!(!vault.ipns_key_delete("b", "nope").unwrap());
    assert!(vault.ipns_key_delete("a", "site").unwrap());
    assert!(vault.ipns_key("b", "site").unwrap().is_some(), "deleting a's key leaves b's");
}

#[test]
fn a_record_is_kept_with_its_key_and_only_for_a_key_that_exists() {
    let vault = KeyVault::memory();
    let record = record("bafkqaddwgevxmmraojswg33smq");
    assert!(matches!(vault.ipns_record_put("a", "site", &record), Err(StoreError::NoSuchKey(_))));
    vault.ipns_key_create("a", "site", b"k", 4).unwrap();
    assert!(vault.ipns_key("a", "site").unwrap().unwrap().record.is_none());
    assert!(vault.ipns_records_everywhere().unwrap().is_empty());
    vault.ipns_record_put("a", "site", &record).unwrap();
    assert_eq!(vault.ipns_key("a", "site").unwrap().unwrap().record, Some(record.clone()));
    assert!(vault.ipns_key("b", "site").unwrap().is_none());
    assert_eq!(
        vault.ipns_records_everywhere().unwrap(),
        vec![("a".to_string(), "site".to_string(), record)]
    );
}

#[test]
fn the_node_keeps_the_first_identity_it_was_given() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_sealed_store(dir.path(), &secret(1));
    assert_eq!(store.node_identity(b"first").unwrap(), b"first");
    assert_eq!(store.node_identity(b"second").unwrap(), b"first");
    drop(store);
    assert_eq!(open_sealed_store(dir.path(), &secret(1)).node_identity(b"third").unwrap(), b"first");
}

// T10
#[test]
fn clearing_the_cache_deletes_no_key() {
    let dir = tempfile::tempdir().unwrap();
    let (key, identity) = (keypair(), keypair());
    let stored = record("bafkqaddwgevxmmraojswg33smq");
    {
        let store = open_sealed_store(dir.path(), &secret(1));
        store.keys().ipns_key_create("scope", "site", &key, 8).unwrap();
        store.keys().ipns_record_put("scope", "site", &stored).unwrap();
        store.node_identity(&identity).unwrap();
        let part = store.scoped(BlockPartition::keyed("p").unwrap());
        let cid = orivon_ipfs_core::cid_from_data(orivon_ipfs_core::CODEC_RAW, b"block");
        part.put_block(&cid, b"block").unwrap();
    }
    // What the host's "Clear cached data" removes.
    for name in ["blocks.db", "blocks.db-wal", "blocks.db-shm", "blocks.db-journal"] {
        let _ = std::fs::remove_file(dir.path().join(name));
    }
    assert!(dir.path().join("keys.db").exists());

    let store = open_sealed_store(dir.path(), &secret(1));
    assert_eq!(store.keys().mode(), KeyMode::Sealed);
    let kept = store.keys().ipns_key("scope", "site").unwrap().unwrap();
    assert_eq!((kept.keypair, kept.record), (key, Some(stored)));
    assert_eq!(store.node_identity(&keypair()).unwrap(), identity);
}

#[test]
fn the_keys_survive_a_cache_schema_change() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = open_sealed_store(dir.path(), &secret(1));
        store.keys().ipns_key_create("a", "site", b"k", 4).unwrap();
        store.node_identity(b"me").unwrap();
        store
            .conn
            .lock()
            .write()
            .unwrap()
            .execute("UPDATE metadata SET value = 'old' WHERE key = 'schema_version'", [])
            .unwrap();
    }
    let store = open_sealed_store(dir.path(), &secret(1));
    assert!(store.keys().ipns_key("a", "site").unwrap().is_some());
    assert_eq!(store.node_identity(b"new").unwrap(), b"me");
}

// T4
#[test]
fn the_plain_keys_of_an_earlier_version_are_sealed_and_leave_no_trace() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = Legacy::new();
    legacy.plant(&dir.path().join("blocks.db"), true);
    assert_eq!(
        leaks(dir.path(), &legacy.needles()),
        vec!["blocks.db".to_string()],
        "the plain keys are in the cache database before the move"
    );

    let store = open_sealed_store(dir.path(), &secret(1));
    let moved = store.settle_legacy_keys();
    assert_eq!(moved, LegacyKeys { moved: 4, plain_left: false });
    assert!(!store.keys().plain_left());

    assert_eq!(store.node_identity(&keypair()).unwrap(), legacy.identity);
    for (scope, label, key, record) in &legacy.keys {
        let row = store.keys().ipns_key(scope, label).unwrap().unwrap();
        assert_eq!(&row.keypair, key, "{scope}/{label}");
        assert_eq!(&row.record, record, "{scope}/{label}");
    }
    assert_eq!(legacy_row_count(&store, "node_identity"), -1, "the tables are gone");
    assert_eq!(legacy_row_count(&store, "ipns_keys"), -1);
    assert_eq!(
        store.conn.lock().read().query_row("PRAGMA secure_delete", [], |row| row.get::<_, i64>(0)).unwrap(),
        0,
        "deleting cache blocks is not slowed afterwards"
    );
    assert_eq!(leaks(dir.path(), &legacy.needles()), Vec::<String>::new(), "not in any file, journal included");
    drop(store);

    let again = open_sealed_store(dir.path(), &secret(1));
    assert_eq!(again.settle_legacy_keys(), LegacyKeys { moved: 0, plain_left: false });
    assert_eq!(again.keys().ipns_keys("scope-a").unwrap().len(), 2);
    assert_eq!(leaks(dir.path(), &legacy.needles()), Vec::<String>::new());
}

#[test]
fn the_plain_keys_leave_no_trace_in_a_database_without_a_wal_either() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = Legacy::new();
    legacy.plant(&dir.path().join("blocks.db"), false);
    assert_eq!(leaks(dir.path(), &legacy.needles()), vec!["blocks.db".to_string()]);

    let store = open_sealed_store(dir.path(), &secret(1));
    // The build for WASI keeps the cache database in rollback-journal mode, as this makes it.
    store.conn.lock().write().unwrap().execute_batch("PRAGMA journal_mode = DELETE").unwrap();
    assert_eq!(store.settle_legacy_keys(), LegacyKeys { moved: 4, plain_left: false });
    assert_eq!(store.node_identity(&keypair()).unwrap(), legacy.identity);
    assert_eq!(leaks(dir.path(), &legacy.needles()), Vec::<String>::new());
    drop(store);
    assert_eq!(leaks(dir.path(), &legacy.needles()), Vec::<String>::new());
}

fn trigger(dir: &Path, sql: &str) {
    Connection::open(dir.join("keys.db")).unwrap().execute_batch(sql).unwrap();
}

// T5
#[test]
fn a_key_that_cannot_be_sealed_stays_in_the_cache_database() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = Legacy::new();
    legacy.plant(&dir.path().join("blocks.db"), true);
    let store = open_sealed_store(dir.path(), &secret(1));
    trigger(
        dir.path(),
        "CREATE TRIGGER refuse BEFORE INSERT ON ipns_keys BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    );

    let report = store.settle_legacy_keys();
    assert_eq!(report, LegacyKeys { moved: 1, plain_left: true }, "the identity moved, the keys did not");
    assert!(store.keys().plain_left());
    assert_eq!(legacy_row_count(&store, "ipns_keys"), 3, "no key was lost");
    let rows = legacy_ipns_rows(store.conn.lock().read());
    assert_eq!(rows.len(), 3);
    for (scope, label, key, record) in &legacy.keys {
        let row = rows.iter().find(|row| row.scope == *scope && row.label == *label).unwrap();
        assert_eq!((&row.keypair, &row.record), (key, record));
    }
    assert!(store.keys().ipns_keys("scope-a").unwrap().is_empty());

    // The next start, with the fault gone, finishes the move.
    trigger(dir.path(), "DROP TRIGGER refuse;");
    assert_eq!(store.settle_legacy_keys(), LegacyKeys { moved: 3, plain_left: false });
    assert_eq!(store.keys().ipns_keys("scope-a").unwrap().len(), 2);
    assert_eq!(leaks(dir.path(), &legacy.needles()), Vec::<String>::new());
}

#[test]
fn an_identity_that_cannot_be_sealed_is_used_as_it_is_until_it_can_be() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = Legacy::new();
    legacy.plant(&dir.path().join("blocks.db"), true);
    let store = open_sealed_store(dir.path(), &secret(1));
    trigger(
        dir.path(),
        "CREATE TRIGGER refuse BEFORE INSERT ON node_identity BEGIN SELECT RAISE(ABORT, 'refused'); END;",
    );
    let report = store.settle_legacy_keys();
    assert_eq!(report, LegacyKeys { moved: 3, plain_left: true });
    assert_eq!(legacy_row_count(&store, "node_identity"), 1);
    assert_eq!(store.node_identity(&keypair()).unwrap(), legacy.identity, "the node keeps its name");
    trigger(dir.path(), "DROP TRIGGER refuse;");
    assert_eq!(store.settle_legacy_keys(), LegacyKeys { moved: 1, plain_left: false });
    assert_eq!(store.node_identity(&keypair()).unwrap(), legacy.identity);
}

// T6
#[test]
fn a_plain_key_is_deleted_only_after_its_sealed_copy_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = Legacy::new();
    legacy.plant(&dir.path().join("blocks.db"), true);
    let store = open_sealed_store(dir.path(), &secret(1));
    trigger(
        dir.path(),
        "CREATE TRIGGER spoil AFTER INSERT ON ipns_keys
         BEGIN UPDATE ipns_keys SET sealed = x'00' WHERE scope = NEW.scope AND label = NEW.label; END;
         CREATE TRIGGER spoil_identity AFTER INSERT ON node_identity
         BEGIN UPDATE node_identity SET sealed = x'00'; END;",
    );

    let report = store.settle_legacy_keys();
    assert_eq!(report, LegacyKeys { moved: 0, plain_left: true });
    assert_eq!(legacy_row_count(&store, "ipns_keys"), 3);
    assert_eq!(legacy_row_count(&store, "node_identity"), 1);
    assert_eq!(legacy_ipns_rows(store.conn.lock().read()).len(), 3);
    assert_eq!(store.node_identity(&keypair()).unwrap(), legacy.identity);
    let copies: i64 = {
        let vault = store.keys().vault.lock();
        vault.conn.query_row("SELECT COUNT(*) FROM ipns_keys", [], |row| row.get(0)).unwrap()
    };
    assert_eq!(copies, 0, "a copy that does not read back is taken out again");

    trigger(dir.path(), "DROP TRIGGER spoil; DROP TRIGGER spoil_identity;");
    assert_eq!(store.settle_legacy_keys(), LegacyKeys { moved: 4, plain_left: false });
}

#[test]
fn a_key_already_in_keys_db_wins_over_a_plain_one_of_the_same_name() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = Legacy::new();
    legacy.plant(&dir.path().join("blocks.db"), true);
    let store = open_sealed_store(dir.path(), &secret(1));
    let (scope, label, same, _) = &legacy.keys[0];
    let other = keypair();
    store.keys().ipns_key_create(scope, label, same, 8).unwrap();
    let (scope_b, label_b, _, _) = &legacy.keys[2];
    store.keys().ipns_key_create(scope_b, label_b, &other, 8).unwrap();

    let report = store.settle_legacy_keys();
    assert_eq!(report, LegacyKeys { moved: 3, plain_left: true }, "the one that differs stays");
    assert_eq!(store.keys().ipns_key(scope_b, label_b).unwrap().unwrap().keypair, other);
    let left = legacy_ipns_rows(store.conn.lock().read());
    assert_eq!(left.len(), 1);
    assert_eq!((left[0].scope.as_str(), left[0].label.as_str()), (*scope_b, *label_b));
}

// T7
#[test]
fn keys_in_memory_touch_no_file_and_leave_the_plain_keys_alone() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = Legacy::new();
    legacy.plant(&dir.path().join("blocks.db"), true);
    let store = SqliteBlockStore::open(dir.path().join("blocks.db"), CAP).unwrap().with_keys(KeyVault::memory());
    let report = store.settle_legacy_keys();
    assert_eq!(report, LegacyKeys { moved: 0, plain_left: true });
    assert!(store.keys().plain_left());
    assert_eq!(legacy_row_count(&store, "node_identity"), 1);
    assert_eq!(legacy_row_count(&store, "ipns_keys"), 3);
    let ephemeral = keypair();
    assert_eq!(store.node_identity(&ephemeral).unwrap(), ephemeral, "the old identity is not used or moved");
    store.keys().ipns_key_create("scope-a", "new", &keypair(), 8).unwrap();
    assert!(!dir.path().join("keys.db").exists(), "no keys.db is made");
    drop(store);
    assert_eq!(leaks(dir.path(), &legacy.needles()), vec!["blocks.db".to_string()], "and the plain keys are as they were");

    // An existing keys.db is neither opened nor changed.
    let existing = open_sealed_store(dir.path(), &secret(1));
    existing.keys().ipns_key_create("scope-a", "sealed", &keypair(), 8).unwrap();
    drop(existing);
    let before = file_bytes(&dir.path().join("keys.db"));
    let memory = SqliteBlockStore::open(dir.path().join("blocks.db"), CAP).unwrap().with_keys(KeyVault::memory());
    memory.keys().ipns_key_create("scope-a", "memory", &keypair(), 8).unwrap();
    drop(memory);
    assert!(file_bytes(&dir.path().join("keys.db")) == before);
}

#[test]
fn locked_keys_leave_the_plain_keys_alone() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = Legacy::new();
    legacy.plant(&dir.path().join("blocks.db"), true);
    drop(open_sealed_store(dir.path(), &secret(1)));
    let store = open_sealed_store(dir.path(), &secret(2));
    assert_eq!(store.keys().mode(), KeyMode::Locked);
    assert_eq!(store.settle_legacy_keys(), LegacyKeys { moved: 0, plain_left: true });
    assert_eq!(legacy_row_count(&store, "ipns_keys"), 3);
    assert_eq!(legacy_row_count(&store, "node_identity"), 1);
    let sealed_by_first = store.keys().identity().unwrap();
    assert!(sealed_by_first.is_none(), "the locked vault holds nothing of keys.db");
}

#[test]
fn a_database_with_no_earlier_keys_reports_none_left() {
    let dir = tempfile::tempdir().unwrap();
    let store = open_sealed_store(dir.path(), &secret(1));
    assert_eq!(store.settle_legacy_keys(), LegacyKeys { moved: 0, plain_left: false });
    let path: PathBuf = dir.path().join("keys.db");
    assert!(path.exists());
}

#[test]
fn the_plain_keys_leave_no_trace_when_the_cache_database_is_held_exclusively() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = Legacy::new();
    // What the build for WASI left before it held the file exclusively: rollback-journal mode.
    legacy.plant(&dir.path().join("blocks.db"), false);
    assert_eq!(leaks(dir.path(), &legacy.needles()), vec!["blocks.db".to_string()]);

    let store = SqliteBlockStore::open_with(dir.path().join("blocks.db"), CAP, crate::Locking::Exclusive, Some("unix-dotfile"))
        .unwrap()
        .with_keys(KeyVault::open_sealed(&dir.path().join("keys.db"), &secret(1)).unwrap());
    assert_eq!(store.settle_legacy_keys(), LegacyKeys { moved: 4, plain_left: false });
    assert_eq!(store.node_identity(&keypair()).unwrap(), legacy.identity);
    assert_eq!(leaks(dir.path(), &legacy.needles()), Vec::<String>::new(), "not in the file nor in its journal");
    drop(store);
    assert_eq!(leaks(dir.path(), &legacy.needles()), Vec::<String>::new());
}
