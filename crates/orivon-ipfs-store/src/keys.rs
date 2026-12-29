//! The keys the node keeps so a person can publish: the node's own identity and the IPNS keys of
//! each key scope, sealed at rest in `keys.db`.
//!
//! `keys.db` lives beside the cache database but is not cache: clearing the cache deletes
//! `blocks.db` and leaves it. Every key is sealed with XChaCha20-Poly1305 under a key derived from
//! a secret the host holds (HKDF-SHA256 over the secret and a random salt kept in the file), and
//! each sealed value is bound to its row by the associated data, so a value copied to another row
//! does not open. The signed IPNS records are public by nature and stay in the clear.
//!
//! There are three modes. `Sealed`: `keys.db` opens with the secret. `Memory`: nothing is written;
//! the keys live in an in-memory database for this run. `Locked`: `keys.db` exists but was sealed
//! by another secret; it is not read further, not repaired and not overwritten, the key
//! operations refuse, and the node identity lasts this run only.

use crate::publish::{IpnsKeyRow, StoredIpnsRecord};
use crate::{now_secs, Result, StoreError};
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{Key, XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use parking_lot::Mutex;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};
use sha2::Sha256;
use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use thiserror::Error;

/// The layout of `keys.db`.
const FORMAT_VERSION: &[u8] = b"1";
const SEAL_MAGIC: &[u8; 4] = b"ORVK";
const SEAL_VERSION: u8 = 1;
const NONCE_LEN: usize = 24;
const TAG_LEN: usize = 16;
const SALT_LEN: usize = 16;
const HKDF_INFO: &[u8] = b"orivon-ipfs-node/keys/v1";
const AAD_PREFIX: &[u8] = b"orivon-ipfs-keys/v1\0";
const CHECK_PLAIN: &[u8] = b"orivon-ipfs-keys-check";
const SECRET_HEX_MIN: usize = 32;
const SECRET_HEX_MAX: usize = 128;

const SCHEMA: &str = r#"
    CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY NOT NULL,
        value BLOB NOT NULL
    );
    CREATE TABLE IF NOT EXISTS node_identity (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        sealed BLOB NOT NULL
    );
    CREATE TABLE IF NOT EXISTS ipns_keys (
        scope TEXT NOT NULL,
        label TEXT NOT NULL,
        sealed BLOB NOT NULL,
        created_at INTEGER NOT NULL,
        value TEXT,
        sequence INTEGER,
        valid_until INTEGER,
        made_at INTEGER,
        record BLOB,
        PRIMARY KEY (scope, label)
    ) WITHOUT ROWID;
"#;

/// The secret the keys are sealed under. Its `Debug` shows nothing of it.
#[derive(Clone)]
pub struct KeySecret(Vec<u8>);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("a key secret is 32 to 128 hexadecimal characters, an even number of them")]
pub struct KeySecretError;

impl KeySecret {
    /// The secret as the bytes `text` spells in hexadecimal: 32 to 128 characters.
    pub fn from_hex(text: &str) -> std::result::Result<Self, KeySecretError> {
        let digits = text.as_bytes();
        if !(SECRET_HEX_MIN..=SECRET_HEX_MAX).contains(&digits.len()) || digits.len() % 2 != 0 {
            return Err(KeySecretError);
        }
        let nibble = |digit: u8| (digit as char).to_digit(16).map(|value| value as u8);
        digits
            .chunks(2)
            .map(|pair| Some(nibble(pair[0])? << 4 | nibble(pair[1])?))
            .collect::<Option<Vec<u8>>>()
            .map(Self)
            .ok_or(KeySecretError)
    }
}

impl fmt::Debug for KeySecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("KeySecret(<redacted>)")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyMode {
    /// `keys.db` opened with the secret.
    Sealed,
    /// The keys live in memory for this run; no file is touched.
    Memory,
    /// `keys.db` was sealed by another secret and is left as it is.
    Locked,
}

impl KeyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sealed => "sealed",
            Self::Memory => "memory",
            Self::Locked => "locked",
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Check,
    Identity,
    Ipns,
}

impl Kind {
    fn name(self) -> &'static [u8] {
        match self {
            Self::Check => b"check",
            Self::Identity => b"identity",
            Self::Ipns => b"ipns",
        }
    }
}

/// What binds a sealed value to its row.
fn associated_data(kind: Kind, scope: &str, label: &str) -> Vec<u8> {
    let mut aad = Vec::with_capacity(AAD_PREFIX.len() + 16 + scope.len() + label.len());
    aad.extend_from_slice(AAD_PREFIX);
    aad.extend_from_slice(kind.name());
    aad.push(0);
    aad.extend_from_slice(scope.as_bytes());
    aad.push(0);
    aad.extend_from_slice(label.as_bytes());
    aad
}

fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0u8; N];
    getrandom::getrandom(&mut bytes)
        .map_err(|_| StoreError::Keys("the system gave no random bytes".into()))?;
    Ok(bytes)
}

fn derive_key(secret: &KeySecret, salt: &[u8]) -> [u8; 32] {
    let mut out = [0u8; 32];
    Hkdf::<Sha256>::new(Some(salt), &secret.0)
        .expand(HKDF_INFO, &mut out)
        .expect("32 bytes is a valid HKDF-SHA256 output length");
    out
}

/// `ORVK`, version 1, a random nonce, then the ciphertext with its tag.
fn seal(key: &[u8; 32], aad: &[u8], plain: &[u8]) -> Result<Vec<u8>> {
    let nonce = random_bytes::<NONCE_LEN>()?;
    let cipher = XChaCha20Poly1305::new(Key::from_slice(key));
    let body = cipher
        .encrypt(XNonce::from_slice(&nonce), Payload { msg: plain, aad })
        .map_err(|_| StoreError::Keys("a key could not be sealed".into()))?;
    let mut out = Vec::with_capacity(SEAL_MAGIC.len() + 1 + NONCE_LEN + body.len());
    out.extend_from_slice(SEAL_MAGIC);
    out.push(SEAL_VERSION);
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&body);
    Ok(out)
}

/// `None` when `sealed` is not a value sealed under `key` for the row `aad` names.
fn unseal(key: &[u8; 32], aad: &[u8], sealed: &[u8]) -> Option<Vec<u8>> {
    let head = SEAL_MAGIC.len() + 1;
    if sealed.len() < head + NONCE_LEN + TAG_LEN
        || &sealed[..SEAL_MAGIC.len()] != SEAL_MAGIC
        || sealed[SEAL_MAGIC.len()] != SEAL_VERSION
    {
        return None;
    }
    let nonce = XNonce::from_slice(&sealed[head..head + NONCE_LEN]);
    XChaCha20Poly1305::new(Key::from_slice(key))
        .decrypt(
            nonce,
            Payload {
                msg: &sealed[head + NONCE_LEN..],
                aad,
            },
        )
        .ok()
}

struct Vault {
    conn: Connection,
    key: [u8; 32],
}

impl Vault {
    fn seal(&self, kind: Kind, scope: &str, label: &str, plain: &[u8]) -> Result<Vec<u8>> {
        seal(&self.key, &associated_data(kind, scope, label), plain)
    }

    fn open(&self, kind: Kind, scope: &str, label: &str, sealed: &[u8]) -> Result<Vec<u8>> {
        unseal(&self.key, &associated_data(kind, scope, label), sealed)
            .ok_or(StoreError::KeyUnreadable)
    }
}

/// What the file at the keys path is, judged without writing to it.
enum Probe {
    /// Nothing there, or an empty database: nothing a key could be lost from.
    Empty,
    /// Sealed under this secret.
    Opens([u8; 32]),
    /// An interrupted write left a rollback journal, which only a writer can roll back.
    Interrupted,
    /// Anything else.
    Foreign,
}

fn probe(path: &Path, secret: &KeySecret) -> Probe {
    if !path.exists() {
        return Probe::Empty;
    }
    // Read-only, so that a file sealed by another secret is never written, checkpointed or
    // changed in any byte by looking at it.
    let Ok(conn) = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) else {
        return Probe::Foreign;
    };
    match conn.query_row("SELECT COUNT(*) FROM sqlite_master", [], |row| row.get::<_, i64>(0)) {
        Ok(0) => return Probe::Empty,
        Ok(_) => {}
        Err(rusqlite::Error::SqliteFailure(err, _)) if err.code == rusqlite::ErrorCode::ReadOnly => {
            return Probe::Interrupted
        }
        Err(_) => return Probe::Foreign,
    }
    let meta = |name: &str| -> Option<Vec<u8>> {
        conn.query_row("SELECT value FROM meta WHERE key = ?1", params![name], |row| row.get(0))
            .optional()
            .ok()
            .flatten()
    };
    let (Some(version), Some(salt), Some(check)) = (meta("version"), meta("salt"), meta("check"))
    else {
        return Probe::Foreign;
    };
    if version != FORMAT_VERSION {
        return Probe::Foreign;
    }
    let key = derive_key(secret, &salt);
    match unseal(&key, &associated_data(Kind::Check, "", ""), &check) {
        Some(plain) if plain == CHECK_PLAIN => Probe::Opens(key),
        _ => Probe::Foreign,
    }
}

/// An empty file that only its owner can read, made before SQLite makes its side files with the
/// same mode.
fn restrict(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let _ = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path);
    }
    #[cfg(not(unix))]
    let _ = path;
}

fn tune(conn: &Connection) -> Result<()> {
    // FULL: a key the person was told about must outlive a power cut.
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
    Ok(())
}

/// The keys of the node, behind the mode they are kept in.
#[derive(Clone)]
pub struct KeyVault {
    mode: KeyMode,
    vault: Arc<Mutex<Vault>>,
    plain_left: Arc<AtomicBool>,
}

impl fmt::Debug for KeyVault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyVault").field("mode", &self.mode).finish()
    }
}

impl KeyVault {
    fn from_parts(mode: KeyMode, conn: Connection, key: [u8; 32]) -> Self {
        Self {
            mode,
            vault: Arc::new(Mutex::new(Vault { conn, key })),
            plain_left: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Keys held in memory under a key that exists only for this run.
    fn ephemeral(mode: KeyMode) -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self::from_parts(mode, conn, random_bytes::<32>()?))
    }

    /// Keys that live in memory for this run; no file is created or opened.
    pub fn memory() -> Self {
        Self::ephemeral(KeyMode::Memory).expect("an in-memory database opens")
    }

    /// The keys of the file at `path`, sealed under `secret`. A file that does not exist (or holds
    /// nothing yet) is made. A file sealed by another secret, or one this version cannot read, is
    /// left byte for byte as it is and the vault is `Locked`.
    pub fn open_sealed(path: &Path, secret: &KeySecret) -> Result<Self> {
        let mut found = probe(path, secret);
        if matches!(found, Probe::Interrupted) {
            // A write that was cut short (the build for WASI keeps a rollback journal) leaves the
            // file for the next open to roll back, which is SQLite's own recovery of a write and
            // not a change of ours; a read-only open cannot do it. Without it the right secret
            // would never be seen to be the right one.
            if let Ok(conn) = Connection::open(path) {
                let _ = conn.query_row("SELECT COUNT(*) FROM sqlite_master", [], |row| row.get::<_, i64>(0));
            }
            found = probe(path, secret);
        }
        match found {
            Probe::Opens(key) => {
                let conn = Connection::open(path)?;
                tune(&conn)?;
                conn.execute_batch(SCHEMA)?;
                Ok(Self::from_parts(KeyMode::Sealed, conn, key))
            }
            Probe::Empty => Self::create(path, secret),
            Probe::Foreign | Probe::Interrupted => Self::ephemeral(KeyMode::Locked),
        }
    }

    fn create(path: &Path, secret: &KeySecret) -> Result<Self> {
        restrict(path);
        let mut conn = Connection::open(path)?;
        tune(&conn)?;
        let salt = random_bytes::<SALT_LEN>()?;
        let key = derive_key(secret, &salt);
        let check = seal(&key, &associated_data(Kind::Check, "", ""), CHECK_PLAIN)?;
        let tx = conn.transaction()?;
        tx.execute_batch(SCHEMA)?;
        for (name, value) in [
            ("version", FORMAT_VERSION),
            ("salt", &salt[..]),
            ("check", &check[..]),
        ] {
            tx.execute(
                "INSERT INTO meta(key, value) VALUES (?1, ?2)",
                params![name, value],
            )?;
        }
        tx.commit()?;
        Ok(Self::from_parts(KeyMode::Sealed, conn, key))
    }

    pub fn mode(&self) -> KeyMode {
        self.mode
    }

    /// Whether a plain key from an earlier version is still in the cache database.
    pub fn plain_left(&self) -> bool {
        self.plain_left.load(Ordering::SeqCst)
    }

    pub(crate) fn set_plain_left(&self, left: bool) {
        self.plain_left.store(left, Ordering::SeqCst);
    }

    fn unlocked(&self) -> Result<()> {
        match self.mode {
            KeyMode::Locked => Err(StoreError::KeysLocked),
            _ => Ok(()),
        }
    }

    /// The node's own key, if one is kept.
    pub(crate) fn identity(&self) -> Result<Option<Vec<u8>>> {
        let vault = self.vault.lock();
        let sealed: Option<Vec<u8>> = vault
            .conn
            .query_row("SELECT sealed FROM node_identity WHERE id = 1", [], |row| row.get(0))
            .optional()?;
        sealed
            .map(|sealed| vault.open(Kind::Identity, "", "", &sealed))
            .transpose()
    }

    /// The node's own key. The first call keeps `fresh` and every later one returns that first
    /// key. When `Locked` the key lasts this run only.
    pub fn node_identity(&self, fresh: &[u8]) -> Result<Vec<u8>> {
        let vault = self.vault.lock();
        let sealed = vault.seal(Kind::Identity, "", "", fresh)?;
        vault.conn.execute(
            "INSERT OR IGNORE INTO node_identity(id, sealed) VALUES (1, ?1)",
            params![sealed],
        )?;
        let kept: Vec<u8> = vault
            .conn
            .query_row("SELECT sealed FROM node_identity WHERE id = 1", [], |row| row.get(0))?;
        vault.open(Kind::Identity, "", "", &kept)
    }

    /// Keeps `keypair` under `label` in `scope` and returns the key now held there: an existing
    /// key with that label is left as it is and returned, so asking twice makes one key. A scope
    /// may hold `max` keys at most.
    pub fn ipns_key_create(
        &self,
        scope: &str,
        label: &str,
        keypair: &[u8],
        max: usize,
    ) -> Result<IpnsKeyRow> {
        self.unlocked()?;
        let mut guard = self.vault.lock();
        let Vault { conn, key } = &mut *guard;
        let tx = conn.transaction()?;
        if read_keys_where(&tx, key, "scope = ?1 AND label = ?2", params![scope, label])?
            .is_empty()
        {
            let count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM ipns_keys WHERE scope = ?1",
                params![scope],
                |row| row.get(0),
            )?;
            if count as usize >= max {
                return Err(StoreError::KeyCap { max });
            }
            let sealed = seal(key, &associated_data(Kind::Ipns, scope, label), keypair)?;
            tx.execute(
                "INSERT INTO ipns_keys(scope, label, sealed, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![scope, label, sealed, now_secs() as i64],
            )?;
        }
        let row = read_keys_where(&tx, key, "scope = ?1 AND label = ?2", params![scope, label])?
            .into_iter()
            .next()
            .expect("the key was just kept");
        tx.commit()?;
        Ok(row)
    }

    pub fn ipns_key(&self, scope: &str, label: &str) -> Result<Option<IpnsKeyRow>> {
        self.unlocked()?;
        let vault = self.vault.lock();
        Ok(
            read_keys_where(&vault.conn, &vault.key, "scope = ?1 AND label = ?2", params![scope, label])?
                .into_iter()
                .next(),
        )
    }

    /// The scope's keys, oldest first.
    pub fn ipns_keys(&self, scope: &str) -> Result<Vec<IpnsKeyRow>> {
        self.unlocked()?;
        let vault = self.vault.lock();
        read_keys_where(&vault.conn, &vault.key, "scope = ?1", params![scope])
    }

    /// The last record of every key that has one, of every scope: (scope, label, record). The keys
    /// themselves are not opened. For the node's own republishing.
    pub fn ipns_records_everywhere(&self) -> Result<Vec<(String, String, StoredIpnsRecord)>> {
        if self.mode == KeyMode::Locked {
            return Ok(Vec::new());
        }
        let vault = self.vault.lock();
        let mut stmt = vault.conn.prepare(
            "SELECT scope, label, value, sequence, valid_until, made_at, record FROM ipns_keys
             WHERE record IS NOT NULL ORDER BY created_at ASC, scope ASC, label ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    StoredIpnsRecord {
                        value: row.get(2)?,
                        sequence: row.get::<_, i64>(3)?.max(0) as u64,
                        valid_until: row.get::<_, i64>(4)?.max(0) as u64,
                        made_at: row.get::<_, i64>(5)?.max(0) as u64,
                        bytes: row.get(6)?,
                    },
                ))
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Deletes a key and its record; `false` when the scope held no such key.
    pub fn ipns_key_delete(&self, scope: &str, label: &str) -> Result<bool> {
        self.unlocked()?;
        let removed = self.vault.lock().conn.execute(
            "DELETE FROM ipns_keys WHERE scope = ?1 AND label = ?2",
            params![scope, label],
        )?;
        Ok(removed > 0)
    }

    /// Keeps `record` as the last one published under the key.
    pub fn ipns_record_put(&self, scope: &str, label: &str, record: &StoredIpnsRecord) -> Result<()> {
        self.unlocked()?;
        let changed = self.vault.lock().conn.execute(
            "UPDATE ipns_keys SET value = ?3, sequence = ?4, valid_until = ?5, made_at = ?6, record = ?7
             WHERE scope = ?1 AND label = ?2",
            params![
                scope,
                label,
                record.value,
                record.sequence as i64,
                record.valid_until as i64,
                record.made_at as i64,
                record.bytes
            ],
        )?;
        if changed == 0 {
            return Err(StoreError::NoSuchKey(label.to_string()));
        }
        Ok(())
    }

    /// Seals the node identity `plain` of an earlier version into this vault unless it holds one,
    /// reads what the vault holds back, and answers whether that is `plain`. A copy that does not
    /// read back is taken out again, so the next start tries afresh.
    pub(crate) fn import_identity(&self, plain: &[u8]) -> Result<bool> {
        let vault = self.vault.lock();
        let sealed = vault.seal(Kind::Identity, "", "", plain)?;
        let inserted = vault.conn.execute(
            "INSERT OR IGNORE INTO node_identity(id, sealed) VALUES (1, ?1)",
            params![sealed],
        )?;
        let kept: Option<Vec<u8>> = vault
            .conn
            .query_row("SELECT sealed FROM node_identity WHERE id = 1", [], |row| row.get(0))
            .optional()?;
        let same = kept
            .and_then(|kept| vault.open(Kind::Identity, "", "", &kept).ok())
            .is_some_and(|read| read == plain);
        if !same && inserted > 0 {
            let _ = vault.conn.execute("DELETE FROM node_identity WHERE id = 1", []);
        }
        Ok(same)
    }

    /// The same for an IPNS key, with the record and times it had.
    pub(crate) fn import_key(
        &self,
        scope: &str,
        label: &str,
        plain: &[u8],
        created_at: u64,
        record: Option<&StoredIpnsRecord>,
    ) -> Result<bool> {
        let vault = self.vault.lock();
        let sealed = vault.seal(Kind::Ipns, scope, label, plain)?;
        let inserted = vault.conn.execute(
            "INSERT OR IGNORE INTO ipns_keys(scope, label, sealed, created_at, value, sequence, valid_until, made_at, record)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                scope,
                label,
                sealed,
                created_at as i64,
                record.map(|record| record.value.as_str()),
                record.map(|record| record.sequence as i64),
                record.map(|record| record.valid_until as i64),
                record.map(|record| record.made_at as i64),
                record.map(|record| record.bytes.as_slice()),
            ],
        )?;
        let kept: Option<Vec<u8>> = vault
            .conn
            .query_row(
                "SELECT sealed FROM ipns_keys WHERE scope = ?1 AND label = ?2",
                params![scope, label],
                |row| row.get(0),
            )
            .optional()?;
        let same = kept
            .and_then(|kept| vault.open(Kind::Ipns, scope, label, &kept).ok())
            .is_some_and(|read| read == plain);
        if !same && inserted > 0 {
            let _ = vault.conn.execute(
                "DELETE FROM ipns_keys WHERE scope = ?1 AND label = ?2",
                params![scope, label],
            );
        }
        Ok(same)
    }
}

fn read_keys_where(
    conn: &Connection,
    key: &[u8; 32],
    condition: &str,
    args: impl rusqlite::Params,
) -> Result<Vec<IpnsKeyRow>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT scope, label, sealed, created_at, value, sequence, valid_until, made_at, record
         FROM ipns_keys WHERE {condition} ORDER BY created_at ASC, label ASC"
    ))?;
    let rows = stmt
        .query_map(args, |row| {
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
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, i64>(3)?.max(0) as u64,
                record,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(scope, label, sealed, created_at, record)| {
            let keypair = unseal(key, &associated_data(Kind::Ipns, &scope, &label), &sealed)
                .ok_or(StoreError::KeyUnreadable)?;
            Ok(IpnsKeyRow {
                label,
                keypair,
                created_at,
                record,
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "keys_tests.rs"]
mod tests;
