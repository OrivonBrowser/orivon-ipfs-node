use cid::Cid;
use multihash::Multihash;
use multihash_codetable::{Code, MultihashDigest};
use std::io::Cursor;
use thiserror::Error;

pub const CODEC_DAG_PB: u64 = 0x70;
pub const CODEC_RAW: u64 = 0x55;
pub const HASH_IDENTITY: u64 = 0x00;
pub const HASH_SHA2_256: u64 = 0x12;
pub const DEFAULT_MAX_BLOCK_SIZE: usize = 2 * 1024 * 1024;
/// The longest Kademlia message the node reads or writes: 4 MiB, what go-libp2p
/// (`network.MessageSizeMax`), which most Amino DHT peers run, takes. The library's own 16 KiB
/// refused the answer of every peer whose closer-peers list was long, so a walk lost
/// its best peers. It bounds what a peer can make the node hold per open Kademlia stream, and the
/// buffer grows only with the bytes the peer sends, never to the limit in advance.
pub const DHT_MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
const EMPTY_ROOTS_CAR_V1_HEADER: &[u8] = &[
    0xa2, 0x67, b'v', b'e', b'r', b's', b'i', b'o', b'n', 0x01, 0x65, b'r', b'o', b'o', b't', b's',
    0x80,
];

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("invalid cid: {0}")]
    InvalidCid(String),
    #[error("unsupported multihash code {0}")]
    UnsupportedHash(u64),
    #[error("cid hash mismatch for {cid}")]
    HashMismatch { cid: Cid },
    #[error("block is too large: {actual} bytes > {max} bytes")]
    BlockTooLarge { actual: usize, max: usize },
    #[error("invalid car: {0}")]
    InvalidCar(String),
    #[error("storage error: {0}")]
    Storage(String),
    /// Signals that the requested blocks are not cached and a caller with an
    /// async execution context must fetch them before retrying. A synchronous
    /// `BlockProvider` on a single-thread async runtime (wasm32-wasip2 under
    /// wasmtime) cannot block its own thread to fetch over the network, so it
    /// reports the missing CIDs here instead of blocking; the caller awaits
    /// `FetchingBlockProvider::prefetch_blocks` and calls back in. Never
    /// produced on a multi-thread runtime, where a miss is fetched inline.
    #[error("blocks not cached, fetch required: {0:?}")]
    NeedsFetch(Vec<Cid>),
}

pub type Result<T> = std::result::Result<T, CoreError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    cid: Cid,
    data: Vec<u8>,
}

impl Block {
    pub fn new(cid: Cid, data: Vec<u8>) -> Result<Self> {
        verify_block(&cid, &data)?;
        Ok(Self { cid, data })
    }

    pub fn unchecked(cid: Cid, data: Vec<u8>) -> Self {
        Self { cid, data }
    }

    pub fn cid(&self) -> &Cid {
        &self.cid
    }

    pub fn codec(&self) -> u64 {
        self.cid.codec()
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    pub fn into_parts(self) -> (Cid, Vec<u8>) {
        (self.cid, self.data)
    }
}

pub trait BlockProvider: Send + Sync + 'static {
    fn get_block(&self, cid: &Cid) -> Result<Option<Block>>;

    /// Type-erased self, so a caller holding only `&dyn BlockProvider` can
    /// downcast to a concrete provider that supports async prefetch (see
    /// `CoreError::NeedsFetch`). No default body: a default here would need
    /// `&Self -> &dyn Any` to typecheck for an abstract `Self`, which Rust
    /// cannot do (the unsizing coercion needs a concretely `Sized` type, and
    /// `where Self: Sized` on the method would drop it from the vtable,
    /// making it uncallable through `&dyn BlockProvider` — the one place it
    /// is actually needed). Every real implementor writes `{ self }`; a
    /// decorator wrapping another `BlockProvider` (e.g. one that tracks
    /// retained blocks for a request's lifetime) instead delegates to the
    /// inner provider, or downcasting through it will fail.
    fn as_any(&self) -> &dyn std::any::Any;

    fn get_block_range(&self, cid: &Cid, start: u64, end: u64) -> Result<Option<Vec<u8>>> {
        let Some(block) = self.get_block(cid)? else {
            return Ok(None);
        };
        Ok(Some(block_data_range(block.data(), start, end)))
    }

    fn get_block_ranges(&self, ranges: &[(Cid, u64, u64)]) -> Result<Vec<Option<Vec<u8>>>> {
        ranges
            .iter()
            .map(|(cid, start, end)| self.get_block_range(cid, *start, *end))
            .collect()
    }

    fn retain_block(&self, _cid: &Cid) -> Result<()> {
        Ok(())
    }

    fn release_block(&self, _cid: &Cid) {}
}

pub fn parse_cid(input: &str) -> Result<Cid> {
    input
        .parse::<Cid>()
        .map_err(|err| CoreError::InvalidCid(err.to_string()))
}

pub fn cid_to_string(cid: &Cid) -> String {
    cid.to_string()
}

pub fn cid_from_data(codec: u64, data: &[u8]) -> Cid {
    let hash = Code::Sha2_256.digest(data);
    Cid::new_v1(codec, hash)
}

pub fn block_data_range(bytes: &[u8], start: u64, end: u64) -> Vec<u8> {
    if bytes.is_empty() || start > end || start >= bytes.len() as u64 {
        return Vec::new();
    }
    let start = start.min(bytes.len() as u64) as usize;
    let end = end.min(bytes.len() as u64 - 1) as usize;
    bytes[start..=end].to_vec()
}

/// Whether this node can check a block against `cid`: only the hashes `verify_block` reads (sha2-256
/// and identity). A block under any other hash (blake2b-256, blake3, sha2-512) cannot be told from
/// forged bytes here, so it is neither fetched nor pinned, and a peer that sends one is not judged.
pub fn can_verify_hash(cid: &Cid) -> bool {
    matches!(cid.hash().code(), HASH_SHA2_256 | HASH_IDENTITY)
}

pub fn verify_block(cid: &Cid, data: &[u8]) -> Result<()> {
    if data.len() > DEFAULT_MAX_BLOCK_SIZE {
        return Err(CoreError::BlockTooLarge {
            actual: data.len(),
            max: DEFAULT_MAX_BLOCK_SIZE,
        });
    }

    let hash = cid.hash();
    match hash.code() {
        HASH_SHA2_256 => {
            let expected = Code::Sha2_256.digest(data);
            if expected.digest() == hash.digest() {
                Ok(())
            } else {
                Err(CoreError::HashMismatch { cid: *cid })
            }
        }
        HASH_IDENTITY => {
            if hash.digest() == data {
                Ok(())
            } else {
                Err(CoreError::HashMismatch { cid: *cid })
            }
        }
        code => Err(CoreError::UnsupportedHash(code)),
    }
}

#[derive(Debug, Clone)]
pub struct CarBlock {
    pub cid: Cid,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct CarFile {
    pub header: Vec<u8>,
    pub blocks: Vec<CarBlock>,
}

pub fn parse_car_v1(bytes: &[u8]) -> Result<CarFile> {
    let mut offset = 0;
    let header_len = read_varint(bytes, &mut offset)?;
    if header_len == 0 || offset + header_len > bytes.len() {
        return Err(CoreError::InvalidCar("invalid header length".into()));
    }
    let header = bytes[offset..offset + header_len].to_vec();
    offset += header_len;

    let mut blocks = Vec::new();
    while offset < bytes.len() {
        let section_len = read_varint(bytes, &mut offset)?;
        if section_len == 0 || offset + section_len > bytes.len() {
            return Err(CoreError::InvalidCar("invalid block section length".into()));
        }

        let section = &bytes[offset..offset + section_len];
        offset += section_len;

        let mut cursor = Cursor::new(section);
        let cid = Cid::read_bytes(&mut cursor)
            .map_err(|err| CoreError::InvalidCar(format!("invalid block cid: {err}")))?;
        let cid_len = cursor.position() as usize;
        if cid_len > section.len() {
            return Err(CoreError::InvalidCar(
                "block cid consumed beyond section".into(),
            ));
        }
        let data = section[cid_len..].to_vec();
        verify_block(&cid, &data)?;
        blocks.push(CarBlock { cid, data });
    }

    Ok(CarFile { header, blocks })
}

/// A CAR v1 file read in place: the roots its header names and its sections,
/// each block already checked against its CID.
#[derive(Debug, Clone)]
pub struct CarView<'a> {
    pub roots: Vec<Cid>,
    pub sections: Vec<(Cid, &'a [u8])>,
}

/// The longest header `read_car_v1` takes; a header naming one root is under 100 bytes.
pub const MAX_CAR_HEADER_BYTES: usize = 4096;
/// The most roots a header may name.
pub const MAX_CAR_ROOTS: usize = 16;

/// Reads `bytes` as a CAR v1 without copying its blocks: the header must be the
/// dag-cbor map `{roots: [CID, ...], version: 1}` and nothing else, every
/// section must carry a CID the block's bytes hash to, and no more than
/// `max_sections` sections may follow. A file that is not that is
/// `CoreError::InvalidCar` (or the block's own `HashMismatch`, `BlockTooLarge`
/// or `UnsupportedHash`).
pub fn read_car_v1(bytes: &[u8], max_sections: usize) -> Result<CarView<'_>> {
    let mut offset = 0;
    let header_len = read_varint(bytes, &mut offset)?;
    if header_len == 0 || header_len > MAX_CAR_HEADER_BYTES || header_len > bytes.len() - offset {
        return Err(CoreError::InvalidCar("invalid header length".into()));
    }
    let roots = parse_car_header(&bytes[offset..offset + header_len])?;
    offset += header_len;

    let mut sections = Vec::new();
    while offset < bytes.len() {
        let section_len = read_varint(bytes, &mut offset)?;
        if section_len == 0 || section_len > bytes.len() - offset {
            return Err(CoreError::InvalidCar("invalid block section length".into()));
        }
        if sections.len() == max_sections {
            return Err(CoreError::InvalidCar(format!(
                "more than {max_sections} blocks"
            )));
        }
        let section = &bytes[offset..offset + section_len];
        offset += section_len;

        let mut cursor = Cursor::new(section);
        let cid = Cid::read_bytes(&mut cursor)
            .map_err(|err| CoreError::InvalidCar(format!("invalid block cid: {err}")))?;
        let data = &section[cursor.position() as usize..];
        verify_block(&cid, data)?;
        sections.push((cid, data));
    }
    Ok(CarView { roots, sections })
}

/// The roots of a CAR v1 header, which is read strictly: a two-entry map with
/// the keys `roots` and `version` in either order, `version` being 1, and each
/// root a tagged (42) byte string holding a zero byte and a CID.
fn parse_car_header(header: &[u8]) -> Result<Vec<Cid>> {
    let invalid = |why: &str| CoreError::InvalidCar(format!("invalid header: {why}"));
    let mut at = 0usize;
    let byte = |at: &mut usize| -> Result<u8> {
        let value = *header.get(*at).ok_or_else(|| invalid("it ends early"))?;
        *at += 1;
        Ok(value)
    };
    if byte(&mut at)? != 0xa2 {
        return Err(invalid("it is not a map of two entries"));
    }
    let mut roots: Option<Vec<Cid>> = None;
    let mut version = false;
    for _ in 0..2 {
        let key_head = byte(&mut at)?;
        if !(0x60..=0x77).contains(&key_head) {
            return Err(invalid("a key is not a short text"));
        }
        let key_len = (key_head - 0x60) as usize;
        let key = header
            .get(at..at + key_len)
            .ok_or_else(|| invalid("it ends early"))?;
        at += key_len;
        match key {
            b"version" if !version => {
                if byte(&mut at)? != 0x01 {
                    return Err(invalid("the version is not 1"));
                }
                version = true;
            }
            b"roots" if roots.is_none() => {
                let count = byte(&mut at)?;
                if !(0x80..=0x80 + MAX_CAR_ROOTS as u8).contains(&count) {
                    return Err(invalid("the roots are not a short list"));
                }
                let mut found = Vec::new();
                for _ in 0..count - 0x80 {
                    if byte(&mut at)? != 0xd8 || byte(&mut at)? != 0x2a {
                        return Err(invalid("a root is not a CID"));
                    }
                    let head = byte(&mut at)?;
                    let len = match head {
                        0x41..=0x57 => (head - 0x40) as usize,
                        0x58 => byte(&mut at)? as usize,
                        _ => return Err(invalid("a root is not a short byte string")),
                    };
                    let payload = header
                        .get(at..at + len)
                        .ok_or_else(|| invalid("it ends early"))?;
                    at += len;
                    let (zero, cid_bytes) = payload
                        .split_first()
                        .ok_or_else(|| invalid("a root is empty"))?;
                    if *zero != 0 {
                        return Err(invalid("a root lacks the zero byte before its CID"));
                    }
                    let mut cursor = Cursor::new(cid_bytes);
                    let cid = Cid::read_bytes(&mut cursor)
                        .map_err(|err| invalid(&format!("a root is not a CID: {err}")))?;
                    if cursor.position() as usize != cid_bytes.len() {
                        return Err(invalid("a root has bytes after its CID"));
                    }
                    found.push(cid);
                }
                roots = Some(found);
            }
            _ => return Err(invalid("a key is repeated or unknown")),
        }
    }
    if at != header.len() {
        return Err(invalid("it has bytes after the map"));
    }
    roots.ok_or_else(|| invalid("it names no roots"))
}

pub fn encode_car_v1(blocks: &[CarBlock]) -> Vec<u8> {
    let mut car = encode_varint(EMPTY_ROOTS_CAR_V1_HEADER.len());
    car.extend_from_slice(EMPTY_ROOTS_CAR_V1_HEADER);

    for block in blocks {
        let mut section = block.cid.to_bytes();
        section.extend_from_slice(&block.data);
        car.extend_from_slice(&encode_varint(section.len()));
        car.extend_from_slice(&section);
    }

    car
}

fn read_varint(bytes: &[u8], offset: &mut usize) -> Result<usize> {
    let input = bytes
        .get(*offset..)
        .ok_or_else(|| CoreError::InvalidCar("unexpected end of input".into()))?;
    let before = input.len();
    let (value, rest) = unsigned_varint::decode::usize(input)
        .map_err(|err| CoreError::InvalidCar(format!("invalid varint: {err}")))?;
    *offset += before - rest.len();
    Ok(value)
}

pub fn encode_varint(value: usize) -> Vec<u8> {
    let mut buf = unsigned_varint::encode::usize_buffer();
    unsigned_varint::encode::usize(value, &mut buf).to_vec()
}

pub fn cid_from_multihash(codec: u64, mh: Multihash<64>) -> Cid {
    Cid::new_v1(codec, mh)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cid_round_trips_and_verifies_raw_block() {
        let data = b"hello orivon ipfs";
        let cid = cid_from_data(CODEC_RAW, data);
        assert_eq!(cid.codec(), CODEC_RAW);
        verify_block(&cid, data).unwrap();
        assert!(verify_block(&cid, b"tampered").is_err());
        assert_eq!(parse_cid(&cid.to_string()).unwrap(), cid);
    }

    #[test]
    fn only_the_hashes_verify_block_reads_can_be_verified() {
        let data = b"a block";
        assert!(can_verify_hash(&cid_from_data(CODEC_RAW, data)));
        let identity = Cid::new_v1(CODEC_RAW, Multihash::<64>::wrap(HASH_IDENTITY, data).unwrap());
        assert!(can_verify_hash(&identity));
        // blake3 and sha2-512: verify_block cannot tell their bytes from forged ones, and says so.
        for (code, digest) in [(0x1e_u64, vec![1u8; 32]), (0x13, vec![2u8; 64])] {
            let cid = Cid::new_v1(CODEC_RAW, Multihash::<64>::wrap(code, &digest).unwrap());
            assert!(!can_verify_hash(&cid));
            assert!(matches!(
                verify_block(&cid, data),
                Err(CoreError::UnsupportedHash(found)) if found == code
            ));
        }
    }

    #[test]
    fn block_data_range_clamps_to_available_bytes() {
        assert_eq!(block_data_range(b"abcdef", 1, 3), b"bcd");
        assert_eq!(block_data_range(b"abcdef", 4, 99), b"ef");
        assert!(block_data_range(b"abcdef", 6, 9).is_empty());
        assert!(block_data_range(b"abcdef", 4, 3).is_empty());
    }

    #[test]
    fn parses_minimal_car() {
        let data = b"car payload";
        let cid = cid_from_data(CODEC_RAW, data);
        let mut section = cid.to_bytes();
        section.extend_from_slice(data);

        let header = data_encoding::HEXLOWER
            .decode(b"a26776657273696f6e0165726f6f747380")
            .unwrap();
        let mut car = encode_varint(header.len());
        car.extend_from_slice(&header);
        car.extend_from_slice(&encode_varint(section.len()));
        car.extend_from_slice(&section);

        let parsed = parse_car_v1(&car).unwrap();
        assert_eq!(parsed.blocks.len(), 1);
        assert_eq!(parsed.blocks[0].cid, cid);
        assert_eq!(parsed.blocks[0].data, data);
    }

    #[test]
    fn encodes_car_round_trip() {
        let data = b"export payload";
        let cid = cid_from_data(CODEC_RAW, data);
        let car = encode_car_v1(&[CarBlock {
            cid,
            data: data.to_vec(),
        }]);

        let parsed = parse_car_v1(&car).unwrap();
        assert_eq!(parsed.blocks.len(), 1);
        assert_eq!(parsed.blocks[0].cid, cid);
        assert_eq!(parsed.blocks[0].data, data);
    }

    /// A CAR header the way a writer makes it: the roots as tagged byte strings.
    fn car_header(roots: &[Cid], roots_first: bool) -> Vec<u8> {
        let mut roots_cbor = vec![0x80 + roots.len() as u8];
        for root in roots {
            let mut payload = vec![0u8];
            payload.extend_from_slice(&root.to_bytes());
            roots_cbor.extend_from_slice(&[0xd8, 0x2a, 0x58, payload.len() as u8]);
            roots_cbor.extend_from_slice(&payload);
        }
        let roots_entry = [&[0x65][..], b"roots", &roots_cbor].concat();
        let version_entry = [&[0x67][..], b"version", &[0x01]].concat();
        let (first, second) = if roots_first {
            (roots_entry, version_entry)
        } else {
            (version_entry, roots_entry)
        };
        [&[0xa2][..], &first, &second].concat()
    }

    fn car(header: &[u8], blocks: &[(Cid, &[u8])]) -> Vec<u8> {
        let mut out = encode_varint(header.len());
        out.extend_from_slice(header);
        for (cid, data) in blocks {
            let mut section = cid.to_bytes();
            section.extend_from_slice(data);
            out.extend_from_slice(&encode_varint(section.len()));
            out.extend_from_slice(&section);
        }
        out
    }

    #[test]
    fn reads_a_car_in_place_with_the_roots_its_header_names_in_either_key_order() {
        let first = cid_from_data(CODEC_RAW, b"first");
        let second = cid_from_data(CODEC_RAW, b"second");
        for roots_first in [true, false] {
            let bytes = car(
                &car_header(&[first], roots_first),
                &[(first, b"first"), (second, b"second")],
            );
            let view = read_car_v1(&bytes, 10).unwrap();
            assert_eq!(view.roots, vec![first]);
            assert_eq!(view.sections.len(), 2);
            assert_eq!(view.sections[1], (second, &b"second"[..]));
        }
        let none = car(&car_header(&[], true), &[]);
        assert!(read_car_v1(&none, 10).unwrap().roots.is_empty());
    }

    #[test]
    fn a_car_header_that_is_not_the_two_entry_map_is_refused() {
        let root = cid_from_data(CODEC_RAW, b"x");
        let good = car_header(&[root], true);
        // Every cut of a good header is refused, and so is one with a byte added.
        for cut in 0..good.len() {
            let bytes = car(&good[..cut], &[(root, b"x")]);
            assert!(read_car_v1(&bytes, 10).is_err(), "cut at {cut}");
        }
        let mut longer = good.clone();
        longer.push(0);
        assert!(read_car_v1(&car(&longer, &[]), 10).is_err());
        // Version 2, a repeated key, an unknown key and a root that is not a tagged CID.
        let mut v2 = good.clone();
        let at = v2.iter().rposition(|byte| *byte == 0x01).unwrap();
        v2[at] = 0x02;
        let mut untagged = good.clone();
        let tag = untagged.iter().position(|byte| *byte == 0xd8).unwrap();
        untagged[tag] = 0xd9;
        let mut renamed = good.clone();
        let name = renamed.windows(5).position(|run| run == b"roots").unwrap();
        renamed[name] = b'R';
        let twice = [&[0xa2][..], &good[1..good.len() - 9], &good[1..good.len() - 9]].concat();
        for bad in [v2, untagged, renamed, twice] {
            assert!(read_car_v1(&car(&bad, &[]), 10).is_err(), "{bad:02x?}");
        }
        assert!(read_car_v1(b"", 10).is_err());
        assert!(read_car_v1(&[0x00], 10).is_err());
    }

    #[test]
    fn a_section_whose_bytes_are_not_its_cid_or_that_is_cut_or_over_the_count_is_refused() {
        let root = cid_from_data(CODEC_RAW, b"x");
        let header = car_header(&[root], true);
        let wrong = car(&header, &[(root, b"y")]);
        assert!(matches!(
            read_car_v1(&wrong, 10),
            Err(CoreError::HashMismatch { .. })
        ));
        let good = car(&header, &[(root, b"x")]);
        assert!(read_car_v1(&good[..good.len() - 1], 10).is_err());
        let two = car(&header, &[(root, b"x"), (root, b"x")]);
        assert!(read_car_v1(&two, 2).is_ok());
        assert!(matches!(read_car_v1(&two, 1), Err(CoreError::InvalidCar(_))));
    }

    #[test]
    fn encodes_and_parses_empty_raw_block() {
        let data = Vec::new();
        let cid = cid_from_data(CODEC_RAW, &data);
        let car = encode_car_v1(&[CarBlock {
            cid,
            data: data.clone(),
        }]);

        let parsed = parse_car_v1(&car).unwrap();
        assert_eq!(parsed.blocks.len(), 1);
        assert_eq!(parsed.blocks[0].cid, cid);
        assert!(parsed.blocks[0].data.is_empty());
    }
}
