//! Builds a UnixFS file DAG the way `ipfs add --cid-version=1 --raw-leaves`
//! does: fixed-size raw leaves under a balanced tree of dag-pb nodes.

use crate::{decode_pb_node, link_cid, Result, UnixfsError};
use cid::Cid;
use orivon_ipfs_core::{cid_from_data, Block, CODEC_DAG_PB, CODEC_RAW};

pub const DEFAULT_CHUNK_SIZE: usize = 256 * 1024;
pub const DEFAULT_MAX_LINKS: usize = 174;

const UNIXFS_FILE: u8 = 2;

struct Child {
    cid: Cid,
    /// The block plus everything below it: a link's `Tsize`.
    tsize: u64,
    /// File bytes below this node.
    filesize: u64,
}

/// Splits `data` into `chunk_size` raw leaves and builds the balanced tree of
/// dag-pb file nodes over them (at most `max_links` links each). Every block
/// is handed to `sink` as it is made, leaves first, so the caller never holds
/// the whole DAG. Returns the root: the leaf itself when `data` fits one chunk
/// (an empty input is one empty leaf).
pub fn build_file<E>(
    data: &[u8],
    chunk_size: usize,
    max_links: usize,
    mut sink: impl FnMut(Block) -> std::result::Result<(), E>,
) -> std::result::Result<Cid, E> {
    let chunk_size = chunk_size.max(1);
    let max_links = max_links.max(2);
    let mut level = Vec::with_capacity(data.len() / chunk_size + 1);
    if data.is_empty() {
        let cid = cid_from_data(CODEC_RAW, &[]);
        sink(Block::unchecked(cid, Vec::new()))?;
        return Ok(cid);
    }
    for chunk in data.chunks(chunk_size) {
        let cid = cid_from_data(CODEC_RAW, chunk);
        sink(Block::unchecked(cid, chunk.to_vec()))?;
        level.push(Child {
            cid,
            tsize: chunk.len() as u64,
            filesize: chunk.len() as u64,
        });
    }
    while level.len() > 1 {
        let mut next = Vec::with_capacity(level.len() / max_links + 1);
        for group in level.chunks(max_links) {
            let bytes = encode_file_node(group);
            let cid = cid_from_data(CODEC_DAG_PB, &bytes);
            next.push(Child {
                cid,
                tsize: bytes.len() as u64 + group.iter().map(|child| child.tsize).sum::<u64>(),
                filesize: group.iter().map(|child| child.filesize).sum(),
            });
            sink(Block::unchecked(cid, bytes))?;
        }
        level = next;
    }
    Ok(level[0].cid)
}

/// The CIDs a block links to: those of a dag-pb node, none for a raw leaf.
/// Any other codec is refused, because its links would go unread.
pub fn block_links(cid: &Cid, data: &[u8]) -> Result<Vec<Cid>> {
    match cid.codec() {
        CODEC_RAW => Ok(Vec::new()),
        CODEC_DAG_PB => decode_pb_node(data)?.links.iter().map(link_cid).collect(),
        codec => Err(UnixfsError::UnsupportedCodec(codec)),
    }
}

/// A dag-pb node as the canonical encoding writes it: links first, then data.
fn encode_file_node(children: &[Child]) -> Vec<u8> {
    let mut node = Vec::new();
    for child in children {
        let cid_bytes = child.cid.to_bytes();
        let mut link = vec![0x0a];
        put_varint(&mut link, cid_bytes.len() as u64);
        link.extend_from_slice(&cid_bytes);
        link.extend_from_slice(&[0x12, 0x00, 0x18]);
        put_varint(&mut link, child.tsize);
        node.push(0x12);
        put_varint(&mut node, link.len() as u64);
        node.extend_from_slice(&link);
    }
    let mut unixfs = vec![0x08, UNIXFS_FILE, 0x18];
    put_varint(
        &mut unixfs,
        children.iter().map(|child| child.filesize).sum(),
    );
    for child in children {
        unixfs.push(0x20);
        put_varint(&mut unixfs, child.filesize);
    }
    node.push(0x0a);
    put_varint(&mut node, unixfs.len() as u64);
    node.extend_from_slice(&unixfs);
    node
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::UnixfsResolver;
    use orivon_ipfs_store::SqliteBlockStore;

    fn build(data: &[u8], chunk: usize, links: usize) -> (Cid, SqliteBlockStore, usize) {
        let store = SqliteBlockStore::in_memory(64 * 1024 * 1024).unwrap();
        let mut count = 0;
        let root = build_file(data, chunk, links, |block| {
            count += 1;
            store.put(&block)
        })
        .unwrap();
        (root, store, count)
    }

    fn sample(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 251) as u8).collect()
    }

    #[test]
    fn a_file_that_fits_one_chunk_is_its_raw_leaf() {
        let data = sample(1000);
        let (root, _, count) = build(&data, 4096, 4);
        assert_eq!(root, cid_from_data(CODEC_RAW, &data));
        assert_eq!(count, 1);
        let (empty, _, _) = build(&[], 4096, 4);
        assert_eq!(empty, cid_from_data(CODEC_RAW, &[]));
    }

    #[test]
    fn a_built_file_reads_back_through_the_resolver() {
        for (len, chunk, links) in [
            (10_000, 1000, 4),
            (4097, 4096, 2),
            (50_000, 100, 3),
            (3000, 1000, 174),
        ] {
            let data = sample(len);
            let (root, store, _) = build(&data, chunk, links);
            let read = UnixfsResolver::new().read_file(&store, &root, "").unwrap();
            assert_eq!(read, data, "{len} bytes, chunk {chunk}, links {links}");
        }
    }

    #[test]
    fn the_tree_is_balanced_and_deterministic() {
        let data = sample(9 * 100);
        let (root, store, count) = build(&data, 100, 4);
        // 9 leaves -> 3 nodes (4, 4, 1) -> 1 root.
        assert_eq!(count, 9 + 3 + 1);
        let (again, _, _) = build(&data, 100, 4);
        assert_eq!(root, again);
        let block = store.get(&root).unwrap().unwrap();
        assert_eq!(block_links(&root, block.data()).unwrap().len(), 3);
    }

    #[test]
    fn block_links_reads_dag_pb_and_refuses_other_codecs() {
        let data = sample(500);
        let (root, store, _) = build(&data, 100, 8);
        let block = store.get(&root).unwrap().unwrap();
        let links = block_links(&root, block.data()).unwrap();
        assert_eq!(links.len(), 5);
        assert!(links.iter().all(|link| link.codec() == CODEC_RAW));
        let leaf = cid_from_data(CODEC_RAW, b"x");
        assert!(block_links(&leaf, b"x").unwrap().is_empty());
        let cbor = Cid::new_v1(0x71, *leaf.hash());
        assert!(matches!(
            block_links(&cbor, b"x"),
            Err(UnixfsError::UnsupportedCodec(0x71))
        ));
    }

    /// Roots `ipfs add --cid-version=1 --chunker=size-262144` makes for `sample(len)`.
    #[test]
    fn roots_match_the_ones_kubo_makes() {
        let expected = [
            (
                0,
                "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku",
            ),
            (
                1000,
                "bafkreiht6voekjsikc4eovjtfcp7iovyd6q6wo7xqeth3nsf4hhaygjtpe",
            ),
            (
                262_144,
                "bafkreihcplssjx4a7ixm3txfegx65okzxd5iwk4yanaxly44vbuzqoljvy",
            ),
            (
                262_145,
                "bafybeibfhcwpykfpnnswt4qsfbuhlgptzjba53tqe5gol7yjlscqgmwks4",
            ),
            (
                2 * 262_144 + 5,
                "bafybeifmdlc7e3bkoxxv64dmdyysbhqx3d5xiegn2hivyb3nqs5hu6glla",
            ),
            // One full node of 174 leaves, then the first file that needs a second level.
            (
                174 * 262_144,
                "bafybeickb4lzohafu4romkovkiymuuexoqubqds2ot4ivplio526qbuq44",
            ),
            (
                174 * 262_144 + 1,
                "bafybeia3hwdwo2zcfcpmytd76b4ak4yeo3i3gqjilfqqcimk537vnkgnge",
            ),
            (
                175 * 262_144 + 7,
                "bafybeiclsl3qbnjucqjmaagdkhj3knjgo7surmkhg5psa2cljxnvwskjsa",
            ),
        ];
        for (len, cid) in expected {
            let (root, _, _) = build(&sample(len), DEFAULT_CHUNK_SIZE, DEFAULT_MAX_LINKS);
            assert_eq!(root.to_string(), cid, "{len} bytes");
        }
    }
}
