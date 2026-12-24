//! COW root/block page encoding for vector metadata chains.

use page::{PAGE_HEADER_SIZE, PageType, page_init_header, page_set_checksum, page_type};

use crate::pager::Pager;

use super::error::VectorTableError;
use super::meta::{
    VectorIndexType, VectorTableMeta, encode_meta_blob, read_u16, read_u32, read_u64,
};

const META_ROOT_MAGIC: u32 = u32::from_le_bytes(*b"NXVM");
const META_ROOT_VERSION: u16 = 1;
const META_ROOT_HEADER_LEN: usize = 24;
const META_ROOT_BODY_OFFSET: usize = PAGE_HEADER_SIZE + META_ROOT_HEADER_LEN;
const META_BLOCK_MAGIC: u32 = u32::from_le_bytes(*b"NXVB");
const META_BLOCK_PREFIX_LEN: usize = 16;

pub(crate) fn new_page(page_size: usize, pt: PageType) -> Vec<u8> {
    let mut page = vec![0u8; page_size];
    page_init_header(&mut page, pt);
    page
}

pub(crate) fn build_root_page(page_size: usize, blob: &[u8], chain_head: u64) -> Vec<u8> {
    let mut page = new_page(page_size, PageType::VectorMeta);
    page[PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + 4].copy_from_slice(&META_ROOT_MAGIC.to_le_bytes());
    page[PAGE_HEADER_SIZE + 4..PAGE_HEADER_SIZE + 6]
        .copy_from_slice(&META_ROOT_VERSION.to_le_bytes());
    let flags = if chain_head != 0 { 1u16 } else { 0u16 };
    page[PAGE_HEADER_SIZE + 6..PAGE_HEADER_SIZE + 8].copy_from_slice(&flags.to_le_bytes());
    page[PAGE_HEADER_SIZE + 8..PAGE_HEADER_SIZE + 16]
        .copy_from_slice(&(blob.len() as u64).to_le_bytes());
    page[PAGE_HEADER_SIZE + 16..PAGE_HEADER_SIZE + 24].copy_from_slice(&chain_head.to_le_bytes());
    if chain_head == 0 {
        let start = META_ROOT_BODY_OFFSET;
        if start + blob.len() <= page.len() {
            page[start..start + blob.len()].copy_from_slice(blob);
        }
    }
    page_set_checksum(&mut page);
    page
}

/// Initial root page for a newly created vector table.
pub fn initial_vector_meta_page(page_size: usize, index_type: VectorIndexType) -> Vec<u8> {
    let meta = VectorTableMeta::new(index_type);
    let blob = encode_meta_blob(&meta);
    build_root_page(page_size, &blob, 0)
}

pub(crate) struct DecodedRoot<'a> {
    pub(crate) blob: &'a [u8],
    pub(crate) chain_head: u64,
}

pub(crate) fn decode_root_page(page: &[u8]) -> Result<DecodedRoot<'_>, VectorTableError> {
    if page.len() < META_ROOT_BODY_OFFSET || page_type(page) != PageType::VectorMeta {
        return Err(VectorTableError::Corrupt(
            "not a vector meta root page".into(),
        ));
    }
    if read_u32(page, PAGE_HEADER_SIZE) != Some(META_ROOT_MAGIC) {
        return Err(VectorTableError::Corrupt(
            "vector meta root magic mismatch".into(),
        ));
    }
    if read_u16(page, PAGE_HEADER_SIZE + 4) != Some(META_ROOT_VERSION) {
        return Err(VectorTableError::Corrupt(
            "vector meta root version mismatch".into(),
        ));
    }
    let blob_len = read_u64(page, PAGE_HEADER_SIZE + 8).unwrap_or(0) as usize;
    let chain_head = read_u64(page, PAGE_HEADER_SIZE + 16).unwrap_or(0);
    if chain_head == 0 {
        let start = META_ROOT_BODY_OFFSET;
        let end = start
            .checked_add(blob_len)
            .ok_or_else(|| VectorTableError::Corrupt("meta inline length overflow".into()))?;
        if end > page.len() {
            return Err(VectorTableError::Corrupt(
                "inline meta exceeds root page".into(),
            ));
        }
        Ok(DecodedRoot {
            blob: &page[start..end],
            chain_head,
        })
    } else {
        Ok(DecodedRoot {
            blob: &[],
            chain_head,
        })
    }
}

pub(crate) fn encode_block_page(page_size: usize, data: &[u8], next_vpid: u64) -> Vec<u8> {
    let mut page = new_page(page_size, PageType::VectorBlock);
    let off = PAGE_HEADER_SIZE;
    page[off..off + 4].copy_from_slice(&META_BLOCK_MAGIC.to_le_bytes());
    page[off + 4..off + 8].copy_from_slice(&(data.len() as u32).to_le_bytes());
    page[off + 8..off + 16].copy_from_slice(&next_vpid.to_le_bytes());
    page[off + META_BLOCK_PREFIX_LEN..off + META_BLOCK_PREFIX_LEN + data.len()]
        .copy_from_slice(data);
    page_set_checksum(&mut page);
    page
}

pub(crate) fn decode_block_page(page: &[u8]) -> Result<(Vec<u8>, u64), VectorTableError> {
    if page.len() < PAGE_HEADER_SIZE + META_BLOCK_PREFIX_LEN
        || page_type(page) != PageType::VectorBlock
    {
        return Err(VectorTableError::Corrupt("not a vector block page".into()));
    }
    let off = PAGE_HEADER_SIZE;
    if read_u32(page, off) != Some(META_BLOCK_MAGIC) {
        return Err(VectorTableError::Corrupt(
            "vector block magic mismatch".into(),
        ));
    }
    let len = read_u32(page, off + 4).unwrap_or(0) as usize;
    let next_vpid = read_u64(page, off + 8).unwrap_or(0);
    let start = off + META_BLOCK_PREFIX_LEN;
    let end = start + len;
    if end > page.len() {
        return Err(VectorTableError::Corrupt(
            "vector block data exceeds page".into(),
        ));
    }
    Ok((page[start..end].to_vec(), next_vpid))
}

/// Load the metadata blob from the root page or its COW block chain.
pub(crate) async fn load_meta_blob(
    pager: &mut Pager,
    root_vpid: u64,
) -> Result<(usize, Vec<u8>), VectorTableError> {
    let root_page = pager.read(root_vpid).await?;
    let page_size = root_page.len();
    let decoded = decode_root_page(&root_page)?;
    let blob = if decoded.chain_head == 0 {
        decoded.blob.to_vec()
    } else {
        let mut out = Vec::new();
        let mut next = decoded.chain_head;
        let mut guard = 0usize;
        while next != 0 {
            guard += 1;
            if guard > 1_000_000 {
                return Err(VectorTableError::Corrupt(
                    "vector metadata chain loop".into(),
                ));
            }
            let block_page = pager.read(next).await?;
            let (chunk, next_vpid) = decode_block_page(&block_page)?;
            out.extend_from_slice(&chunk);
            next = next_vpid;
        }
        out
    };
    Ok((page_size, blob))
}

/// Persist a metadata blob inline when it fits, otherwise in a COW chain.
///
/// Chain pages are fresh `pager.create` vpids referenced only from the root
/// page. Recovery rebuilds their mappings from the page headers (vector page
/// types are scanned), so a crash between "chain page reached disk" and
/// "page.mate flushed" stays recoverable.
pub(crate) async fn write_meta_blob(
    pager: &mut Pager,
    root_vpid: u64,
    page_size: usize,
    blob: &[u8],
) -> Result<(), VectorTableError> {
    let inline_cap = page_size.saturating_sub(META_ROOT_BODY_OFFSET);
    let root = if blob.len() <= inline_cap {
        build_root_page(page_size, blob, 0)
    } else {
        let chunk_cap = page_size
            .saturating_sub(PAGE_HEADER_SIZE + META_BLOCK_PREFIX_LEN)
            .max(1);
        let chunks: Vec<&[u8]> = blob.chunks(chunk_cap).collect();
        let mut next_vpid = 0u64;
        for chunk in chunks.into_iter().rev() {
            let page = encode_block_page(page_size, chunk, next_vpid);
            let vpid = pager
                .create(crate::page_pool::PageBuf::from_vec(page))
                .await?;
            next_vpid = vpid;
        }
        build_root_page(page_size, blob, next_vpid)
    };
    pager
        .write_page(root_vpid, crate::page_pool::PageBuf::from_vec(root))
        .await?;
    Ok(())
}
