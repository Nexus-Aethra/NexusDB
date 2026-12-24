//! Vector extent header page codec.

use page::{PAGE_HEADER_SIZE, PageType, page_init_header, page_set_checksum, page_type};

use crate::extent::{EXTENT_BYTES, EXTENT_DATA_OFFSET, EXTENT_HEADER_PAGE, ExtentRef};
use crate::wal::crc32;

use super::error::VectorTableError;
use super::meta::{read_u16, read_u32, read_u64};

const EXTENT_SUB_MAGIC: u32 = u32::from_le_bytes(*b"NXEX");
const EXTENT_SUB_VERSION: u16 = 1;
/// Usable record bytes in the default 4 MiB extent.
pub const VECTOR_EXTENT_CAPACITY: usize = EXTENT_BYTES - EXTENT_DATA_OFFSET;

pub(crate) fn build_extent_bytes(
    extent: &ExtentRef,
    data: &[u8],
    record_count: u32,
) -> Result<Vec<u8>, VectorTableError> {
    let capacity = extent.byte_len().saturating_sub(EXTENT_DATA_OFFSET);
    if data.len() > capacity {
        return Err(VectorTableError::Corrupt(
            "extent payload exceeds capacity".into(),
        ));
    }
    // Only materialize the header plus actual payload; trailing bytes in the
    // extent run are unspecified and ignored by decode_extent_bytes.
    let mut bytes = vec![0u8; EXTENT_DATA_OFFSET + data.len()];
    let mut header = vec![0u8; EXTENT_HEADER_PAGE];
    page_init_header(&mut header, PageType::VectorExtent);
    let off = PAGE_HEADER_SIZE;
    header[off..off + 4].copy_from_slice(&EXTENT_SUB_MAGIC.to_le_bytes());
    header[off + 4..off + 6].copy_from_slice(&EXTENT_SUB_VERSION.to_le_bytes());
    header[off + 6..off + 8].copy_from_slice(&0u16.to_le_bytes());
    header[off + 8..off + 16].copy_from_slice(&extent.extent_id.to_le_bytes());
    header[off + 16..off + 24].copy_from_slice(&extent.generation.to_le_bytes());
    header[off + 24..off + 28].copy_from_slice(&(data.len() as u32).to_le_bytes());
    header[off + 28..off + 32].copy_from_slice(&record_count.to_le_bytes());
    header[off + 32..off + 36].copy_from_slice(&crc32(data).to_le_bytes());
    let header_crc = crc32(&header[off..off + 36]);
    header[off + 36..off + 40].copy_from_slice(&header_crc.to_le_bytes());
    page_set_checksum(&mut header);
    bytes[..EXTENT_HEADER_PAGE].copy_from_slice(&header);
    bytes[EXTENT_DATA_OFFSET..].copy_from_slice(data);
    Ok(bytes)
}

pub(crate) struct DecodedExtent<'a> {
    pub(crate) data: &'a [u8],
    pub(crate) record_count: u32,
}

pub(crate) fn decode_extent_bytes<'a>(
    bytes: &'a [u8],
    expected: &ExtentRef,
) -> Result<DecodedExtent<'a>, VectorTableError> {
    if bytes.len() < EXTENT_DATA_OFFSET {
        return Err(VectorTableError::Corrupt(
            "extent shorter than header".into(),
        ));
    }
    let header = &bytes[..EXTENT_HEADER_PAGE];
    if header[0..4] != page::PAGE_MAGIC || page_type(header) != PageType::VectorExtent {
        return Err(VectorTableError::Corrupt(
            "extent page header invalid".into(),
        ));
    }
    let off = PAGE_HEADER_SIZE;
    if read_u32(header, off) != Some(EXTENT_SUB_MAGIC) {
        return Err(VectorTableError::Corrupt(
            "extent subheader magic mismatch".into(),
        ));
    }
    if read_u16(header, off + 4) != Some(EXTENT_SUB_VERSION) {
        return Err(VectorTableError::Corrupt(
            "extent subheader version mismatch".into(),
        ));
    }
    let extent_id = read_u64(header, off + 8).unwrap_or(0);
    let generation = read_u64(header, off + 16).unwrap_or(0);
    if extent_id != expected.extent_id || generation != expected.generation {
        return Err(VectorTableError::Corrupt("extent identity mismatch".into()));
    }
    let data_len = read_u32(header, off + 24).unwrap_or(0) as usize;
    let record_count = read_u32(header, off + 28).unwrap_or(0);
    let stored_payload_crc = read_u32(header, off + 32).unwrap_or(0);
    let stored_header_crc = read_u32(header, off + 36).unwrap_or(0);
    if crc32(&header[off..off + 36]) != stored_header_crc {
        return Err(VectorTableError::Corrupt(
            "extent subheader crc mismatch".into(),
        ));
    }
    if data_len > bytes.len() - EXTENT_DATA_OFFSET {
        return Err(VectorTableError::Corrupt(
            "extent data length exceeds run".into(),
        ));
    }
    let data = &bytes[EXTENT_DATA_OFFSET..EXTENT_DATA_OFFSET + data_len];
    if crc32(data) != stored_payload_crc {
        return Err(VectorTableError::Corrupt(
            "extent payload crc mismatch".into(),
        ));
    }
    Ok(DecodedExtent { data, record_count })
}

/// Validate an extent buffer's headers and payload checksum.
pub fn validate_extent_bytes(bytes: &[u8], extent: &ExtentRef) -> Result<(), VectorTableError> {
    decode_extent_bytes(bytes, extent).map(|_| ())
}
