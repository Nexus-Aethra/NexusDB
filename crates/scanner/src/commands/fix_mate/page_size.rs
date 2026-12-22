use page::PidLocation;

use crate::error::{Result, ScannerError};

const CHUNK_SIZE: u64 = 1024 * 1024;
const BLOCK_SIZE: u64 = 10 * CHUNK_SIZE;

fn pid_dynamic_page_size(pid: &PidLocation) -> Option<usize> {
    match (pid.flags() & 0b0011_0000) >> 4 {
        1 => Some(4 * 1024),
        2 => Some(8 * 1024),
        3 => Some(32 * 1024),
        _ => None,
    }
}

pub(super) fn pid_page_size(pid: &PidLocation) -> usize {
    pid_dynamic_page_size(pid).unwrap_or(page::PAGE_SIZE)
}

fn validate_page_size(page_size: u32) -> Result<usize> {
    let page_size = page_size as usize;
    if page::is_supported_page_size(page_size) {
        Ok(page_size)
    } else {
        Err(ScannerError::InvalidFlags(format!(
            "--page-size must be one of 4096, 8192, 16384, 32768 (got {page_size})"
        )))
    }
}

/// Infer the physical page size from a valid target header. Size code 0
/// denotes 16 KiB, but stale or corrupt slot flags are not sufficient proof.
fn infer_target_page_size(block: &[u8], file_page_idx: u64) -> Option<usize> {
    let mut inferred = None;
    for &page_size in &page::SUPPORTED_PAGE_SIZES {
        let off = file_page_idx.checked_mul(page_size as u64)?;
        let off = usize::try_from(off).ok()?;
        if off + page::PAGE_HEADER_SIZE > block.len() {
            continue;
        }
        let page = &block[off..];
        if page[..4] != page::PAGE_MAGIC || page::PageType::from_byte(page[4]).is_none() {
            continue;
        }
        if page::page_declared_page_size(page) != Some(page_size) {
            continue;
        }
        if inferred.is_some_and(|size| size != page_size) {
            return None;
        }
        inferred = Some(page_size);
    }
    inferred
}

pub(super) fn resolve_single_page_size(
    slot: &PidLocation,
    block: Option<&[u8]>,
    file_page_idx: u64,
    explicit_page_size: Option<u32>,
) -> Result<usize> {
    let explicit = explicit_page_size.map(validate_page_size).transpose()?;
    let flagged = pid_dynamic_page_size(slot);
    let header = block.and_then(|block| infer_target_page_size(block, file_page_idx));
    let inferred = flagged.or(header);

    for evidence in [flagged, header].into_iter().flatten() {
        if Some(evidence) != inferred {
            return Err(ScannerError::InvalidFlags(format!(
                "page-size evidence conflicts: slot flags={flagged:?}, target header={header:?}"
            )));
        }
    }
    if let (Some(inferred), Some(explicit)) = (inferred, explicit) {
        if inferred != explicit {
            return Err(ScannerError::InvalidFlags(format!(
                "--page-size {explicit} conflicts with inferred page size {inferred}"
            )));
        }
    }

    inferred
        .or(explicit)
        .ok_or_else(|| {
            ScannerError::InvalidFlags(format!(
                "cannot reliably infer page size for --page-idx {file_page_idx}; pass --page-size <4096|8192|16384|32768>"
            ))
        })
}

pub(super) fn with_page_size_flags(flags: u8, page_size: usize) -> u8 {
    let code = match page_size {
        4096 => 1,
        8192 => 2,
        32768 => 3,
        _ => 0,
    };
    (flags & !0b0011_0000) | (code << 4)
}

pub(super) fn split_page_idx(file_page_idx: u64, page_size: usize) -> Result<(u8, u16)> {
    let page_size = page_size as u64;
    let pages_per_chunk = CHUNK_SIZE / page_size;
    if file_page_idx >= BLOCK_SIZE / page_size {
        return Err(ScannerError::InvalidFlags(format!(
            "--page-idx must be < {} for page size {page_size}",
            BLOCK_SIZE / page_size
        )));
    }
    Ok((
        (file_page_idx / pages_per_chunk) as u8,
        (file_page_idx % pages_per_chunk) as u16,
    ))
}
