use page::PidLocation;

use crate::error::{Result, ScannerError};

#[derive(Debug, Clone)]
pub(super) enum Mode {
    Single {
        vpid: u64,
        page_idx: u64,
        page_size: Option<u32>,
        file_id: u32,
        freed: bool,
    },
    Auto,
}

#[derive(Debug, Clone)]
pub(super) struct Edit {
    pub(super) vpid: u64,
    pub(super) old: PidLocation,
    pub(super) new: PidLocation,
    pub(super) reason: String,
}

pub(super) fn read_slot(data: &[u8], vpid: u64) -> Result<PidLocation> {
    let off = (vpid as usize).checked_mul(8).ok_or_else(|| {
        ScannerError::InvalidFlags(format!("vpid {vpid} causes arithmetic overflow"))
    })?;
    if off + 8 > data.len() {
        return Err(ScannerError::InvalidFlags(format!(
            "vpid {vpid} is beyond page.mate ({} bytes, max vpid = {})",
            data.len(),
            data.len() / 8
        )));
    }
    let bytes: [u8; 8] = data[off..off + 8].try_into().unwrap();
    Ok(PidLocation::from_bytes(&bytes))
}

pub(super) fn write_slot(data: &mut [u8], vpid: u64, slot: PidLocation) {
    let off = (vpid as usize) * 8;
    let bytes = slot.to_bytes();
    data[off..off + 8].copy_from_slice(&bytes);
}

#[cfg(test)]
pub(super) const PAGE_SIZE: u64 = 16 * 1024;
