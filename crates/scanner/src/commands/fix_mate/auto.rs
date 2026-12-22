use std::io::Write;

use page::PidLocation;

use crate::error::Result;

#[cfg(test)]
use super::model::PAGE_SIZE;
use super::model::{read_slot, Edit};
use super::page_size::pid_page_size;

fn pid_offset_in_block(pid: &PidLocation) -> Option<usize> {
    let off = pid.chunk_idx() as usize * 1024 * 1024 + pid.page_idx() as usize * pid_page_size(pid);
    Some(off)
}

fn same_location(a: &PidLocation, b: &PidLocation) -> bool {
    a.chunk_idx() == b.chunk_idx()
        && a.page_idx() == b.page_idx()
        && pid_page_size(a) == pid_page_size(b)
}

/// Enumerate self-describing pages at the 4 KiB common denominator. The
/// returned pid already carries the correct chunk slot and page-size flags.
fn scan_pages(block: &[u8], block_file_id: u32) -> Vec<(PidLocation, u64)> {
    const SCAN_UNIT: usize = 4 * 1024;
    const SCAN_UNITS_PER_CHUNK: usize = 1024 * 1024 / SCAN_UNIT;
    let mut out = Vec::new();
    for chunk_idx in 0..10u8 {
        let mut unit = 0usize;
        while unit < SCAN_UNITS_PER_CHUNK {
            let off = chunk_idx as usize * 1024 * 1024 + unit * SCAN_UNIT;
            if off + 0x24 > block.len() {
                return out;
            }
            if &block[off..off + 4] != b"LCBP" {
                unit += 1;
                continue;
            }
            let page_type = block[off + 4];
            if !(1..=5).contains(&page_type) {
                unit += 1;
                continue;
            }
            let Some(page_size) = page::page_declared_page_size(&block[off..]) else {
                unit += 1;
                continue;
            };
            let page_units = page_size / SCAN_UNIT;
            if page_units == 0 || unit + page_units > SCAN_UNITS_PER_CHUNK {
                unit += 1;
                continue;
            }
            let code = match page_size {
                4096 => 1,
                8192 => 2,
                32768 => 3,
                _ => 0,
            };
            let pid = PidLocation {
                file_id: block_file_id,
                chunk_idx,
                page_idx: (unit / page_units) as u16,
                flags: 0x01 | (code << 4),
            };
            let stored = if page_type == 2 {
                u64::MAX
            } else {
                u64::from_le_bytes(block[off + 0x18..off + 0x20].try_into().unwrap())
            };
            out.push((pid, stored));
            unit += page_units;
        }
    }
    out
}

pub(super) fn plan_auto<W: Write>(
    data: &[u8],
    block: &[u8],
    block_file_id: u32,
    out: &mut W,
) -> Result<Vec<Edit>> {
    let mut edits = Vec::new();
    let slots = data.len() / 8;
    let pages = scan_pages(block, block_file_id);
    for vpid in 0..slots as u64 {
        let slot = read_slot(data, vpid).unwrap();
        let flags = slot.flags();
        if flags & 0x01 == 0 || flags & 0x08 != 0 {
            continue; // skip FREED and UNALLOC, accept runtime size bits
        }
        let is_alive = pid_offset_in_block(&slot)
            .is_some_and(|off| off + 4 <= block.len() && &block[off..off + 4] == b"LCBP");
        let matches: Vec<PidLocation> = pages
            .iter()
            .filter(|(pid, stored)| *stored == vpid && !same_location(pid, &slot))
            .map(|(pid, _)| *pid)
            .collect();

        let old = slot;
        if matches.len() == 1 && !is_alive {
            let new = matches[0];
            edits.push(Edit {
                vpid,
                old,
                new,
                reason: format!(
                    "auto: orphan copy at (file {}, chunk {}, page {}, size {})",
                    new.file_id(),
                    new.chunk_idx(),
                    new.page_idx(),
                    pid_page_size(&new)
                ),
            });
        } else if is_alive && slot.file_id() == 0 {
            let new = PidLocation {
                file_id: block_file_id,
                chunk_idx: slot.chunk_idx(),
                page_idx: slot.page_idx(),
                flags: slot.flags(),
            };
            edits.push(Edit {
                vpid,
                old,
                new,
                reason: format!("auto: file_id 0->{block_file_id}"),
            });
        } else if matches.is_empty() && !is_alive {
            let new = PidLocation {
                file_id: old.file_id(),
                chunk_idx: old.chunk_idx(),
                page_idx: old.page_idx(),
                flags: 0x08,
            };
            edits.push(Edit {
                vpid,
                old,
                new,
                reason: "auto: no orphan copy found".into(),
            });
        } else if matches.len() > 1 {
            writeln!(
                out,
                "[AMBIGUOUS] vpid={} has {} orphan copies; leaving alone",
                vpid,
                matches.len()
            )
            .ok();
        }
    }
    Ok(edits)
}

#[cfg(test)]
pub(super) fn is_page_alive(block: &[u8], page_idx: u64) -> bool {
    let off = (page_idx * PAGE_SIZE) as usize;
    if off + 4 > block.len() {
        return false;
    }
    &block[off..off + 4] == b"LCBP"
}

#[cfg(test)]
pub(super) fn read_stored_vpid(block: &[u8], page_idx: u64) -> u64 {
    let off = (page_idx * PAGE_SIZE) as usize;
    if off + 0x1c > block.len() {
        return u64::MAX;
    }
    u32::from_le_bytes(block[off + 0x18..off + 0x1c].try_into().unwrap()) as u64
}
