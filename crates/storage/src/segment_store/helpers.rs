use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::Path;

use crate::file_at::FileAt;

use super::codec::{decode_segment_slot, encode_segment_slot, seg_file_name};
use super::store::SegmentStore;
use super::types::{SEGMENT_DATA_START, SEGMENT_HEADER_SLOT, SegmentHeader};

pub(super) fn create_segment_file(dir: &Path, id: u32, epoch: u64) -> io::Result<File> {
    let path = dir.join(seg_file_name(id));
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)?;
    let hdr = SegmentHeader {
        allocation_epoch: epoch,
        writer_id: 0,
        committed_bytes: SEGMENT_DATA_START,
        record_count: 0,
        max_lsn: 0,
        header_sequence: 1,
    };
    let slot = encode_segment_slot(&hdr);
    f.write_all_at(&slot, 0)?;
    f.set_len(SEGMENT_DATA_START)?;
    f.sync_data()?;
    Ok(f)
}

pub(super) fn read_best_header(f: &File) -> io::Result<Option<SegmentHeader>> {
    let mut best: Option<SegmentHeader> = None;
    for slot_idx in 0..2u64 {
        let mut buf = [0u8; 60];
        match f.read_exact_at(&mut buf, slot_idx * SEGMENT_HEADER_SLOT as u64) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => continue,
            Err(e) => return Err(e),
        }
        if let Some(h) = decode_segment_slot(&buf) {
            let better = match &best {
                None => true,
                Some(b) => {
                    (h.allocation_epoch, h.header_sequence)
                        > (b.allocation_epoch, b.header_sequence)
                }
            };
            if better {
                best = Some(h);
            }
        }
    }
    Ok(best)
}

pub fn list_segment_ids(dir: &Path) -> io::Result<Vec<u32>> {
    let mut out = Vec::new();
    let rd = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e),
    };
    for ent in rd {
        let ent = ent?;
        let name = ent.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(rest) = name
            .strip_prefix("seg_")
            .and_then(|s| s.strip_suffix(".dat"))
        else {
            continue;
        };
        if let Ok(id) = rest.parse::<u32>() {
            out.push(id);
        }
    }
    out.sort_unstable();
    Ok(out)
}

/// Small helper used by tests and debugging: current committed header view.
pub fn header_summary(store: &SegmentStore) -> HashMap<u32, u64> {
    let mut out = HashMap::new();
    if let Ok(ids) = list_segment_ids(&store.dir) {
        for id in ids {
            if let Ok(Some(h)) = store.segment_header(id) {
                out.insert(id, h.committed_bytes);
            }
        }
    }
    out
}
