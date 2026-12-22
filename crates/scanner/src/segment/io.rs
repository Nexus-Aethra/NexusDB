// SegmentV2 文件发现与读取（从 segment.rs 拆出）。
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use super::codec::decode_db_label;
use super::types::{RecordLoc, ScannedRecord, SegmentHeader, StoreDir};
use super::*;

/// Discover all segment stores under `<shard_path>/segments/db_*`.
pub fn discover_stores(shard_path: &Path) -> Vec<StoreDir> {
    let root = shard_path.join("segments");
    let Ok(rd) = fs::read_dir(&root) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for ent in rd.flatten() {
        let path = ent.path();
        if !path.is_dir() {
            continue;
        }
        let label = ent.file_name().to_string_lossy().to_string();
        if !label.starts_with("db_") {
            continue;
        }
        let db_name = decode_db_label(&label);
        out.push(StoreDir {
            handles_dir: path.join("handles"),
            segments_dir: path.join("segments"),
            db_label: label,
            db_name,
            dir: path,
        });
    }
    out.sort_by(|a, b| a.db_label.cmp(&b.db_label));
    out
}

pub fn list_segment_ids(dir: &Path) -> Vec<u32> {
    let mut out = Vec::new();
    let Ok(rd) = fs::read_dir(dir) else {
        return out;
    };
    for ent in rd.flatten() {
        let name = ent.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(rest) = name
            .strip_prefix("seg_")
            .and_then(|s| s.strip_suffix(".dat"))
        {
            if let Ok(id) = rest.parse::<u32>() {
                out.push(id);
            }
        }
    }
    out.sort_unstable();
    out
}

pub fn segment_path(dir: &Path, id: u32) -> PathBuf {
    dir.join(format!("seg_{id:08}.dat"))
}

/// Read both A/B header slots of a segment file; pick the newest valid one.
pub fn read_segment_header(path: &Path) -> io::Result<Option<SegmentHeader>> {
    let mut f = File::open(path)?;
    let mut best: Option<SegmentHeader> = None;
    for slot_idx in 0..2u64 {
        let mut buf = [0u8; 60];
        f.seek(SeekFrom::Start(slot_idx * SEGMENT_HEADER_SLOT as u64))?;
        match f.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => continue,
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

/// Read a record at `loc` from a segment file, validating its header/payload.
pub fn read_record_at(path: &Path, loc: RecordLoc) -> Result<ScannedRecord, String> {
    let mut f = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut buf = vec![0u8; loc.len as usize];
    f.seek(SeekFrom::Start(loc.offset as u64))
        .map_err(|e| e.to_string())?;
    f.read_exact(&mut buf).map_err(|e| e.to_string())?;
    let (header, payload, payload_crc_ok) = decode_record(&buf)?;
    Ok(ScannedRecord {
        loc,
        header,
        payload: payload.to_vec(),
        payload_crc_ok,
    })
}

/// Scan all committed records in a segment file sequentially.
pub fn scan_segment(path: &Path) -> Result<Vec<ScannedRecord>, String> {
    let hdr = read_segment_header(path)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "no valid segment header slot".to_string())?;
    let committed = hdr.committed_bytes;
    if committed < SEGMENT_DATA_START {
        return Ok(Vec::new());
    }
    let mut f = File::open(path).map_err(|e| e.to_string())?;
    f.seek(SeekFrom::Start(SEGMENT_DATA_START))
        .map_err(|e| e.to_string())?;
    let mut data = vec![0u8; (committed - SEGMENT_DATA_START) as usize];
    f.read_exact(&mut data).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    let mut off = 0usize;
    while off + RECORD_HEADER_SIZE <= data.len() {
        let total = u32::from_le_bytes(data[off + 12..off + 16].try_into().unwrap()) as usize;
        if total < RECORD_HEADER_SIZE || off + total > data.len() {
            break;
        }
        match decode_record(&data[off..off + total]) {
            Ok((header, payload, payload_crc_ok)) => {
                out.push(ScannedRecord {
                    loc: RecordLoc {
                        segment_id: 0,
                        offset: (SEGMENT_DATA_START as usize + off) as u32,
                        len: total as u16,
                    },
                    header,
                    payload: payload.to_vec(),
                    payload_crc_ok,
                });
                off += total;
            }
            Err(_) => break,
        }
    }
    Ok(out)
}
