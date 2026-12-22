use std::collections::HashSet;
use std::io::{self, ErrorKind};

use crate::handle_table::{HANDLE_ALIVE, HANDLE_TOMBSTONE, HandleTable};

use super::codec::{decode_manifest, encode_manifest};
use super::helpers::list_segment_ids;
use super::store::SegmentStore;
use super::types::{GcStats, REC_FLAG_PAYLOAD_CRC, REC_KIND_EXTENT_DATA, REC_KIND_EXTENT_MANIFEST};

impl SegmentStore {
    pub fn gc(&mut self, handles: &mut HandleTable) -> io::Result<GcStats> {
        let mut stats = GcStats::default();
        let ids = list_segment_ids(&self.dir)?;
        let active = self.active_id;

        // Build live loc set from handle entries + manifest-referenced extents.
        let live_entries = handles.collect_live()?;
        let mut live_locs: HashSet<(u32, u32)> = HashSet::new();
        let mut cross_segment_extents: HashSet<u32> = HashSet::new();
        for (_, e) in &live_entries {
            if e.flags() != HANDLE_ALIVE && e.flags() != HANDLE_TOMBSTONE {
                continue;
            }
            let loc = e.loc();
            live_locs.insert((loc.segment_id, loc.offset));
            if e.flags() == HANDLE_ALIVE
                && let Ok((hdr, payload)) = self.read_record(loc)
                && hdr.kind == REC_KIND_EXTENT_MANIFEST
                && let Ok((_, ext_locs)) = decode_manifest(&payload)
            {
                for el in ext_locs {
                    live_locs.insert((el.segment_id, el.offset));
                    if el.segment_id != loc.segment_id {
                        cross_segment_extents.insert(el.segment_id);
                    }
                }
            }
        }

        for seg_id in ids {
            if seg_id == active {
                continue;
            }
            let records = self.scan_segment(seg_id)?;
            if records.is_empty() {
                self.delete_segment_file(seg_id)?;
                stats.segments_removed += 1;
                continue;
            }
            let total_bytes: u64 = records.iter().map(|(l, _)| l.len as u64).sum();
            let live_bytes: u64 = records
                .iter()
                .filter(|(l, _)| live_locs.contains(&(l.segment_id, l.offset)))
                .map(|(l, _)| l.len as u64)
                .sum();
            if live_bytes == 0 {
                self.delete_segment_file(seg_id)?;
                stats.segments_removed += 1;
                stats.bytes_reclaimed += total_bytes;
                continue;
            }
            if live_bytes * 2 > total_bytes {
                continue;
            }
            if cross_segment_extents.contains(&seg_id) {
                // Phase 1: avoid moving extents referenced by manifests in
                // other segments; leave segment for a later GC pass.
                continue;
            }
            // Compact live records into active segment.
            let mut moved = 0u64;
            for (loc, hdr) in records {
                if !live_locs.contains(&(loc.segment_id, loc.offset)) {
                    continue;
                }
                let (_, payload) = self.read_record(loc)?;
                let payload_crc = hdr.flags & REC_FLAG_PAYLOAD_CRC != 0;
                match hdr.kind {
                    REC_KIND_EXTENT_DATA => {
                        // Extents are copied when their manifest is processed.
                        continue;
                    }
                    REC_KIND_EXTENT_MANIFEST => {
                        let (total_len, ext_locs) = decode_manifest(&payload)?;
                        let mut new_ext_locs = Vec::with_capacity(ext_locs.len());
                        for el in ext_locs {
                            if el.segment_id == seg_id {
                                let (eh, ep) = self.read_record(el)?;
                                if eh.kind != REC_KIND_EXTENT_DATA {
                                    return Err(io::Error::new(
                                        ErrorKind::InvalidData,
                                        "bad extent loc in manifest",
                                    ));
                                }
                                let new_el = self.append_record(
                                    REC_KIND_EXTENT_DATA,
                                    hdr.data_id,
                                    hdr.txn_id,
                                    hdr.seq,
                                    &ep,
                                    payload_crc,
                                )?;
                                new_ext_locs.push(new_el);
                                moved += 1;
                            } else {
                                new_ext_locs.push(el);
                            }
                        }
                        let new_manifest = encode_manifest(total_len, &new_ext_locs);
                        let new_loc = self.append_record(
                            REC_KIND_EXTENT_MANIFEST,
                            hdr.data_id,
                            hdr.txn_id,
                            hdr.seq,
                            &new_manifest,
                            payload_crc,
                        )?;
                        handles.cas_update_loc(hdr.data_id, loc, new_loc)?;
                        moved += 1;
                    }
                    _ => {
                        let new_loc = self.append_record(
                            hdr.kind,
                            hdr.data_id,
                            hdr.txn_id,
                            hdr.seq,
                            &payload,
                            payload_crc,
                        )?;
                        handles.cas_update_loc(hdr.data_id, loc, new_loc)?;
                        moved += 1;
                    }
                }
            }
            // Make relocated records and handle mappings durable before unlink.
            self.commit()?;
            handles.sync()?;
            self.delete_segment_file(seg_id)?;
            stats.segments_compacted += 1;
            stats.records_moved += moved;
            stats.bytes_reclaimed += total_bytes.saturating_sub(live_bytes);
        }
        Ok(stats)
    }
}
