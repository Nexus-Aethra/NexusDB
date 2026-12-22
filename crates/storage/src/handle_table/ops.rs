use std::io;

use crate::segment_store::RecordLoc;

use super::format::*;
use super::store::HandleTable;

impl HandleTable {
    /// Lookup effective entry; free/absent returns None. Tombstone returns Some.
    pub fn lookup(&mut self, id: u64) -> io::Result<Option<HandleEntry>> {
        if let Some(e) = self.overlay.get(&id) {
            return Ok(if e.flags() == HANDLE_FREE {
                None
            } else {
                Some(*e)
            });
        }
        let e = self.base_entry(id)?;
        Ok(if e.flags() == HANDLE_FREE {
            None
        } else {
            Some(e)
        })
    }

    pub fn alloc(&mut self) -> io::Result<u64> {
        while let Some(id) = self.free_list.pop() {
            if self.lookup(id)?.is_none() {
                return Ok(id);
            }
        }
        let id = self.next_id;
        self.next_id += 1;
        Ok(id)
    }

    pub fn put(&mut self, id: u64, loc: RecordLoc, seq: u64) -> io::Result<()> {
        self.append_log(id, HandleEntry::alive(loc, seq))
    }

    pub fn tombstone(&mut self, id: u64, loc: RecordLoc, seq: u64) -> io::Result<()> {
        self.append_log(id, HandleEntry::tombstone(loc, seq))
    }

    /// Mark handle free; returns true if it was alive/tombstone before.
    pub fn free(&mut self, id: u64) -> io::Result<bool> {
        let Some(cur) = self.lookup(id)? else {
            return Ok(false);
        };
        let seq = cur.seq;
        self.append_log(id, HandleEntry::free(seq))?;
        if !self.free_list.contains(&id) {
            self.free_list.push(id);
        }
        Ok(true)
    }

    /// CAS update location for GC relocation. Preserves seq.
    pub fn cas_update_loc(
        &mut self,
        id: u64,
        expected: RecordLoc,
        new_loc: RecordLoc,
    ) -> io::Result<bool> {
        let Some(cur) = self.lookup(id)? else {
            return Ok(false);
        };
        if (cur.flags() != HANDLE_ALIVE && cur.flags() != HANDLE_TOMBSTONE)
            || cur.segment_id() != expected.segment_id
            || cur.offset() != expected.offset
            || cur.len() != expected.len
        {
            return Ok(false);
        }
        let next = HandleEntry {
            loc: HandleEntry::pack(new_loc.segment_id, new_loc.offset, new_loc.len, cur.flags()),
            seq: cur.seq,
        };
        self.append_log(id, next)?;
        Ok(true)
    }

    /// Reserve a specific id for WAL replay (bump high-water, drop from free list).
    pub fn ensure_id(&mut self, id: u64) {
        if id >= self.next_id {
            self.next_id = id + 1;
        }
        self.free_list.retain(|&x| x != id);
    }

    pub fn next_seq(&self) -> u64 {
        self.max_seq.wrapping_add(1).max(1)
    }

    pub fn next_id(&self) -> u64 {
        self.next_id
    }

    pub fn log_bytes(&self) -> u64 {
        self.log_end
    }

    pub fn free_count(&self) -> usize {
        self.free_list.len()
    }

    pub fn collect_live(&mut self) -> io::Result<Vec<(u64, HandleEntry)>> {
        let mut out = Vec::new();
        let pages = self.next_id.div_ceil(HANDLE_SLOTS_PER_PAGE as u64) as u32;
        for page_id in 0..pages {
            let page = self.read_page(page_id)?;
            for slot in 0..HANDLE_SLOTS_PER_PAGE {
                let id = page_id as u64 * HANDLE_SLOTS_PER_PAGE as u64 + slot as u64;
                if id >= self.next_id {
                    break;
                }
                let e = if let Some(ov) = self.overlay.get(&id) {
                    *ov
                } else {
                    let off = HANDLE_PAGE_HEADER + slot * HANDLE_ENTRY_SIZE;
                    HandleEntry::from_bytes(&page[off..off + HANDLE_ENTRY_SIZE])
                };
                if e.flags() != HANDLE_FREE {
                    out.push((id, e));
                }
            }
        }
        Ok(out)
    }
}
