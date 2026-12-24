use std::io::{self, Read};

use super::format::{FOOTER_LEN, FOOTER_MAGIC, HEADER_LEN, SegmentFooter, SegmentHeader, V3_MAGIC};
use super::record::{MAX_WAL_RECORD_BYTES, affects_txn_scan};
use super::stream::{WalFormat, WalSegmentEnd, WalSegmentSummary};
use super::types::WalRecordKind;

pub(super) enum RawOutcome {
    Frame { start: u64, crc: u32 },
    Footer { start: u64, footer: SegmentFooter },
    End(WalSegmentEnd),
}

pub(super) struct SegmentReader<R: Read> {
    reader: R,
    prefix: Vec<u8>,
    prefix_pos: usize,
    payload: Vec<u8>,
    pub(super) offset: u64,
    format: Option<WalFormat>,
    header: Option<SegmentHeader>,
    pub(super) end: Option<WalSegmentEnd>,
    initialized: bool,
}

impl<R: Read> SegmentReader<R> {
    pub(super) fn new(reader: R) -> Self {
        Self {
            reader,
            prefix: Vec::new(),
            prefix_pos: 0,
            payload: Vec::new(),
            offset: 0,
            format: None,
            header: None,
            end: None,
            initialized: false,
        }
    }

    fn read_partial(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let mut filled = 0usize;
        while filled < out.len() {
            if self.prefix_pos < self.prefix.len() {
                let avail = self.prefix.len() - self.prefix_pos;
                let n = avail.min(out.len() - filled);
                out[filled..filled + n]
                    .copy_from_slice(&self.prefix[self.prefix_pos..self.prefix_pos + n]);
                self.prefix_pos += n;
                filled += n;
                if self.prefix_pos == self.prefix.len() {
                    self.prefix.clear();
                    self.prefix_pos = 0;
                }
                continue;
            }
            match self.reader.read(&mut out[filled..]) {
                Ok(0) => break,
                Ok(n) => filled += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err),
            }
        }
        Ok(filled)
    }

    fn set_prefix(&mut self, bytes: &[u8]) {
        self.prefix = bytes.to_vec();
        self.prefix_pos = 0;
    }

    fn finish(&mut self, end: WalSegmentEnd) -> RawOutcome {
        self.end = Some(end);
        RawOutcome::End(end)
    }

    fn init_if_needed(&mut self) -> io::Result<Option<RawOutcome>> {
        if self.initialized {
            return Ok(None);
        }
        self.initialized = true;
        let mut head = [0u8; 8];
        let got = self.read_partial(&mut head)?;
        if got == 0 {
            self.format = Some(WalFormat::V2);
            return Ok(Some(self.finish(WalSegmentEnd::CleanEof)));
        }
        if got < 8 {
            self.format = Some(WalFormat::V2);
            self.set_prefix(&head[..got]);
            return Ok(None);
        }
        if head == V3_MAGIC {
            let mut tail = [0u8; HEADER_LEN - 8];
            let got_tail = self.read_partial(&mut tail)?;
            if got_tail < tail.len() {
                self.format = Some(WalFormat::V3);
                return Ok(Some(self.finish(WalSegmentEnd::TornTail { offset: 0 })));
            }
            let mut full = [0u8; HEADER_LEN];
            full[0..8].copy_from_slice(&head);
            full[8..].copy_from_slice(&tail);
            self.format = Some(WalFormat::V3);
            match SegmentHeader::decode(&full) {
                Ok(header) => {
                    self.header = Some(header);
                    self.offset = HEADER_LEN as u64;
                    Ok(None)
                }
                Err(reason) => Ok(Some(
                    self.finish(WalSegmentEnd::Corrupt { offset: 0, reason }),
                )),
            }
        } else {
            self.format = Some(WalFormat::V2);
            self.set_prefix(&head);
            Ok(None)
        }
    }

    pub(super) fn next_raw(&mut self) -> io::Result<RawOutcome> {
        if let Some(end) = self.end {
            return Ok(RawOutcome::End(end));
        }
        if let Some(outcome) = self.init_if_needed()? {
            return Ok(outcome);
        }
        let v3 = self.format == Some(WalFormat::V3);
        let start = self.offset;
        let mut head = [0u8; 8];
        let got = self.read_partial(&mut head)?;
        if got == 0 {
            return Ok(self.finish(WalSegmentEnd::CleanEof));
        }
        if got < 8 {
            return Ok(self.finish(WalSegmentEnd::TornTail { offset: start }));
        }
        if v3 && head == FOOTER_MAGIC {
            let mut rest = [0u8; FOOTER_LEN - 8];
            let got_rest = self.read_partial(&mut rest)?;
            if got_rest < rest.len() {
                return Ok(self.finish(WalSegmentEnd::TornTail { offset: start }));
            }
            let mut full = [0u8; FOOTER_LEN];
            full[0..8].copy_from_slice(&head);
            full[8..].copy_from_slice(&rest);
            let footer = match SegmentFooter::decode(&full) {
                Ok(footer) => footer,
                Err(reason) => {
                    return Ok(self.finish(WalSegmentEnd::Corrupt {
                        offset: start,
                        reason,
                    }));
                }
            };
            let mut trailing = [0u8; 1];
            if self.read_partial(&mut trailing)? != 0 {
                return Ok(self.finish(WalSegmentEnd::Corrupt {
                    offset: start,
                    reason: "trailing bytes after segment footer",
                }));
            }
            self.offset = start + FOOTER_LEN as u64;
            return Ok(RawOutcome::Footer { start, footer });
        }
        let len = u32::from_le_bytes(head[0..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(head[4..8].try_into().unwrap());
        if len > MAX_WAL_RECORD_BYTES {
            return Ok(self.finish(WalSegmentEnd::Corrupt {
                offset: start,
                reason: "record length exceeds limit",
            }));
        }
        let mut payload = std::mem::take(&mut self.payload);
        payload.resize(len, 0);
        let got = self.read_partial(&mut payload);
        self.payload = payload;
        if got? < len {
            return Ok(self.finish(WalSegmentEnd::TornTail { offset: start }));
        }
        self.offset = start + 8 + len as u64;
        Ok(RawOutcome::Frame { start, crc })
    }

    pub(super) fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub(super) fn format(&self) -> Option<WalFormat> {
        self.format
    }

    pub(super) fn header(&self) -> Option<SegmentHeader> {
        self.header
    }

    pub(super) fn set_end(&mut self, end: WalSegmentEnd) {
        self.end = Some(end);
    }
}

#[derive(Default)]
pub(super) struct SegmentObserved {
    record_count: u64,
    max_lsn: u64,
    last_lsn: u64,
    has_txn_records: bool,
}

impl SegmentObserved {
    pub(super) fn observe(
        &mut self,
        kind: WalRecordKind,
        txn_id: u64,
        lsn: u64,
        v3: bool,
        offset: u64,
    ) -> Result<(), WalSegmentEnd> {
        if v3 && (lsn == 0 || lsn <= self.last_lsn) {
            return Err(WalSegmentEnd::Corrupt {
                offset,
                reason: "non-monotonic WAL LSN",
            });
        }
        self.record_count = self.record_count.saturating_add(1);
        self.max_lsn = self.max_lsn.max(lsn);
        self.last_lsn = lsn;
        self.has_txn_records |= affects_txn_scan(kind, txn_id);
        Ok(())
    }

    pub(super) fn validate_footer(
        &self,
        footer: SegmentFooter,
        offset: u64,
    ) -> Result<WalSegmentEnd, WalSegmentEnd> {
        if footer.record_count != self.record_count
            || footer.max_lsn != self.max_lsn
            || footer.has_txn_records != self.has_txn_records
        {
            return Err(WalSegmentEnd::Corrupt {
                offset,
                reason: "segment footer summary mismatch",
            });
        }
        Ok(WalSegmentEnd::Complete {
            record_count: footer.record_count,
            max_lsn: footer.max_lsn,
            has_txn_records: footer.has_txn_records,
        })
    }
}

pub(super) fn summary_from<R: Read>(
    reader: &SegmentReader<R>,
    observed: &SegmentObserved,
    end: WalSegmentEnd,
) -> WalSegmentSummary {
    let header = reader.header();
    WalSegmentSummary {
        format: reader.format().unwrap_or(WalFormat::V2),
        end,
        record_count: observed.record_count,
        max_lsn: observed.max_lsn,
        has_txn_records: observed.has_txn_records,
        shard_id: header.map(|h| h.shard_id),
        segment_seq: header.map(|h| h.seq),
    }
}
