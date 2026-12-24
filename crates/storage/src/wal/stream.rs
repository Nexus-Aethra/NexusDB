use std::collections::HashSet;
use std::io::{self, Read};

use super::record::{crc32, parse_raw_v2, raw_names_valid, raw_to_record};
use super::record_v3::parse_raw_v3;
use super::segment_reader::{RawOutcome, SegmentObserved, SegmentReader, summary_from};
pub use super::stream_types::{WalFormat, WalReadOutcome, WalSegmentEnd, WalSegmentSummary};
use super::types::{WalRecord, WalRecordKind};

/// Pull-based streaming reader for one WAL segment (v2 or v3). Memory usage is
/// bounded by one record payload instead of the full WAL history.
pub struct WalRecordStream<R: Read> {
    inner: SegmentReader<R>,
    observed: SegmentObserved,
}

impl<R: Read> WalRecordStream<R> {
    pub fn new(reader: R) -> Self {
        Self {
            inner: SegmentReader::new(reader),
            observed: SegmentObserved::default(),
        }
    }

    pub fn offset(&self) -> u64 {
        self.inner.offset
    }

    pub fn format(&self) -> Option<WalFormat> {
        self.inner.format()
    }

    pub fn shard_id(&self) -> Option<u32> {
        self.inner.header().map(|h| h.shard_id)
    }

    pub fn segment_seq(&self) -> Option<u64> {
        self.inner.header().map(|h| h.seq)
    }

    pub fn end_state(&self) -> Option<WalSegmentEnd> {
        self.inner.end
    }

    pub fn summary(&self) -> WalSegmentSummary {
        let end = self.inner.end.unwrap_or(WalSegmentEnd::CleanEof);
        summary_from(&self.inner, &self.observed, end)
    }

    /// Strict reading: returns the terminal segment state on clean EOF, torn
    /// tail, corruption, or a verified v3 footer.
    pub fn next_outcome(&mut self) -> io::Result<WalReadOutcome> {
        if let Some(end) = self.inner.end {
            return Ok(WalReadOutcome::End(end));
        }
        let raw_outcome = self.inner.next_raw()?;
        match raw_outcome {
            RawOutcome::End(end) => Ok(WalReadOutcome::End(end)),
            RawOutcome::Footer { start, footer } => {
                let end = match self.observed.validate_footer(footer, start) {
                    Ok(end) => end,
                    Err(end) => end,
                };
                self.inner.set_end(end);
                Ok(WalReadOutcome::End(end))
            }
            RawOutcome::Frame { start, crc } => {
                let v3 = self.inner.format() == Some(WalFormat::V3);
                let decoded = {
                    let payload = self.inner.payload();
                    if crc32(payload) != crc {
                        Err(WalSegmentEnd::Corrupt {
                            offset: start,
                            reason: "record crc mismatch",
                        })
                    } else {
                        let raw = if v3 {
                            parse_raw_v3(payload)
                        } else {
                            parse_raw_v2(payload)
                        };
                        match raw {
                            None => Err(WalSegmentEnd::Corrupt {
                                offset: start,
                                reason: "invalid record payload",
                            }),
                            Some(raw) if !raw_names_valid(&raw) => Err(WalSegmentEnd::Corrupt {
                                offset: start,
                                reason: "invalid utf8 name",
                            }),
                            Some(raw) => {
                                let kind = raw.kind;
                                let txn_id = raw.txn_id;
                                let lsn = raw.lsn;
                                match self.observed.observe(kind, txn_id, lsn, v3, start) {
                                    Err(end) => Err(end),
                                    Ok(()) => raw_to_record(raw).ok_or(WalSegmentEnd::Corrupt {
                                        offset: start,
                                        reason: "invalid record payload",
                                    }),
                                }
                            }
                        }
                    }
                };
                match decoded {
                    Ok(record) => Ok(WalReadOutcome::Record(record)),
                    Err(end) => {
                        self.inner.set_end(end);
                        Ok(WalReadOutcome::End(end))
                    }
                }
            }
        }
    }

    /// Backwards-compatible helper: returns `None` on any end state.
    pub fn next_record(&mut self) -> io::Result<Option<WalRecord>> {
        match self.next_outcome()? {
            WalReadOutcome::Record(record) => Ok(Some(record)),
            WalReadOutcome::End(_) => Ok(None),
        }
    }
}

/// First-pass commit scan: verify frames/footers and collect `TxnCommit` ids
/// without materializing/decode-copying db/table/key/value payloads.
pub fn scan_txn_commits<R: Read>(
    reader: R,
    commits: &mut HashSet<u64>,
) -> io::Result<WalSegmentSummary> {
    let mut inner = SegmentReader::new(reader);
    let mut observed = SegmentObserved::default();
    loop {
        let raw_outcome = inner.next_raw()?;
        match raw_outcome {
            RawOutcome::End(end) => return Ok(summary_from(&inner, &observed, end)),
            RawOutcome::Footer { start, footer } => {
                let end = match observed.validate_footer(footer, start) {
                    Ok(end) => end,
                    Err(end) => end,
                };
                return Ok(summary_from(&inner, &observed, end));
            }
            RawOutcome::Frame { start, crc } => {
                let v3 = inner.format() == Some(WalFormat::V3);
                let failure = {
                    let payload = inner.payload();
                    if crc32(payload) != crc {
                        Some(WalSegmentEnd::Corrupt {
                            offset: start,
                            reason: "record crc mismatch",
                        })
                    } else {
                        let raw = if v3 {
                            parse_raw_v3(payload)
                        } else {
                            parse_raw_v2(payload)
                        };
                        match raw {
                            None => Some(WalSegmentEnd::Corrupt {
                                offset: start,
                                reason: "invalid record payload",
                            }),
                            Some(raw) if !raw_names_valid(&raw) => Some(WalSegmentEnd::Corrupt {
                                offset: start,
                                reason: "invalid utf8 name",
                            }),
                            Some(raw) => {
                                let kind = raw.kind;
                                let txn_id = raw.txn_id;
                                let lsn = raw.lsn;
                                let result = observed.observe(kind, txn_id, lsn, v3, start);
                                if result.is_ok() && kind == WalRecordKind::TxnCommit {
                                    commits.insert(txn_id);
                                }
                                result.err()
                            }
                        }
                    }
                };
                if let Some(end) = failure {
                    return Ok(summary_from(&inner, &observed, end));
                }
            }
        }
    }
}
