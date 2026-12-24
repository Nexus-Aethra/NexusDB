use super::types::WalRecord;

/// On-disk WAL segment format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalFormat {
    V2,
    V3,
}

/// Result of one strict stream read: a record or a terminal segment state.
#[derive(Debug, PartialEq, Eq)]
pub enum WalReadOutcome {
    Record(WalRecord),
    End(WalSegmentEnd),
}

/// How a WAL segment ended while reading it sequentially.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalSegmentEnd {
    /// Clean EOF at a record boundary (legacy v2 or an active v3 segment
    /// without a footer).
    CleanEof,
    /// v3 segment ended with a valid footer.
    Complete {
        record_count: u64,
        max_lsn: u64,
        has_txn_records: bool,
    },
    /// Incomplete frame/header/footer reached EOF; only legal on the final segment.
    TornTail { offset: u64 },
    /// A complete frame/header/footer failed validation; never legal to discard.
    Corrupt { offset: u64, reason: &'static str },
}

impl WalSegmentEnd {
    pub fn is_corrupt(self) -> bool {
        matches!(self, Self::Corrupt { .. })
    }

    pub fn is_torn_tail(self) -> bool {
        matches!(self, Self::TornTail { .. })
    }
}

/// Summary of one segment scan (format, header, end state, footer flags).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalSegmentSummary {
    pub format: WalFormat,
    pub end: WalSegmentEnd,
    pub record_count: u64,
    pub max_lsn: u64,
    pub has_txn_records: bool,
    pub shard_id: Option<u32>,
    pub segment_seq: Option<u64>,
}
