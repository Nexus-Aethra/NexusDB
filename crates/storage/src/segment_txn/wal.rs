use crate::wal::WalRecord;

/// Helper for WAL replay: is this record part of a committed transaction?
pub fn wal_record_committed(rec: &WalRecord, committed: &std::collections::HashSet<u64>) -> bool {
    matches!(
        rec.kind,
        crate::wal::WalRecordKind::VectorPut | crate::wal::WalRecordKind::VectorDelete
    ) || rec.txn_id == 0
        || committed.contains(&rec.txn_id)
}
