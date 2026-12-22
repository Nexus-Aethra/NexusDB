// Batch 请求 BatchOp 执行子模块：batch_meta.
use super::*;

pub(super) fn matches(op: &BatchOp) -> bool {
    matches!(
        op,
        BatchOp::TxnApply { .. }
            | BatchOp::EstimateRowCount { .. }
            | BatchOp::CommitEpoch
            | BatchOp::EstimateDistinct { .. }
            | BatchOp::EstimateRanges { .. }
            | BatchOp::ScanKeys { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    match op {
        // ⭐ 事务批 (管理面 Batch 兼容臂; 热路径走 ShardTask)
        BatchOp::TxnApply { ops, read_set } => exec_txn_apply(e, ops, read_set),
        // ⭐ M3-2: 行数估计 (只读, 表不存在=0)
        BatchOp::EstimateRowCount { db, table } => {
            BatchResult::RowCount(e.estimate_row_count(&db, &table).unwrap_or(0))
        }
        // ⭐ 推理地基 P1: 本 shard 提交代际 (只读)
        BatchOp::CommitEpoch => BatchResult::CommitEpochValue(e.commit_epoch().get()),
        // ⭐ M3-4: distinct 估计 (只读)
        BatchOp::EstimateDistinct { db, table, iids } => BatchResult::DistinctCounts(
            iids.iter()
                .map(|iid| e.estimate_distinct(&db, &table, *iid).unwrap_or(0))
                .collect(),
        ),
        // ⭐ M3-5: min/max 估计 (只读)
        BatchOp::EstimateRanges { db, table, iids } => BatchResult::RangeBounds(
            iids.iter()
                .map(|iid| {
                    e.estimate_range(&db, &table, *iid)
                        .map(|(lo, hi)| (Some(lo), Some(hi)))
                        .unwrap_or((None, None))
                })
                .collect(),
        ),
        // ⭐ Phase Scan: 列出 String user keys (跨 shard 由 ShardManager::scan 归并)
        BatchOp::ScanKeys {
            db,
            table,
            start,
            end,
            prefix,
            limit,
            with_values,
        } => exec_scan_keys(e, &db, &table, &start, &end, &prefix, limit, with_values),
        _ => unreachable!("unexpected BatchOp in batch_meta"),
    }
}
