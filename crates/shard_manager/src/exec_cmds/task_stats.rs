// BatchOp 执行子模块：task_stats.
use crate::exec_cmds::*;
use crate::manager::block_on_io;

pub(super) fn matches(op: &crate::request::BatchOp) -> bool {
    matches!(
        op,
        crate::request::BatchOp::EstimateRowCount { .. }
            | crate::request::BatchOp::CommitEpoch
            | crate::request::BatchOp::EstimateDistinct { .. }
            | crate::request::BatchOp::EstimateRanges { .. }
            | crate::request::BatchOp::ScanKeys { .. }
            | crate::request::BatchOp::DropTableOp { .. }
            | crate::request::BatchOp::TableScan { .. }
            | crate::request::BatchOp::ScanFiltered { .. }
            | crate::request::BatchOp::ScanFilteredRows { .. }
            | crate::request::BatchOp::IndexScan { .. }
            | crate::request::BatchOp::SetSchemaOp { .. }
            | crate::request::BatchOp::GetSchemaOp { .. }
            | crate::request::BatchOp::TxnApply { .. }
            | crate::request::BatchOp::SegmentStats { .. }
            | crate::request::BatchOp::CatalogDump { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    vectors: &mut crate::vector_manager::VectorIndexManager,
    op: crate::request::BatchOp,
) -> crate::request::BatchResult {
    match op {
        // ⭐ M3-2 (CBO): 表近似行数 (内存增量统计; 未统计=0)
        crate::request::BatchOp::EstimateRowCount { ref db, ref table } => {
            crate::request::BatchResult::RowCount(e.estimate_row_count(db, table).unwrap_or(0))
        }
        // ⭐ 推理地基 P1: 本 shard 提交代际 (只读, 不推进代际)
        crate::request::BatchOp::CommitEpoch => {
            crate::request::BatchResult::CommitEpochValue(e.commit_epoch().get())
        }
        // ⭐ M3-4 (CBO): 索引列 distinct (worker 已算好 iid; 未统计=0)
        crate::request::BatchOp::EstimateDistinct {
            ref db,
            ref table,
            ref iids,
        } => crate::request::BatchResult::DistinctCounts(
            iids.iter()
                .map(|iid| e.estimate_distinct(db, table, *iid).unwrap_or(0))
                .collect(),
        ),
        // ⭐ M3-5 (CBO): 索引列 (min, max) 有序字节 (未统计 = (None, None))
        crate::request::BatchOp::EstimateRanges {
            ref db,
            ref table,
            ref iids,
        } => crate::request::BatchResult::RangeBounds(
            iids.iter()
                .map(|iid| {
                    e.estimate_range(db, table, *iid)
                        .map(|(lo, hi)| (Some(lo), Some(hi)))
                        .unwrap_or((None, None))
                })
                .collect(),
        ),
        // ⭐ Phase Scan: 列出 String user keys (跨 shard 由 ShardManager::scan 归并)
        crate::request::BatchOp::ScanKeys {
            ref db,
            ref table,
            ref start,
            ref end,
            ref prefix,
            limit,
            with_values,
        } => exec_scan_keys(e, db, table, start, end, prefix, limit, with_values),
        crate::request::BatchOp::DropTableOp { ref db, ref table } => {
            match block_on_io(e.drop_table_sql(db, table)) {
                Ok(_) => {
                    vectors.drop_table(db, table);
                    crate::request::BatchResult::PutOk
                }
                Err(err) => crate::request::BatchResult::Error(err.to_string()),
            }
        }
        crate::request::BatchOp::TableScan {
            ref db,
            ref table,
            limit,
        } => exec_table_scan(e, db, table, limit),
        crate::request::BatchOp::ScanFiltered {
            ref db,
            ref table,
            ref preds,
            ref proj,
            ref index_hint,
            ref key_set_hint,
            limit,
        } => exec_scan_filtered(
            e,
            db,
            table,
            preds,
            proj,
            index_hint.as_ref(),
            key_set_hint.as_ref(),
            limit,
        ),
        crate::request::BatchOp::ScanFilteredRows {
            ref db,
            ref table,
            ref index_hint,
            limit,
        } => exec_scan_filtered_rows(e, db, table, index_hint.as_ref(), limit),
        crate::request::BatchOp::IndexScan {
            ref db,
            ref table,
            iid,
            ref lo,
            ref hi,
            limit,
            with_rows,
        } => exec_index_scan(
            e,
            db,
            table,
            iid,
            lo.as_ref(),
            hi.as_ref(),
            limit,
            with_rows,
        ),
        crate::request::BatchOp::SetSchemaOp {
            ref db,
            ref table,
            ref bytes,
            ..
        } => exec_set_schema(e, db, table, bytes),
        crate::request::BatchOp::GetSchemaOp { ref db, ref table } => exec_get_schema(e, db, table),
        // ⭐ 事务 v1 (F61): COMMIT 原子批 — 先验后写 + 逐 op 应用.
        // shard 单线程 = 批内零并发穿插; 预检失败整批拒绝 (零部分应用);
        // wal_barrier 由 caller (ShardTask 臂) 在回复前统一执行.
        crate::request::BatchOp::TxnApply { ops, read_set } => exec_txn_apply(e, ops, read_set),
        // Segment store 观测快照 (per shard; db=None 表示全部 db).
        crate::request::BatchOp::SegmentStats { ref db } => {
            match e.segment_stats_all(db.as_deref()) {
                Ok(rows) => crate::request::BatchResult::SegmentStats(rows),
                Err(err) => crate::request::BatchResult::Error(err.to_string()),
            }
        }
        // ⭐ F66: catalog 快照 — 列当前 db 全表 + schema + 格式/页大小 (任意单 shard).
        crate::request::BatchOp::CatalogDump { db } => {
            let tables = match e.list_tables(&db) {
                Ok(t) => t,
                Err(err) => return crate::request::BatchResult::Error(err.to_string()),
            };
            let mut out = Vec::with_capacity(tables.len());
            for t in tables {
                let entry = match block_on_io(e.table_entry(&db, &t)) {
                    Ok(Some(entry)) => entry,
                    Ok(None) => continue,
                    Err(err) => return crate::request::BatchResult::Error(err.to_string()),
                };
                if matches!(
                    entry.table_format(),
                    Some(storage::TableFormat::Vector { .. })
                ) {
                    // Vector tables are not SQL schemas; skip them instead of
                    // routing through the SQL segment B-tree guard.
                    continue;
                }
                let schema = match block_on_io(e.get_schema(&db, &t)) {
                    Ok(Some(sc)) => sc.encode(),
                    Ok(None) => continue, // 无 schema 的纯 KV 表不入 catalog
                    Err(err) => return crate::request::BatchResult::Error(err.to_string()),
                };
                out.push(crate::request::CatalogTable {
                    table: t,
                    schema,
                    format: storage::TableFormat::SegmentV2,
                    page_size: entry.page_size,
                });
            }
            crate::request::BatchResult::Catalog(out)
        }
        _ => unreachable!("unexpected BatchOp in task_stats"),
    }
}
