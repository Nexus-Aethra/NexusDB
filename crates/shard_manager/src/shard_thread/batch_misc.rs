// Batch 请求 BatchOp 执行子模块：batch_misc.
use super::*;

pub(super) fn matches(op: &BatchOp) -> bool {
    matches!(
        op,
        BatchOp::SetBit { .. }
            | BatchOp::DropTableOp { .. }
            | BatchOp::TableScan { .. }
            | BatchOp::ScanFiltered { .. }
            | BatchOp::ScanFilteredRows { .. }
            | BatchOp::IndexScan { .. }
            | BatchOp::SetSchemaOp { .. }
            | BatchOp::GetSchemaOp { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    match op {
        BatchOp::SetBit {
            db,
            table,
            key,
            offset,
            bit,
        } => exec_setbit(e, &db, &table, &key, offset, bit),
        BatchOp::DropTableOp { db, table } => match block_on_io(e.drop_table_sql(&db, &table)) {
            Ok(_) => {
                vector_indices.drop_table(&db, &table);
                BatchResult::PutOk
            }
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::TableScan { db, table, limit } => exec_table_scan(e, &db, &table, limit),
        BatchOp::ScanFiltered {
            db,
            table,
            preds,
            proj,
            index_hint,
            key_set_hint,
            limit,
        } => exec_scan_filtered(
            e,
            &db,
            &table,
            &preds,
            &proj,
            index_hint.as_ref(),
            key_set_hint.as_ref(),
            limit,
        ),
        BatchOp::ScanFilteredRows {
            db,
            table,
            index_hint,
            limit,
        } => exec_scan_filtered_rows(e, &db, &table, index_hint.as_ref(), limit),
        BatchOp::IndexScan {
            db,
            table,
            iid,
            lo,
            hi,
            limit,
            with_rows,
        } => exec_index_scan(
            e,
            &db,
            &table,
            iid,
            lo.as_ref(),
            hi.as_ref(),
            limit,
            with_rows,
        ),
        BatchOp::SetSchemaOp {
            db, table, bytes, ..
        } => exec_set_schema(e, &db, &table, &bytes),
        BatchOp::GetSchemaOp { db, table } => exec_get_schema(e, &db, &table),
        _ => unreachable!("unexpected BatchOp in batch_misc"),
    }
}
