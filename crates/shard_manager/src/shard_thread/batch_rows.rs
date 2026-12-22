// Batch 请求 BatchOp 执行子模块：batch_rows.
use super::*;

pub(super) fn matches(op: &BatchOp) -> bool {
    matches!(
        op,
        BatchOp::RowPut { .. }
            | BatchOp::RowInsert { .. }
            | BatchOp::RowGet { .. }
            | BatchOp::RowDelete { .. }
            | BatchOp::RowUpdate { .. }
            | BatchOp::RowUnset { .. }
            | BatchOp::RowSetNx { .. }
            | BatchOp::RowPatchUpsert { .. }
            | BatchOp::RowIncr { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    match op {
        // ---- ⭐ Q5: SQL row 表 ----
        BatchOp::RowPut {
            db,
            table,
            pk,
            values,
        } => exec_row_put(e, &db, &table, &pk, &values),
        BatchOp::RowInsert {
            db,
            table,
            pk,
            values,
        } => exec_row_insert(e, &db, &table, &pk, &values),
        BatchOp::RowGet { db, table, pk } => match block_on_io(e.row_get(&db, &table, &pk)) {
            Ok(v) => BatchResult::GetValue(v),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::RowDelete { db, table, pk } => match block_on_io(e.row_delete(&db, &table, &pk)) {
            Ok(existed) => BatchResult::DeleteExisted(existed),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::RowUpdate {
            db,
            table,
            pk,
            sets,
        } => match block_on_io(e.row_update(&db, &table, &pk, &sets)) {
            Ok(updated) => BatchResult::DeleteExisted(updated),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::RowUnset {
            db,
            table,
            pk,
            cols,
        } => match block_on_io(e.row_unset(&db, &table, &pk, &cols)) {
            Ok(changed) => BatchResult::Integer(changed),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::RowSetNx {
            db,
            table,
            pk,
            col,
            val,
        } => match block_on_io(e.row_set_nx(&db, &table, &pk, col, val)) {
            Ok(set) => BatchResult::Integer(i64::from(set)),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::RowPatchUpsert {
            db,
            table,
            pk,
            sets,
            insert_values,
        } => match block_on_io(e.row_patch_upsert(&db, &table, &pk, &sets, &insert_values)) {
            Ok(added) => BatchResult::Integer(added),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::RowIncr {
            db,
            table,
            pk,
            col,
            delta,
        } => match block_on_io(e.row_incr(&db, &table, &pk, col, delta)) {
            Ok(storage::row::ColValue::I64(v)) => BatchResult::Integer(v),
            Ok(storage::row::ColValue::F64(v)) => BatchResult::Double(v),
            Ok(_) => BatchResult::Error("row increment returned non-numeric value".into()),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in batch_rows"),
    }
}
