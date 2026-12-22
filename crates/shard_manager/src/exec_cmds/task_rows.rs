// BatchOp 执行子模块：task_rows.
use crate::exec_cmds::*;
use crate::manager::block_on_io;

pub(super) fn matches(op: &crate::request::BatchOp) -> bool {
    matches!(
        op,
        crate::request::BatchOp::RowPut { .. }
            | crate::request::BatchOp::RowInsert { .. }
            | crate::request::BatchOp::RowGet { .. }
            | crate::request::BatchOp::RowDelete { .. }
            | crate::request::BatchOp::RowUpdate { .. }
            | crate::request::BatchOp::RowUnset { .. }
            | crate::request::BatchOp::RowSetNx { .. }
            | crate::request::BatchOp::RowPatchUpsert { .. }
            | crate::request::BatchOp::RowIncr { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vectors: &mut crate::vector_manager::VectorIndexManager,
    op: crate::request::BatchOp,
) -> crate::request::BatchResult {
    match op {
        // ---- ⭐ Q5: SQL row 表 ----
        crate::request::BatchOp::RowPut {
            ref db,
            ref table,
            ref pk,
            ref values,
        } => exec_row_put(e, db, table, pk, values),
        crate::request::BatchOp::RowInsert {
            ref db,
            ref table,
            ref pk,
            ref values,
        } => exec_row_insert(e, db, table, pk, values),
        crate::request::BatchOp::RowGet {
            ref db,
            ref table,
            ref pk,
        } => match block_on_io(e.row_get(db, table, pk)) {
            Ok(v) => crate::request::BatchResult::GetValue(v),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::RowDelete {
            ref db,
            ref table,
            ref pk,
        } => match block_on_io(e.row_delete(db, table, pk)) {
            Ok(existed) => crate::request::BatchResult::DeleteExisted(existed),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::RowUpdate {
            ref db,
            ref table,
            ref pk,
            ref sets,
        } => match block_on_io(e.row_update(db, table, pk, sets)) {
            Ok(updated) => crate::request::BatchResult::DeleteExisted(updated),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::RowUnset {
            ref db,
            ref table,
            ref pk,
            ref cols,
        } => match block_on_io(e.row_unset(db, table, pk, cols)) {
            Ok(changed) => crate::request::BatchResult::Integer(changed),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::RowSetNx {
            ref db,
            ref table,
            ref pk,
            col,
            ref val,
        } => match block_on_io(e.row_set_nx(db, table, pk, col, val.clone())) {
            Ok(set) => crate::request::BatchResult::Integer(i64::from(set)),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::RowPatchUpsert {
            ref db,
            ref table,
            ref pk,
            ref sets,
            ref insert_values,
        } => match block_on_io(e.row_patch_upsert(db, table, pk, sets, insert_values)) {
            Ok(added) => crate::request::BatchResult::Integer(added),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::RowIncr {
            ref db,
            ref table,
            ref pk,
            col,
            delta,
        } => match block_on_io(e.row_incr(db, table, pk, col, delta)) {
            Ok(storage::row::ColValue::I64(v)) => crate::request::BatchResult::Integer(v),
            Ok(storage::row::ColValue::F64(v)) => crate::request::BatchResult::Double(v),
            Ok(_) => crate::request::BatchResult::Error(
                "row increment returned non-numeric value".into(),
            ),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in task_rows"),
    }
}
