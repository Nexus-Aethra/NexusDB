// BatchOp 执行子模块：task_unique.
use crate::manager::block_on_io;

pub(super) fn matches(op: &crate::request::BatchOp) -> bool {
    matches!(
        op,
        crate::request::BatchOp::ReserveUnique { .. }
            | crate::request::BatchOp::StealUnique { .. }
            | crate::request::BatchOp::ConfirmUnique { .. }
            | crate::request::BatchOp::ReleaseUnique { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vectors: &mut crate::vector_manager::VectorIndexManager,
    op: crate::request::BatchOp,
) -> crate::request::BatchResult {
    match op {
        // ⭐ F65: 全局 UNIQUE 占坑原语 (email-shard 单线程原子)
        crate::request::BatchOp::ReserveUnique {
            db,
            table,
            iid,
            enc_val,
            pk,
            txn_id,
        } => match block_on_io(e.unique_reserve(&db, &table, iid, &enc_val, &pk, txn_id)) {
            Ok(None) => crate::request::BatchResult::ReserveOk,
            Ok(Some((state, holder_txn, holder_pk))) => {
                crate::request::BatchResult::ReserveConflict {
                    state,
                    holder_txn,
                    holder_pk,
                }
            }
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::StealUnique {
            db,
            table,
            iid,
            enc_val,
            pk,
            txn_id,
        } => match block_on_io(e.unique_steal(&db, &table, iid, &enc_val, &pk, txn_id)) {
            Ok(()) => crate::request::BatchResult::ReserveOk,
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ConfirmUnique {
            db,
            table,
            iid,
            enc_val,
            pk,
            txn_id,
        } => match block_on_io(e.unique_confirm(&db, &table, iid, &enc_val, &pk, txn_id)) {
            Ok(()) => crate::request::BatchResult::PutOk,
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ReleaseUnique {
            db,
            table,
            iid,
            enc_val,
            txn_id,
        } => match block_on_io(e.unique_release(&db, &table, iid, &enc_val, txn_id)) {
            Ok(()) => crate::request::BatchResult::PutOk,
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in task_unique"),
    }
}
