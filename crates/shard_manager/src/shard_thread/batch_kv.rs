// Batch 请求 BatchOp 执行子模块：batch_kv.
use super::*;

pub(super) fn matches(op: &BatchOp) -> bool {
    matches!(
        op,
        BatchOp::Put { .. }
            | BatchOp::Get { .. }
            | BatchOp::Delete { .. }
            | BatchOp::MultiGet { .. }
            | BatchOp::MultiPut { .. }
            | BatchOp::MultiPutNx { .. }
            | BatchOp::Incr { .. }
            | BatchOp::IncrFloat { .. }
            | BatchOp::Append { .. }
            | BatchOp::SetNx { .. }
            | BatchOp::GetDel { .. }
            | BatchOp::GetSet { .. }
            | BatchOp::SetRange { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    match op {
        BatchOp::Put {
            db,
            table,
            key,
            val,
        } => match block_on_io(e.table_put(&db, &table, &key, &val)) {
            Ok(_) => BatchResult::PutOk,
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::Get { db, table, key } => {
            // ⭐ Phase H: 类型感知 (hash key → WRONGTYPE)
            match block_on_io(e.table_get_typed(&db, &table, &key)) {
                Ok(v) => BatchResult::GetValue(v),
                Err(err) => BatchResult::Error(err.to_string()),
            }
        }
        BatchOp::Delete { db, table, key } => {
            // ⭐ Phase H: 类型感知 (顺带清 hash 全部行/孤儿行)
            match block_on_io(e.key_delete_any(&db, &table, &key)) {
                Ok(b) => BatchResult::DeleteExisted(b),
                Err(err) => BatchResult::Error(err.to_string()),
            }
        }
        BatchOp::MultiGet { db, table, keys } => {
            let refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
            match block_on_io(e.table_get_many(&db, &table, &refs)) {
                Ok(vs) => BatchResult::Values(vs),
                Err(err) => BatchResult::Error(err.to_string()),
            }
        }
        BatchOp::MultiPut { db, table, pairs } => {
            match block_on_io(e.table_put_many(&db, &table, &pairs)) {
                Ok(_) => BatchResult::MultiPutOk,
                Err(err) => BatchResult::Error(err.to_string()),
            }
        }
        BatchOp::MultiPutNx { db, table, pairs } => exec_multiputnx(e, &db, &table, &pairs),
        BatchOp::Incr {
            db,
            table,
            key,
            delta,
        } => exec_incr(e, &db, &table, &key, delta),
        BatchOp::IncrFloat {
            db,
            table,
            key,
            delta,
        } => exec_incr_float(e, &db, &table, &key, delta),
        BatchOp::Append {
            db,
            table,
            key,
            suffix,
        } => exec_append(e, &db, &table, &key, &suffix),
        BatchOp::SetNx {
            db,
            table,
            key,
            val,
        } => exec_setnx(e, &db, &table, &key, &val),
        BatchOp::GetDel { db, table, key } => exec_getdel(e, &db, &table, &key),
        BatchOp::GetSet {
            db,
            table,
            key,
            val,
        } => exec_getset(e, &db, &table, &key, &val),
        BatchOp::SetRange {
            db,
            table,
            key,
            offset,
            data,
        } => exec_setrange(e, &db, &table, &key, offset, &data),
        _ => unreachable!("unexpected BatchOp in batch_kv"),
    }
}
