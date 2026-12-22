// BatchOp 执行子模块：task_kv.
use crate::exec_cmds::*;
use crate::manager::block_on_io;
use crate::vector_index::IndexSearchRequest;

pub(super) fn matches(op: &crate::request::BatchOp) -> bool {
    matches!(
        op,
        crate::request::BatchOp::Put { .. }
            | crate::request::BatchOp::Get { .. }
            | crate::request::BatchOp::Delete { .. }
            | crate::request::BatchOp::PutVec { .. }
            | crate::request::BatchOp::GetVec { .. }
            | crate::request::BatchOp::VecSearch { .. }
            | crate::request::BatchOp::DeleteVec { .. }
            | crate::request::BatchOp::MultiGet { .. }
            | crate::request::BatchOp::MultiPut { .. }
            | crate::request::BatchOp::MultiPutNx { .. }
            | crate::request::BatchOp::Incr { .. }
            | crate::request::BatchOp::IncrFloat { .. }
            | crate::request::BatchOp::Append { .. }
            | crate::request::BatchOp::SetNx { .. }
            | crate::request::BatchOp::GetDel { .. }
            | crate::request::BatchOp::GetSet { .. }
            | crate::request::BatchOp::SetRange { .. }
            | crate::request::BatchOp::SetBit { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    vectors: &mut crate::vector_manager::VectorIndexManager,
    op: crate::request::BatchOp,
) -> crate::request::BatchResult {
    match op {
        crate::request::BatchOp::Put {
            ref db,
            ref table,
            ref key,
            ref val,
        } => match block_on_io(e.table_put(db, table, key, val)) {
            Ok(_) => crate::request::BatchResult::PutOk,
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::Get {
            ref db,
            ref table,
            ref key,
        } => {
            // ⭐ Phase H: 类型感知 (hash key → WRONGTYPE)
            match block_on_io(e.table_get_typed(db, table, key)) {
                Ok(v) => crate::request::BatchResult::GetValue(v),
                Err(err) => crate::request::BatchResult::Error(err.to_string()),
            }
        }
        crate::request::BatchOp::Delete {
            ref db,
            ref table,
            ref key,
        } => {
            // ⭐ Phase H: 类型感知 (顺带清 hash 全部行/孤儿行)
            match block_on_io(e.key_delete_any(db, table, key)) {
                Ok(b) => crate::request::BatchResult::DeleteExisted(b),
                Err(err) => crate::request::BatchResult::Error(err.to_string()),
            }
        }
        crate::request::BatchOp::PutVec {
            ref db,
            ref table,
            ref scope,
            ref key,
            ref val,
        } => match vectors.put(e, db, table, scope, key, val) {
            Ok(vector_ref) => crate::request::BatchResult::PutVecOk(vector_ref),
            Err(error) => vector_error(error),
        },
        crate::request::BatchOp::GetVec {
            ref db,
            ref table,
            ref scope,
            ref key,
        } => match vectors.get(e, db, table, scope, key) {
            Ok(value) => crate::request::BatchResult::GetVecValue(value),
            Err(error) => vector_error(error),
        },
        crate::request::BatchOp::VecSearch {
            ref db,
            ref table,
            ref scope,
            ref query,
            metric,
            k,
            ..
        } => {
            let request = IndexSearchRequest::new(scope.clone(), query.clone(), metric, k);
            match vectors.search(e, db, table, &request) {
                Ok(candidates) => crate::request::BatchResult::VecSearchResults(candidates),
                Err(error) => vector_error(error),
            }
        }
        crate::request::BatchOp::DeleteVec {
            ref db,
            ref table,
            ref scope,
            ref key,
        } => match vectors.delete(e, db, table, scope, key) {
            Ok(existed) => crate::request::BatchResult::DeleteExisted(existed),
            Err(error) => vector_error(error),
        },
        // ⭐ MGET/MSET 分片: shard 内 LeafGuide 区间复用批量执行
        crate::request::BatchOp::MultiGet {
            ref db,
            ref table,
            ref keys,
        } => {
            let refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
            match block_on_io(e.table_get_many(db, table, &refs)) {
                Ok(vs) => crate::request::BatchResult::Values(vs),
                Err(err) => crate::request::BatchResult::Error(err.to_string()),
            }
        }
        crate::request::BatchOp::MultiPut {
            ref db,
            ref table,
            ref pairs,
        } => match block_on_io(e.table_put_many(db, table, pairs)) {
            Ok(_) => crate::request::BatchResult::MultiPutOk,
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::MultiPutNx {
            ref db,
            ref table,
            ref pairs,
        } => exec_multiputnx(e, db, table, pairs),
        // ⭐ String RMW (shard 单线程内天然原子)
        crate::request::BatchOp::Incr {
            ref db,
            ref table,
            ref key,
            delta,
        } => exec_incr(e, db, table, key, delta),
        crate::request::BatchOp::IncrFloat {
            ref db,
            ref table,
            ref key,
            delta,
        } => exec_incr_float(e, db, table, key, delta),
        crate::request::BatchOp::Append {
            ref db,
            ref table,
            ref key,
            ref suffix,
        } => exec_append(e, db, table, key, suffix),
        crate::request::BatchOp::SetNx {
            ref db,
            ref table,
            ref key,
            ref val,
        } => exec_setnx(e, db, table, key, val),
        crate::request::BatchOp::GetDel {
            ref db,
            ref table,
            ref key,
        } => exec_getdel(e, db, table, key),
        crate::request::BatchOp::GetSet {
            ref db,
            ref table,
            ref key,
            ref val,
        } => exec_getset(e, db, table, key, val),
        crate::request::BatchOp::SetRange {
            ref db,
            ref table,
            ref key,
            offset,
            ref data,
        } => exec_setrange(e, db, table, key, offset, data),
        crate::request::BatchOp::SetBit {
            ref db,
            ref table,
            ref key,
            offset,
            bit,
        } => exec_setbit(e, db, table, key, offset, bit),
        _ => unreachable!("unexpected BatchOp in task_kv"),
    }
}
