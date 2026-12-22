// Batch 请求 BatchOp 执行子模块：batch_list.
use super::*;

pub(super) fn matches(op: &BatchOp) -> bool {
    matches!(
        op,
        BatchOp::LPush { .. }
            | BatchOp::LPop { .. }
            | BatchOp::LLen { .. }
            | BatchOp::LRange { .. }
            | BatchOp::LIndex { .. }
            | BatchOp::LSet { .. }
            | BatchOp::LRem { .. }
            | BatchOp::LTrim { .. }
            | BatchOp::LPos { .. }
            | BatchOp::LInsert { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    match op {
        BatchOp::LPush {
            db,
            table,
            key,
            values,
            left,
        } => match block_on_io(e.list_push(&db, &table, &key, &values, left)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::LPop {
            db,
            table,
            key,
            left,
            count,
        } => exec_lpop(e, &db, &table, &key, left, count as usize),
        BatchOp::LLen { db, table, key } => match block_on_io(e.list_len(&db, &table, &key)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::LRange {
            db,
            table,
            key,
            start,
            end,
        } => exec_lrange(e, &db, &table, &key, start, end),
        BatchOp::LIndex {
            db,
            table,
            key,
            idx,
        } => match block_on_io(e.list_index(&db, &table, &key, idx)) {
            Ok(v) => BatchResult::GetValue(v),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::LSet {
            db,
            table,
            key,
            idx,
            val,
        } => exec_lset(e, &db, &table, &key, idx, &val),
        BatchOp::LRem {
            db,
            table,
            key,
            count,
            val,
        } => match block_on_io(e.list_rem(&db, &table, &key, count, &val)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::LTrim {
            db,
            table,
            key,
            start,
            stop,
        } => match block_on_io(e.list_trim(&db, &table, &key, start, stop)) {
            Ok(()) => BatchResult::Integer(1),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::LPos {
            db,
            table,
            key,
            val,
            rank,
            count,
        } => exec_lpos(e, &db, &table, &key, &val, rank, count),
        BatchOp::LInsert {
            db,
            table,
            key,
            before,
            pivot,
            val,
        } => match block_on_io(e.list_insert(&db, &table, &key, before, &pivot, &val)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in batch_list"),
    }
}
