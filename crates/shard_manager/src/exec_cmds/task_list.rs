// BatchOp 执行子模块：task_list.
use crate::exec_cmds::*;
use crate::manager::block_on_io;

pub(super) fn matches(op: &crate::request::BatchOp) -> bool {
    matches!(
        op,
        crate::request::BatchOp::LPush { .. }
            | crate::request::BatchOp::LPop { .. }
            | crate::request::BatchOp::LLen { .. }
            | crate::request::BatchOp::LRange { .. }
            | crate::request::BatchOp::LIndex { .. }
            | crate::request::BatchOp::LSet { .. }
            | crate::request::BatchOp::LRem { .. }
            | crate::request::BatchOp::LTrim { .. }
            | crate::request::BatchOp::LPos { .. }
            | crate::request::BatchOp::LInsert { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vectors: &mut crate::vector_manager::VectorIndexManager,
    op: crate::request::BatchOp,
) -> crate::request::BatchResult {
    match op {
        // ⭐ Phase L: List ops
        crate::request::BatchOp::LPush {
            ref db,
            ref table,
            ref key,
            ref values,
            left,
        } => match block_on_io(e.list_push(db, table, key, values, left)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::LPop {
            ref db,
            ref table,
            ref key,
            left,
            count,
        } => exec_lpop(e, db, table, key, left, count as usize),
        crate::request::BatchOp::LLen {
            ref db,
            ref table,
            ref key,
        } => match block_on_io(e.list_len(db, table, key)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::LRange {
            ref db,
            ref table,
            ref key,
            start,
            end,
        } => exec_lrange(e, db, table, key, start, end),
        crate::request::BatchOp::LIndex {
            ref db,
            ref table,
            ref key,
            idx,
        } => match block_on_io(e.list_index(db, table, key, idx)) {
            Ok(v) => crate::request::BatchResult::GetValue(v),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::LSet {
            ref db,
            ref table,
            ref key,
            idx,
            ref val,
        } => exec_lset(e, db, table, key, idx, val),
        crate::request::BatchOp::LRem {
            ref db,
            ref table,
            ref key,
            count,
            ref val,
        } => match block_on_io(e.list_rem(db, table, key, count, val)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::LTrim {
            ref db,
            ref table,
            ref key,
            start,
            stop,
        } => match block_on_io(e.list_trim(db, table, key, start, stop)) {
            Ok(()) => crate::request::BatchResult::Integer(1),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::LPos {
            ref db,
            ref table,
            ref key,
            ref val,
            rank,
            count,
        } => exec_lpos(e, db, table, key, val, rank, count),
        crate::request::BatchOp::LInsert {
            ref db,
            ref table,
            ref key,
            before,
            ref pivot,
            ref val,
        } => match block_on_io(e.list_insert(db, table, key, before, pivot, val)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in task_list"),
    }
}
