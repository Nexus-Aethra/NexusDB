// BatchOp 执行子模块：task_hash.
use crate::exec_cmds::*;
use crate::manager::block_on_io;

pub(super) fn matches(op: &crate::request::BatchOp) -> bool {
    matches!(
        op,
        crate::request::BatchOp::HSet { .. }
            | crate::request::BatchOp::HSetNx { .. }
            | crate::request::BatchOp::HGet { .. }
            | crate::request::BatchOp::HMGet { .. }
            | crate::request::BatchOp::HDel { .. }
            | crate::request::BatchOp::HLen { .. }
            | crate::request::BatchOp::HGetAll { .. }
            | crate::request::BatchOp::HIncrBy { .. }
            | crate::request::BatchOp::HIncrByFloat { .. }
            | crate::request::BatchOp::HRandField { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vectors: &mut crate::vector_manager::VectorIndexManager,
    op: crate::request::BatchOp,
) -> crate::request::BatchResult {
    match op {
        // ⭐ Phase H: Hash ops (单 key 单 shard, 无需聚合)
        crate::request::BatchOp::HSet {
            ref db,
            ref table,
            ref key,
            ref pairs,
        } => match block_on_io(e.hash_set(db, table, key, pairs)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::HSetNx {
            ref db,
            ref table,
            ref key,
            ref field,
            ref val,
        } => match block_on_io(e.hash_set_nx(db, table, key, field, val)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::HGet {
            ref db,
            ref table,
            ref key,
            ref field,
        } => match block_on_io(e.hash_get(db, table, key, field)) {
            Ok(v) => crate::request::BatchResult::GetValue(v),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::HMGet {
            ref db,
            ref table,
            ref key,
            ref fields,
        } => match block_on_io(e.hash_get_many(db, table, key, fields)) {
            Ok(vs) => crate::request::BatchResult::Values(vs),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::HDel {
            ref db,
            ref table,
            ref key,
            ref fields,
        } => match block_on_io(e.hash_del(db, table, key, fields)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::HLen {
            ref db,
            ref table,
            ref key,
        } => match block_on_io(e.hash_len(db, table, key)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::HGetAll {
            ref db,
            ref table,
            ref key,
        } => match block_on_io(e.hash_get_all(db, table, key)) {
            Ok(ps) => crate::request::BatchResult::Pairs(ps),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::HIncrBy {
            ref db,
            ref table,
            ref key,
            ref field,
            delta,
        } => exec_hincrby(e, db, table, key, field, delta),
        crate::request::BatchOp::HIncrByFloat {
            ref db,
            ref table,
            ref key,
            ref field,
            delta,
        } => exec_hincrbyfloat(e, db, table, key, field, delta),
        crate::request::BatchOp::HRandField {
            ref db,
            ref table,
            ref key,
            count,
            ..
        } => match block_on_io(e.hash_rand(db, table, key, count as usize)) {
            Ok(ps) => crate::request::BatchResult::Pairs(ps),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in task_hash"),
    }
}
