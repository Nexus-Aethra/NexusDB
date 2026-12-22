// Batch 请求 BatchOp 执行子模块：batch_hash.
use super::*;

pub(super) fn matches(op: &BatchOp) -> bool {
    matches!(
        op,
        BatchOp::HSet { .. }
            | BatchOp::HSetNx { .. }
            | BatchOp::HGet { .. }
            | BatchOp::HMGet { .. }
            | BatchOp::HDel { .. }
            | BatchOp::HLen { .. }
            | BatchOp::HGetAll { .. }
            | BatchOp::HIncrBy { .. }
            | BatchOp::HIncrByFloat { .. }
            | BatchOp::HRandField { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    match op {
        BatchOp::HSet {
            db,
            table,
            key,
            pairs,
        } => match block_on_io(e.hash_set(&db, &table, &key, &pairs)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::HSetNx {
            db,
            table,
            key,
            field,
            val,
        } => match block_on_io(e.hash_set_nx(&db, &table, &key, &field, &val)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::HGet {
            db,
            table,
            key,
            field,
        } => match block_on_io(e.hash_get(&db, &table, &key, &field)) {
            Ok(v) => BatchResult::GetValue(v),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::HMGet {
            db,
            table,
            key,
            fields,
        } => match block_on_io(e.hash_get_many(&db, &table, &key, &fields)) {
            Ok(vs) => BatchResult::Values(vs),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::HDel {
            db,
            table,
            key,
            fields,
        } => match block_on_io(e.hash_del(&db, &table, &key, &fields)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::HLen { db, table, key } => match block_on_io(e.hash_len(&db, &table, &key)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::HGetAll { db, table, key } => {
            match block_on_io(e.hash_get_all(&db, &table, &key)) {
                Ok(ps) => BatchResult::Pairs(ps),
                Err(err) => BatchResult::Error(err.to_string()),
            }
        }
        BatchOp::HIncrBy {
            db,
            table,
            key,
            field,
            delta,
        } => exec_hincrby(e, &db, &table, &key, &field, delta),
        BatchOp::HIncrByFloat {
            db,
            table,
            key,
            field,
            delta,
        } => exec_hincrbyfloat(e, &db, &table, &key, &field, delta),
        BatchOp::HRandField {
            db,
            table,
            key,
            count,
            ..
        } => match block_on_io(e.hash_rand(&db, &table, &key, count as usize)) {
            Ok(ps) => BatchResult::Pairs(ps),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in batch_hash"),
    }
}
