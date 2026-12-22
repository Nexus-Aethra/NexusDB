// Batch 请求 BatchOp 执行子模块：batch_zset.
use super::*;

pub(super) fn matches(op: &BatchOp) -> bool {
    matches!(
        op,
        BatchOp::ZAdd { .. }
            | BatchOp::ZRem { .. }
            | BatchOp::ZScore { .. }
            | BatchOp::ZCard { .. }
            | BatchOp::ZIncrBy { .. }
            | BatchOp::ZRange { .. }
            | BatchOp::ZRangeByScore { .. }
            | BatchOp::ZRank { .. }
            | BatchOp::ZCount { .. }
            | BatchOp::ZMScore { .. }
            | BatchOp::ZPop { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    match op {
        BatchOp::ZAdd {
            db,
            table,
            key,
            pairs,
        } => match block_on_io(e.zset_add(&db, &table, &key, &pairs)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZRem {
            db,
            table,
            key,
            members,
        } => match block_on_io(e.zset_rem(&db, &table, &key, &members)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZScore {
            db,
            table,
            key,
            member,
        } => match block_on_io(e.zset_score(&db, &table, &key, &member)) {
            Ok(s) => BatchResult::OptMember(s.map(fmt_score)),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZCard { db, table, key } => match block_on_io(e.zset_card(&db, &table, &key)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZIncrBy {
            db,
            table,
            key,
            delta,
            member,
        } => match block_on_io(e.zset_incr(&db, &table, &key, delta, &member)) {
            Ok(s) => BatchResult::Double(s),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZRange {
            db,
            table,
            key,
            start,
            end,
            rev,
            withscores,
        } => match block_on_io(e.zset_range(&db, &table, &key, start, end, rev)) {
            Ok(rows) => BatchResult::Members(zrows_to_members(rows, withscores)),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZRangeByScore {
            db,
            table,
            key,
            min,
            max,
            withscores,
        } => match block_on_io(e.zset_range_by_score(&db, &table, &key, min, max)) {
            Ok(rows) => BatchResult::Members(zrows_to_members(rows, withscores)),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZRank {
            db,
            table,
            key,
            member,
            rev,
        } => match block_on_io(e.zset_rank(&db, &table, &key, &member, rev)) {
            Ok(Some(r)) => BatchResult::Integer(r),
            Ok(None) => BatchResult::OptMember(None),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZCount {
            db,
            table,
            key,
            min,
            max,
        } => match block_on_io(e.zset_range_by_score(&db, &table, &key, min, max)) {
            Ok(rows) => BatchResult::Integer(rows.len() as i64),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZMScore {
            db,
            table,
            key,
            members,
        } => match block_on_io(e.zset_mscore(&db, &table, &key, &members)) {
            Ok(scores) => {
                BatchResult::Values(scores.into_iter().map(|s| s.map(fmt_score)).collect())
            }
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::ZPop {
            db,
            table,
            key,
            rev,
            count,
        } => match block_on_io(e.zset_pop(&db, &table, &key, rev, count as usize)) {
            Ok(rows) => BatchResult::Members(zrows_to_members(rows, true)),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in batch_zset"),
    }
}
