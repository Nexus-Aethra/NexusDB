// BatchOp 执行子模块：task_zset.
use crate::exec_cmds::*;
use crate::manager::block_on_io;

pub(super) fn matches(op: &crate::request::BatchOp) -> bool {
    matches!(
        op,
        crate::request::BatchOp::ZAdd { .. }
            | crate::request::BatchOp::ZRem { .. }
            | crate::request::BatchOp::ZScore { .. }
            | crate::request::BatchOp::ZCard { .. }
            | crate::request::BatchOp::ZIncrBy { .. }
            | crate::request::BatchOp::ZRange { .. }
            | crate::request::BatchOp::ZRangeByScore { .. }
            | crate::request::BatchOp::ZRank { .. }
            | crate::request::BatchOp::ZCount { .. }
            | crate::request::BatchOp::ZMScore { .. }
            | crate::request::BatchOp::ZPop { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vectors: &mut crate::vector_manager::VectorIndexManager,
    op: crate::request::BatchOp,
) -> crate::request::BatchResult {
    match op {
        // ⭐ Phase Z: ZSet ops
        crate::request::BatchOp::ZAdd {
            ref db,
            ref table,
            ref key,
            ref pairs,
        } => match block_on_io(e.zset_add(db, table, key, pairs)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZRem {
            ref db,
            ref table,
            ref key,
            ref members,
        } => match block_on_io(e.zset_rem(db, table, key, members)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZScore {
            ref db,
            ref table,
            ref key,
            ref member,
        } => match block_on_io(e.zset_score(db, table, key, member)) {
            Ok(s) => crate::request::BatchResult::OptMember(s.map(fmt_score)),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZCard {
            ref db,
            ref table,
            ref key,
        } => match block_on_io(e.zset_card(db, table, key)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZIncrBy {
            ref db,
            ref table,
            ref key,
            delta,
            ref member,
        } => match block_on_io(e.zset_incr(db, table, key, delta, member)) {
            Ok(s) => crate::request::BatchResult::Double(s),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZRange {
            ref db,
            ref table,
            ref key,
            start,
            end,
            rev,
            withscores,
        } => match block_on_io(e.zset_range(db, table, key, start, end, rev)) {
            Ok(rows) => crate::request::BatchResult::Members(zrows_to_members(rows, withscores)),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZRangeByScore {
            ref db,
            ref table,
            ref key,
            min,
            max,
            withscores,
        } => match block_on_io(e.zset_range_by_score(db, table, key, min, max)) {
            Ok(rows) => crate::request::BatchResult::Members(zrows_to_members(rows, withscores)),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZRank {
            ref db,
            ref table,
            ref key,
            ref member,
            rev,
        } => match block_on_io(e.zset_rank(db, table, key, member, rev)) {
            Ok(Some(r)) => crate::request::BatchResult::Integer(r),
            Ok(None) => crate::request::BatchResult::OptMember(None),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZCount {
            ref db,
            ref table,
            ref key,
            min,
            max,
        } => match block_on_io(e.zset_range_by_score(db, table, key, min, max)) {
            Ok(rows) => crate::request::BatchResult::Integer(rows.len() as i64),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZMScore {
            ref db,
            ref table,
            ref key,
            ref members,
        } => match block_on_io(e.zset_mscore(db, table, key, members)) {
            Ok(scores) => crate::request::BatchResult::Values(
                scores.into_iter().map(|s| s.map(fmt_score)).collect(),
            ),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::ZPop {
            ref db,
            ref table,
            ref key,
            rev,
            count,
        } => match block_on_io(e.zset_pop(db, table, key, rev, count as usize)) {
            Ok(rows) => crate::request::BatchResult::Members(zrows_to_members(rows, true)),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in task_zset"),
    }
}
