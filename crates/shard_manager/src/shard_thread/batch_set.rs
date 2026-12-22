// Batch 请求 BatchOp 执行子模块：batch_set.
use super::*;

pub(super) fn matches(op: &BatchOp) -> bool {
    matches!(
        op,
        BatchOp::SAdd { .. }
            | BatchOp::SRem { .. }
            | BatchOp::SIsMember { .. }
            | BatchOp::SCard { .. }
            | BatchOp::SMembers { .. }
            | BatchOp::SPop { .. }
            | BatchOp::SRandMember { .. }
            | BatchOp::SMisMember { .. }
            | BatchOp::SPopN { .. }
            | BatchOp::SRandCount { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    match op {
        BatchOp::SAdd {
            db,
            table,
            key,
            members,
        } => match block_on_io(e.set_add(&db, &table, &key, &members)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::SRem {
            db,
            table,
            key,
            members,
        } => match block_on_io(e.set_rem(&db, &table, &key, &members)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::SIsMember {
            db,
            table,
            key,
            member,
        } => match block_on_io(e.set_is_member(&db, &table, &key, &member)) {
            Ok(b) => BatchResult::Integer(i64::from(b)),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::SCard { db, table, key } => match block_on_io(e.set_card(&db, &table, &key)) {
            Ok(n) => BatchResult::Integer(n),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::SMembers { db, table, key } => {
            match block_on_io(e.set_members(&db, &table, &key)) {
                Ok(ms) => BatchResult::Members(ms),
                Err(err) => BatchResult::Error(err.to_string()),
            }
        }
        BatchOp::SPop { db, table, key } => exec_spop(e, &db, &table, &key),
        BatchOp::SRandMember { db, table, key } => {
            match block_on_io(e.set_pick_one(&db, &table, &key)) {
                Ok(m) => BatchResult::Members(m.into_iter().collect()),
                Err(err) => BatchResult::Error(err.to_string()),
            }
        }
        BatchOp::SMisMember {
            db,
            table,
            key,
            members,
        } => match block_on_io(e.set_mismember(&db, &table, &key, &members)) {
            Ok(bs) => BatchResult::IntList(bs.into_iter().map(i64::from).collect()),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::SPopN {
            db,
            table,
            key,
            count,
        } => match block_on_io(e.set_pop_n(&db, &table, &key, count as usize)) {
            Ok(ms) => BatchResult::Members(ms),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        BatchOp::SRandCount {
            db,
            table,
            key,
            count,
        } => match block_on_io(e.set_rand_n(&db, &table, &key, count as usize)) {
            Ok(ms) => BatchResult::Members(ms),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in batch_set"),
    }
}
