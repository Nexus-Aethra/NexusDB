// BatchOp 执行子模块：task_set.
use crate::exec_cmds::*;
use crate::manager::block_on_io;

pub(super) fn matches(op: &crate::request::BatchOp) -> bool {
    matches!(
        op,
        crate::request::BatchOp::SAdd { .. }
            | crate::request::BatchOp::SRem { .. }
            | crate::request::BatchOp::SIsMember { .. }
            | crate::request::BatchOp::SCard { .. }
            | crate::request::BatchOp::SMembers { .. }
            | crate::request::BatchOp::SPop { .. }
            | crate::request::BatchOp::SRandMember { .. }
            | crate::request::BatchOp::SMisMember { .. }
            | crate::request::BatchOp::SPopN { .. }
            | crate::request::BatchOp::SRandCount { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    _vectors: &mut crate::vector_manager::VectorIndexManager,
    op: crate::request::BatchOp,
) -> crate::request::BatchResult {
    match op {
        // ⭐ Phase Set: Set ops
        crate::request::BatchOp::SAdd {
            ref db,
            ref table,
            ref key,
            ref members,
        } => match block_on_io(e.set_add(db, table, key, members)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::SRem {
            ref db,
            ref table,
            ref key,
            ref members,
        } => match block_on_io(e.set_rem(db, table, key, members)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::SIsMember {
            ref db,
            ref table,
            ref key,
            ref member,
        } => match block_on_io(e.set_is_member(db, table, key, member)) {
            Ok(b) => crate::request::BatchResult::Integer(i64::from(b)),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::SCard {
            ref db,
            ref table,
            ref key,
        } => match block_on_io(e.set_card(db, table, key)) {
            Ok(n) => crate::request::BatchResult::Integer(n),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::SMembers {
            ref db,
            ref table,
            ref key,
        } => match block_on_io(e.set_members(db, table, key)) {
            Ok(ms) => crate::request::BatchResult::Members(ms),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::SPop {
            ref db,
            ref table,
            ref key,
        } => exec_spop(e, db, table, key),
        crate::request::BatchOp::SRandMember {
            ref db,
            ref table,
            ref key,
        } => match block_on_io(e.set_pick_one(db, table, key)) {
            Ok(m) => crate::request::BatchResult::Members(m.into_iter().collect()),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::SMisMember {
            ref db,
            ref table,
            ref key,
            ref members,
        } => match block_on_io(e.set_mismember(db, table, key, members)) {
            Ok(bs) => crate::request::BatchResult::IntList(bs.into_iter().map(i64::from).collect()),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::SPopN {
            ref db,
            ref table,
            ref key,
            count,
        } => match block_on_io(e.set_pop_n(db, table, key, count as usize)) {
            Ok(ms) => crate::request::BatchResult::Members(ms),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        crate::request::BatchOp::SRandCount {
            ref db,
            ref table,
            ref key,
            count,
        } => match block_on_io(e.set_rand_n(db, table, key, count as usize)) {
            Ok(ms) => crate::request::BatchResult::Members(ms),
            Err(err) => crate::request::BatchResult::Error(err.to_string()),
        },
        _ => unreachable!("unexpected BatchOp in task_set"),
    }
}
