// BatchOp 单 op 执行入口（按变体族分派）。
use super::{
    task_hash, task_kv, task_list, task_rows, task_set, task_stats, task_unique, task_zset,
};

pub(crate) fn exec_task_op(
    e: &mut storage::StorageEngine,
    vectors: &mut crate::vector_manager::VectorIndexManager,
    op: crate::request::BatchOp,
) -> crate::request::BatchResult {
    if task_kv::matches(&op) {
        return task_kv::dispatch(e, vectors, op);
    }
    if task_stats::matches(&op) {
        return task_stats::dispatch(e, vectors, op);
    }
    if task_unique::matches(&op) {
        return task_unique::dispatch(e, vectors, op);
    }
    if task_rows::matches(&op) {
        return task_rows::dispatch(e, vectors, op);
    }
    if task_hash::matches(&op) {
        return task_hash::dispatch(e, vectors, op);
    }
    if task_set::matches(&op) {
        return task_set::dispatch(e, vectors, op);
    }
    if task_list::matches(&op) {
        return task_list::dispatch(e, vectors, op);
    }
    if task_zset::matches(&op) {
        return task_zset::dispatch(e, vectors, op);
    }
    unreachable!("unhandled BatchOp")
}
