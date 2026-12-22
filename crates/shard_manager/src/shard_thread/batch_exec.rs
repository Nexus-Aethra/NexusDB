// Batch 请求 BatchOp 执行入口（按变体族分发）。
use super::*;

pub(crate) fn exec_batch_op(
    e: &mut storage::StorageEngine,
    vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    if batch_meta::matches(&op) {
        return batch_meta::dispatch(e, vector_indices, op);
    }
    if batch_delegate::matches(&op) {
        return batch_delegate::dispatch(e, vector_indices, op);
    }
    if batch_kv::matches(&op) {
        return batch_kv::dispatch(e, vector_indices, op);
    }
    if batch_hash::matches(&op) {
        return batch_hash::dispatch(e, vector_indices, op);
    }
    if batch_set::matches(&op) {
        return batch_set::dispatch(e, vector_indices, op);
    }
    if batch_list::matches(&op) {
        return batch_list::dispatch(e, vector_indices, op);
    }
    if batch_zset::matches(&op) {
        return batch_zset::dispatch(e, vector_indices, op);
    }
    if batch_rows::matches(&op) {
        return batch_rows::dispatch(e, vector_indices, op);
    }
    if batch_misc::matches(&op) {
        return batch_misc::dispatch(e, vector_indices, op);
    }
    unreachable!("unhandled BatchOp")
}
