// Batch 请求 BatchOp 执行子模块：batch_delegate.
use super::*;

pub(super) fn matches(op: &BatchOp) -> bool {
    matches!(
        op,
        BatchOp::ReserveUnique { .. }
            | BatchOp::StealUnique { .. }
            | BatchOp::ConfirmUnique { .. }
            | BatchOp::ReleaseUnique { .. }
            | BatchOp::CatalogDump { .. }
            | BatchOp::SegmentStats { .. }
            | BatchOp::PutVec { .. }
            | BatchOp::GetVec { .. }
            | BatchOp::VecSearch { .. }
            | BatchOp::DeleteVec { .. }
    )
}

pub(super) fn dispatch(
    e: &mut storage::StorageEngine,
    vector_indices: &mut crate::vector_manager::VectorIndexManager,
    op: BatchOp,
) -> BatchResult {
    match op {
        // ⭐ F65: 占坑 op (管理面兼容; 热路径走 ShardTask → exec_task_op)
        op @ (BatchOp::ReserveUnique { .. }
        | BatchOp::StealUnique { .. }
        | BatchOp::ConfirmUnique { .. }
        | BatchOp::ReleaseUnique { .. }
        | BatchOp::CatalogDump { .. }
        | BatchOp::SegmentStats { .. }
        | BatchOp::PutVec { .. }
        | BatchOp::GetVec { .. }
        | BatchOp::VecSearch { .. }
        | BatchOp::DeleteVec { .. }) => exec_task_op(e, vector_indices, op),
        _ => unreachable!("unexpected BatchOp in batch_delegate"),
    }
}
