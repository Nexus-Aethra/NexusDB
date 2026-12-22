//! ShardRequest / ShardResponse enum: 跨线程消息.
//!
//! ## 2PC 协议 (T14)
//!
//! 跨 shard 元数据操作 (create_db / create_table) 走两阶段提交:
//!
//! ```text
//! Coordinator                              Shard N
//!    │─── Prepare{op, txn_id} ──────────────→│
//!    │←────────── Ack/Err ───────────────────│
//!    │  (所有 shard ack → Commit)
//!    │  (任一 shard err → Abort)
//!    │─── Commit{op, txn_id} ───────────────→│
//!    │←────────── CommitOk ──────────────────│
//!    │  或
//!    │─── Abort{op, txn_id} ────────────────→│
//!    │←────────── AbortOk ───────────────────│
//! ```
//!
//! **Prepare 语义**: 尝试执行操作 (create_db / create_table).
//! 成功后操作已落盘, 但标记为 "pending" (可见性由 Commit 控制).
//! **Commit 语义**: 将 pending 操作标记为已提交 (可见).
//! **Abort 语义**: 回滚 Prepare 阶段的操作 (drop_db / drop_table).
//!
//! **MVP 简化**: Prepare 直接执行操作 (不区分 pending/committed),
//! Commit 是 no-op, Abort 执行 reverse op. 这仍然提供 all-or-nothing 保证:
//! - 全部 Prepare 成功 → Commit (no-op, 操作已生效)
//! - 任一 Prepare 失败 → Abort 所有已成功的 shard (回滚)
//!
//! ## T15 async API
//!
//! `reply: ReplySender` 替代原来的 `SyncSender<ShardResponse>`.
//! 调用方拿到 `PendingReply::new() -> (ReplySender, ReplyFuture)`,
//! 把 `ReplySender` 塞进 `ShardRequest` 发给 shard, 持有 `ReplyFuture` 等.
//! shard 端 `reply.send(...)` 会自动 wake 调用方.
//!
//! ## T19 async network stack
//!
//! 每个 Put/Get/Delete 加 `req_id: u64` 字段 (默认 0 表示"网络层未启用,
//! 走 channel reply"). 当 `req_id > 0` 且 `ShardManager` 启用了 `reply_bus`
//! 时, shard 端会**同时**写入 reply_bus (用于 worker 异步路由), 原有
//! `reply.send(...)` 仍然调用, 但**不阻塞**任何线程.

mod batch_op;
mod batch_op_impl;
mod result;
mod shard_request;

/// Shard ID = `[0, num_shards)`.
pub type ShardId = usize;

/// 全局唯一事务 ID (单调递增).
pub type TxnId = u64;

/// ⭐ 热路径 db/table 共享字符串类型 (保持 BatchOp 字段紧凑且 API 不变).
pub type OpStr = std::sync::Arc<str>;

/// ⭐ F67 (JOIN): 下推索引提示 re-export.
pub use storage::sql_rows::{IndexHint, KeySetHint, PredOp, ScanPred};

/// ⭐ value type tag: 与 network::value_codec 单源共享 (定义在 value_num).
/// 协议门面写入的 stored value = `[tag][payload]`. shard 端 RMW 需剥/加 tag.
pub use crate::value_num::TAG_RAW as VALUE_TAG_RAW;

pub use batch_op::BatchOp;
pub use result::{
    BatchResult, CatalogTable, RangeBound, ReadCheck, ShardErrorKind, ShardReply, ShardResponse,
    ShardTask, TaskResult,
};
pub use shard_request::ShardRequest;

// =====================================================================
// 单元测试
// =====================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_error_kind_from_storage() {
        let err = std::io::Error::other("DbNotFound");
        let kind = ShardErrorKind::from_storage_display(&err);
        assert!(matches!(kind, ShardErrorKind::DbNotFound));
    }
}
