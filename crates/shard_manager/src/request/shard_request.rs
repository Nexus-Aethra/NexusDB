// ShardRequest 跨线程消息枚举（从 request.rs 拆出）。
use crate::reply::ReplySender;

use super::{BatchOp, TxnId};

/// 单条请求: ShardManager 主线程 → shard 线程.
///
/// **T15 更新**: reply 是 `ReplySender` (waker-based), 替代 `SyncSender` 阻塞 reply.
///   这样 ShardManager 异步 API 不会阻塞调用线程 (适合 Tokio/Axum 集成).
pub enum ShardRequest {
    /// 插入 / 更新 KV.
    Put {
        db: String,
        table: String,
        key: Vec<u8>,
        val: Vec<u8>,
        /// 网络层 req_id (默认 0 表示旧行为: 仅 channel reply).
        /// 当 `> 0` 且 `ShardManager::enable_reply_bus` 被调用过,
        /// shard 完成后会同时 push 一份到 reply_bus.
        req_id: u64,
        reply: ReplySender,
    },
    /// 点查.
    Get {
        db: String,
        table: String,
        key: Vec<u8>,
        req_id: u64,
        reply: ReplySender,
    },
    /// 删除.
    Delete {
        db: String,
        table: String,
        key: Vec<u8>,
        req_id: u64,
        reply: ReplySender,
    },
    /// 在本 shard 创建表 (单 shard 操作, 不跨 shard).
    CreateTable {
        db: String,
        table: String,
        reply: ReplySender,
    },
    /// 在本 shard 创建 db (MVP: 单 shard, 未来 T14 改 2PC 跨 shard).
    CreateDb {
        db: String,
        page_size: u16,
        reply: ReplySender,
    },
    /// ⭐ D2 (分库): 读本 shard 的 (DbId, name) 全表 — DbDirView 初始化/刷新用.
    ListDbsWithIds { reply: ReplySender },
    /// ⭐ D2 (分库): 读本 shard 的 (DbId, name, page_size) 全表.
    /// 新增 API, 保留 `ListDbsWithIds` / `DbList` 兼容旧调用方.
    ListDbsWithPageSize { reply: ReplySender },
    /// ⭐ Q5 (SQL 索引): 设置表 schema (序列化字节) — ShardManager 顺序
    /// 广播全 shard (控制面低频, 幂等; 本轮不走 2PC). 回 PutOk.
    SetSchema {
        db: String,
        table: String,
        bytes: Vec<u8>,
        reply: ReplySender,
    },
    // =================================================================
    // ⭐ T14: 2PC 协议消息
    // =================================================================
    /// 2PC Prepare: 准备创建 db (尝试执行, 失败可回滚).
    PrepareCreateDb {
        db: String,
        page_size: u16,
        txn_id: TxnId,
        reply: ReplySender,
    },
    /// 2PC Commit: 确认创建 db (no-op, Prepare 已生效).
    CommitCreateDb {
        db: String,
        txn_id: TxnId,
        reply: ReplySender,
    },
    /// 2PC Abort: 回滚创建 db (drop_db).
    AbortCreateDb {
        db: String,
        txn_id: TxnId,
        reply: ReplySender,
    },

    /// 2PC Prepare: 准备创建表.
    PrepareCreateTable {
        db: String,
        table: String,
        /// 显式页大小 (None = 继承所属 DB 的页大小).
        page_size: Option<u16>,
        /// Some = 创建向量表并固定索引类型；None = segment_v2 表.
        vector_index_type: Option<u8>,
        txn_id: TxnId,
        reply: ReplySender,
    },
    /// 2PC Commit: 确认创建表 (no-op, Prepare 已生效).
    CommitCreateTable {
        db: String,
        table: String,
        txn_id: TxnId,
        reply: ReplySender,
    },
    /// 2PC Abort: 回滚创建表 (drop_table).
    AbortCreateTable {
        db: String,
        table: String,
        txn_id: TxnId,
        reply: ReplySender,
    },

    /// 关闭 shard (Shutting down 流程).
    Shutdown { reply: ReplySender },
    /// ⭐ Flush: 把所有 dirty nowchunks 落盘并插入 chunk_list.
    /// 后置: 所有写入数据 durability = disk, chunk_list 命中.
    Flush { reply: ReplySender },
    /// ⭐ 批量操作: 多个 ops 一次性提交, 一次性回复.
    Batch {
        ops: Vec<BatchOp>,
        req_id: u64,
        reply: ReplySender,
    },
}
