// Shard 结果/任务/回复类型（从 request.rs 拆出）。
use crate::vector_index::{Candidate, VectorRef};

use super::BatchOp;

/// ⭐ v2 (F62): OCC 读集验证项 — SERIALIZABLE 事务内读过的 (db, table, pk)
/// 及当时行字节的 crc32 指纹 (None = 读时不存在). commit 时 shard 端重读
/// 比对 — 变了即 serialization failure (40001/1213), 整批拒.
#[derive(Debug, Clone)]
pub struct ReadCheck {
    pub db: String,
    pub table: String,
    pub pk: Vec<u8>,
    pub fp: Option<u32>,
}

/// ⭐ M3-5 (CBO): 索引列 (min, max) 字节边界 (None = 该列无值, 不参与直方图).
pub type RangeBound = (Option<Vec<u8>>, Option<Vec<u8>>);

/// One table entry in a catalog snapshot (schema + storage metadata).
#[derive(Debug, Clone, PartialEq)]
pub struct CatalogTable {
    pub table: String,
    pub schema: Vec<u8>,
    pub format: storage::TableFormat,
    pub page_size: u16,
}

/// 单个 batch 操作的结果.
///
/// (无 Eq: `Double(f64)` 浮点无全序等值; 测试用 PartialEq 断言足够.)
#[derive(Debug, Clone, PartialEq)]
pub enum BatchResult {
    PutOk,
    GetValue(Option<Vec<u8>>),
    DeleteExisted(bool),
    /// Canonical vector upsert returned the published ref.
    PutVecOk(VectorRef),
    /// Canonical vector point read (raw codec payload, no TAG_VEC prefix).
    GetVecValue(Option<Vec<u8>>),
    /// Exact flat-search hits with identity and distance/score.
    VecSearchResults(Vec<Candidate>),
    /// Search epoch changed on both allowed attempts.
    Stale {
        start_epoch: u64,
        end_epoch: u64,
    },
    /// ⭐ MultiGet 结果 (与请求 keys 同序).
    Values(Vec<Option<Vec<u8>>>),
    /// ⭐ MultiPut 全部成功.
    MultiPutOk,
    /// ⭐ 推理地基 P1: 单个 shard 的提交代际.
    CommitEpochValue(u64),
    /// ⭐ 整数结果 (INCR 新值 / APPEND 新长度 / SETNX 0|1).
    Integer(i64),
    /// ⭐ 浮点结果 (INCRBYFLOAT 新值; worker 渲染为 bulk string).
    Double(f64),
    /// ⭐ Phase H: HGETALL 结果 — (field, stored value) 对.
    Pairs(Vec<(Vec<u8>, Vec<u8>)>),
    /// ⭐ Phase Set: 成员列表 (裸字节, 不经 tag 渲染).
    Members(Vec<Vec<u8>>),
    /// ⭐ Phase Z: nil 可表达的可选成员 (ZSCORE None=nil, ZRANK None=nil).
    OptMember(Option<Vec<u8>>),
    /// ⭐ C1: 整数列表 (SMISMEMBER → *N 个 :0/:1).
    IntList(Vec<i64>),
    /// ⭐ Q5: 索引扫描结果 `(索引原值, pk, row_bytes)` — 单 shard 内按
    /// (val, pk) 升序; 跨 shard 归并直接按同键排序即全局序.
    /// `with_rows = false` 时 row_bytes 为空 (覆盖索引).
    Rows(Vec<(Vec<u8>, Vec<u8>, Vec<u8>)>),
    /// ⭐ 事务 v1 (F61): TxnApply 完成 (应用的 op 数).
    TxnApplied(u64),
    /// ⭐ F65: 占坑成功 (写入 PENDING 或幂等重入).
    ReserveOk,
    /// ⭐ F65: 占坑冲突 — 现有坑 (state 1=PENDING/2=COMMITTED, 持有者 txn/pk).
    ReserveConflict {
        state: u8,
        holder_txn: u64,
        holder_pk: Vec<u8>,
    },
    /// ⭐ F66: catalog 快照 — 每表含 schema 与存储格式/页大小元数据.
    Catalog(Vec<CatalogTable>),
    /// Segment store 观测快照 (per shard, per db).
    SegmentStats(Vec<storage::SegmentStoreStats>),
    /// ⭐ F67 (JOIN): ScanFiltered 结果 — 只含投影列值的行 (省带宽, worker 免 decode).
    ProjRows(Vec<Vec<storage::row::ColValue>>),
    /// ⭐ M3-2 (CBO): 表近似行数估计 (EstimateRowCount 响应).
    RowCount(u64),
    /// ⭐ M3-4 (CBO): 索引列 distinct 计数 (EstimateDistinct 响应, 与 cols 同序).
    DistinctCounts(Vec<u64>),
    /// ⭐ M3-5 (CBO): 索引列 (min, max) 有序字节 (EstimateRanges 响应, 与 iids 同序).
    RangeBounds(Vec<RangeBound>),
    /// ⭐ Phase Scan: 仅 user keys (无 type tag, 直接是 application bytes, 升序).
    Keys(Vec<Vec<u8>>),
    /// ⭐ Phase Scan: (user_key, stored_value_with_tag) — tag 由调用方按
    /// `value_num::is_known_tag` 解释; 未知 tag 时首字节非已知 tag, payload 紧随其后.
    KeysWithValues(Vec<(Vec<u8>, Vec<u8>)>),
    Error(String),
}

// =====================================================================
// ⭐ 独立服务架构: ShardTask / TaskResult (Phase 1)
// =====================================================================

/// 网络层 → shard 的任务单元.
/// 由 worker 解析协议后构造, push 到 shard task queue.
#[derive(Debug)]
pub struct ShardTask {
    /// 来源连接 ID (用于回复路由).
    pub conn_id: u64,
    /// 请求 ID (支持 pipeline/多路复用).
    pub req_id: u64,
    /// worker ID (用于确定 reply 回哪个 worker 的 bus).
    pub worker_id: u32,
    /// ⭐ 组号 (MGET/MSET 跨 shard 分组聚合用; 单 op 填 0).
    /// shard 原样回传, worker 据此把 Values 回填到原始索引槽.
    pub group: u32,
    /// 具体操作.
    pub op: BatchOp,
}

/// shard 执行完成后的结果, 写入 TaskReplyBus.
#[derive(Debug, Clone)]
pub struct TaskResult {
    /// 来源连接 ID.
    pub conn_id: u64,
    /// 请求 ID.
    pub req_id: u64,
    /// ⭐ 组号 (ShardTask::group 原样回传).
    pub group: u32,
    /// 执行结果.
    pub result: BatchResult,
}

/// shard 处理完发回的结果.
///
/// `ShardResponse` = `Result<ShardReply, ShardErrorKind>`.
pub type ShardResponse = Result<ShardReply, ShardErrorKind>;

/// 成功的回复: 不同操作返回不同类型, 用 enum 统一.
#[derive(Debug, Clone, PartialEq)]
pub enum ShardReply {
    /// Put 完成 (无返回值).
    PutOk,
    /// Get 返回值.
    GetValue(Option<Vec<u8>>),
    /// Delete 返回是否存在.
    DeleteExisted(bool),
    /// CreateTable 返回 table root vpid.
    CreateTableOk(u64),
    /// CreateDb 完成.
    CreateDbOk,
    /// 2PC Prepare 阶段成功 (操作已准备, 等待 Commit/Abort).
    PrepareOk,
    /// 2PC Commit 阶段成功.
    CommitOk,
    /// 2PC Abort 阶段成功.
    AbortOk,
    /// Shutdown 完成.
    ShutdownOk,
    /// Flush 完成 (所有 dirty data 已落盘).
    FlushOk,
    /// Batch 结果: 与 ops 一一对应.
    BatchResults(Vec<BatchResult>),
    /// ⭐ D2 (分库): (DbId, name) 全表.
    DbList(Vec<(u32, String)>),
    /// ⭐ D2 (分库): (DbId, name, page_size) 全表.
    DbListWithPageSize(Vec<(u32, String, u16)>),
}

/// 错误类型. 暂时简化, 后面按 storage 错误细分.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardErrorKind {
    /// db 不存在.
    DbNotFound,
    /// table 不存在.
    TableNotFound,
    /// Storage 内部错误.
    StorageError(String),
    /// channel 关闭 (sender drop / receiver drop).
    ChannelClosed,
    /// Shard 线程 join 时 panic.
    JoinPanic,
    /// 等待 shard 回复超时 (shard 无响应/丢回复 — 见 reply.rs block_on_v2).
    /// 2026-10-17 (审计新 P1-11): 旧实现无限 park, 调用方永久挂起.
    ReplyTimeout,
}

impl ShardErrorKind {
    pub fn from_storage_display(err: &dyn std::fmt::Display) -> Self {
        let s = format!("{err}");
        if s.contains("DbNotFound") {
            ShardErrorKind::DbNotFound
        } else if s.contains("TableNotFound") {
            ShardErrorKind::TableNotFound
        } else {
            ShardErrorKind::StorageError(s)
        }
    }
}

// =====================================================================
