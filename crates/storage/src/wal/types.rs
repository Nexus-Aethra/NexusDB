/// ⭐ P0: sealed 段保留上限 — nowchunks 驻留页阻止删段时, 超过该值强制
/// 一次全量 flush (chunk+meta) 后删段, 避免 WAL 无限增长.
pub const WAL_SEALED_RETAIN_CAP_BYTES: u64 = 128 << 20;

/// 单个 WAL 段的默认大小上限 (逻辑字节数): flush 后达到该值即滚动到新段,
/// 避免单段无限增长拖慢重放/删除.
pub const WAL_SEGMENT_MAX_BYTES: u64 = 32 << 20;

/// WAL 持久化档位.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum WalMode {
    /// 无 WAL (兼容基准, 丢失窗口 = 刷盘周期 10s).
    Off,
    /// 每秒 fsync (默认): 窗口 ~1s, 性能基本无感.
    #[default]
    Periodic,
    /// 每批回复前 fsync + 组提交: crash 零丢失 (用户可选最高级别).
    Strict,
}

impl WalMode {
    /// 配置字符串解析 ("off"/"periodic"/"strict", 大小写不敏感).
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "off" => Some(Self::Off),
            "periodic" | "" => Some(Self::Periodic),
            "strict" => Some(Self::Strict),
            _ => None,
        }
    }
}

/// Logical operation carried by a WAL record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalRecordKind {
    SegmentPut,
    SegmentDelete,
    TxnCommit,
    VectorPut,
    VectorDelete,
}

/// 单条重放记录.
///
/// v3 段内的记录带有递增的 `lsn`；旧 v2 段没有 LSN (固定为 0).
/// 字段按 kind 语义:
/// - `SegmentPut`/`SegmentDelete`: `data_id` = segment handle, `txn_id` =
///   事务号 (0 表示非事务), `seq` = segment 记录序号.
/// - `VectorPut`/`VectorDelete`: `data_id` = vector_id, `txn_id` =
///   generation, `seq` = 该向量表的 `wal_seq`.
/// - `TxnCommit`: `data_id` 为 0, `txn_id` = 待提交事务号.
#[derive(Debug, PartialEq, Eq)]
pub struct WalRecord {
    pub kind: WalRecordKind,
    pub db: String,
    pub table: String,
    pub pkey: Vec<u8>,
    /// Some = put, None = delete.
    pub value: Option<Vec<u8>>,
    /// Segment data_id / vector id / 0 for TxnCommit.
    pub data_id: u64,
    /// Segment txn id / vector generation / TxnCommit txn id.
    pub txn_id: u64,
    /// Segment seq / vector wal_seq / TxnCommit seq.
    pub seq: u64,
    /// True for an `OP_TXN_COMMIT` decision record.
    pub txn_commit: bool,
    /// Monotonic per-shard WAL sequence number (0 for legacy v2 records).
    pub lsn: u64,
}

/// Cumulative per-writer WAL counters for diagnostics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalStats {
    pub bytes_written: u64,
    pub bytes_synced: u64,
    pub sync_count: u64,
    pub segments_rolled: u64,
    pub segments_sealed: u64,
    pub segments_deleted: u64,
    pub seal_failures: u64,
    pub delete_failures: u64,
    pub checkpoint_lsn: u64,
}
