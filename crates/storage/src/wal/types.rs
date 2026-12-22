/// ⭐ P0: sealed 段保留上限 — nowchunks 驻留页阻止删段时, 超过该值强制
/// 一次全量 flush (chunk+meta) 后删段, 避免 WAL 无限增长.
pub const WAL_SEALED_RETAIN_CAP_BYTES: u64 = 128 << 20;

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
#[derive(Debug, PartialEq, Eq)]
pub struct WalRecord {
    pub kind: WalRecordKind,
    pub db: String,
    pub table: String,
    pub pkey: Vec<u8>,
    /// Some = put, None = delete.
    pub value: Option<Vec<u8>>,
    /// Segment data_id / txn id / logical seq.
    pub data_id: u64,
    pub txn_id: u64,
    pub seq: u64,
    /// True for an `OP_TXN_COMMIT` decision record.
    pub txn_commit: bool,
}
