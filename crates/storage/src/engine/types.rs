use std::io;
use std::path::PathBuf;

use crate::pager::Pager;
use crate::registry::DbRegistry;
use crate::segment_table::SegmentBackend;
use crate::types::{DbId, IoBackend, IoBackendConfig};

// ⭐ M3-5 / M3-5b 统计类型别名: (db, table, column_id) 联合 key + (min, max) / 基数 value
type StatsKey = (String, String, u32);
type DistinctCounts = std::collections::HashMap<StatsKey, u64>;
type RangeCounts = std::collections::HashMap<StatsKey, (Vec<u8>, Vec<u8>)>;

// =====================================================================
// OpenOptions
// =====================================================================

/// `StorageEngine::open` 的参数.
#[derive(Clone, Debug)]
pub struct OpenOptions {
    /// ⭐ T12.12 引入: ShardManager 级共享的根目录. 实际 .block 在
    /// `{block_root}/{db_name}/shard_{shard_id}/`. 单 db 单 shard 测试用 `block_root` +
    /// 默认 db ("default") + 默认 shard (0).
    pub block_root: PathBuf,

    /// 直接指定 `.block` 所在目录. 显式设置后优先使用此目录,
    /// 不再拼接 `block_root/{db}/shard_{N}`; 适用于单 db 单 shard 调用方.
    pub block_dir: Option<PathBuf>,

    /// ⭐ T12.12: shard id (per-shard 独立 io_uring). 默认 0 = 单 shard.
    pub shard_id: u32,

    /// ⭐ T12.17: 要打开的 db name. 默认 `"default"`.
    ///
    /// **多 db 模式**: ShardManager 给每个 db 创建一个 engine, 设不同的 db_name
    /// 即可让 engine 绑定到对应 db 的物理路径. 路径格式:
    /// `{block_root}/{db_name}/shard_{shard_id}/`.
    ///
    /// **单 db 模式**: 留 `None` 或设 `"default"`, 行为与之前完全一致.
    /// 不显式传 db_name 时, 用 `DEFAULT_DB_NAME` (= "default").
    ///
    /// 如果设了 `block_dir`, `db_name` 被忽略 (直达目录路径不拼接).
    pub db_name: Option<String>,

    /// 目录不存在时是否自动创建.
    pub create_if_missing: bool,
    /// chunk_list 缓存大小 (chunk 数, 每个 1MB).
    pub chunk_cache_size: usize,
    /// ⭐ T16: IO 后端选择. 默认 `IoBackend::StdFs` (同步 std::fs).
    /// `IoBackend::IoUring` 时自动启动后台 daemon 线程.
    pub io_backend: IoBackend,
    /// ⭐ T18a: 进阶 IO 后端配置 (FD 池 / 注册缓冲区 / SQPOLL / O_DIRECT).
    /// 默认 `IoBackendConfig::default()` (use_fixed_file=true, 其余关闭).
    pub io_config: IoBackendConfig,
    /// ⭐ WAL (F60): 预写日志档位 (Off / Periodic 默认 / Strict).
    /// 段文件在 `{block_root}/shard_{N}.wal.{seq}` (直达目录模式在 block_dir).
    pub wal_mode: crate::wal::WalMode,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            block_root: PathBuf::from("./data"),
            block_dir: None, // 默认走 block_root + 默认 db + 默认 shard
            shard_id: 0,
            db_name: None, // 默认 = "default" (DEFAULT_DB_NAME)
            create_if_missing: true,
            chunk_cache_size: 8,
            io_backend: IoBackend::default(),
            io_config: IoBackendConfig::default(),
            wal_mode: crate::wal::WalMode::default(),
        }
    }
}

// =====================================================================
// StorageError
// =====================================================================

/// StorageEngine 错误类型.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),
    #[error("invalid options: {0}")]
    InvalidOptions(String),
}

// =====================================================================
// StorageEngine
// =====================================================================

/// 单 shard 存储引擎 facade.
///
/// 内部持有 `Pager` (进而持有 MetaCache / ChunkList / Allocator / NowChunks / ChunkWriter)
/// + `DbRegistry` (管理多 db / 多表 catalog).
///
/// `Pager` 已经聚合所有底层组件, 所以 StorageEngine 直接代理到 Pager.
///
/// **⭐ T12.16 多 db 上下文**: `current_db` 字段标记"本 engine 当前的 db" (DbId).
/// 单 db 模式默认 0 (= "default"). 切换 db 用 `use_db(name)` 方法.
/// ShardManager 会为每个 db 创建一个 StorageEngine, 显式设置 `current_db`.
///
/// **⭐ T16**: `_io_runner` 持有 `SchedulerRunner` daemon 线程, 在 IoUring 模式下
/// 保持后台 io_uring 事件循环存活. 用 `_` 前缀表明"不直接使用, 仅防 Drop".
pub struct StorageEngine {
    pub(crate) pager: Pager,
    /// T11: 多 db/多表 catalog 缓存 (write-through 镜像 MetaPage + 各 TableDirectory)
    pub(crate) registry: DbRegistry,
    /// ⭐ T12.16 当前 db 的 `DbId`. 默认 `DEFAULT_DB_ID` (= 0, "default" db).
    /// 用 `use_db(name)` 切换; ShardManager 创建多 engine 时显式 set.
    pub(crate) current_db: DbId,
    /// ⭐ PERF (F49): "表内出现过复合类型" 单调提示 (db → table 集合).
    /// 只增不减 — 用于纯 String 表跳过热路径类型探测 (SET purge / GET-miss
    /// WRONGTYPE); false positive 无害 (仅多一次点查), 开库时由
    /// `rebuild_composite_counts` 从 `[#]` meta 行重建.
    pub(crate) composite_tables:
        std::collections::HashMap<String, std::collections::HashSet<String>>,
    /// ⭐ Q1 (SQL 索引): table schema 常驻镜像 ((db, table) → schema).
    /// write-through: set_schema 先落 `[$]` 行再更新; lazy load (首次 get miss
    /// 时读 `[$]` 行); 无 schema 行 = 纯 KV 表 (缓存 None 免重复探盘).
    pub(crate) schemas: std::collections::HashMap<(String, String), SchemaSlot>,
    /// ⭐ Y1 (布隆剪枝): 每 (db, table, iid) 一个本地索引 bloom.
    /// 等值 IndexScan 快速拒绝; set_schema 建空 bloom, row_put 喂值,
    /// 开库随 rebuild_composite_counts 扫 [I] 前缀重建 (永不假阴性).
    pub(crate) index_blooms:
        std::collections::HashMap<(String, String, u32), crate::index_bloom::IndexBloom>,
    /// ⭐ Y1: 剪枝命中计数 (等值扫被 bloom 短路的次数; 测试/观测用).
    pub bloom_skip_count: u64,
    /// ⭐ WAL (F60): per-shard 预写日志 (None = Off 档 / 重放期间).
    pub(crate) wal: Option<crate::wal::WalWriter>,
    /// ⭐ Phase 1: per-(shard, db) segment backends (handles + segments), lazy opened.
    pub(crate) segment_backends: std::collections::HashMap<String, SegmentBackend>,
    /// ⭐ Phase 2: monotonic transaction id generator for WAL v2 TxnCommit.
    pub(crate) next_txn_id: u64,
    /// Default immutable page size for new dbs/tables.
    pub(crate) default_page_size: u16,
    /// ⭐ Phase 2: tombstone count per (db, table) for background purge trigger.
    pub(crate) segment_tombstone_counts: std::collections::HashMap<(String, String), usize>,
    /// ⭐ Phase 2: last background segment maintenance tick.
    pub(crate) last_segment_maint: std::time::Instant,
    /// ⭐ M3-1 (CBO 统计): 每 (db, table) 近似行数 (内存增量维护).
    /// put 新 key +1 (覆盖不加, 由 put_physical 返回 existed), delete -1;
    /// put_many 近似 +N (覆盖会高估). 重启后从 0 重算 (持久化 M3-1b).
    pub(crate) row_counts: std::collections::HashMap<(String, String), u64>,
    /// ⭐ M3-4 (CBO): 每索引列近似 distinct 基数 (索引值写入时 bloom miss = 新值 → +1;
    /// bloom 假阳性 → 低估, 近似可接受). 内存增量, 重启后从 0 重算.
    pub(crate) distinct_counts: DistinctCounts,
    /// ⭐ M3-5 (CBO): 每索引列 (min, max) 有序字节 (值序比较; 范围选择度/直方图基础).
    pub(crate) range_counts: RangeCounts,
    /// ⭐ M3-1b: CBO 统计持久化文件 (block_dir/stats.bin; 崩溃不保证, 近似统计可接受).
    pub(crate) stats_path: std::path::PathBuf,
    /// Opt-in per-Put path timings for shard latency diagnosis.  Kept inside
    /// the single-threaded engine so normal hot-path operation pays nothing.
    pub(crate) put_trace_enabled: bool,
    pub(crate) last_put_trace: Option<PutPathTrace>,
    /// ⭐ 推理地基 P1: 提交代际计数 (单调递增, 每次物理写入 +1).
    ///
    /// 只用于「单次推导过程内」判定数据是否变动 —— 推理需要在稳定视图上
    /// 迭代到不动点, 否则结论不可复现. 进程内计数, 不持久化, 不跨重启比较.
    pub(crate) commit_epoch: crate::snapshot::CommitEpoch,
    /// Loaded single-layer vector tables keyed by (db, table).
    pub(crate) vector_tables:
        std::collections::HashMap<(String, String), crate::vector_table::VectorTable>,
    /// Global bump allocator for contiguous vector extents inside .block files.
    pub(crate) extent_allocator: crate::extent::ExtentAllocator,
    /// A staged transaction's TxnCommit record is durable but its publish phase
    /// failed. Recovery replays the whole transaction, so WAL segments holding
    /// that commit must survive until then: purging them (clean close or
    /// watermark drop) would persist only the published prefix and lose the rest.
    pub(crate) txn_replay_required: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PutPathTrace {
    pub total_ns: u64,
    pub open_table_ns: u64,
    pub btree_ns: u64,
    pub wal_ns: u64,
    pub root_update_ns: u64,
    pub root_split: bool,
    pub pager: crate::pager::PagerPathTrace,
}

/// ⭐ Q1: schema 镜像槽别名 (None = 已确认无 schema 的纯 KV 表).
pub(crate) type SchemaSlot = Option<std::sync::Arc<crate::schema::TableSchema>>;
