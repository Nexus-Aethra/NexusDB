/// db 命名空间标识.
///
/// **T12 引入**: 单 ShardManager 内部跨 db 共享所有组件 (ChunkList / NowChunks
/// / VpidAllocator / MetaCache 等), 用 `DbId` 而不是 `String` 区分 db.
///
/// **好处**: 4 字节, Copy trait, 零分配. 优于 String (24B + heap alloc + hash).
///
/// **外部 API**: ShardManager / StorageEngine 公共 API 仍接受 `&str` db_name,
/// 入口处经 `DbNameResolver::get_or_create` 一次转换. 内部所有组件用 u32.
pub type DbId = u32;

/// 默认 db id (单 db 模式 / 测试用).
pub const DEFAULT_DB_ID: DbId = 0;

/// 默认 db 名称 (向后兼容, 单 db 测试用).
pub const DEFAULT_DB_NAME: &str = "default";

/// KV value tag: canonical vector payload. 与 shard_manager::value_num::TAG_VEC 同源.
pub const KV_TAG_VEC: u8 = 0x07;

/// ⭐ T12.12 ShardId: 单 ShardManager 内部多 shard 标识.
///
/// **T12 引入**: 取代之前"无 shard 概念"的状态. 每个 shard 持一个独立
/// `StorageEngine` (独立 io_uring + 独立 ChunkList 8MB). shard 0 = 默认 / 单机测试.
pub type ShardId = u32;

/// 默认 shard id (单 shard 模式 / 测试用).
pub const DEFAULT_SHARD_ID: ShardId = 0;

/// MetaCache key: `(db_id, vpid)` 对, 16 字节对齐 (避免 hashbrown SSE2 UB).
///
/// `#[repr(C, align(16))]` 强制 16 字节对齐绕过 rustc 1.97 debug 模式
/// `ptr::copy_nonoverlapping` 运行时对齐检查 panic.
///
/// **大小**: 16B (DbId 4B + u64 8B + 4B padding).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(C, align(16))]
pub struct MetaKey {
    pub db: DbId,
    pub vpid: u64,
}

impl MetaKey {
    pub const fn new(db: DbId, vpid: u64) -> Self {
        Self { db, vpid }
    }
}

// =====================================================================
// ⭐ T12.2 IoBackend 抽象 (来自 plan §4)
// =====================================================================

/// StorageEngine IO 后端选择.
///
/// **T12 引入**: 让同 shard 同一 backend, 通过 `OpenOptions.io` 选.
///
/// - `StdFs`: 同步 std::fs IO (测试 / 调试 / 单线程环境)
/// - `IoUring`: scheduler::io_ops 异步 IO (生产, per-shard single-threaded +
///   io_uring, 由 T16 启用)
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum IoBackend {
    #[default]
    StdFs,
    IoUring,
}

/// ⭐ 进阶 IO 后端配置 (T18a+).
///
/// 控制各优化层级的开关.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IoBackendConfig {
    /// 基础后端类型.
    pub backend: IoBackend,
    /// T18a: 启用 `IOSQE_FIXED_FILE` (FD 池 + 省 open/close).
    /// 默认 true (开启). 仅在 IoUring 后端生效.
    pub use_fixed_file: bool,
    /// T18b: 启用 Registered Buffers (`ReadFixed`/`WriteFixed`).
    pub use_fixed_buffer: bool,
    /// T18c: SQPOLL 空闲超时 (ms). 0 = 禁用.
    pub sqpoll_ms: u32,
    /// T18d: 启用 O_DIRECT (绕开 page cache).
    pub o_direct: bool,
}

impl Default for IoBackendConfig {
    fn default() -> Self {
        Self {
            backend: IoBackend::default(),
            use_fixed_file: true,
            use_fixed_buffer: false,
            sqpoll_ms: 0,
            o_direct: false,
        }
    }
}

impl From<IoBackend> for IoBackendConfig {
    fn from(backend: IoBackend) -> Self {
        Self {
            backend,
            ..Default::default()
        }
    }
}
