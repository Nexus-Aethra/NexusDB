use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;

use crate::alloc::{PidAllocator, VpidAllocator};
use crate::chunk_liveness::ChunkLiveness;
use crate::chunk_lock::ChunkLockMap;
use crate::chunk_lru::ChunkList;
use crate::chunk_writer::{ChunkWriter, NowChunks, WriteQueue};
use crate::meta_cache::MetaCache;
use crate::pager_io::PagerIo;
use crate::pager_tree::TravelTree;
use crate::types::{PageKey, ShardId};

// =====================================================================
// Pager 主体
// =====================================================================

/// task ID (per-shard 全局唯一, 由 scheduler slot_id 提供).
pub type TaskId = u64;

/// 读 / 写 / 创建 page 的派发器.
///
/// 持有 MetaCache / ChunkList / VpidAllocator / PidAllocator / NowChunks / ChunkWriter.
/// 整合后对外提供高层 API.
///
/// **T16**: `io` 字段是 `PagerIo` 抽象层, 支持 StdFs / IoUring 切换.
pub struct Pager {
    /// ⭐ T12.12: 根目录. ShardManager 级共享 (所有 db / shard 都基于此).
    /// 实际 .block 所在目录 = `{block_root}/{current_db}/shard_{shard_id}/`.
    #[allow(dead_code)]
    pub(crate) block_root: PathBuf,
    /// 当前 db 名称 (T12.16 multi-db 切换).
    #[allow(dead_code)]
    pub(crate) db_name: String,
    /// ⭐ T12.12: 当前 shard id (0 = 单 shard 模式).
    #[allow(dead_code)]
    pub(crate) shard_id: ShardId,
    /// ⭐ 内部直接 block_dir: 拼好的实际路径 (= `{block_root}/{db_name}/shard_{N}/`).
    /// 所有 .block / page.mate 读写都用这个.
    pub(crate) block_dir: PathBuf,
    /// vpid → pid 映射缓存
    pub(crate) meta: MetaCache,
    /// 1MB chunk 只读 LRU 缓存
    pub(crate) chunk_list: ChunkList,
    /// ⭐ 协程级 chunk 锁 (DESIGN §3.0). 同步版本下不会真触发 wait queue,
    /// 数据结构完整保留, T11 polish 接 async 时激活.
    /// ⭐ 审计 P2-12 (2026-10-17): chunk_lock 尚未接入 Pager::read 热路径
    /// (DESIGN §3.0 的 chunk 级租约; 目前仅测试可达), 保留结构待接线.
    pub(crate) chunk_lock: ChunkLockMap,
    /// 虚拟 page ID 分配
    pub(crate) vpid_alloc: VpidAllocator,
    /// 物理 page ID 分配
    pub(crate) pid_alloc: PidAllocator,
    /// LSM 写缓冲
    pub(crate) nowchunks: NowChunks,
    /// ⭐ WriteQueue: nowchunks 和 disk 之间的桥接队列.
    /// 数据流: nowchunks → drain_dirty → WriteQueue pending → 落盘 → WriteQueue completed → chunk_list.
    /// 读路径三源查找: nowchunks → WriteQueue → chunk_list → disk.
    pub(crate) write_queue: WriteQueue,
    /// 落盘编排器 (持有 .block fd 等)
    #[allow(dead_code)]
    pub(crate) writer: ChunkWriter,
    /// TravelTrees: task_id → TravelTree. 用于 B+Tree split 传播 (T8 polish)
    /// ⭐ 审计 P2-12 (2026-10-17): TravelTree (travel_tree_tests 覆盖) 同样
    /// 未接入读路径, 作为 per-task 路径追踪的实验结构保留.
    pub(crate) travel_trees: HashMap<TaskId, TravelTree>,
    /// ⭐ T16: IO 后端抽象 (StdFs / IoUring). Rc 共享: 异步落盘协程持有克隆
    /// (shard 单线程模型, Rc 安全).
    pub(crate) io: Rc<PagerIo>,
    /// ⭐ 自动持久化: 写计数器 (周期/计数 flush 用).
    pub(crate) write_count_since_flush: u64,
    /// ⭐ 自动持久化: 上次 flush 时间.
    pub(crate) last_flush_time: std::time::Instant,
    /// ⭐ 异步落盘: 已 spawn 协程、等待完成的 chunk (key → 写盘中的字节).
    /// Rc 与落盘协程共享; 读路径可见; 完成后迁入 chunk_list.
    pub(crate) in_flight: HashMap<PageKey, Rc<Vec<u8>>>,
    /// ⭐ Phase M3: data backlog 排空后置位, 下轮 drive 取 meta window 快照
    /// 异步写盘 (不再在收割路径同步 fsync page.mate).
    pub(crate) meta_flush_due: bool,
    /// ⭐ meta log: 上次 pending → log 追加时间 (节奏控制).
    pub(crate) last_meta_log_drain: std::time::Instant,
    /// ⭐ meta log: 上次日志 → mate 合并时间 (节奏控制).
    pub(crate) last_meta_log_merge: std::time::Instant,
    /// ⭐ meta log: 上次空闲回收 tick (promote_pending_free + 空 block 回收).
    pub(crate) last_idle_reclaim: std::time::Instant,
    /// ⭐ P1: 本批 meta flush 快照时已暂存的延迟释放前缀 (完成时精确 promote).
    pub(crate) meta_flush_promote_prefix: usize,
    /// 本批 meta flush 是否有子区失败 (失败不 promote 前缀).
    pub(crate) meta_flush_failed: bool,
    /// ⭐ G1: chunk/block 活性统计 (GC 基础, 纯内存, 重启从 meta 反推).
    pub(crate) liveness: ChunkLiveness,
    /// ⭐ G2: compact 在飞标志 (同时至多 1 个).
    pub(crate) compact_inflight: bool,
    /// ⭐ G3: bump 高水位 — 下一个从未分配过的 chunk (file, chunk).
    /// free-chunk 复用不推进此水位, 保证 bump 区永不回退/重叠.
    pub(crate) pid_bump_next: (u32, u8),
    /// ⭐ G3: 当前写入位置是否在复用 chunk (pid.state 写 bump 水位而非 current).
    pub(crate) on_reused_chunk: bool,
    /// ⭐ G5: 上次 compact 发起时间 (节流).
    pub(crate) last_compact_time: std::time::Instant,
    /// ⭐ B-drain: 正在排空的目标 block (Some = 排空模式).
    /// 状态机分片: 每轮只迁移一个 chunk (低优先级协程 + 节流),
    /// 天然多次让出运行时, 不长占 CPU.
    pub(crate) drain_block_target: Option<u32>,
    /// ⭐ 读路径优化: LeafCache (key → leaf_vpid 缓存, 免重复 travel).
    /// per-shard 单线程, 无锁. split 时 invalidate_root 失效.
    pub(crate) leaf_cache: crate::leaf_cache::LeafCache,
    pub(super) path_trace_enabled: bool,
    pub(super) path_trace: PagerPathTrace,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PagerPathTrace {
    pub nowchunk_hits: u64,
    pub write_queue_hits: u64,
    pub lru_hits: u64,
    pub disk_misses: u64,
    pub write_residency_disk_loads: u64,
    pub disk_read_ns: u64,
}
