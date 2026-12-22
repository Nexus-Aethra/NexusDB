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
use crate::types::{
    CHUNKS_PER_BLOCK, DEFAULT_DB_NAME, DEFAULT_SHARD_ID, PageKey, PidLocation, ShardId,
};

use super::jobs::{COMPACT_MIN_INTERVAL_MS, META_LOG_DRAIN_INTERVAL_MS, next_bump_chunk};
use super::types::{Pager, PagerPathTrace};

impl Pager {
    /// 构造 Pager. **不**做 IO, 不读磁盘.
    ///
    /// **Compat API (T12.12 之前)**: 单 db 单 shard 测试用, block_dir 直接是 .block 所在.
    ///
    /// caller 负责:
    /// - `meta` 应已 `MetaCache::open(&mate_path)`
    /// - `pid_alloc` 应已根据 recover 初始化 (T7) 或从 (0, 0, 0) 开始
    /// - `vpid_alloc` 应已根据 recover 初始化 或从 0 开始
    /// - `block_dir` 直接是 .block / page.mate 所在目录
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        block_dir: PathBuf,
        meta: MetaCache,
        vpid_alloc: VpidAllocator,
        pid_alloc: PidAllocator,
        chunk_list: ChunkList,
        nowchunks: NowChunks,
        writer: ChunkWriter,
    ) -> Self {
        Self::with_io(
            block_dir,
            meta,
            vpid_alloc,
            pid_alloc,
            chunk_list,
            nowchunks,
            writer,
            PagerIo::default(),
        )
    }

    /// ⭐ T16: 构造 Pager (兼容 API + 指定 IO 后端). 与 `new` 等价, 加 `io` 参数.
    #[allow(clippy::too_many_arguments)]
    pub fn with_io(
        block_dir: PathBuf,
        meta: MetaCache,
        vpid_alloc: VpidAllocator,
        pid_alloc: PidAllocator,
        chunk_list: ChunkList,
        nowchunks: NowChunks,
        writer: ChunkWriter,
        io: PagerIo,
    ) -> Self {
        // ⭐ G3: bump 高水位初始 = 所有 page-size stream 中最高 chunk 的下一个.
        let (max_file, max_chunk) = pid_alloc.max_chunk();
        let pid_bump_next = next_bump_chunk(max_file, max_chunk);
        Self {
            block_root: block_dir.clone(),
            db_name: DEFAULT_DB_NAME.to_string(),
            shard_id: DEFAULT_SHARD_ID,
            block_dir,
            meta,
            chunk_list,
            chunk_lock: ChunkLockMap::new(),
            vpid_alloc,
            pid_alloc,
            nowchunks,
            write_queue: WriteQueue::new(),
            writer,
            travel_trees: HashMap::new(),
            io: Rc::new(io),
            write_count_since_flush: 0,
            last_flush_time: std::time::Instant::now(),
            in_flight: HashMap::new(),
            meta_flush_due: false,
            meta_flush_promote_prefix: 0,
            meta_flush_failed: false,
            // 首次 drain 立即触发 (缓冲非空时); 合并等满一个间隔或超字节阈值
            last_meta_log_drain: std::time::Instant::now()
                .checked_sub(std::time::Duration::from_millis(META_LOG_DRAIN_INTERVAL_MS))
                .unwrap_or_else(std::time::Instant::now),
            last_meta_log_merge: std::time::Instant::now(),
            // 空闲回收 tick: 首次可立即触发 (有延迟释放时)
            last_idle_reclaim: std::time::Instant::now()
                .checked_sub(std::time::Duration::from_millis(500))
                .unwrap_or_else(std::time::Instant::now),
            liveness: ChunkLiveness::new(),
            compact_inflight: false,
            pid_bump_next,
            on_reused_chunk: false,
            // 初始回拨一个间隔: 启动后首个空闲窗口即可触发 compact
            last_compact_time: std::time::Instant::now()
                .checked_sub(std::time::Duration::from_millis(COMPACT_MIN_INTERVAL_MS))
                .unwrap_or_else(std::time::Instant::now),
            drain_block_target: None,
            leaf_cache: crate::leaf_cache::LeafCache::default(),
            path_trace_enabled: std::env::var("NLOG_PROBE").is_ok_and(|value| value == "1"),
            path_trace: PagerPathTrace::default(),
        }
    }

    /// ⭐ T12.12 构造 Pager (新 API). 走 `{block_root}/{db_name}/shard_{shard_id}/` 路径.
    ///
    /// **参数**:
    /// - `block_root`: ShardManager 级根目录. 实际 .block 在 `{block_root}/{db_name}/shard_{shard_id}/`.
    /// - `db_name`: 当前 db 名 (T12.16 multi-db 切换时变).
    /// - `shard_id`: 当前 shard id (0 = 单 shard).
    /// - `meta`: 已 `MetaCache::open(&mate_path)`.
    /// - `vpid_alloc` / `pid_alloc`: 已根据 recover 初始化 或从 (0, 0, 0) 开始.
    /// - `chunk_list`: LRU 缓存.
    /// - `nowchunks` + `writer`: 已构造.
    #[allow(clippy::too_many_arguments)]
    pub fn new_for_shard(
        block_root: PathBuf,
        db_name: String,
        shard_id: ShardId,
        meta: MetaCache,
        vpid_alloc: VpidAllocator,
        pid_alloc: PidAllocator,
        chunk_list: ChunkList,
        nowchunks: NowChunks,
        writer: ChunkWriter,
    ) -> Self {
        Self::new_for_shard_with_io(
            block_root,
            db_name,
            shard_id,
            meta,
            vpid_alloc,
            pid_alloc,
            chunk_list,
            nowchunks,
            writer,
            PagerIo::default(),
        )
    }

    /// ⭐ T16: 构造 Pager (新 API + 指定 IO 后端).
    #[allow(clippy::too_many_arguments)]
    pub fn new_for_shard_with_io(
        block_root: PathBuf,
        db_name: String,
        shard_id: ShardId,
        meta: MetaCache,
        vpid_alloc: VpidAllocator,
        pid_alloc: PidAllocator,
        chunk_list: ChunkList,
        nowchunks: NowChunks,
        writer: ChunkWriter,
        io: PagerIo,
    ) -> Self {
        let block_dir = crate::recover::shard_dir_path(&block_root, &db_name, shard_id);
        // ⭐ G3: bump 高水位初始 = 所有 page-size stream 中最高 chunk 的下一个.
        let (max_file, max_chunk) = pid_alloc.max_chunk();
        let pid_bump_next = next_bump_chunk(max_file, max_chunk);
        Self {
            block_root,
            db_name,
            shard_id,
            block_dir,
            meta,
            chunk_list,
            chunk_lock: ChunkLockMap::new(),
            vpid_alloc,
            pid_alloc,
            nowchunks,
            write_queue: WriteQueue::new(),
            writer,
            travel_trees: HashMap::new(),
            io: Rc::new(io),
            write_count_since_flush: 0,
            last_flush_time: std::time::Instant::now(),
            in_flight: HashMap::new(),
            meta_flush_due: false,
            meta_flush_promote_prefix: 0,
            meta_flush_failed: false,
            // 首次 drain 立即触发 (缓冲非空时); 合并等满一个间隔或超字节阈值
            last_meta_log_drain: std::time::Instant::now()
                .checked_sub(std::time::Duration::from_millis(META_LOG_DRAIN_INTERVAL_MS))
                .unwrap_or_else(std::time::Instant::now),
            last_meta_log_merge: std::time::Instant::now(),
            // 空闲回收 tick: 首次可立即触发 (有延迟释放时)
            last_idle_reclaim: std::time::Instant::now()
                .checked_sub(std::time::Duration::from_millis(500))
                .unwrap_or_else(std::time::Instant::now),
            liveness: ChunkLiveness::new(),
            compact_inflight: false,
            pid_bump_next,
            on_reused_chunk: false,
            // 初始回拨一个间隔: 启动后首个空闲窗口即可触发 compact
            last_compact_time: std::time::Instant::now()
                .checked_sub(std::time::Duration::from_millis(COMPACT_MIN_INTERVAL_MS))
                .unwrap_or_else(std::time::Instant::now),
            drain_block_target: None,
            leaf_cache: crate::leaf_cache::LeafCache::default(),
            path_trace_enabled: std::env::var("NLOG_PROBE").is_ok_and(|value| value == "1"),
            path_trace: PagerPathTrace::default(),
        }
    }

    /// ⭐ G1: 从全量平坦 meta 反推重建活性统计 (open/recover 后调一次).
    pub fn rebuild_liveness(&mut self) {
        self.rebuild_liveness_with_restart_free(false);
    }

    /// ⭐ P3: 重建活性 + 重启 free list.
    ///
    /// `allow_restart_free`: 仅当 recover 前的 mate 已有 MetaPage (可信
    /// checkpoint) 时为 true; mate 丢失/初始化场景不回收, 避免把未知页
    /// 当作死页复用. 水位内 live==0 的 chunk 直接可复用; META/当前 chunk
    /// 排除; 全空 block 由 maybe_drop_free_blocks 回收.
    pub fn rebuild_liveness_with_restart_free(&mut self, allow_restart_free: bool) {
        self.liveness.rebuild_from_meta(&self.meta);
        if !allow_restart_free {
            return;
        }
        let active: std::collections::HashSet<usize> = self
            .pid_alloc
            .active_chunks()
            .into_iter()
            .map(|(file_id, chunk_idx)| file_id as usize * CHUNKS_PER_BLOCK + chunk_idx as usize)
            .collect();
        let bump_idx =
            self.pid_bump_next.0 as usize * CHUNKS_PER_BLOCK + self.pid_bump_next.1 as usize;
        self.liveness
            .recover_free_chunks_below(bump_idx, |idx| idx == 0 || active.contains(&idx));
        self.maybe_drop_free_blocks();
    }

    pub fn begin_path_trace(&mut self) {
        if self.path_trace_enabled {
            self.path_trace = PagerPathTrace::default();
        }
    }

    pub fn take_path_trace(&mut self) -> Option<PagerPathTrace> {
        self.path_trace_enabled
            .then(|| std::mem::take(&mut self.path_trace))
    }

    pub(crate) fn trace_write_residency_disk_load(&mut self, elapsed_ns: u64) {
        if self.path_trace_enabled {
            self.path_trace.write_residency_disk_loads += 1;
            self.path_trace.disk_read_ns += elapsed_ns;
        }
    }

    pub(crate) fn path_trace_enabled(&self) -> bool {
        self.path_trace_enabled
    }

    /// G1: 活性统计只读访问 (测试/观测).
    pub fn liveness(&self) -> &ChunkLiveness {
        &self.liveness
    }

    /// 测试/调试: 遍历 meta 已分配映射.
    pub fn meta_debug_iter(&self) -> Vec<(u64, PidLocation)> {
        self.meta.iter_allocated().collect()
    }

    /// ⭐ 大 value: 释放溢出页 vpid (覆盖写/删除时防存储泄漏).
    ///
    /// 链路: 活性递减 (chunk 可被 compact/drain 回收) → meta 写墓碑
    /// (PID_FREED, read 此后 None; recover 扫描凭墓碑**不回填** — 否则磁盘
    /// 残留的旧页 header 会把死页复活) → 置 meta_flush_due 推动墓碑持久化.
    ///
    /// 幂等: vpid 未分配 / 已是墓碑 → no-op.
    pub fn free_overflow_vpid(&mut self, vpid: u64) {
        if let Some(pid) = self.meta.peek(vpid) {
            self.liveness.on_page_dead(pid);
            self.meta.free_slot(vpid);
            self.chunk_list.invalidate_page(
                PageKey {
                    file_id: pid.file_id(),
                    chunk_idx: pid.chunk_idx(),
                },
                pid.page_idx(),
                crate::types::pid_page_size(&pid),
            );
            self.meta_flush_due = true;
        }
    }
}
