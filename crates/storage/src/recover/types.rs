use crate::alloc::{PidAllocator, VpidAllocator};
use crate::meta_cache::MetaCache;

/// Page magic "LCBP" = [0x4C, 0x43, 0x42, 0x50].
pub(super) const PAGE_MAGIC: [u8; 4] = [0x4C, 0x43, 0x42, 0x50];

/// block file 大小: 10MB (DESIGN §4.3.1).
pub(super) const BLOCK_FILE_SIZE: u64 = 10 * 1024 * 1024;

/// chunk 大小: 1MB.
pub(super) const CHUNK_SIZE: u64 = 1024 * 1024;

/// 单 chunk 的 page 数: 64 (1MB / 16KB).
pub(super) const PAGES_PER_CHUNK: usize = 64;

/// 每 block 的 chunk 数: 10.
pub(super) const CHUNKS_PER_BLOCK: u64 = 10;

/// recover 产出: 重建后的 MetaCache + 分配器状态.
pub struct RecoveredState {
    /// 重建后的 vpid → pid 映射.
    /// - 已包含 page.mate 加载的初值
    /// - 已被 .block scan 覆盖 (新数据权威)
    pub meta: MetaCache,

    /// vpid 分配器: next_vpid 已设为 max(seen vpid) + 1.
    pub vpid_alloc: VpidAllocator,

    /// pid 分配器: 指向活跃 block 最后一个 chunk + page_idx 末尾.
    pub pid_alloc: PidAllocator,

    /// 下一个待分配 vpid (冗余字段, 方便 caller 不必 move vpid_alloc 也能拿到).
    pub next_vpid: u64,

    /// 下一个要创建的 block file id (max(seen file_id) + 1).
    ///
    /// ⭐ 审计 P3-13 (2026-10-17): **观测字段** — 生产写入路径用的是
    /// `pid_alloc.current().0` (当前活跃 block), 因为新页要追加进活跃 block
    /// 而不是新开一个; 本字段是"恢复看到的高水位", 供测试/工具断言与人工
    /// 核对 (recover_tests 大量断言), 不作为分配依据.
    pub next_file_id: u32,
}
