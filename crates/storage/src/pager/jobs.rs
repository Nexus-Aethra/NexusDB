use std::io;
use std::path::PathBuf;
use std::rc::Rc;

use crate::meta_cache::{MetaLogBatch, MetaLogDone, MetaMergeDone, MetaWindowItem};
use crate::pager_io::PagerIo;
use crate::types::{
    CHUNK_SIZE, CHUNKS_PER_BLOCK, PAGE_SIZE, PAGES_PER_CHUNK, PageKey, PidLocation,
};

/// ⭐ 异步落盘作业 (Phase C: 按 file_id 分组批量): 零 Pager 借用,
/// 所需句柄全部 owned/Rc, 由 shard 线程 spawn 成独立协程执行.
/// 同 file 的 N 个 chunk 一个协程内逐个 write + 单次 fsync (长尾对症).
pub struct FlushBatch {
    pub items: Vec<(PageKey, Rc<Vec<u8>>)>,
    pub dir: PathBuf,
    pub io: Rc<PagerIo>,
}

/// ⭐ Phase M3: meta 子区异步落盘作业: 零 Pager 借用.
/// 连续脏子区的 copy 快照 (O2: 8KB 粒度), 协程内 write ×N + fsync ×1.
pub struct MetaFlushBatch {
    pub items: Vec<MetaWindowItem>,
    pub mate_path: PathBuf,
    pub io: Rc<PagerIo>,
}

/// ⭐ G2: compact 判活布局 — `start_compact` 时一次 meta 扫描得到.
/// 读协程只按 `src_live` 读 16KB 活页; 不再读整 1MB src, `analyze` 也不再扫 meta.
#[derive(Debug, Clone)]
pub struct CompactLayout {
    /// src 活页: (vpid, 原 pid, 页槽)
    pub src_live: Vec<(u64, PidLocation, u16)>,
    /// dst 各槽是否已被活页占用 (fresh dst 全 false)
    pub dst_alive: Vec<bool>,
    /// Homogeneous runtime page size shared by src and dst.
    pub page_size: usize,
}

/// ⭐ G2: compact 读作业 (阶段 1 → 2): 协程只读 src 活页 (16KB/页).
pub struct CompactReadJob {
    pub dst: PageKey,
    pub src: PageKey,
    /// ⭐ B-drain: dst 是全新 bump chunk (写侧整 chunk 写; 无需读旧字节).
    pub dst_fresh: bool,
    pub layout: CompactLayout,
    pub page_size: usize,
    pub dir: PathBuf,
    pub io: Rc<PagerIo>,
}

/// ⭐ G2: compact 读完成回执 — 布局 + 按布局顺序读回的活页字节.
pub struct CompactReadDone {
    pub dst: PageKey,
    pub src: PageKey,
    pub dst_fresh: bool,
    pub layout: CompactLayout,
    /// (page_idx, runtime-sized 页字节), 顺序与 `layout.src_live` 一致
    pub items: io::Result<Vec<(u16, Vec<u8>)>>,
}

/// Low-priority read-ahead for a chunk that has accumulated page misses.  It
/// carries no Pager borrow, so the foreground shard can continue serving.
pub struct ChunkPromotionJob {
    pub key: PageKey,
    pub dir: PathBuf,
    pub io: Rc<PagerIo>,
}

/// ⭐ G2: compact 写作业 (阶段 2 → 3): 协程把 src 活页写进 dst 死槽.
pub struct CompactWriteJob {
    pub dst: PageKey,
    pub src: PageKey,
    /// ⭐ B-drain: dst 是全新 bump chunk → 整 chunk 写 (部分页写会让
    /// chunk 尾部无数据, 后续整 chunk 读 EOF).
    pub dst_fresh: bool,
    /// (dst 死槽 page_idx, runtime-sized 页字节)
    pub items: Vec<(u16, Vec<u8>)>,
    /// (vpid, src_pid, dst 死槽 page_idx) — 提交段 CAS 用
    pub moves: Vec<(u64, PidLocation, u16)>,
    pub dir: PathBuf,
    pub io: Rc<PagerIo>,
}

impl CompactWriteJob {
    /// ⭐ 执行写盘 (协程内调用, 零 Pager 借用):
    /// - fresh dst: 拼整 1MB chunk (空槽全零) 一次写 + fsync
    /// - 常规 dst: 死槽 16KB 粒度批量写 + 单次 fsync
    pub async fn execute(&self) -> io::Result<()> {
        if self.dst_fresh {
            let mut buf = vec![0u8; CHUNK_SIZE];
            let page_size = self
                .items
                .first()
                .map_or(PAGE_SIZE, |(_, bytes)| bytes.len());
            for (slot, bytes) in &self.items {
                let off = *slot as usize * page_size;
                buf[off..off + page_size].copy_from_slice(bytes);
            }
            self.io
                .write_page_chunk_slice(&self.dir, self.dst, &buf)
                .await
        } else {
            let items: Vec<(u16, &[u8])> =
                self.items.iter().map(|(p, d)| (*p, d.as_slice())).collect();
            self.io.write_pages_batch(&self.dir, self.dst, &items).await
        }
    }
}

/// ⭐ G2: compact victim 阈值 — 活页 < 阈值的 chunk 才参与 (垃圾率 > 50%).
pub(crate) const COMPACT_LIVE_THRESHOLD: u8 = 32;

/// ⭐ G5: compact 最小触发间隔 — 限制后台搜寻频率 (空闲时免每轮全扫).
/// 10ms ≈ 每秒至多 100 次搬运 (回收带宽 ≥ 100MB/s), 写重负载下实测可跟上
/// 垃圾生成速率; 更长间隔 (200ms) 实测回收积压 (block 文件数 ×26).
pub(crate) const COMPACT_MIN_INTERVAL_MS: u64 = 10;

/// P1: 负载期债务驱动 compact 阈值 — allocated ≥ max(live*2, live+8) 才允许.
pub(crate) const GC_DEBT_RATIO: usize = 2;
pub(crate) const GC_DEBT_MIN_EXTRA_CHUNKS: usize = 8;

/// GC 观测快照 (诊断/测试).
#[derive(Debug, Clone, Copy)]
pub struct GcStats {
    pub allocated_chunks: usize,
    pub live_chunks: usize,
    pub free_chunks: usize,
    pub pending_free: usize,
}

/// ⭐ B-drain: block 排空触发阈值 — 活跃 chunk 数 <= 阈值的 block
/// 值得主动搬空 (腾出整个 10MB block 文件).
/// 2026-10-24 实测 (1M 键, 20s 覆写 + 20s 空闲, 两对正反):
///   阈值 3: 负载后 722/738 → 空闲 450/452 blocks
///   阈值 8: 负载后 636/664 → 空闲 328/328 blocks (-27%)
/// 吞吐持平 (49-59K); 空闲收敛显著改善. 保留 8.
pub(crate) const BLOCK_DRAIN_ACTIVE_THRESHOLD: u16 = 8;

/// ⭐ G3: bump 区 chunk 推进 (跨 block 进位).
pub(crate) fn next_bump_chunk(file_id: u32, chunk_idx: u8) -> (u32, u8) {
    if chunk_idx as usize + 1 >= CHUNKS_PER_BLOCK {
        (file_id + 1, 0)
    } else {
        (file_id, chunk_idx + 1)
    }
}

/// ⭐ GC 排查日志开关 (NLOG_GC_DEBUG=1 启用, 进程内缓存).
pub(crate) fn gc_debug() -> bool {
    use std::sync::OnceLock;
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("NLOG_GC_DEBUG").is_ok_and(|v| v == "1"))
}

/// ⭐ G2: 从 chunk 字节解析第 i 页的 vpid (page 自描述: magic "LCBP" +
/// vpid 在 [0x18..0x20]). 无 magic → None (从未写过).
/// 与 recover 扫描同约定: 所有落盘页头部含 magic.
pub(crate) fn parse_page_vpid(chunk_bytes: &[u8], i: usize) -> Option<u64> {
    let off = i * PAGE_SIZE;
    if chunk_bytes.len() < off + PAGE_SIZE || &chunk_bytes[off..off + 4] != b"LCBP" {
        return None;
    }
    Some(u64::from_le_bytes(
        chunk_bytes[off + 0x18..off + 0x20].try_into().expect("8B"),
    ))
}

/// ⭐ 统计 chunk 数据中有效页数 (magic == "LCBP").
/// 用于 complete_flush 插入 chunk_list 时比较新旧版本完整性.
pub(crate) fn count_valid_pages(chunk_bytes: &[u8]) -> u32 {
    let mut count = 0u32;
    for i in 0..PAGES_PER_CHUNK {
        let off = i * PAGE_SIZE;
        if off + 4 <= chunk_bytes.len() && &chunk_bytes[off..off + 4] == b"LCBP" {
            count += 1;
        }
    }
    count
}

/// ⭐ 异步落盘: in-flight + pending 总数上限 (背压阈值).
/// 超出后 chunk 满 swap 退化为同步落盘, 写入降速到磁盘速度.
pub(crate) const MAX_INFLIGHT_CHUNKS: usize = 8;

// ===== ⭐ meta log (实验): 节奏与阈值 =====

/// pending 缓冲 → 日志的追加间隔. 与 WAL periodic fsync 对齐 (1s):
/// meta 持久性窗口不变, 热 key 跨轮改写可在缓冲内合并.
pub(crate) const META_LOG_DRAIN_INTERVAL_MS: u64 = 1000;
/// 未合并日志超过该字节数 → 提前合并.
pub(crate) const META_LOG_MERGE_BYTES: u64 = 32 << 20;
/// 合并最小间隔: 让合并区间内脏子区并集饱和, 摊薄 mate 随机写.
pub(crate) const META_LOG_MERGE_INTERVAL_MS: u64 = 10_000;

/// ⭐ meta log 异步作业: 零 Pager 借用, 由 shard 线程 spawn 成协程执行.
///
/// - `log`: 待追加日志批 (可选)
/// - `merge`: Some = 合并作业 (先 append 日志, 再写 mate 子区; 完成后删段)
pub struct MetaLogJob {
    pub log: Option<MetaLogBatch>,
    pub merge: Option<MetaMergePart>,
    pub io: Rc<PagerIo>,
}

/// 合并作业的 mate 侧载荷.
pub struct MetaMergePart {
    pub items: Vec<MetaWindowItem>,
    pub segments: Vec<PathBuf>,
    pub mate_path: PathBuf,
    pub promote_prefix: usize,
}

/// 作业完成回执 (协程 → shard 主循环).
pub struct MetaLogDoneBundle {
    pub log: Option<MetaLogDone>,
    pub merge: Option<MetaMergeDone>,
}

/// 写 page header 到 disk page 字节.
///
/// **disk page layout (DESIGN §4.2.3, 40B header)**:
/// - [0x00..0x04] magic "LCBP" = [0x4C, 0x43, 0x42, 0x50]
/// - [0x04]       page_type (1=Meta, 2=Internal, 3=Leaf)
/// - [0x14..0x18] version (4B LE, 当前固定 1)
/// - [0x18..0x20] vpid (8B LE)
///
/// **覆盖 caller 字节 [0..0x28]**: caller 字节应假设 [0..0x28] 是 header 区域,
/// 数据写在 [0x28..PAGE_SIZE] = 16344B 范围. caller 标记位建议用 ≥ 0x28 偏移.
fn write_page_header(page: &mut [u8], vpid: u64) {
    debug_assert!(page.len() == PAGE_SIZE);
    page[0..4].copy_from_slice(&[0x4C, 0x43, 0x42, 0x50]); // "LCBP"
    page[4] = 3; // page_type = Leaf (TDD 简化: 暂只写 leaf)
    page[0x14..0x18].copy_from_slice(&1u32.to_le_bytes()); // version
    page[0x18..0x20].copy_from_slice(&vpid.to_le_bytes());
}
