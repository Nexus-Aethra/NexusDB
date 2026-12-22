use std::path::PathBuf;

use crate::types::PidLocation;

pub const META_WINDOW_SIZE: usize = 1 << 20;
/// 每 window 的 slot 数: 1MB / 8B = 128K.
pub const SLOTS_PER_WINDOW: usize = META_WINDOW_SIZE / 8;
/// ⭐ O2: 脏区跟踪的子区大小: 8KB = 1024 槽, 128 子区/窗.
pub const SUB_SLOTS: usize = 1024;
/// 子区字节大小 (8KB) — 落盘偏移与写长单位.
pub const SUB_SIZE: usize = SUB_SLOTS * 8;
/// 每 window 的子区数.
pub const SUBRANGES_PER_WINDOW: usize = SLOTS_PER_WINDOW / SUB_SLOTS;
/// ⭐ meta log: 单批序列化上限 — 把 admission 同步 stall 钉在 ~32K 条
/// (≈640KB 编码); pending ≥ 该阈值时不等间隔立即续批 (高写入率下分批追平).
pub const META_LOG_BATCH_ENTRIES: usize = 32_768;

/// 未分配 slot 哨兵 (flags=0 = 未分配, 与磁盘全零 slot 一致).
pub(super) const ZERO_PID: PidLocation = PidLocation {
    file_id: 0,
    chunk_idx: 0,
    page_idx: 0,
    flags: 0,
};

/// ⭐ O2: 一次子区快照条目 — window 内 [sub_start, sub_start+sub_len) 连续脏子区
/// (单条最大 128 子区 = 整窗, 与整窗语义等价).
#[derive(Debug)]
pub struct MetaWindowItem {
    pub window: u32,
    pub sub_start: u16,
    pub sub_len: u16,
    pub bytes: Vec<u8>,
}

impl MetaWindowItem {
    /// page.mate 内的写入偏移 (byte).
    pub fn offset(&self) -> u64 {
        self.window as u64 * META_WINDOW_SIZE as u64 + self.sub_start as u64 * SUB_SIZE as u64
    }
}

// =====================================================================
// ⭐ meta log (实验): 批次 / 完成回执 / 状态
// =====================================================================

/// 日志写入状态 (Some = log 模式; page.mate 只由合并/同步 flush 写).
pub struct MetaLogState {
    pub(super) dir: PathBuf,
    /// 下一个新段 seq (单调递增).
    pub(super) next_seq: u64,
    /// 磁盘上未合并的段 (seq, path), 升序.
    pub(super) segments: Vec<(u64, PathBuf)>,
    /// 未合并段总字节数 (触发合并阈值).
    pub(super) unmerged_bytes: u64,
    /// 当前追加段 seq (None = 下次追加开新段).
    pub(super) cur_seq: Option<u64>,
    /// 当前追加段写偏移.
    pub(super) cur_off: u64,
    /// 在飞 append 批次数 (0/1).
    pub(super) in_flight: u32,
    /// 在飞合并 (含 mate 写 + 删段) 标志.
    pub(super) merge_in_flight: bool,
}

impl MetaLogState {
    pub(super) fn fresh(dir: PathBuf, next_seq: u64) -> Self {
        Self {
            dir,
            next_seq,
            segments: Vec::new(),
            unmerged_bytes: 0,
            cur_seq: None,
            cur_off: 0,
            in_flight: 0,
            merge_in_flight: false,
        }
    }
}

/// 一批待追加的日志记录 (owned, 交给写盘协程).
pub struct MetaLogBatch {
    pub seq: u64,
    pub path: PathBuf,
    pub offset: u64,
    pub bytes: Vec<u8>,
    /// 去重后的 vpid 列表 (失败重排队用).
    pub entries: Vec<u64>,
    pub new_segment: bool,
    pub prev_seq: Option<u64>,
    pub prev_off: u64,
    pub bytes_len: u64,
    /// 本批覆盖的延迟释放前缀长度 (0 = 队列未全取走, 不可 promote).
    pub promote_prefix: usize,
}

impl MetaLogBatch {
    pub fn done_info(&self) -> MetaLogDone {
        MetaLogDone {
            seq: self.seq,
            path: self.path.clone(),
            bytes_len: self.bytes_len,
            entries: self.entries.clone(),
            new_segment: self.new_segment,
            prev_seq: self.prev_seq,
            prev_off: self.prev_off,
            promote_prefix: self.promote_prefix,
        }
    }
}

/// append 完成回执.
pub struct MetaLogDone {
    pub seq: u64,
    pub path: PathBuf,
    pub bytes_len: u64,
    pub entries: Vec<u64>,
    pub new_segment: bool,
    pub prev_seq: Option<u64>,
    pub prev_off: u64,
    pub promote_prefix: usize,
}

/// 合并作业: (可选) 先把 pending 追加进 log, 再把脏子区写进 mate, 成功后删段.
pub struct MetaMergeBatch {
    pub log: Option<MetaLogBatch>,
    pub items: Vec<MetaWindowItem>,
    pub segments: Vec<PathBuf>,
    pub mate_path: PathBuf,
    pub promote_prefix: usize,
}

impl MetaMergeBatch {
    pub fn done_info(&self) -> MetaMergeDone {
        MetaMergeDone {
            log: self.log.as_ref().map(|b| b.done_info()),
            items: self
                .items
                .iter()
                .map(|it| (it.window, it.sub_start, it.sub_len))
                .collect(),
            segments: self.segments.clone(),
            promote_prefix: self.promote_prefix,
        }
    }
}

/// 合并完成回执.
pub struct MetaMergeDone {
    pub log: Option<MetaLogDone>,
    pub items: Vec<(u32, u16, u16)>,
    pub segments: Vec<PathBuf>,
    pub promote_prefix: usize,
}
