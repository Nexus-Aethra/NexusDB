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
