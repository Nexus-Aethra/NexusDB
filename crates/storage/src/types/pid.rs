use page::PidLocation as PagePidLocation;

use super::layout::*;

/// 重新导出 PidLocation (来自 page crate, 已 #[repr(C, packed)] 8B).
pub type PidLocation = PagePidLocation;

/// ⭐ PidLocation flags 位. storage crate 自己定义 (避免 page crate 暴露不必要的常量).
pub const PID_ALIVE: u8 = 0b0000_0001;
pub const PID_IN_TXN: u8 = 0b0000_0010;
pub const PID_DIRTY: u8 = 0b0000_0100; // 已被 write 但未 fsync (mark in nowchunks)
/// ⭐ 大 value 溢出页释放墓碑: slot 有记录但页已死 (read 返回 None).
/// 与 flags=0 (从未分配) 区分 — recover 扫描**不回填**墓碑 vpid,
/// 否则磁盘上残留的旧溢出页 header 会把已释放页"复活"为活页 (存储泄漏).
pub const PID_FREED: u8 = 0b0000_1000;

/// VpidLogEntry: chunk 末尾的 vpid 变更日志条目 (来自 DESIGN §4.3.10).
/// 16B 固定: vpid[8] + PidLocation[8] = 16B.
///
/// **⚠️** 字段顺序必须与 page.mate 一致, recover 时按这个结构 parse.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct VpidLogEntry {
    pub vpid: u64,
    pub pid: PidLocation,
}

const _: [(); 16] = [(); std::mem::size_of::<VpidLogEntry>()];

/// pid → 字节偏移的 O(1) 算术 (来自 DESIGN §4.3.11).
///
/// ⭐ 重要约束:
/// - file_id 4B, chunk_idx 1B, page_idx 2B 全部 LE 写入
/// - 向下取整到 chunk 边界: chunk_byte_off = (file_id * BLOCK_SIZE) + (chunk_idx * CHUNK_SIZE)
/// - page_byte_off = chunk_byte_off + (page_idx * PAGE_SIZE)
/// - pid.page_idx 是 chunk 内 page 索引 (0..63)
pub fn pid_to_offset(pid: &PidLocation) -> u64 {
    let block_off = (pid.file_id() as u64) * BLOCK_SIZE as u64;
    let chunk_off = (pid.chunk_idx() as u64) * CHUNK_SIZE as u64;
    let page_off = (pid.page_idx() as u64) * pid_page_size(pid) as u64;
    block_off + chunk_off + page_off
}

/// ⭐ 2026-10-17 (审计 P2): chunk 内页索引的 checked 转换.
///
/// `page_idx` 字段是 u16, 但一个 chunk 只有 `PAGES_PER_CHUNK` (64) 个页.
/// 磁盘损坏/陈旧 slot 可能携带 >= 64 的值: 下游 `page_idx() as u8` 会**静默
/// 截断**并寻址到错误页 (静默数据损坏), 且截断值 >= 64 时
/// `chunk_bytes[off..off+PAGE_SIZE]` 直接切片越界 panic.
/// 调用方应将 `None` 转为显式 IO 错误.
pub fn pid_page_idx_checked(pid: &PidLocation) -> Option<u16> {
    let v = pid.page_idx();
    let capacity = pages_per_chunk_for(pid_page_size(pid)) as u16;
    (v < capacity).then_some(v)
}

/// chunk 边界向下取整 (找到该 pid 所在 chunk 的起始 byte 偏移).
///
/// 用于 io_uring read chunk 时: 给一个具体 page 的 pid, 计算其所在 1MB chunk 的起始 offset.
pub fn pid_to_chunk_offset(pid: &PidLocation) -> u64 {
    let block_off = (pid.file_id() as u64) * BLOCK_SIZE as u64;
    let chunk_off = (pid.chunk_idx() as u64) * CHUNK_SIZE as u64;
    block_off + chunk_off
}

/// 反向: 给 file_id + chunk_idx + page_idx → PidLocation (默认 ALIVE flag).
pub fn offset_to_pid(file_id: u32, chunk_idx: u8, page_idx: u16) -> PidLocation {
    offset_to_pid_sized(file_id, chunk_idx, page_idx, PAGE_SIZE)
}

/// Reverse coordinate constructor carrying an explicit runtime page size.
pub fn offset_to_pid_sized(
    file_id: u32,
    chunk_idx: u8,
    page_idx: u16,
    page_size: usize,
) -> PidLocation {
    let pid = PidLocation::from_bytes(&[
        (file_id & 0xFF) as u8,
        ((file_id >> 8) & 0xFF) as u8,
        ((file_id >> 16) & 0xFF) as u8,
        ((file_id >> 24) & 0xFF) as u8,
        chunk_idx,
        (page_idx & 0xFF) as u8,
        ((page_idx >> 8) & 0xFF) as u8,
        PID_ALIVE,
    ]);
    pid_with_page_size(pid, page_size)
}

/// PidLocation 的字节序工具, 集中在此方便 T11 polish 改 layout.
pub mod pid_bytes {
    pub fn file_id_le(file_id: u32) -> [u8; 4] {
        file_id.to_le_bytes()
    }
    pub fn page_idx_le(page_idx: u16) -> [u8; 2] {
        page_idx.to_le_bytes()
    }
}

/// ⭐ PageKey: 在 NowChunks / chunk_list / chunk_lock 中标识"一个 1MB chunk".
///
/// 仅含 file_id + chunk_idx (不含 page_idx), 因为整 chunk 是缓存 / 写入单位.
///
/// **对齐故意为 16 字节**: hashbrown 0.17 的 SSE2 优化在 rustc debug 模式
/// 下触发 `unsafe_precondition` 运行时检查, 要求 key 16 字节对齐. 普通
/// `#[derive]` 的 PageKey 是 4 字节对齐, 触发 `ptr::copy_nonoverlapping`
/// 对齐检查 UB panic. `#[repr(C, align(16))]` 强制对齐 16 字节绕过.
/// 性能: align(16) 只影响内存布局, 大小仍是 8 字节, 几乎无影响.
///
/// **Ord**: NowChunks 当前用 `BTreeMap<PageKey, ChunkBuf>` 替代 HashMap
/// 规避 hashbrown SSE2 alignment UB (rustc 1.97 debug 模式 panic, release
/// 模式 SIGSEGV). BTreeMap 需要 `Ord + PartialOrd`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(C, align(16))]
pub struct PageKey {
    pub file_id: u32,
    pub chunk_idx: u8,
}

/// ⭐ MetaPage 固定位置: chunk 0 page 0 (T9 catalog 入口).
///
/// 整个 catalog 树的根, db_name → table_dir_root_vpid 的 BTree.
///
/// 必须在任何用户数据 page 之前初始化 (vpid 0 / chunk 0 page 0).
pub const META_VPID: u64 = 0;

/// MetaPage 对应的 PidLocation (chunk 0 page 0, 默认 ALIVE flag).
pub const META_PID: PidLocation = PidLocation {
    file_id: 0,
    chunk_idx: 0,
    page_idx: 0,
    flags: PID_ALIVE,
};
