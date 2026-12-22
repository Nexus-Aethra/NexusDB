use crate::types::{CHUNK_SIZE, PAGE_SIZE, pages_per_chunk_for};

/// ⭐ DIAG: NLOG_DIAG=1 启用写入错位/加载追踪探针.
pub(crate) fn diag_enabled() -> bool {
    use std::sync::OnceLock;
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var("NLOG_DIAG").is_ok_and(|v| v == "1"))
}

// =====================================================================
// NowChunks: 写缓冲 (LSM 风格)
// =====================================================================

/// 单个 1MB chunk 的内存缓冲.
///
/// ⭐ 数组化重构 (2026-07-26): data + vpid 表 + 计数合并为一个结构
/// (物理相邻, cache 友好), 替代原来的 ChunkBuf + 独立 vpid_maps 嵌套 BTreeMap.
/// **无 dirty 标记**: 驻留即待写 (纯 COW 设计, swap 后同 chunk 不再回插).
#[derive(Clone)]
pub(super) struct ChunkBuf {
    pub(super) data: Box<[u8; CHUNK_SIZE]>,
    /// Homogeneous runtime page size for this chunk.
    pub(super) page_size: u16,
    /// page_idx → vpid. `VPID_UNSET` = 未写 (vpid 0 是 META, 合法值不可作哨兵).
    pub(super) vpids: Vec<u64>,
    /// 已写 page 数 (O(1) is_chunk_full).
    pub(super) page_count: u16,
}

/// vpids 数组的"未写"哨兵 (vpid 0 合法, 用 u64::MAX).
pub(super) const VPID_UNSET: u64 = u64::MAX;

impl ChunkBuf {
    pub(super) fn new(page_size: usize) -> Self {
        assert!(page_size >= PAGE_SIZE || page_size == 4 * 1024 || page_size == 8 * 1024);
        let capacity = pages_per_chunk_for(page_size);
        Self {
            // ⭐ 修复: `Box::new([0u8; CHUNK_SIZE])` 会在栈上构造 1MB 数组再 memcpy 到堆,
            // 深层 async 调用链 (pager::submit → load_full_view → ChunkBuf::new) 内联叠加时
            // 吃光默认 8MB 测试线程栈 → SIGABRT stack overflow (list_ops_tests 复现).
            // `vec![0u8; CHUNK_SIZE]` 直接在堆上分配+清零, 栈上仅 Vec 头 (24B).
            data: vec![0u8; CHUNK_SIZE]
                .into_boxed_slice()
                .try_into()
                .expect("exact CHUNK_SIZE"),
            page_size: page_size as u16,
            vpids: vec![VPID_UNSET; capacity],
            page_count: 0,
        }
    }

    pub(super) fn capacity(&self) -> usize {
        self.vpids.len()
    }

    /// 记录 page_idx 已写 (首次写时 page_count += 1).
    pub(super) fn mark_written(&mut self, page_idx: u16, vpid: u64) {
        let i = page_idx as usize;
        if self.vpids[i] == VPID_UNSET {
            self.page_count += 1;
        }
        self.vpids[i] = vpid;
    }

    /// 把 runtime-sized page 写到 chunk 内 page_idx 位置 (caller 原始字节, 不写 header).
    pub(super) fn write_page(&mut self, page_idx: u16, data: &[u8]) {
        assert_eq!(
            data.len(),
            self.page_size as usize,
            "chunk/page size mismatch"
        );
        debug_assert!((page_idx as usize) < self.capacity());
        let off = page_idx as usize * self.page_size as usize;
        self.data[off..off + data.len()].copy_from_slice(data);
        let i = page_idx as usize;
        if self.vpids[i] == VPID_UNSET {
            self.page_count += 1;
            self.vpids[i] = 0;
        }
    }

    /// ⭐ 写 page 字节到 chunk 内 page_idx 位置. **保留 caller's [0..0x28] 完整
    /// header 区域**, 仅当 page_type != Internal 时覆盖 vpid 字段 (8B at [0x18..0x20]).
    ///
    /// **设计原则 (修正 2026-07-21)**: caller 是 page header 的事实源. Pager 只
    /// 负责 (a) 把 caller 字节 memcpy 到 chunk, (b) 对于 **非 Internal** page 类型,
    /// 自动把分配的 vpid 写到 caller header 的 vpid 字段 (防止 caller 忘了 set).
    /// 其他 header 字段 (magic / page_type / key_count / free_off / version 等)
    /// caller 自行负责, 不应被 Pager 覆盖.
    ///
    /// **⭐ Internal page 特殊处理**: page crate 的 `internal_child` 用 [0x18..0x20]
    /// (page_vpid header 字段) 作为内部节点的 `first_child` (因为 internal page 没有
    /// "child at index -1" 的哨兵 item). 如果 Pager 强制覆盖这个字段, 每次 write
    /// 后 first_child 会丢失 (变成 page 自己的 vpid), 导致 internal_child 永远返回
    /// 自己, 形成死循环. 因此 Internal page 的 vpid 字段 caller 必须自己用
    /// `page_set_vpid(page, first_child_vpid)` 设置, Pager 不会覆盖.
    ///
    /// **典型 caller**:
    /// - `Pager::create` / `Pager::write_page`: caller 传 [u8; PAGE_SIZE],
    ///   page header 由 caller 保证
    /// - **Internal page**: caller 调 `page_set_vpid(page, first_child)` 设置首个子节点
    /// - **Leaf/Meta page**: caller 可选调 `page_set_vpid`, 不设则 Pager 帮忙填
    pub(super) fn write_page_with_header(&mut self, page_idx: u16, vpid: u64, data: &[u8]) {
        use page::PageType;
        assert_eq!(
            data.len(),
            self.page_size as usize,
            "chunk/page size mismatch"
        );
        debug_assert!((page_idx as usize) < self.capacity());
        let off = page_idx as usize * self.page_size as usize;
        // ⭐ DIAG: 检测 MetaPage 数据写入非 page_idx 0 (写入错位)
        if diag_enabled() && data[4] == PageType::Meta as u8 && page_idx != 0 {
            eprintln!(
                "[DIAG-CORRUPT] MetaPage data (type=1) written to page_idx={page_idx} vpid={vpid}!\n\
                 backtrace:\n{:?}",
                std::backtrace::Backtrace::force_capture()
            );
        }
        // 完整 memcpy caller 字节 (含完整 [0..0x28] header)
        self.data[off..off + data.len()].copy_from_slice(data);
        // ⭐ 仅当 page_type != Internal 时, 自动覆盖 vpid 字段.
        // Internal page 的 vpid 字段被 page crate 复用作 first_child, 必须保留 caller 设置.
        let page_type_byte = self.data[off + 4];
        if page_type_byte != PageType::Internal as u8 {
            self.data[off + 0x18..off + 0x20].copy_from_slice(&vpid.to_le_bytes());
        }
        // ⭐ 审计 P2 (2026-10-17): 页校验和 — 所有字节定稿后 (含上面补的 vpid)
        // 统一在此计算. 这是页字节进入 chunk 缓冲的唯一入口, 因此所有写路径
        // (insert/update/split/COW/MetaPage) 都自动覆盖; 读路径在磁盘→内存
        // 边界上验证 (见 pager::read).
        page::page_set_checksum(&mut self.data[off..off + data.len()]);
        self.mark_written(page_idx, vpid);
    }
}

/// NowChunks: 多 chunk 的写缓冲.
///
/// ⭐ 数组化重构 (2026-07-26): chunk 地址空间天然连续
/// (`file_id × 256 chunk × 64 page`), 用二级数组索引替代 BTreeMap:
/// - 外层 `Vec<FileBuf>` 按 file_id 线性查 (单 shard 几乎永远 1 项)
/// - 内层 `Vec<Option<ChunkBuf>>` 索引 = chunk_idx, O(1) 直查
///
/// **无 dirty 标记**: 驻留即待写. 满 chunk swap = take 移出 (不回插),
/// 之后该 chunk 内 vpid 更新走纯 COW alloc 新 pid (meta 是 source of truth).
/// (旧版用 BTreeMap 是为规避 hashbrown SSE2 UB, 数组无此问题.)
pub struct NowChunks {
    files: Vec<FileBuf>,
}

pub(super) struct FileBuf {
    pub(super) file_id: u32,
    /// 索引 = chunk_idx (0..256), 懒扩容到写到的最大 idx.
    pub(super) chunks: Vec<Option<ChunkBuf>>,
}

impl FileBuf {
    pub(super) fn new(file_id: u32) -> Self {
        Self {
            file_id,
            chunks: Vec::new(),
        }
    }

    pub(super) fn slot(&self, chunk_idx: u8) -> Option<&ChunkBuf> {
        self.chunks.get(chunk_idx as usize).and_then(|s| s.as_ref())
    }

    pub(super) fn slot_mut_or_insert(&mut self, chunk_idx: u8, page_size: usize) -> &mut ChunkBuf {
        let i = chunk_idx as usize;
        if self.chunks.len() <= i {
            self.chunks.resize_with(i + 1, || None);
        }
        self.chunks[i].get_or_insert_with(|| ChunkBuf::new(page_size))
    }

    pub(super) fn take(&mut self, chunk_idx: u8) -> Option<ChunkBuf> {
        self.chunks
            .get_mut(chunk_idx as usize)
            .and_then(|s| s.take())
    }

    pub(super) fn resident_count(&self) -> usize {
        self.chunks.iter().flatten().count()
    }
}
