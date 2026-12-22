use crate::types::{CHUNK_SIZE, PageKey};

use super::chunk_buf::{ChunkBuf, FileBuf, VPID_UNSET, diag_enabled};
use super::queue::{WriteHandle, WriteQueue};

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

impl NowChunks {
    pub fn new() -> Self {
        Self { files: Vec::new() }
    }

    fn file(&self, file_id: u32) -> Option<&FileBuf> {
        self.files.iter().find(|f| f.file_id == file_id)
    }

    fn file_mut_or_insert(&mut self, file_id: u32) -> &mut FileBuf {
        if let Some(pos) = self.files.iter().position(|f| f.file_id == file_id) {
            &mut self.files[pos]
        } else {
            self.files.push(FileBuf::new(file_id));
            self.files.last_mut().expect("just pushed")
        }
    }

    /// 写一个 runtime-sized page 到指定 chunk/page_idx. 不存在的 chunk 自动创建 (lazy alloc).
    pub fn write_page(&mut self, key: PageKey, page_idx: u16, data: impl AsRef<[u8]>) {
        let data = data.as_ref();
        self.file_mut_or_insert(key.file_id)
            .slot_mut_or_insert(key.chunk_idx, data.len())
            .write_page(page_idx, data);
    }

    /// ⭐ 写一个 page 同时记录 vpid (用于 flush 时构造 page header).
    /// 这是 Pager::PageWriteBatch::submit 用的接口.
    ///
    /// **写 header 到 caller 字节 [0..0x28]** (DESIGN §4.2.3, 40B header):
    /// - [0..4]   magic "LCBP"
    /// - [4]      page_type = 3 (Leaf, TDD 简化)
    /// - [0x14..0x18] version = 1
    /// - [0x18..0x20] vpid LE
    ///
    /// caller 字节应假设 [0..0x28] 是 header 区域 (被覆盖), 数据写在 [0x28..PAGE_SIZE].
    pub fn write_page_with_vpid(&mut self, key: PageKey, page_idx: u16, vpid: u64, data: &[u8]) {
        // ⭐ DIAG: 检测非 MetaPage 写入 chunk(0,0) page_idx=0 (覆写 MetaPage)
        if diag_enabled() && key.file_id == 0 && key.chunk_idx == 0 && page_idx == 0 && data[4] != 1
        // page_type != Meta
        {
            eprintln!(
                "[DIAG-META-OVERWRITE] vpid={vpid} writing type={} to chunk(0,0) page_idx=0!\n\
                 backtrace:\n{:?}",
                data[4],
                std::backtrace::Backtrace::force_capture()
            );
        }
        self.file_mut_or_insert(key.file_id)
            .slot_mut_or_insert(key.chunk_idx, data.len())
            .write_page_with_header(page_idx, vpid, data);
    }

    /// Runtime page size recorded for a resident chunk.
    pub fn chunk_page_size(&self, key: PageKey) -> Option<usize> {
        self.file(key.file_id)
            .and_then(|f| f.slot(key.chunk_idx))
            .map(|c| c.page_size as usize)
    }

    /// ⭐ 读 peek: 返回 `Some(&[u8; CHUNK_SIZE])` if chunk 在 nowchunks 内存中, 否则 None.
    /// 这是 Pager 多源查找的"nowchunks first"路径 (DESIGN §3.0.4).
    pub fn peek_chunk(&self, key: PageKey) -> Option<&[u8; CHUNK_SIZE]> {
        self.file(key.file_id)
            .and_then(|f| f.slot(key.chunk_idx))
            .map(|c| &*c.data)
    }

    /// ⭐ flush/swap 路径: take 走整个 chunk (驻留移出, 不回插).
    /// 返回的 Box 含 chunk 完整 1MB 视图 (所有已写 page 的最新数据).
    pub fn take_chunk_box(&mut self, key: PageKey) -> Option<Box<[u8; CHUNK_SIZE]>> {
        // ⭐ DIAG: 追踪 chunk 从 nowchunks 移出 (bad page type 根因定位)
        if diag_enabled() && key.file_id == 0 && key.chunk_idx == 0 {
            eprintln!(
                "[DIAG-TAKE-CHUNK] key={key:?} page_count={}\nbacktrace:\n{:?}",
                self.file(key.file_id)
                    .and_then(|f| f.slot(key.chunk_idx))
                    .map(|c| c.page_count)
                    .unwrap_or(0),
                std::backtrace::Backtrace::force_capture()
            );
        }
        self.files
            .iter_mut()
            .find(|f| f.file_id == key.file_id)
            .and_then(|f| f.take(key.chunk_idx))
            .map(|c| c.data)
    }

    /// ⭐ 取走并返回 chunk 的 vpid map (page_idx → vpid). 用于 flush 时构造 page header.
    /// 返回 `Vec<(page_idx, vpid)>` 按 page_idx 升序.
    ///
    /// ⭐ 数组化后 vpids 已内联在 ChunkBuf, take_chunk_box 后 chunk 已移除,
    /// 本方法对已 take 的 chunk 返回空 (兼容旧调用顺序: 先 take 后 drain).
    pub fn drain_vpid_map_for_chunk(&mut self, key: PageKey) -> Vec<(u16, u64)> {
        match self
            .files
            .iter()
            .find(|f| f.file_id == key.file_id)
            .and_then(|f| f.slot(key.chunk_idx))
        {
            Some(c) => c
                .vpids
                .iter()
                .enumerate()
                .filter(|(_, v)| **v != VPID_UNSET)
                .map(|(i, v)| (i as u16, *v))
                .collect(),
            None => Vec::new(),
        }
    }

    /// ⭐ 全部驻留 chunk 的 key (驻留即待刷; 替代旧 dirty_keys — 无 dirty 概念).
    /// 返回顺序天然按 (file_id, chunk_idx) 升序 (顺序写盘友好).
    pub fn resident_keys(&self) -> Vec<PageKey> {
        let mut keys = Vec::new();
        for f in &self.files {
            for (idx, slot) in f.chunks.iter().enumerate() {
                if slot.is_some() {
                    keys.push(PageKey {
                        file_id: f.file_id,
                        chunk_idx: idx as u8,
                    });
                }
            }
        }
        keys
    }

    /// 兼容旧名: 驻留即待刷.
    pub fn dirty_keys(&self) -> Vec<PageKey> {
        self.resident_keys()
    }

    /// 兼容旧名: 驻留 chunk 数.
    pub fn dirty_count(&self) -> usize {
        self.len()
    }

    /// 总驻留 chunk 数.
    pub fn len(&self) -> usize {
        self.files.iter().map(|f| f.resident_count()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// chunk 内已写入的 page 数 (O(1), ChunkBuf 内联计数).
    pub fn chunk_page_count(&self, key: PageKey) -> usize {
        self.file(key.file_id)
            .and_then(|f| f.slot(key.chunk_idx))
            .map_or(0, |c| c.page_count as usize)
    }

    /// Check whether a homogeneous chunk has filled all of its runtime slots.
    pub fn is_chunk_full(&self, key: PageKey) -> bool {
        self.file(key.file_id)
            .and_then(|f| f.slot(key.chunk_idx))
            .is_some_and(|c| c.page_count as usize >= c.capacity())
    }

    /// 取走整个 chunk 的 owned bytes (兼容接口, 测试用).
    pub fn take_chunk(&mut self, key: PageKey) -> Option<Vec<u8>> {
        self.take_chunk_box(key).map(|b| b.to_vec())
    }

    /// ⭐ G3: 为复用的 free chunk 创建空视图占位.
    ///
    /// 复用 chunk 的磁盘历史内容全部无效 (全死 + meta 已确认), submit 的
    /// 驻留兜底不应从 disk 加载旧死页视图 (否则 page_count 立刻满 →
    /// 新写无槽可用). 空 ChunkBuf 从零开始增量写.
    pub fn insert_empty(&mut self, key: PageKey, page_size: usize) {
        let file = self.file_mut_or_insert(key.file_id);
        let idx = key.chunk_idx as usize;
        if file.chunks.len() <= idx {
            file.chunks.resize_with(idx + 1, || None);
        }
        file.chunks[idx] = Some(ChunkBuf::new(page_size));
    }

    /// ⭐ reopen 兜底: 加载磁盘上半满 chunk 的完整视图, 供后续增量写.
    ///
    /// 扫描 64 个 page header (magic "LCBP" + vpid 字段) 重建 vpids/page_count,
    /// 保证 is_chunk_full 在 reopen 后仍正确 (否则该 chunk 永远不触发满 swap).
    pub fn load_full_view(&mut self, key: PageKey, data: Vec<u8>, page_size: usize) {
        assert_eq!(data.len(), CHUNK_SIZE, "chunk bytes must be CHUNK_SIZE");
        let mut buf = ChunkBuf::new(page_size);
        buf.data.copy_from_slice(&data);
        for i in 0..buf.capacity() {
            let off = i * page_size;
            // page 自描述: magic "LCBP" 判存在, vpid 在 [0x18..0x20]
            if &buf.data[off..off + 4] == b"LCBP" {
                let vpid =
                    u64::from_le_bytes(buf.data[off + 0x18..off + 0x20].try_into().expect("8B"));
                buf.vpids[i] = vpid;
                buf.page_count += 1;
            }
        }
        // ⭐ DIAG: 追踪 chunk 加载 (定位写入错位根因)
        if diag_enabled() {
            let existing = self
                .file(key.file_id)
                .and_then(|f| f.slot(key.chunk_idx))
                .map(|c| c.page_count);
            // 特别检查 chunk(0,0) page_idx=0 是否为 MetaPage
            let p0_type = if key.file_id == 0 && key.chunk_idx == 0 {
                format!("loaded_p0_type={}", buf.data[4])
            } else {
                String::new()
            };
            eprintln!(
                "[DIAG-LOAD] load_full_view key={key:?} new_page_count={} existing_page_count={existing:?} {p0_type}\n\
                 backtrace:\n{:?}",
                buf.page_count,
                std::backtrace::Backtrace::force_capture()
            );
        }
        let file = self.file_mut_or_insert(key.file_id);
        let idx = key.chunk_idx as usize;
        if file.chunks.len() <= idx {
            file.chunks.resize_with(idx + 1, || None);
        }
        file.chunks[idx] = Some(buf);
    }

    /// ⭐ 把所有驻留 chunks 移到 WriteQueue (驻留即待写, 无 dirty 过滤).
    /// drained 后 nowchunks 空 (lazy alloc 下次写时重建).
    pub fn drain_dirty(&mut self) -> WriteQueue {
        let mut wq = WriteQueue::new();
        for key in self.resident_keys() {
            if let Some(data) = self.take_chunk_box(key) {
                wq.enqueue(WriteHandle::new(key, data.to_vec()));
            }
        }
        wq
    }
}

impl Default for NowChunks {
    fn default() -> Self {
        Self::new()
    }
}
