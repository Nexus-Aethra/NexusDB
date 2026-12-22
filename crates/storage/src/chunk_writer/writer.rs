use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io;
use std::path::{Path, PathBuf};

use crate::types::{
    BLOCK_SIZE, CHUNK_SIZE, DEFAULT_DB_ID, DbId, PAGE_SIZE, PAGES_PER_CHUNK, PageKey,
    pages_per_chunk_for, pid_size_code,
};

/// 持有 .block fd, 把 WriteHandle (1MB chunk) 同步落盘 + 更新 MetaCache.
///
/// 第一版用 std::fs 同步 IO (pwrite_at + fsync). T11 polish 接 scheduler::io_ops::write/fsync.
///
/// **限制**: 同步 IO 期间阻塞调度线程. 实际生产应换成 io_uring.
///
/// **T12.10 多 db 隔离**: 内部 `block_paths: HashMap<(DbId, u32), PathBuf>` 维护
/// per-(db, file_id) 路径. 兼容 API (compat) 走 db=0 + file_id=0.
pub struct ChunkWriter {
    /// ⭐ T12.10: per-(db, file_id) 路径. key 是 (db_id, file_id) 对.
    pub(super) block_paths: HashMap<(DbId, u32), PathBuf>,
    /// 预分配的 pending chunk (累计 bytes). 单线程, 一次只 hold 一个 chunk.
    pub(super) current: Vec<u8>,
    /// pending entries: (vpid, page_idx_in_chunk)
    pub(super) pending_entries: Vec<(u64, u16)>,
    /// 当前 chunk 的 (db, file_id, chunk_idx), 用于决定写到 disk 的 offset
    pub(super) current_key: (DbId, u32, u8),
    /// 当前 pending chunk 的 runtime page size 和槽位数.
    pub(super) current_page_size: usize,
    pub(super) current_capacity: usize,
    /// 已接触 chunk 的 homogeneous page-size 约束, flush 后仍保留.
    pub(super) chunk_page_sizes: HashMap<(DbId, u32, u8), usize>,
    /// chunk 内 page 写入顺序: next_page_in_chunk (0..=capacity).
    pub(super) next_page_in_chunk: usize,
}

impl ChunkWriter {
    pub fn new(block_path: &Path) -> io::Result<Self> {
        // 预分配 10MB (单 shard 单 .block 文件)
        // 重要: truncate(false) — 不能 truncate(true), 否则 reopen 时会清空已存在
        // 的 .block 文件 (所有 chunk data + MetaPage 都丢失)
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(block_path)?;
        f.set_len(BLOCK_SIZE as u64)?;
        drop(f);

        let mut block_paths = HashMap::new();
        block_paths.insert((DEFAULT_DB_ID, 0), block_path.to_path_buf());
        Ok(Self {
            block_paths,
            current: Vec::with_capacity(CHUNK_SIZE),
            pending_entries: Vec::new(),
            current_key: (DEFAULT_DB_ID, 0, 0),
            current_page_size: PAGE_SIZE,
            current_capacity: PAGES_PER_CHUNK,
            chunk_page_sizes: HashMap::new(),
            next_page_in_chunk: 0,
        })
    }

    /// ⭐ T12.10: 注册 per-(db, file_id) block 路径.
    /// caller (Pager::open) 在 open 时为每个 db 注册自己的 .block 路径.
    /// 路径由 `block_root/{db_name}/shard_{N}/block_file_id` 决定.
    pub fn register_db_block(&mut self, db: DbId, file_id: u32, path: PathBuf) -> io::Result<()> {
        if !path.exists() {
            // ⭐ 先创建父目录 (T12.16 polish: Pager::open 会预先 mkdir -p,
            // 这里兜底保证 register 不会因父目录缺失而失败).
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            // 创建并预分配 10MB
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)?;
            f.set_len(BLOCK_SIZE as u64)?;
            drop(f);
        }
        self.block_paths.insert((db, file_id), path);
        Ok(())
    }

    /// ⭐ 测试 helper: 列出所有注册的 (db, file_id).
    pub fn registered_files(&self) -> Vec<(DbId, u32)> {
        let mut v: Vec<(DbId, u32)> = self.block_paths.keys().copied().collect();
        v.sort();
        v
    }

    /// 加一个 page 进 pending queue. 自动分配 page_idx (同 chunk 内顺序).
    ///
    /// 兼容入口: 页长来自 `PageBuf`, 非法大小/顺序/混页返回 panic. 新代码宜用
    /// [`Self::enqueue_sized`] 获取可处理的错误.
    pub fn enqueue(
        &mut self,
        vpid: u64,
        data: impl Into<crate::page_pool::PageBuf>,
        target_key: PageKey,
        page_idx_in_chunk: u8,
    ) {
        self.enqueue_sized(vpid, data.into(), target_key, page_idx_in_chunk as u16)
            .expect("ChunkWriter::enqueue rejected page");
    }

    /// 加一个 runtime-sized page 进 pending queue, 显式校验 chunk 不变量.
    ///
    /// 直接接收已构造的 [`crate::page_pool::PageBuf`], 避免在 fallible 入口内
    /// 执行可能 panic 的 `Vec -> PageBuf` 转换. 同一个 `(db, file_id, chunk_idx)`
    /// 只能使用一种页长; pending 非空时也不能切换 chunk. chunk 满后 caller 必须先
    /// [`Self::flush`], 再写下一 chunk.
    pub fn enqueue_sized(
        &mut self,
        vpid: u64,
        data: crate::page_pool::PageBuf,
        target_key: PageKey,
        page_idx_in_chunk: u16,
    ) -> io::Result<()> {
        let page_size = data.page_size();
        if pid_size_code(page_size).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported ChunkWriter page size: {page_size}"),
            ));
        }
        let capacity = pages_per_chunk_for(page_size);
        let page_idx = page_idx_in_chunk as usize;
        if page_idx >= capacity {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "page_idx {page_idx} exceeds capacity {capacity} for page_size {page_size}"
                ),
            ));
        }

        // ⭐ T12.10: 适配 (db, file_id) 维度. 兼容: target_key 转 (db=0, file_id=target_key.file_id).
        let target_full_key = (DEFAULT_DB_ID, target_key.file_id, target_key.chunk_idx);
        if let Some(&expected_page_size) = self.chunk_page_sizes.get(&target_full_key)
            && expected_page_size != page_size
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "chunk {target_full_key:?} is homogeneous at {expected_page_size} bytes, got {page_size}"
                ),
            ));
        }

        if !self.pending_entries.is_empty() {
            if target_full_key != self.current_key {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "cannot switch from chunk {:?} to {target_full_key:?} before flush",
                        self.current_key
                    ),
                ));
            }
            if page_size != self.current_page_size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "pending chunk page size mismatch: expected {}, got {page_size}",
                        self.current_page_size
                    ),
                ));
            }
            if self.next_page_in_chunk >= self.current_capacity {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "chunk full, caller should flush before enqueue",
                ));
            }
            if page_idx != self.next_page_in_chunk {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "page_idx_in_chunk must be sequential: expected {}, got {page_idx}",
                        self.next_page_in_chunk
                    ),
                ));
            }
        } else {
            self.current_key = target_full_key;
            self.current_page_size = page_size;
            self.current_capacity = capacity;
        }

        let off = page_idx * page_size;
        let end = off + page_size;
        if self.current.len() < end {
            self.current.resize(end, 0);
        }
        self.current[off..end].copy_from_slice(data.as_bytes());
        self.pending_entries.push((vpid, page_idx_in_chunk));
        self.chunk_page_sizes
            .entry(target_full_key)
            .or_insert(page_size);
        self.next_page_in_chunk += 1;
        Ok(())
    }
}
