use crate::types::{DEFAULT_DB_ID, DbId, PageKey};

/// 标识一个 1MB chunk 的 key.
///
/// **T12.9 加 db 字段**: 单 ShardManager 内部 ChunkList 单例, 跨 db 共享
/// 8MB LRU 容量. 不同 db 物理隔离 (独立 file_id 命名空间).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ChunkKey {
    pub db: DbId,
    pub file_id: u32,
    pub chunk_idx: u8,
}

impl ChunkKey {
    /// compat: 创建 db=0 的 ChunkKey.
    pub fn new_legacy(file_id: u32, chunk_idx: u8) -> Self {
        Self {
            db: DEFAULT_DB_ID,
            file_id,
            chunk_idx,
        }
    }
}

impl From<PageKey> for ChunkKey {
    fn from(pk: PageKey) -> Self {
        // PageKey 没有 db 字段, 假设是默认 db (compat)
        Self {
            db: DEFAULT_DB_ID,
            file_id: pk.file_id,
            chunk_idx: pk.chunk_idx,
        }
    }
}

impl From<ChunkKey> for PageKey {
    fn from(ck: ChunkKey) -> Self {
        Self {
            file_id: ck.file_id,
            chunk_idx: ck.chunk_idx,
        }
    }
}
