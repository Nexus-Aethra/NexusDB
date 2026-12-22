use std::collections::{HashMap, HashSet, VecDeque};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::types::{DbId, PageKey};

use super::key::ChunkKey;
use super::page_lru::{PageCacheKey, PageLru, PromotionCandidate};

/// 1MB chunk 的 LRU 缓存.
///
/// **不变量**:
/// - 所有 chunk 字节**只读** (通过 Arc 共享, 不可变)
/// - 容量固定, 满时 LRU 淘汰最旧
/// - 多 reader 拿到 Arc clone 后可并发读 (无 Mutex, 字节不会变)
///
/// ⚠️ chunk 是 `Vec<u8>` 而非 `Box<[u8; CHUNK_SIZE]>`, 因为 WriteQueue 移交过来的字节是 Vec<u8>.
/// LRU 不会 mutate 这些字节, 所以没有越界风险.
pub struct ChunkList {
    pub(super) capacity: usize,
    /// key → Arc<ChunkBuf> 映射. Arc clone 共享同一 chunk 字节.
    pub(super) map: HashMap<ChunkKey, Arc<Vec<u8>>>,
    /// LRU order: front = 最新访问, back = 最旧访问.
    pub(super) order: VecDeque<ChunkKey>,
    /// The page tier belongs to the same cache owner as the chunk tier.  A
    /// page is keyed by physical location, so a COW remap cannot reuse an old
    /// vpid entry accidentally.
    pub(super) pages: PageLru,
    /// Per-chunk page-miss counters drive asynchronous promotion.  They live
    /// with both cache tiers so the policy sees page and chunk residency.
    pub(super) promotion_misses: HashMap<ChunkKey, PromotionCandidate>,
    pub(super) promotion_pending: HashSet<ChunkKey>,
    pub(super) promotion_queue: VecDeque<ChunkKey>,
    pub(super) last_promotion_start: Option<Instant>,
    pub(super) page_miss_epoch: u64,
}

impl ChunkList {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            map: HashMap::new(),
            order: VecDeque::new(),
            pages: PageLru::from_env(),
            promotion_misses: HashMap::new(),
            promotion_pending: HashSet::new(),
            promotion_queue: VecDeque::new(),
            last_promotion_start: None,
            page_miss_epoch: 0,
        }
    }

    /// Page-tier lookup.  The chunk and page tiers share one owner but have
    /// independent LRU chains because their eviction units differ by 64x.
    pub fn peek_page(&mut self, key: PageKey, page_idx: u16, page_size: usize) -> Option<&[u8]> {
        self.pages.get(PageCacheKey {
            chunk: key.into(),
            page_idx,
            page_size: page_size as u16,
        })
    }

    /// Admit a page that paid a disk miss.  We do not promote every page from
    /// a chunk hit: that would turn scans into 16KiB allocations.
    pub fn admit_page(&mut self, key: PageKey, page_idx: u16, bytes: &[u8]) {
        self.pages.insert(
            PageCacheKey {
                chunk: key.into(),
                page_idx,
                page_size: bytes.len() as u16,
            },
            bytes,
        );
    }

    /// Update a resident page after an in-place nowchunk overwrite.  Returns
    /// false for cold pages so random writes do not allocate cache frames.
    pub fn refresh_page_if_present(&mut self, key: PageKey, page_idx: u16, bytes: &[u8]) -> bool {
        let page = PageCacheKey {
            chunk: key.into(),
            page_idx,
            page_size: bytes.len() as u16,
        };
        if self.pages.entries.contains_key(&page) {
            self.pages.insert(page, bytes);
            true
        } else {
            false
        }
    }

    pub fn invalidate_page(&mut self, key: PageKey, page_idx: u16, page_size: usize) {
        self.pages.remove(PageCacheKey {
            chunk: key.into(),
            page_idx,
            page_size: page_size as u16,
        });
    }

    /// Record a page-tier miss.  Candidate age is measured in intervening
    /// misses rather than wall time: an idle shard keeps useful locality
    /// evidence, while a busy random workload naturally ages it out.
    pub fn note_page_miss(&mut self, key: PageKey, page_idx: u16) {
        let chunk: ChunkKey = key.into();
        if self.map.contains_key(&chunk) || self.promotion_pending.contains(&chunk) {
            return;
        }
        const MAX_CANDIDATES: usize = 256;
        let threshold = std::env::var("NEXUS_CHUNK_PROMOTE_MISSES")
            .ok()
            .and_then(|value| value.parse::<u8>().ok())
            .unwrap_or(4)
            .clamp(2, 16);
        let max_gap = std::env::var("NEXUS_CHUNK_PROMOTE_MISS_GAP")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(512)
            .clamp(32, 65_536);
        self.page_miss_epoch = self.page_miss_epoch.wrapping_add(1);
        let epoch = self.page_miss_epoch;
        if self.promotion_misses.len() >= MAX_CANDIDATES
            && !self.promotion_misses.contains_key(&chunk)
        {
            // Candidates are hints only.  Bounded memory is more important
            // than retaining ancient random-access history.
            self.promotion_misses.clear();
        }
        let candidate = self
            .promotion_misses
            .entry(chunk)
            .or_insert(PromotionCandidate {
                seen_pages: HashSet::new(),
                last_seen_epoch: epoch,
            });
        if epoch.wrapping_sub(candidate.last_seen_epoch) > max_gap {
            candidate.seen_pages.clear();
        }
        candidate.seen_pages.insert(page_idx);
        candidate.last_seen_epoch = epoch;
        if candidate.seen_pages.len() >= threshold as usize {
            self.promotion_misses.remove(&chunk);
            self.promotion_pending.insert(chunk);
            self.promotion_queue.push_back(chunk);
        }
    }

    pub fn take_promotion(&mut self) -> Option<PageKey> {
        let min_interval = Duration::from_millis(
            std::env::var("NEXUS_CHUNK_PROMOTE_MIN_INTERVAL_MS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(25)
                .clamp(1, 1_000),
        );
        if self
            .last_promotion_start
            .is_some_and(|last| last.elapsed() < min_interval)
        {
            return None;
        }
        let key = self.promotion_queue.pop_front()?;
        self.last_promotion_start = Some(Instant::now());
        Some(key.into())
    }

    pub fn complete_promotion(&mut self, key: PageKey, chunk: Option<Vec<u8>>) {
        let chunk_key: ChunkKey = key.into();
        self.promotion_pending.remove(&chunk_key);
        if self.map.contains_key(&chunk_key) {
            return;
        }
        if let Some(bytes) = chunk {
            self.insert(chunk_key, bytes);
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// 当前 LRU order (front=最新, back=最旧). 供测试 + 调试用.
    pub fn order(&self) -> Vec<ChunkKey> {
        self.order.iter().copied().collect()
    }

    pub fn contains(&self, key: &ChunkKey) -> bool {
        self.map.contains_key(key)
    }

    /// ⭐ T12.9: db-aware contains (兼容旧 API: 走 db=0).
    pub fn contains_db(&self, db: DbId, file_id: u32, chunk_idx: u8) -> bool {
        let k = ChunkKey {
            db,
            file_id,
            chunk_idx,
        };
        self.map.contains_key(&k)
    }

    /// ⭐ 测试 helper: 列出某 db 的所有 keys.
    pub fn keys_for_db(&self, db: DbId) -> Vec<ChunkKey> {
        self.map.keys().filter(|k| k.db == db).copied().collect()
    }
}

// 抑制 dead_code warning (Rc 没在生产代码用到但导入可留以扩展)
#[allow(dead_code)]
fn _rc_dummy() -> Rc<()> {
    Rc::new(())
}
