use crate::types::*;

#[test]
fn pid_location_is_8_bytes_packed_via_storage() {
    // ⭐ storage 层重新导出 PidLocation, 必须仍是 packed 8B
    assert_eq!(std::mem::size_of::<PidLocation>(), 8);
    assert_eq!(std::mem::align_of::<PidLocation>(), 1);
    assert_eq!(SLOTS_PER_INDEX, 131072, "1MB / 8B = 128K = 131072 slot");
}

#[test]
fn pid_to_offset_chunk_aligned() {
    let pid = PidLocation {
        file_id: 0,
        chunk_idx: 5,
        page_idx: 3,
        flags: 0,
    };
    let off = pid_to_offset(&pid);
    // 5 chunks + 3 pages
    assert_eq!(off, 5 * CHUNK_SIZE as u64 + 3 * PAGE_SIZE as u64);
}

#[test]
fn pid_to_offset_block_aware() {
    // file 0 vs file 1 差 BLOCK_SIZE
    let p0 = PidLocation {
        file_id: 0,
        chunk_idx: 0,
        page_idx: 0,
        flags: 0,
    };
    let p1 = PidLocation {
        file_id: 1,
        chunk_idx: 0,
        page_idx: 0,
        flags: 0,
    };
    assert_eq!(pid_to_offset(&p1) - pid_to_offset(&p0), BLOCK_SIZE as u64);
}

#[test]
fn pid_to_chunk_offset_strips_page_idx() {
    let p0 = PidLocation {
        file_id: 0,
        chunk_idx: 5,
        page_idx: 0,
        flags: 0,
    };
    let p63 = PidLocation {
        file_id: 0,
        chunk_idx: 5,
        page_idx: 63,
        flags: 0,
    };
    assert_eq!(pid_to_chunk_offset(&p0), pid_to_chunk_offset(&p63));
    assert_eq!(pid_to_chunk_offset(&p0), 5 * CHUNK_SIZE as u64);
}

#[test]
fn offset_to_pid_round_trip() {
    let original = PidLocation {
        file_id: 42,
        chunk_idx: 7,
        page_idx: 11,
        flags: 0,
    };
    let bytes = original.to_bytes();
    let restored = PidLocation::from_bytes(&bytes);
    assert_eq!(original, restored);
    // 通过 offset_to_pid 重建应等价
    let rebuilt = offset_to_pid(42, 7, 11);
    assert_eq!(rebuilt.file_id(), 42);
    assert_eq!(rebuilt.chunk_idx(), 7);
    assert_eq!(rebuilt.page_idx(), 11);
    assert_eq!(rebuilt.flags(), PID_ALIVE);
}

#[test]
fn vpid_log_entry_is_16_bytes() {
    assert_eq!(std::mem::size_of::<VpidLogEntry>(), 16);
}

#[test]
fn runtime_page_size_codes_offsets_and_bounds() {
    for page_size in [4096usize, 8192, 16384, 32768] {
        let capacity = pages_per_chunk_for(page_size);
        let last = offset_to_pid_sized(2, 3, (capacity - 1) as u16, page_size);
        assert_eq!(pid_page_size(&last), page_size);
        assert_eq!(pid_page_idx_checked(&last), Some((capacity - 1) as u16));
        assert_eq!(
            pid_to_offset(&last),
            2 * BLOCK_SIZE as u64
                + 3 * CHUNK_SIZE as u64
                + (capacity - 1) as u64 * page_size as u64
        );
        let overflow = offset_to_pid_sized(2, 3, capacity as u16, page_size);
        assert_eq!(pid_page_idx_checked(&overflow), None);
    }
    let legacy = PidLocation {
        file_id: 0,
        chunk_idx: 0,
        page_idx: 1,
        flags: PID_ALIVE,
    };
    assert_eq!(pid_page_size(&legacy), PAGE_SIZE);
    let flagged = pid_with_page_size(legacy, 8192);
    assert_eq!(flagged.flags() & PID_ALIVE, PID_ALIVE);
    assert_eq!(pid_page_size(&flagged), 8192);
}

#[test]
fn chunk_math_consistency() {
    assert_eq!(CHUNK_SIZE % PAGE_SIZE, 0);
    assert_eq!(PAGES_PER_CHUNK, 64);
    assert_eq!(BLOCK_SIZE % CHUNK_SIZE, 0);
    assert_eq!(CHUNKS_PER_BLOCK, 10);
    assert_eq!(MATE_CACHE_SIZE, INDEX_SIZE * INDEX_COUNT);
    assert_eq!(SLOTS_PER_INDEX * 8, INDEX_SIZE);
}

#[test]
fn storage_pid_location_8b_math() {
    // 关键不变量: storage crate 也依赖 MetaCache 8B slot 数学
    // 1MB / 8B = 128K slot per index
    // 总 slot = 128K * 10 = 1.28M vpid (1.28M 个 vpid 能被 MetaCache 全缓存)
    let total = SLOTS_PER_INDEX as u64 * INDEX_COUNT as u64;
    assert_eq!(total, 1310720, "128K × 10 = 1.28M vpid per MetaCache");
}

// =====================================================================
// T12.1 DbId + MetaKey 单元测试
// =====================================================================

#[test]
fn db_id_is_u32_alias() {
    // DbId 是 u32 type alias, 4 字节
    assert_eq!(std::mem::size_of::<DbId>(), 4);
    assert_eq!(std::mem::size_of::<DbId>(), std::mem::size_of::<u32>());
    let _id: DbId = 42;
}

#[test]
fn meta_key_size_and_alignment() {
    // MetaKey 必须 16 字节对齐 (避免 hashbrown SSE2 UB)
    assert_eq!(std::mem::align_of::<MetaKey>(), 16);
    // 大小: DbId(4) + u64(8) + 4B padding = 16B
    let key = MetaKey::new(0, 0);
    assert_eq!(std::mem::size_of::<MetaKey>(), 16);
    // 字段可访问
    assert_eq!(key.db, 0);
    assert_eq!(key.vpid, 0);
}

#[test]
fn meta_key_ordering_consistent() {
    // Ord 实现 (BTreeMap 用)
    let a = MetaKey::new(0, 5);
    let b = MetaKey::new(0, 10);
    let c = MetaKey::new(1, 0);
    assert!(a < b, "同 db 不同 vpid 按 vpid 排序");
    assert!(b < c, "db 0 < db 1 即使 vpid 大");
}

#[test]
fn default_db_id_and_name() {
    assert_eq!(DEFAULT_DB_ID, 0);
    assert_eq!(DEFAULT_DB_NAME, "default");
}

// =====================================================================
// T12.2 IoBackend 单元测试
// =====================================================================

#[test]
fn io_backend_default_is_std_fs() {
    // T16 之前唯一可用 backend, 默认值是 StdFs
    assert_eq!(IoBackend::default(), IoBackend::StdFs);
}

#[test]
fn io_backend_traits_derived() {
    // 必须 Copy + Clone + Eq + Hash 才能在 HashMap key 用
    let b = IoBackend::StdFs;
    let copy = b;
    assert_eq!(b, copy);
    // Copy trait 足以传递, 不需 clone (clippy: redundant_clone)
    // Hash 测试
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h1 = DefaultHasher::new();
    let mut h2 = DefaultHasher::new();
    IoBackend::StdFs.hash(&mut h1);
    IoBackend::StdFs.hash(&mut h2);
    assert_eq!(h1.finish(), h2.finish(), "同 backend 同 hash");
    let mut h3 = DefaultHasher::new();
    IoBackend::IoUring.hash(&mut h3);
    assert_ne!(h1.finish(), h3.finish(), "不同 backend 不同 hash");
}
