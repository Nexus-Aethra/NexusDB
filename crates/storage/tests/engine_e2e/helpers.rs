use super::*;

pub(super) fn setup() -> (tempfile::TempDir, OpenOptions) {
    let tmp = tempfile::tempdir().unwrap();
    // ⭐ T12.21: 走新多 db 路径模式 (block_root + db_name + shard_id),
    // 替代旧的 compat block_dir 模式. 实际路径 = {tmp}/default/shard_0/
    let opts = OpenOptions {
        block_root: tmp.path().to_path_buf().clone(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: Default::default(),
    };
    (tmp, opts)
}

pub(super) fn make_data(first_byte: u8) -> [u8; PAGE_SIZE] {
    let mut d = [0u8; PAGE_SIZE];
    // ⭐ 2026-07-19: Pager 不再覆盖 [0..0x28] header, caller 负责.
    // 写一个 valid leaf page header:
    //   - magic "LCBP" at [0..4]
    //   - page_type = Leaf (3) at [4]
    //   - key_count = 0 at [6..8]
    //   - free_off = PAGE_HEADER_SIZE at [8..0x0A]
    //   - version = 1 at [0x14..0x18]
    d[0..4].copy_from_slice(&[0x4C, 0x43, 0x42, 0x50]); // "LCBP"
    d[4] = 3; // Leaf
    d[0x06..0x08].copy_from_slice(&0u16.to_le_bytes()); // key_count = 0
    d[0x08..0x0A].copy_from_slice(&(storage::PAGE_SIZE as u16).to_le_bytes()); // free_off = PAGE_SIZE
    d[0x14..0x18].copy_from_slice(&1u32.to_le_bytes()); // version = 1
    // caller data 写在 [0x28..PAGE_SIZE] (header 区域 [0..0x28] 已被 header 占用)
    d[0x28] = first_byte;
    d
}

/// 确保 block_dir + page.mate + 000001.block 存在 (helper for non-default test paths).
#[allow(dead_code)]
pub(super) fn ensure_dir(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
}
