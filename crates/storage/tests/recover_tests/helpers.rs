use super::*;

/// 写一个带 LCBP magic + type + vpid 的 page 到 block 文件.
pub(super) fn write_test_page(
    block_path: &Path,
    _file_id: u32,
    page_idx: u64,
    vpid: u64,
    page_type: PageType,
) {
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(block_path)
        .expect("open block for write");
    let mut page = [0u8; PAGE_SIZE];
    page[0..4].copy_from_slice(&PAGE_MAGIC);
    page[4] = page_type as u8;
    page[0x18..0x20].copy_from_slice(&vpid.to_le_bytes());
    let version: u32 = 1;
    page[0x14..0x18].copy_from_slice(&version.to_le_bytes());
    f.write_all_at(&page, page_idx * PAGE_SIZE as u64)
        .expect("write page");
    f.sync_all().expect("sync block");
}

/// 创建 10MB block 文件.
pub(super) fn make_block(path: &Path) {
    let f = std::fs::File::create(path).expect("create block");
    f.set_len(10 * 1024 * 1024).expect("set_len 10MB");
}

/// 创建 1MB page.mate (空).
pub(super) fn make_empty_mate(dir: &Path) {
    let path = dir.join("page.mate");
    std::fs::File::create(&path)
        .expect("create mate")
        .write_all(&vec![0u8; 1024 * 1024])
        .expect("write empty mate");
}

/// 写 page.mate 中 vpid → pid 映射 (8B PidLocation, LE).
pub(super) fn write_mate_entry(mate_path: &Path, vpid: u64, pid_bytes: [u8; 8]) {
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(mate_path)
        .expect("open mate");
    let off = vpid * 8;
    f.write_all_at(&pid_bytes, off).expect("write mate entry");
}
