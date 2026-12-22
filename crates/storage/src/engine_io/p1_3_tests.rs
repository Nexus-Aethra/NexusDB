use super::init_meta_page;
use crate::meta_cache::MetaCache;

fn fresh_meta(dir: &std::path::Path) -> MetaCache {
    MetaCache::open(&dir.join("page.mate")).unwrap()
}

/// ⭐ 审计新 P1-3: init_meta_page 不得清空已存在的数据文件.
/// (旧实现 truncate(true): recover 误判"全新库"时整个文件被清空.)
#[test]
fn init_meta_page_preserves_existing_data() {
    let tmp = tempfile::tempdir().unwrap();
    let block_path = tmp.path().join("000001.block");
    // 预置一个 3 页大小的"数据"文件
    let original: Vec<u8> = (0..3 * 16384u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(&block_path, &original).unwrap();

    let mut meta = fresh_meta(tmp.path());
    init_meta_page(tmp.path(), &mut meta).unwrap();

    // 文件必须未被截断 (3 页都在), page 0 被 MetaPage 覆盖, page 1+ 原样保留
    let after = std::fs::read(&block_path).unwrap();
    assert_eq!(after.len(), original.len(), "文件被截断了 — 数据毁灭!");
    assert_eq!(
        &after[16384..],
        &original[16384..],
        "page 1+ 的数据必须原样保留"
    );
    // MetaPage 登记生效
    assert!(meta.read(0).is_some(), "vpid 0 应已登记");
}

/// 全新库 (文件不存在) 也能正常初始化.
#[test]
fn init_meta_page_creates_missing_file() {
    let tmp = tempfile::tempdir().unwrap();
    let mut meta = fresh_meta(tmp.path());
    init_meta_page(tmp.path(), &mut meta).unwrap();
    assert!(tmp.path().join("000001.block").exists());
    assert!(meta.read(0).is_some());
}
