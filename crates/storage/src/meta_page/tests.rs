use super::page_impl::leaf_new_with_vpid;
use super::*;
use page::{PAGE_HEADER_SIZE, PAGE_SIZE, PageType, leaf_get, leaf_insert, page_init_header};

use crate::db_name_resolver::{DbNameResolver, RESOLVER_HEADER_SIZE};

#[test]
fn empty_meta_page_has_no_dbs() {
    let meta = MetaPage::new_empty();
    assert_eq!(meta.db_count(), 0);
    assert!(meta.list_dbs().is_empty());
    assert!(meta.get_db("default").is_none());
}

#[test]
fn add_db_then_get_returns_root_vpid() {
    let mut meta = MetaPage::new_empty();
    meta.add_db("default", 1).unwrap();
    meta.add_db("analytics", 2).unwrap();
    assert_eq!(meta.db_count(), 2);
    assert_eq!(meta.get_db("default"), Some(1));
    assert_eq!(meta.get_db("analytics"), Some(2));
    assert_eq!(meta.get_db("nonexistent"), None);
}

#[test]
fn add_duplicate_db_errors() {
    let mut meta = MetaPage::new_empty();
    meta.add_db("default", 1).unwrap();
    let result = meta.add_db("default", 2);
    assert!(matches!(result, Err(MetaError::AlreadyExists(_))));
    // 原值不变
    assert_eq!(meta.get_db("default"), Some(1));
}

#[test]
fn update_db_root_preserves_page_size() {
    let mut meta = MetaPage::new_empty();
    meta.add_db_with_page_size("app", 7, 4096).unwrap();
    assert!(meta.update_db_root("app", 42));
    let entry = meta.get_db_entry("app").unwrap();
    assert_eq!(entry.root_vpid, 42);
    assert_eq!(entry.page_size, 4096);
    assert!(!meta.update_db_root("missing", 1));

    let page = meta.flush();
    let loaded = MetaPage::load(&page[..]).unwrap();
    assert_eq!(loaded.get_db("app"), Some(42));
    assert_eq!(loaded.get_db_entry("app").unwrap().page_size, 4096);
}

#[test]
fn flush_with_db_root_does_not_mutate_mirror() {
    let mut meta = MetaPage::new_empty();
    meta.add_db_with_page_size("app", 7, 4096).unwrap();
    meta.add_db_with_page_size("other", 9, 8192).unwrap();

    let page = meta.flush_with_db_root("app", 42).expect("override");
    assert_eq!(
        meta.get_db("app"),
        Some(7),
        "mirror must not move before the write succeeds"
    );
    let loaded = MetaPage::load(&page[..]).unwrap();
    assert_eq!(loaded.get_db("app"), Some(42));
    assert_eq!(loaded.get_db("other"), Some(9));
    assert_eq!(loaded.get_db_entry("other").unwrap().page_size, 8192);
    assert!(meta.flush_with_db_root("missing", 1).is_none());
}

#[test]
fn flush_with_db_added_does_not_mutate_mirror() {
    let mut meta = MetaPage::new_empty();
    meta.add_db_with_page_size("app", 7, 4096).unwrap();

    let page = meta
        .flush_with_db_added("blog", 11, 8192)
        .expect("added image");
    assert_eq!(
        meta.get_db("blog"),
        None,
        "mirror must not gain the db before the write succeeds"
    );
    let loaded = MetaPage::load(&page[..]).unwrap();
    assert_eq!(loaded.get_db("blog"), Some(11));
    assert_eq!(loaded.get_db_entry("blog").unwrap().page_size, 8192);
    assert_eq!(loaded.get_db("app"), Some(7));
    assert!(
        loaded.resolver().resolve("blog").is_some(),
        "resolver entry must be persisted in the serialized copy"
    );
    assert!(meta.flush_with_db_added("app", 1, 4096).is_err());
}

#[test]
fn flush_with_db_removed_does_not_mutate_mirror() {
    let mut meta = MetaPage::new_empty();
    meta.add_db_with_page_size("app", 7, 4096).unwrap();
    meta.add_db_with_page_size("blog", 11, 8192).unwrap();

    let page = meta.flush_with_db_removed("app").expect("removed image");
    assert_eq!(
        meta.get_db("app"),
        Some(7),
        "mirror must keep the db until the removal is durable"
    );
    let loaded = MetaPage::load(&page[..]).unwrap();
    assert_eq!(loaded.get_db("app"), None);
    assert_eq!(loaded.get_db("blog"), Some(11));
    assert!(meta.flush_with_db_removed("missing").is_none());
}

#[test]
fn remove_db_returns_true_when_existed() {
    let mut meta = MetaPage::new_empty();
    meta.add_db("default", 1).unwrap();
    assert!(meta.remove_db("default"));
    assert!(
        !meta.remove_db("default"),
        "second remove should return false"
    );
    assert_eq!(meta.db_count(), 0);
}

#[test]
fn flush_then_load_roundtrip_preserves_dbs() {
    let mut meta = MetaPage::new_empty();
    meta.add_db("default", 1).unwrap();
    meta.add_db("analytics", 99).unwrap();
    meta.add_db("users", 1024).unwrap();

    let page = meta.flush();
    let loaded = MetaPage::load(&page[..]).unwrap();
    assert_eq!(loaded.db_count(), 3);
    assert_eq!(loaded.get_db("default"), Some(1));
    assert_eq!(loaded.get_db("analytics"), Some(99));
    assert_eq!(loaded.get_db("users"), Some(1024));
}

#[test]
fn list_dbs_returns_sorted_by_name() {
    let mut meta = MetaPage::new_empty();
    meta.add_db("zebra", 1).unwrap();
    meta.add_db("alpha", 2).unwrap();
    meta.add_db("middle", 3).unwrap();
    let dbs = meta.list_dbs();
    assert_eq!(
        dbs,
        vec![
            ("alpha".to_string(), 2),
            ("middle".to_string(), 3),
            ("zebra".to_string(), 1),
        ]
    );
}

#[test]
fn empty_meta_page_flush_load_roundtrip() {
    let meta = MetaPage::new_empty();
    let page = meta.flush();
    let loaded = MetaPage::load(&page[..]).unwrap();
    assert_eq!(loaded.db_count(), 0);
    assert!(loaded.list_dbs().is_empty());
}

#[test]
fn meta_page_at_magic_position_can_be_loaded_by_pager() {
    // 验证 MetaPage 的 page 字节能被 page crate 的 PageIndex::load 正确解析
    let mut meta = MetaPage::new_empty();
    meta.add_db("default", 1).unwrap();
    let page = meta.flush();
    let idx = page::PageIndex::load(&page[..], page::ItemKind::Leaf).unwrap();
    // 1 个 cp 段, 包含哨兵 + 1 db = 2 items
    assert_eq!(idx.segments.len(), 1);
    assert_eq!(idx.segments[0].item_count, 2);
    // 用 leaf_get 验证能拿回 16B db entry (root + page_size).
    let v = leaf_get(&page[..], b"default").unwrap();
    assert_eq!(
        v,
        DbEntry::new(1, PAGE_SIZE as u16).unwrap().encode().to_vec()
    );
}

#[test]
fn db_entry_roundtrip_preserves_each_page_size() {
    for page_size in crate::table_directory::SUPPORTED_PAGE_SIZES {
        let mut meta = MetaPage::new_empty();
        meta.add_db_with_page_size("db", 42, *page_size).unwrap();
        let loaded = MetaPage::load(meta.flush().as_bytes()).unwrap();
        assert_eq!(
            loaded.get_db_entry("db"),
            Some(DbEntry {
                root_vpid: 42,
                page_size: *page_size
            })
        );
    }
}

#[test]
fn db_entry_rejects_zero_page_size() {
    let value = [0u8; DB_ENTRY_V2_LEN];
    assert!(matches!(
        DbEntry::decode(&value),
        Err(MetaError::UnsupportedPageSize(0))
    ));
}

#[test]
fn meta_page_load_rejects_legacy_8b_db_value() {
    let mut page = leaf_new_with_vpid(META_VPID);
    let resolver = DbNameResolver::new();
    page[PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + RESOLVER_HEADER_SIZE]
        .copy_from_slice(&resolver.serialize());
    leaf_insert(&mut page, b"legacy", &77u64.to_le_bytes()).unwrap();
    let loaded = MetaPage::load(&page);
    assert!(matches!(loaded, Err(MetaError::BadValueSize(8))));
}

#[test]
fn meta_page_load_rejects_bad_magic() {
    let page = [0u8; PAGE_SIZE];
    // magic 全 0 = bad magic
    let result = MetaPage::load(&page);
    assert!(matches!(result, Err(MetaError::BadMagic)));
}

#[test]
fn meta_page_load_rejects_wrong_vpid() {
    // 写一个 valid magic + vpid=99 的 leaf page
    let mut page = leaf_new_with_vpid(99);
    leaf_insert(&mut page, b"foo", &[0u8; DB_ENTRY_V2_LEN]).unwrap();
    let result = MetaPage::load(&page);
    assert!(matches!(result, Err(MetaError::InvalidVpid { .. })));
}

#[test]
fn meta_page_load_rejects_wrong_page_type() {
    // page_type = Meta (非 Leaf) 应被拒绝
    let mut page = [0u8; PAGE_SIZE];
    page_init_header(&mut page, PageType::Meta);
    page[0x18..0x20].copy_from_slice(&META_VPID.to_le_bytes());
    let result = MetaPage::load(&page);
    assert!(matches!(result, Err(MetaError::InvalidPageType { .. })));
}

#[test]
fn meta_page_flush_uses_magic_position_pid() {
    // MetaPage 永远在 chunk 0 page 0
    assert_eq!(META_VPID, 0);
    assert_eq!(META_PID.file_id(), 0);
    assert_eq!(META_PID.chunk_idx(), 0);
    assert_eq!(META_PID.page_idx(), 0);
    assert_eq!(META_PID.flags(), crate::types::PID_ALIVE);

    let mut meta = MetaPage::new_empty();
    meta.add_db("test", 42).unwrap();
    let page = meta.flush();
    // vpid 字段 (offset 0x18..0x20) 必须是 0
    let vpid = u64::from_le_bytes(page[0x18..0x20].try_into().unwrap());
    assert_eq!(vpid, META_VPID);
}
