//! Unit tests for strict catalog readability in `rescue::discover_tables_checked`.

use std::path::PathBuf;

use super::discover_tables_checked;
use crate::dir::{BlockFile, ShardDir};
use crate::pid::Locate;

const PAGE: usize = 16 * 1024;
const META_ITEM_START: usize = page::PAGE_HEADER_SIZE + 1024;

fn table_entry(root_vpid: u64) -> [u8; 16] {
    let mut v = [0u8; 16];
    v[0..8].copy_from_slice(&root_vpid.to_le_bytes());
    v[8] = 1; // segment_v2
    v[9..11].copy_from_slice(&(16_384u16).to_le_bytes());
    v
}

fn db_entry(root_vpid: u64) -> [u8; 16] {
    let mut v = [0u8; 16];
    v[0..8].copy_from_slice(&root_vpid.to_le_bytes());
    v[8..10].copy_from_slice(&(16_384u16).to_le_bytes());
    v
}

fn meta_page(dbs: &[(&[u8], u64)]) -> Vec<u8> {
    use page::{
        encode_leaf_item, page_init_header, page_set_free_off, write_checkpoint,
        write_checkpoint_header, Checkpoint, CheckpointHeader,
    };
    let mut page = vec![0u8; PAGE];
    page_init_header(&mut page, page::PageType::Leaf);
    for b in &mut page[page::PAGE_HEADER_SIZE..META_ITEM_START] {
        *b = 0xAB;
    }
    let mut buf = [0u8; 4096];
    let n = encode_leaf_item(&mut buf, &[], b"", b"[]").expect("encode sentinel");
    page[META_ITEM_START..META_ITEM_START + n].copy_from_slice(&buf[..n]);
    page_set_free_off(&mut page, (META_ITEM_START + n) as u16);
    write_checkpoint_header(
        &mut page,
        CheckpointHeader {
            checkpoint_count: 1,
            ..Default::default()
        },
    );
    write_checkpoint(
        &mut page,
        0,
        Checkpoint {
            item_count: 1,
            first_item_off: META_ITEM_START as u16,
        },
    );
    for (name, root) in dbs {
        let value = db_entry(*root);
        page::leaf_insert(&mut page, name, &value).expect("insert db");
    }
    page::page_set_checksum(&mut page);
    page
}

fn leaf_page(vpid: u64, entries: &[(&[u8], u64)]) -> Vec<u8> {
    let mut page = page::leaf_new().to_vec();
    for (name, root) in entries {
        let value = table_entry(*root);
        page::leaf_insert(&mut page, name, &value).expect("insert table");
    }
    page::page_set_vpid(&mut page, vpid);
    page::page_set_checksum(&mut page);
    page
}

fn internal_page(first_child: u64, separators: &[(&[u8], u64)]) -> Vec<u8> {
    let mut page = page::internal_new().to_vec();
    page::page_set_vpid(&mut page, first_child);
    for (key, child) in separators {
        page::internal_insert(&mut page, key, *child).expect("insert separator");
    }
    page::page_set_checksum(&mut page);
    page
}

/// Write each `(vpid, page)` at its arithmetic slot in `000001.block` and
/// build a shard/locator pair that resolves vpid 0 to that file (mirroring
/// `--block-file-id-override 1` on engine directories).
fn shard_with_pages(pages: &[(u64, Vec<u8>)]) -> (tempfile::TempDir, ShardDir, Locate) {
    let tmp = tempfile::tempdir().unwrap();
    let mut block = vec![0u8; PAGE * 8];
    for (vpid, page) in pages {
        assert_eq!(page.len(), PAGE);
        let off = *vpid as usize * PAGE;
        block[off..off + PAGE].copy_from_slice(page);
    }
    let path: PathBuf = tmp.path().join("000001.block");
    std::fs::write(&path, &block).unwrap();
    let shard = ShardDir {
        id: 0,
        path: tmp.path().to_path_buf(),
        block_files: vec![BlockFile {
            file_id: 1,
            path,
            size_bytes: block.len() as u64,
        }],
        page_mate: None,
        pid_state: None,
        wal_segments: vec![],
    };
    let locate = Locate::open_with_override(&shard, 1).unwrap();
    (tmp, shard, locate)
}

fn healthy_pages() -> Vec<(u64, Vec<u8>)> {
    vec![
        (0, meta_page(&[(b"app", 1)])),
        (1, internal_page(2, &[(b"m", 3)])),
        (2, leaf_page(2, &[(b"alpha", 10)])),
        (3, leaf_page(3, &[(b"bravo", 20)])),
    ]
}

#[test]
fn healthy_internal_table_dir_is_readable() {
    let (_tmp, shard, locate) = shard_with_pages(&healthy_pages());
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(readable, "healthy catalog must be readable");
    assert!(tables.contains(&("app".into(), "alpha".into(), 10)));
    assert!(tables.contains(&("app".into(), "bravo".into(), 20)));
    assert_eq!(tables.len(), 2);
}

#[test]
fn corrupt_internal_item_marks_catalog_unreadable() {
    let mut pages = healthy_pages();
    let mut internal = pages[1].1.clone();
    // Item 0 (sentinel) is 12 bytes; make item 1 claim a shared prefix longer
    // than its empty predecessor. Recompute the checksum so only the item
    // decode can flag the damage.
    let item1 = page::PAGE_HEADER_SIZE + 12;
    internal[item1..item1 + 2].copy_from_slice(&1u16.to_le_bytes());
    page::page_set_checksum(&mut internal);
    pages[1].1 = internal;

    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        !readable,
        "corrupt internal item must mark the catalog unreadable"
    );
    assert!(
        tables.contains(&("app".into(), "alpha".into(), 10)),
        "reachable child entries must still be recovered: {tables:?}"
    );
}

#[test]
fn cycle_in_table_dir_marks_catalog_unreadable() {
    let mut pages = healthy_pages();
    // Root's first_child points back at itself; the other child stays valid.
    pages[1] = (1, internal_page(1, &[(b"m", 3)]));
    pages[2] = (2, leaf_page(2, &[(b"alpha", 10)]));

    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        !readable,
        "a directory cycle must mark the catalog unreadable"
    );
    assert!(tables.contains(&("app".into(), "bravo".into(), 20)));
}

#[test]
fn leaf_key_count_mismatch_marks_catalog_unreadable() {
    let mut pages = vec![
        (0, meta_page(&[(b"app", 1)])),
        (1, leaf_page(1, &[(b"alpha", 10)])),
    ];
    // Claim zero keys while the item area still holds the entry; the header
    // passes PageReport, so only the item-area/free_off check can catch it.
    let mut leaf = pages[1].1.clone();
    leaf[6..8].copy_from_slice(&0u16.to_le_bytes());
    page::page_set_checksum(&mut leaf);
    pages[1].1 = leaf;

    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        !readable,
        "key_count/free_off mismatch must mark the catalog unreadable"
    );
    assert!(tables.is_empty());
}

#[test]
fn empty_table_dir_is_readable() {
    let mut leaf = page::leaf_new().to_vec();
    page::page_set_vpid(&mut leaf, 1);
    page::page_set_checksum(&mut leaf);
    let pages = vec![(0, meta_page(&[(b"app", 1)])), (1, leaf)];

    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        readable,
        "engine empty TableDirectory (no sentinel) must be readable"
    );
    assert!(tables.is_empty());
}

#[test]
fn no_sentinel_internal_right_page_is_readable() {
    let mut left = page::internal_new();
    page::page_set_vpid(&mut left, 2);
    page::internal_insert(&mut left, b"m", 3).expect("insert m");
    page::internal_insert(&mut left, b"t", 4).expect("insert t");
    let mut right = page::internal_new();
    page::internal_split(&mut left, &mut right).expect("split");
    page::page_set_checksum(&mut right);

    let pages = vec![
        (0, meta_page(&[(b"app", 1)])),
        (1, right.to_vec()),
        (2, leaf_page(2, &[(b"alpha", 10)])),
        (3, leaf_page(3, &[(b"bravo", 20)])),
        (4, leaf_page(4, &[(b"charlie", 30)])),
    ];
    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        readable,
        "internal right page without a sentinel must be accepted"
    );
    assert!(tables.contains(&("app".into(), "charlie".into(), 30)));
}

#[test]
fn damaged_meta_checksum_keeps_entries_but_marks_unreadable() {
    let mut pages = healthy_pages();
    let mut meta = pages[0].1.clone();
    meta[12] ^= 0xFF;
    pages[0].1 = meta;

    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        !readable,
        "MetaPage checksum damage must mark the catalog unreadable"
    );
    assert!(tables.contains(&("app".into(), "alpha".into(), 10)));
    assert!(tables.contains(&("app".into(), "bravo".into(), 20)));
}

#[test]
fn damaged_table_dir_leaf_checksum_keeps_entries_but_marks_unreadable() {
    let mut pages = vec![
        (0, meta_page(&[(b"app", 1)])),
        (1, leaf_page(1, &[(b"alpha", 10)])),
    ];
    pages[1].1[12] ^= 0xFF;

    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        !readable,
        "leaf checksum damage must mark the catalog unreadable"
    );
    assert!(tables.contains(&("app".into(), "alpha".into(), 10)));
}

#[test]
fn unreadable_table_dir_child_marks_catalog_unreadable() {
    let pages = vec![
        (0, meta_page(&[(b"app", 1)])),
        (1, internal_page(2, &[(b"m", 100)])),
        (2, leaf_page(2, &[(b"alpha", 10)])),
    ];

    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        !readable,
        "an unreadable directory child must mark the catalog unreadable"
    );
    assert!(tables.contains(&("app".into(), "alpha".into(), 10)));
}

#[test]
fn corrupt_later_leaf_item_keeps_recovered_entries() {
    let mut leaf = leaf_page(1, &[(b"alpha", 10), (b"bravo", 20)]);
    // Locate item 2 (second real entry) and make its shared prefix longer
    // than the previous key.
    let mut off = page::PAGE_HEADER_SIZE;
    let mut prev: Vec<u8> = Vec::new();
    let mut target = 0usize;
    let mut prev_len = 0usize;
    for i in 0..3 {
        let (item, n) = page::decode_item(&leaf, off, page::ItemKind::Leaf).expect("item");
        let full = item.full_key(&prev).expect("key");
        if i == 2 {
            target = off;
            prev_len = prev.len();
        }
        prev = full;
        off += n;
    }
    leaf[target..target + 2].copy_from_slice(&((prev_len + 1) as u16).to_le_bytes());
    page::page_set_checksum(&mut leaf);

    let pages = vec![(0, meta_page(&[(b"app", 1)])), (1, leaf)];
    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        !readable,
        "corrupt leaf item must mark the catalog unreadable"
    );
    assert!(
        tables.contains(&("app".into(), "alpha".into(), 10)),
        "entries before the corrupt item must be recovered: {tables:?}"
    );
    assert!(!tables.iter().any(|(_, t, _)| t == "bravo"));
}

#[test]
fn corrupt_later_meta_item_keeps_recovered_dbs() {
    let mut meta = meta_page(&[(b"app", 1), (b"study", 2)]);
    // Locate item 2 ("study") and make its shared prefix longer than "app".
    let mut off = META_ITEM_START;
    let mut prev: Vec<u8> = Vec::new();
    let mut target = 0usize;
    let mut prev_len = 0usize;
    for i in 0..3 {
        let (item, n) = page::decode_item(&meta, off, page::ItemKind::Leaf).expect("item");
        let full = item.full_key(&prev).expect("key");
        if i == 2 {
            target = off;
            prev_len = prev.len();
        }
        prev = full;
        off += n;
    }
    meta[target..target + 2].copy_from_slice(&((prev_len + 1) as u16).to_le_bytes());
    page::page_set_checksum(&mut meta);

    let pages = vec![(0, meta), (1, leaf_page(1, &[(b"alpha", 10)]))];
    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(
        !readable,
        "corrupt MetaPage item must mark the catalog unreadable"
    );
    assert!(tables.contains(&("app".into(), "alpha".into(), 10)));
    assert!(!tables.iter().any(|(db, _, _)| db == "study"));
}

#[test]
fn sentinel_only_table_dir_is_readable() {
    let mut leaf = page::leaf_new().to_vec();
    let value = table_entry(10);
    page::leaf_insert(&mut leaf, b"tmp", &value).expect("insert tmp");
    assert!(page::leaf_delete(&mut leaf, b"tmp").expect("delete tmp"));
    page::page_set_vpid(&mut leaf, 1);
    page::page_set_checksum(&mut leaf);

    let pages = vec![(0, meta_page(&[(b"app", 1)])), (1, leaf)];
    let (_tmp, shard, locate) = shard_with_pages(&pages);
    let (tables, readable) = discover_tables_checked(&shard, &locate);
    assert!(readable, "sentinel-only TableDirectory must be readable");
    assert!(tables.is_empty());
}
