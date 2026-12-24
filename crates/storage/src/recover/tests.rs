use std::path::{Path, PathBuf};

use super::scan::{collect_block_files, scan_block_file};
use super::types::*;
use super::*;

#[test]
fn collect_block_files_empty_dir() {
    let tmp = tempfile::tempdir().unwrap();
    let files = collect_block_files(tmp.path()).unwrap();
    assert!(files.is_empty());
}

#[test]
fn collect_block_files_picks_correct_files() {
    let tmp = tempfile::tempdir().unwrap();
    for id in &[3u32, 1, 2] {
        let path = tmp.path().join(format!("{:06}.block", id));
        std::fs::File::create(&path).unwrap();
    }
    // 干扰文件
    std::fs::File::create(tmp.path().join("not_a_block.txt")).unwrap();
    std::fs::File::create(tmp.path().join("page.mate")).unwrap();

    let files = collect_block_files(tmp.path()).unwrap();
    let fids: Vec<u32> = files.iter().map(|(fid, _)| *fid).collect();
    assert_eq!(fids, vec![0, 1, 2], "应按 file_id 升序, 过滤非 .block");
}

#[test]
fn recover_with_missing_dir_returns_empty_state() {
    let missing = std::env::temp_dir().join("nexus_recover_missing_dir_xyz");
    let _ = std::fs::remove_dir_all(&missing);

    let state = recover(&missing).expect("recover missing dir ok");
    assert_eq!(state.next_vpid, 0);
    assert_eq!(state.next_file_id, 0);
}

/// A vector table's metadata blob spills into a COW chain of `VectorMeta` /
/// `VectorBlock` pages created by `pager.create`. Their vpids are referenced
/// only from the root page, and recovery only rebuilds mappings it can see in a
/// page header. Scanning must therefore cover the vector page types; otherwise
/// a crash between "chain page reached disk" and "page.mate flushed" leaves the
/// root's `chain_head` dangling and the vector table unreadable.
#[test]
fn scan_block_file_recovers_vector_meta_and_chain_pages() {
    use std::os::unix::fs::FileExt;

    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("000001.block");
    std::fs::File::create(&path)
        .unwrap()
        .set_len(BLOCK_FILE_SIZE)
        .unwrap();

    let page_size = 16 * 1024usize;
    let mut meta = crate::vector_table::pages::build_root_page(page_size, b"meta-blob", 9);
    page::page_set_vpid(&mut meta, 5);
    let mut chain = crate::vector_table::pages::encode_block_page(page_size, b"chunk", 0);
    page::page_set_vpid(&mut chain, 9);

    let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.write_all_at(&meta, 0).unwrap();
    f.write_all_at(&chain, page_size as u64).unwrap();
    drop(f);

    let mut fill = std::collections::HashMap::new();
    let (max_vpid, _last, seen) = scan_block_file(0, &path, &mut fill).unwrap();
    assert!(seen, "vector pages must be observed by the scan");
    assert_eq!(
        max_vpid, 9,
        "the vpid high-water mark must include the COW chain page"
    );
    let meta_pid = crate::types::offset_to_pid_sized(0, 0, 0, page_size);
    let chain_pid = crate::types::offset_to_pid_sized(0, 0, 1, page_size);
    assert_eq!(
        fill.get(&5),
        Some(&meta_pid),
        "vector meta root page must be discovered"
    );
    assert_eq!(
        fill.get(&9),
        Some(&chain_pid),
        "COW chain page must be discovered"
    );
}

#[test]
fn scan_block_file_ignores_vector_extent_pages() {
    use std::os::unix::fs::FileExt;

    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("000001.block");
    std::fs::File::create(&path)
        .unwrap()
        .set_len(BLOCK_FILE_SIZE)
        .unwrap();

    let mut extent = vec![0u8; 16 * 1024];
    page::page_init_header(&mut extent, page::PageType::VectorExtent);
    page::page_set_vpid(&mut extent, 77);
    let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.write_all_at(&extent, 0).unwrap();
    drop(f);

    let mut fill = std::collections::HashMap::new();
    let (max_vpid, _last, seen) = scan_block_file(0, &path, &mut fill).unwrap();
    assert_eq!(
        max_vpid, 0,
        "VectorExtent pages must never feed the vpid high-water mark"
    );
    assert!(fill.is_empty());
    assert!(!seen);
}

#[test]
fn scan_block_file_empty_block() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("000001.block");
    // 10MB 全 0
    let f = std::fs::File::create(&path).unwrap();
    f.set_len(BLOCK_FILE_SIZE).unwrap();
    drop(f);

    let mut fill = std::collections::HashMap::new();
    let (max_vpid, last_pid, seen_any) = scan_block_file(0, &path, &mut fill).unwrap();
    assert_eq!(max_vpid, 0);
    assert_eq!(last_pid, (0, 0, 0));
    assert!(!seen_any);
    assert!(fill.is_empty());
}

// =================================================================
// T12.12 单元测试: recover_for_shard 路径拼接 + shard layout only
// =================================================================

#[test]
fn shard_dir_path_format() {
    // 标准拼接: {block_root}/{db_name}/shard_{N}
    let p = shard_dir_path(Path::new("/data"), "app", 0);
    assert_eq!(p, PathBuf::from("/data/app/shard_0"));

    let p = shard_dir_path(Path::new("/var/lib/nx"), "logs", 3);
    assert_eq!(p, PathBuf::from("/var/lib/nx/logs/shard_3"));
}

#[test]
fn recover_for_shard_ignores_root_block_dir() {
    let tmp = tempfile::tempdir().unwrap();
    let mate = tmp.path().join("page.mate");
    std::fs::File::create(&mate)
        .unwrap()
        .set_len(10 * 1024 * 1024)
        .unwrap();
    let block = tmp.path().join("000001.block");
    std::fs::File::create(&block)
        .unwrap()
        .set_len(BLOCK_FILE_SIZE)
        .unwrap();

    // block_root 不是 shard 目录时必须忽略根级 page.mate/.block。
    let state = recover_for_shard(tmp.path(), "default", 0).expect("shard layout only");
    assert_eq!(state.next_vpid, 0, "根级 block_dir 不得被隐式采用");
    assert_eq!(state.next_file_id, 0);
    assert!(mate.exists());
    assert!(block.exists());
}

#[test]
fn recover_for_shard_finds_shard_dir_layout() {
    // 新 layout: block_root/{db_name}/shard_{N}/
    let tmp = tempfile::tempdir().unwrap();
    let shard_dir = tmp.path().join("default").join("shard_0");
    std::fs::create_dir_all(&shard_dir).unwrap();
    let mate = shard_dir.join("page.mate");
    std::fs::File::create(&mate)
        .unwrap()
        .set_len(10 * 1024 * 1024)
        .unwrap();
    let block = shard_dir.join("000001.block");
    std::fs::File::create(&block)
        .unwrap()
        .set_len(BLOCK_FILE_SIZE)
        .unwrap();

    let state = recover_for_shard(tmp.path(), "default", 0).expect("shard layout recover ok");
    assert_eq!(state.next_vpid, 0, "空库 → next_vpid = 0");
    assert_eq!(state.next_file_id, 0, "空库 → next_file_id = 0");
}

#[test]
fn recover_for_shard_picks_correct_shard() {
    // 验证 shard_id 真的影响路径: shard_0 vs shard_1 各自独立
    let tmp = tempfile::tempdir().unwrap();
    for shard_id in 0..2u32 {
        let shard_dir = tmp.path().join("default").join(format!("shard_{shard_id}"));
        std::fs::create_dir_all(&shard_dir).unwrap();
        std::fs::File::create(shard_dir.join("page.mate"))
            .unwrap()
            .set_len(10 * 1024 * 1024)
            .unwrap();
        std::fs::File::create(shard_dir.join("000001.block"))
            .unwrap()
            .set_len(BLOCK_FILE_SIZE)
            .unwrap();
    }

    // shard_0 和 shard_1 都能独立 recover
    let s0 = recover_for_shard(tmp.path(), "default", 0).unwrap();
    let s1 = recover_for_shard(tmp.path(), "default", 1).unwrap();
    assert_eq!(s0.next_vpid, 0);
    assert_eq!(s1.next_vpid, 0);
}

#[test]
fn recover_for_shard_missing_dir_returns_empty() {
    // 完全不存在的路径 → next_vpid=0, next_file_id=0
    let missing = std::env::temp_dir().join("nexus_recover_for_shard_missing_xyz");
    let _ = std::fs::remove_dir_all(&missing);

    let state =
        recover_for_shard(&missing, "default", 0).expect("recover_for_shard missing dir ok");
    assert_eq!(state.next_vpid, 0);
    assert_eq!(state.next_file_id, 0);
}
