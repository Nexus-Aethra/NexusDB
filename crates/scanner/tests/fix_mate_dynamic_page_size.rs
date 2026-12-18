//! Regression coverage for dynamic page sizes in `fix-mate` single-slot mode.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use page::{PageType, PidLocation};

fn shard_path(dir: &Path) -> std::path::PathBuf {
    dir.join("shard_0")
}

fn write_block(dir: &Path, bytes: Vec<u8>) {
    let shard = shard_path(dir);
    fs::create_dir_all(&shard).unwrap();
    fs::write(shard.join("000001.block"), bytes).unwrap();
}

fn write_mate(dir: &Path, slot: PidLocation) {
    let mut data = vec![0u8; 6 * 8];
    data[5 * 8..6 * 8].copy_from_slice(&slot.to_bytes());
    fs::write(shard_path(dir).join("page.mate"), data).unwrap();
}

fn read_mate_slot(dir: &Path) -> PidLocation {
    let data = fs::read(shard_path(dir).join("page.mate")).unwrap();
    PidLocation::from_bytes(&data[5 * 8..6 * 8].try_into().unwrap())
}

fn run_fix(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_nexusdb-scanner"))
        .arg("--dir")
        .arg(dir)
        .arg("fix-mate")
        .args(args)
        .output()
        .expect("run scanner fix-mate")
}

fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "fix-mate failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn init_target_page(block: &mut [u8], file_page_idx: u64, page_size: usize, vpid: u64) {
    let off = (file_page_idx * page_size as u64) as usize;
    let page = &mut block[off..off + page_size];
    page::page_init_header(page, PageType::Leaf);
    page::page_set_vpid(page, vpid);
}

#[test]
fn single_slot_uses_dynamic_slot_flags_for_all_runtime_sizes() {
    for (page_size, code) in [(4 * 1024, 1), (8 * 1024, 2), (32 * 1024, 3)] {
        let tmp = tempfile::tempdir().unwrap();
        write_block(tmp.path(), vec![0u8; 4 * 1024 * 1024]);
        let flags = 0x01 | (code << 4);
        write_mate(
            tmp.path(),
            PidLocation {
                file_id: 1,
                chunk_idx: 0,
                page_idx: 0,
                flags,
            },
        );

        // Cross several chunk boundaries and, for 4 KiB pages, exceed the
        // 16 KiB 640-page bound to prove the index uses the runtime size.
        let file_page_idx = (3 * 1024 * 1024 / page_size + 3) as u64;
        let page_idx = file_page_idx.to_string();
        let output = run_fix(
            tmp.path(),
            &[
                "--vpid",
                "5",
                "--page-idx",
                &page_idx,
                "--file-id",
                "1",
                "--apply",
            ],
        );
        assert_success(&output);

        let slot = read_mate_slot(tmp.path());
        assert_eq!(slot.file_id(), 1);
        assert_eq!(slot.chunk_idx(), 3);
        assert_eq!(slot.page_idx(), 3);
        assert_eq!(slot.flags(), flags);
    }
}

#[test]
fn single_slot_infers_target_header_for_16k_slot() {
    for (page_size, code) in [(4 * 1024, 1), (8 * 1024, 2), (32 * 1024, 3)] {
        let tmp = tempfile::tempdir().unwrap();
        let mut block = vec![0u8; 2 * 1024 * 1024];
        let file_page_idx = 3u64;
        init_target_page(&mut block, file_page_idx, page_size, 5);
        write_block(tmp.path(), block);
        write_mate(
            tmp.path(),
            PidLocation {
                file_id: 1,
                chunk_idx: 0,
                page_idx: 0,
                flags: 0x01,
            },
        );

        let output = run_fix(
            tmp.path(),
            &[
                "--vpid",
                "5",
                "--page-idx",
                "3",
                "--file-id",
                "1",
                "--apply",
            ],
        );
        assert_success(&output);

        let slot = read_mate_slot(tmp.path());
        assert_eq!(slot.chunk_idx(), 0);
        assert_eq!(slot.page_idx(), 3);
        assert_eq!(slot.flags(), 0x01 | (code << 4));
    }
}

#[test]
fn single_slot_requires_explicit_page_size_without_reliable_metadata() {
    let tmp = tempfile::tempdir().unwrap();
    write_block(tmp.path(), vec![0u8; 2 * 1024 * 1024]);
    let old = PidLocation {
        file_id: 1,
        chunk_idx: 0,
        page_idx: 0,
        flags: 0x01,
    };
    write_mate(tmp.path(), old);

    let output = run_fix(
        tmp.path(),
        &["--vpid", "5", "--page-idx", "131", "--file-id", "1"],
    );
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--page-size"), "stderr={stderr}");
    assert_eq!(read_mate_slot(tmp.path()), old);

    let output = run_fix(
        tmp.path(),
        &[
            "--vpid",
            "5",
            "--page-idx",
            "131",
            "--page-size",
            "8192",
            "--file-id",
            "1",
            "--apply",
        ],
    );
    assert_success(&output);
    let slot = read_mate_slot(tmp.path());
    assert_eq!(slot.chunk_idx(), 1);
    assert_eq!(slot.page_idx(), 3);
    assert_eq!(slot.flags(), 0x21);
}

#[test]
fn single_slot_16k_target_header_remains_supported() {
    let tmp = tempfile::tempdir().unwrap();
    let mut block = vec![0u8; 2 * 1024 * 1024];
    init_target_page(&mut block, 71, 16 * 1024, 5);
    write_block(tmp.path(), block);
    write_mate(
        tmp.path(),
        PidLocation {
            file_id: 1,
            chunk_idx: 0,
            page_idx: 0,
            flags: 0x01,
        },
    );

    let output = run_fix(
        tmp.path(),
        &[
            "--vpid",
            "5",
            "--page-idx",
            "71",
            "--file-id",
            "1",
            "--apply",
        ],
    );
    assert_success(&output);
    let slot = read_mate_slot(tmp.path());
    assert_eq!(slot.chunk_idx(), 1);
    assert_eq!(slot.page_idx(), 7);
    assert_eq!(slot.flags(), 0x01);
}

#[test]
fn single_slot_rejects_conflicting_explicit_page_size() {
    let tmp = tempfile::tempdir().unwrap();
    write_block(tmp.path(), vec![0u8; 2 * 1024 * 1024]);
    write_mate(
        tmp.path(),
        PidLocation {
            file_id: 1,
            chunk_idx: 0,
            page_idx: 0,
            flags: 0x11,
        },
    );

    let output = run_fix(
        tmp.path(),
        &[
            "--vpid",
            "5",
            "--page-idx",
            "3",
            "--page-size",
            "8192",
            "--file-id",
            "1",
        ],
    );
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("conflicts"), "stderr={stderr}");
}
