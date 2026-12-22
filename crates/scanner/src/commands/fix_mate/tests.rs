use page::PidLocation;

use super::auto::{is_page_alive, plan_auto, read_stored_vpid};
use super::model::{read_slot, write_slot, PAGE_SIZE};

#[test]
fn page_alive_magic_check() {
    let mut block = vec![0u8; PAGE_SIZE as usize];
    block[0..4].copy_from_slice(b"LCBP");
    assert!(is_page_alive(&block, 0));
    let block2 = vec![0u8; PAGE_SIZE as usize];
    assert!(!is_page_alive(&block2, 0));
}

#[test]
fn read_stored_vpid_offset() {
    let mut block = vec![0u8; PAGE_SIZE as usize];
    block[0..4].copy_from_slice(b"LCBP");
    block[0x18..0x1c].copy_from_slice(&42u32.to_le_bytes());
    assert_eq!(read_stored_vpid(&block, 0), 42);
}

/// ⭐ 审计新 P1-20: auto 修复必须把文件内页序号换算成 (chunk, page),
/// 并使用真实 block file_id. 旧实现硬编码 file_id=1/chunk_idx=0 —
/// chunk>=1 的孤儿页被修成"chunk 0 的不存在页号", 修复工具本身写坏
/// 元数据; 非默认布局 (file_id≠1) 同样被写错.
#[test]
fn auto_repair_converts_file_page_idx_and_uses_real_file_id() {
    // block: 128 页 (2 chunk). page 3 = 死 (全零); page 71 (chunk 1,
    // page 7) = 活页且 stored_vpid = 5.
    let mut block = vec![0u8; PAGE_SIZE as usize * 128];
    let orphan_off = 71 * PAGE_SIZE as usize;
    block[orphan_off..orphan_off + 4].copy_from_slice(b"LCBP");
    block[orphan_off + 4] = 3; // Leaf, 16 KiB header
    block[orphan_off + 0x18..orphan_off + 0x1c].copy_from_slice(&5u32.to_le_bytes());

    // mate: vpid 5 的 slot 指向已死的 page 3 (file 1, chunk 0).
    let mut data = vec![0u8; 8 * 8];
    write_slot(
        &mut data,
        5,
        PidLocation {
            file_id: 1,
            chunk_idx: 0,
            page_idx: 3,
            flags: 0x01,
        },
    );

    let mut out = Vec::new();
    let edits = plan_auto(&data, &block, /* block_file_id */ 7, &mut out).unwrap();
    let e = edits
        .iter()
        .find(|e| e.vpid == 5)
        .expect("应有 vpid 5 的修复");
    assert_eq!(
        (e.new.file_id(), e.new.chunk_idx(), e.new.page_idx()),
        (7, 1, 7),
        "孤儿页在 chunk 1 page 7, file_id=7 — 旧实现会错写成 (1, 0, 71)"
    );
    assert_eq!(e.new.flags(), 0x01);
}

#[test]
fn auto_repair_accepts_runtime_page_size_flags() {
    let mut block = vec![0u8; 2 * 1024 * 1024];
    let off = 1024 * 1024 + 3 * 4096;
    let page = &mut block[off..off + 4096];
    page::page_init_header(page, page::PageType::Leaf);
    page::page_set_vpid(page, 9);

    let mut data = vec![0u8; 8 * 16];
    write_slot(
        &mut data,
        9,
        PidLocation {
            file_id: 1,
            chunk_idx: 0,
            page_idx: 3,
            flags: 0x11,
        },
    );
    let mut out = Vec::new();
    let edits = plan_auto(&data, &block, 7, &mut out).unwrap();
    let edit = edits.iter().find(|edit| edit.vpid == 9).unwrap();
    assert_eq!(
        (
            edit.new.file_id(),
            edit.new.chunk_idx(),
            edit.new.page_idx(),
            edit.new.flags()
        ),
        (7, 1, 3, 0x11)
    );
}

/// 找不到孤儿副本 → 标记 FREED, 且不得顺手把坐标改成硬编码 (1,0).
#[test]
fn auto_repair_marks_freed_without_rewriting_coordinates() {
    let block = vec![0u8; PAGE_SIZE as usize]; // 全零: 没有活页
    let mut data = vec![0u8; 8 * 16]; // 16 slots (vpid 9 需要)
    write_slot(
        &mut data,
        9,
        PidLocation {
            file_id: 3,
            chunk_idx: 2,
            page_idx: 40,
            flags: 0x01,
        },
    );
    let mut out = Vec::new();
    let edits = plan_auto(&data, &block, 3, &mut out).unwrap();
    let e = edits.iter().find(|e| e.vpid == 9).unwrap();
    assert_eq!(e.new.flags(), 0x08, "应标记 FREED");
    assert_eq!(
        (e.new.file_id(), e.new.chunk_idx(), e.new.page_idx()),
        (3, 2, 40),
        "FREED 应保留原坐标, 不得改写成硬编码值"
    );
}

#[test]
fn slot_round_trip() {
    let mut buf = vec![0u8; 64];
    let p = PidLocation {
        file_id: 1,
        chunk_idx: 0,
        page_idx: 5,
        flags: 0x01,
    };
    write_slot(&mut buf, 5, p);
    let r = read_slot(&buf, 5).unwrap();
    assert_eq!(r.file_id(), 1);
    assert_eq!(r.page_idx(), 5);
    assert_eq!(r.flags(), 0x01);
}
