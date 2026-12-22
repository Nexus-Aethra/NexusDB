// Leaf page 子模块：create。
use crate::checkpoint::Checkpoint;
use crate::checkpoint::CheckpointHeader;
use crate::checkpoint::write_checkpoint;
use crate::checkpoint::write_checkpoint_header;
use crate::error::PageError;
use crate::header::PAGE_HEADER_SIZE;
use crate::header::PAGE_SIZE;
use crate::header::PageType;
use crate::header::is_supported_page_size;
use crate::header::page_free_off;
use crate::header::page_init_header;
use crate::header::page_set_free_off;
use crate::item::encode_leaf_item;

/// 创建空 leaf page.
pub fn leaf_new() -> [u8; PAGE_SIZE] {
    let mut page = [0u8; PAGE_SIZE];
    page_init_header(&mut page, PageType::Leaf);
    write_checkpoint_header(&mut page, CheckpointHeader::default());
    page
}

/// Runtime-sized leaf page constructor (4/8/16/32 KiB layouts).
pub fn leaf_new_sized(page_size: usize) -> Vec<u8> {
    assert!(
        is_supported_page_size(page_size),
        "unsupported page size: {page_size}"
    );
    let mut page = vec![0u8; page_size];
    page_init_header(&mut page, PageType::Leaf);
    write_checkpoint_header(&mut page, CheckpointHeader::default());
    page
}

/// 初始化哨兵 (空 page 第一次插入时调用).
///
/// 写入哨兵 item (shared=0, key_unshared_len=0) 到 PAGE_HEADER_SIZE 处,
/// 设置 cp[0] 指向哨兵. **key_count 不变** (哨兵不计入 key_count).
///
/// 这样:
/// - key_count 始终是真实 key 数 (向后兼容现有测试)
/// - cp[0] 段首是哨兵, 但 PageIndex 维护 item_count 含哨兵
pub(crate) fn init_sentinel(page: &mut [u8]) -> Result<(), PageError> {
    if page_free_off(page) as usize != PAGE_HEADER_SIZE {
        // page 已经有内容, 不重复初始化
        return Ok(());
    }
    let mut buf = [0u8; 4096];
    let n = encode_leaf_item(&mut buf, &[], b"", b"[]")?;
    let off = PAGE_HEADER_SIZE;
    page[off..off + n].copy_from_slice(&buf[..n]);
    page_set_free_off(page, (off + n) as u16);
    // key_count 不变 (哨兵不计入)
    let hdr = CheckpointHeader {
        checkpoint_count: 1,
        ..Default::default()
    };
    write_checkpoint_header(page, hdr);
    write_checkpoint(
        page,
        0,
        Checkpoint {
            item_count: 1, // 哨兵
            first_item_off: off as u16,
        },
    );
    Ok(())
}
