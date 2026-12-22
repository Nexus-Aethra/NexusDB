// Internal page 子模块：create。
use crate::checkpoint::CheckpointHeader;
use crate::checkpoint::write_checkpoint_header;
use crate::header::PAGE_SIZE;
use crate::header::PageType;
use crate::header::is_supported_page_size;
use crate::header::page_init_header;

/// 创建空 internal page.
pub fn internal_new() -> [u8; PAGE_SIZE] {
    let mut page = [0u8; PAGE_SIZE];
    page_init_header(&mut page, PageType::Internal);
    write_checkpoint_header(&mut page, CheckpointHeader::default());
    page
}

/// Runtime-sized internal page constructor (4/8/16/32 KiB layouts).
pub fn internal_new_sized(page_size: usize) -> Vec<u8> {
    assert!(
        is_supported_page_size(page_size),
        "unsupported page size: {page_size}"
    );
    let mut page = vec![0u8; page_size];
    page_init_header(&mut page, PageType::Internal);
    write_checkpoint_header(&mut page, CheckpointHeader::default());
    page
}
