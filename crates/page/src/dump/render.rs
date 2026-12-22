use crate::header::{PageType, page_type};
use crate::item::ItemKind;
use crate::varint::decode_varint;

use super::checkpoint::dump_checkpoint_array;
use super::ctx::DumpCtx;
use super::header::dump_header;
use super::items::dump_items;

/// 通用 dump: 处理 header + items + cp 数组, 出错时尽量保留已解析信息.
fn dump_impl(page: &[u8], kind: ItemKind) -> String {
    let pt = page_type(page);

    let mut ctx = DumpCtx {
        page,
        kind,
        pt,
        out: String::with_capacity(4096),
        item_decode_failed: false,
    };

    // 顶层标题
    wln!(
        &mut ctx,
        "============================================================"
    );
    wln!(
        &mut ctx,
        "PAGE DUMP ({}, {} bytes)",
        match kind {
            ItemKind::Leaf => "Leaf",
            ItemKind::Internal => "Internal",
        },
        page.len()
    );
    wln!(
        &mut ctx,
        "============================================================"
    );

    // 校验 magic
    if page.len() < 40 {
        wln!(
            ctx,
            "[ERROR] page too small: len={} (< 40B header)",
            page.len()
        );
        return ctx.out;
    }
    if page[0..4] != crate::header::PAGE_MAGIC {
        wln!(
            ctx,
            "[ERROR] bad magic: {:02X?} (expect 4C 43 42 50)",
            &page[0..4]
        );
        // 不 return: 仍尝试解析后面
    }

    // 一致性: page_type 字段和 kind 必须一致
    let pt_match = matches!(
        (ctx.pt, kind),
        (PageType::Leaf, ItemKind::Leaf) | (PageType::Internal, ItemKind::Internal)
    );
    if !pt_match {
        wln!(
            ctx,
            "[WARN] header.page_type ({:?}) != dump kind ({:?}), 输出仍按 dump kind 解析",
            ctx.pt,
            kind
        );
    }

    dump_header(&mut ctx);
    dump_items(&mut ctx);
    dump_checkpoint_array(&mut ctx);

    wln!(
        ctx,
        "============================================================"
    );
    wln!(ctx, "END OF PAGE DUMP");
    wln!(
        ctx,
        "============================================================"
    );
    ctx.out
}

/// 解析并格式化 Leaf Page.
pub fn dump_leaf_page(page: &[u8]) -> String {
    dump_impl(page, ItemKind::Leaf)
}

/// 解析并格式化 Internal Page.
pub fn dump_internal_page(page: &[u8]) -> String {
    dump_impl(page, ItemKind::Internal)
}

/// 解析并把 dump 输出直接写到 stderr. 出错时 dump 仍包含错误信息.
pub fn dump_leaf_page_to_stderr(page: &[u8]) {
    eprint!("{}", dump_leaf_page(page));
}

pub fn dump_internal_page_to_stderr(page: &[u8]) {
    eprint!("{}", dump_internal_page(page));
}

// ===== 一些辅助: 用于 dump 时按类型打印 varint 长度 (避免引入对 varint 模块循环依赖) =====
//
// 这里不复用 varint: 因 dump 模块位置独立, 仅用最小工具函数避免循环.
#[allow(dead_code)]
fn _decode_first_varint_for_debug(page: &[u8], off: usize) -> Option<(u32, usize)> {
    decode_varint(&page[off..])
}
