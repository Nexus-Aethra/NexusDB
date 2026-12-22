use crate::header::{PageType, page_free_off, page_key_count, page_version, page_vpid};

use super::ctx::DumpCtx;

/// 打印 page header 字段 (40B).
pub(super) fn dump_header(ctx: &mut DumpCtx<'_>) {
    let p = ctx.page;
    let magic = &p[0..4];
    let pt_byte = p[4];
    let flags = p[5];
    let key_count = page_key_count(p);
    let free_off = page_free_off(p);
    let prefix_overlap = u16::from_le_bytes(p[0x0A..0x0C].try_into().unwrap());
    let version = page_version(p);
    let vpid = page_vpid(p);
    let chunk_log_off = u16::from_le_bytes(p[0x20..0x22].try_into().unwrap());

    wln!(ctx, "=== Page Header (40B @ 0x0000) ===");
    wln!(
        ctx,
        "  magic       = {:02X?} (expect 4C 43 42 50 = \"LCBP\")",
        magic
    );
    wln!(
        ctx,
        "  page_type   = {} (raw byte={})",
        match ctx.pt {
            PageType::Meta => "Meta",
            PageType::Internal => "Internal",
            PageType::Leaf => "Leaf",
            PageType::Overflow => "Overflow",
            PageType::OverflowIndex => "OverflowIndex",
            PageType::VectorMeta => "VectorMeta",
            PageType::VectorBlock => "VectorBlock",
            PageType::VectorExtent => "VectorExtent",
        },
        pt_byte
    );
    wln!(
        ctx,
        "  flags       = 0x{:02X} (bit0=dirty bit1=in_txn)",
        flags
    );
    wln!(ctx, "  key_count   = {}", key_count);
    wln!(ctx, "  free_off    = {} (item area end)", free_off);
    wln!(ctx, "  prefix_overlap = {}", prefix_overlap);
    wln!(ctx, "  version     = {}", version);
    wln!(ctx, "  vpid        = 0x{:016X}", vpid);
    wln!(ctx, "  chunk_log_off = {}", chunk_log_off);
}
