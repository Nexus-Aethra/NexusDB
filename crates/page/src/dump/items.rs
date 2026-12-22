use crate::header::{page_free_off, page_key_count};
use crate::item::{ItemKind, decode_item};

use super::ctx::{DumpCtx, fmt_bytes_short};

/// 打印所有 items (从 PAGE_HEADER_SIZE 顺序扫描到 free_off).
pub(super) fn dump_items(ctx: &mut DumpCtx<'_>) {
    if ctx.item_decode_failed {
        wln!(ctx, "=== Items (skipped, previous decode failed) ===");
        return;
    }

    let free_off = page_free_off(ctx.page) as usize;
    let key_count = page_key_count(ctx.page) as usize;
    wln!(
        ctx,
        "=== Items (start=0x{:04X} end=0x{:04X} key_count={}) ===",
        crate::header::PAGE_HEADER_SIZE,
        free_off,
        key_count
    );

    let mut off = crate::header::PAGE_HEADER_SIZE;
    let mut prev_key: Vec<u8> = Vec::new();
    let mut idx = 0usize;

    while off < free_off {
        match decode_item(ctx.page, off, ctx.kind) {
            Ok((item, n)) => {
                let full = match item.full_key(&prev_key) {
                    Ok(k) => k,
                    Err(_) => {
                        // ⭐ 损坏 item (shared 越界): 标记并停止 dump,
                        // 不静默产出错 key.
                        ctx.item_decode_failed = true;
                        return;
                    }
                };
                let shared_str = if item.shared_prefix_len > 0 {
                    format!("shared={}", item.shared_prefix_len)
                } else {
                    "shared=0".to_string()
                };
                match ctx.kind {
                    ItemKind::Leaf => {
                        let val_str = if item.value.is_empty() {
                            "<empty>".to_string()
                        } else {
                            format!("{:?}", fmt_bytes_short(item.value, 64))
                        };
                        wln!(
                            ctx,
                            "  item[{:03}] @ 0x{:04X} sz={:3}B {} key_unshared={}B key={:?} value={}",
                            idx,
                            off,
                            n,
                            shared_str,
                            item.key_unshared_len,
                            fmt_bytes_short(&full, 64),
                            val_str
                        );
                    }
                    ItemKind::Internal => {
                        wln!(
                            ctx,
                            "  item[{:03}] @ 0x{:04X} sz={:3}B {} key_unshared={}B key={:?} child_vpid=0x{:016X}",
                            idx,
                            off,
                            n,
                            shared_str,
                            item.key_unshared_len,
                            fmt_bytes_short(&full, 64),
                            item.child_vpid
                        );
                    }
                }
                prev_key = full;
                off += n;
                idx += 1;
            }
            Err(e) => {
                wln!(
                    ctx,
                    "  item[{:03}] @ 0x{:04X} [ERROR] decode failed: {}",
                    idx,
                    off,
                    e
                );
                wln!(
                    ctx,
                    "    raw bytes at off (next 32B): {:02X?}",
                    &ctx.page[off..(off + 32).min(ctx.page.len()).min(free_off)]
                );
                ctx.item_decode_failed = true;
                return;
            }
        }
    }

    if off != free_off {
        wln!(
            ctx,
            "  [WARN] scan stopped at off=0x{:04X} but free_off=0x{:04X} (delta={}B)",
            off,
            free_off,
            free_off as isize - off as isize
        );
    }

    // 设计: item 0 是哨兵 (shared=0, key_unshared_len=0, 空 key).
    //      header.key_count 仅统计真实 keys (= item 0 之后的 items 数).
    //      所以 decoded items == key_count + 1 (含哨兵) 是预期.
    let has_sentinel = idx >= 1
        && !ctx.page.is_empty()
        && decode_item(ctx.page, crate::header::PAGE_HEADER_SIZE, ctx.kind)
            .map(|(it, _)| it.shared_prefix_len == 0 && it.key_unshared_len == 0)
            .unwrap_or(false);
    let expected_decoded = if has_sentinel {
        key_count + 1
    } else {
        key_count
    };
    if key_count != 0 && idx != expected_decoded {
        wln!(
            ctx,
            "  [WARN] decoded {} items but expected {} (= key_count{}{} + sentinel)",
            idx,
            expected_decoded,
            key_count,
            if has_sentinel { " + 1" } else { "" }
        );
    }
}
