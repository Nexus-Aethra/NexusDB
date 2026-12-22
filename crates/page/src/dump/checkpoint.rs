use crate::checkpoint::{read_checkpoint, read_checkpoint_header};
use crate::item::decode_item;

use super::ctx::{DumpCtx, fmt_bytes_short};

/// 打印 checkpoint array.
pub(super) fn dump_checkpoint_array(ctx: &mut DumpCtx<'_>) {
    wln!(ctx, "=== Checkpoint Array ===");
    let (hdr, hdr_off) = read_checkpoint_header(ctx.page);
    wln!(ctx, "  cp_hdr @ 0x{:04X}", hdr_off);
    wln!(ctx, "    checkpoint_count = {}", hdr.checkpoint_count);
    wln!(ctx, "    min_per_cp       = {}", hdr.min_per_cp);
    wln!(ctx, "    max_per_cp       = {}", hdr.max_per_cp);
    wln!(ctx, "    flags            = 0x{:04X}", hdr.flags);

    if hdr.checkpoint_count == 0 {
        wln!(ctx, "  (no checkpoints)");
        return;
    }

    let mut prev_off: usize = usize::MAX;
    for i in 0..hdr.checkpoint_count as usize {
        let cp = read_checkpoint(ctx.page, i);
        wln!(
            ctx,
            "  cp[{:02}] item_count={:3} first_item_off=0x{:04X}({:5})",
            i,
            cp.item_count,
            cp.first_item_off,
            cp.first_item_off
        );

        // 还原段首 key (shared 必须 = 0)
        match decode_item(ctx.page, cp.first_item_off as usize, ctx.kind) {
            Ok((item, _n)) => {
                if item.shared_prefix_len != 0 {
                    wln!(
                        ctx,
                        "    [ERROR] cp[{}] first item shared_prefix_len={} (expected 0). key_unshared={:?}",
                        i,
                        item.shared_prefix_len,
                        fmt_bytes_short(item.key_unshared, 64)
                    );
                } else {
                    wln!(
                        ctx,
                        "    seg_head_key = {:?}",
                        fmt_bytes_short(item.key_unshared, 64)
                    );
                }
            }
            Err(e) => {
                wln!(
                    ctx,
                    "    [ERROR] cp[{}] decode failed at off=0x{:04X}: {}",
                    i,
                    cp.first_item_off,
                    e
                );
                return;
            }
        }

        // 段连续性检查: cp[i+1].first_item_off == cp[i].first_item_off + sum(item_bytes)
        if prev_off != usize::MAX && cp.first_item_off as usize <= prev_off {
            wln!(
                ctx,
                "    [WARN] cp[{}] first_item_off=0x{:04X} <= prev cp first_off=0x{:04X} (段不递增)",
                i,
                cp.first_item_off,
                prev_off
            );
        }
        prev_off = cp.first_item_off as usize;
    }
}
