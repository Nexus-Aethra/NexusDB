//! 调试工具: 把 page 解析成可读的字符串输出到 stderr.
//!
//! ## 两个入口
//!
//! - [`dump_leaf_page`]     : 解析并打印 Leaf Page.
//! - [`dump_internal_page`] : 解析并打印 Internal Page.
//!
//! ## 输出格式
//!
//! 1. **Page Header** (40B 字段: magic / type / flags / key_count / free_off /
//!    prefix_overlap / version / vpid / chunk_log_off).
//! 2. **完整 Items** — 每个 item 的: offset, shared_prefix_len, key_unshared_len,
//!    key 完整还原 + value/child_vpid (按 ItemKind 决定).
//! 3. **Checkpoint Array** — cp header + 每一个 cp[i] 的 item_count /
//!    first_item_off / 段首 key 还原.
//!
//! **如果中途任意一步出错**, 先把已成功解析的部分输出, 再输出 `[ERROR] <msg>`,
//! 并保留解析失败的 item 处已 dump 的原始字节, 便于定位.
//!
//! ## 用法
//!
//! ```ignore
//! use page::dump::dump_leaf_page;
//! eprintln!("{}", dump_leaf_page(&page));
//! ```

/// 追加一行到 ctx.out.
macro_rules! wln {
    ($ctx:expr, $($arg:tt)*) => {{
        use std::fmt::Write as _;
        let _ = writeln!($ctx.out, $($arg)*);
    }};
}
mod checkpoint;
mod ctx;
#[cfg(test)]
mod dump_bounds;
mod header;
mod items;
mod pid;
mod render;
#[cfg(test)]
mod tests;

pub use pid::{dump_pid_location, dump_pid_location_bytes, dump_pid_locations};
pub use render::{
    dump_internal_page, dump_internal_page_to_stderr, dump_leaf_page, dump_leaf_page_to_stderr,
};
