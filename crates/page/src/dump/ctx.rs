use crate::header::PageType;
use crate::item::ItemKind;

/// 单个 dump 失败的上下文信息.
pub(super) struct DumpCtx<'a> {
    pub(super) page: &'a [u8],
    pub(super) kind: ItemKind,
    pub(super) pt: PageType,
    pub(super) out: String,
    /// 已成功解析的 item 数量 (出错后停止继续 decode items).
    pub(super) item_decode_failed: bool,
}

pub(super) fn fmt_bytes_short(b: &[u8], max: usize) -> String {
    if b.len() <= max {
        String::from_utf8_lossy(b).into_owned()
    } else {
        format!(
            "{}...({}B total)",
            String::from_utf8_lossy(&b[..max]),
            b.len()
        )
    }
}
