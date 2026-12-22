#[derive(Clone, Debug)]
pub struct Segment {
    /// 段首 item 在 page 中的字节偏移
    pub first_item_off: u16,
    /// 段内 item 数 (含哨兵 if 第一段)
    pub item_count: u16,
    /// 段首 item 的完整 key (cached)
    pub first_full_key: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct PageIndex {
    /// segments[0] = cp[0] (包含哨兵 + 真实 items, first_full_key = 空)
    /// segments[1..] = cp[1..] (真实 items)
    pub segments: Vec<Segment>,
    pub key_count: usize,
}
