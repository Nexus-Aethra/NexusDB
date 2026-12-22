/// 类型字节 (BTree 物理 key 首字节, 隔离命名空间).
pub const KIND_STRING: u8 = b'S';
pub const KIND_HASH: u8 = b'H';
pub const KIND_LIST: u8 = b'L';
pub const KIND_SET: u8 = b'T';
pub const KIND_ZSET: u8 = b'Z';

/// subkind (复合结构第二字节): data 行统一用 SUB_DATA.
pub const SUB_DATA: u8 = 1;
/// ZSet 专属: score→member 有序索引行 (排在 member→score 之后).
pub const SUB_ZSCORE: u8 = 2;

pub(super) fn push_varint(buf: &mut Vec<u8>, mut v: u32) {
    while v >= 0x80 {
        buf.push((v as u8 & 0x7F) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

pub(super) fn read_varint(buf: &[u8]) -> Option<(u32, usize)> {
    let mut v = 0u32;
    let mut shift = 0u32;
    for (i, &b) in buf.iter().enumerate().take(5) {
        v |= ((b & 0x7F) as u32) << shift;
        if b & 0x80 == 0 {
            return Some((v, i + 1));
        }
        shift += 7;
    }
    None
}

/// String 单值 key: `[S][klen][key]`.
pub fn encode_string(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + 2 + key.len());
    out.push(KIND_STRING);
    push_varint(&mut out, key.len() as u32);
    out.extend_from_slice(key);
    out
}

/// ⭐ S2: `[S][varint klen][key]` 物理 key → 逻辑 key (全表扫提取 pk 用).
pub fn split_string(pkey: &[u8]) -> Option<&[u8]> {
    if pkey.first() != Some(&KIND_STRING) {
        return None;
    }
    let (klen, n) = read_varint(&pkey[1..])?;
    let start = 1 + n;
    pkey.get(start..start + klen as usize)
}
