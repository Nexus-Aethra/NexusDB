/// 索引行首字节 (与 S/H/L/T/Z/#/$ 均不冲突).
pub const KIND_INDEX: u8 = b'I';

/// ⭐ F65: 全局 UNIQUE 占坑行首字节 (与 S/H/L/T/Z/#/$/I 均不冲突).
/// 行在 email-shard 上 (按 unique 值路由), key = `[U][iid u32 BE][enc_val]`,
/// value = `[state 1B][txn_id u64 LE][pk...]` (state: 1=PENDING / 2=COMMITTED).
pub const KIND_UNIQUE: u8 = b'U';

/// 占坑行 key: `[U][iid u32 BE][enc_val]` (enc_val 同索引值编码).
pub fn unique_slot_key(iid: u32, enc_val: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + enc_val.len());
    out.push(KIND_UNIQUE);
    out.extend_from_slice(&iid.to_be_bytes());
    out.extend_from_slice(enc_val);
    out
}

/// 索引值段的型别字节 (参与排序: 数值 < 字节串).
pub const IVAL_NUM: u8 = 0x01;
pub const IVAL_BYTES: u8 = 0x02;
/// ⭐ F81: Decimal 索引值型别字节 (17B: 型别 + 16B i128 符号翻转 BE 保序).
pub const IVAL_DECIMAL: u8 = 0x03;
/// ⭐ PG 兼容 (FMT_VER 7): 复合索引值型别字节
/// (`[0x04][nseg][u16 len][enc]...` 长度前缀拼接, 防分界歧义).
pub const IVAL_COMPOSITE: u8 = 0x04;

/// 整个 iid 的扫描前缀: `[I][iid u32 BE]`.
pub fn index_prefix(iid: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(5);
    out.push(KIND_INDEX);
    out.extend_from_slice(&iid.to_be_bytes());
    out
}

/// 等值扫描前缀: `[I][iid][enc_val]` (enc_val 来自 encode_index_num/bytes).
pub fn index_value_prefix(iid: u32, enc_val: &[u8]) -> Vec<u8> {
    let mut out = index_prefix(iid);
    out.extend_from_slice(enc_val);
    out
}

/// 完整索引行: `[I][iid][enc_val][pk]` (value 为空; 一对多 = 相邻多行).
pub fn encode_index_entry(iid: u32, enc_val: &[u8], pk: &[u8]) -> Vec<u8> {
    let mut out = index_value_prefix(iid, enc_val);
    out.extend_from_slice(pk);
    out
}

/// 数值列索引值: `[IVAL_NUM][8B 保序]` (i64 用 encode_idx, f64 用 encode_f64_ordered).
pub fn encode_index_num(ordered8: [u8; 8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(IVAL_NUM);
    out.extend_from_slice(&ordered8);
    out
}

/// ⭐ F81: Decimal 列索引值: `[IVAL_DECIMAL][16B i128 保序]` (17B 定长).
pub fn encode_index_decimal(ordered16: [u8; 16]) -> Vec<u8> {
    let mut out = Vec::with_capacity(17);
    out.push(IVAL_DECIMAL);
    out.extend_from_slice(&ordered16);
    out
}

/// 字节串列索引值: `[IVAL_BYTES][转义体][0x00 0x00]`.
/// 转义 `0x00 → 0x00 0xFF` 保持字典序且与终结符 `0x00 0x00` 无歧义.
pub fn encode_index_bytes(val: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + val.len());
    out.push(IVAL_BYTES);
    for &b in val {
        out.push(b);
        if b == 0x00 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0x00, 0x00]);
    out
}

/// 解析索引行 `[I][iid][enc_val][pk]` → (iid, val_bytes 原值, pk).
/// 值段自定界: 数值定长 9B; 字节串扫描终结符 (转义还原).
pub fn split_index_entry(encoded: &[u8]) -> Option<(u32, Vec<u8>, &[u8])> {
    if encoded.len() < 6 || encoded[0] != KIND_INDEX {
        return None;
    }
    let iid = u32::from_be_bytes(encoded[1..5].try_into().ok()?);
    let (enc_val, pk) = split_index_val(&encoded[5..])?;
    let val = decode_index_val(enc_val)?;
    Some((iid, val, pk))
}

/// 切分值段: `[enc_val 原样(含型别字节)][pk]` → (enc_val, pk).
/// 用于范围扫描时直接以编码形态与界比较 (memcmp 保序, 免解码).
pub fn split_index_val(rest: &[u8]) -> Option<(&[u8], &[u8])> {
    match *rest.first()? {
        IVAL_NUM => {
            if rest.len() < 9 {
                return None;
            }
            Some((&rest[..9], &rest[9..]))
        }
        IVAL_DECIMAL => {
            if rest.len() < 17 {
                return None;
            }
            Some((&rest[..17], &rest[17..]))
        }
        IVAL_BYTES => {
            let body = &rest[1..];
            let mut i = 0usize;
            loop {
                if *body.get(i)? != 0x00 {
                    i += 1;
                    continue;
                }
                match *body.get(i + 1)? {
                    0xFF => i += 2,
                    0x00 => return Some((&rest[..1 + i + 2], &body[i + 2..])),
                    _ => return None,
                }
            }
        }
        // ⭐ PG 兼容 (FMT_VER 7): 复合索引值 `[IVAL_COMPOSITE][nseg][u16 len][enc]...`
        IVAL_COMPOSITE => {
            let nseg = *rest.get(1)? as usize;
            let mut pos = 2usize;
            for _ in 0..nseg {
                if pos + 2 > rest.len() {
                    return None;
                }
                let seg = u16::from_le_bytes(rest[pos..pos + 2].try_into().ok()?) as usize;
                pos += 2;
                if pos + seg > rest.len() {
                    return None;
                }
                pos += seg;
            }
            Some((&rest[..pos], &rest[pos..]))
        }
        _ => None,
    }
}

/// 解码值段 (enc_val 含型别字节) → 原值字节 (数值 = 8B 保序编码, 字节串 = 还原体).
/// ⭐ PG 兼容 (FMT_VER 7): 复合段无单一"原值" — 原样返回拼接字节
/// (字节序 = 索引序; 调用方按列取值需自行 split, 覆盖索引路径已禁复合).
pub fn decode_index_val(enc_val: &[u8]) -> Option<Vec<u8>> {
    match *enc_val.first()? {
        IVAL_NUM => (enc_val.len() == 9).then(|| enc_val[1..9].to_vec()),
        IVAL_DECIMAL => (enc_val.len() == 17).then(|| enc_val[1..17].to_vec()),
        IVAL_BYTES => {
            let body = enc_val.get(1..enc_val.len().checked_sub(2)?)?;
            let mut val = Vec::with_capacity(body.len());
            let mut i = 0usize;
            while i < body.len() {
                let b = body[i];
                val.push(b);
                i += if b == 0x00 { 2 } else { 1 }; // 跳过转义 0xFF
            }
            Some(val)
        }
        IVAL_COMPOSITE => Some(enc_val.to_vec()),
        _ => None,
    }
}
