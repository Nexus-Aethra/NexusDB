/// f64 → 8B big-endian 保序编码 (ZSet score).
/// 正数翻符号位、负数全翻 → 字节字典序等于数值序. NaN 由 caller 拦截.
pub fn encode_f64_ordered(f: f64) -> [u8; 8] {
    let bits = f.to_bits();
    let mask = if bits & 0x8000_0000_0000_0000 != 0 {
        0xFFFF_FFFF_FFFF_FFFF // 负数: 全翻
    } else {
        0x8000_0000_0000_0000 // 正数/0: 翻符号位
    };
    (bits ^ mask).to_be_bytes()
}

/// 逆变换: 8B 保序编码 → f64.
pub fn decode_f64_ordered(b: [u8; 8]) -> f64 {
    let ordered = u64::from_be_bytes(b);
    let mask = if ordered & 0x8000_0000_0000_0000 != 0 {
        0x8000_0000_0000_0000 // 原正数
    } else {
        0xFFFF_FFFF_FFFF_FFFF // 原负数
    };
    f64::from_bits(ordered ^ mask)
}

/// i64 → 8B big-endian 保序编码 (List 索引; 负 head 排在正 tail 前).
pub fn encode_idx(i: i64) -> [u8; 8] {
    ((i as u64) ^ 0x8000_0000_0000_0000).to_be_bytes()
}

/// 逆变换: 8B → i64.
pub fn decode_idx(b: [u8; 8]) -> i64 {
    (u64::from_be_bytes(b) ^ 0x8000_0000_0000_0000) as i64
}

/// ⭐ F81: i128 → 16B 符号翻转 BE 保序编码 (Decimal 定标整数; memcmp 保序).
pub fn encode_i128_ordered(i: i128) -> [u8; 16] {
    ((i as u128) ^ (1u128 << 127)).to_be_bytes()
}

/// 逆变换: 16B → i128.
pub fn decode_i128_ordered(b: [u8; 16]) -> i128 {
    (u128::from_be_bytes(b) ^ (1u128 << 127)) as i128
}
