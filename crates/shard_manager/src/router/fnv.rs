// =====================================================================
// 哈希算法: FNV-1a 64 位
// =====================================================================

/// FNV-1a 64 位偏移基准值 (规范常量).
pub const FNV1A64_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
/// FNV-1a 64 位质数 (规范常量).
pub const FNV1A64_PRIME: u64 = 0x0000_0100_0000_01b3;

/// 增量式 FNV-1a 64 位哈希状态.
///
/// 分多次 `write` 等价于对拼接后的字节序列一次性哈希 —— 这正是把
/// `(db, table, key)` 三段拼起来算一个哈希所需, 且不需要分配中间 buffer.
#[derive(Debug, Clone, Copy)]
pub struct Fnv1a64(u64);

impl Fnv1a64 {
    /// 新建状态.
    pub const fn new() -> Self {
        Self(FNV1A64_OFFSET)
    }

    /// 写入字节.
    pub fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= b as u64;
            self.0 = self.0.wrapping_mul(FNV1A64_PRIME);
        }
    }

    /// 写入长度前缀 + 字节 (避免拼接歧义).
    ///
    /// 没有长度前缀时 `(db="ab", key="c")` 与 `(db="a", key="bc")` 会产生
    /// 相同的字节流, 进而碰撞到同一 shard. 8 字节小端长度把两段隔开.
    pub fn write_len_prefixed(&mut self, bytes: &[u8]) {
        self.write(&(bytes.len() as u64).to_le_bytes());
        self.write(bytes);
    }

    /// 收尾取值.
    pub fn finish(&self) -> u64 {
        self.0
    }
}

impl Default for Fnv1a64 {
    fn default() -> Self {
        Self::new()
    }
}

/// 一次性计算 FNV-1a 64 位哈希.
pub fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h = Fnv1a64::new();
    h.write(bytes);
    h.finish()
}
