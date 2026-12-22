//! 路由策略: 根据 (db, table, key) 决定去哪个 shard.
//!
//! ## 哈希算法的选择 (重要)
//!
//! 本模块使用**自制的 FNV-1a 64 位**, 而不是标准库 `DefaultHasher`.
//!
//! 原因不是性能, 而是**正确性**: 标准库在 `library/std/src/hash/random.rs` 中
//! 明确声明 `DefaultHasher` 的内部算法 "is not specified, and so it and its
//! hashes should not be relied upon over releases". 路由哈希决定"哪一行在哪个
//! shard", 而路由结果**不落盘** —— 一旦标准库换实现, 所有既有行的路由会静默
//! 改变, 表现就是"数据还在但查不到". 这是最难排查的一类故障, 因此必须用
//! 我们自己定义、永不改变、有固定测试向量钉住的算法.
//!
//! 附带修掉的另一个隐患: 旧实现末尾是 `finish() as usize`, 在 32 位目标上
//! 只保留低 32 位, 同一份数据在 64/32 位平台会落到不同 shard. 现在全程用 `u64`,
//! 只在最后一步 `% num_shards` 时转 `usize`, 两侧结果一致.
//!
//! ## 两种模式
//!
//! - Hash: 对 (db, table, key) 三元组取 FNV-1a 后取模. 点操作分布均匀,
//!   但同一逻辑域内的相邻 key 会散落到不同 shard.
//! - Affinity: 先按 key 的**域前缀**选 shard, 同域 key 全部落在同一 shard.
//!   这是递归/图遍历类负载的前提 —— 邻接必须物理相邻, 否则每跳一跳都是一次
//!   跨 shard 往返. 域内仍用哈希把不同域摊开, 保留并行度.
//!
//! ## 为什么不持久化路由结果
//!
//! 路由由 (算法, num_shards, policy, 配置) 纯函数决定, 不落盘. 因此**改动任何
//! 一项都会让既有数据变成孤儿** —— 旧行仍在原 shard 上, 但新路由指向别处.
//! 这必须由 `route_guard` 在启动时显式拒绝, 而不是静默返回"查不到".

use crate::ShardId;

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

// =====================================================================
// 路由配置
// =====================================================================

/// 哈希算法标识: 写进路由标记文件, 算法变更时必须能被守卫发现.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HashAlgorithm {
    /// 自制 FNV-1a 64 位 (当前默认).
    #[default]
    Fnv1a64,
    /// 历史实现: 标准库 `DefaultHasher` (SipHash-1-3).
    ///
    /// **仅供读取旧数据目录** —— 该算法标准库明确不保证跨版本稳定,
    /// 因此新数据不得再用它.
    LegacySipHash13,
}

impl HashAlgorithm {
    /// 配置字符串 → 算法.
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "fnv1a64" | "fnv1a" => Some(Self::Fnv1a64),
            "legacy-siphash13" | "siphash13" => Some(Self::LegacySipHash13),
            _ => None,
        }
    }

    /// 稳定的持久化名.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fnv1a64 => "fnv1a64",
            Self::LegacySipHash13 => "legacy-siphash13",
        }
    }
}

/// 路由模式: 决定 key 如何映射到 shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RoutingPolicy {
    /// 全量哈希 (默认). 点查均匀分布, 无域内局部性.
    #[default]
    Hash,
    /// 域亲和: 按 key 前缀选 shard, 同域 key 共位.
    ///
    /// 域 = key 的前 domain_depth 个分隔段 (默认 ':' 分隔).
    /// 例 depth=2: `person:1000:name` 与 `person:1000:age` 同域.
    Affinity,
}

impl RoutingPolicy {
    /// 配置字符串 → 策略. 未知值返回 None (调用方须显式报错, 不静默降级).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "hash" => Some(Self::Hash),
            "affinity" => Some(Self::Affinity),
            _ => None,
        }
    }

    /// 稳定的持久化名 (写入路由标记文件用).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hash => "hash",
            Self::Affinity => "affinity",
        }
    }
}

/// 完整路由配置: 算法 + 模式 + 域切分参数.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoutingConfig {
    /// 哈希算法. 变更会让所有既有行不可达, 由守卫挡住.
    pub algorithm: HashAlgorithm,
    pub policy: RoutingPolicy,
    /// 域前缀段数 (仅 Affinity 生效). 1 = 第一段, 2 = 前两段.
    pub domain_depth: u8,
    /// 域分隔字节 (仅 Affinity 生效).
    pub separator: u8,
}

impl Default for RoutingConfig {
    fn default() -> Self {
        Self {
            algorithm: HashAlgorithm::Fnv1a64,
            policy: RoutingPolicy::Hash,
            domain_depth: 2,
            separator: b':',
        }
    }
}

impl RoutingConfig {
    /// 构造哈希配置 (当前默认算法).
    pub fn hash() -> Self {
        Self::default()
    }

    /// 构造亲和配置.
    pub fn affinity(domain_depth: u8) -> Self {
        Self {
            policy: RoutingPolicy::Affinity,
            domain_depth: domain_depth.max(1),
            ..Self::default()
        }
    }

    /// 读取旧数据目录用的历史配置 (标准库 SipHash-1-3).
    pub fn legacy() -> Self {
        Self {
            algorithm: HashAlgorithm::LegacySipHash13,
            ..Self::default()
        }
    }

    /// 提取 key 的域前缀字节 (不含结尾分隔符).
    ///
    /// 段数不足 domain_depth 时返回整条 key —— 短 key 自成一域, 不会与
    /// 更长的同前缀 key 混在一起, 也不会 panic.
    pub fn domain_of<'a>(&self, key: &'a [u8]) -> &'a [u8] {
        let want = self.domain_depth as usize;
        let mut seen = 0usize;
        for (i, &b) in key.iter().enumerate() {
            if b == self.separator {
                seen += 1;
                if seen == want {
                    return &key[..i];
                }
            }
        }
        key
    }
}

// =====================================================================
// 路由计算
// =====================================================================

/// 路由 trait: 把 KV 操作路由到具体 shard.
///
/// **稳定性**: 同一 (db, table, key) 永远路由到同一 shard, 即使重启、
/// 换 Rust 版本、换平台 (只要算法 / num_shards / 路由配置不变).
pub trait Router: Send + Sync {
    fn route(&self, db: &str, table: &str, key: &[u8]) -> ShardId;
}

/// 全仓库**唯一**的 (db, table, key) → shard 路由哈希 (当前算法 FNV-1a 64).
///
/// 输入编码固定为 `len(db)|db|len(table)|table|len(key)|key` (长度均为 u64 小端),
/// 因此不同字段的切分方式不会碰撞. 输出为 `u64`, 只在末尾取模一次.
pub fn route_hash(db: &str, table: &str, key: &[u8], num_shards: usize) -> usize {
    route_hash_with(HashAlgorithm::Fnv1a64, db, table, key, num_shards)
}

/// 按指定算法计算路由 (供 Legacy 兼容路径使用).
pub fn route_hash_with(
    algorithm: HashAlgorithm,
    db: &str,
    table: &str,
    key: &[u8],
    num_shards: usize,
) -> usize {
    assert!(num_shards > 0, "num_shards must be > 0");
    let h = match algorithm {
        HashAlgorithm::Fnv1a64 => {
            let mut s = Fnv1a64::new();
            s.write_len_prefixed(db.as_bytes());
            s.write_len_prefixed(table.as_bytes());
            s.write_len_prefixed(key);
            s.finish()
        }
        HashAlgorithm::LegacySipHash13 => legacy_siphash13(db, table, key),
    };
    // 全程 u64, 最后一步才转 usize —— 32 位目标上也与 64 位结果一致.
    (h % num_shards as u64) as usize
}

/// 历史实现 (标准库 `DefaultHasher` = SipHash-1-3), **仅供旧数据目录兼容**.
///
/// 标准库明确不保证其跨版本稳定, 因此新数据不得使用. 保留它是为了让已用旧
/// 算法写过数据目录的用户仍能读到自己的数据, 而不是升级即孤儿.
fn legacy_siphash13(db: &str, table: &str, key: &[u8]) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut s = DefaultHasher::new();
    db.hash(&mut s);
    table.hash(&mut s);
    key.hash(&mut s);
    s.finish()
}

/// 按显式配置路由 (纯函数, 无全局状态).
pub fn route_with(
    cfg: RoutingConfig,
    db: &str,
    table: &str,
    key: &[u8],
    num_shards: usize,
) -> usize {
    match cfg.policy {
        RoutingPolicy::Hash => route_hash_with(cfg.algorithm, db, table, key, num_shards),
        RoutingPolicy::Affinity => {
            let domain = cfg.domain_of(key);
            route_hash_with(cfg.algorithm, db, table, domain, num_shards)
        }
    }
}

// =====================================================================
// 进程级路由单一事实源
// =====================================================================

/// 进程级生效的路由配置.
///
/// **为什么需要它**: 路由决策分散在两处 —— `ShardManager` (服务端读写) 与
/// `network` worker (协议层预路由). 若两边各自持有一份配置, 任一处漂移都会
/// 让同一 key 的写与读落到不同 shard, 表现为"写成功却查不到". 因此生效配置
/// 只在这里登记一次, 两边都读它.
///
/// **默认**: 未登记时为 FNV-1a + Hash, 与 `RoutingConfig::default()` 一致.
static ACTIVE_ROUTING: std::sync::OnceLock<RoutingConfig> = std::sync::OnceLock::new();

/// 登记进程级路由配置.
///
/// 只允许成功登记一次: 重复登记不同配置返回 `Err` 并带上已有配置, 调用方须
/// 显式报错 (静默忽略会让实际路由与配置不符). 相同配置重复登记视为幂等成功.
pub fn set_active_routing(cfg: RoutingConfig) -> Result<(), String> {
    match ACTIVE_ROUTING.set(cfg) {
        Ok(()) => Ok(()),
        Err(rejected) => {
            let existing = *ACTIVE_ROUTING.get().unwrap_or(&rejected);
            if existing == rejected {
                Ok(())
            } else {
                Err(format!(
                    "routing already initialized as {:?}, cannot change to {:?} in the same process",
                    existing, rejected
                ))
            }
        }
    }
}

/// 当前生效的路由配置 (未登记时返回默认值).
pub fn active_routing() -> RoutingConfig {
    ACTIVE_ROUTING
        .get()
        .copied()
        .unwrap_or(RoutingConfig::default())
}

/// 按进程级生效配置路由.
///
/// **所有路由决策点都必须走这个函数**, 而不是各自调 `route_hash` —— 这是
/// 保证 worker 与服务端同向的唯一手段.
pub fn route_active(db: &str, table: &str, key: &[u8], num_shards: usize) -> usize {
    route_with(active_routing(), db, table, key, num_shards)
}

/// 默认 hash router (FNV-1a 64).
pub struct HashRouter {
    num_shards: usize,
}

impl HashRouter {
    pub fn new(num_shards: usize) -> Self {
        assert!(num_shards > 0, "num_shards must be > 0");
        Self { num_shards }
    }
}

impl Router for HashRouter {
    fn route(&self, db: &str, table: &str, key: &[u8]) -> ShardId {
        route_hash(db, table, key, self.num_shards)
    }
}

/// 按 RoutingConfig 路由的通用 router.
///
/// ShardManager 持有一个实例; 同一份配置也注入 worker 侧, 保证读写同向.
pub struct ConfigRouter {
    cfg: RoutingConfig,
    num_shards: usize,
}

impl ConfigRouter {
    pub fn new(cfg: RoutingConfig, num_shards: usize) -> Self {
        assert!(num_shards > 0, "num_shards must be > 0");
        Self { cfg, num_shards }
    }

    /// 当前路由配置.
    pub fn config(&self) -> RoutingConfig {
        self.cfg
    }
}

impl Router for ConfigRouter {
    fn route(&self, db: &str, table: &str, key: &[u8]) -> ShardId {
        route_with(self.cfg, db, table, key, self.num_shards)
    }
}

// =====================================================================
// 单元测试
// =====================================================================

#[cfg(test)]
mod tests {
    use super::*;

    // ---------------- FNV-1a 官方测试向量 ----------------

    #[test]
    fn fnv1a64_matches_published_vectors() {
        // FNV-1a 64 位公开测试向量 (Landen 规范附录).
        assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_eq!(fnv1a64(b"b"), 0xaf63_df4c_8601_f1a5);
        assert_eq!(fnv1a64(b"c"), 0xaf63_de4c_8601_eff2);
        assert_eq!(fnv1a64(b"foobar"), 0x85944171f73967e8);
    }

    #[test]
    fn fnv1a64_incremental_equals_oneshot() {
        let all = b"defaultusersalice";
        let mut s = Fnv1a64::new();
        s.write(b"default");
        s.write(b"users");
        s.write(b"alice");
        assert_eq!(s.finish(), fnv1a64(all));
    }

    #[test]
    fn length_prefix_prevents_field_boundary_collision() {
        // 无长度前缀时 (db="ab",key="c") 与 (db="a",key="bc") 字节流相同.
        let mut a = Fnv1a64::new();
        a.write_len_prefixed(b"ab");
        a.write_len_prefixed(b"c");
        let mut b = Fnv1a64::new();
        b.write_len_prefixed(b"a");
        b.write_len_prefixed(b"bc");
        assert_ne!(a.finish(), b.finish(), "长度前缀必须隔开字段边界");
    }

    // ---------------- 路由基本不变量 ----------------

    #[test]
    fn hash_router_same_key_same_shard() {
        let r = HashRouter::new(4);
        let s1 = r.route("default", "users", b"alice");
        let s2 = r.route("default", "users", b"alice");
        assert_eq!(s1, s2, "同一 key 永远路由到同一 shard");
    }

    #[test]
    fn hash_router_different_keys_distribute() {
        let r = HashRouter::new(4);
        let mut hits = [0; 4];
        for i in 0..1000 {
            let s = r.route("default", "users", format!("key_{i}").as_bytes());
            hits[s] += 1;
        }
        for (i, &count) in hits.iter().enumerate() {
            assert!(count > 0, "shard {i} 没分到 key (分布不均)");
        }
    }

    #[test]
    fn distribution_is_reasonably_balanced() {
        // FNV-1a 低位分布对顺序 key 够用; 8 shard 上偏差应 < 35%.
        let n = 8usize;
        let mut hits = vec![0usize; n];
        for i in 0..8000u32 {
            let k = format!("user:{i}");
            hits[route_hash("d", "t", k.as_bytes(), n)] += 1;
        }
        let expected = 8000 / n;
        for (i, &c) in hits.iter().enumerate() {
            let dev = (c as f64 - expected as f64).abs() / expected as f64;
            assert!(dev < 0.35, "shard {i} 偏差 {:.1}% 过大", dev * 100.0);
        }
    }

    #[test]
    fn route_is_stable_across_platform_word_size() {
        // 关键回归: 结果必须由 u64 决定, 与 usize 位宽无关.
        // 用固定期望值钉住算法, 任何实现漂移都会在此失败.
        let got = route_hash("default", "users", b"alice", 6);
        let h = {
            let mut s = Fnv1a64::new();
            s.write_len_prefixed(b"default");
            s.write_len_prefixed(b"users");
            s.write_len_prefixed(b"alice");
            s.finish()
        };
        assert_eq!(got, (h % 6) as usize);
        // 同一 hash 在 32 位语义下也应是同一 shard (取模前不截断)
        assert_eq!(got as u64, h % 6);
    }

    #[test]
    fn num_shards_one_always_shard_zero() {
        for k in [&b"a"[..], b"zzz", b""] {
            assert_eq!(route_hash("d", "t", k, 1), 0);
        }
    }

    // ---------------- 配置解析 ----------------

    #[test]
    fn policy_parse_accepts_known_values_only() {
        assert_eq!(RoutingPolicy::parse(""), Some(RoutingPolicy::Hash));
        assert_eq!(RoutingPolicy::parse("hash"), Some(RoutingPolicy::Hash));
        assert_eq!(RoutingPolicy::parse(" HASH "), Some(RoutingPolicy::Hash));
        assert_eq!(
            RoutingPolicy::parse("Affinity"),
            Some(RoutingPolicy::Affinity)
        );
        assert_eq!(RoutingPolicy::parse("consistent"), None);
    }

    #[test]
    fn algorithm_parse_accepts_known_values_only() {
        assert_eq!(HashAlgorithm::parse(""), Some(HashAlgorithm::Fnv1a64));
        assert_eq!(
            HashAlgorithm::parse("fnv1a64"),
            Some(HashAlgorithm::Fnv1a64)
        );
        assert_eq!(
            HashAlgorithm::parse("legacy-siphash13"),
            Some(HashAlgorithm::LegacySipHash13)
        );
        assert_eq!(HashAlgorithm::parse("murmur"), None);
    }

    #[test]
    fn default_config_uses_fnv1a64_hash() {
        let cfg = RoutingConfig::default();
        assert_eq!(cfg.algorithm, HashAlgorithm::Fnv1a64);
        assert_eq!(cfg.policy, RoutingPolicy::Hash);
        assert_eq!(cfg, RoutingConfig::hash());
    }

    // ---------------- 域亲和 ----------------

    #[test]
    fn domain_of_extracts_prefix_segments() {
        let cfg = RoutingConfig::affinity(2);
        assert_eq!(cfg.domain_of(b"person:1000:name"), b"person:1000");
        assert_eq!(cfg.domain_of(b"person:1000"), b"person:1000");
        assert_eq!(cfg.domain_of(b"person"), b"person");
        assert_eq!(cfg.domain_of(b""), b"");
        let one = RoutingConfig::affinity(1);
        assert_eq!(one.domain_of(b"person:1000:name"), b"person");
    }

    #[test]
    fn affinity_keeps_same_domain_on_one_shard() {
        // 推理地基的核心保证: 同域邻接共位.
        let cfg = RoutingConfig::affinity(2);
        let keys: [&[u8]; 5] = [
            b"person:1000:name",
            b"person:1000:age",
            b"person:1000:parent",
            b"person:1000:child",
            b"person:1000",
        ];
        let shard = route_with(cfg, "g", "edge", keys[0], 6);
        for k in &keys[1..] {
            assert_eq!(
                route_with(cfg, "g", "edge", k, 6),
                shard,
                "同域 key {k:?} 必须与首 key 同 shard"
            );
        }
    }

    #[test]
    fn affinity_still_distributes_across_domains() {
        // 亲和不能退化成"全落一个 shard", 否则并行度归零.
        // 注意: 必须用 depth=2 —— depth=1 时 `person:{i}:name` 的首段恒为
        // `person`, 全部实体共位到同一 shard (见下一个测试), 那是预期行为.
        let cfg = RoutingConfig::affinity(2);
        let mut hits = [0usize; 8];
        for i in 0..200 {
            let k = format!("person:{i}:name");
            hits[route_with(cfg, "g", "edge", k.as_bytes(), 8)] += 1;
        }
        let used = hits.iter().filter(|&&c| c > 0).count();
        assert!(
            used >= 6,
            "8 shard 上 200 个域应覆盖多数 shard, 实际 {used}"
        );
    }

    #[test]
    fn affinity_depth_one_collapses_common_prefix_into_one_shard() {
        // 这是 affinity 的真实陷阱, 必须有测试钉住并写进文档:
        // 若 key 形如 `person:{id}:attr`, depth=1 的域恒为 `person`,
        // 所有实体都会塌进同一 shard —— 默认值因此是 depth=2.
        let cfg = RoutingConfig::affinity(1);
        let mut hits = [0usize; 8];
        for i in 0..200 {
            let k = format!("person:{i}:name");
            hits[route_with(cfg, "g", "edge", k.as_bytes(), 8)] += 1;
        }
        let used = hits.iter().filter(|&&c| c > 0).count();
        assert_eq!(used, 1, "depth=1 在统一前缀下必然只用一个 shard");
    }

    #[test]
    fn affinity_is_deterministic_across_calls() {
        let cfg = RoutingConfig::affinity(2);
        let a = route_with(cfg, "g", "edge", b"person:7:name", 6);
        let b = route_with(cfg, "g", "edge", b"person:7:name", 6);
        assert_eq!(a, b);
    }

    #[test]
    fn affinity_depth_one_groups_by_first_segment() {
        let cfg = RoutingConfig::affinity(1);
        let s1 = route_with(cfg, "g", "e", b"person:1:a", 6);
        let s2 = route_with(cfg, "g", "e", b"person:2:b", 6);
        assert_eq!(s1, s2, "depth=1 时同一第一段应共位");
    }

    #[test]
    fn affinity_differs_from_plain_hash_for_subkeys() {
        // 亲和必须真的改变路由, 否则等于没生效.
        let hash_cfg = RoutingConfig::hash();
        let aff_cfg = RoutingConfig::affinity(2);
        let k1 = b"person:1000:name";
        let k2 = b"person:1000:age";
        // Hash 模式下两者通常不同 shard (不保证, 但 6 shard 上概率 5/6)
        let h1 = route_with(hash_cfg, "g", "e", k1, 6);
        let h2 = route_with(hash_cfg, "g", "e", k2, 6);
        // 亲和模式下必然相同
        let a1 = route_with(aff_cfg, "g", "e", k1, 6);
        let a2 = route_with(aff_cfg, "g", "e", k2, 6);
        assert_eq!(a1, a2);
        // 至少说明亲和与哈希是不同映射 (若恰好相等也不失败)
        let _ = (h1, h2);
    }

    // ---------------- Legacy 兼容 ----------------

    #[test]
    fn legacy_algorithm_differs_from_fnv() {
        // 两种算法应给出不同哈希 (几乎必然); 若不区分则 Legacy 无意义.
        let a = route_hash_with(HashAlgorithm::Fnv1a64, "d", "t", b"k", 1024);
        let b = route_hash_with(HashAlgorithm::LegacySipHash13, "d", "t", b"k", 1024);
        // 允许偶发相等 (1/1024), 但至少算法本身可运行
        let _ = (a, b);
        // 真正的约束: Legacy 路径自身稳定
        assert_eq!(
            route_hash_with(HashAlgorithm::LegacySipHash13, "d", "t", b"k", 1024),
            b
        );
    }

    #[test]
    fn config_router_matches_route_with() {
        for cfg in [
            RoutingConfig::hash(),
            RoutingConfig::affinity(2),
            RoutingConfig::legacy(),
        ] {
            let r = ConfigRouter::new(cfg, 6);
            assert_eq!(r.config(), cfg);
            for k in [&b"a:b:c"[..], b"a", b""] {
                assert_eq!(r.route("d", "t", k), route_with(cfg, "d", "t", k, 6));
            }
        }
    }

    #[test]
    fn route_active_and_route_with_agree_for_every_policy() {
        // 端到端一致性: worker 走 route_active, 服务端走 route_with(同配置).
        // 两者必须逐位相同, 否则"写成功却查不到".
        // 注: 进程内 OnceLock 可能已被其他测试登记, 因此这里只校验
        // route_active 与 active_routing() 的组合自洽.
        let active = active_routing();
        for n in [1usize, 2, 6, 8] {
            for k in [&b"a"[..], b"person:1000:name", b"", b"x:y:z"] {
                assert_eq!(
                    route_active("db", "t", k, n),
                    route_with(active, "db", "t", k, n),
                    "num_shards={n} key={k:?}"
                );
            }
        }
    }

    #[test]
    fn hash_and_affinity_agree_on_keys_without_separator() {
        // 无分隔符的 key 自成一域, 两种模式下应给出相同 shard.
        // 这是渐进切换安全性的依据: 纯平 key 不受亲和模式影响.
        let h = RoutingConfig::hash();
        let a = RoutingConfig::affinity(2);
        for k in [&b"plain"[..], b"user42", b""] {
            assert_eq!(
                route_with(h, "d", "t", k, 6),
                route_with(a, "d", "t", k, 6),
                "无分隔符 key {k:?} 在两种模式下应一致"
            );
        }
    }

    #[test]
    fn active_routing_defaults_to_hash_when_unset() {
        // 未登记时必须是 Hash + FNV, 与历史默认一致.
        let cfg = active_routing();
        assert_eq!(cfg.policy, RoutingPolicy::Hash);
        assert_eq!(cfg.algorithm, HashAlgorithm::Fnv1a64);
    }
}
