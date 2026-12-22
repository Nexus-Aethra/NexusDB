use crate::ShardId;

use super::config::{HashAlgorithm, RoutingConfig, RoutingPolicy};
use super::fnv::Fnv1a64;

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
