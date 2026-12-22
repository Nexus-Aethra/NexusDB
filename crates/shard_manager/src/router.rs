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

mod active;
mod config;
mod fnv;
mod route;
#[cfg(test)]
mod tests;

pub use active::{ConfigRouter, HashRouter, active_routing, route_active, set_active_routing};
pub use config::{HashAlgorithm, RoutingConfig, RoutingPolicy};
pub use fnv::{FNV1A64_OFFSET, FNV1A64_PRIME, Fnv1a64, fnv1a64};
pub use route::{Router, route_hash, route_hash_with, route_with};
