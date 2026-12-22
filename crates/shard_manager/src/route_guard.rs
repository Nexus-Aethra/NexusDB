//! 路由模式守卫: 防止切换路由配置后既有数据变成孤儿.
//!
//! ## 为什么需要守卫
//!
//! 路由是纯函数 `(db, table, key, num_shards, cfg) → shard_id`, **不落盘**.
//! 同一行数据始终留在它最初写入的 shard 上; 一旦 `num_shards` 或 `RoutingConfig`
//! 改变, 新路由会指向别的 shard, 于是旧行变成"查不到但还占空间"的孤儿.
//!
//! 这不能靠"切换后自动迁移"解决 —— 迁移需要全量扫描 + 逐行重写, 是独立的
//! 离线任务. 因此这里的选择是:**显式拒绝启动**, 而不是让用户面对"数据丢了"
//! 这种最难排查的故障.
//!
//! ## 标记文件
//!
//! 数据根目录下写 `route.mode`, 内容是稳定文本:
//! ```text
//! v1
//! hash=fnv1a64
//! policy=affinity
//! domain_depth=2
//! separator=58
//! num_shards=6
//! ```
//! 首次启动 (无标记) 时按当前配置写入; 后续启动比对, 不一致则返回明确错误.

mod error;
mod fs_ops;
mod guard;
mod identity;
#[cfg(test)]
mod tests;

/// 标记文件名 (放在 block_root 下).
pub const ROUTE_MODE_FILE: &str = "route.mode";

pub use error::RouteGuardError;
pub use guard::guard_route_identity;
pub use identity::RouteIdentity;
