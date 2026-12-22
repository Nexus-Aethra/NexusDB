use crate::ShardId;

use super::config::RoutingConfig;
use super::route::{Router, route_hash, route_with};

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
