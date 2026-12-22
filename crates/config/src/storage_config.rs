use std::path::PathBuf;

use serde::Deserialize;

/// `[storage]` 存储引擎配置.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    /// 数据根目录. 每 shard 独立 `{block_root}/shard_{N}/`.
    pub block_root: PathBuf,
    /// shard 数.
    pub num_shards: usize,
    /// IO 后端: "stdfs" | "io_uring".
    pub io_backend: String,
    /// 每 shard 的 chunk LRU 容量.
    pub chunk_cache_size: usize,
    /// 目录不存在时自动创建.
    pub create_if_missing: bool,
    /// 启动时确保存在的默认 db.
    pub default_db: String,
    /// 启动时确保存在的默认 table.
    pub default_table: String,
    /// ⭐ D3 (分库): 启动时预建 `db1..dbN` (id 1..N), 供 RESP `SELECT n` 直用.
    /// 0 = 不预建 (只有 default db, id 0). 建库走 2PC, 仅启动时一次.
    pub precreate_dbs: usize,
    /// ⭐ WAL (F60): 预写日志档位 — "off" | "periodic" (默认, 每秒 fsync,
    /// 丢失窗口 ~1s) | "strict" (回复前 fsync + 组提交, crash 零丢失).
    #[serde(default = "default_wal_mode")]
    pub wal_mode: String,
    /// Default index page size for new tables (Phase 1/2 supports 16384 only).
    #[serde(default = "default_page_size")]
    pub page_size: u16,
    /// 路由哈希算法: "fnv1a64" (默认, 自制固定算法) | "legacy-siphash13" (旧数据兼容).
    ///
    /// 标准库 DefaultHasher 明确不保证跨版本稳定, 因此新数据一律用 fnv1a64;
    /// legacy 仅用于读取历史数据目录.
    #[serde(default = "default_hash_algorithm")]
    pub hash_algorithm: String,
    /// 路由模式: "hash" (默认) | "affinity".
    ///
    /// `affinity` 让同一域前缀的 key 落在同一 shard —— 递归/图遍历类负载
    /// 需要邻接物理相邻. 切换会改变既有数据的可达性, 由 route_guard 在启动时
    /// 校验并显式拒绝不一致的配置.
    #[serde(default = "default_routing")]
    pub routing: String,
    /// 域前缀段数 (仅 routing = "affinity" 生效).
    #[serde(default = "default_routing_domain_depth")]
    pub routing_domain_depth: u8,
    /// 域分隔字节 (仅 routing = "affinity" 生效); 缺省 ':'.
    #[serde(default = "default_routing_separator")]
    pub routing_separator: u8,
}

impl StorageConfig {
    /// 校验 routing 配置 (不构造路由类型 —— config 不依赖 shard_manager).
    ///
    /// 未知模式显式报错 (不静默回退到 hash —— 静默降级会让用户以为亲和已生效,
    /// 而实际仍是哈希, 递归负载的局部性假设悄悄失效).
    pub fn validate_routing(&self) -> Result<(), String> {
        match self.hash_algorithm.trim().to_ascii_lowercase().as_str() {
            "" | "fnv1a64" | "fnv1a" | "legacy-siphash13" | "siphash13" => {}
            other => {
                return Err(format!(
                    "storage.hash_algorithm invalid: {other:?} (fnv1a64|legacy-siphash13)"
                ));
            }
        }
        match self.routing.trim().to_ascii_lowercase().as_str() {
            "" | "hash" | "affinity" => {}
            other => {
                return Err(format!(
                    "storage.routing invalid: {other:?} (hash|affinity)"
                ));
            }
        }
        if self.routing_domain_depth == 0 {
            return Err("storage.routing_domain_depth must be >= 1".to_string());
        }
        if self.routing_separator == 0 {
            return Err("storage.routing_separator must be a non-zero byte".to_string());
        }
        Ok(())
    }
}

/// ⭐ 路由哈希算法缺省: fnv1a64 (自制固定算法).
fn default_hash_algorithm() -> String {
    "fnv1a64".to_string()
}

/// ⭐ 路由模式缺省: hash.
fn default_routing() -> String {
    "hash".to_string()
}

/// ⭐ 域深度缺省: 2 (如 `person:1000:name` → 域 `person:1000`).
fn default_routing_domain_depth() -> u8 {
    2
}

/// ⭐ 域分隔缺省: ':'.
fn default_routing_separator() -> u8 {
    b':'
}

/// ⭐ 页大小缺省: 16 KiB.
fn default_page_size() -> u16 {
    storage::TABLE_DEFAULT_PAGE_SIZE
}

/// ⭐ WAL (F60): 档位缺省.
fn default_wal_mode() -> String {
    "periodic".to_string()
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            block_root: PathBuf::from("./data"),
            num_shards: 6,
            io_backend: "io_uring".to_string(),
            chunk_cache_size: 16,
            create_if_missing: true,
            default_db: "default".to_string(),
            default_table: "default".to_string(),
            wal_mode: default_wal_mode(),
            page_size: default_page_size(),
            precreate_dbs: 0,
            hash_algorithm: default_hash_algorithm(),
            routing: default_routing(),
            routing_domain_depth: default_routing_domain_depth(),
            routing_separator: default_routing_separator(),
        }
    }
}

impl StorageConfig {
    /// Validate and return the configured default page size.
    pub fn page_size(&self) -> Result<u16, String> {
        if storage::SUPPORTED_PAGE_SIZES.contains(&self.page_size) {
            Ok(self.page_size)
        } else {
            let supported = storage::SUPPORTED_PAGE_SIZES
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            Err(format!(
                "storage.page_size invalid/unsupported: {} (supported: {supported} bytes)",
                self.page_size
            ))
        }
    }

    /// io_backend 字符串 → storage::IoBackend.
    pub fn io_backend(&self) -> Result<storage::IoBackend, String> {
        match self.io_backend.to_ascii_lowercase().as_str() {
            "stdfs" => Ok(storage::IoBackend::StdFs),
            "io_uring" | "iouring" if platform::storage_backend_supported(&self.io_backend) => {
                Ok(storage::IoBackend::IoUring)
            }
            "io_uring" | "iouring" => Err(format!(
                "storage.io_backend=io_uring is unsupported on {:?}; use stdfs or select that target's native backend",
                platform::CURRENT.target
            )),
            other => Err(format!(
                "storage.io_backend invalid: {other:?} (expect stdfs|io_uring)"
            )),
        }
    }
}
