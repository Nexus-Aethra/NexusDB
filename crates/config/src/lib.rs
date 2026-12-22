//! NexusDB 配置模块: TOML 解析 + 默认值 + 校验.
//!
//! 所有 section / 字段均可省略, 缺省时用 `Default` 值.
//! `NexusConfig::load_or_default` 在文件不存在时返回默认配置
//! (caller 据 `from_file` 决定是否打 warn).

use std::io;
use std::path::{Path, PathBuf};

use serde::Deserialize;

/// 顶层配置.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct NexusConfig {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub log: LogConfig,
}

/// ⭐ S4: pg_addr 缺省 (旧配置文件无此字段时兼容).
fn default_pg_addr() -> String {
    "127.0.0.1:5435".to_string()
}

/// ⭐ H1: http_addr 缺省 (用户拍板 6778, 避开 8080).
fn default_http_addr() -> String {
    "127.0.0.1:6778".to_string()
}

/// ⭐ ORM-B3: SQL 门面 worker 数缺省.
fn default_sql_worker_count() -> usize {
    1
}

/// worker_scale.max_workers 硬上限 (防止配置错误导致槽位/线程巨量分配).
pub const MAX_WORKERS_LIMIT: usize = 1024;

/// `[server.worker_scale]` worker 自动扩缩容配置.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct WorkerScaleConfig {
    /// 是否自动扩缩容. false 时 worker 数固定为 min (默认使用 worker_count).
    /// 兼容旧键名 enabled.
    #[serde(default = "default_auto", alias = "enabled")]
    pub auto: bool,
    /// 最小 worker 数; 0 = 使用 server.worker_count.
    pub min_workers: usize,
    /// 最大 worker 数; 0 = auto 时 min*4 (上限 1024), auto=false 时等于 min_workers.
    pub max_workers: usize,
    /// 每 worker 平均活跃连接高水位.
    pub high_watermark: usize,
    /// 每 worker 平均活跃连接低水位.
    pub low_watermark: usize,
    /// 每 worker 平均待回复队列高水位; 0 = 关闭该信号.
    pub pending_high_watermark: usize,
    pub scale_up_window_ms: u64,
    pub scale_down_idle_ms: u64,
    pub cooldown_ms: u64,
    pub tick_ms: u64,
    /// 新连接是否用 least-loaded 自适应分发.
    pub adaptive_lb: bool,
}

fn default_auto() -> bool {
    true
}

impl Default for WorkerScaleConfig {
    fn default() -> Self {
        Self {
            auto: true,
            min_workers: 0,
            max_workers: 0,
            high_watermark: 64,
            low_watermark: 16,
            pending_high_watermark: 1024,
            scale_up_window_ms: 1000,
            scale_down_idle_ms: 30_000,
            cooldown_ms: 1000,
            tick_ms: 200,
            adaptive_lb: true,
        }
    }
}

impl WorkerScaleConfig {
    /// 有效最小/最大 worker 数与合法性校验.
    pub fn effective_min(&self, worker_count: usize) -> usize {
        if self.min_workers == 0 {
            worker_count.max(1)
        } else {
            self.min_workers.max(1)
        }
    }

    pub fn effective_max(&self, worker_count: usize) -> usize {
        let min = self.effective_min(worker_count);
        if self.max_workers == 0 {
            if self.auto {
                min.saturating_mul(4).max(min).min(MAX_WORKERS_LIMIT)
            } else {
                min
            }
        } else {
            self.max_workers.max(1)
        }
    }

    pub fn validate(&self, worker_count: usize) -> Result<(), String> {
        let min = self.effective_min(worker_count);
        let max = self.effective_max(worker_count);
        if min > MAX_WORKERS_LIMIT {
            return Err(format!(
                "server.worker_scale.min_workers ({min}) must be <= {MAX_WORKERS_LIMIT}"
            ));
        }
        if self.max_workers > 0 && max < min {
            return Err(format!(
                "server.worker_scale.max_workers ({max}) must be >= min_workers ({min})"
            ));
        }
        if max > MAX_WORKERS_LIMIT {
            return Err(format!(
                "server.worker_scale.max_workers ({max}) must be <= {MAX_WORKERS_LIMIT}"
            ));
        }
        if self.tick_ms == 0 {
            return Err("server.worker_scale.tick_ms must be >= 1".to_string());
        }
        if self.high_watermark == 0 {
            return Err("server.worker_scale.high_watermark must be >= 1".to_string());
        }
        Ok(())
    }
}

/// `[server]` 网络服务配置.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// TCP 监听地址.
    pub listen_addr: String,
    /// epoll worker 线程数.
    /// auto=false 时为固定 worker 数; auto=true 且 min_workers=0 时作为最小 worker 数.
    pub worker_count: usize,
    /// worker 自动扩缩容配置 (缺省关闭, 固定 worker_count 个 worker).
    #[serde(default)]
    pub worker_scale: WorkerScaleConfig,
    /// RESP (Redis 兼容) 监听地址. 空字符串 = 禁用 RESP 门面.
    pub redis_addr: String,
    /// RESP AUTH 密码. 空字符串 = 不启用认证.
    pub redis_password: String,
    /// ⭐ Y2: SQL 门面监听地址 (MySQL wire protocol).
    /// 空字符串 = 禁用 SQL 门面.
    pub sql_addr: String,
    /// ⭐ S4: PostgreSQL wire 门面监听地址 (psql 直连).
    /// 空字符串 = 禁用; 默认 5435 (5432 留给系统 PG, 可改).
    #[serde(default = "default_pg_addr")]
    pub pg_addr: String,
    /// ⭐ Z2: SQL 门面登录密码 (mysql_native_password).
    /// 空字符串 = 免密 (任意用户名放行).
    pub sql_password: String,
    /// ⭐ ORM-B3: MySQL/PG 门面 worker 数 (默认 1; ORM 连接池并发场景可调
    /// 2-8 — 路由缓存已进程级共享, 多 worker 正确性成立).
    #[serde(default = "default_sql_worker_count")]
    pub sql_worker_count: usize,
    /// ⭐ H1: HTTP REST 门面监听地址. 空 = 禁用; 默认 6778 (避开 8080 撞车区).
    #[serde(default = "default_http_addr")]
    pub http_addr: String,
    /// ⭐ H1: CORS Access-Control-Allow-Origin (`*` 或具体 origin; 空 = 不发 CORS 头).
    #[serde(default)]
    pub http_cors_origin: String,
    /// ⭐ H1: REST Bearer token (空 = 免鉴权; /metrics 与 /v1/status 恒免).
    #[serde(default)]
    pub http_token: String,
    /// ⭐ F83: SQL 门面 TLS 证书 PEM 路径 (空 = 不启用 TLS, 明文). 两门面共用.
    #[serde(default)]
    pub tls_cert: String,
    /// ⭐ F83: SQL 门面 TLS 私钥 PEM 路径 (PKCS8/PKCS1/SEC1; 空 = 不启用).
    #[serde(default)]
    pub tls_key: String,
    /// key 长度上限 (字节). 超限请求在协议层拦截.
    pub max_key_bytes: usize,
    /// value 长度上限 (字节). ⭐ 大 value: 超过 inline 阈值 (~4000B) 的
    /// value 由存储层自动切溢出页 (单层间接), 上限 1MB.
    pub max_value_bytes: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        // ⚠️ 安全默认: 缺省只绑回环地址. 暴露到外网必须显式写 "0.0.0.0:PORT",
        // 且自行配置 redis_password / sql_password / http_token (缺省为空 = 免鉴权).
        Self {
            listen_addr: "127.0.0.1:5433".to_string(),
            worker_count: 2,
            worker_scale: WorkerScaleConfig::default(),
            redis_addr: "127.0.0.1:6379".to_string(),
            redis_password: String::new(),
            sql_addr: "127.0.0.1:5434".to_string(),
            pg_addr: default_pg_addr(),
            sql_password: String::new(),
            sql_worker_count: 1,
            http_addr: default_http_addr(),
            http_cors_origin: String::new(),
            http_token: String::new(),
            tls_cert: String::new(),
            tls_key: String::new(),
            max_key_bytes: 1024,
            max_value_bytes: 1024 * 1024,
        }
    }
}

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

/// `[log]` 日志配置.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct LogConfig {
    /// 级别: error|warn|info|debug|trace.
    pub level: String,
    /// 日志目录. 空字符串 = 仅 stderr, 不写文件.
    pub dir: String,
    /// 累积量阈值 (KB), 达到即触发落盘.
    pub buffer_kb: usize,
    /// 时间阈值 (ms), 距上次落盘超时且缓冲非空即触发.
    pub flush_interval_ms: u64,
    /// Error/Warn 是否直通 stderr.
    pub stderr: bool,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            dir: "./logs".to_string(),
            buffer_kb: 64,
            flush_interval_ms: 500,
            stderr: true,
        }
    }
}

impl NexusConfig {
    /// 从 TOML 文件加载. 文件不存在 → (默认配置, from_file=false);
    /// 文件存在但解析/校验失败 → Err.
    pub fn load_or_default(path: &Path) -> io::Result<(Self, bool)> {
        if !path.exists() {
            return Ok((Self::default(), false));
        }
        let text = std::fs::read_to_string(path)?;
        let cfg: NexusConfig = toml::from_str(&text).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("parse {}: {e}", path.display()),
            )
        })?;
        cfg.validate()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok((cfg, true))
    }

    /// 校验字段合法性 (io_backend / level / 数值范围).
    pub fn validate(&self) -> Result<(), String> {
        self.storage.io_backend()?;
        self.storage.page_size()?;
        match self.log.level.to_ascii_lowercase().as_str() {
            "error" | "warn" | "info" | "debug" | "trace" => {}
            other => {
                return Err(format!(
                    "log.level invalid: {other:?} (expect error|warn|info|debug|trace)"
                ));
            }
        }
        if !matches!(
            self.storage.wal_mode.to_ascii_lowercase().as_str(),
            "off" | "periodic" | "strict" | ""
        ) {
            return Err(format!(
                "storage.wal_mode invalid: {} (off|periodic|strict)",
                self.storage.wal_mode
            ));
        }
        if self.storage.num_shards == 0 {
            return Err("storage.num_shards must be >= 1".to_string());
        }
        self.storage.validate_routing()?;
        if self.server.worker_count == 0 {
            return Err("server.worker_count must be >= 1".to_string());
        }
        self.server
            .worker_scale
            .validate(self.server.worker_count)?;
        self.server
            .listen_addr
            .parse::<std::net::SocketAddr>()
            .map_err(|e| format!("server.listen_addr invalid: {e}"))?;
        if !self.server.redis_addr.is_empty() {
            self.server
                .redis_addr
                .parse::<std::net::SocketAddr>()
                .map_err(|e| format!("server.redis_addr invalid: {e}"))?;
        }
        if !self.server.sql_addr.is_empty() {
            self.server
                .sql_addr
                .parse::<std::net::SocketAddr>()
                .map_err(|e| format!("server.sql_addr invalid: {e}"))?;
        }
        if !self.server.pg_addr.is_empty() {
            self.server
                .pg_addr
                .parse::<std::net::SocketAddr>()
                .map_err(|e| format!("server.pg_addr invalid: {e}"))?;
        }
        if !self.server.http_addr.is_empty() {
            self.server
                .http_addr
                .parse::<std::net::SocketAddr>()
                .map_err(|e| format!("server.http_addr invalid: {e}"))?;
        }
        if self.server.max_key_bytes == 0 || self.server.max_value_bytes == 0 {
            return Err("server.max_key_bytes / max_value_bytes must be >= 1".to_string());
        }
        // key 参与 page item 比较/分裂/internal 路由, 维持 inline 上限
        if self.server.max_key_bytes > 1024 {
            return Err(
                "server.max_key_bytes must be <= 1024 (page item routing limit)".to_string(),
            );
        }
        // ⭐ 大 value: 超 inline 阈值走溢出页 (单层间接), 上限 1MB
        if self.server.max_value_bytes > 1024 * 1024 {
            return Err(
                "server.max_value_bytes must be <= 1048576 (overflow single-level limit)"
                    .to_string(),
            );
        }
        Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_toml_parses() {
        let text = r#"
[server]
listen_addr = "127.0.0.1:9999"
worker_count = 4

[storage]
block_root = "/tmp/nx"
num_shards = 8
io_backend = "stdfs"
chunk_cache_size = 32
create_if_missing = false
default_db = "app"
default_table = "kv"

[log]
level = "debug"
dir = ""
buffer_kb = 128
flush_interval_ms = 100
stderr = false
"#;
        let cfg: NexusConfig = toml::from_str(text).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.server.listen_addr, "127.0.0.1:9999");
        assert_eq!(cfg.server.worker_count, 4);
        assert_eq!(cfg.storage.num_shards, 8);
        assert!(matches!(
            cfg.storage.io_backend().unwrap(),
            storage::IoBackend::StdFs
        ));
        assert!(!cfg.storage.create_if_missing);
        assert_eq!(cfg.log.level, "debug");
        assert_eq!(cfg.log.buffer_kb, 128);
        assert!(!cfg.log.stderr);
    }

    #[test]
    fn partial_toml_falls_back_to_defaults() {
        let text = r#"
[storage]
num_shards = 2
"#;
        let cfg: NexusConfig = toml::from_str(text).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.storage.num_shards, 2);
        // 其余字段用默认值 —— 监听地址缺省绑回环 (安全默认, 见 ServerConfig::default)
        assert_eq!(cfg.server.listen_addr, "127.0.0.1:5433");
        assert_eq!(cfg.storage.io_backend, "io_uring");
        assert_eq!(cfg.log.level, "info");
    }

    #[test]
    fn page_size_default_and_validation() {
        let cfg = NexusConfig::default();
        assert_eq!(cfg.storage.page_size, 16384);
        assert_eq!(cfg.storage.page_size().unwrap(), 16384);
        cfg.validate().unwrap();

        for page_size in storage::SUPPORTED_PAGE_SIZES {
            let mut valid = cfg.clone();
            valid.storage.page_size = *page_size;
            valid.validate().unwrap();
        }

        let mut bad = cfg.clone();
        bad.storage.page_size = 12 * 1024;
        let err = bad.validate().unwrap_err();
        assert!(err.contains("unsupported"), "{err}");
    }

    #[test]
    fn routing_defaults_and_validation() {
        let cfg = NexusConfig::default();
        assert_eq!(cfg.storage.hash_algorithm, "fnv1a64");
        assert_eq!(cfg.storage.routing, "hash");
        assert_eq!(cfg.storage.routing_domain_depth, 2);
        assert_eq!(cfg.storage.routing_separator, b':');
        cfg.validate().unwrap();

        // affinity 合法
        let mut aff = cfg.clone();
        aff.storage.routing = "affinity".to_string();
        aff.validate().unwrap();

        // legacy 算法合法 (旧数据目录用)
        let mut legacy = cfg.clone();
        legacy.storage.hash_algorithm = "legacy-siphash13".to_string();
        legacy.validate().unwrap();

        // 未知模式显式报错, 不静默降级为 hash
        let mut bad_mode = cfg.clone();
        bad_mode.storage.routing = "consistent".to_string();
        let err = bad_mode.validate().unwrap_err();
        assert!(err.contains("storage.routing invalid"), "{err}");

        // 未知算法同样显式报错
        let mut bad_algo = cfg.clone();
        bad_algo.storage.hash_algorithm = "murmur".to_string();
        let err = bad_algo.validate().unwrap_err();
        assert!(err.contains("storage.hash_algorithm invalid"), "{err}");

        // 域深度 0 非法
        let mut bad_depth = cfg.clone();
        bad_depth.storage.routing_domain_depth = 0;
        let err = bad_depth.validate().unwrap_err();
        assert!(err.contains("routing_domain_depth"), "{err}");
    }

    #[test]
    fn routing_parses_from_toml() {
        let text = r#"
[storage]
routing = "affinity"
routing_domain_depth = 3
routing_separator = 47
hash_algorithm = "fnv1a64"
"#;
        let cfg: NexusConfig = toml::from_str(text).unwrap();
        assert_eq!(cfg.storage.routing, "affinity");
        assert_eq!(cfg.storage.routing_domain_depth, 3);
        assert_eq!(cfg.storage.routing_separator, b'/');
        cfg.validate().unwrap();
    }

    #[test]
    fn invalid_io_backend_rejected() {
        let text = r#"
[storage]
io_backend = "epoll"
"#;
        let cfg: NexusConfig = toml::from_str(text).unwrap();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn invalid_level_rejected() {
        let text = r#"
[log]
level = "verbose"
"#;
        let cfg: NexusConfig = toml::from_str(text).unwrap();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn worker_scale_toml_and_validation() {
        let text = r#"
[server]
worker_count = 2

[server.worker_scale]
auto = true
min_workers = 2
max_workers = 8
high_watermark = 32
low_watermark = 8
pending_high_watermark = 512
scale_up_window_ms = 500
scale_down_idle_ms = 5000
cooldown_ms = 250
tick_ms = 50
adaptive_lb = false
"#;
        let cfg: NexusConfig = toml::from_str(text).unwrap();
        cfg.validate().unwrap();
        let ws = &cfg.server.worker_scale;
        assert!(ws.auto);
        assert_eq!(ws.min_workers, 2);
        assert_eq!(ws.max_workers, 8);
        assert_eq!(ws.high_watermark, 32);
        assert_eq!(ws.low_watermark, 8);
        assert_eq!(ws.pending_high_watermark, 512);
        assert_eq!(ws.scale_up_window_ms, 500);
        assert_eq!(ws.scale_down_idle_ms, 5000);
        assert_eq!(ws.cooldown_ms, 250);
        assert_eq!(ws.tick_ms, 50);
        assert!(!ws.adaptive_lb);

        // 缺省: 自动扩缩容开启; min 回落 worker_count, max 自动推导为 min*4
        let def = NexusConfig::default();
        assert!(def.server.worker_scale.auto);
        assert_eq!(
            def.server
                .worker_scale
                .effective_min(def.server.worker_count),
            2
        );
        assert_eq!(
            def.server
                .worker_scale
                .effective_max(def.server.worker_count),
            8
        );
        // 关闭 auto 时 max 回落到 min (固定池)
        let mut fixed = def.clone();
        fixed.server.worker_scale.auto = false;
        assert_eq!(
            fixed
                .server
                .worker_scale
                .effective_max(fixed.server.worker_count),
            2
        );
        // 旧键名 enabled 仍兼容解析
        let legacy: NexusConfig =
            toml::from_str("[server.worker_scale]\nenabled = false\n").unwrap();
        assert!(!legacy.server.worker_scale.auto);

        let mut bad = cfg.clone();
        bad.server.worker_scale.max_workers = 1;
        let err = bad.validate().unwrap_err();
        assert!(err.contains("max_workers"), "{err}");

        let mut bad_tick = cfg.clone();
        bad_tick.server.worker_scale.tick_ms = 0;
        assert!(bad_tick.validate().is_err());

        let mut too_many = cfg.clone();
        too_many.server.worker_scale.max_workers = 100_000;
        let err = too_many.validate().unwrap_err();
        assert!(err.contains("1024"), "{err}");
    }

    #[test]
    fn missing_file_returns_default() {
        let (cfg, from_file) =
            NexusConfig::load_or_default(Path::new("/nonexistent/nexusdb.toml")).unwrap();
        assert!(!from_file);
        assert_eq!(cfg.storage.num_shards, 6);
    }

    #[test]
    fn load_from_real_file() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("n.toml");
        std::fs::write(&path, "[server]\nlisten_addr = \"127.0.0.1:0\"\n").unwrap();
        let (cfg, from_file) = NexusConfig::load_or_default(&path).unwrap();
        assert!(from_file);
        assert_eq!(cfg.server.listen_addr, "127.0.0.1:0");
    }
}
