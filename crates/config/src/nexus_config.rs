use std::io;
use std::path::Path;

use serde::Deserialize;

use super::log::LogConfig;
use super::server::ServerConfig;
use super::storage_config::StorageConfig;

/// 顶层配置.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct NexusConfig {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub log: LogConfig,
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
