//! NexusDB 配置模块: TOML 解析 + 默认值 + 校验.
//!
//! 所有 section / 字段均可省略, 缺省时用 `Default` 值.
//! `NexusConfig::load_or_default` 在文件不存在时返回默认配置
//! (caller 据 `from_file` 决定是否打 warn).

mod log;
mod nexus_config;
mod server;
mod storage_config;
#[cfg(test)]
mod tests;

pub use log::LogConfig;
pub use nexus_config::NexusConfig;
pub use server::{MAX_WORKERS_LIMIT, ServerConfig, WorkerScaleConfig};
pub use storage_config::StorageConfig;
