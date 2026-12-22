use serde::Deserialize;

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
