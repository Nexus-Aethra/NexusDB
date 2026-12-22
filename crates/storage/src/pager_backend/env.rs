use crate::pager::{META_LOG_DRAIN_INTERVAL_MS, META_LOG_MERGE_BYTES, META_LOG_MERGE_INTERVAL_MS};

pub(super) fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

pub(super) fn meta_log_drain_interval_ms() -> u64 {
    use std::sync::OnceLock;
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| env_u64("NEXUSDB_META_LOG_DRAIN_MS", META_LOG_DRAIN_INTERVAL_MS))
}

pub(super) fn meta_log_merge_interval_ms() -> u64 {
    use std::sync::OnceLock;
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| env_u64("NEXUSDB_META_LOG_MERGE_MS", META_LOG_MERGE_INTERVAL_MS))
}

pub(super) fn meta_log_merge_bytes() -> u64 {
    use std::sync::OnceLock;
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| env_u64("NEXUSDB_META_LOG_MERGE_BYTES", META_LOG_MERGE_BYTES))
}
