use super::*;

pub(super) fn setup() -> (tempfile::TempDir, OpenOptions) {
    let tmp = tempfile::tempdir().unwrap();
    // ⭐ T12.21: 走新多 db 路径模式 (block_root + db_name + shard_id),
    // 替代旧的 compat block_dir 模式. 实际路径 = {tmp}/default/shard_0/
    let opts = OpenOptions {
        block_root: tmp.path().to_path_buf().clone(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: Default::default(),
    };
    (tmp, opts)
}

/// 重新打开一个已 close 的 engine (模拟进程重启)
#[allow(dead_code)]
pub(super) async fn reopen(opts: OpenOptions) -> StorageEngine {
    StorageEngine::open(opts).await.expect("reopen ok")
}
