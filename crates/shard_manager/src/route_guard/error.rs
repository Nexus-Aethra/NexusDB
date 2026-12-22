/// 守卫错误: 全部是显式拒绝, 无静默降级.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RouteGuardError {
    /// 标记文件与当前配置不一致 (模式 / 域参数 / shard 数).
    #[error(
        "routing configuration mismatch: existing data was written with {existing}; \
         current config is {current}. Refusing to start: changing routing makes existing \
         rows unreachable (they stay on their original shards). Either restore the previous \
         configuration, or point block_root at a fresh directory."
    )]
    Mismatch { existing: String, current: String },
    /// 标记文件存在但内容无法解析.
    #[error("route mode file {path} is unreadable or corrupt: {reason}")]
    Corrupt { path: String, reason: String },
    /// 旧版本遗留目录 (有分片数据但无标记文件) 用新算法启动.
    ///
    /// 旧数据是按标准库 SipHash-1-3 路由写入的. 若按新算法启动, 磁盘上的行
    /// 仍留在原 shard, 而路由指向别处 —— 所有既有数据变成孤儿.
    #[error(
        "directory {path} already contains shard data but has no route.mode marker. \
         This looks like a data directory written by an older version, which routed with \
         legacy SipHash-1-3. Current config is {current}. Refusing to start: routing with \
         a different algorithm would make every existing row unreachable. \
         Set storage.hash_algorithm = \"legacy-siphash13\" to keep reading this directory, \
         or point block_root at a fresh directory."
    )]
    LegacyDirectory { path: String, current: String },
    /// 文件 IO 失败.
    #[error("route mode file {path} io error: {reason}")]
    Io { path: String, reason: String },
}
