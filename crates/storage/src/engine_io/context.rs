use crate::engine::StorageEngine;
use crate::registry::{DbRegistry, RegistryError};
use crate::types::DbId;

impl StorageEngine {
    /// 暴露内部 DbRegistry (高级用法: 测试 / 调试).
    pub fn registry_mut(&mut self) -> &mut DbRegistry {
        &mut self.registry
    }

    /// 当前 DbRegistry 的不可变访问.
    pub fn registry(&self) -> &DbRegistry {
        &self.registry
    }

    // =================================================================
    // ⭐ T12.16: 多 db 上下文 API (current_db)
    // =================================================================

    /// 当前 db 的 `DbId`. 默认 0 (= "default" db).
    ///
    /// **含义**: 这是"本 engine 当前在哪个 db"的状态标识. 单 db 模式
    /// 始终是 0; 多 db 模式 ShardManager 显式调用 `use_db` / `set_current_db` 切换.
    ///
    /// **不影响已有的 `db: &str` API**: 已有 API 显式传 db 名, 不依赖 current_db.
    /// current_db 是 ShardManager 等高层模块的"默认 db"标记.
    pub fn current_db(&self) -> DbId {
        self.current_db
    }

    /// 当前 db 的名称 (解析 `current_db` 到 db name).
    ///
    /// **错误**: 如果 current_db 在 resolver 中找不到对应 name, 返回 DbNotFound.
    /// 这种情况理论上不应该发生 (current_db 永远从 resolver 拿), 但作为防御性检查.
    pub fn current_db_name(&self) -> Result<String, RegistryError> {
        self.registry
            .db_name(self.current_db)
            .ok_or_else(|| RegistryError::DbNotFound(format!("db_id={}", self.current_db)))
    }

    /// 按 name 切换当前 db. 返回新 current_db 的 `DbId`.
    ///
    /// **调用场景**: ShardManager 收到 "USE dbname" 类命令, 调此方法切到目标 db.
    /// 如果 db 不存在, 返回 DbNotFound.
    ///
    /// **不会触发 IO**: 只是更新内存中的 current_db 字段 + 解析 db name → id.
    /// 不读不写磁盘.
    pub fn use_db(&mut self, name: &str) -> Result<DbId, RegistryError> {
        let id = self
            .registry
            .db_id(name)
            .ok_or_else(|| RegistryError::DbNotFound(name.to_string()))?;
        self.current_db = id;
        Ok(id)
    }

    /// 按 DbId 切换当前 db. **不**验证 id 存在 (因为 resolver 没有反向 in-memory API,
    /// 走 name 解析更安全). 内部主要用于 ShardManager 已通过 use_db 拿到 id 后,
    /// 序列化场景下直接 set.
    ///
    /// **警告**: caller 应保证 `id` 是有效 DbId (从 `use_db` / `create_db` 返回的).
    /// 非法 id 不会立即报错, 但后续 `current_db_name()` 会返回 DbNotFound.
    pub fn set_current_db(&mut self, id: DbId) {
        self.current_db = id;
    }
}

impl Drop for StorageEngine {
    fn drop(&mut self) {
        // 不隐式 flush (因 flush 可能 IO 阻塞, Drop 不应阻塞).
        // 注意: 调用方应负责 close() 或显式 flush().
    }
}
