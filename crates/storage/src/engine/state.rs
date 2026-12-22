use super::types::{SchemaSlot, StorageEngine};

impl StorageEngine {
    // =================================================================
    // ⭐ 推理地基 P1: 稳定读视图 (提交代际 + 快照令牌)
    // =================================================================

    /// 当前提交代际.
    ///
    /// 单调递增, 每次物理写入 +1. 进程内计数, 不持久化, 不跨重启比较.
    pub fn commit_epoch(&self) -> crate::snapshot::CommitEpoch {
        self.commit_epoch
    }

    /// 取一份快照令牌 (当前代际的句柄).
    ///
    /// 推理迭代开始时取令牌, 结束时用 [`Self::snapshot_status`] 判定视图是否
    /// 在迭代期间发生变动 —— 未变动则结论可复现, 否则需重算.
    pub fn snapshot_token(&self) -> crate::snapshot::SnapshotToken {
        crate::snapshot::SnapshotToken::new(self.commit_epoch)
    }

    /// 判定自令牌以来视图是否稳定.
    pub fn snapshot_status(
        &self,
        token: crate::snapshot::SnapshotToken,
    ) -> crate::snapshot::SnapshotStatus {
        let token_epoch = token.epoch();
        if token_epoch == self.commit_epoch {
            crate::snapshot::SnapshotStatus::Stable
        } else {
            crate::snapshot::SnapshotStatus::Stale {
                token_epoch: token_epoch.get(),
                current_epoch: self.commit_epoch.get(),
            }
        }
    }

    /// ⭐ Q1: schema 镜像读 (外层 None = 未加载过, 内层 None = 确认无 schema).
    pub(crate) fn schema_cache_get(&self, db: &str, table: &str) -> Option<&SchemaSlot> {
        self.schemas.get(&(db.to_string(), table.to_string()))
    }

    /// ⭐ Q1: schema 镜像写 (write-through 的内存侧; caller 先保证 `[$]` 行已落).
    pub(crate) fn schema_cache_put(&mut self, db: &str, table: &str, slot: SchemaSlot) {
        self.schemas
            .insert((db.to_string(), table.to_string()), slot);
    }

    /// ⭐ Y1: 确保 (db, table, iid) 的 bloom 存在并返回可变引用.
    pub(crate) fn bloom_entry(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
    ) -> &mut crate::index_bloom::IndexBloom {
        self.index_blooms
            .entry((db.to_string(), table.to_string(), iid))
            .or_default()
    }

    /// ⭐ Y1: 等值剪枝判定 — Some(false) = bloom 断言不存在 (可短路);
    /// 无条目 → true (不剪枝, 正常扫).
    pub(crate) fn bloom_may_contain(&self, db: &str, table: &str, iid: u32, val: &[u8]) -> bool {
        self.index_blooms
            .get(&(db.to_string(), table.to_string(), iid))
            .is_none_or(|b| b.may_contain(val))
    }
}

impl StorageEngine {
    /// Snapshot of the current shard thread's flexible memory pools.
    pub fn memory_snapshot(&self) -> crate::memory_manager::MemorySnapshot {
        crate::page_pool::manager_snapshot()
    }

    /// Current memory pressure level for the shard thread's page pools.
    pub fn memory_pressure(&self) -> crate::memory_manager::MemoryPressure {
        crate::page_pool::pressure()
    }

    /// ⭐ PERF (F49): 表内是否出现过复合类型 (单调提示; 见字段注释).
    pub(crate) fn has_composite(&self, db: &str, table: &str) -> bool {
        self.composite_tables
            .get(db)
            .is_some_and(|s| s.contains(table))
    }

    /// ⭐ PERF (F49): 标记表出现过复合类型 (复合 meta 写入口 + 开库重建时调).
    pub(crate) fn mark_composite(&mut self, db: &str, table: &str) {
        let set = self.composite_tables.entry(db.to_string()).or_default();
        if !set.contains(table) {
            set.insert(table.to_string());
        }
    }

    /// ⭐ S1 (DROP TABLE): 清除表的全部 engine 侧派生状态 —
    /// schema 镜像 + 全部 index bloom + 复合提示位.
    /// (物理数据由 drop_table 负责; 此处只清内存缓存, 防已删表幽灵命中)
    pub(crate) fn purge_table_state(&mut self, db: &str, table: &str) {
        let key = (db.to_string(), table.to_string());
        self.schemas.remove(&key);
        self.index_blooms
            .retain(|(d, t, _), _| !(d == db && t == table));
        if let Some(set) = self.composite_tables.get_mut(db) {
            set.remove(table);
        }
        self.segment_tombstone_counts.remove(&key);
        self.row_counts.remove(&key);
        self.distinct_counts
            .retain(|(d, t, _), _| !(d == db && t == table));
        self.range_counts
            .retain(|(d, t, _), _| !(d == db && t == table));
    }
}
