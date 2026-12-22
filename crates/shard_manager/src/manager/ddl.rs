// ShardManager impl 子模块：ddl.
use super::*;

impl ShardManager {
    // =================================================================
    // ⭐ T14: 2PC 跨 shard 协调
    // =================================================================

    /// **2PC**: 创建 db (跨所有 shard), using the manager default page size.
    pub fn create_db(&self, db: &str) -> ShardResult<()> {
        self.create_db_with_page_size(db, self.default_page_size)
    }

    /// **2PC**: 创建 db with an explicit immutable page size.
    pub fn create_db_with_page_size(&self, db: &str, page_size: u16) -> ShardResult<()> {
        if !storage::SUPPORTED_PAGE_SIZES.contains(&page_size) {
            return Err(ShardError::StorageError(format!(
                "unsupported page size: {page_size}"
            )));
        }
        let num_shards = self.num_shards;
        if num_shards == 0 {
            return Ok(());
        }

        // 1. 开始 2PC 事务
        let txn_id = self
            .coordinator
            .lock()
            .unwrap()
            .begin_txn(TxnOp::CreateDb(db.to_string()), num_shards);

        // 2. Prepare 阶段: 向所有 shard 发送 PrepareCreateDb
        let mut results: Vec<ShardResponse> = Vec::with_capacity(num_shards);
        for shard in self.shards.iter().take(num_shards) {
            let (tx, fut) = PendingReply::new();
            let req = ShardRequest::PrepareCreateDb {
                db: db.to_string(),
                page_size,
                txn_id,
                reply: tx,
            };
            shard.inbox.push_spin(req);
            results.push(block_on_v2(fut));
        }

        // 3. 处理所有 shard 的 Prepare 回复
        let mut all_ok = true;
        let mut first_error: Option<(usize, String)> = None;
        for (i, result) in results.iter().enumerate() {
            match result {
                Ok(ShardReply::PrepareOk) => {
                    self.coordinator.lock().unwrap().on_prepare_ack(txn_id, i);
                }
                Ok(other) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("unexpected reply: {other:?}")));
                    }
                }
                Err(kind) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("{kind:?}")));
                    }
                }
            }
        }

        // 4. 决定 Commit 或 Abort
        if all_ok {
            // ⭐ 2026-10-17 (审计新 P1-13): Commit 失败必须显式报错 —
            // 旧实现 `if block_on_v2(fut).is_ok()` 吞掉失败后仍返回 Ok,
            // 客户端以为建库成功, 实际可能只有部分 shard 提交 (不一致状态).
            let mut commit_failed: Option<(usize, String)> = None;
            for (i, shard) in self.shards.iter().take(num_shards).enumerate() {
                let (tx, fut) = PendingReply::new();
                let req = ShardRequest::CommitCreateDb {
                    db: db.to_string(),
                    txn_id,
                    reply: tx,
                };
                shard.inbox.push_spin(req);
                match block_on_v2(fut) {
                    Ok(_) => {
                        self.coordinator.lock().unwrap().on_commit_ack(txn_id, i);
                    }
                    Err(kind) => {
                        if commit_failed.is_none() {
                            commit_failed = Some((i, format!("{kind:?}")));
                        }
                    }
                }
            }
            match commit_failed {
                // 全部提交成功 → 刷新视图 (失败时不刷: db 处于不一致状态)
                None => {
                    self.refresh_db_view();
                    Ok(())
                }
                Some((shard_id, reason)) => Err(ShardError::CommitFailed {
                    op: format!("create_db({db})"),
                    shard_id,
                    reason,
                }),
            }
        } else {
            let (err_shard, err_reason) = first_error.unwrap_or((0, "unknown".into()));
            for (i, result) in results.iter().enumerate() {
                let is_prepare_ok = matches!(result, Ok(ShardReply::PrepareOk));
                if is_prepare_ok {
                    let (tx, fut) = PendingReply::new();
                    let req = ShardRequest::AbortCreateDb {
                        db: db.to_string(),
                        txn_id,
                        reply: tx,
                    };
                    self.shards[i].inbox.push_spin(req);
                    if block_on_v2(fut).is_ok() {
                        self.coordinator.lock().unwrap().on_abort_ack(txn_id, i);
                    }
                }
            }
            Err(ShardError::PrepareFailed {
                op: format!("create_db({db})"),
                shard_id: err_shard,
                reason: err_reason,
            })
        }
    }

    /// **2PC**: 创建表 (跨所有 shard), 固定使用 segment_v2.
    pub fn create_table(&self, db: &str, table: &str) -> ShardResult<u64> {
        self.create_table_inner(db, table, None, None)
    }

    pub(super) fn create_table_inner(
        &self,
        db: &str,
        table: &str,
        page_size: Option<u16>,
        vector_index_type: Option<u8>,
    ) -> ShardResult<u64> {
        let num_shards = self.num_shards;
        if num_shards == 0 {
            return Ok(0);
        }

        let txn_id = self.coordinator.lock().unwrap().begin_txn(
            TxnOp::CreateTable(db.to_string(), table.to_string()),
            num_shards,
        );

        let mut results: Vec<ShardResponse> = Vec::with_capacity(num_shards);
        for shard in self.shards.iter().take(num_shards) {
            let (tx, fut) = PendingReply::new();
            let req = ShardRequest::PrepareCreateTable {
                db: db.to_string(),
                table: table.to_string(),
                page_size,
                vector_index_type,
                txn_id,
                reply: tx,
            };
            shard.inbox.push_spin(req);
            results.push(block_on_v2(fut));
        }

        let mut all_ok = true;
        let mut first_error: Option<(usize, String)> = None;
        for (i, result) in results.iter().enumerate() {
            match result {
                Ok(ShardReply::PrepareOk) => {
                    self.coordinator.lock().unwrap().on_prepare_ack(txn_id, i);
                }
                Ok(other) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("unexpected reply: {other:?}")));
                    }
                }
                Err(kind) => {
                    self.coordinator.lock().unwrap().on_prepare_fail(txn_id, i);
                    all_ok = false;
                    if first_error.is_none() {
                        first_error = Some((i, format!("{kind:?}")));
                    }
                }
            }
        }

        if all_ok {
            let mut commit_failed: Option<(usize, String)> = None;
            for (i, shard) in self.shards.iter().take(num_shards).enumerate() {
                let (tx, fut) = PendingReply::new();
                let req = ShardRequest::CommitCreateTable {
                    db: db.to_string(),
                    table: table.to_string(),
                    txn_id,
                    reply: tx,
                };
                shard.inbox.push_spin(req);
                // ⭐ 审计新 P1-13: commit 失败显式报错 (勿静默 Ok)
                match block_on_v2(fut) {
                    Ok(_) => {
                        self.coordinator.lock().unwrap().on_commit_ack(txn_id, i);
                    }
                    Err(kind) => {
                        if commit_failed.is_none() {
                            commit_failed = Some((i, format!("{kind:?}")));
                        }
                    }
                }
            }
            match commit_failed {
                None => Ok(0),
                Some((shard_id, reason)) => Err(ShardError::CommitFailed {
                    op: format!("create_table({db}.{table})"),
                    shard_id,
                    reason,
                }),
            }
        } else {
            let (err_shard, err_reason) = first_error.unwrap_or((0, "unknown".into()));
            for (i, result) in results.iter().enumerate() {
                let is_prepare_ok = matches!(result, Ok(ShardReply::PrepareOk));
                if is_prepare_ok {
                    let (tx, fut) = PendingReply::new();
                    let req = ShardRequest::AbortCreateTable {
                        db: db.to_string(),
                        table: table.to_string(),
                        txn_id,
                        reply: tx,
                    };
                    self.shards[i].inbox.push_spin(req);
                    if block_on_v2(fut).is_ok() {
                        self.coordinator.lock().unwrap().on_abort_ack(txn_id, i);
                    }
                }
            }
            Err(ShardError::PrepareFailed {
                op: format!("create_table({db}.{table})"),
                shard_id: err_shard,
                reason: err_reason,
            })
        }
    }

    /// **2PC**: 创建指定页大小的表, 固定使用 segment_v2.
    pub fn create_table_with_options(
        &self,
        db: &str,
        table: &str,
        page_size: u16,
    ) -> ShardResult<u64> {
        self.create_table_inner(db, table, Some(page_size), None)
    }

    /// **2PC**: 跨所有 shard 创建固定 index_type 的专用向量表.
    pub fn create_vector_table(
        &self,
        db: &str,
        table: &str,
        index_type: storage::vector_table::VectorIndexType,
    ) -> ShardResult<u64> {
        self.create_table_inner(db, table, None, Some(index_type.code()))
    }
}
