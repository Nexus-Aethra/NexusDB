// ShardManager impl 子模块：ddl_async.
use super::*;

impl ShardManager {
    // =================================================================
    // ⭐ T15: 异步 2PC API
    // =================================================================

    /// 异步 2PC create_db, using the manager default page size.
    pub async fn create_db_async(&self, db: &str) -> ShardResult<()> {
        self.create_db_async_with_page_size(db, self.default_page_size)
            .await
    }

    /// 异步 2PC create_db with an explicit immutable page size.
    pub async fn create_db_async_with_page_size(
        &self,
        db: &str,
        page_size: u16,
    ) -> ShardResult<()> {
        if !storage::SUPPORTED_PAGE_SIZES.contains(&page_size) {
            return Err(ShardError::StorageError(format!(
                "unsupported page size: {page_size}"
            )));
        }
        let num_shards = self.num_shards;
        if num_shards == 0 {
            return Ok(());
        }
        let txn_id = self
            .coordinator
            .lock()
            .unwrap()
            .begin_txn(TxnOp::CreateDb(db.to_string()), num_shards);

        // Prepare 阶段: 并发发给所有 shard
        let mut prepare_futs: Vec<BoxedShardFuture> = Vec::with_capacity(num_shards);
        for shard in self.shards.iter().take(num_shards) {
            let (tx, fut) = PendingReply::new();
            let req = ShardRequest::PrepareCreateDb {
                db: db.to_string(),
                page_size,
                txn_id,
                reply: tx,
            };
            shard.inbox.push_spin(req);
            let f: BoxedShardFuture = Box::pin(fut);
            prepare_futs.push(f);
        }
        // ⭐ 并发 await 所有 prepare future
        let results: Vec<ShardResponse> = {
            // 用 futures join_all 模式: 逐个 await
            let mut out = Vec::with_capacity(num_shards);
            for f in prepare_futs {
                out.push(f.await);
            }
            out
        };

        // 决定 Commit/Abort (同步逻辑, 因为涉及 coordinator 状态机)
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
            // Commit 阶段: 同样并发
            let mut commit_futs: Vec<BoxedShardFuture> = Vec::with_capacity(num_shards);
            for shard in self.shards.iter().take(num_shards) {
                let (tx, fut) = PendingReply::new();
                let req = ShardRequest::CommitCreateDb {
                    db: db.to_string(),
                    txn_id,
                    reply: tx,
                };
                shard.inbox.push_spin(req);
                let f: BoxedShardFuture = Box::pin(fut);
                commit_futs.push(f);
            }
            for (i, f) in commit_futs.into_iter().enumerate() {
                if f.await.is_ok() {
                    self.coordinator.lock().unwrap().on_commit_ack(txn_id, i);
                }
            }
            Ok(())
        } else {
            let (err_shard, err_reason) = first_error.unwrap_or((0, "unknown".into()));
            let mut abort_futs: Vec<(usize, BoxedShardFuture)> = Vec::new();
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
                    let f: BoxedShardFuture = Box::pin(fut);
                    abort_futs.push((i, f));
                }
            }
            for (i, f) in abort_futs {
                if f.await.is_ok() {
                    self.coordinator.lock().unwrap().on_abort_ack(txn_id, i);
                }
            }
            Err(ShardError::PrepareFailed {
                op: format!("create_db({db})"),
                shard_id: err_shard,
                reason: err_reason,
            })
        }
    }

    /// 异步 2PC create_table, 固定使用 segment_v2.
    pub async fn create_table_async(&self, db: &str, table: &str) -> ShardResult<u64> {
        self.create_table_async_inner(db, table, None, None).await
    }

    pub(super) async fn create_table_async_inner(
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

        let mut prepare_futs: Vec<BoxedShardFuture> = Vec::with_capacity(num_shards);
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
            let f: BoxedShardFuture = Box::pin(fut);
            prepare_futs.push(f);
        }
        let results: Vec<ShardResponse> = {
            let mut out = Vec::with_capacity(num_shards);
            for f in prepare_futs {
                out.push(f.await);
            }
            out
        };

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
            let mut commit_futs: Vec<BoxedShardFuture> = Vec::with_capacity(num_shards);
            for shard in self.shards.iter().take(num_shards) {
                let (tx, fut) = PendingReply::new();
                let req = ShardRequest::CommitCreateTable {
                    db: db.to_string(),
                    table: table.to_string(),
                    txn_id,
                    reply: tx,
                };
                shard.inbox.push_spin(req);
                commit_futs.push(Box::pin(fut));
            }
            let mut commit_failed: Option<(usize, String)> = None;
            for (i, f) in commit_futs.into_iter().enumerate() {
                // ⭐ 审计新 P1-13: commit 失败显式报错 (勿静默 Ok)
                match f.await {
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
            let mut abort_futs: Vec<(usize, BoxedShardFuture)> = Vec::new();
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
                    abort_futs.push((i, Box::pin(fut)));
                }
            }
            for (i, f) in abort_futs {
                if f.await.is_ok() {
                    self.coordinator.lock().unwrap().on_abort_ack(txn_id, i);
                }
            }
            Err(ShardError::PrepareFailed {
                op: format!("create_table({db}.{table})"),
                shard_id: err_shard,
                reason: err_reason,
            })
        }
    }

    /// 异步 2PC create_table (显式页大小), 固定使用 segment_v2.
    pub async fn create_table_with_options_async(
        &self,
        db: &str,
        table: &str,
        page_size: u16,
    ) -> ShardResult<u64> {
        self.create_table_async_inner(db, table, Some(page_size), None)
            .await
    }

    /// 异步 2PC: 创建固定 index_type 的专用向量表.
    pub async fn create_vector_table_async(
        &self,
        db: &str,
        table: &str,
        index_type: storage::vector_table::VectorIndexType,
    ) -> ShardResult<u64> {
        self.create_table_async_inner(db, table, None, Some(index_type.code()))
            .await
    }
}
