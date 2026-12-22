// ShardManager impl 子模块：task.
use super::*;

impl ShardManager {
    /// ⭐ Batch (async): 同 `batch_ops` 但非阻塞 — 每个 op 单独路由 + 并发 await.
    ///
    /// 返回 `Vec<BatchResult>` 顺序与输入 `ops` 一致. 任一 op 报错, 该位置是
    /// `BatchResult::Error`, 其它位置仍正常返回 (不像 `scan_async` 整批返错;
    /// 单 op 隔离, 与 `batch_ops` 同步行为一致).
    pub async fn batch_ops_async(&self, ops: Vec<BatchOp>) -> Vec<BatchResult> {
        if ops.is_empty() {
            return Vec::new();
        }
        let mut results: Vec<BatchResult> = (0..ops.len())
            .map(|_| BatchResult::Error("pending".into()))
            .collect();
        // 按 shard 分组, 同时记录 (shard_id, orig_index) 重组回输入序.
        let mut grouped: Vec<Vec<(usize, BatchOp)>> = vec![Vec::new(); self.num_shards];
        for (i, op) in ops.iter().enumerate() {
            let shard_id = match self.route_batch_op(op) {
                Ok(shard_id) => shard_id,
                Err(error) => {
                    results[i] = BatchResult::Error(error);
                    continue;
                }
            };
            grouped[shard_id].push((i, op.clone()));
        }
        // 准备 per-shard 异步 reply — push 后等所有回复合并.
        let mut shard_futures: Vec<(Vec<usize>, _)> = Vec::new();
        for (shard_id, group) in grouped.into_iter().enumerate() {
            if group.is_empty() {
                continue;
            }
            let (tx, fut) = PendingReply::new();
            let batch_ops: Vec<BatchOp> = group.iter().map(|(_, op)| op.clone()).collect();
            let orig_indices: Vec<usize> = group.iter().map(|(i, _)| *i).collect();
            self.shards[shard_id].inbox.push_spin(ShardRequest::Batch {
                ops: batch_ops,
                req_id: 0,
                reply: tx,
            });
            shard_futures.push((orig_indices, fut));
        }
        // 并发 await — 每个 shard 一次 Batch 回复含该 shard 内全部 op 的 results,
        // 按 orig_indices 顺序还原到原数组.
        for (orig_indices, fut) in shard_futures {
            match fut.await {
                Ok(ShardReply::BatchResults(rs)) => {
                    // rs 顺序与 push 时的 ops 顺序一致, 也就是 group 顺序.
                    for (slot, result) in orig_indices.iter().zip(rs) {
                        results[*slot] = result;
                    }
                }
                Ok(other) => {
                    let err = BatchResult::Error(format!("unexpected reply: {other:?}"));
                    for slot in orig_indices {
                        results[slot] = err.clone();
                    }
                }
                Err(kind) => {
                    let err = BatchResult::Error(format!("{kind:?}"));
                    for slot in orig_indices {
                        results[slot] = err.clone();
                    }
                }
            }
        }
        results
    }

    // =================================================================
    // ⭐ 推理地基 P1: 集群级稳定读视图
    // =================================================================

    /// 采集集群级提交代际快照.
    ///
    /// 广播 `CommitEpoch` 到每个 shard, 取各 shard 代际的**逐 shard 明细**与
    /// 集群令牌. 推理在集群视图上迭代时:
    /// 1. 开始前取一次 `ClusterSnapshot`
    /// 2. 迭代结束后再取一次, 用 `ClusterSnapshot::is_stable_until` 判定是否稳定
    ///
    /// **为什么取逐 shard 明细而不是单个全局数**: 各 shard 代际独立推进,
    /// 只记最大值无法判断"某个 shard 在迭代期间是否变过". 逐 shard 明细
    /// 才能精确定位是哪一片数据变了.
    pub fn cluster_snapshot(&self) -> ClusterSnapshot {
        let results = self.broadcast_batch(BatchOp::CommitEpoch);
        let mut epochs = Vec::with_capacity(results.len());
        for r in results {
            match r {
                BatchResult::CommitEpochValue(v) => epochs.push(v),
                // 任一 shard 失败都不能静默降级为"稳定" —— 那会让推理在
                // 未知视图上产出不可复现的结论. 用 None 标记该片不可用.
                _ => return ClusterSnapshot { epochs: None },
            }
        }
        ClusterSnapshot {
            epochs: Some(epochs),
        }
    }

    /// 异步 Delete: 返回 ReplyFuture.
    pub fn delete_async(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        req_id: u64,
    ) -> ShardResult<impl Future<Output = ShardResult<bool>>> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Delete {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            req_id,
            reply: tx,
        });
        Ok(async move {
            match fut.await {
                Ok(ShardReply::DeleteExisted(b)) => Ok(b),
                Ok(other) => Err(ShardError::StorageError(format!(
                    "unexpected reply: {other:?}"
                ))),
                Err(kind) => Err(ShardError::from_kind(kind)),
            }
        })
    }

    /// 异步 Get: 返回 ReplyFuture.
    pub fn get_async(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        req_id: u64,
    ) -> ShardResult<impl Future<Output = ShardResult<Option<Vec<u8>>>>> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Get {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            req_id,
            reply: tx,
        });
        Ok(async move {
            match fut.await {
                Ok(ShardReply::GetValue(v)) => Ok(v),
                Ok(other) => Err(ShardError::StorageError(format!(
                    "unexpected reply: {other:?}"
                ))),
                Err(kind) => Err(ShardError::from_kind(kind)),
            }
        })
    }

    // =================================================================
    // ⭐ T15: 异步 API (不阻塞调用线程)
    // =================================================================

    /// 异步 Put: 返回 ReplyFuture, caller await 它 (Tokio/Axum 友好).
    pub fn put_async(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        val: &[u8],
        req_id: u64,
    ) -> ShardResult<impl Future<Output = ShardResult<()>>> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Put {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            val: val.to_vec(),
            req_id,
            reply: tx,
        });
        Ok(async move {
            match fut.await {
                Ok(ShardReply::PutOk) => Ok(()),
                Ok(other) => Err(ShardError::StorageError(format!(
                    "unexpected reply: {other:?}"
                ))),
                Err(kind) => Err(ShardError::from_kind(kind)),
            }
        })
    }

    /// ⭐ Phase Scan (async): 同 `scan` 但非阻塞.
    ///
    /// 跨 shard 走 fan-out + 并发 await + 归并排序. 任一 shard 报错即整体报错
    /// (第一个错误返错, 其余 reply 被丢弃; 不阻塞业务后续操作).
    pub async fn scan_async(
        &self,
        db: &str,
        table: &str,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> Result<Vec<Vec<u8>>, String> {
        let v = self
            .scan_with_values_async(db, table, start, end, prefix, limit)
            .await?;
        Ok(v.into_iter().map(|(k, _)| k).collect())
    }

    /// ⭐ Phase Scan (async): 同 `scan_with_values` 但非阻塞.
    pub async fn scan_with_values_async(
        &self,
        db: &str,
        table: &str,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        use std::sync::Arc;
        // 每 shard 一份 ScanKeys, 并发 push, 并发 await.
        let mut futures = Vec::with_capacity(self.num_shards);
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            let op = BatchOp::ScanKeys {
                db: Arc::from(db),
                table: Arc::from(table),
                start: start.to_vec(),
                end: end.to_vec(),
                prefix: prefix.to_vec(),
                limit,
                with_values: true,
            };
            shard.inbox.push_spin(ShardRequest::Batch {
                ops: vec![op],
                req_id: 0,
                reply: tx,
            });
            futures.push(fut);
        }
        // 并发 await 所有 shard.
        let mut merged: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        for fut in futures {
            match fut.await {
                Ok(ShardReply::BatchResults(mut rs)) => match rs.pop() {
                    Some(BatchResult::KeysWithValues(mut pairs)) => {
                        for (k, v) in pairs.drain(..) {
                            if seen.insert(k.clone()) {
                                merged.push((k, v));
                            }
                        }
                    }
                    Some(BatchResult::Error(e)) => return Err(e),
                    _ => return Err("unexpected scan result".to_string()),
                },
                Ok(other) => {
                    return Err(format!("unexpected reply: {other:?}"));
                }
                Err(kind) => return Err(format!("{kind:?}")),
            }
        }
        merged.sort_by(|a, b| a.0.cmp(&b.0));
        if limit > 0 {
            merged.truncate(limit as usize);
        }
        Ok(merged)
    }

    // =================================================================
    // ⭐ 独立服务架构: Task 直接提交 API
    // =================================================================

    /// 直接提交 tasks 到 shard (模拟 network worker 的行为).
    /// `caller_id` 用于选择 reply bus (不同 caller 必须用不同 id, 否则结果会混).
    pub fn submit_tasks(&self, ops: &[BatchOp], caller_id: u32) -> Vec<BatchResult> {
        use crate::request::ShardTask;

        if ops.is_empty() {
            return Vec::new();
        }

        let worker_id = caller_id;
        let conn_id = caller_id as u64;

        let mut results: Vec<BatchResult> = (0..ops.len())
            .map(|_| BatchResult::Error("pending".into()))
            .collect();
        // 1. 按 shard 分组 push
        let mut expected_count = 0usize;
        for (i, op) in ops.iter().enumerate() {
            let shard_id = match self.route_batch_op(op) {
                Ok(shard_id) => shard_id,
                Err(error) => {
                    results[i] = BatchResult::Error(error);
                    continue;
                }
            };
            self.shards[shard_id].task_inbox.push_spin(ShardTask {
                conn_id,
                req_id: i as u64,
                worker_id,
                group: 0,
                op: op.clone(),
            });
            expected_count += 1;
        }

        // 2. spin-poll reply bus 直到收齐所有结果
        let bus = self.reply_bus_set.get(worker_id);
        let mut received = 0usize;
        while received < expected_count {
            let batch = bus.try_drain();
            for r in batch {
                if r.req_id < ops.len() as u64 {
                    results[r.req_id as usize] = r.result;
                    received += 1;
                }
            }
            if received < expected_count {
                std::hint::spin_loop();
            }
        }
        results
    }

    /// Broadcast one batch operation to every shard and return results in
    /// shard order. Used by the headless SQL executor for schema/table scans.
    pub fn broadcast_batch(&self, op: BatchOp) -> Vec<BatchResult> {
        let mut futures = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            let (reply, future) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::Batch {
                ops: vec![op.clone()],
                req_id: 0,
                reply,
            });
            futures.push(future);
        }
        let mut out = Vec::new();
        for future in futures {
            match block_on_v2(future) {
                Ok(ShardReply::BatchResults(mut results)) => out.append(&mut results),
                Ok(_) => out.push(BatchResult::Error("unexpected broadcast reply".into())),
                Err(kind) => out.push(BatchResult::Error(format!("{kind:?}"))),
            }
        }
        out
    }

    /// Async variant of [`Self::broadcast_batch`].
    pub async fn broadcast_batch_async(&self, op: BatchOp) -> Vec<BatchResult> {
        let mut futures = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            let (reply, future) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::Batch {
                ops: vec![op.clone()],
                req_id: 0,
                reply,
            });
            futures.push(future);
        }
        let mut out = Vec::new();
        for future in futures {
            match future.await {
                Ok(ShardReply::BatchResults(mut results)) => out.append(&mut results),
                Ok(_) => out.push(BatchResult::Error("unexpected broadcast reply".into())),
                Err(kind) => out.push(BatchResult::Error(format!("{kind:?}"))),
            }
        }
        out
    }

    /// 获取指定 shard 的 task inbox (供网络层直接 push).
    pub fn task_inbox(&self, shard_id: usize) -> &crate::task_inbox::SharedTaskInbox {
        &self.shards[shard_id].task_inbox
    }
}
