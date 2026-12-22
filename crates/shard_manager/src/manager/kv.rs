// ShardManager impl 子模块：kv.
use super::*;

impl ShardManager {
    // =================================================================
    // ⭐ Batch API: 批量操作, 按 shard 分组后每 shard 一次往返
    // =================================================================

    /// 批量 Put: 按 shard 分组, 每 shard 一次往返.
    pub fn batch_put(
        &self,
        db: &str,
        table: &str,
        entries: &[(&[u8], &[u8])],
    ) -> Vec<ShardResult<()>> {
        let ops: Vec<BatchOp> = entries
            .iter()
            .map(|(k, v)| BatchOp::Put {
                db: std::sync::Arc::from(db),
                table: std::sync::Arc::from(table),
                key: k.to_vec(),
                val: v.to_vec(),
            })
            .collect();
        let results = self.batch_ops_inner(&ops);
        results
            .into_iter()
            .map(|r| match r {
                BatchResult::PutOk => Ok(()),
                BatchResult::Error(e) => Err(ShardError::StorageError(e)),
                _ => Err(ShardError::StorageError("unexpected batch result".into())),
            })
            .collect()
    }

    /// 批量 Get: 按 shard 分组, 每 shard 一次往返.
    pub fn batch_get(
        &self,
        db: &str,
        table: &str,
        keys: &[&[u8]],
    ) -> Vec<ShardResult<Option<Vec<u8>>>> {
        let ops: Vec<BatchOp> = keys
            .iter()
            .map(|k| BatchOp::Get {
                db: std::sync::Arc::from(db),
                table: std::sync::Arc::from(table),
                key: k.to_vec(),
            })
            .collect();
        let results = self.batch_ops_inner(&ops);
        results
            .into_iter()
            .map(|r| match r {
                BatchResult::GetValue(v) => Ok(v),
                BatchResult::Error(e) => Err(ShardError::StorageError(e)),
                _ => Err(ShardError::StorageError("unexpected batch result".into())),
            })
            .collect()
    }

    /// 通用批量操作: 混合 put/get/delete 按 shard 分组.
    pub fn batch_ops(&self, ops: &[BatchOp]) -> Vec<BatchResult> {
        self.batch_ops_inner(ops)
    }

    /// 内部实现: 按 shard 分组 → 每 shard 一次 push + block_on → 重组结果.
    pub(super) fn batch_ops_inner(&self, ops: &[BatchOp]) -> Vec<BatchResult> {
        if ops.is_empty() {
            return Vec::new();
        }

        let mut results: Vec<BatchResult> = (0..ops.len())
            .map(|_| BatchResult::Error("pending".into()))
            .collect();
        // 1. 按 shard 分组, 记录原始索引
        let mut shard_groups: Vec<Vec<(usize, BatchOp)>> = vec![Vec::new(); self.num_shards];
        for (i, op) in ops.iter().enumerate() {
            let shard_id = match self.route_batch_op(op) {
                Ok(shard_id) => shard_id,
                Err(error) => {
                    results[i] = BatchResult::Error(error);
                    continue;
                }
            };
            shard_groups[shard_id].push((i, op.clone()));
        }

        // 2. 每个非空 shard 组: 发送 Batch 请求, 收集 future
        let mut futures: Vec<(usize, Vec<usize>, _)> = Vec::new(); // (shard_id, orig_indices, fut)
        for (shard_id, group) in shard_groups.into_iter().enumerate() {
            if group.is_empty() {
                continue;
            }
            let orig_indices: Vec<usize> = group.iter().map(|(i, _)| *i).collect();
            let batch_ops: Vec<BatchOp> = group.into_iter().map(|(_, op)| op).collect();
            let (tx, fut) = PendingReply::new();
            self.shards[shard_id].inbox.push_spin(ShardRequest::Batch {
                ops: batch_ops,
                req_id: 0,
                reply: tx,
            });
            futures.push((shard_id, orig_indices, fut));
        }

        // 3. 等待所有 shard 回复, 按原始索引重组结果
        for (_shard_id, orig_indices, fut) in futures {
            let response = block_on_v2(fut);
            match response {
                Ok(ShardReply::BatchResults(batch_results)) => {
                    for (idx, result) in orig_indices.into_iter().zip(batch_results) {
                        results[idx] = result;
                    }
                }
                Ok(_) => {
                    for idx in orig_indices {
                        results[idx] = BatchResult::Error("unexpected reply".into());
                    }
                }
                Err(kind) => {
                    let err_msg = format!("{kind:?}");
                    for idx in orig_indices {
                        results[idx] = BatchResult::Error(err_msg.clone());
                    }
                }
            }
        }
        results
    }

    /// Delete.
    pub fn delete(&self, db: &str, table: &str, key: &[u8], req_id: u64) -> ShardResult<bool> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Delete {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            req_id,
            reply: tx,
        });
        let response = block_on_v2(fut);
        match response {
            Ok(ShardReply::DeleteExisted(b)) => Ok(b),
            Ok(other) => Err(ShardError::StorageError(format!(
                "unexpected reply: {other:?}"
            ))),
            Err(kind) => Err(ShardError::from_kind(kind)),
        }
    }

    /// Get.
    pub fn get(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        req_id: u64,
    ) -> ShardResult<Option<Vec<u8>>> {
        let shard_id = self.route_db_table_key(db, table, key);
        let (tx, fut) = PendingReply::new();
        self.shards[shard_id].inbox.push_spin(ShardRequest::Get {
            db: db.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
            req_id,
            reply: tx,
        });
        let response = block_on_v2(fut);
        match response {
            Ok(ShardReply::GetValue(v)) => Ok(v),
            Ok(other) => Err(ShardError::StorageError(format!(
                "unexpected reply: {other:?}"
            ))),
            Err(kind) => Err(ShardError::from_kind(kind)),
        }
    }

    /// ⭐ Q5 (SQL 索引): 索引扫描 — 广播全 shard (本地索引 + shard 内回表,
    /// 禁止两跳), 聚合后按 (索引值, pk) 归并为全局序, `limit` 截断 (0 = 不限).
    /// 返回 `(索引原值, pk, row_bytes)`; 任一 shard 报错即整体报错.
    #[allow(clippy::too_many_arguments)]
    pub fn index_scan(
        &self,
        db: &str,
        table: &str,
        iid: u32,
        lo: Option<storage::row::ColValue>,
        hi: Option<storage::row::ColValue>,
        limit: u32,
        with_rows: bool,
    ) -> Result<Vec<storage::sql_rows::IndexEntry>, String> {
        // 每 shard 一份 IndexScan (limit 下推: 每 shard 本地 limit 条已足够全局 top-limit)
        let mut futures = Vec::with_capacity(self.num_shards);
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            let op = BatchOp::IndexScan {
                db: std::sync::Arc::from(db),
                table: std::sync::Arc::from(table),
                iid,
                lo: lo.clone(),
                hi: hi.clone(),
                limit,
                with_rows,
            };
            shard.inbox.push_spin(ShardRequest::Batch {
                ops: vec![op],
                req_id: 0,
                reply: tx,
            });
            futures.push(fut);
        }
        // 聚合: 各 shard 已按 (val, pk) 升序, k 路合并简化为 concat + 排序
        // (shard 数小, N log N 足够; 大结果集时可换真 k 路归并)
        let mut merged: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> = Vec::new();
        for fut in futures {
            match block_on_v2(fut) {
                Ok(ShardReply::BatchResults(mut rs)) => match rs.pop() {
                    Some(BatchResult::Rows(rows)) => merged.extend(rows),
                    Some(BatchResult::Error(e)) => return Err(e),
                    _ => return Err("unexpected index scan result".to_string()),
                },
                Ok(_) => return Err("unexpected reply".to_string()),
                Err(kind) => return Err(format!("{kind:?}")),
            }
        }
        merged.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        if limit > 0 {
            merged.truncate(limit as usize);
        }
        Ok(merged)
    }

    // =================================================================
    // 公共 API: 同步阻塞 (内部用 block_on_v2 跑 ReplyFuture)
    // =================================================================

    /// Put: 路由到目标 shard, 同步等 reply.
    ///
    /// **注意**: 同步 API 会阻塞调用线程; 异步 caller 请用 `put_async`.
    ///
    /// `req_id` 默认 0, 表示旧行为 (仅 channel reply). 网络层传 `> 0` 让 shard
    /// 同时 push 一份到 reply_bus.
    pub fn put(
        &self,
        db: &str,
        table: &str,
        key: &[u8],
        val: &[u8],
        req_id: u64,
    ) -> ShardResult<()> {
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
        let response = block_on_v2(fut);
        match response {
            Ok(ShardReply::PutOk) => Ok(()),
            Ok(other) => Err(ShardError::StorageError(format!(
                "unexpected reply: {other:?}"
            ))),
            Err(kind) => Err(ShardError::from_kind(kind)),
        }
    }

    /// ⭐ Phase Scan: 列出表内 String user keys (跨 shard 归并, 升序).
    ///
    /// **范围闭开 `[start, end)`** (BTree 字节序):
    /// - `start` 空 = 从头; 非空 = 从 `start` 之后第一个 key 开始 (`start` 本身可能命中).
    /// - `end` 空 = 一直扫到表尾; 非空 = 命中 `end` 即停 (exclusive).
    /// - `prefix` 空 = 不做前缀过滤; 非空 = user_key 字节序以此开头.
    /// - 三者独立, 可任意组合 (e.g. `start=b, end=d, prefix=` 拿 b..d 全部).
    /// - `limit` = 0: 不限; > 0: 全局至多 `limit` 条.
    /// - 任一 shard 报错即整体报错.
    pub fn scan(
        &self,
        db: &str,
        table: &str,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> Result<Vec<Vec<u8>>, String> {
        let v = self.scan_with_values(db, table, start, end, prefix, limit)?;
        Ok(v.into_iter().map(|(k, _)| k).collect())
    }

    /// ⭐ Phase Scan: 同 `scan`, 但同时返回每个 key 的 stored value (含 type tag).
    /// 调用方按 `value_num::is_known_tag` + tag 常量解释, 未知 tag 时降级为 raw bytes.
    ///
    /// **重要**: `value` 是 stored bytes (含 type tag), 解释时先看首字节:
    /// - `TAG_RAW` (0x01) → 后续 bytes 即 payload
    /// - `TAG_I64` (0x02) + 长度 9 → 后 8B LE
    /// - `TAG_F64` (0x03) + 长度 9 → 后 8B LE
    /// - `TAG_F32` (0x06) + 长度 5 → 后 4B LE
    /// - 其它 tag: 跳过首字节, payload 为 `value[1..]`
    pub fn scan_with_values(
        &self,
        db: &str,
        table: &str,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> Result<ScanEntries, String> {
        // 每 shard 单独一份 ScanKeys (各自 limit 下推, 归并后全局截断).
        let mut futures = Vec::with_capacity(self.num_shards);
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            let op = BatchOp::ScanKeys {
                db: std::sync::Arc::from(db),
                table: std::sync::Arc::from(table),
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
        // 各 shard 局部有序, 跨 shard concat + sortby = 全局升序 (shard 数小, 足够便宜).
        // 同 key 可能在路由变更时被两个 shard 同时持有 — 用 HashSet 去重 (罕见; 简单可靠).
        let mut merged: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        for fut in futures {
            match block_on_v2(fut) {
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
                Ok(_) => return Err("unexpected reply".to_string()),
                Err(kind) => return Err(format!("{kind:?}")),
            }
        }
        merged.sort_by(|a, b| a.0.cmp(&b.0));
        if limit > 0 {
            merged.truncate(limit as usize);
        }
        Ok(merged)
    }

    /// ⭐ Q5 (SQL 索引): 设置表 schema — 顺序广播全 shard (控制面低频,
    /// 幂等可重试; 本轮不走 2PC, 失败即返错由 caller 重试).
    pub fn set_table_schema(
        &self,
        db: &str,
        table: &str,
        schema: &storage::schema::TableSchema,
    ) -> ShardResult<()> {
        let bytes = schema.encode();
        for shard in &self.shards {
            let (tx, fut) = PendingReply::new();
            shard.inbox.push_spin(ShardRequest::SetSchema {
                db: db.to_string(),
                table: table.to_string(),
                bytes: bytes.clone(),
                reply: tx,
            });
            block_on_v2(fut).map_err(ShardError::from_kind)?;
        }
        Ok(())
    }
}
