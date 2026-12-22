//! Embedded Table handle operations.

use super::*;

impl Table {
    pub fn database_name(&self) -> &str {
        &self.database
    }
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Stores raw application bytes.  The embedded API owns the internal value
    /// type tag so values interoperate with RESP/Binary callers.
    pub fn set(&self, key: &[u8], value: &[u8]) -> EmbeddedResult<()> {
        self.manager
            .put(&self.database, &self.name, key, &tag_raw(value), 0)?;
        Ok(())
    }

    /// Returns raw application bytes; NexusDB's internal type tag is hidden.
    pub fn get(&self, key: &[u8]) -> EmbeddedResult<Option<Vec<u8>>> {
        Ok(self
            .manager
            .get(&self.database, &self.name, key, 0)
            .map(|value| value.map(strip_tag))?)
    }

    /// Deletes a key and reports whether it existed.
    pub fn del(&self, key: &[u8]) -> EmbeddedResult<bool> {
        Ok(self.manager.delete(&self.database, &self.name, key, 0)?)
    }

    /// Stores a canonical f32 vector under `vec:{scope}:{id}`.
    pub fn put_vec(
        &self,
        key: &[u8],
        dim: u32,
        metric: crate::vector::VectorMetric,
        model_id: &str,
        model_version: &str,
        values: &[f32],
    ) -> EmbeddedResult<()> {
        use crate::vector::{
            VectorDtype, VectorMeta, encode_payload, parse_point_key, scope_string,
        };

        let (scope, id) = parse_point_key(key)?;
        let scope = scope_string(scope)?;
        let meta = VectorMeta {
            dim,
            dtype: VectorDtype::F32,
            normalized: false,
            metric: Some(metric),
            model_id: model_id.to_owned(),
            model_version: model_version.to_owned(),
        };
        let val = encode_payload(&meta, values)?;
        let sid = self.manager.route(&self.database, &self.name, key);
        let result = self.vector_op_on_shard(
            sid,
            shard_manager::BatchOp::PutVec {
                db: self.database.clone(),
                table: self.name.clone(),
                scope,
                key: id.to_vec(),
                val,
            },
        )?;
        match result {
            shard_manager::BatchResult::PutVecOk(_) => Ok(()),
            shard_manager::BatchResult::Error(error) => {
                Err(EmbeddedError::Engine(ShardError::StorageError(error)))
            }
            _ => Err(unexpected_vector_result()),
        }
    }

    /// Reads a canonical f32 vector.  Missing keys return `None`.
    pub fn get_vec(&self, key: &[u8]) -> EmbeddedResult<Option<crate::vector::OwnedVector>> {
        use crate::vector::{decode_payload, parse_point_key, scope_string};

        let (scope, id) = parse_point_key(key)?;
        let scope = scope_string(scope)?;
        let sid = self.manager.route(&self.database, &self.name, key);
        let result = self.vector_op_on_shard(
            sid,
            shard_manager::BatchOp::GetVec {
                db: self.database.clone(),
                table: self.name.clone(),
                scope,
                key: id.to_vec(),
            },
        )?;
        match result {
            shard_manager::BatchResult::GetVecValue(None) => Ok(None),
            shard_manager::BatchResult::GetVecValue(Some(payload)) => {
                Ok(Some(decode_payload(&payload)?))
            }
            shard_manager::BatchResult::Error(error) => {
                Err(EmbeddedError::Engine(ShardError::StorageError(error)))
            }
            _ => Err(unexpected_vector_result()),
        }
    }

    /// Runs exact Top-K search inside one scope.  The active route must be
    /// colon affinity with domain depth 2; no cross-shard fallback is allowed.
    pub fn vec_search(
        &self,
        prefix: &[u8],
        dim: u32,
        metric: crate::vector::VectorMetric,
        k: u32,
        query: &[f32],
    ) -> EmbeddedResult<Vec<crate::vector::VectorMatch>> {
        use crate::vector::{
            VectorError, affinity_shard, parse_search_prefix, scope_string, validate_values,
        };

        let scope_bytes = parse_search_prefix(prefix)?;
        let scope = scope_string(scope_bytes)?;
        validate_values(dim, query)?;
        if k == 0 {
            return Err(VectorError::InvalidK.into());
        }
        let k = usize::try_from(k).map_err(|_| EmbeddedError::Vector(VectorError::InvalidK))?;
        let sid = affinity_shard(
            &self.database,
            &self.name,
            scope_bytes,
            self.manager.num_shards(),
        )?;
        let result = self.vector_op_on_shard(
            sid,
            shard_manager::BatchOp::VecSearch {
                db: self.database.clone(),
                table: self.name.clone(),
                scope: scope.clone(),
                prefix: prefix.to_vec(),
                query: query.to_vec(),
                metric,
                k,
            },
        )?;
        let candidates = match result {
            shard_manager::BatchResult::VecSearchResults(candidates) => candidates,
            shard_manager::BatchResult::Stale {
                start_epoch,
                end_epoch,
            } => {
                return Err(VectorError::Index(shard_manager::IndexError::Stale {
                    start_epoch,
                    end_epoch,
                })
                .into());
            }
            shard_manager::BatchResult::Error(error) => {
                return Err(EmbeddedError::Engine(ShardError::StorageError(error)));
            }
            _ => return Err(unexpected_vector_result()),
        };
        let mut hits = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            hits.push(crate::vector::VectorMatch {
                id: candidate.key,
                score: candidate.score,
            });
        }
        hits.sort_by(|left, right| {
            let ordering = left
                .score
                .partial_cmp(&right.score)
                .unwrap_or(std::cmp::Ordering::Equal);
            let ordering = match metric {
                crate::vector::VectorMetric::L2 => ordering,
                crate::vector::VectorMetric::InnerProduct | crate::vector::VectorMetric::Cosine => {
                    ordering.reverse()
                }
            };
            ordering.then_with(|| left.id.cmp(&right.id))
        });
        Ok(hits)
    }

    /// Deletes a point vector and reports whether it existed.
    pub fn delete_vec(&self, key: &[u8]) -> EmbeddedResult<bool> {
        use crate::vector::{parse_point_key, scope_string};

        let (scope, id) = parse_point_key(key)?;
        let scope = scope_string(scope)?;
        let sid = self.manager.route(&self.database, &self.name, key);
        let result = self.vector_op_on_shard(
            sid,
            shard_manager::BatchOp::DeleteVec {
                db: self.database.clone(),
                table: self.name.clone(),
                scope,
                key: id.to_vec(),
            },
        )?;
        match result {
            shard_manager::BatchResult::DeleteExisted(existed) => Ok(existed),
            shard_manager::BatchResult::Error(error) => {
                Err(EmbeddedError::Engine(ShardError::StorageError(error)))
            }
            _ => Err(unexpected_vector_result()),
        }
    }

    fn vector_op_on_shard(
        &self,
        sid: usize,
        op: shard_manager::BatchOp,
    ) -> EmbeddedResult<shard_manager::BatchResult> {
        static NEXT_CALLER: std::sync::atomic::AtomicU32 =
            std::sync::atomic::AtomicU32::new(0x8000_0000);
        thread_local! {
            static CALLER: u32 = NEXT_CALLER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            static NEXT_REQ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
        }
        let (caller, req_id) = CALLER.with(|caller| {
            NEXT_REQ.with(|next_req| {
                let req_id = next_req.get();
                next_req.set(req_id.wrapping_add(1));
                (*caller, req_id)
            })
        });
        self.manager
            .task_inbox(sid)
            .push_spin(shard_manager::ShardTask {
                conn_id: u64::from(caller),
                req_id,
                worker_id: caller,
                group: 0,
                op,
            });
        let bus = self.manager.reply_bus_set.get(caller);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            for result in bus.try_drain() {
                if result.conn_id == u64::from(caller) && result.req_id == req_id {
                    return Ok(result.result);
                }
            }
            if std::time::Instant::now() >= deadline {
                return Err(EmbeddedError::Engine(ShardError::StorageError(
                    "vector shard reply timed out".into(),
                )));
            }
            std::hint::spin_loop();
        }
    }

    pub async fn set_async(&self, key: &[u8], value: &[u8]) -> EmbeddedResult<()> {
        let tagged = tag_raw(value);
        Ok(self
            .manager
            .put_async(&self.database, &self.name, key, &tagged, 0)?
            .await?)
    }

    pub async fn get_async(&self, key: &[u8]) -> EmbeddedResult<Option<Vec<u8>>> {
        Ok(self
            .manager
            .get_async(&self.database, &self.name, key, 0)?
            .await
            .map(|value| value.map(strip_tag))?)
    }

    pub async fn del_async(&self, key: &[u8]) -> EmbeddedResult<bool> {
        Ok(self
            .manager
            .delete_async(&self.database, &self.name, key, 0)?
            .await?)
    }

    /// Same-table multi-set.  Operations are grouped by shard internally.
    pub fn set_many(&self, entries: &[(&[u8], &[u8])]) -> Vec<EmbeddedResult<()>> {
        let tagged: Vec<_> = entries
            .iter()
            .map(|(key, value)| (*key, tag_raw(value)))
            .collect();
        let refs: Vec<_> = tagged
            .iter()
            .map(|(key, value)| (*key, value.as_slice()))
            .collect();
        self.manager
            .batch_put(&self.database, &self.name, &refs)
            .into_iter()
            .map(|result| result.map_err(EmbeddedError::from))
            .collect()
    }

    /// Same-table multi-get.  Results retain input order.
    pub fn get_many(&self, keys: &[&[u8]]) -> Vec<EmbeddedResult<Option<Vec<u8>>>> {
        self.manager
            .batch_get(&self.database, &self.name, keys)
            .into_iter()
            .map(|result| {
                result
                    .map(|value| value.map(strip_tag))
                    .map_err(EmbeddedError::from)
            })
            .collect()
    }

    /// ⭐ Phase Scan: 列出表内全部 String 类型 user keys (升序, 无 type tag).
    ///
    /// 与 `Hash/Set/List/ZSet` 复合结构互不重叠 — 只扫 `[S][...]` 区域, 不会把
    /// hash 的 field 或 set 的 member 误报为顶级 key.
    ///
    /// `limit = 0` 表示不限. 当前 `Table` 上的数据均为 `set` 写入的 TAG_RAW
    /// (经 `tag_raw` 包装), 故对纯嵌入式用法, 列表 = 全部已写入 key.
    pub fn list(&self) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, &[], &[], &[], 0)
            .map_err(EmbeddedError::Scan)
    }

    /// 同 `list`, 但仅返回 user_key 字节序以 `prefix` 开头的 key (BTree 有序).
    /// `prefix` 与 user_key 字节级比较, 不做解码.
    pub fn list_prefix(&self, prefix: &[u8]) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, &[], &[], prefix, 0)
            .map_err(EmbeddedError::Scan)
    }

    /// 同 `list`, 但全局至多 `limit` 条 (`0` = 不限).
    pub fn list_limit(&self, limit: u32) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, &[], &[], &[], limit)
            .map_err(EmbeddedError::Scan)
    }

    /// ⭐ Phase Scan: 范围闭开 `[start, end)` 列出 (BTree 字节序).
    ///
    /// - `start` 空 = 从头; 非空 = 从 `start` 之后第一个 key 开始 (`start` 本身可能命中, 因为闭区间).
    /// - `end` 空 = 到表尾; 非空 = 命中 `end` 即停 (exclusive).
    /// - 可与 `prefix` 组合: `(start=b, end=d, prefix=)` 拿 b..d 之间所有 key.
    /// - 可用作"时间窗口"扫描: 时间戳 (BTree 序保证) 当 key, 拿 `[since, until)` 区间.
    /// - `limit = 0` 不限.
    ///
    /// ```ignore
    /// // 拿 id 在 1000..2000 之间的所有 user name
    /// let names = table.list_range(b"1000", b"2000", 0)?;
    /// // 或者用 prefix 拿 "user:1000xxx" 这种带前缀的 id
    /// let names = table.list_range(b"user:1000", b"user:2000", 0)?;
    /// ```
    pub fn list_range(&self, start: &[u8], end: &[u8], limit: u32) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, start, end, &[], limit)
            .map_err(EmbeddedError::Scan)
    }

    /// 范围 + 前缀 + limit 自由组合扫描 (高级 API). 行为见 `list_range` / `list_prefix`.
    pub fn list_range_prefix(
        &self,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, start, end, prefix, limit)
            .map_err(EmbeddedError::Scan)
    }

    /// ⭐ Phase Scan + 类型感知: 返回 `(user_key, typed_value)` 列表.
    ///
    /// `TypedValue` 已经在底层 boundary 解释过 type tag — 业务侧拿到的是
    /// 强类型 Rust 值, 不必关心 raw bytes. 同一张表内可混合存放 raw / int / float
    /// (e.g. 业务先用 `set` 写字符串, 后续用 INCR 改写为 int tag), 列表会按实际
    /// 存储的 tag 各自解释.
    ///
    /// 设计动机: "我有一组 name, 每个对应一个 id" 场景里, 业务侧直接:
    /// ```ignore
    /// for (name, typed) in table.list_typed()? {
    ///     let id: i64 = typed.as_i64().ok_or("not an int")?;
    ///     // ...
    /// }
    /// ```
    /// 无需先 `list()` 再 `get_many()`, 一次往返完成.
    pub fn list_typed(&self) -> EmbeddedResult<Vec<TypedEntry>> {
        self.list_typed_limit(0)
    }

    /// 同 `list_typed`, 带全局 limit.
    pub fn list_typed_limit(&self, limit: u32) -> EmbeddedResult<Vec<TypedEntry>> {
        let pairs = self
            .manager
            .scan_with_values(&self.database, &self.name, &[], &[], &[], limit)
            .map_err(EmbeddedError::Scan)?;
        Ok(pairs
            .into_iter()
            .map(|(k, v)| (k, decode_typed(v)))
            .collect())
    }

    /// 范围 + 类型感知: `[start, end)` 闭开区间, 一次往返拿 (key, typed_value).
    pub fn list_typed_range(
        &self,
        start: &[u8],
        end: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<TypedEntry>> {
        let pairs = self
            .manager
            .scan_with_values(&self.database, &self.name, start, end, &[], limit)
            .map_err(EmbeddedError::Scan)?;
        Ok(pairs
            .into_iter()
            .map(|(k, v)| (k, decode_typed(v)))
            .collect())
    }

    /// 范围 + 前缀 + 类型感知 自由组合.
    pub fn list_typed_range_prefix(
        &self,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<TypedEntry>> {
        let pairs = self
            .manager
            .scan_with_values(&self.database, &self.name, start, end, prefix, limit)
            .map_err(EmbeddedError::Scan)?;
        Ok(pairs
            .into_iter()
            .map(|(k, v)| (k, decode_typed(v)))
            .collect())
    }

    /// 单点类型感知 get: 与 `get` 行为相同, 但返回 `TypedValue` 而非 `Option<Vec<u8>>`.
    /// key 不存在 → `Ok(None)`.
    pub fn get_typed(&self, key: &[u8]) -> EmbeddedResult<Option<TypedValue>> {
        Ok(self
            .manager
            .get(&self.database, &self.name, key, 0)?
            .map(decode_typed))
    }

    // =====================================================================
    // ⭐ Async API: 同步版本的非阻塞对应 — 内部走 `manager.*_async` future,
    // 业务侧可在 async runtime (tokio / async-std / pollster) 中并发编排.
    // =====================================================================

    /// async 版 `get_typed`: 类型感知单点读.
    pub async fn get_typed_async(&self, key: &[u8]) -> EmbeddedResult<Option<TypedValue>> {
        // manager.get_async 返回 ShardResult<impl Future> — 先 `?` 剥外层, 再 await.
        let fut = self.manager.get_async(&self.database, &self.name, key, 0)?;
        Ok(fut.await?.map(decode_typed))
    }

    /// async 版 `set_many`: 批量写, 返回与输入同序的结果列表.
    /// 每条独立路由 + 并发 await, 跨 shard 自动 fan-out (由 `batch_ops_async` 内部处理).
    pub async fn set_many_async(&self, entries: &[(&[u8], &[u8])]) -> Vec<EmbeddedResult<()>> {
        if entries.is_empty() {
            return Vec::new();
        }
        let ops: Vec<shard_manager::BatchOp> = entries
            .iter()
            .map(|(k, v)| shard_manager::BatchOp::Put {
                db: self.database.clone(),
                table: self.name.clone(),
                key: k.to_vec(),
                val: tag_raw(v),
            })
            .collect();
        self.manager
            .batch_ops_async(ops)
            .await
            .into_iter()
            .map(|r| match r {
                shard_manager::BatchResult::PutOk => Ok(()),
                shard_manager::BatchResult::Error(e) => Err(EmbeddedError::Scan(e)),
                other => Err(EmbeddedError::Scan(format!("unexpected reply: {other:?}"))),
            })
            .collect()
    }

    /// async 版 `get_many`: 批量读, 返回与输入 keys 同序的结果列表 (含 `None` 表示 miss).
    /// 注意: 返回的是 raw bytes (剥 type tag), 与同步 `get_many` 行为一致;
    /// 如需类型感知, 用 `get_many_typed_async`.
    pub async fn get_many_async(&self, keys: &[&[u8]]) -> Vec<EmbeddedResult<Option<Vec<u8>>>> {
        if keys.is_empty() {
            return Vec::new();
        }
        let ops: Vec<shard_manager::BatchOp> = keys
            .iter()
            .map(|k| shard_manager::BatchOp::Get {
                db: self.database.clone(),
                table: self.name.clone(),
                key: k.to_vec(),
            })
            .collect();
        self.manager
            .batch_ops_async(ops)
            .await
            .into_iter()
            .map(|r| match r {
                shard_manager::BatchResult::GetValue(v) => Ok(v.map(strip_tag)),
                shard_manager::BatchResult::Error(e) => Err(EmbeddedError::Scan(e)),
                other => Err(EmbeddedError::Scan(format!("unexpected reply: {other:?}"))),
            })
            .collect()
    }

    /// async 版 `get_many_typed`: 批量读 + 类型感知一次完成.
    /// 比 `get_many_async` + 逐个 `decode_typed` 多一次表查找 (无), 实际就是
    /// 直接走 `Get` 取 stored bytes, 业务侧拿 `TypedValue`.
    pub async fn get_many_typed_async(
        &self,
        keys: &[&[u8]],
    ) -> Vec<EmbeddedResult<Option<TypedValue>>> {
        if keys.is_empty() {
            return Vec::new();
        }
        let ops: Vec<shard_manager::BatchOp> = keys
            .iter()
            .map(|k| shard_manager::BatchOp::Get {
                db: self.database.clone(),
                table: self.name.clone(),
                key: k.to_vec(),
            })
            .collect();
        self.manager
            .batch_ops_async(ops)
            .await
            .into_iter()
            .map(|r| match r {
                shard_manager::BatchResult::GetValue(v) => Ok(v.map(decode_typed)),
                shard_manager::BatchResult::Error(e) => Err(EmbeddedError::Scan(e)),
                other => Err(EmbeddedError::Scan(format!("unexpected reply: {other:?}"))),
            })
            .collect()
    }

    // ---- Scan async 系列 ----

    /// async 版 `list`: 列全部 keys.
    pub async fn list_async(&self) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan_async(&self.database, &self.name, &[], &[], &[], 0)
            .await
            .map_err(EmbeddedError::Scan)
    }

    /// async 版 `list_prefix`.
    pub async fn list_prefix_async(&self, prefix: &[u8]) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan_async(&self.database, &self.name, &[], &[], prefix, 0)
            .await
            .map_err(EmbeddedError::Scan)
    }

    /// async 版 `list_limit`.
    pub async fn list_limit_async(&self, limit: u32) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan_async(&self.database, &self.name, &[], &[], &[], limit)
            .await
            .map_err(EmbeddedError::Scan)
    }

    /// async 版 `list_range`: 范围闭开 `[start, end)`.
    pub async fn list_range_async(
        &self,
        start: &[u8],
        end: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan_async(&self.database, &self.name, start, end, &[], limit)
            .await
            .map_err(EmbeddedError::Scan)
    }

    /// async 版 `list_range_prefix`.
    pub async fn list_range_prefix_async(
        &self,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan_async(&self.database, &self.name, start, end, prefix, limit)
            .await
            .map_err(EmbeddedError::Scan)
    }

    /// async 版 `list_typed`: 列全部 (key, typed_value).
    pub async fn list_typed_async(&self) -> EmbeddedResult<Vec<TypedEntry>> {
        self.list_typed_limit_async(0).await
    }

    /// async 版 `list_typed_limit`.
    pub async fn list_typed_limit_async(&self, limit: u32) -> EmbeddedResult<Vec<TypedEntry>> {
        let pairs = self
            .manager
            .scan_with_values_async(&self.database, &self.name, &[], &[], &[], limit)
            .await
            .map_err(EmbeddedError::Scan)?;
        Ok(pairs
            .into_iter()
            .map(|(k, v)| (k, decode_typed(v)))
            .collect())
    }

    /// async 版 `list_typed_range`.
    pub async fn list_typed_range_async(
        &self,
        start: &[u8],
        end: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<TypedEntry>> {
        let pairs = self
            .manager
            .scan_with_values_async(&self.database, &self.name, start, end, &[], limit)
            .await
            .map_err(EmbeddedError::Scan)?;
        Ok(pairs
            .into_iter()
            .map(|(k, v)| (k, decode_typed(v)))
            .collect())
    }

    /// async 版 `list_typed_range_prefix`.
    pub async fn list_typed_range_prefix_async(
        &self,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<TypedEntry>> {
        let pairs = self
            .manager
            .scan_with_values_async(&self.database, &self.name, start, end, prefix, limit)
            .await
            .map_err(EmbeddedError::Scan)?;
        Ok(pairs
            .into_iter()
            .map(|(k, v)| (k, decode_typed(v)))
            .collect())
    }
}
