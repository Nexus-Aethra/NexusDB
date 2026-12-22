//! Async table operations.

use super::super::*;

impl Table {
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
