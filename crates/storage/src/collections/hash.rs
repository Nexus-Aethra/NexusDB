use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

use super::meta::enc_meta_val;

impl StorageEngine {
    /// HSET 多 field: 返回**新增** field 数 (Redis HSET 语义).
    /// value 已带 `[tag][payload]` (与 String 同约定, 溢出页自动).
    /// ⭐ O2: 探在/写入批量化 (LeafGuide 区间复用, 多 field 摊薄树遍历).
    pub async fn hash_set(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        pairs: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_HASH).await?;
        self.mark_composite(db, table); // ⭐ F49: 复合写入口打标
        let fks: Vec<Vec<u8>> = pairs
            .iter()
            .map(|(f, _)| ks::encode_data(ks::KIND_HASH, key, f))
            .collect();
        let refs: Vec<&[u8]> = fks.iter().map(|k| k.as_slice()).collect();
        let existing = self.get_physical_many(db, table, &refs).await?;
        // 批内同 field 重复: 只有首次未在算新增 (后写覆盖前写)
        let mut seen: std::collections::HashSet<&[u8]> = std::collections::HashSet::new();
        let mut added = 0u64;
        for (i, (f, _)) in pairs.iter().enumerate() {
            if existing[i].is_none() && seen.insert(f.as_slice()) {
                added += 1;
            }
        }
        let mut writes: Vec<(Vec<u8>, &[u8])> = fks
            .into_iter()
            .zip(pairs.iter().map(|(_, v)| v.as_slice()))
            .collect();
        let meta_val;
        if added > 0 {
            let count = self.hash_meta(db, table, key).await?.unwrap_or(0);
            meta_val = enc_meta_val(ks::KIND_HASH, count + added);
            writes.push((ks::encode_type_meta(key), &meta_val));
        }
        self.put_physical_many(db, table, &writes).await?;
        Ok(added as i64)
    }

    /// HSETNX: field 不存在才写. 返回 1=写入 0=已存在.
    pub async fn hash_set_nx(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        field: &[u8],
        value: &[u8],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_HASH).await?;
        self.mark_composite(db, table); // ⭐ F49
        let fk = ks::encode_data(ks::KIND_HASH, key, field);
        if self.get_physical(db, table, &fk).await?.is_some() {
            return Ok(0);
        }
        self.put_physical(db, table, &fk, value).await?;
        let mk = ks::encode_type_meta(key);
        let count = self.hash_meta(db, table, key).await?.unwrap_or(0);
        self.put_physical(db, table, &mk, &enc_meta_val(ks::KIND_HASH, count + 1))
            .await?;
        Ok(1)
    }

    /// HGET: 单 field 读 (stored 带 tag, caller 渲染).
    pub async fn hash_get(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        field: &[u8],
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_HASH).await?;
        self.get_physical(db, table, &ks::encode_data(ks::KIND_HASH, key, field))
            .await
    }

    /// HMGET: 多 field 读, 结果按输入顺序.
    pub async fn hash_get_many(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        fields: &[Vec<u8>],
    ) -> Result<Vec<Option<Vec<u8>>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_HASH).await?;
        let mut out = Vec::with_capacity(fields.len());
        for f in fields {
            out.push(
                self.get_physical(db, table, &ks::encode_data(ks::KIND_HASH, key, f))
                    .await?,
            );
        }
        Ok(out)
    }

    /// HDEL: 删多 field, 返回实际删除数; count 归 0 时删 meta.
    pub async fn hash_del(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        fields: &[Vec<u8>],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_HASH).await?;
        let mut deleted = 0u64;
        for f in fields {
            if self
                .delete_physical(db, table, &ks::encode_data(ks::KIND_HASH, key, f))
                .await?
            {
                deleted += 1;
            }
        }
        if deleted > 0 {
            let mk = ks::encode_type_meta(key);
            let count = self.hash_meta(db, table, key).await?.unwrap_or(0);
            let remain = count.saturating_sub(deleted);
            if remain == 0 {
                self.delete_physical(db, table, &mk).await?;
            } else {
                self.put_physical(db, table, &mk, &enc_meta_val(ks::KIND_HASH, remain))
                    .await?;
            }
        }
        Ok(deleted as i64)
    }

    /// HLEN: meta count (无 meta → 0).
    pub async fn hash_len(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_HASH).await?;
        Ok(self.hash_meta(db, table, key).await?.unwrap_or(0) as i64)
    }

    /// HGETALL: 前缀范围扫描收集 (field, stored value), 扫描外展开溢出链.
    pub async fn hash_get_all(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_HASH).await?;
        let root = match self.open_table(db, table).await? {
            Some(r) => r,
            None => {
                return Err(RegistryError::TableNotFound(
                    db.to_string(),
                    table.to_string(),
                ));
            }
        };
        let prefix = ks::data_prefix(ks::KIND_HASH, key);
        // 1. 扫描收集 (回调同步, 不能 async 展开溢出) — 先收 owned
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        self.table_scan_prefix_engine(db, table, root, &prefix, &mut |k, v| {
            if let Some((_, field)) = ks::split_data(k) {
                rows.push((field.to_vec(), v.to_vec()));
            }
            ControlFlow::Continue(())
        })
        .await?;
        // 2. 扫描外展开溢出描述符 (大 field value)
        for (_, v) in rows.iter_mut() {
            if crate::overflow::is_indirect(v) {
                *v = crate::overflow::read_overflow(self.pager_mut(), v).await?;
            }
        }
        Ok(rows)
    }

    // =================================================================
    // 类型感知的通用 key 操作 (String + 全部复合类型)
    // =================================================================

    /// HRANDFIELD key count: 取前 N 个 (field, stored value). (v1: 非随机.)
    pub async fn hash_rand(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        count: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, RegistryError> {
        let all = self.hash_get_all(db, table, key).await?;
        if count == 0 {
            return Ok(all);
        }
        Ok(all.into_iter().take(count).collect())
    }
}
