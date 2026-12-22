use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

use super::meta::{dec_meta_count, enc_meta_val};

impl StorageEngine {
    /// SADD: 返回新增成员数.
    pub async fn set_add(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        members: &[Vec<u8>],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_SET).await?;
        self.mark_composite(db, table); // ⭐ F49
        // ⭐ O2: 探在/写入批量化 (LeafGuide 区间复用)
        let mks: Vec<Vec<u8>> = members
            .iter()
            .map(|m| ks::encode_data(ks::KIND_SET, key, m))
            .collect();
        let refs: Vec<&[u8]> = mks.iter().map(|k| k.as_slice()).collect();
        let existing = self.get_physical_many(db, table, &refs).await?;
        let mut seen: std::collections::HashSet<&[u8]> = std::collections::HashSet::new();
        let mut writes: Vec<(Vec<u8>, &[u8])> = Vec::new();
        let mut added = 0u64;
        for (i, m) in members.iter().enumerate() {
            if existing[i].is_none() && seen.insert(m.as_slice()) {
                // 1B 占位值 (存在即成员; 避免空 value 边界)
                writes.push((mks[i].clone(), &[1u8]));
                added += 1;
            }
        }
        let meta_val;
        if added > 0 {
            let count = self
                .get_physical(db, table, &ks::encode_type_meta(key))
                .await?
                .map(|v| dec_meta_count(&v))
                .unwrap_or(0);
            meta_val = enc_meta_val(ks::KIND_SET, count + added);
            writes.push((ks::encode_type_meta(key), &meta_val));
        }
        self.put_physical_many(db, table, &writes).await?;
        Ok(added as i64)
    }

    /// SREM: 返回实删数; card 归 0 删 meta.
    pub async fn set_rem(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        members: &[Vec<u8>],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_SET).await?;
        let mut removed = 0u64;
        for m in members {
            if self
                .delete_physical(db, table, &ks::encode_data(ks::KIND_SET, key, m))
                .await?
            {
                removed += 1;
            }
        }
        if removed > 0 {
            let meta_k = ks::encode_type_meta(key);
            let count = self
                .get_physical(db, table, &meta_k)
                .await?
                .map(|v| dec_meta_count(&v))
                .unwrap_or(0);
            let remain = count.saturating_sub(removed);
            if remain == 0 {
                self.delete_physical(db, table, &meta_k).await?;
            } else {
                self.put_physical(db, table, &meta_k, &enc_meta_val(ks::KIND_SET, remain))
                    .await?;
            }
        }
        Ok(removed as i64)
    }

    /// SISMEMBER: 点查.
    pub async fn set_is_member(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        member: &[u8],
    ) -> Result<bool, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_SET).await?;
        Ok(self
            .get_physical(db, table, &ks::encode_data(ks::KIND_SET, key, member))
            .await?
            .is_some())
    }

    /// SCARD: meta count.
    pub async fn set_card(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<i64, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_SET).await?;
        Ok(self
            .get_physical(db, table, &ks::encode_type_meta(key))
            .await?
            .map(|v| dec_meta_count(&v))
            .unwrap_or(0) as i64)
    }

    /// SPOP/SRANDMEMBER 用: 取任意一个成员 (BTree 序首个, Break 早停免全扫).
    /// Set 无序语义下返回任意成员均合法 (v1 简化: 非随机).
    pub async fn set_pick_one(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_SET).await?;
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let prefix = ks::data_prefix(ks::KIND_SET, key);
        let mut found: Option<Vec<u8>> = None;
        self.table_scan_prefix_engine(db, table, root, &prefix, &mut |k, _v| {
            if let Some((_, m)) = ks::split_data(k) {
                found = Some(m.to_vec());
            }
            ControlFlow::Break(())
        })
        .await?;
        Ok(found)
    }

    /// SMEMBERS/SSCAN: 前缀扫描全部成员 (BTree 序).
    pub async fn set_members(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Vec<Vec<u8>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_SET).await?;
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let prefix = ks::data_prefix(ks::KIND_SET, key);
        let mut members: Vec<Vec<u8>> = Vec::new();
        self.table_scan_prefix_engine(db, table, root, &prefix, &mut |k, _v| {
            if let Some((_, m)) = ks::split_data(k) {
                members.push(m.to_vec());
            }
            ControlFlow::Continue(())
        })
        .await?;
        Ok(members)
    }

    /// SMISMEMBER: 逐 member 判存在, 保持输入序.
    pub async fn set_mismember(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        members: &[Vec<u8>],
    ) -> Result<Vec<bool>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_SET).await?;
        let mut out = Vec::with_capacity(members.len());
        for m in members {
            out.push(
                self.get_physical(db, table, &ks::encode_data(ks::KIND_SET, key, m))
                    .await?
                    .is_some(),
            );
        }
        Ok(out)
    }

    /// 取前 N 个成员 (BTree 序, 不删). count=0 → 全部. (v1: 非随机.)
    async fn set_take_n(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        count: usize,
    ) -> Result<Vec<Vec<u8>>, RegistryError> {
        self.ensure_kind(db, table, key, ks::KIND_SET).await?;
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let prefix = ks::data_prefix(ks::KIND_SET, key);
        let mut out: Vec<Vec<u8>> = Vec::new();
        self.table_scan_prefix_engine(db, table, root, &prefix, &mut |k, _v| {
            if let Some((_, m)) = ks::split_data(k) {
                out.push(m.to_vec());
            }
            if count != 0 && out.len() >= count {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .await?;
        Ok(out)
    }

    /// SRANDMEMBER key count: 取前 N 成员不删.
    pub async fn set_rand_n(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        count: usize,
    ) -> Result<Vec<Vec<u8>>, RegistryError> {
        self.set_take_n(db, table, key, count).await
    }

    /// SPOP key count: 取前 N 成员并删除.
    pub async fn set_pop_n(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        count: usize,
    ) -> Result<Vec<Vec<u8>>, RegistryError> {
        let members = self.set_take_n(db, table, key, count).await?;
        if !members.is_empty() {
            self.set_rem(db, table, key, &members).await?;
        }
        Ok(members)
    }
}
