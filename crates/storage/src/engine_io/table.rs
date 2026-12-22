use crate::engine::StorageEngine;
use crate::registry::RegistryError;

impl StorageEngine {
    /// 读 key 对应 value. 返回 None 表示 key 不存在.
    pub async fn table_get(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        let ek = crate::keyspace::encode_string(key);
        self.get_physical(db, table, &ek).await
    }

    /// ⭐ 存在性判定: 仅检查 segment handle 是否存在, 不物化 value。
    pub async fn table_exists(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<bool, RegistryError> {
        let ek = crate::keyspace::encode_string(key);
        let entry = {
            let db_handle = self.registry.open_db(db)?;
            db_handle
                .open_table_entry(&mut self.pager, table)
                .await?
                .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?
        };
        crate::engine::ensure_segment_table_for_kv(db, table, &entry)?;
        self.ensure_segment_backend(db)?;
        let Self {
            pager,
            segment_backends,
            ..
        } = self;
        let backend = segment_backends.get_mut(db).unwrap();
        Ok(crate::segment_table::seg_table_exists(pager, entry.root_vpid, backend, &ek).await?)
    }

    /// ⭐ 批量读 (MGET): segment value 解析, 结果按输入顺序.
    pub async fn table_get_many(
        &mut self,
        db: &str,
        table: &str,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<Vec<u8>>>, RegistryError> {
        let entry = {
            let db_handle = self.registry.open_db(db)?;
            db_handle
                .open_table_entry(&mut self.pager, table)
                .await?
                .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?
        };
        crate::engine::ensure_segment_table_for_kv(db, table, &entry)?;
        let encoded: Vec<Vec<u8>> = keys
            .iter()
            .map(|k| crate::keyspace::encode_string(k))
            .collect();
        self.ensure_segment_backend(db)?;
        let Self {
            pager,
            segment_backends,
            ..
        } = self;
        let backend = segment_backends.get_mut(db).unwrap();
        let mut out = Vec::with_capacity(encoded.len());
        for k in &encoded {
            out.push(
                crate::segment_table::seg_table_get(pager, entry.root_vpid, backend, k).await?,
            );
        }
        Ok(out)
    }

    /// ⭐ 批量写 (MSET): segment put + WAL v2, root split 同步 TableDirectory。
    pub async fn table_put_many(
        &mut self,
        db: &str,
        table: &str,
        pairs: &[(Vec<u8>, Vec<u8>)],
    ) -> Result<(), RegistryError> {
        let entry = {
            let db_handle = self.registry.open_db(db)?;
            db_handle
                .open_table_entry(&mut self.pager, table)
                .await?
                .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?
        };
        crate::engine::ensure_segment_table_for_kv(db, table, &entry)?;
        // ⭐ U2: MSET 覆盖异类旧值 — 逐 key purge 复合旧值 (与 SET 一致).
        for (k, _) in pairs {
            self.purge_composite_if_any(db, table, k).await?;
        }
        let encoded: Vec<(Vec<u8>, &[u8])> = pairs
            .iter()
            .map(|(k, v)| (crate::keyspace::encode_string(k), v.as_slice()))
            .collect();
        self.ensure_segment_backend(db)?;
        let Self {
            pager,
            segment_backends,
            wal,
            registry,
            row_counts,
            commit_epoch,
            ..
        } = self;
        let backend = segment_backends.get_mut(db).unwrap();
        let mut cur_root = entry.root_vpid;
        let mut root_changed = false;
        let mut wal_records: Vec<(u64, u64)> = Vec::with_capacity(encoded.len());
        for (pkey, value) in &encoded {
            let res = crate::segment_table::seg_table_put(
                pager,
                cur_root,
                backend,
                pkey,
                value,
                crate::segment_table::payload_crc_required(value),
            )
            .await?;
            commit_epoch.advance();
            wal_records.push((res.data_id, res.seq));
            if let Some(nr) = res.new_root {
                cur_root = nr;
                root_changed = true;
            }
        }
        if let Some(w) = wal.as_mut() {
            for ((pkey, value), (data_id, seq)) in encoded.iter().zip(wal_records) {
                w.append_put_v2(db, table, pkey, value, data_id, 0, seq)?;
            }
        }
        *row_counts
            .entry((db.to_string(), table.to_string()))
            .or_insert(0) += pairs.len() as u64;
        if root_changed {
            let db_handle = registry.open_db(db)?;
            db_handle
                .table_dir_mut()
                .update_table(pager, table, cur_root)
                .await
                .map_err(RegistryError::from)?;
            let db_handle = registry.open_db(db)?;
            db_handle.update_table_root(table, cur_root);
        }
        Ok(())
    }

    /// 删 key. 返回 true 表示存在并删除, false 表示不存在.
    pub async fn table_delete(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<bool, RegistryError> {
        let ek = crate::keyspace::encode_string(key);
        self.delete_physical(db, table, &ek).await
    }
}
