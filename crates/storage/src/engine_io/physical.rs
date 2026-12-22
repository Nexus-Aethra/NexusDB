use crate::engine::StorageEngine;
use crate::registry::RegistryError;

impl StorageEngine {
    /// 写 (key, value) 到指定 table.
    ///
    /// **⭐ T15**: 如果 table BTree 内部发生 root split:
    /// 1. 新的 root_vpid 写回 `DbHandle.tables[table]` (内存缓存)
    /// 2. 通过 `TableDirectory::update_table` 持久化到 TableDirectory BTree
    ///
    /// 否则 reopen 后 DbRegistry::load 读 TableDirectory 拿到旧 root,
    /// 旧 root 只含 split 左半数据, 找不到右半的 key.
    pub async fn table_put(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), RegistryError> {
        let total_start = self.put_trace_enabled.then(std::time::Instant::now);
        // ⭐ Phase K: user key 统一编码为 [S][klen][key]
        // ⭐ U2: SET 覆盖异类旧值 — 若 key 当前是复合类型先 purge (Redis 语义).
        // ⭐ PERF (F49): 表内从未写过复合类型 → 不可能有旧复合行, 跳过探测.
        if self.has_composite(db, table) {
            self.purge_composite_if_any(db, table, key).await?;
        }
        let ek = crate::keyspace::encode_string(key);
        // ⭐ M3-1: 用户行写入 → 行数 +1 (覆盖不加; existed 由 put_physical 返回,
        // 复合类型/索引条目写不走此处不计行数)
        let existed = self.put_physical(db, table, &ek, value).await?;
        if !existed {
            *self
                .row_counts
                .entry((db.to_string(), table.to_string()))
                .or_insert(0) += 1;
        }
        if let (Some(start), Some(mut trace)) = (total_start, self.last_put_trace.take()) {
            trace.total_ns = start.elapsed().as_nanos() as u64;
            self.last_put_trace = Some(trace);
        }
        Ok(())
    }

    // =================================================================
    // ⭐ Phase H: 物理 key 层辅助 (复合结构 op 用; String 入口是其薄封装).
    // pkey = 已编码的 BTree 物理 key (keyspace::encode_*).
    // =================================================================

    /// 按物理 key 写入 (含 root split 的 TableDirectory 回写, 与 table_put 同逻辑).
    /// 返回 existed (key 是否已存在), 供**用户行入口** (table_put / row_put 主行) 维护行数.
    pub(crate) async fn put_physical(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        value: &[u8],
    ) -> Result<bool, RegistryError> {
        self.put_physical_impl(db, table, pkey, value).await
    }

    async fn put_physical_impl(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
        value: &[u8],
    ) -> Result<bool, RegistryError> {
        let trace_enabled = self.put_trace_enabled;
        let open_start = trace_enabled.then(std::time::Instant::now);
        let entry = {
            let db_handle = self.registry.open_db(db)?;
            db_handle
                .open_table_entry(&mut self.pager, table)
                .await?
                .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?
        };
        crate::engine::ensure_segment_table_for_kv(db, table, &entry)?;
        let table_vpid = entry.root_vpid;
        let open_table_ns = open_start
            .map(|start| start.elapsed().as_nanos() as u64)
            .unwrap_or(0);

        let btree_start = trace_enabled.then(std::time::Instant::now);
        self.ensure_segment_backend(db)?;
        let Self {
            pager,
            segment_backends,
            wal,
            registry,
            ..
        } = self;
        let backend = segment_backends.get_mut(db).unwrap();
        let res = crate::segment_table::seg_table_put(
            pager,
            table_vpid,
            backend,
            pkey,
            value,
            crate::segment_table::payload_crc_required(value),
        )
        .await?;
        // 逻辑变更在 segment put 成功时已经发生. 即使后续 WAL/root 回写失败,
        // 可见状态也可能已改变, 因此代际必须在这里推进, 不能等到函数末尾.
        self.commit_epoch.advance();
        let btree_ns = btree_start
            .map(|start| start.elapsed().as_nanos() as u64)
            .unwrap_or(0);
        let wal_start = trace_enabled.then(std::time::Instant::now);
        if let Some(w) = wal.as_mut() {
            w.append_put_v2(db, table, pkey, value, res.data_id, 0, res.seq)?;
        }
        let wal_ns = wal_start
            .map(|start| start.elapsed().as_nanos() as u64)
            .unwrap_or(0);
        let root_split = res.new_root.is_some();
        let root_update_start = trace_enabled.then(std::time::Instant::now);
        if let Some(new_root) = res.new_root {
            let db_handle = registry.open_db(db)?;
            db_handle
                .table_dir_mut()
                .update_table(pager, table, new_root)
                .await
                .map_err(RegistryError::from)?;
            let db_handle = registry.open_db(db)?;
            db_handle.update_table_root(table, new_root);
        }
        if trace_enabled {
            self.last_put_trace = Some(crate::engine::PutPathTrace {
                open_table_ns,
                btree_ns,
                wal_ns,
                root_update_ns: root_update_start
                    .expect("trace start exists")
                    .elapsed()
                    .as_nanos() as u64,
                root_split,
                total_ns: 0,
                pager: Default::default(),
            });
        }
        Ok(res.existed)
    }

    /// 按物理 key 读 (segment value 自动解析).
    pub(crate) async fn get_physical(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
    ) -> Result<Option<Vec<u8>>, RegistryError> {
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
        Ok(crate::segment_table::seg_table_get(pager, entry.root_vpid, backend, pkey).await?)
    }

    /// ⭐ O2: 物理 key 批量读 (结果按输入序)。
    pub(crate) async fn get_physical_many(
        &mut self,
        db: &str,
        table: &str,
        pkeys: &[&[u8]],
    ) -> Result<Vec<Option<Vec<u8>>>, RegistryError> {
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
        let mut out = Vec::with_capacity(pkeys.len());
        for k in pkeys {
            out.push(
                crate::segment_table::seg_table_get(pager, entry.root_vpid, backend, k).await?,
            );
        }
        Ok(out)
    }

    /// ⭐ O2: 物理 key 批量写 (逐条 segment put + 一次 root 回写).
    pub(crate) async fn put_physical_many(
        &mut self,
        db: &str,
        table: &str,
        pairs: &[(Vec<u8>, &[u8])],
    ) -> Result<(), RegistryError> {
        if pairs.is_empty() {
            return Ok(());
        }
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
            wal,
            registry,
            commit_epoch,
            ..
        } = self;
        let backend = segment_backends.get_mut(db).unwrap();
        let mut cur_root = entry.root_vpid;
        let mut root_changed = false;
        let mut wal_records: Vec<(u64, u64)> = Vec::with_capacity(pairs.len());
        for (pkey, value) in pairs {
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
            for ((pkey, value), (data_id, seq)) in pairs.iter().zip(wal_records) {
                w.append_put_v2(db, table, pkey, value, data_id, 0, seq)?;
            }
        }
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

    /// 按物理 key 删 (segment tombstone)。返回是否存在.
    pub(crate) async fn delete_physical(
        &mut self,
        db: &str,
        table: &str,
        pkey: &[u8],
    ) -> Result<bool, RegistryError> {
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
            wal,
            ..
        } = self;
        let backend = segment_backends.get_mut(db).unwrap();
        let res =
            crate::segment_table::seg_table_delete(pager, entry.root_vpid, backend, pkey).await?;
        let existed = res.is_some();
        // 删除记录一旦发布, 可见状态已经改变; 先推进代际, 再写 WAL.
        if existed {
            self.commit_epoch.advance();
        }
        if let (Some((data_id, seq)), Some(w)) = (res, wal.as_mut()) {
            w.append_del_v2(db, table, pkey, data_id, 0, seq)?;
        }
        if existed {
            *self
                .segment_tombstone_counts
                .entry((db.to_string(), table.to_string()))
                .or_insert(0) += 1;
        }
        if existed
            && let Some(c) = self
                .row_counts
                .get_mut(&(db.to_string(), table.to_string()))
        {
            *c = c.saturating_sub(1);
        }
        Ok(existed)
    }
}
