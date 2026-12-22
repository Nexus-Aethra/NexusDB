use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::row::ColValue;

use super::types::{index_vals_bytes, se};

impl StorageEngine {
    /// ⭐ 事务 v1 (F61): UNIQUE 探测 (row_put 写前 / TxnApply 预检共用).
    #[allow(clippy::type_complexity)]
    pub(super) async fn check_unique(
        &mut self,
        db: &str,
        table: &str,
        schema: &crate::schema::TableSchema,
        pk: &[u8],
        values: &[ColValue],
        old_ivals: &Option<Vec<(u32, Option<Vec<u8>>)>>,
    ) -> Result<(), RegistryError> {
        for idx in schema.indexes.iter().filter(|i| i.unique) {
            let Some(nv) = index_vals_bytes(schema, idx, values) else {
                continue;
            };
            // 值未变 (同 pk 覆盖) 不必探测
            let unchanged = old_ivals
                .as_ref()
                .and_then(|m| m.iter().find(|(iid, _)| *iid == idx.iid))
                .is_some_and(|(_, ov)| ov.as_deref() == Some(nv.as_slice()));
            if unchanged {
                continue;
            }
            let root = self
                .open_table(db, table)
                .await?
                .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
            let prefix = ks::index_value_prefix(idx.iid, &nv);
            let mut dup = false;
            self.table_scan_prefix_engine(db, table, root, &prefix, &mut |k, _v| {
                if let Some((_, other_pk)) = ks::split_index_val(&k[5..])
                    && other_pk != pk
                {
                    dup = true;
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(())
            })
            .await?;
            if dup {
                // ⭐ PG 兼容: 复合唯一 → 列组名
                let colnames = if idx.cols.len() == 1 {
                    schema.columns[idx.cols[0] as usize].name.clone()
                } else {
                    idx.cols
                        .iter()
                        .map(|&c| schema.columns[c as usize].name.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                return Err(se(format!("duplicate key on unique columns ({colnames})")));
            }
        }
        Ok(())
    }

    /// 占坑结果 (worker 编排依据).
    /// db/table 不存在时先 ensure_table (占坑行与 row 同表名空间).
    async fn unique_slot_get(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        enc_val: &[u8],
    ) -> Result<Option<(u8, u64, Vec<u8>)>, RegistryError> {
        let key = ks::unique_slot_key(iid, enc_val);
        match self.get_physical(db, table, &key).await? {
            Some(v) if v.len() >= 9 => {
                let state = v[0];
                let txn = u64::from_le_bytes(v[1..9].try_into().unwrap());
                Ok(Some((state, txn, v[9..].to_vec())))
            }
            _ => Ok(None),
        }
    }

    fn unique_slot_val(state: u8, txn_id: u64, pk: &[u8]) -> Vec<u8> {
        let mut v = Vec::with_capacity(9 + pk.len());
        v.push(state);
        v.extend_from_slice(&txn_id.to_le_bytes());
        v.extend_from_slice(pk);
        v
    }

    /// ⭐ F65: check-and-reserve (单线程原子). 返回:
    /// - `Ok(None)`: 占坑成功 (写入 PENDING) 或幂等重入 (同 pk 已 COMMITTED)
    /// - `Ok(Some((state, holder_txn, holder_pk)))`: 冲突, 现有坑信息 (worker 决定校对/拒)
    pub async fn unique_reserve(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        enc_val: &[u8],
        pk: &[u8],
        txn_id: u64,
    ) -> Result<Option<(u8, u64, Vec<u8>)>, RegistryError> {
        self.ensure_table(db, table).await?;
        match self.unique_slot_get(db, table, iid, enc_val).await? {
            None => {
                let key = ks::unique_slot_key(iid, enc_val);
                let val = Self::unique_slot_val(1, txn_id, pk); // PENDING
                self.put_physical(db, table, &key, &val).await?;
                Ok(None)
            }
            // 同 pk 已 COMMITTED → 幂等
            Some((2, _, holder)) if holder == pk => Ok(None),
            // 其他情形 (COMMITTED 异 pk / PENDING) → 冲突, 交 worker 处理
            Some(slot) => Ok(Some(slot)),
        }
    }

    /// ⭐ F65: 强制抢占 (worker 回查行确认 stale 后) — 覆写为本 txn PENDING.
    pub async fn unique_steal(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        enc_val: &[u8],
        pk: &[u8],
        txn_id: u64,
    ) -> Result<(), RegistryError> {
        self.ensure_table(db, table).await?;
        let key = ks::unique_slot_key(iid, enc_val);
        let val = Self::unique_slot_val(1, txn_id, pk);
        self.put_physical(db, table, &key, &val).await.map(|_| ())
    }

    /// ⭐ F65: PENDING→COMMITTED (写行成功后; 仅 txn+pk 匹配才转, 防误转).
    pub async fn unique_confirm(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        enc_val: &[u8],
        pk: &[u8],
        txn_id: u64,
    ) -> Result<(), RegistryError> {
        if let Some((_, txn, holder)) = self.unique_slot_get(db, table, iid, enc_val).await?
            && txn == txn_id
            && holder == pk
        {
            let key = ks::unique_slot_key(iid, enc_val);
            let val = Self::unique_slot_val(2, txn_id, pk); // COMMITTED
            self.put_physical(db, table, &key, &val).await?;
        }
        Ok(())
    }

    /// ⭐ F65: 删坑 (abort 回滚 / DELETE 清坑). txn_id!=0 时仅匹配才删 (防误删);
    /// txn_id==0 无条件删 (DELETE 行时清坑, 不关心是谁的 txn).
    pub async fn unique_release(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        enc_val: &[u8],
        txn_id: u64,
    ) -> Result<(), RegistryError> {
        let del = match self.unique_slot_get(db, table, iid, enc_val).await? {
            Some((_, txn, _)) => txn_id == 0 || txn == txn_id,
            None => false,
        };
        if del {
            let key = ks::unique_slot_key(iid, enc_val);
            self.delete_physical(db, table, &key).await?;
        }
        Ok(())
    }
}
