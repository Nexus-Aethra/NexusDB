use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::row::{self, ColValue};

use super::types::{index_vals_bytes, index_vals_of, se};

impl StorageEngine {
    /// 插入/覆盖一行. `values` 与 schema.columns 一一对应.
    /// 覆盖时先按旧 row 算旧索引值, 变化的索引行删旧写新.
    pub async fn row_put(
        &mut self,
        db: &str,
        table: &str,
        pk: &[u8],
        values: &[ColValue],
    ) -> Result<(), RegistryError> {
        let schema = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| se(format!("table {db}.{table} has no schema")))?;
        let new_bytes = row::encode_row(&schema, values).map_err(se)?;
        let rk = ks::encode_string(pk);

        // 旧 row (若有) → 旧索引值; 旧行不是 TAG_ROW (纯 KV 写入过) → WRONGTYPE
        let old = self.get_physical(db, table, &rk).await?;
        let old_ivals = match &old {
            Some(bytes) if bytes.first() == Some(&row::TAG_ROW) => {
                Some(index_vals_of(&schema, bytes)?)
            }
            Some(_) => return Err(RegistryError::WrongType),
            None => None,
        };

        // ⭐ O3: UNIQUE 约束 — 写任何行之前拒绝 (防半写状态).
        // 探测仅本 shard: 不同 pk hash 到不同 shard 时漏检 (跨 shard 唯一性
        // gap, v1 文档记录; 真全局唯一需广播探测/全局索引).
        self.check_unique(db, table, &schema, pk, values, &old_ivals)
            .await?;

        // row 行
        // ⭐ M3-1: SQL 用户行 → 行数 +1 (覆盖不加; 索引条目写不计行数)
        let existed = self.put_physical(db, table, &rk, &new_bytes).await?;
        if !existed {
            *self
                .row_counts
                .entry((db.to_string(), table.to_string()))
                .or_insert(0) += 1;
        }

        // 索引行: 逐 IndexDef 对比新旧值, 只动变化的
        for idx in schema.indexes.clone() {
            let new_iv = index_vals_bytes(&schema, &idx, values);
            let old_iv = old_ivals
                .as_ref()
                .and_then(|m| m.iter().find(|(iid, _)| *iid == idx.iid))
                .and_then(|(_, v)| v.clone());
            if old_iv == new_iv {
                continue; // 值未变 (含双 NULL): 索引行不动
            }
            if let Some(ov) = old_iv {
                self.delete_physical(db, table, &ks::encode_index_entry(idx.iid, &ov, pk))
                    .await?;
            }
            if let Some(nv) = new_iv {
                self.put_physical(db, table, &ks::encode_index_entry(idx.iid, &nv, pk), &[])
                    .await?;
                // ⭐ Y1: 喂 bloom (只增; 删/换值不摘除 → 只累积假阳性)
                let (db_s, tbl_s) = (db.to_string(), table.to_string());
                let b = self.bloom_entry(db, table, idx.iid);
                // ⭐ M3-4: 近似 distinct — bloom miss = 确定新值 → +1 (假阳性低估, 近似)
                let is_new = !b.may_contain(&nv);
                b.insert(&nv);
                if is_new {
                    *self
                        .distinct_counts
                        .entry((db_s.clone(), tbl_s.clone(), idx.iid))
                        .or_insert(0) += 1;
                }
                // ⭐ M3-5: 索引列 min/max (有序字节比较 = 值序; 覆盖写同值不破坏)
                let e = self
                    .range_counts
                    .entry((db_s, tbl_s, idx.iid))
                    .or_insert_with(|| (nv.to_vec(), nv.to_vec()));
                if nv.as_slice() < e.0.as_slice() {
                    e.0 = nv.to_vec();
                }
                if nv.as_slice() > e.1.as_slice() {
                    e.1 = nv.to_vec();
                }
            }
        }
        // ⭐ DIAG: 全操作回查 — 索引更新后确认行仍可达 (NLOG_DIAG=1)
        if crate::chunk_writer::diag_enabled() {
            match self.get_physical(db, table, &rk).await {
                Ok(Some(_)) => {}
                Ok(None) => eprintln!(
                    "[DIAG-ROWPUT-LOST] pk={pk:?} lost after row_put (index updates done)! db={db} table={table}"
                ),
                Err(e) => {
                    eprintln!("[DIAG-ROWPUT-ERR] pk={pk:?} verify error: {e} db={db} table={table}")
                }
            }
            // ⭐ DIAG canary: per-shard 追踪最近 64 个 pk, 每次插入后全部回查
            {
                thread_local! {
                    static RECENT_PKS: std::cell::RefCell<std::collections::VecDeque<Vec<u8>>> =
                        const { std::cell::RefCell::new(std::collections::VecDeque::new()) };
                    static SHARD_N: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
                }
                let n = SHARD_N.with(|c| {
                    let v = c.get();
                    c.set(v + 1);
                    v
                });
                // 每 200 次插入做一次全量回查 (避免太慢)
                if n > 0 && n.is_multiple_of(500) {
                    let pks: Vec<Vec<u8>> =
                        RECENT_PKS.with(|r| r.borrow().iter().cloned().collect());
                    let mut lost = 0;
                    for prev_pk in &pks {
                        let rk = ks::encode_string(prev_pk);
                        match self.get_physical(db, table, &rk).await {
                            Ok(Some(_)) => {}
                            Ok(None) => {
                                lost += 1;
                                if lost <= 3 {
                                    eprintln!(
                                        "[DIAG-CANARY-LOST] pk={prev_pk:?} lost at shard-insert #{n}! db={db} table={table}"
                                    );
                                }
                            }
                            Err(_) => {}
                        }
                    }
                    if lost > 0 {
                        eprintln!(
                            "[DIAG-CANARY-SUMMARY] {lost}/{} keys lost at shard-insert #{n} db={db} table={table}",
                            pks.len()
                        );
                    }
                }
                RECENT_PKS.with(|r| {
                    let mut r = r.borrow_mut();
                    r.push_back(pk.to_vec());
                    if r.len() > 4000 {
                        r.pop_front();
                    }
                });
            }
        }
        Ok(())
    }

    /// 读一行 (溢出自动展开). None = 不存在; 非 TAG_ROW → WRONGTYPE.
    pub async fn row_get(
        &mut self,
        db: &str,
        table: &str,
        pk: &[u8],
    ) -> Result<Option<Vec<u8>>, RegistryError> {
        match self.get_physical(db, table, &ks::encode_string(pk)).await? {
            Some(bytes) if bytes.first() == Some(&row::TAG_ROW) => Ok(Some(bytes)),
            Some(_) => Err(RegistryError::WrongType),
            None => Ok(None),
        }
    }

    /// 删一行 (含全部索引行). 返回是否存在.
    pub async fn row_delete(
        &mut self,
        db: &str,
        table: &str,
        pk: &[u8],
    ) -> Result<bool, RegistryError> {
        let schema = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| se(format!("table {db}.{table} has no schema")))?;
        let rk = ks::encode_string(pk);
        let Some(old) = self.get_physical(db, table, &rk).await? else {
            return Ok(false);
        };
        if old.first() == Some(&row::TAG_ROW) {
            for (iid, iv) in index_vals_of(&schema, &old)? {
                if let Some(iv) = iv {
                    self.delete_physical(db, table, &ks::encode_index_entry(iid, &iv, pk))
                        .await?;
                }
            }
        }
        self.delete_physical(db, table, &rk).await
    }
}
