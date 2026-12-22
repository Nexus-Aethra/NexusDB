use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::row::{self, ColValue};
use crate::schema::ColType;

use super::types::{IndexEntry, IndexHint, KeySetHint, ScanPred, row_pass_preds, se};

impl StorageEngine {
    /// ⭐ S2: 全表扫 — 扫 `[S]` 前缀收 TAG_ROW 行 (跳过混入的纯 KV 行),
    /// 返回 (空 val, pk, row_bytes) 与 IndexEntry 同构; limit 0 = 不限.
    /// 溢出行经 row_get 二次展开 (扫描值是溢出描述符时).
    pub async fn table_scan_rows_local(
        &mut self,
        db: &str,
        table: &str,
        limit: usize,
        out: &mut Vec<(Vec<u8>, Vec<u8>, Vec<u8>)>,
    ) -> Result<(), RegistryError> {
        let Some(root) = self.open_table(db, table).await? else {
            return Ok(());
        };
        let mut hits: Vec<Vec<u8>> = Vec::new(); // pk 列表 (值经回读统一展开溢出)
        self.table_scan_prefix_engine(db, table, root, &[ks::KIND_STRING], &mut |k, _v| {
            if let Some(pk) = ks::split_string(k) {
                hits.push(pk.to_vec());
                if limit > 0 && hits.len() >= limit {
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        })
        .await?;
        // 批量回读 (LeafGuide 复用 + 溢出展开); 非 TAG_ROW 值 (纯 KV) 跳过
        let refs: Vec<&[u8]> = hits.iter().map(|p| p.as_slice()).collect();
        let rows = self.table_get_many(db, table, &refs).await?;
        for (pk, row) in hits.iter().zip(rows) {
            if let Some(rb) = row
                && rb.first() == Some(&row::TAG_ROW)
            {
                out.push((Vec::new(), pk.clone(), rb));
            }
        }
        Ok(())
    }

    /// ⭐ PG 兼容 (范围查): 主键 B+Tree 区间扫描 — 扫 `[KIND_STRING]` 段,
    /// 起点 = `encode_string(pk_enc(lo))` (无 lo 从段头), 上界 = pk 编码
    /// > pk_enc(hi) 即 Break (含界). 返回 (空 val, pk, row_bytes) 与
    /// > IndexEntry 同构; limit 0 = 不限. 主键列范围谓词避免全表扫.
    pub async fn pk_scan_local(
        &mut self,
        db: &str,
        table: &str,
        lo: Option<&ColValue>,
        hi: Option<&ColValue>,
        limit: usize,
        out: &mut Vec<(Vec<u8>, Vec<u8>, Vec<u8>)>,
    ) -> Result<(), RegistryError> {
        let Some(schema) = self.get_schema(db, table).await? else {
            return Ok(());
        };
        let pk_ty = schema.columns[schema.pk_col as usize].ty;
        // 主键保序编码界 — 与 worker `sql_pk_bytes` 同源 (数值 encode_idx/
        // encode_f64_ordered/encode_i128_ordered, 字节串原样; 复合主键 v1 用
        // 首列编码近似, 残余 preds 精确). ⭐ 不能用 index_val_bytes (带类型字节).
        let enc_bound = |b: Option<&ColValue>| -> Result<Option<Vec<u8>>, RegistryError> {
            let Some(v) = b else { return Ok(None) };
            let enc = match (pk_ty, v) {
                (ColType::I64, ColValue::I64(i)) => crate::keyspace::encode_idx(*i).to_vec(),
                (ColType::F64, ColValue::F64(f)) => {
                    crate::keyspace::encode_f64_ordered(*f).to_vec()
                }
                (
                    ColType::Bool | ColType::Date | ColType::Time | ColType::Timestamp,
                    ColValue::I64(i),
                ) => crate::keyspace::encode_idx(*i).to_vec(),
                (
                    ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid,
                    ColValue::Bytes(b),
                ) => {
                    if b.is_empty() {
                        return Err(se("bad pk bound (empty bytes)"));
                    }
                    b.clone()
                }
                (ColType::Decimal { .. }, ColValue::Decimal(x, _)) => {
                    crate::keyspace::encode_i128_ordered(*x).to_vec()
                }
                _ => return Err(se("bad pk bound type")),
            };
            Ok(Some(crate::keyspace::encode_string(&enc)))
        };
        let lo_enc = enc_bound(lo)?;
        let hi_enc = enc_bound(hi)?;
        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        // 起点: 有 lo 用 encode_string(pk_enc(lo)) 精确定位; 无 lo 从 [S] 段头.
        let start = lo_enc.clone().unwrap_or_else(|| vec![ks::KIND_STRING]);
        // 段前缀: [S] 保证扫描不越入其他 kind (Hash/List/...)
        let seg = vec![ks::KIND_STRING];
        let mut n = 0usize;
        self.table_scan_range_engine(db, table, root, &start, &seg, &mut |k, _v| {
            // 上界: 扫描越过 [KIND_STRING] 段 (非字符串 key) 或 pk 编码 > hi
            if k.first() != Some(&ks::KIND_STRING) {
                return ControlFlow::Break(());
            }
            if let Some(h) = &hi_enc {
                // k = [S][klen][pk_enc], 与 [S][klen'][pk_enc(hi)] 整体比较
                if k > h.as_slice() {
                    return ControlFlow::Break(());
                }
            }
            if let Some(pk) = ks::split_string(k) {
                out.push((Vec::new(), pk.to_vec(), Vec::new()));
                n += 1;
                if limit > 0 && n >= limit {
                    return ControlFlow::Break(());
                }
            }
            ControlFlow::Continue(())
        })
        .await?;
        // 回读行 (批量, 溢出展开)
        let refs: Vec<&[u8]> = out.iter().map(|(_, pk, _)| pk.as_slice()).collect();
        let rows = self.table_get_many(db, table, &refs).await?;
        for ((_, _, rb), row) in out.iter_mut().zip(rows) {
            if let Some(r) = row
                && r.first() == Some(&row::TAG_ROW)
            {
                *rb = r;
            } else {
                *rb = Vec::new(); // 非 TAG_ROW → 过滤
            }
        }
        Ok(())
    }

    /// ⭐ F67/F68/F70 (JOIN): 带谓词+投影下推的本地扫. 行来源优先级:
    /// key_set (多键索引点查) > hint (单区间范围扫) > 全表扫; 三者都 decode 行
    /// → preds AND 过滤 (NULL 恒 false) → 按 proj 取列 → 收集. limit 0 = 不限.
    #[allow(clippy::too_many_arguments)]
    pub async fn table_scan_filtered_local(
        &mut self,
        db: &str,
        table: &str,
        preds: &[ScanPred],
        proj: &[u16],
        hint: Option<&IndexHint>,
        key_set: Option<&KeySetHint>,
        limit: usize,
        out: &mut Vec<Vec<ColValue>>,
    ) -> Result<(), RegistryError> {
        let Some(schema) = self.get_schema(db, table).await? else {
            return Ok(());
        };
        // 行来源: key_set 多键点查 > hint 范围扫 > 全表扫
        let raw_rows: Vec<Vec<u8>> = if let Some(ks) = key_set {
            self.index_multi_point_local(db, table, ks.iid, &ks.keys)
                .await?
        } else if let Some(h) = hint {
            if h.pk {
                // ⭐ PG 兼容: 主键区间扫描
                let mut pairs: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> = Vec::new();
                self.pk_scan_local(db, table, h.lo.as_ref(), h.hi.as_ref(), 0, &mut pairs)
                    .await?;
                pairs.into_iter().map(|(_v, _pk, rb)| rb).collect()
            } else {
                let pairs = self
                    .index_scan_local(db, table, h.iid, h.lo.as_ref(), h.hi.as_ref(), 0)
                    .await?;
                pairs.into_iter().map(|(_pk, rb)| rb).collect()
            }
        } else {
            let scan_limit = if preds.is_empty() { limit } else { 0 };
            let mut raw: Vec<IndexEntry> = Vec::new();
            self.table_scan_rows_local(db, table, scan_limit, &mut raw)
                .await?;
            raw.into_iter().map(|(_v, _pk, rb)| rb).collect()
        };
        for rb in raw_rows {
            let cols = match row::decode_row(&schema, &rb) {
                Ok(c) => c,
                Err(_) => continue, // 坏行跳过 (防御)
            };
            if !row_pass_preds(&cols, preds) {
                continue;
            }
            let projected: Vec<ColValue> = proj
                .iter()
                .map(|&i| cols.get(i as usize).cloned().unwrap_or(ColValue::Null))
                .collect();
            out.push(projected);
            if limit > 0 && out.len() >= limit {
                break;
            }
        }
        Ok(())
    }

    /// ⭐ 修复 (2026-08): DML phase1 范围扫 — 与 table_scan_filtered_local 同走
    /// 索引/主键范围, 但返回完整 `(索引原值, pk, row_bytes)` 三元组, 供 worker
    /// collect_dml_pks 提取 pk 执行 phase2. (ScanFiltered 只回投影列值, 无 pk.)
    pub async fn table_scan_filtered_rows_local(
        &mut self,
        db: &str,
        table: &str,
        hint: Option<&IndexHint>,
        limit: usize,
        out: &mut Vec<(Vec<u8>, Vec<u8>, Vec<u8>)>,
    ) -> Result<(), RegistryError> {
        let Some(_schema) = self.get_schema(db, table).await? else {
            return Ok(());
        };
        if let Some(h) = hint {
            if h.pk {
                // 主键区间扫描 → (v, pk, rb)
                self.pk_scan_local(db, table, h.lo.as_ref(), h.hi.as_ref(), limit, out)
                    .await?;
            } else {
                // 二级索引范围 → (pk, rb), 转成 (v=pk, pk, rb) 满足三元组
                let pairs = self
                    .index_scan_local(db, table, h.iid, h.lo.as_ref(), h.hi.as_ref(), limit)
                    .await?;
                for (pk, rb) in pairs {
                    out.push((pk.clone(), pk, rb));
                }
            }
        }
        Ok(())
    }

    /// ⭐ F70 (JOIN): 多键等值索引点查 — 对每键索引点查收 pk (bloom 短路免 travel),
    /// 去重后一次 table_get_many 批量回表. 返回命中行 row_bytes.
    pub async fn index_multi_point_local(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        keys: &[ColValue],
    ) -> Result<Vec<Vec<u8>>, RegistryError> {
        let mut pk_seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        let mut pks: Vec<Vec<u8>> = Vec::new();
        for k in keys {
            let hit = self
                .index_scan_pks_local(db, table, iid, Some(k), Some(k), 0)
                .await?;
            for pk in hit {
                if pk_seen.insert(pk.clone()) {
                    pks.push(pk);
                }
            }
        }
        let refs: Vec<&[u8]> = pks.iter().map(|p| p.as_slice()).collect();
        let rows = self.table_get_many(db, table, &refs).await?;
        Ok(rows.into_iter().flatten().collect())
    }
}
