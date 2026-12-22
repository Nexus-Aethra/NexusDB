use std::ops::ControlFlow;

use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;
use crate::row::ColValue;

use super::types::{IndexEntry, index_val_bytes, se};

impl StorageEngine {
    /// 本地索引范围扫描 + 回表: 返回 `(pk, row_bytes)` 按索引值升序.
    /// `lo`/`hi` 为闭区间界 (None = 无界); `limit` 0 = 不限.
    /// 等值查询即 `lo == hi`. NULL 界非法 (NULL 不入索引).
    /// ⭐ PERF: 回表走 `table_get_many` (排序 + LeafGuide 区间复用,
    /// 同 leaf 的多个 pk 只 travel 一次), 不再逐 pk 独立树遍历.
    pub async fn index_scan_local(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        lo: Option<&ColValue>,
        hi: Option<&ColValue>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, RegistryError> {
        let pks = self
            .index_scan_pks_local(db, table, iid, lo, hi, limit)
            .await?;
        // 本地批量回表 (pk 与索引行同 shard — co-location 保证)
        let refs: Vec<&[u8]> = pks.iter().map(|p| p.as_slice()).collect();
        let rows = self.table_get_many(db, table, &refs).await?;
        Ok(pks
            .into_iter()
            .zip(rows)
            // 索引行存在但 row 缺失 = crash 窗口残留, 跳过 (文档记录)
            .filter_map(|(pk, row)| row.map(|r| (pk, r)))
            .collect())
    }

    /// 覆盖索引路径: 只返回 `(原值字节, pk)` 免回表.
    pub async fn index_scan_keys_local(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        lo: Option<&ColValue>,
        hi: Option<&ColValue>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, RegistryError> {
        let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        self.index_scan_raw(db, table, iid, lo, hi, limit, &mut |k| {
            if let Some((_, val, pk)) = ks::split_index_entry(k) {
                out.push((val, pk.to_vec()));
            }
        })
        .await?;
        Ok(out)
    }

    /// ⭐ Q5: 广播聚合用 — 返回 `(原值字节, pk, row_bytes)` 三元组
    /// (`with_rows = false` 时 row 为空, 覆盖索引免回表).
    /// 原值字节保序 (数值 = 8B 保序编码, 字节串 = 原字节), 跨 shard 归并
    /// 直接按 (val, pk) 排序即全局索引序.
    #[allow(clippy::too_many_arguments)]
    pub async fn index_scan_entries_local(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        lo: Option<&ColValue>,
        hi: Option<&ColValue>,
        limit: usize,
        with_rows: bool,
    ) -> Result<Vec<IndexEntry>, RegistryError> {
        let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        self.index_scan_raw(db, table, iid, lo, hi, limit, &mut |k| {
            if let Some((_, val, pk)) = ks::split_index_entry(k) {
                entries.push((val, pk.to_vec()));
            }
        })
        .await?;
        if !with_rows {
            return Ok(entries
                .into_iter()
                .map(|(v, p)| (v, p, Vec::new()))
                .collect());
        }
        // ⭐ PERF: 批量回表 (LeafGuide 区间复用) — 广播查询大结果集的主要成本
        let refs: Vec<&[u8]> = entries.iter().map(|(_, p)| p.as_slice()).collect();
        let rows = self.table_get_many(db, table, &refs).await?;
        Ok(entries
            .into_iter()
            .zip(rows)
            // crash 窗口残留索引行 (row 缺失) 跳过
            .filter_map(|((val, pk), row)| row.map(|r| (val, pk, r)))
            .collect())
    }

    /// 收集命中的 PK 列表 (升序).
    pub(super) async fn index_scan_pks_local(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        lo: Option<&ColValue>,
        hi: Option<&ColValue>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, RegistryError> {
        let mut pks: Vec<Vec<u8>> = Vec::new();
        self.index_scan_raw(db, table, iid, lo, hi, limit, &mut |k| {
            if let Some((_, pk)) = ks::split_index_val(&k[5..]) {
                pks.push(pk.to_vec());
            }
        })
        .await?;
        Ok(pks)
    }

    /// 扫描骨架: 起点 = `[I][iid][enc(lo)]` (无 lo 从 iid 前缀头),
    /// 上界 = enc_val 段 memcmp > enc(hi) 即 Break (含界).
    #[allow(clippy::too_many_arguments)]
    async fn index_scan_raw(
        &mut self,
        db: &str,
        table: &str,
        iid: u32,
        lo: Option<&ColValue>,
        hi: Option<&ColValue>,
        limit: usize,
        on_entry: &mut dyn FnMut(&[u8]),
    ) -> Result<(), RegistryError> {
        let schema = self
            .get_schema(db, table)
            .await?
            .ok_or_else(|| se(format!("table {db}.{table} has no schema")))?;
        let idx = schema
            .indexes
            .iter()
            .find(|i| i.iid == iid)
            .cloned()
            .ok_or_else(|| se(format!("index {iid} not found")))?;
        let ty = schema.columns[idx.col as usize].ty;
        let enc_bound = |b: Option<&ColValue>| -> Result<Option<Vec<u8>>, RegistryError> {
            b.map(|v| index_val_bytes(ty, v).ok_or_else(|| se("bad index bound type")))
                .transpose()
        };
        // ⭐ PG 兼容 (FMT_VER 7): 复合索引 — 键 = `[IVAL_COMPOSITE][nseg][u16 len][enc]...`,
        // enc_val 段头字节 0x04 恒大于单列界编码的头 (0x01/0x02/0x03) → 旧实现
        // 一带上界 memcmp 即 Break, 等值/范围扫**静默返空** (索引查不全).
        // 复合只支持**首列等值前缀扫** (界安全): 起点 = `[I][iid][复合前缀]`,
        //  enc_val 不再以该前缀开头即断裂; 段含变长 (Str/Bytes) 时 (len,enc)
        // 字典序≠值序, 范围界不可构造 → 范围/单边界退整 iid 超集扫
        // (精确性由调用方残余过滤兜底).
        // bloom 只存完整复合编码 (row_put 喂 index_vals_bytes 全值), 前缀不可查
        // → 复合路径不走 bloom 短路 (查不到 = 假阴性返空).
        if idx.cols.len() > 1 {
            let lo_enc = enc_bound(lo)?;
            let hi_enc = enc_bound(hi)?;
            let prefix = ks::index_prefix(iid);
            let (start, want) = match (&lo_enc, &hi_enc) {
                (Some(l), Some(h)) if l == h => {
                    let mut p = Vec::with_capacity(4 + l.len());
                    p.push(crate::keyspace::IVAL_COMPOSITE);
                    p.push(idx.cols.len() as u8);
                    p.extend_from_slice(&(l.len() as u16).to_le_bytes());
                    p.extend_from_slice(l);
                    (ks::index_value_prefix(iid, &p), Some(p))
                }
                _ => (prefix.clone(), None),
            };
            let root = self
                .open_table(db, table)
                .await?
                .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
            let mut n = 0usize;
            return self
                .table_scan_range_engine(db, table, root, &start, &prefix, &mut |k, _v| {
                    if let Some(want) = &want {
                        match ks::split_index_val(&k[5..]) {
                            Some((ev, _)) if ev.starts_with(want.as_slice()) => {}
                            _ => return ControlFlow::Break(()),
                        }
                    }
                    on_entry(k);
                    n += 1;
                    if limit > 0 && n >= limit {
                        return ControlFlow::Break(());
                    }
                    ControlFlow::Continue(())
                })
                .await;
        }
        let lo_enc = enc_bound(lo)?;
        let hi_enc = enc_bound(hi)?;

        // ⭐ Y1: 等值扫 (lo == hi) 先查本地 bloom — miss 断言不存在,
        // 免 BTree travel 直接回空 (无假阴性: 见 index_bloom 模块头).
        if let (Some(l), Some(h)) = (&lo_enc, &hi_enc)
            && l == h
            && !self.bloom_may_contain(db, table, iid, l)
        {
            self.bloom_skip_count += 1;
            return Ok(());
        }

        let root = self
            .open_table(db, table)
            .await?
            .ok_or_else(|| RegistryError::TableNotFound(db.to_string(), table.to_string()))?;
        let prefix = ks::index_prefix(iid);
        let start = match &lo_enc {
            Some(l) => ks::index_value_prefix(iid, l),
            None => prefix.clone(),
        };
        let mut n = 0usize;
        self.table_scan_range_engine(db, table, root, &start, &prefix, &mut |k, _v| {
            // 上界: enc_val 段与 hi_enc 比较 (memcmp 保序; 等值含界)
            if let Some(hi) = &hi_enc {
                match ks::split_index_val(&k[5..]) {
                    Some((ev, _)) if ev <= hi.as_slice() => {}
                    _ => return ControlFlow::Break(()),
                }
            }
            on_entry(k);
            n += 1;
            if limit > 0 && n >= limit {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        })
        .await
    }
}
