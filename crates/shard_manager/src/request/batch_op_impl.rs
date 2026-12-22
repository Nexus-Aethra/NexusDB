// BatchOp 路由 key 提取方法（从 request.rs 拆出）。
use std::borrow::Cow;

use super::BatchOp;

impl BatchOp {
    /// ⭐ T1: (db, table, 路由 key) 单源提取 — 路由 hash 与 shard 端惰性建表共用.
    /// Multi op 按第一个 key (worker 已预分组, 批内同 shard 同表).
    pub fn locator(&self) -> (&str, &str, Cow<'_, [u8]>) {
        use BatchOp::*;
        match self {
            Put { db, table, key, .. }
            | Get { db, table, key }
            | Delete { db, table, key }
            | Incr { db, table, key, .. }
            | IncrFloat { db, table, key, .. }
            | Append { db, table, key, .. }
            | SetNx { db, table, key, .. }
            | GetDel { db, table, key }
            | GetSet { db, table, key, .. }
            | SetRange { db, table, key, .. }
            | HSet { db, table, key, .. }
            | HSetNx { db, table, key, .. }
            | HGet { db, table, key, .. }
            | HMGet { db, table, key, .. }
            | HDel { db, table, key, .. }
            | HLen { db, table, key }
            | HGetAll { db, table, key }
            | HIncrBy { db, table, key, .. }
            | HIncrByFloat { db, table, key, .. }
            | SAdd { db, table, key, .. }
            | SRem { db, table, key, .. }
            | SIsMember { db, table, key, .. }
            | SCard { db, table, key }
            | SMembers { db, table, key }
            | SPop { db, table, key }
            | SRandMember { db, table, key }
            | LPush { db, table, key, .. }
            | LPop { db, table, key, .. }
            | LLen { db, table, key }
            | LRange { db, table, key, .. }
            | LIndex { db, table, key, .. }
            | LSet { db, table, key, .. }
            | ZAdd { db, table, key, .. }
            | ZRem { db, table, key, .. }
            | ZScore { db, table, key, .. }
            | ZCard { db, table, key }
            | ZIncrBy { db, table, key, .. }
            | ZRange { db, table, key, .. }
            | ZRangeByScore { db, table, key, .. }
            | ZRank { db, table, key, .. }
            | ZCount { db, table, key, .. }
            | ZMScore { db, table, key, .. }
            | ZPop { db, table, key, .. }
            | SMisMember { db, table, key, .. }
            | SPopN { db, table, key, .. }
            | SRandCount { db, table, key, .. }
            | HRandField { db, table, key, .. }
            | LRem { db, table, key, .. }
            | LTrim { db, table, key, .. }
            | LPos { db, table, key, .. }
            | LInsert { db, table, key, .. }
            | SetBit { db, table, key, .. } => {
                (db.as_ref(), table.as_ref(), Cow::Borrowed(key.as_slice()))
            }
            // ⭐ Q5: row op 以 PK 为路由 key (索引行与 row co-location 的根基);
            // IndexScan 是广播 op 不走 locator 路由, 兜底返回空 key.
            RowPut { db, table, pk, .. }
            | RowInsert { db, table, pk, .. }
            | RowGet { db, table, pk }
            | RowDelete { db, table, pk }
            | RowUpdate { db, table, pk, .. }
            | RowUnset { db, table, pk, .. }
            | RowSetNx { db, table, pk, .. }
            | RowPatchUpsert { db, table, pk, .. }
            | RowIncr { db, table, pk, .. } => {
                (db.as_ref(), table.as_ref(), Cow::Borrowed(pk.as_slice()))
            }
            PutVec {
                db,
                table,
                scope,
                key,
                ..
            }
            | GetVec {
                db,
                table,
                scope,
                key,
                ..
            }
            | DeleteVec {
                db,
                table,
                scope,
                key,
                ..
            } => {
                let mut route = Vec::with_capacity(4 + scope.len() + 1 + key.len());
                route.extend_from_slice(b"vec:");
                route.extend_from_slice(scope.as_bytes());
                route.push(b':');
                route.extend_from_slice(key);
                (db.as_ref(), table.as_ref(), Cow::Owned(route))
            }
            IndexScan { db, table, .. }
            | DropTableOp { db, table }
            | TableScan { db, table, .. } => (db.as_ref(), table.as_ref(), Cow::Borrowed(&[])),
            VecSearch {
                db, table, prefix, ..
            } => (
                db.as_ref(),
                table.as_ref(),
                Cow::Borrowed(prefix.as_slice()),
            ),
            // ⭐ F67 (JOIN): 广播 op, 不走 locator 路由 (兵底空 key)
            ScanFiltered { db, table, .. } => (db.as_ref(), table.as_ref(), Cow::Borrowed(&[])),
            // ⭐ DML phase1 范围扫 (2026-08): 广播 op, 不走 locator 路由
            ScanFilteredRows { db, table, .. } => (db.as_ref(), table.as_ref(), Cow::Borrowed(&[])),
            // ⭐ M3-2: 行数估计广播 op, 不走路由 (空 key)
            EstimateRowCount { db, table } => (db.as_ref(), table.as_ref(), Cow::Borrowed(&[])),
            // ⭐ 推理地基 P1: 代际查询是广播 op, 不走路由
            CommitEpoch => ("", "", Cow::Borrowed(&[])),
            // ⭐ M3-4: distinct 估计广播 op, 不走路由
            EstimateDistinct { db, table, .. } => (db.as_ref(), table.as_ref(), Cow::Borrowed(&[])),
            // ⭐ M3-5: min/max 估计广播 op, 不走路由
            EstimateRanges { db, table, .. } => (db.as_ref(), table.as_ref(), Cow::Borrowed(&[])),
            // ⭐ Phase Scan: 广播 op, 不走路由 (与 IndexScan 同模式)
            ScanKeys { db, table, .. } => (db.as_ref(), table.as_ref(), Cow::Borrowed(&[])),
            // ⭐ 事务批: 取第一个 op 的 locator (组内同 shard, 仅兼容用;
            // ensure_table 在 shard 端逐 op 处理)
            TxnApply { ops, .. } => {
                ops.first()
                    .map(|o| o.locator())
                    .unwrap_or(("", "", Cow::Borrowed(&[])))
            }
            // ⭐ F65: 占坑 op 按 enc_val 路由到 email-shard (与 pk 路由独立)
            ReserveUnique {
                db, table, enc_val, ..
            }
            | StealUnique {
                db, table, enc_val, ..
            }
            | ConfirmUnique {
                db, table, enc_val, ..
            }
            | ReleaseUnique {
                db, table, enc_val, ..
            } => (
                db.as_ref(),
                table.as_ref(),
                Cow::Borrowed(enc_val.as_slice()),
            ),
            // ⭐ F66: catalog dump 任意单 shard (空 key 路由)
            CatalogDump { db } => (db.as_ref(), "", Cow::Borrowed(&[])),
            SegmentStats { db } => (db.as_deref().unwrap_or(""), "", Cow::Borrowed(&[])),
            SetSchemaOp { db, table, .. } | GetSchemaOp { db, table } => {
                (db.as_ref(), table.as_ref(), Cow::Borrowed(&[]))
            }
            MultiGet { db, table, keys } => (
                db.as_ref(),
                table.as_ref(),
                Cow::Borrowed(keys.first().map(|k| k.as_slice()).unwrap_or(&[])),
            ),
            MultiPut { db, table, pairs } | MultiPutNx { db, table, pairs } => (
                db.as_ref(),
                table.as_ref(),
                Cow::Borrowed(pairs.first().map(|p| p.0.as_slice()).unwrap_or(&[])),
            ),
        }
    }

    /// ⭐ T2 (分表): 单 key op 的 (table, key) 可变访问 — worker 冒号前缀
    /// 选表在 push 前就地重写. Multi op 返回 None (dispatch 已按 key 预分组).
    pub fn table_key_mut(&mut self) -> Option<(&mut std::sync::Arc<str>, &mut Vec<u8>)> {
        use BatchOp::*;
        match self {
            Put { table, key, .. }
            | Get { table, key, .. }
            | Delete { table, key, .. }
            | PutVec { table, key, .. }
            | GetVec { table, key, .. }
            | DeleteVec { table, key, .. }
            | Incr { table, key, .. }
            | IncrFloat { table, key, .. }
            | Append { table, key, .. }
            | SetNx { table, key, .. }
            | GetDel { table, key, .. }
            | GetSet { table, key, .. }
            | SetRange { table, key, .. }
            | HSet { table, key, .. }
            | HSetNx { table, key, .. }
            | HGet { table, key, .. }
            | HMGet { table, key, .. }
            | HDel { table, key, .. }
            | HLen { table, key, .. }
            | HGetAll { table, key, .. }
            | HIncrBy { table, key, .. }
            | HIncrByFloat { table, key, .. }
            | SAdd { table, key, .. }
            | SRem { table, key, .. }
            | SIsMember { table, key, .. }
            | SCard { table, key, .. }
            | SMembers { table, key, .. }
            | SPop { table, key, .. }
            | SRandMember { table, key, .. }
            | LPush { table, key, .. }
            | LPop { table, key, .. }
            | LLen { table, key, .. }
            | LRange { table, key, .. }
            | LIndex { table, key, .. }
            | LSet { table, key, .. }
            | ZAdd { table, key, .. }
            | ZRem { table, key, .. }
            | ZScore { table, key, .. }
            | ZCard { table, key, .. }
            | ZIncrBy { table, key, .. }
            | ZRange { table, key, .. }
            | ZRangeByScore { table, key, .. }
            | ZRank { table, key, .. }
            | ZCount { table, key, .. }
            | ZMScore { table, key, .. }
            | ZPop { table, key, .. }
            | SMisMember { table, key, .. }
            | SPopN { table, key, .. }
            | SRandCount { table, key, .. }
            | HRandField { table, key, .. }
            | LRem { table, key, .. }
            | LTrim { table, key, .. }
            | LPos { table, key, .. }
            | LInsert { table, key, .. }
            | SetBit { table, key, .. } => Some((table, key)),
            MultiGet { .. } | MultiPut { .. } | MultiPutNx { .. } => None,
            // ⭐ Q5: SQL row op 的 pk 是二进制主键, 不参与 RESP 冒号选表
            RowPut { .. }
            | RowInsert { .. }
            | RowGet { .. }
            | RowDelete { .. }
            | RowUpdate { .. }
            | RowUnset { .. }
            | RowSetNx { .. }
            | RowPatchUpsert { .. }
            | RowIncr { .. }
            | IndexScan { .. }
            | DropTableOp { .. }
            | TableScan { .. } => None,
            ScanFiltered { .. } => None,
            ScanFilteredRows { .. } => None,
            VecSearch { .. } => None,
            // ⭐ M3-2: 行数估计无 key (不参与 RESP 冒号选表)
            EstimateRowCount { .. } => None,
            // ⭐ 推理地基 P1: 代际查询无 key
            CommitEpoch => None,
            // ⭐ M3-4: distinct 估计无 key
            EstimateDistinct { .. } => None,
            // ⭐ M3-5: min/max 估计无 key
            EstimateRanges { .. } => None,
            // ⭐ Phase Scan: 列表/前缀扫描, 无单 key (整表广播)
            ScanKeys { .. } => None,
            // ⭐ X2: schema op 无 key
            SetSchemaOp { .. } | GetSchemaOp { .. } => None,
            TxnApply { .. } => None,
            ReserveUnique { .. }
            | StealUnique { .. }
            | ConfirmUnique { .. }
            | ReleaseUnique { .. } => None,
            CatalogDump { .. } | SegmentStats { .. } => None,
        }
    }
}
