// shard 命令执行子模块：schema_rows。
use crate::manager::block_on_io;
use crate::vector_index::IndexError;
use std::ops::ControlFlow;
use storage::StorageEngine;

/// ⭐ X2: 数据面 schema 分发 — decode 校验后落 `[$]` 行 + 常驻镜像 (幂等).
/// 表由 exec 前置的惰性建表保证存在.
pub(crate) fn exec_set_schema(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    bytes: &[u8],
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    match storage::schema::TableSchema::decode(bytes) {
        Ok(schema) => match block_on_io(e.set_schema(db, table, &schema)) {
            Ok(()) => BatchResult::PutOk,
            Err(err) => BatchResult::Error(err.to_string()),
        },
        Err(err) => BatchResult::Error(format!("bad schema bytes: {err}")),
    }
}

/// ⭐ X2: 读表 schema 字节 (worker 缓存 miss 拉取; None = 纯 KV 表).
pub(crate) fn exec_get_schema(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    match block_on_io(e.get_schema(db, table)) {
        Ok(s) => BatchResult::GetValue(s.map(|s| s.encode())),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ Q5: RowPut — shard 端引擎内部维护 row 行 + 索引行 (同 shard 原子).
pub(crate) fn exec_row_put(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    pk: &[u8],
    values: &[storage::row::ColValue],
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    match block_on_io(e.row_put(db, table, pk, values)) {
        Ok(()) => BatchResult::PutOk,
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// shard 内原子地检查主键不存在并写入。
pub(crate) fn exec_row_insert(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    pk: &[u8],
    values: &[storage::row::ColValue],
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    match block_on_io(e.row_get(db, table, pk)) {
        Ok(None) => exec_row_put(e, db, table, pk, values),
        Ok(Some(_)) => BatchResult::Error("duplicate primary key".into()),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ Phase Scan: 列出表内 String 类型 user keys (BTree 有序, 跨 leaf 游标).
///
/// 行为契约:
/// - 只走 `[S][varint klen][user_key]` 前缀 (KEYSPACE::KIND_STRING), 不跨
///   H/L/T/Z 复合结构 (与 HKEYS/SMEMBERS/LRANGE/ZRANGE 互不重叠).
/// - `prefix` 为空 = 全表 string key; 非空 = user_key 字节序以此开头 (BTree
///   物理 key 含 `[S][klen]` 公共前缀, 同长度 user_key 共享, 跨长度通过
///   `split_string` 解析后再回退到 bytewise 前缀比较).
/// - `with_values = true` 时按 user_key 逐个 `table_get_typed` 拉 stored value
///   (含 type tag; 未知 key 返回 `None`, 与 HSet/HGetAll 的 (None) 区分).
/// - `limit > 0` 时在 callback 内 `Break` 早停.
///
/// ⭐ Phase Scan: 列出表内 String 类型 user keys (BTree 有序, 跨 leaf 游标).
///
/// 行为契约:
/// - 只走 `[S][varint klen][user_key]` 前缀 (KEYSPACE::KIND_STRING), 不跨
///   H/L/T/Z 复合结构 (与 HKEYS/SMEMBERS/LRANGE/ZRANGE 互不重叠).
/// - 范围闭开 `[start, end)` (BTree 字节序): start 空 = 从头; end 空 = 到尾.
/// - `prefix` 为空 = 不做前缀过滤; 非空 = user_key 必须以此前缀开头
///   (BTree 物理 key 共享 `[S][klen]` 前缀, 跨长度由 `split_string` 剥出后回退
///   到 user_key 字节序 starts_with 检查).
/// - `with_values = true` 时按 user_key 逐个 `table_get` 拉 stored value
///   (含 type tag; 未知 key 返回 `None`, 与 HSet/HGetAll 的 (None) 区分).
/// - `limit > 0` 时在 callback 内 `Break` 早停.
///
/// **实现权衡**: 范围 / 前缀 / limit 都在 callback 内做 post-filter — BTree
/// 不知道 user 提供的 `start` 对应的 varint klen 是什么, 物理 start 难拼; 用
/// callback 过滤换来正确性. 几十到几百条规模下 cost 忽略; 大规模时可在
/// `exec_scan_keys` 顶部按 `start` 长度构造物理 start, 跳到对应 leaf 起点.
// 参数列表刻意与 ScanKeys 命令形状一一对应 (db/table/范围/前缀/limit/callback),
// 打包成 struct 只会把同一组字段换个地方放, 不减理解成本.
#[allow(clippy::too_many_arguments)]
pub(crate) fn exec_scan_keys(
    e: &mut StorageEngine,
    db: &str,
    table: &str,
    start: &[u8],
    end: &[u8],
    prefix: &[u8],
    limit: u32,
    with_values: bool,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    // 1. open_table 找不到 → 空集 (与 table_get_typed 一致: 表不存在视为无 key).
    let root = match block_on_io(e.open_table(db, table)) {
        Ok(Some(v)) => v,
        Ok(None) => {
            return if with_values {
                BatchResult::KeysWithValues(Vec::new())
            } else {
                BatchResult::Keys(Vec::new())
            };
        }
        Err(err) => return BatchResult::Error(err.to_string()),
    };

    // 2. 物理扫描前缀 = `[KIND_STRING]`. 跨 leaf 游标由 btree_scan 处理.
    //    范围 / 前缀 / limit 都在 callback 里做 post-filter (BTree 不知道 user
    //    start 的 varint klen 是什么, 物理 start 难拼; 用 callback 过滤换来
    //    正确性 — 几十到几百条规模下 cost 忽略).
    let scan_prefix = [storage::keyspace::KIND_STRING];
    let mut keys: Vec<Vec<u8>> = Vec::new();
    let scan_result = block_on_io(e.table_scan_prefix_engine(
        db,
        table,
        root,
        &scan_prefix,
        &mut |pkey, _stored| {
            // 物理 = [S][varint klen][user_key], 剥前缀拿 user_key.
            let Some(uk) = storage::keyspace::split_string(pkey) else {
                return ControlFlow::Continue(());
            };
            // 范围闭开 [start, end):
            // - start 空: 不做下界过滤; 非空: uk < start → 跳过.
            // - end 空: 不做上界; 非空: uk >= end → 停 (BTree 后面可能还有更小的,
            //   但本表 BTree 序保证 uk 之后只会 >= 当前 uk, 故安全 break).
            if !start.is_empty() && uk < start {
                return ControlFlow::Continue(());
            }
            if !end.is_empty() && uk >= end {
                return ControlFlow::Break(());
            }
            // 前缀过滤 (post-filter).
            if !prefix.is_empty() && !uk.starts_with(prefix) {
                return ControlFlow::Continue(());
            }
            if limit > 0 && keys.len() >= limit as usize {
                return ControlFlow::Break(());
            }
            keys.push(uk.to_vec());
            ControlFlow::Continue(())
        },
    ));
    if let Err(err) = scan_result {
        return BatchResult::Error(err.to_string());
    }

    if !with_values {
        return BatchResult::Keys(keys);
    }

    // 3. 逐 key 拉 stored value (含 type tag, 长度可能 0, 调用方按 tag 解释).
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(keys.len());
    for k in &keys {
        match block_on_io(e.table_get(db, table, k)) {
            Ok(Some(v)) => out.push((k.clone(), v)),
            Ok(None) => out.push((k.clone(), Vec::new())), // 与"扫到但被并发删"区分
            Err(err) => return BatchResult::Error(err.to_string()),
        }
    }
    BatchResult::KeysWithValues(out)
}

/// ⭐ Q5: IndexScan — shard 内闭环 "本地索引扫 → 本地回表" (禁止两跳).
#[allow(clippy::too_many_arguments)]
pub(crate) fn exec_index_scan(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    iid: u32,
    lo: Option<&storage::row::ColValue>,
    hi: Option<&storage::row::ColValue>,
    limit: u32,
    with_rows: bool,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    match block_on_io(e.index_scan_entries_local(db, table, iid, lo, hi, limit as usize, with_rows))
    {
        Ok(rows) => BatchResult::Rows(rows),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ 事务 v1 (F61): COMMIT 原子批 — 先验后写.
///
/// 1. 全部 op 的表 ensure_table (惰性建表)
/// 2. segment 表事务走暂存式 `apply_segment_txn` (WAL v2 + TxnCommit 先落盘,
///    验证/唯一约束在该路径内基于暂存视图完成)
/// 3. 无法暂存的操作在写盘前拒绝，不使用非原子 fallback。
pub(crate) fn exec_txn_apply(
    e: &mut StorageEngine,
    ops: Vec<crate::request::BatchOp>,
    read_set: Vec<crate::request::ReadCheck>,
) -> crate::request::BatchResult {
    use crate::request::{BatchOp, BatchResult};
    // --- ⭐ v2 (F62): OCC 读集验证 (SERIALIZABLE) — 重读比对指纹,
    // 变了整批拒 (shard 单线程: 验证+应用之间零并发窗口) ---
    for rc in &read_set {
        // 表已删/不存在 → 当作行不存在 (读时若存在则必冲突)
        let cur = block_on_io(e.row_get(&rc.db, &rc.table, &rc.pk)).unwrap_or_default();
        let cur_fp = cur.as_deref().map(storage::wal::crc32);
        if cur_fp != rc.fp {
            return BatchResult::Error(
                "serialization failure: concurrent update detected (retry transaction)".into(),
            );
        }
    }
    // --- ⭐ Phase 2/3: segment-format tables use staged transactional apply
    // (WAL v2 + TxnCommit barrier before publishing handle/index updates) ---
    let stage_ops: Option<Vec<storage::segment_txn::TxnWriteOp>> = ops
        .iter()
        .map(|op| match op {
            BatchOp::Put {
                db,
                table,
                key,
                val,
            } => Some(storage::segment_txn::TxnWriteOp::Put {
                db: db.to_string(),
                table: table.to_string(),
                key: key.clone(),
                value: val.clone(),
            }),
            BatchOp::Delete { db, table, key } => Some(storage::segment_txn::TxnWriteOp::Delete {
                db: db.to_string(),
                table: table.to_string(),
                key: key.clone(),
            }),
            BatchOp::RowPut {
                db,
                table,
                pk,
                values,
            } => Some(storage::segment_txn::TxnWriteOp::RowPut {
                db: db.to_string(),
                table: table.to_string(),
                pk: pk.clone(),
                values: values.clone(),
            }),
            BatchOp::RowInsert {
                db,
                table,
                pk,
                values,
            } => Some(storage::segment_txn::TxnWriteOp::RowInsert {
                db: db.to_string(),
                table: table.to_string(),
                pk: pk.clone(),
                values: values.clone(),
            }),
            BatchOp::RowDelete { db, table, pk } => {
                Some(storage::segment_txn::TxnWriteOp::RowDelete {
                    db: db.to_string(),
                    table: table.to_string(),
                    pk: pk.clone(),
                })
            }
            BatchOp::RowUpdate {
                db,
                table,
                pk,
                sets,
            } => Some(storage::segment_txn::TxnWriteOp::RowUpdate {
                db: db.to_string(),
                table: table.to_string(),
                pk: pk.clone(),
                sets: sets.clone(),
            }),
            BatchOp::RowUnset {
                db,
                table,
                pk,
                cols,
            } => Some(storage::segment_txn::TxnWriteOp::RowUnset {
                db: db.to_string(),
                table: table.to_string(),
                pk: pk.clone(),
                cols: cols.clone(),
            }),
            BatchOp::RowSetNx {
                db,
                table,
                pk,
                col,
                val,
            } => Some(storage::segment_txn::TxnWriteOp::RowSetNx {
                db: db.to_string(),
                table: table.to_string(),
                pk: pk.clone(),
                col: *col,
                val: val.clone(),
            }),
            BatchOp::RowPatchUpsert {
                db,
                table,
                pk,
                sets,
                insert_values,
            } => Some(storage::segment_txn::TxnWriteOp::RowPatchUpsert {
                db: db.to_string(),
                table: table.to_string(),
                pk: pk.clone(),
                sets: sets.clone(),
                insert_values: insert_values.clone(),
            }),
            BatchOp::RowIncr {
                db,
                table,
                pk,
                col,
                delta,
            } => Some(storage::segment_txn::TxnWriteOp::RowIncr {
                db: db.to_string(),
                table: table.to_string(),
                pk: pk.clone(),
                col: *col,
                delta: *delta,
            }),
            _ => None,
        })
        .collect();
    let Some(stage_ops) = stage_ops else {
        return BatchResult::Error(
            "transaction contains operations that cannot be staged atomically".into(),
        );
    };
    // --- 先确保所有涉及表存在 (惰性建表) ---
    for op in &ops {
        let (db, table, _) = op.locator();
        if let Err(err) = block_on_io(e.ensure_table(db, table)) {
            return BatchResult::Error(err.to_string());
        }
    }
    match block_on_io(e.apply_segment_txn(&stage_ops)) {
        Ok(Some(n)) => BatchResult::TxnApplied(n),
        Ok(None) => BatchResult::Error("table does not support staged atomic transactions".into()),
        Err(err) => BatchResult::Error(format!("txn apply failed: {err}")),
    }
}

pub(crate) fn vector_error(error: IndexError) -> crate::request::BatchResult {
    match error {
        IndexError::Stale {
            start_epoch,
            end_epoch,
        } => crate::request::BatchResult::Stale {
            start_epoch,
            end_epoch,
        },
        IndexError::MetricMismatch { .. } => {
            crate::request::BatchResult::Error("ERR_VECTOR_MISMATCH".into())
        }
        other => crate::request::BatchResult::Error(other.to_string()),
    }
}
