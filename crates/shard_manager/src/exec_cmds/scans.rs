// shard 命令执行子模块：scans。
use crate::manager::block_on_io;

/// ⭐ S2: 全表扫 (广播 op; `[S]` 前缀收 TAG_ROW 行).
pub(crate) fn exec_table_scan(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    limit: u32,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    let mut out = Vec::new();
    match block_on_io(e.table_scan_rows_local(db, table, limit as usize, &mut out)) {
        Ok(()) => BatchResult::Rows(out),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ F67 (JOIN): 带谓词+投影下推的全表扫 → ProjRows.
#[allow(clippy::too_many_arguments)]
pub(crate) fn exec_scan_filtered(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    preds: &[crate::request::ScanPred],
    proj: &[u16],
    index_hint: Option<&storage::sql_rows::IndexHint>,
    key_set_hint: Option<&storage::sql_rows::KeySetHint>,
    limit: u32,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    let mut out = Vec::new();
    match block_on_io(e.table_scan_filtered_local(
        db,
        table,
        preds,
        proj,
        index_hint,
        key_set_hint,
        limit as usize,
        &mut out,
    )) {
        Ok(()) => BatchResult::ProjRows(out),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ 修复 (2026-08): DML phase1 范围扫 → 返回完整 Rows (含 pk/row_bytes).
#[allow(clippy::too_many_arguments)]
pub(crate) fn exec_scan_filtered_rows(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    index_hint: Option<&storage::sql_rows::IndexHint>,
    limit: u32,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    let mut out: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> = Vec::new();
    match block_on_io(e.table_scan_filtered_rows_local(
        db,
        table,
        index_hint,
        limit as usize,
        &mut out,
    )) {
        Ok(()) => BatchResult::Rows(out),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ MSETNX 分片: 本组全部 key 不存在才写. 返回 1=写入, 0=有 key 已存在.
/// (跨 shard 非原子: 别组可能已写 — 已记为 gap.)
/// 使用 table_exists (零 value 物化) 代替 table_get.
pub(crate) fn exec_multiputnx(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    pairs: &[(Vec<u8>, Vec<u8>)],
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    for (k, _) in pairs {
        match block_on_io(e.table_exists(db, table, k)) {
            Ok(true) => return BatchResult::Integer(0),
            Ok(false) => {}
            Err(err) => return BatchResult::Error(err.to_string()),
        }
    }
    match block_on_io(e.table_put_many(db, table, pairs)) {
        Ok(_) => BatchResult::Integer(1),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}
