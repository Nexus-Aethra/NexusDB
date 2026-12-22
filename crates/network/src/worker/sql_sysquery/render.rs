//! 系统表虚拟表通用渲染 (过滤/排序/投影/EXISTS/SHOW).

use super::super::*;
use super::spec::{SysQuerySpec, sbytes};

/// ⭐ F66: 用合成列名+行跑完成点 (过滤/投影/排序/截断) → 三门面渲染.
/// 虚拟列均为 Str; 行值用 ColValue::Bytes (NULL 用 ColValue::Null).
pub(crate) fn sysq_finish(
    proto: ProtocolKind,
    binary: bool,
    spec: &SysQuerySpec,
    all_cols: &[&str],
    mut rows: Vec<Vec<ColValue>>,
) -> Vec<u8> {
    // 合成 schema (全 Str) 用于 WHERE 过滤 + 投影 + 排序列定位
    let schema = TableSchema {
        version: 1,
        columns: all_cols
            .iter()
            .map(|n| storage::schema::Column {
                name: n.to_string(),
                ty: ColType::Str,
                nullable: true,
                default: None,
            })
            .collect(),
        pk_col: 0,
        indexes: Vec::new(),
        dropped: Vec::new(),
        next_iid: 0,
        version_ncols: Vec::new(),
        fks: Vec::new(),
        resp_row_adapter: Default::default(),
    };
    // WHERE 残余过滤 (递归 eval; `__` 前缀的内部标记叶子如 __table__ 视为真,
    // 已在生成器里处理; 未知真实列的条件 → 不匹配则滤掉)
    rows.retain(|r| eval_pred_sysq(&schema, r, &spec.conds));
    // ORDER BY (按输出列字典序; 未知列忽略)
    for (name, desc) in spec.order.iter().rev() {
        if let Some(ci) = all_cols.iter().position(|c| c.eq_ignore_ascii_case(name)) {
            rows.sort_by(|a, b| {
                let o = sysq_cmp(&a[ci], &b[ci]);
                if *desc { o.reverse() } else { o }
            });
        }
    }
    // OFFSET / LIMIT
    let start = (spec.offset.unwrap_or(0) as usize).min(rows.len());
    let end = match spec.limit {
        Some(l) => (start + l as usize).min(rows.len()),
        None => rows.len(),
    };
    let rows = &rows[start..end];
    // 投影: cols 空 = 全列; 否则按名选 (未知列 → 全 NULL 列).
    // `information_schema.schemata` 的 page_size 是 additive 显式列: SELECT *
    // 继续返回原有三列, 但 WHERE/ORDER BY 仍可访问完整四列 schema.
    let wildcard_cols: &[&str] = if spec.catalog == "information_schema" && spec.table == "schemata"
    {
        &["catalog_name", "schema_name", "default_character_set_name"]
    } else {
        all_cols
    };
    if spec.cols.is_empty() {
        let cols: Vec<(&str, ColType)> = wildcard_cols.iter().map(|c| (*c, ColType::Str)).collect();
        if wildcard_cols.len() == all_cols.len() {
            sql_rows_bytes(proto, binary, &cols, rows)
        } else {
            let idxs: Vec<usize> = wildcard_cols
                .iter()
                .map(|name| {
                    all_cols
                        .iter()
                        .position(|col| col.eq_ignore_ascii_case(name))
                        .expect("wildcard column must exist in full schema")
                })
                .collect();
            let projected: Vec<Vec<ColValue>> = rows
                .iter()
                .map(|row| idxs.iter().map(|&idx| row[idx].clone()).collect())
                .collect();
            sql_rows_bytes(proto, binary, &cols, &projected)
        }
    } else {
        let idxs: Vec<Option<usize>> = spec
            .cols
            .iter()
            .map(|c| all_cols.iter().position(|a| a.eq_ignore_ascii_case(c)))
            .collect();
        let cols: Vec<(&str, ColType)> = spec
            .cols
            .iter()
            .map(|c| (c.as_str(), ColType::Str))
            .collect();
        let proj: Vec<Vec<ColValue>> = rows
            .iter()
            .map(|r| {
                idxs.iter()
                    .map(|oi| oi.and_then(|i| r.get(i).cloned()).unwrap_or(ColValue::Null))
                    .collect()
            })
            .collect();
        sql_rows_bytes(proto, binary, &cols, &proj)
    }
}

/// ⭐ 2026-10-17 (审计 P2): 系统表虚拟列全 Str — ORDER BY 数值列
/// (如 ordinal_position) 按字典序会排出 "10" < "2". 双方均可解析为
/// 数值时按数值排序, 否则回退字节序.
fn sysq_cmp(a: &ColValue, b: &ColValue) -> std::cmp::Ordering {
    let num = |v: &ColValue| -> Option<f64> {
        match v {
            ColValue::Bytes(s) => std::str::from_utf8(s)
                .ok()
                .and_then(|t| t.trim().parse().ok()),
            ColValue::I64(x) => Some(*x as f64),
            ColValue::F64(x) => Some(*x),
            _ => None,
        }
    };
    match (num(a), num(b)) {
        (Some(x), Some(y)) => x.partial_cmp(&y).unwrap_or(std::cmp::Ordering::Equal),
        _ => cmp_colvalue(a, b),
    }
}

/// ⭐ F66: db 列表类虚拟表 (schemata / pg_namespace / pg_database / SHOW) — 零任务合成.
pub(crate) fn sysq_render_dblist(
    proto: ProtocolKind,
    binary: bool,
    spec: &SysQuerySpec,
    dbs: &[(String, u16)],
) -> Vec<u8> {
    let (all_cols, rows): (Vec<&str>, Vec<Vec<ColValue>>) =
        match (spec.catalog.as_str(), spec.table.as_str()) {
            ("information_schema", "schemata") => (
                vec![
                    "catalog_name",
                    "schema_name",
                    "default_character_set_name",
                    "page_size",
                ],
                dbs.iter()
                    .map(|(d, page_size)| {
                        vec![
                            sbytes("def"),
                            sbytes(d),
                            sbytes("utf8mb4"),
                            sbytes(&page_size.to_string()),
                        ]
                    })
                    .collect(),
            ),
            ("pg_catalog", "pg_namespace") => (
                vec!["nspname", "oid"],
                dbs.iter()
                    .enumerate()
                    .map(|(i, (d, _))| vec![sbytes(d), sbytes(&(i as u32 + 1).to_string())])
                    .collect(),
            ),
            // ⭐ PG 兼容: pg_database — migrator 建库探测 `WHERE datname=$1`
            ("pg_catalog", "pg_database") => (
                vec!["datname"],
                dbs.iter().map(|(d, _)| vec![sbytes(d)]).collect(),
            ),
            // ⭐ F66: SHOW DATABASES — 单列 "Database"
            ("__show__", "databases") => (
                vec!["Database"],
                dbs.iter().map(|(d, _)| vec![sbytes(d)]).collect(),
            ),
            // ⭐ F66: 其他 SHOW stub → 空
            ("__show__", "__empty__") => (vec![""], vec![]),
            _ => (vec![], vec![]),
        };
    if spec.exists {
        return sysq_exists(proto, binary, spec, &all_cols, rows);
    }
    sysq_finish(proto, binary, spec, &all_cols, rows)
}

/// ⭐ PG 兼容: SELECT EXISTS 判定 — 过滤后非空 → 单行布尔 t/f (OID bool,
/// pgx Scan(&bool) 可用). 复用 sysq_finish 的 WHERE 过滤语义 (eval_pred_sysq).
pub(crate) fn sysq_exists(
    proto: ProtocolKind,
    binary: bool,
    spec: &SysQuerySpec,
    all_cols: &[&str],
    rows: Vec<Vec<ColValue>>,
) -> Vec<u8> {
    let schema = TableSchema {
        version: 1,
        columns: all_cols
            .iter()
            .map(|n| storage::schema::Column {
                name: n.to_string(),
                ty: ColType::Str,
                nullable: true,
                default: None,
            })
            .collect(),
        pk_col: 0,
        indexes: Vec::new(),
        dropped: Vec::new(),
        next_iid: 0,
        version_ncols: Vec::new(),
        fks: Vec::new(),
        resp_row_adapter: Default::default(),
    };
    let mut rows = rows;
    rows.retain(|r| eval_pred_sysq(&schema, r, &spec.conds));
    let hit = !rows.is_empty();
    sql_rows_bytes(
        proto,
        binary,
        &[("?column?", ColType::Bool)],
        &[vec![ColValue::I64(if hit { 1 } else { 0 })]],
    )
}

/// Render `information_schema.segment_stats` / `SHOW SEGMENT STATS`.
pub(crate) fn sysq_render_segment_stats(
    proto: ProtocolKind,
    binary: bool,
    spec: &SysQuerySpec,
    rows: &[Vec<ColValue>],
) -> Vec<u8> {
    const COLS: &[&str] = &[
        "shard",
        "db",
        "segments",
        "committed_bytes",
        "records",
        "alive_handles",
        "tombstone_handles",
        "free_handles",
        "pending_tombstones",
        "clean",
    ];
    let rows = rows.to_vec();
    if spec.exists {
        return sysq_exists(proto, binary, spec, COLS, rows);
    }
    sysq_finish(proto, binary, spec, COLS, rows)
}
