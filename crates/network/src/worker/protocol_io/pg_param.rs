// PG 预处理语句参数 OID 推断（从 protocol_io.rs 拆出）。
use super::super::*;

/// ⭐ PG 兼容 (扩展协议): 推断预处理语句参数类型 OID.
/// 客户端 Parse 未声明参数类型时, 真实 PG 依据 SQL 上下文推断 (如 INSERT 的
/// 目标列类型). 这里基于 worker 本地 schema 缓存对 INSERT 的参数做同样推断,
/// 避免 pgx 等客户端因参数 OID 默认 text(25) 而无法编码 int/bool 等值报错.
///
/// 返回 `(oids, needs_schema)`:
/// - `oids`: 推断出的参数 OID (0 = 未推断, Describe 按 text 报告)
/// - `needs_schema`: INSERT 且目标表 schema 未入 worker 缓存 → 需要 Parse 挂起,
///   经 GetSchemaOp 拉回 schema 后重推, 否则 pgx 对 bool/int 参数无法编码.
pub(crate) fn infer_param_oids(
    conn: &ConnState,
    stmt: &crate::protocol::sql::SqlStmt,
    params: u16,
) -> (Vec<u32>, Option<String>) {
    use crate::protocol::pg::type_oid;
    use crate::protocol::sql::SqlStmt;
    use crate::protocol::sql::SqlValue;
    use storage::schema::ColType;

    let mut oids = vec![0u32; params as usize];
    // ⭐ LIMIT/OFFSET 参数恒为整数 (int8=20), 与 schema 无关 → 先推断 (即使 schema miss)
    let (lim_p, off_p) = match stmt {
        SqlStmt::Select {
            limit_param,
            offset_param,
            ..
        }
        | SqlStmt::SystemQuery {
            limit_param,
            offset_param,
            ..
        }
        | SqlStmt::SelectJoin {
            limit_param,
            offset_param,
            ..
        } => (*limit_param, *offset_param),
        _ => (None, None),
    };
    for pidx in [lim_p, off_p].into_iter().flatten() {
        let idx = pidx as usize;
        if idx < oids.len() {
            oids[idx] = 20; // int8
        }
    }
    // ⭐ 推断 (仅对 NexusDB 支持二进制解码的类型; 其它保持 0 → text)
    let oid_of = |ty: ColType| -> u32 {
        match ty {
            ColType::I64
            | ColType::F64
            | ColType::Bool
            | ColType::Str
            | ColType::Bytes
            | ColType::Date
            | ColType::Time
            | ColType::Timestamp => type_oid(ty),
            _ => 0,
        }
    };

    // 提取目标表名 + schema; miss → 标记需拉取 (Parse 挂起续跑)
    let target_table: Option<String> = match stmt {
        SqlStmt::Insert { table, .. } => Some(table.clone()),
        SqlStmt::Select { table, .. } => Some(table.clone()),
        SqlStmt::SystemQuery { table, .. } => Some(table.clone()),
        SqlStmt::SelectJoin { from, .. } => Some(from.table.clone()),
        _ => None,
    };
    let Some(table) = target_table else {
        return (oids, None);
    };
    let key = (conn.current_db.as_ref().to_string(), table.clone());
    let Some(schema) = conn.sql_cache.borrow().schemas.get(&key).cloned() else {
        // ⭐ portal: 目标表 schema 未入 worker 缓存 → 标记需拉取 (Parse 挂起)
        return (oids, Some(table.clone()));
    };

    // 1) INSERT: 按 VALUES 位置 → 目标列推断
    if let SqlStmt::Insert { cols, rows, .. } = stmt {
        let col_pos: Vec<Option<usize>> = if cols.is_empty() {
            let n = schema.columns.len();
            let auto_rowid =
                super::super::sql_eval::is_auto_pk(&schema).then_some(schema.pk_col as usize);
            let hidden = |i: usize| auto_rowid == Some(i) || schema.dropped.contains(&(i as u16));
            (0..n).filter(|&i| !hidden(i)).map(Some).collect()
        } else {
            cols.iter()
                .map(|c| schema.col_by_name(c).map(|i| i as usize))
                .collect()
        };
        for row in rows {
            for (j, val) in row.iter().enumerate() {
                if let SqlValue::Param(idx) = val {
                    let idx = *idx as usize;
                    if idx >= oids.len() {
                        continue;
                    }
                    if let Some(Some(col)) = col_pos.get(j)
                        && let Some(col_def) = schema.columns.get(*col)
                    {
                        oids[idx] = oid_of(col_def.ty);
                    }
                }
            }
        }
    }

    // 2) SELECT/SystemQuery: 遍历 WHERE 谓词, 对 `col <op> $param` / IN 集参数推断
    let conds: Option<&crate::protocol::sql::Pred<crate::protocol::sql::Cond>> = match stmt {
        SqlStmt::Select { conds, .. } => Some(conds),
        SqlStmt::SystemQuery { conds, .. } => Some(conds),
        _ => None,
    };
    if let Some(conds) = conds {
        for leaf in conds.leaves() {
            let col = &leaf.col;
            if let Some(col_idx) = schema.col_by_name(col)
                && let Some(col_def) = schema.columns.get(col_idx as usize)
            {
                let oid = oid_of(col_def.ty);
                if let SqlValue::Param(idx) = &leaf.val {
                    let idx = *idx as usize;
                    if idx < oids.len() {
                        oids[idx] = oid;
                    }
                }
                for v in &leaf.set {
                    if let SqlValue::Param(idx) = v {
                        let idx = *idx as usize;
                        if idx < oids.len() {
                            oids[idx] = oid;
                        }
                    }
                }
            }
        }
    }

    (oids, None)
}
