// SQL 值评估子模块：encode。
use super::super::*;
use super::*;

/// ⭐ S4: SQL 错误 → per-proto 字节 (PG 带 SQLSTATE + ReadyForQuery;
/// ⭐ H3: HTTP 按消息映射 4xx/5xx JSON).
///
/// ⭐ 审计 P3-5/6: errno/SQLSTATE/status 由 `SqlErrorCode` 枚举映射 (穷尽
/// match), 遗留 String 错误经 `SqlError::classified` 单点适配.
pub(crate) fn sql_err_bytes(proto: ProtocolKind, msg: &str) -> Vec<u8> {
    sql_err_bytes_e(proto, &SqlError::classified(msg))
}

/// 结构化入口: 调用方已知错误码时用 (不经过字符串分类).
pub(crate) fn sql_err_bytes_e(proto: ProtocolKind, e: &SqlError) -> Vec<u8> {
    if proto == ProtocolKind::Http {
        crate::metrics::HTTP_ERRORS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        return crate::protocol::http::build_response(
            e.code.http_status(),
            &crate::protocol::http::error_body(&e.msg),
            crate::http_config::cors_origin(),
            true,
        );
    }
    if proto == ProtocolKind::Pg {
        let mut out = crate::protocol::pg::build_error(e.code.pg_sqlstate(), &e.msg);
        out.extend_from_slice(&crate::protocol::pg::build_ready());
        out
    } else {
        mysql_err_packet_e(e)
    }
}

/// ⭐ S4: DML OK → per-proto 字节 (PG: CommandComplete tag + ReadyForQuery;
/// ⭐ H3: HTTP {"affected": n}).
pub(crate) fn sql_ok_bytes(proto: ProtocolKind, affected: u64) -> Vec<u8> {
    if proto == ProtocolKind::Http {
        return crate::protocol::http::build_response(
            200,
            &serde_json::to_vec(&serde_json::json!({ "affected": affected })).unwrap_or_default(),
            crate::http_config::cors_origin(),
            true,
        );
    }
    if proto == ProtocolKind::Pg {
        let mut out = crate::protocol::pg::build_command_complete(&format!("OK {affected}"));
        out.extend_from_slice(&crate::protocol::pg::build_ready());
        out
    } else {
        crate::protocol::mysql::build_ok(1, affected)
    }
}

/// ⭐ S4: 结果集 → per-proto 字节 (PG 尾随 ReadyForQuery;
/// ⭐ H3: HTTP {"columns": [...], "rows": [[...]]}).
pub(crate) fn sql_rows_bytes(
    proto: ProtocolKind,
    binary: bool,
    cols: &[(&str, ColType)],
    rows: &[Vec<ColValue>],
) -> Vec<u8> {
    // ⭐ P2: COM_STMT_EXECUTE 的结果集必须用二进制协议行
    if binary && proto == ProtocolKind::Sql {
        return crate::protocol::mysql::build_binary_result_set(cols, rows);
    }
    if proto == ProtocolKind::Http {
        let columns: Vec<&str> = cols.iter().map(|(n, _)| *n).collect();
        let jrows: Vec<Vec<serde_json::Value>> = rows
            .iter()
            .map(|r| r.iter().map(col_to_json).collect())
            .collect();
        return crate::protocol::http::build_response(
            200,
            &serde_json::to_vec(&serde_json::json!({ "columns": columns, "rows": jrows }))
                .unwrap_or_default(),
            crate::http_config::cors_origin(),
            true,
        );
    }
    if proto == ProtocolKind::Pg {
        let mut out = crate::protocol::pg::build_result_set(cols, rows);
        out.extend_from_slice(&crate::protocol::pg::build_ready());
        out
    } else {
        crate::protocol::mysql::build_result_set(1, cols, rows)
    }
}

/// ⭐ H3: 列值 → JSON (Bytes 优先 UTF-8 字符串, 非法回退 base64 字符串).
pub(crate) fn col_to_json(v: &ColValue) -> serde_json::Value {
    match v {
        ColValue::Null => serde_json::Value::Null,
        ColValue::I64(x) => serde_json::json!(x),
        ColValue::F64(x) => serde_json::json!(x),
        ColValue::Bytes(b) => match std::str::from_utf8(b) {
            Ok(s) => serde_json::json!(s),
            Err(_) => serde_json::json!(crate::protocol::http::base64_encode(b)),
        },
        // ⭐ F81: Decimal → JSON 字符串 (保精度; JSON number 会丢精度)
        ColValue::Decimal(x, scale) => serde_json::json!(render_decimal(*x, *scale)),
    }
}

/// SELECT 结果渲染 (列定义/行值按投影序; per-proto 编码).
/// ⭐ F76: names 与 proj 同序; 某项 Some 时用作输出列名 (AS 别名), 否则用 schema 列名.
pub(crate) fn render_sql_rows(
    proto: ProtocolKind,
    binary: bool,
    schema: &TableSchema,
    proj: &[u16],
    names: &[Option<String>],
    rows: &[Vec<ColValue>],
) -> Vec<u8> {
    let cols: Vec<(&str, ColType)> = proj
        .iter()
        .enumerate()
        .map(|(k, &i)| {
            let c = &schema.columns[i as usize];
            let name = names
                .get(k)
                .and_then(|o| o.as_deref())
                .unwrap_or(c.name.as_str());
            (name, c.ty)
        })
        .collect();
    let proj_rows: Vec<Vec<ColValue>> = rows
        .iter()
        .map(|r| proj.iter().map(|&i| r[i as usize].clone()).collect())
        .collect();
    sql_rows_bytes(proto, binary, &cols, &proj_rows)
}

/// ⭐ O1: 覆盖索引值重建 — 索引条目的原值字节 → 列值 (与 keyspace 编码同源).
/// 数值 = 8B 保序编码; 字节串 = 原字节. 长度不符 → None (防御).
pub(crate) fn col_from_ordered_bytes(ty: ColType, raw: &[u8]) -> Option<ColValue> {
    match ty {
        ColType::I64 => raw
            .try_into()
            .ok()
            .map(|b| ColValue::I64(storage::keyspace::decode_idx(b))),
        // ⭐ F80: Bool/Date/Time/Timestamp 以 i64 承载 → 同 I64 保序解码
        ColType::Bool | ColType::Date | ColType::Time | ColType::Timestamp => raw
            .try_into()
            .ok()
            .map(|b| ColValue::I64(storage::keyspace::decode_idx(b))),
        ColType::F64 => raw
            .try_into()
            .ok()
            .map(|b| ColValue::F64(storage::keyspace::decode_f64_ordered(b))),
        ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid => {
            Some(ColValue::Bytes(raw.to_vec()))
        }
        // ⭐ F81: Decimal 覆盖索引值重建 (16B 保序 → i128; scale 从列类型)
        ColType::Decimal { scale, .. } => raw
            .try_into()
            .ok()
            .map(|b| ColValue::Decimal(storage::keyspace::decode_i128_ordered(b), scale)),
    }
}

/// ⭐ S1: DML phase1 完成 — 全条件过滤取 pk (rows 取走清空; 去重防跨 shard 幽灵重复).
pub(crate) fn collect_dml_pks(agg: &mut SqlSelectAgg) -> Result<Vec<Vec<u8>>, String> {
    let rows = std::mem::take(&mut agg.rows);
    let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
    let mut pks = Vec::new();
    for (_, pk, rb) in &rows {
        let values = storage::row::decode_row(&agg.schema, rb).map_err(|e| e.to_string())?;
        if eval_pred(&agg.schema, &values, &agg.conds) && seen.insert(pk.clone()) {
            pks.push(pk.clone());
        }
    }
    Ok(pks)
}

/// ⭐ S1: phase2 op 构造 (每 pk 一发, 按 pk 路由).
pub(crate) fn sql_dml_op(
    db: &std::sync::Arc<str>,
    table: &str,
    pk: Vec<u8>,
    action: &SqlDmlAction,
) -> BatchOp {
    match action {
        SqlDmlAction::Delete => BatchOp::RowDelete {
            db: db.clone(),
            table: std::sync::Arc::from(table),
            pk,
        },
        SqlDmlAction::Update(sets) => BatchOp::RowUpdate {
            db: db.clone(),
            table: std::sync::Arc::from(table),
            pk,
            sets: sets.clone(),
        },
    }
}

/// ⭐ S2: ORDER BY 比较 (多列; NULL 按 asc 排最后, desc 时相反 — PG 默认行为).
pub(crate) fn sql_order_cmp(
    a: &[ColValue],
    b: &[ColValue],
    order: &[(u16, bool)],
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    for &(col, desc) in order {
        let (av, bv) = (&a[col as usize], &b[col as usize]);
        let o = match (av, bv) {
            (ColValue::Null, ColValue::Null) => Ordering::Equal,
            (ColValue::Null, _) => Ordering::Greater,
            (_, ColValue::Null) => Ordering::Less,
            (ColValue::I64(x), ColValue::I64(y)) => x.cmp(y),
            (ColValue::F64(x), ColValue::F64(y)) => x.total_cmp(y),
            (ColValue::I64(x), ColValue::F64(y)) => (*x as f64).total_cmp(y),
            (ColValue::F64(x), ColValue::I64(y)) => x.total_cmp(&(*y as f64)),
            (ColValue::Bytes(x), ColValue::Bytes(y)) => x.cmp(y),
            // ⭐ F81: Decimal 同列同 scale → 定标整数比较
            (ColValue::Decimal(x, _), ColValue::Decimal(y, _)) => x.cmp(y),
            _ => Ordering::Equal, // 异型防御 (schema 同列不应发生)
        };
        let o = if desc { o.reverse() } else { o };
        if o != Ordering::Equal {
            return o;
        }
    }
    std::cmp::Ordering::Equal
}

/// ⭐ S2: COUNT(*) 单行结果集.
pub(crate) fn render_sql_count(proto: ProtocolKind, binary: bool, n: u64) -> Vec<u8> {
    sql_rows_bytes(
        proto,
        binary,
        &[("COUNT(*)", ColType::I64)],
        &[vec![ColValue::I64(n as i64)]],
    )
}
