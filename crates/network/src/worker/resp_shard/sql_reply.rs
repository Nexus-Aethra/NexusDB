// RESP→SQL 行适配回包辅助。
use super::super::*;

/// SQL 列值到 RESP bulk 的无损文本/字节表示。
/// Bytes/Str/Json 保持原字节；数值和时间沿 SQL 对外文本格式，UUID/DECIMAL
/// 也不会退化为内部二进制布局。
fn resp_sql_text_value(ty: ColType, value: &ColValue) -> Vec<u8> {
    match (ty, value) {
        (_, ColValue::Null) => Vec::new(),
        (ColType::I64, ColValue::I64(v)) => v.to_string().into_bytes(),
        (ColType::F64, ColValue::F64(v)) => v.to_string().into_bytes(),
        (ColType::Bool, ColValue::I64(v)) => (if *v == 0 { "0" } else { "1" }).into(),
        (ColType::Date, ColValue::I64(v)) => render_date(*v).into_bytes(),
        (ColType::Time, ColValue::I64(v)) => render_time(*v).into_bytes(),
        (ColType::Timestamp, ColValue::I64(v)) => render_timestamp(*v).into_bytes(),
        (ColType::Uuid, ColValue::Bytes(v)) => render_uuid(v).into_bytes(),
        (ColType::Decimal { .. }, ColValue::Decimal(v, scale)) => {
            render_decimal(*v, *scale).into_bytes()
        }
        (_, ColValue::Bytes(v)) => v.clone(),
        (_, ColValue::I64(v)) => v.to_string().into_bytes(),
        (_, ColValue::F64(v)) => v.to_string().into_bytes(),
        (_, ColValue::Decimal(v, scale)) => render_decimal(*v, *scale).into_bytes(),
    }
}

/// HQUERY 成功结果：RESP 二维数组；NULL 保留为 RESP nil，字段顺序由 FIELDS 确定。
pub(super) fn resp_hquery_rows(
    codec: &RespCodec,
    cols: &[(String, ColType)],
    rows: &[Vec<ColValue>],
) -> Vec<u8> {
    let mut out = format!("*{}\r\n", rows.len()).into_bytes();
    for row in rows {
        out.extend_from_slice(format!("*{}\r\n", cols.len()).as_bytes());
        for (idx, (_, ty)) in cols.iter().enumerate() {
            match row.get(idx) {
                Some(ColValue::Null) | None => out.extend_from_slice(&codec.encode_nil()),
                Some(v) => out.extend_from_slice(&codec.encode_bulk(&resp_sql_text_value(*ty, v))),
            }
        }
    }
    out
}

pub(super) fn resp_sql_project_reply(
    codec: &RespCodec,
    schema: &TableSchema,
    values: &[ColValue],
    fields: &[Vec<u8>],
    mode: RespSqlReadMode,
) -> Vec<u8> {
    let one = |ci: Option<u16>| match ci.and_then(|i| values.get(i as usize)) {
        Some(ColValue::Null) | None => codec.encode_nil(),
        Some(v) => codec.encode_bulk(&resp_sql_text_value(
            schema.columns[ci.unwrap() as usize].ty,
            v,
        )),
    };
    if matches!(mode, RespSqlReadMode::Length) {
        // SQL NULL 在 Hash 视图中等价于字段不存在：这是 HDEL 的可观察语义，
        // 也避免 HLEN/HGETALL 与 HEXISTS 对同一列给出互相矛盾的答案。
        return codec.encode_integer(
            (0..schema.columns.len())
                .filter(|i| !schema.dropped.contains(&(*i as u16)))
                .filter(|i| !matches!(values[*i], ColValue::Null))
                .count() as i64,
        );
    }
    if matches!(mode, RespSqlReadMode::Exists) {
        let exists = fields
            .first()
            .and_then(|f| std::str::from_utf8(f).ok())
            .and_then(|n| schema.col_by_name(n))
            .and_then(|i| values.get(i as usize))
            .is_some_and(|v| !matches!(v, ColValue::Null));
        return codec.encode_integer(exists as i64);
    }
    if matches!(mode, RespSqlReadMode::Strlen) {
        let len = fields
            .first()
            .and_then(|f| std::str::from_utf8(f).ok())
            .and_then(|n| schema.col_by_name(n))
            .and_then(|i| values.get(i as usize))
            .map(|v| {
                resp_sql_text_value(
                    schema.columns[schema
                        .col_by_name(std::str::from_utf8(&fields[0]).unwrap_or(""))
                        .unwrap() as usize]
                        .ty,
                    v,
                )
                .len()
            })
            .unwrap_or(0);
        return codec.encode_integer(len as i64);
    }
    if let RespSqlReadMode::Rand { count, withvalues } = mode {
        let visible: Vec<u16> = (0..schema.columns.len() as u16)
            .filter(|i| !schema.dropped.contains(i))
            .filter(|i| !matches!(values[*i as usize], ColValue::Null))
            .collect();
        let take = count.unwrap_or(1) as usize;
        if count.is_none() {
            return visible.first().map_or_else(
                || codec.encode_nil(),
                |&ci| codec.encode_bulk(schema.columns[ci as usize].name.as_bytes()),
            );
        }
        let mut out = format!(
            "*{}\r\n",
            visible.len().min(take) * if withvalues { 2 } else { 1 }
        )
        .into_bytes();
        for ci in visible.into_iter().take(take) {
            out.extend_from_slice(&codec.encode_bulk(schema.columns[ci as usize].name.as_bytes()));
            if withvalues {
                out.extend_from_slice(&one(Some(ci)));
            }
        }
        return out;
    }
    if !matches!(mode, RespSqlReadMode::Fields) {
        let visible: Vec<u16> = (0..schema.columns.len() as u16)
            .filter(|i| !schema.dropped.contains(i))
            .filter(|i| !matches!(values[*i as usize], ColValue::Null))
            .collect();
        let width = match mode {
            RespSqlReadMode::AllPairs | RespSqlReadMode::Scan => 2,
            _ => 1,
        };
        let mut out = format!("*{}\r\n", visible.len() * width).into_bytes();
        for ci in visible {
            match mode {
                RespSqlReadMode::AllPairs | RespSqlReadMode::Scan => {
                    out.extend_from_slice(
                        &codec.encode_bulk(schema.columns[ci as usize].name.as_bytes()),
                    );
                    out.extend_from_slice(&one(Some(ci)));
                }
                RespSqlReadMode::Keys => out.extend_from_slice(
                    &codec.encode_bulk(schema.columns[ci as usize].name.as_bytes()),
                ),
                RespSqlReadMode::Values => out.extend_from_slice(&one(Some(ci))),
                RespSqlReadMode::Fields
                | RespSqlReadMode::Length
                | RespSqlReadMode::Exists
                | RespSqlReadMode::Strlen
                | RespSqlReadMode::Rand { .. } => unreachable!(),
            }
        }
        if matches!(mode, RespSqlReadMode::Scan) {
            let mut scan = b"*2\r\n$1\r\n0\r\n".to_vec();
            scan.extend_from_slice(&out);
            return scan;
        }
        return out;
    }
    let replies: Vec<Vec<u8>> = fields
        .iter()
        .map(|f| {
            one(std::str::from_utf8(f)
                .ok()
                .and_then(|n| schema.col_by_name(n)))
        })
        .collect();
    if replies.len() == 1 {
        replies.into_iter().next().unwrap()
    } else {
        let mut out = format!("*{}\r\n", replies.len()).into_bytes();
        for r in replies {
            out.extend_from_slice(&r);
        }
        out
    }
}

pub(super) fn resp_sql_missing_reply(codec: &RespCodec, ctx: &RespSqlHGetCtx) -> Vec<u8> {
    match ctx.mode {
        RespSqlReadMode::Fields if ctx.fields.len() == 1 => codec.encode_nil(),
        RespSqlReadMode::Fields => {
            let mut out = format!("*{}\r\n", ctx.fields.len()).into_bytes();
            for _ in &ctx.fields {
                out.extend_from_slice(&codec.encode_nil());
            }
            out
        }
        RespSqlReadMode::AllPairs | RespSqlReadMode::Keys | RespSqlReadMode::Values => {
            b"*0\r\n".to_vec()
        }
        RespSqlReadMode::Scan => b"*2\r\n$1\r\n0\r\n*0\r\n".to_vec(),
        RespSqlReadMode::Length | RespSqlReadMode::Exists | RespSqlReadMode::Strlen => {
            codec.encode_integer(0)
        }
        RespSqlReadMode::Rand { count: None, .. } => codec.encode_nil(),
        RespSqlReadMode::Rand { count: Some(_), .. } => b"*0\r\n".to_vec(),
    }
}
