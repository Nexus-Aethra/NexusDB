use crate::schema::{ColType, TableSchema};

use super::types::{ColValue, RowError, TAG_ROW};

/// 编码一行. `values` 与 schema.columns 一一对应.
pub fn encode_row(schema: &TableSchema, values: &[ColValue]) -> Result<Vec<u8>, RowError> {
    let n = schema.columns.len();
    if values.len() != n {
        return Err(RowError::ArityMismatch);
    }
    // 校验 + 统计
    let mut var_total = 0usize;
    for (i, (col, v)) in schema.columns.iter().zip(values).enumerate() {
        match (col.ty, v) {
            (_, ColValue::Null) => {
                if !col.nullable {
                    return Err(RowError::NullViolation(i as u16));
                }
            }
            (ColType::I64, ColValue::I64(_)) | (ColType::F64, ColValue::F64(_)) => {}
            // ⭐ F80: Bool/Date/Time/Timestamp 以 i64 承载 (定长 8B)
            (
                ColType::Bool | ColType::Date | ColType::Time | ColType::Timestamp,
                ColValue::I64(_),
            ) => {}
            (ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid, ColValue::Bytes(b)) => {
                var_total += b.len()
            }
            // ⭐ F81: Decimal 走变长区, 定宽 16B (i128 LE)
            (ColType::Decimal { .. }, ColValue::Decimal(_, _)) => var_total += 16,
            _ => return Err(RowError::TypeMismatch(i as u16)),
        }
    }
    if var_total > u16::MAX as usize {
        return Err(RowError::TooLarge);
    }

    let bitmap_len = n.div_ceil(8);
    let mut out = Vec::with_capacity(2 + bitmap_len + 8 * n + var_total);
    out.push(TAG_ROW);
    out.push(schema.version);
    // null bitmap
    let bitmap_at = out.len();
    out.resize(bitmap_at + bitmap_len, 0u8);
    for (i, v) in values.iter().enumerate() {
        if matches!(v, ColValue::Null) {
            out[bitmap_at + i / 8] |= 1 << (i % 8);
        }
    }
    // 定长列区 (非 NULL, 按列序)
    for v in values.iter() {
        match v {
            ColValue::I64(x) => out.extend_from_slice(&x.to_le_bytes()),
            ColValue::F64(x) => out.extend_from_slice(&x.to_le_bytes()),
            _ => {}
        }
    }
    // 变长偏移表 + 数据区
    let mut off = 0u16;
    for (col, v) in schema.columns.iter().zip(values) {
        if col.ty.is_fixed() {
            continue;
        }
        out.extend_from_slice(&off.to_le_bytes());
        match v {
            ColValue::Bytes(b) => off += b.len() as u16,
            ColValue::Decimal(_, _) => off += 16, // ⭐ F81
            _ => {}
        }
    }
    for v in values.iter() {
        match v {
            ColValue::Bytes(b) => out.extend_from_slice(b),
            ColValue::Decimal(x, _) => out.extend_from_slice(&x.to_le_bytes()), // ⭐ F81: 16B i128
            _ => {}
        }
    }
    Ok(out)
}

/// 解码整行.
pub fn decode_row(schema: &TableSchema, bytes: &[u8]) -> Result<Vec<ColValue>, RowError> {
    let n = schema.columns.len();
    (0..n as u16).map(|c| read_col(schema, bytes, c)).collect()
}

/// 读单列 (免全行解码; 索引维护/覆盖查询用).
pub fn read_col(schema: &TableSchema, bytes: &[u8], col: u16) -> Result<ColValue, RowError> {
    let ci = col as usize;
    if ci >= schema.columns.len() {
        return Err(RowError::ArityMismatch);
    }
    // ⭐ F79: 多版本解码 — 行首部 version 字节决定写入时的列数 n_old.
    // ADD COLUMN 只追加 → 前 n_old 列布局与当前 schema 前 n_old 列一致;
    // 请求列 >= n_old 说明该行写入后才加列 → 补 NULL.
    if bytes.len() < 2 || bytes[0] != TAG_ROW {
        return Err(RowError::Corrupt);
    }
    let rv = bytes[1];
    if rv < 1 || rv > schema.version {
        return Err(RowError::Corrupt);
    }
    let n = schema.col_count_at(rv);
    if ci >= n {
        return Ok(ColValue::Null); // 该行写入时尚无此列
    }
    let bitmap_len = n.div_ceil(8);
    let header = 2 + bitmap_len;
    if bytes.len() < header {
        return Err(RowError::Corrupt);
    }
    let bitmap = &bytes[2..header];
    let is_null = |i: usize| bitmap[i / 8] & (1 << (i % 8)) != 0;
    if is_null(ci) {
        return Ok(ColValue::Null);
    }

    // 定长区大小 = 8 × 非 NULL 定长列数 (按 n_old 列扫 bitmap 推导)
    let mut fixed_before = 0usize; // 目标列之前的非 NULL 定长列数
    let mut fixed_total = 0usize;
    let mut var_before = 0usize; // 目标列之前的变长列数 (含 NULL)
    let mut var_total = 0usize;
    for (i, c) in schema.columns[..n].iter().enumerate() {
        if c.ty.is_fixed() {
            if !is_null(i) {
                fixed_total += 1;
                if i < ci {
                    fixed_before += 1;
                }
            }
        } else {
            var_total += 1;
            if i < ci {
                var_before += 1;
            }
        }
    }
    let fixed_at = header;
    let offtab_at = fixed_at + 8 * fixed_total;
    let data_at = offtab_at + 2 * var_total;
    if bytes.len() < data_at {
        return Err(RowError::Corrupt);
    }

    let ty = schema.columns[ci].ty;
    if ty.is_fixed() {
        let at = fixed_at + 8 * fixed_before;
        let raw: [u8; 8] = bytes
            .get(at..at + 8)
            .and_then(|s| s.try_into().ok())
            .ok_or(RowError::Corrupt)?;
        return Ok(match ty {
            ColType::I64 => ColValue::I64(i64::from_le_bytes(raw)),
            ColType::F64 => ColValue::F64(f64::from_le_bytes(raw)),
            // ⭐ F80: Bool/Date/Time/Timestamp 以 i64 承载
            ColType::Bool | ColType::Date | ColType::Time | ColType::Timestamp => {
                ColValue::I64(i64::from_le_bytes(raw))
            }
            _ => unreachable!(),
        });
    }
    // 变长列: 起点 = 偏移表[var_before], 终点 = 下一条目 (或区末)
    let read_off = |idx: usize| -> Result<usize, RowError> {
        let at = offtab_at + 2 * idx;
        bytes
            .get(at..at + 2)
            .map(|s| u16::from_le_bytes(s.try_into().expect("2B")) as usize)
            .ok_or(RowError::Corrupt)
    };
    let start = read_off(var_before)?;
    let end = if var_before + 1 < var_total {
        read_off(var_before + 1)?
    } else {
        bytes.len() - data_at
    };
    let slice = bytes
        .get(data_at + start..data_at + end)
        .ok_or(RowError::Corrupt)?;
    // ⭐ F81: Decimal 变长承载 16B i128; scale 由 schema 列恢复 (自描述值)
    if let ColType::Decimal { scale, .. } = ty {
        let raw: [u8; 16] = slice.try_into().map_err(|_| RowError::Corrupt)?;
        return Ok(ColValue::Decimal(i128::from_le_bytes(raw), scale));
    }
    Ok(ColValue::Bytes(slice.to_vec()))
}
