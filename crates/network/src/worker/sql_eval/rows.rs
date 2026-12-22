// SQL 值评估子模块：rows。
use super::super::*;
type ScalarConstRow = (Vec<(String, ColType)>, Vec<ColValue>);
pub(crate) fn project_output_row(
    schema: &TableSchema,
    proj: &[u16],
    expr_proj: &[Option<BoundExpr>],
    out_names: &[Option<String>],
    row: &[ColValue],
) -> (Vec<(String, ColType)>, Vec<ColValue>) {
    let mut cols: Vec<(String, ColType)> = Vec::with_capacity(proj.len());
    let mut vals: Vec<ColValue> = Vec::with_capacity(proj.len());
    for (k, &i) in proj.iter().enumerate() {
        let c = &schema.columns[i as usize];
        match expr_proj.get(k).and_then(|o| o.as_ref()) {
            Some(e) => {
                cols.push((
                    out_names
                        .get(k)
                        .and_then(|o| o.clone())
                        .unwrap_or_else(|| c.name.clone()),
                    ColType::Str,
                ));
                vals.push(eval_bound_expr(e, row));
            }
            None => {
                cols.push((
                    out_names
                        .get(k)
                        .and_then(|o| o.clone())
                        .unwrap_or_else(|| c.name.clone()),
                    c.ty,
                ));
                vals.push(row.get(i as usize).cloned().unwrap_or(ColValue::Null));
            }
        }
    }
    (cols, vals)
}

/// ⭐ compat: 无 FROM 标量函数投影常量单行 (SELECT NOW() 等).
/// 返回 (列定义, 常量行); 未知函数报错.
pub(crate) fn scalar_fn_const_row(items: &[sql::SelectItem]) -> Result<ScalarConstRow, String> {
    let mut cref: Vec<(String, ColType)> = Vec::with_capacity(items.len());
    let mut row: Vec<ColValue> = Vec::with_capacity(items.len());
    for it in items {
        if let sql::SelectItem::Lit { val, alias } = it {
            // ⭐ 审计 P3: 顶层字面量投影 (SELECT 1 / SELECT 'a' AS x).
            let (ty, cv) = match val {
                sql::SqlValue::Int(i) => (ColType::I64, ColValue::I64(*i)),
                sql::SqlValue::Float(f) => (ColType::F64, ColValue::F64(*f)),
                sql::SqlValue::Str(s) => (ColType::Str, ColValue::Bytes(s.clone())),
                sql::SqlValue::Null => (ColType::Str, ColValue::Null),
                other => {
                    return Err(format!(
                        "unsupported literal in constant projection: {other:?}"
                    ));
                }
            };
            let name = alias.clone().unwrap_or_else(|| format!("{val:?}"));
            cref.push((name, ty));
            row.push(cv);
            continue;
        }
        if let sql::SelectItem::ScalarFn { name } = it {
            // ⭐ 审计 P3 (2026-10-17): CURRENT_DATE / CURRENT_TIME 语义修正.
            // 旧实现四个名字一律返回"当前时刻微秒"且列名都叫 "now" — DATE 拿到
            // 带时分秒的值, TIME 拿到带日期的值, 客户端按类型渲染出来全是错的.
            // 现在: DATE = 当日零点 (UTC), TIME = 当日午夜以来的微秒, 列名与
            // 函数名一致 (PG 行为). 存储仍是 i64 微秒 (Timestamp 承载).
            const DAY_US: i64 = 86_400_000_000;
            match name.to_ascii_uppercase().as_str() {
                "NOW" => {
                    cref.push(("now".to_string(), ColType::Timestamp));
                    row.push(ColValue::I64(now_micros()));
                }
                "CURRENT_TIMESTAMP" => {
                    cref.push(("current_timestamp".to_string(), ColType::Timestamp));
                    row.push(ColValue::I64(now_micros()));
                }
                "CURRENT_DATE" => {
                    cref.push(("current_date".to_string(), ColType::Timestamp));
                    row.push(ColValue::I64(now_micros().div_euclid(DAY_US) * DAY_US));
                }
                "CURRENT_TIME" => {
                    cref.push(("current_time".to_string(), ColType::Timestamp));
                    row.push(ColValue::I64(now_micros().rem_euclid(DAY_US)));
                }
                other => return Err(format!("unknown scalar function '{other}'")),
            }
        }
    }
    Ok((cref, row))
}

/// ⭐ compat (自动主键): 隐藏 `__rowid` 列名 (L2 注入; parse 层拒绝用户同名列).
pub(crate) const HIDDEN_ROWID: &str = "__rowid";

/// ⭐ compat (自动主键): 隐藏列生成 — 进程级 Atomic 递增.
/// seed = 首次使用的当前时间微秒 (单调; 重启后从新时间戳续 → 与存量
/// (旧时间戳) 不冲突, 免恢复; 时钟大幅回拨 + 重启 → 极小概率覆盖, v1 文档化).
static AUTO_ROWID: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

pub(crate) fn next_auto_rowid() -> i64 {
    use std::sync::atomic::Ordering::{AcqRel, Acquire};
    let now = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(1)
    };
    let mut cur = AUTO_ROWID.load(Acquire);
    loop {
        let base = if cur == 0 { now() } else { cur };
        match AUTO_ROWID.compare_exchange(cur, base + 1, AcqRel, Acquire) {
            Ok(_) => return base + 1,
            Err(actual) => cur = actual,
        }
    }
}

/// ⭐ compat: 该表是否自动主键表 (pk 列名为隐藏 __rowid).
pub(crate) fn is_auto_pk(schema: &TableSchema) -> bool {
    schema
        .columns
        .get(schema.pk_col as usize)
        .map(|c| c.name == HIDDEN_ROWID)
        .unwrap_or(false)
}

/// ⭐ compat: 可见列号 — `SELECT *` 全列展开时排除隐藏 __rowid 与已删列.
pub(crate) fn visible_cols(schema: &TableSchema) -> Vec<u16> {
    (0..schema.columns.len() as u16)
        .filter(|&i| {
            schema.columns[i as usize].name != HIDDEN_ROWID && !schema.dropped.contains(&i)
        })
        .collect()
}

/// INSERT 值列表 → 全列 ColValue (列清单缺省填 NULL; 类型转换).
/// ⭐ compat (自动主键 + DROP COLUMN): 自动主键表用户不提供 __rowid; 已删列
/// 不可写 (col_by_name 过滤); 无列清单时 VALUES 数 = 可见列数 (全列 − 隐藏/已删).
pub(crate) fn sql_build_row(
    schema: &TableSchema,
    cols: &[String],
    vals: &[SqlValue],
) -> Result<Vec<ColValue>, String> {
    let n = schema.columns.len();
    let auto_rowid = is_auto_pk(schema).then_some(schema.pk_col as usize);
    let hidden = |i: usize| auto_rowid == Some(i) || schema.dropped.contains(&(i as u16));
    let mut out = vec![ColValue::Null; n];
    let mut provided = vec![false; n];
    if cols.is_empty() {
        let visible = (0..n).filter(|&i| !hidden(i)).count();
        if vals.len() != visible {
            return Err(format!("expected {visible} values, got {}", vals.len()));
        }
        let mut vi = 0;
        for (i, c) in schema.columns.iter().enumerate() {
            if hidden(i) {
                continue;
            }
            out[i] = sql_to_col(c.ty, &vals[vi])?;
            provided[i] = true;
            vi += 1;
        }
    } else {
        for (name, v) in cols.iter().zip(vals) {
            if name.eq_ignore_ascii_case(HIDDEN_ROWID) {
                return Err(format!(
                    "column '{HIDDEN_ROWID}' is reserved for auto rowid"
                ));
            }
            let i = schema
                .col_by_name(name)
                .ok_or_else(|| format!("unknown column '{name}'"))? as usize;
            out[i] = sql_to_col(schema.columns[i].ty, v)?;
            provided[i] = true;
        }
    }
    // ⭐ PG 兼容: 未显式提供的列 → 列默认值 (DEFAULT 表达式求值; 显式 NULL 不覆盖)
    for (i, c) in schema.columns.iter().enumerate() {
        if !provided[i]
            && !hidden(i)
            && let Some(d) = &c.default
        {
            out[i] = eval_col_default(c.ty, d)?;
        }
    }
    // 自动主键: 未提供 (或显式值) → 生成; 禁止用户覆盖 (保持隐藏语义)
    if let Some(i) = auto_rowid {
        out[i] = ColValue::I64(next_auto_rowid());
    }
    Ok(out)
}

/// ⭐ PG 兼容: DEFAULT 表达式求值 (字面量 / NOW / uuid_generate_v4).
pub(crate) fn eval_col_default(
    ty: ColType,
    d: &storage::schema::ColDefault,
) -> Result<ColValue, String> {
    Ok(match d {
        storage::schema::ColDefault::Lit(v) => v.clone(),
        storage::schema::ColDefault::Now => ColValue::I64(now_micros()),
        // ⭐ 审计 P3 (2026-10-17): 非 UUID 列上的 uuid_generate_v4() 显式报错.
        // 旧实现注释写"保守报错"却实际静默产 16B Bytes — 落进 Str/Int 列后
        // 要么被当二进制垃圾存下来, 要么后续比较恒不等 (静默错数据).
        storage::schema::ColDefault::UuidGenV4 => match ty {
            ColType::Uuid => ColValue::Bytes(uuid_v4_bytes()),
            _ => {
                return Err(format!(
                    "uuid_generate_v4() default is only valid on UUID columns (got {ty:?})"
                ));
            }
        },
        // ⭐ PG 兼容 (portal): SERIAL/BIGSERIAL → 进程级单调递增
        storage::schema::ColDefault::Serial => ColValue::I64(next_auto_rowid()),
    })
}

/// 当前时间 (UTC 微秒).
pub(crate) fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// ⭐ PG 兼容: 生成 UUID v4 (16B). 无 rand 依赖 — 时间戳 + 单调计数器
/// + 黄金比例混合; 版本/变体位按 RFC 4122 设置. 唯一性足够 (进程内单调).
pub(crate) fn uuid_v4_bytes() -> Vec<u8> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let t = now_micros() as u64;
    let c = COUNTER.fetch_add(1, Ordering::Relaxed);
    // 混合: 时间戳高 32 / 低 32 ^ 计数*黄金比例 / 计数
    let mut b = [0u8; 16];
    b[0..4].copy_from_slice(&(t as u32).to_le_bytes());
    b[4..8].copy_from_slice(&((t >> 32) as u32).to_le_bytes());
    let mix = c.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    b[8..12].copy_from_slice(&(mix as u32).to_le_bytes());
    b[12..16].copy_from_slice(&(c as u32).to_le_bytes());
    b[6] = (b[6] & 0x0F) | 0x40; // version 4
    b[8] = (b[8] & 0x3F) | 0x80; // variant 10xx
    b.to_vec()
}

/// SQL 字面量 → 列值 (Int 可升 F64; 类型不符报错).
/// ⭐ P1: 数值列收到 Str → 尝试文本解析 (PG 文本参数按目标类型转换语义).
pub(crate) fn sql_to_col(ty: ColType, v: &SqlValue) -> Result<ColValue, String> {
    Ok(match (ty, v) {
        (_, SqlValue::Null) => ColValue::Null,
        (_, SqlValue::Param(_)) => return Err("unbound parameter".into()),
        // ⭐ F71: 子查询未折叠就流到执行层 = bug (防御)
        (_, SqlValue::Subquery(_)) => return Err("unresolved subquery".into()),
        // ⭐ F74: 列引用未去相关就流到执行层 = bug (防御)
        (_, SqlValue::ColRef(_)) => return Err("unresolved column reference".into()),
        // ⭐ PG 兼容 (UPDATE SET `= NOW()`): 展开为当前 Unix 微秒
        (_, SqlValue::Now) => {
            let micros = now_micros();
            match ty {
                ColType::Date | ColType::Time | ColType::Timestamp | ColType::I64 => {
                    ColValue::I64(micros)
                }
                ColType::Str | ColType::Json => {
                    ColValue::Bytes(render_timestamp(micros).into_bytes())
                }
                _ => ColValue::Null,
            }
        }
        (ColType::I64, SqlValue::Int(i)) => ColValue::I64(*i),
        (ColType::F64, SqlValue::Int(i)) => ColValue::F64(*i as f64),
        (ColType::F64, SqlValue::Float(f)) => ColValue::F64(*f),
        (ColType::Str | ColType::Bytes, SqlValue::Str(s)) => ColValue::Bytes(s.clone()),
        // ⭐ F80: BOOL — TRUE/FALSE(Int 1/0) 或文本 true/false/t/f/1/0 → I64(0/1)
        (ColType::Bool, SqlValue::Int(i)) => ColValue::I64(i64::from(*i != 0)),
        (ColType::Bool, SqlValue::Str(s)) => {
            let t = std::str::from_utf8(s)
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            match t.as_str() {
                "1" | "true" | "t" | "yes" | "y" => ColValue::I64(1),
                "0" | "false" | "f" | "no" | "n" | "" => ColValue::I64(0),
                _ => return Err("invalid boolean text".into()),
            }
        }
        // ⭐ F80: DATE/TIME/TIMESTAMP — 文本解析成 i64 微秒; Int 视为已是微秒
        (ColType::Date, SqlValue::Str(s)) => {
            parse_date_micros(std::str::from_utf8(s).unwrap_or(""))
                .map(ColValue::I64)
                .ok_or("invalid DATE literal (expect 'YYYY-MM-DD')")?
        }
        (ColType::Time, SqlValue::Str(s)) => {
            parse_time_micros(std::str::from_utf8(s).unwrap_or(""))
                .map(ColValue::I64)
                .ok_or("invalid TIME literal (expect 'HH:MM:SS')")?
        }
        (ColType::Timestamp, SqlValue::Str(s)) => {
            parse_timestamp_micros(std::str::from_utf8(s).unwrap_or(""))
                .map(ColValue::I64)
                .ok_or("invalid TIMESTAMP literal")?
        }
        (ColType::Date | ColType::Time | ColType::Timestamp, SqlValue::Int(i)) => ColValue::I64(*i),
        // ⭐ F81: DECIMAL — 文本(精确)/整数(精确)/浮点(经最短文本, 保常见精度) → 定标 i128
        (ColType::Decimal { scale, .. }, SqlValue::Str(s)) => {
            parse_decimal(std::str::from_utf8(s).unwrap_or(""), scale)
                .map(|d| ColValue::Decimal(d, scale))
                .ok_or("invalid DECIMAL literal")?
        }
        (ColType::Decimal { scale, .. }, SqlValue::Int(i)) => (*i as i128)
            .checked_mul(pow10_i128(scale).ok_or("DECIMAL scale overflow")?)
            .map(|d| ColValue::Decimal(d, scale))
            .ok_or("DECIMAL overflow")?,
        (ColType::Decimal { scale, .. }, SqlValue::Float(f)) => {
            parse_decimal(&format!("{f}"), scale)
                .map(|d| ColValue::Decimal(d, scale))
                .ok_or("invalid DECIMAL value")?
        }
        // ⭐ F80: JSON — 存文本字节 (v1 不校验合法性)
        (ColType::Json, SqlValue::Str(s)) => ColValue::Bytes(s.clone()),
        // ⭐ F80: UUID — 解析 36/32 字符 hex → 16B
        (ColType::Uuid, SqlValue::Str(s)) => parse_uuid(std::str::from_utf8(s).unwrap_or(""))
            .map(ColValue::Bytes)
            .ok_or("invalid UUID literal")?,
        (ColType::I64, SqlValue::Str(s)) => std::str::from_utf8(s)
            .ok()
            .and_then(|t| t.trim().parse::<i64>().ok())
            .map(ColValue::I64)
            .ok_or("invalid integer text for bigint column")?,
        (ColType::F64, SqlValue::Str(s)) => std::str::from_utf8(s)
            .ok()
            .and_then(|t| t.trim().parse::<f64>().ok())
            .map(ColValue::F64)
            .ok_or("invalid float text for double column")?,
        _ => {
            return Err(format!(
                "type mismatch: {v:?} not assignable to {ty:?} column"
            ));
        }
    })
}

/// pk 列值 → 存储 pk 字节 (数值保序编码, 字节串原样; NULL/空串非法).
pub(crate) fn sql_pk_bytes(ty: ColType, v: &ColValue) -> Result<Vec<u8>, String> {
    match (ty, v) {
        (ColType::I64, ColValue::I64(i)) => Ok(storage::keyspace::encode_idx(*i).to_vec()),
        (ColType::F64, ColValue::F64(f)) => Ok(storage::keyspace::encode_f64_ordered(*f).to_vec()),
        // ⭐ F80: Bool/Date/Time/Timestamp 以 i64 承载 → 保序数值编码
        (ColType::Bool | ColType::Date | ColType::Time | ColType::Timestamp, ColValue::I64(i)) => {
            Ok(storage::keyspace::encode_idx(*i).to_vec())
        }
        (ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid, ColValue::Bytes(b))
            if !b.is_empty() =>
        {
            Ok(b.clone())
        }
        // ⭐ F81: Decimal PK → 16B i128 保序编码
        (ColType::Decimal { .. }, ColValue::Decimal(x, _)) => {
            Ok(storage::keyspace::encode_i128_ordered(*x).to_vec())
        }
        (_, ColValue::Null) => Err("PRIMARY KEY must not be NULL".into()),
        // ⭐ 审计 P3 (2026-10-17): 空串主键给出明确原因 — 空 key 在 LCB-Tree
        // 里保留给哨兵 item (leaf_insert 拒绝空 key), 不是"随便不支持".
        (ColType::Str | ColType::Bytes | ColType::Json | ColType::Uuid, ColValue::Bytes(b))
            if b.is_empty() =>
        {
            Err("PRIMARY KEY must not be an empty string (empty keys are reserved for the btree sentinel)".into())
        }
        _ => Err("bad PRIMARY KEY value".into()),
    }
}
