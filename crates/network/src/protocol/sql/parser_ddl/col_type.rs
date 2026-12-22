// 列类型解析 (DECIMAL/数组/SERIAL 等).
use super::super::parser::{P, Tok};
use storage::schema::ColType;

/// `INSERT INTO t [(c1,...)] VALUES (v1,...)`
pub(crate) fn parse_col_type(p: &mut P) -> Result<(ColType, bool), String> {
    let ty_name = p.ident()?;
    let up = ty_name.to_ascii_uppercase();
    // ⭐ F81: DECIMAL/NUMERIC(p,s) — 捕获精度与标度存入类型
    if up == "DECIMAL" || up == "NUMERIC" || up == "DEC" {
        let (mut precision, mut scale) = (10u8, 0u8);
        if p.peek() == Some(&Tok::LParen) {
            p.next()?;
            precision = match p.next()? {
                Tok::Num(n) => n
                    .parse::<u8>()
                    .map_err(|_| "bad DECIMAL precision".to_string())?,
                other => return Err(format!("expected DECIMAL precision, got {other:?}")),
            };
            if p.peek() == Some(&Tok::Comma) {
                p.next()?;
                scale = match p.next()? {
                    Tok::Num(n) => n
                        .parse::<u8>()
                        .map_err(|_| "bad DECIMAL scale".to_string())?,
                    other => return Err(format!("expected DECIMAL scale, got {other:?}")),
                };
            }
            p.expect(&Tok::RParen, ")")?;
        }
        if scale > 38 || precision > 38 {
            return Err("DECIMAL precision/scale must be <= 38".into());
        }
        return Ok((ColType::Decimal { precision, scale }, false));
    }
    let serial = matches!(up.as_str(), "SERIAL" | "BIGSERIAL" | "SMALLSERIAL");
    let ty = match up.as_str() {
        "INT" | "BIGINT" | "INTEGER" | "SMALLINT" => ColType::I64,
        "BOOLEAN" | "BOOL" => ColType::Bool,
        "DOUBLE" | "FLOAT" | "REAL" => ColType::F64,
        "TEXT" | "VARCHAR" | "CHAR" | "STRING" => ColType::Str,
        "BLOB" | "BYTES" | "BYTEA" => ColType::Bytes,
        "DATE" => ColType::Date,
        "TIME" => ColType::Time,
        "TIMESTAMP" | "DATETIME" | "TIMESTAMPTZ" => ColType::Timestamp, // ⭐ compat: TIMESTAMPTZ 别名
        "JSON" | "JSONB" => ColType::Json,
        "UUID" => ColType::Uuid,
        // ⭐ PG 兼容 (portal): INET — 网络地址存文本
        "INET" => ColType::Str,
        // ⭐ PG 兼容 (portal): SERIAL/BIGSERIAL — 自增整型主键
        "SERIAL" | "BIGSERIAL" | "SMALLSERIAL" => ColType::I64,
        other => return Err(format!("unknown type {other}")),
    };
    if ty_name.eq_ignore_ascii_case("DOUBLE") {
        p.try_kw("PRECISION");
    }
    // 长度参数: (n) — 吞
    if p.peek() == Some(&Tok::LParen) {
        p.next()?;
        loop {
            match p.next()? {
                Tok::Num(_) => {}
                other => return Err(format!("expected type length, got {other:?}")),
            }
            match p.next()? {
                Tok::Comma => continue,
                Tok::RParen => break,
                other => return Err(format!("expected ',' or ')' in type params, got {other:?}")),
            }
        }
    }
    // ⭐ compat: 数组后缀 `TEXT[]` — v1 映射为标量类型 (语义: 存 JSON 序列化数组)
    let is_array = p.try_kw("ARRAY")
        || if matches!(p.peek(), Some(Tok::LBracket)) {
            p.next()?;
            p.expect(&Tok::RBracket, "]")?;
            true
        } else {
            false
        };
    if is_array {
        // 数组类型映射为 Str 列 (值为 JSON 数组文本); 保持类型信息在注释/元数据
        return Ok((
            match ty {
                ColType::I64 => ColType::I64,
                _ => ColType::Str,
            },
            false,
        ));
    }
    Ok((ty, serial))
}
