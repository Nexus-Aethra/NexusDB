// DDL 解析辅助: 标识符/列清单/外键动作/DEFAULT 表达式.
use super::super::parser::{P, Tok};
use storage::schema::ColType;

pub(super) fn ident_or_str(p: &mut P) -> Result<String, String> {
    match p.next()? {
        Tok::Ident(s) => Ok(s),
        Tok::Str(b) => String::from_utf8(b).map_err(|_| "non-utf8 option value".to_string()),
        other => Err(format!("expected identifier or string, got {other:?}")),
    }
}

pub(crate) fn read_col_list(p: &mut P) -> Result<Vec<String>, String> {
    p.expect(&Tok::LParen, "(")?;
    let mut cols = Vec::new();
    loop {
        cols.push(p.ident()?);
        // 排序后缀 (仅索引列场景)
        p.try_kw("ASC");
        p.try_kw("DESC");
        match p.next()? {
            Tok::Comma => continue,
            Tok::RParen => break,
            other => return Err(format!("expected ',' or ')' in column list, got {other:?}")),
        }
    }
    Ok(cols)
}

/// ⭐ PG 兼容 (FMT_VER 8): 外键原始定义 (解析期; 列位转数字后入 TableSchema).
pub(crate) struct FkDefRaw {
    pub(crate) col: String,
    pub(crate) ref_table: String,
    pub(crate) ref_col: String,
    pub(crate) action: storage::schema::FkAction,
}

/// ⭐ PG 兼容: 解析外键 `ON DELETE [CASCADE|SET NULL|NO ACTION|RESTRICT]` 动作,
/// 吞掉后续 `ON UPDATE ...` 子句 (v1 不实现 UPDATE 级联).
pub(crate) fn parse_fk_action(p: &mut P) -> Result<storage::schema::FkAction, String> {
    use storage::schema::FkAction;
    let mut action = FkAction::NoAction;
    while let Some(first) = p.peek().and_then(|t| match t {
        Tok::Ident(s) => Some(s.to_ascii_lowercase()),
        _ => None,
    }) {
        if first != "on" {
            break;
        }
        p.next()?; // ON
        let w = p.ident()?.to_ascii_lowercase(); // DELETE / UPDATE
        let a = p.ident()?.to_ascii_lowercase();
        if w == "delete" {
            action = match a.as_str() {
                "cascade" => FkAction::Cascade,
                "set" => {
                    p.kw("null")?;
                    FkAction::SetNull
                }
                "no" => {
                    let _ = p.ident()?; // ACTION
                    FkAction::NoAction
                }
                _ => FkAction::NoAction, // RESTRICT / 其他 → v1 不检查
            };
        }
        // ON UPDATE 的 action 已吞 (a 已消费; set null 已吞 null)
    }
    Ok(action)
}

/// ⭐ PG 兼容: 解析列 DEFAULT 表达式 → ColDefault (v1: 字面量 / NOW /
/// uuid_generate_v4; 未知函数/表达式 → None, 吞掉不落默认). 含 `::type` 后缀.
pub(crate) fn parse_col_default(
    p: &mut P,
    ty: ColType,
) -> Result<Option<storage::schema::ColDefault>, String> {
    use storage::schema::ColDefault;
    // 函数调用 / 裸标识 (true/false/null/未加引号文本)
    if let Some(Tok::Ident(_)) = p.peek() {
        let name = p.ident()?.to_ascii_lowercase();
        if p.peek() == Some(&Tok::LParen) {
            // 函数: NOW() / uuid_generate_v4() — 吞括号及参数
            p.next()?;
            let mut depth = 1;
            while depth > 0 {
                match p.next()? {
                    Tok::LParen => depth += 1,
                    Tok::RParen => depth -= 1,
                    _ => {}
                }
            }
            let d = match name.as_str() {
                "now" | "current_timestamp" | "current_date" | "current_time" => {
                    Some(ColDefault::Now)
                }
                "uuid_generate_v4" => Some(ColDefault::UuidGenV4),
                _ => None, // 未知函数 → 吞掉不落默认
            };
            // ::type 后缀
            if p.peek() == Some(&Tok::Colon) {
                p.next()?;
                let _ = p.ident()?;
            }
            return Ok(d);
        }
        // 裸标识 (PG 允许 DEFAULT true / 'text')
        let val = match name.as_str() {
            "true" => crate::protocol::sql::SqlValue::Int(1),
            "false" => crate::protocol::sql::SqlValue::Int(0),
            "null" => crate::protocol::sql::SqlValue::Null,
            _ => crate::protocol::sql::SqlValue::Str(name.into_bytes()),
        };
        let cv = crate::protocol::sql::sql_to_col(ty, &val)?;
        if p.peek() == Some(&Tok::Colon) {
            p.next()?;
            let _ = p.ident()?;
        }
        return Ok(Some(ColDefault::Lit(cv)));
    }
    // 字面量 (含 '{}'::jsonb 等)
    let val = p.value()?;
    if p.peek() == Some(&Tok::Colon) {
        p.next()?;
        let _ = p.ident()?;
    }
    let cv = crate::protocol::sql::sql_to_col(ty, &val)?;
    Ok(Some(ColDefault::Lit(cv)))
}
