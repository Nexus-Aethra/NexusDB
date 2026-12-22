//! INSERT 语句解析 (从 parser.rs 拆出).
use super::super::ast::*;
use super::reader::P;
use super::tokenizer::Tok;

/// ⭐ F76: 读 `(col [, col ...])` 列名列表 (表级约束/索引列; 反引号已在 tokenizer 去).
/// ⭐ compat: 吞可选 ASC/DESC 排序后缀 (CREATE INDEX ... (col DESC)).
/// `CREATE TABLE t (...) | CREATE INDEX [IF NOT EXISTS] name ON t (cols) | CREATE EXTENSION ... | ...`
pub(super) fn parse_insert(p: &mut P) -> Result<SqlStmt, String> {
    p.kw("INSERT")?;
    p.kw("INTO")?;
    let table = p.table_ident()?;
    let mut cols: Vec<String> = Vec::new();
    if p.peek() == Some(&Tok::LParen) {
        p.next()?;
        loop {
            cols.push(p.ident()?);
            match p.next()? {
                Tok::Comma => continue,
                Tok::RParen => break,
                other => return Err(format!("expected ',' or ')', got {other:?}")),
            }
        }
    }
    p.kw("VALUES")?;
    // ⭐ S1: 多行 VALUES (v1,...), (v2,...), ...
    let mut rows: Vec<Vec<SqlValue>> = Vec::new();
    loop {
        p.expect(&Tok::LParen, "(")?;
        let mut vals = Vec::new();
        loop {
            vals.push(p.value()?);
            match p.next()? {
                Tok::Comma => continue,
                Tok::RParen => break,
                other => return Err(format!("expected ',' or ')', got {other:?}")),
            }
        }
        if !cols.is_empty() && cols.len() != vals.len() {
            return Err("column list and VALUES arity mismatch".into());
        }
        if let Some(first) = rows.first()
            && first.len() != vals.len()
        {
            return Err("VALUES rows have inconsistent arity".into());
        }
        rows.push(vals);
        if p.peek() == Some(&Tok::Comma) {
            p.next()?;
        } else {
            break;
        }
    }
    // ⭐ 审计 P3 (2026-10-17): RETURNING 显式报错 — 旧实现静默吞掉后回 OK,
    // 客户端以为拿到了受影响行的值 (实际什么都没返回), 属于"静默降级".
    if p.try_kw("RETURNING") {
        return Err("RETURNING is not supported (v1)".into());
    }
    p.done()?;
    Ok(SqlStmt::Insert { table, cols, rows })
}
