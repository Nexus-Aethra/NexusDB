// DELETE / UPDATE 解析 (复用 WHERE 解析).
use super::super::ast::*;
use super::super::parser::{P, Tok};
use super::clauses::parse_where;

/// ⭐ S1: `DELETE FROM t WHERE ...`
pub(crate) fn parse_delete(p: &mut P) -> Result<SqlStmt, String> {
    p.kw("DELETE")?;
    p.kw("FROM")?;
    let table = p.table_ident()?;
    let conds = parse_where(p)?;
    p.done()?;
    Ok(SqlStmt::Delete { table, conds })
}

/// ⭐ S1: `UPDATE t SET c = v [, c2 = v2 ...] WHERE ...`
pub(crate) fn parse_update(p: &mut P) -> Result<SqlStmt, String> {
    p.kw("UPDATE")?;
    let table = p.table_ident()?;
    p.kw("SET")?;
    let mut sets: Vec<(String, SqlValue)> = Vec::new();
    loop {
        let col = p.ident()?;
        p.expect(&Tok::Eq, "=")?;
        // ⭐ PG 兼容: SET 值 — 表达式 (`col+1` / `NOT col`) 或 单字面量/列引用
        let val = parse_update_set_value(p)?;
        sets.push((col, val));
        if p.peek() == Some(&Tok::Comma) {
            p.next()?;
        } else {
            break;
        }
    }
    let conds = parse_where(p)?;
    // ⭐ 审计 P3 (2026-10-17): RETURNING 显式报错 — 旧实现静默吞掉后回 OK,
    // 客户端以为拿到了受影响行的值 (实际什么都没返回), 属于"静默降级".
    if p.try_kw("RETURNING") {
        return Err("RETURNING is not supported (v1)".into());
    }
    p.done()?;
    Ok(SqlStmt::Update { table, sets, conds })
}

/// ⭐ PG 兼容 (UPDATE SET): 解析 SET 右侧值 — 字面量 / 列引用 / 表达式
/// (`col+1` / `col-1` / `NOT col`). 表达式折叠成 `SqlValue::Expr(ScalarExpr)`.
pub(crate) fn parse_update_set_value(p: &mut P) -> Result<SqlValue, String> {
    use crate::protocol::sql::{ArithOp, ScalarExpr};
    // 解析一个"项" (字面量 / 列引用 / NOT 前缀)
    pub(crate) fn atom(p: &mut P) -> Result<ScalarExpr, String> {
        match p.peek().cloned() {
            Some(Tok::Ident(s)) => {
                let up = s.to_ascii_uppercase();
                match up.as_str() {
                    "NULL" => {
                        p.next()?;
                        Ok(ScalarExpr::Lit(SqlValue::Null))
                    }
                    "TRUE" => {
                        p.next()?;
                        Ok(ScalarExpr::Lit(SqlValue::Int(1)))
                    }
                    "FALSE" => {
                        p.next()?;
                        Ok(ScalarExpr::Lit(SqlValue::Int(0)))
                    }
                    "NOT" => {
                        p.enter_rec()?; // ⭐ 审计新 P1-10: NOT 前缀递归防爆栈
                        p.next()?;
                        let e = atom(p)?;
                        p.leave_rec();
                        Ok(ScalarExpr::Not(Box::new(e)))
                    }
                    _ => {
                        // ⭐ PG 兼容 (UPDATE SET): 函数调用 `NOW()` / `CURRENT_TIMESTAMP`
                        // 等 — 吞掉括号及参数, 解析为当前时间字面量 (时间列默认/更新).
                        // ⚠️ 必须用 peek2_is_lparen: 此处当前 token 仍是 Ident 本身,
                        // `p.peek() == LParen` 恒 false — 旧实现因此从未支持
                        // `SET c = NOW()` (文档宣称支持), 函数分支整段是死代码.
                        if p.peek2_is_lparen() {
                            let fname = s.to_ascii_lowercase();
                            p.next()?; // 函数名 Ident
                            p.next()?; // "("
                            let mut depth = 1;
                            while depth > 0 {
                                match p.next()? {
                                    Tok::LParen => depth += 1,
                                    Tok::RParen => depth -= 1,
                                    _ => {}
                                }
                            }
                            return match fname.as_str() {
                                "now" | "current_timestamp" | "current_date" | "current_time" => {
                                    Ok(ScalarExpr::Lit(SqlValue::Now))
                                }
                                // ⭐ 2026-10-17 (审计新 P1-7): 未知函数**显式报错**.
                                // 旧实现回退 Lit(Null): `UPDATE t SET c = SOMEFN(x)`
                                // 把整列静默刷成 NULL — 不可逆数据破坏, 且用户以为
                                // 执行了函数. 先吞掉平衡括号再报错, 避免 "trailing
                                // tokens" 混淆信息 (旧注释的顾虑), 错误本身明确.
                                _ => Err(format!(
                                    "unknown function '{fname}' in UPDATE SET expression"
                                )),
                            };
                        }
                        // 列引用
                        p.next()?;
                        Ok(ScalarExpr::Col(s))
                    }
                }
            }
            Some(Tok::Num(_)) | Some(Tok::Str(_)) | Some(Tok::Minus) | Some(Tok::LParen) => {
                let v = p.value()?;
                Ok(ScalarExpr::Lit(v))
            }
            // ⭐ P1: 占位符 (MySQL `?` / PG `$n`) — 走 p.value() 产出 SqlValue::Param
            Some(Tok::Question) | Some(Tok::Dollar(_)) => {
                let v = p.value()?;
                Ok(ScalarExpr::Lit(v))
            }
            // ⭐ 2026-10-17 (审计新 P1-7): 意外 token 显式报错. 旧实现兜底
            // `Ok(Lit(Null))` — `SET c = ,` / `SET c = )` 之类会把列静默写 NULL.
            other => Err(format!(
                "unexpected token in UPDATE SET expression: {other:?}"
            )),
        }
    }
    // ⭐ 2026-10-17 (审计新 P1-7): atom 的解析错误必须传播.
    // 旧实现 `Err(_) => Lit(Null)` 把任何 SET 值解析失败静默变成 NULL 写入 —
    // 不可逆数据破坏, 且用户以为执行了表达式.
    // ⭐ 2026-10-17 (审计新 P1-8): 标准运算符优先级 — `*` `/` 紧于 `+` `-`.
    // 旧实现单层左结合: `a + 2 * 3` 算成 (a+2)*3, 任何混合运算 UPDATE 都写坏
    // 数据. 与 WHERE 侧 fold_cond_arith 统一为同一套两级结构.
    // term 层: atom (('*'|'/') atom)*  — 左结合
    fn term(p: &mut P) -> Result<ScalarExpr, String> {
        let mut lhs = atom(p)?;
        while matches!(p.peek(), Some(Tok::Star) | Some(Tok::Slash)) {
            let op = match p.peek() {
                Some(Tok::Star) => ArithOp::Mul,
                _ => ArithOp::Div,
            };
            p.next()?;
            let rhs = atom(p)?;
            lhs = ScalarExpr::Bin {
                op,
                l: Box::new(lhs),
                r: Box::new(rhs),
            };
        }
        Ok(lhs)
    }
    // expr 层: term (('+'|'-') term)*  — 左结合
    let mut acc = term(p)?;
    while matches!(p.peek(), Some(Tok::Plus) | Some(Tok::Minus)) {
        let op = match p.peek() {
            Some(Tok::Plus) => ArithOp::Add,
            _ => ArithOp::Sub,
        };
        p.next()?;
        let rhs = term(p)?;
        acc = ScalarExpr::Bin {
            op,
            l: Box::new(acc),
            r: Box::new(rhs),
        };
    }
    Ok(match acc {
        ScalarExpr::Col(c) => SqlValue::ColRef(c),
        ScalarExpr::Lit(v) => v,
        ScalarExpr::Not(e) => SqlValue::Expr(Box::new(ScalarExpr::Not(e))),
        other => SqlValue::Expr(Box::new(other)),
    })
}
