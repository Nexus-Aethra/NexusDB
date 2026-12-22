// SQL SELECT 解析子模块：join.
use super::super::ast::*;
use super::super::parser::{P, Tok};
use super::super::parser_where::parse_where;
use super::*;

/// ⭐ F67/F68 (JOIN): 判断左表名后是否跟着 JOIN (未来 3 token 内有 join 关键字).
/// (不消费; 覆盖 `t JOIN` / `t a JOIN` / `t AS a JOIN` 三种形态)
pub(crate) fn is_join_kw(t: Option<&Tok>) -> bool {
    matches!(t, Some(Tok::Ident(s))
        if s.eq_ignore_ascii_case("JOIN")
            || s.eq_ignore_ascii_case("INNER")
            || s.eq_ignore_ascii_case("LEFT")
            || s.eq_ignore_ascii_case("RIGHT")
            || s.eq_ignore_ascii_case("FULL")
            || s.eq_ignore_ascii_case("CROSS"))
}

pub(crate) fn is_join_ahead(p: &P) -> bool {
    // ⭐ F75: 扫描未来 3 token, 但遇 RParen (子查询边界) 即停 —
    // 防止内层 `(SELECT .. FROM u)` 误视外层 `) t JOIN` 为自身 JOIN.
    for off in 0..3 {
        match p.toks.get(p.i + off) {
            Some(Tok::RParen) => return false,
            t if is_join_kw(t) => return true,
            _ => {}
        }
    }
    false
}

/// ⭐ F67 (JOIN): 可选表别名 — `[AS] alias`; alias 不能是保留子句关键字.
pub(crate) fn parse_opt_alias(p: &mut P) -> Option<String> {
    if p.try_kw("AS") {
        return p.ident().ok();
    }
    if let Some(Tok::Ident(s)) = p.peek() {
        let up = s.to_ascii_uppercase();
        let reserved = matches!(
            up.as_str(),
            "JOIN"
                | "INNER"
                | "LEFT"
                | "RIGHT"
                | "FULL"
                | "OUTER"
                | "CROSS"
                | "ON"
                | "WHERE"
                | "ORDER"
                | "LIMIT"
                | "OFFSET"
                | "GROUP"
                | "HAVING"
                | "USING"
        );
        if !reserved {
            let a = s.clone();
            p.i += 1;
            return Some(a);
        }
    }
    None
}

/// ⭐ F76: 投影列输出别名 — `[AS] alias` (仅非保留字; FROM/子句关键字不当别名).
pub(crate) fn parse_col_alias(p: &mut P) -> Option<String> {
    if p.try_kw("AS") {
        return p.ident().ok();
    }
    if let Some(Tok::Ident(s)) = p.peek() {
        let up = s.to_ascii_uppercase();
        let reserved = matches!(
            up.as_str(),
            "FROM"
                | "AS"
                | "WHERE"
                | "ORDER"
                | "GROUP"
                | "HAVING"
                | "LIMIT"
                | "OFFSET"
                | "JOIN"
                | "INNER"
                | "LEFT"
                | "RIGHT"
                | "FULL"
                | "CROSS"
                | "ON"
                | "USING"
        );
        if !reserved {
            let a = s.clone();
            p.i += 1;
            return Some(a);
        }
    }
    None
}

/// ⭐ F68 (JOIN): 试解下一个 JOIN 种类 (已消费到 JOIN 关键字); 无则 None.
pub(crate) fn parse_join_kind(p: &mut P) -> Option<JoinKind> {
    if p.try_kw("CROSS") {
        let _ = p.kw("JOIN");
        Some(JoinKind::Cross)
    } else if p.try_kw("LEFT") {
        let _ = p.try_kw("OUTER");
        let _ = p.kw("JOIN");
        Some(JoinKind::Left)
    } else if p.try_kw("RIGHT") {
        let _ = p.try_kw("OUTER");
        let _ = p.kw("JOIN");
        Some(JoinKind::Right)
    } else if p.try_kw("FULL") {
        let _ = p.try_kw("OUTER");
        let _ = p.kw("JOIN");
        Some(JoinKind::Full)
    } else if p.try_kw("INNER") {
        let _ = p.kw("JOIN");
        Some(JoinKind::Inner)
    } else if p.try_kw("JOIN") {
        Some(JoinKind::Inner)
    } else {
        None
    }
}

/// ⭐ F68 (JOIN): 解 ON 谓词链 (AND 连接的 col op col; = → Eq, 其余 → Cmp).
pub(crate) fn parse_on(p: &mut P) -> Result<Vec<OnPred>, String> {
    let mut preds = Vec::new();
    loop {
        let left = QualCol::parse(&p.ident()?);
        let op = p.cmp_op()?;
        let right = QualCol::parse(&p.ident()?);
        if op == CmpOp::Eq {
            preds.push(OnPred::Eq(left, right));
        } else {
            preds.push(OnPred::Cmp { left, op, right });
        }
        if !p.try_kw("AND") {
            break;
        }
    }
    Ok(preds)
}

/// ⭐ F67/F68 (JOIN): `from [a] { [INNER|LEFT|RIGHT|FULL [OUTER]|CROSS] JOIN t [b]
/// (ON <conj> | USING (c,...)) }+ [WHERE ...] [ORDER BY ...] [LIMIT/OFFSET]`.
/// sel_items/first_table 已由 parse_select 消费.
pub(crate) fn parse_join(
    p: &mut P,
    sel_items: Vec<SelectItem>,
    first_table: String,
) -> Result<SqlStmt, String> {
    let first_alias = parse_opt_alias(p).unwrap_or_else(|| first_table.clone());
    let from = TableRef {
        table: first_table,
        alias: first_alias,
    };
    parse_join_from(p, sel_items, from, None)
}

/// ⭐ F75: JOIN 主体 (from 已解析). from_inner=Some 时 from 为派生表.
pub(crate) fn parse_join_from(
    p: &mut P,
    sel_items: Vec<SelectItem>,
    from: TableRef,
    from_inner: Option<Box<SqlStmt>>,
) -> Result<SqlStmt, String> {
    let mut joins: Vec<JoinClause> = Vec::new();
    while let Some(kind) = parse_join_kind(p) {
        // ⭐ F75: JOIN 右侧派生表 v1 拒 (仅 FROM 位支持)
        if p.peek_paren_select() {
            return Err("derived table on JOIN right side is not supported (v1)".into());
        }
        let table = p.table_ident()?;
        let alias = parse_opt_alias(p).unwrap_or_else(|| table.clone());
        let on = if kind == JoinKind::Cross {
            Vec::new()
        } else if p.try_kw("USING") {
            // USING (c[,c]) → Eq(未限定 c, 右.c); 左侧限定由 worker 解析
            p.expect(&Tok::LParen, "(")?;
            let mut preds = Vec::new();
            loop {
                let c = p.ident()?;
                preds.push(OnPred::Eq(
                    QualCol {
                        qualifier: None,
                        col: c.clone(),
                    },
                    QualCol {
                        qualifier: Some(alias.clone()),
                        col: c,
                    },
                ));
                match p.next()? {
                    Tok::Comma => continue,
                    Tok::RParen => break,
                    other => return Err(format!("expected ',' or ')' in USING, got {other:?}")),
                }
            }
            preds
        } else {
            p.kw("ON")?;
            let preds = parse_on(p)?;
            if !preds.iter().any(|pr| matches!(pr, OnPred::Eq(..))) {
                return Err("JOIN ON requires at least one equality (col = col)".into());
            }
            preds
        };
        joins.push(JoinClause {
            kind,
            table: TableRef { table, alias },
            on,
        });
    }
    // WHERE / ORDER / LIMIT / OFFSET 复用单表解析后把列名转限定名
    let conds_raw = parse_where(p)?;
    let (order_raw, limit, offset, limit_param, offset_param) = parse_select_tail(p)?;
    p.done()?;
    let items: Vec<JoinItem> = sel_items
        .iter()
        .map(|it| match it {
            SelectItem::Col { name, .. } => Ok(JoinItem::Col(QualCol::parse(name))),
            SelectItem::Agg { .. } => {
                Err("aggregate functions are not supported in JOIN queries".to_string())
            }
            SelectItem::ScalarFn { .. } => {
                Err("scalar functions are not supported in JOIN queries".to_string())
            }
            SelectItem::Lit { .. } => {
                Err("literal projections are not supported in JOIN queries".to_string())
            }
            SelectItem::Expr { .. } => {
                Err("expression projections are not supported in JOIN queries (v1)".to_string())
            }
        })
        .collect::<Result<_, _>>()?;
    let conds = conds_raw.map(&|c: &Cond| JoinCond {
        col: QualCol::parse(&c.col),
        op: c.op,
        val: c.val.clone(),
        set: c.set.clone(),
        is_null_check: c.is_null_check,
    });
    let order = order_raw
        .into_iter()
        .map(|(s, d)| (QualCol::parse(&s), d))
        .collect();
    Ok(SqlStmt::SelectJoin {
        from,
        from_inner,
        joins,
        items,
        conds,
        order,
        limit,
        offset,
        limit_param,
        offset_param,
    })
}
