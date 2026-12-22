// SQL SELECT 解析子模块：tail.
use super::super::ast::*;
use super::super::parser::{P, Tok};
pub(crate) fn split_system_table(name: &str) -> Option<(String, String)> {
    let (cat, tbl) = name.split_once('.')?;
    let cat_l = cat.to_ascii_lowercase();
    if cat_l == "information_schema" || cat_l == "pg_catalog" {
        Some((cat_l, tbl.to_ascii_lowercase()))
    } else {
        None
    }
}

/// ⭐ F66: 解 SELECT 尾部 ORDER BY / LIMIT / OFFSET (系统表与普通表共用子集).
#[allow(clippy::type_complexity)]
pub(crate) fn parse_select_tail(
    p: &mut P,
) -> Result<
    (
        Vec<(String, bool)>,
        Option<u32>,
        Option<u32>,
        Option<u16>,
        Option<u16>,
    ),
    String,
> {
    let mut order: Vec<(String, bool)> = Vec::new();
    if p.try_kw("ORDER") {
        p.kw("BY")?;
        loop {
            let col = p.ident()?;
            let desc = if p.try_kw("DESC") {
                true
            } else {
                p.try_kw("ASC");
                false
            };
            order.push((col, desc));
            if p.peek() == Some(&Tok::Comma) {
                p.next()?;
            } else {
                break;
            }
        }
    }
    let mut limit = None;
    let mut offset = None;
    let mut limit_param = None; // ⭐ PG 兼容: LIMIT $n → 参数索引 (bind 时填)
    let mut offset_param = None; // ⭐ PG 兼容: OFFSET $n → 参数索引
    if p.try_kw("LIMIT") {
        match p.next()? {
            Tok::Num(n) => {
                let a = n.parse::<u32>().map_err(|_| format!("bad LIMIT {n}"))?;
                // ⭐ F76: MySQL `LIMIT offset, count` 逗号形态
                if p.peek() == Some(&Tok::Comma) {
                    p.next()?;
                    match p.next()? {
                        Tok::Num(m) => {
                            offset = Some(a);
                            limit = Some(m.parse::<u32>().map_err(|_| format!("bad LIMIT {m}"))?);
                        }
                        Tok::Dollar(i) => {
                            offset = Some(a);
                            limit = Some(0);
                            limit_param = Some(i - 1); // 0-based 索引 (与 SqlValue::Param 一致)
                            p.next_param = p.next_param.max(i);
                        }
                        other => return Err(format!("expected LIMIT count, got {other:?}")),
                    }
                } else {
                    limit = Some(a);
                }
            }
            Tok::Dollar(i) => {
                p.next_param = p.next_param.max(i);
                limit = Some(0); // 占位, bind_params 用参数值填
                limit_param = Some(i - 1); // 0-based
            }
            other => return Err(format!("expected LIMIT count, got {other:?}")),
        }
    }
    if p.try_kw("OFFSET") {
        match p.next()? {
            Tok::Num(n) => offset = Some(n.parse::<u32>().map_err(|_| format!("bad OFFSET {n}"))?),
            Tok::Dollar(i) => {
                p.next_param = p.next_param.max(i);
                offset = Some(0); // 占位
                offset_param = Some(i - 1); // 0-based
            }
            other => return Err(format!("expected OFFSET count, got {other:?}")),
        }
    }
    Ok((order, limit, offset, limit_param, offset_param))
}

/// ⭐ F66: SHOW [FULL] TABLES [FROM db] / SHOW [FULL] COLUMNS FROM t [FROM db]
/// / SHOW DATABASES|SCHEMAS — MySQL 反射 (SQLAlchemy 方言走此路).
/// 复用 SystemQuery, catalog="__show__", table 编码具体类型.
pub(crate) fn parse_show(p: &mut P) -> Result<SqlStmt, String> {
    p.kw("SHOW")?;
    let full = p.try_kw("FULL");
    let mk = |table: &str, conds: Pred<Cond>| SqlStmt::SystemQuery {
        catalog: "__show__".to_string(),
        table: table.to_string(),
        cols: Vec::new(),
        conds,
        order: Vec::new(),
        limit: None,
        offset: None,
        limit_param: None,
        offset_param: None,
    };
    // 内部标记 __table__ = 单叶子谓词
    let table_leaf = |table: String| {
        Pred::Leaf(Cond {
            col: "__table__".to_string(),
            op: CmpOp::Eq,
            val: SqlValue::Str(table.into_bytes()),
            set: Vec::new(),
            is_null_check: false,
        })
    };
    if p.try_kw("TABLES") {
        // [FROM|IN db] 忽略库名 (仅 current_db); 尾部可有 FROM db
        if p.try_kw("FROM") || p.try_kw("IN") {
            let _ = p.ident()?;
        }
        p.done()?;
        Ok(mk(
            if full { "full_tables" } else { "tables" },
            Pred::And(Vec::new()),
        ))
    } else if p.try_kw("COLUMNS") || p.try_kw("FIELDS") {
        // FROM|IN t [FROM|IN db]
        if !(p.try_kw("FROM") || p.try_kw("IN")) {
            return Err("expected FROM after SHOW COLUMNS".into());
        }
        let mut table = p.table_ident()?;
        if p.try_kw("FROM") || p.try_kw("IN") {
            // ⭐ 审计新 P0-3: `SHOW COLUMNS FROM t FROM db` 的库限定曾被
            // `let _ = p.ident()` 静默丢弃 (恒查当前库). 拼成 `db.t` 交
            // worker normalize_stmt_tables 统一校验.
            let db = p.ident()?;
            table = format!("{db}.{table}");
        }
        p.done()?;
        Ok(mk(
            if full { "full_columns" } else { "columns" },
            table_leaf(table),
        ))
    } else if p.try_kw("DATABASES") || p.try_kw("SCHEMAS") {
        p.done()?;
        Ok(mk("databases", Pred::And(Vec::new())))
    } else if p.try_kw("CREATE") {
        // SHOW CREATE TABLE t — SQLAlchemy MySQL 方言从 DDL 解析列
        p.kw("TABLE")?;
        let table = p.table_ident()?;
        p.done()?;
        Ok(mk("create_table", table_leaf(table)))
    } else if p.try_kw("SEGMENT") {
        if !(p.try_kw("STATUS") || p.try_kw("STATS") || p.try_kw("STORE") || p.try_kw("STORES")) {
            return Err("expected STATUS/STATS/STORE after SHOW SEGMENT".into());
        }
        p.done()?;
        Ok(mk("segment_stats", Pred::And(Vec::new())))
    } else {
        // 其他 SHOW (STATUS/VARIABLES/…) → 空结果 stub (工具探测容错)
        // 吞剩余 token
        while p.peek().is_some() {
            p.i += 1;
        }
        Ok(mk("__empty__", Pred::And(Vec::new())))
    }
}

/// ⭐ F69: HAVING 谓词树 (OR<AND<NOT<primary; 叶子 = 输出列 label op val).
pub(crate) fn parse_having_or(p: &mut P) -> Result<Pred<Cond>, String> {
    let mut terms = vec![parse_having_and(p)?];
    while p.try_kw("OR") {
        terms.push(parse_having_and(p)?);
    }
    Ok(if terms.len() == 1 {
        terms.pop().unwrap()
    } else {
        Pred::Or(terms)
    })
}

pub(crate) fn parse_having_and(p: &mut P) -> Result<Pred<Cond>, String> {
    let mut terms = vec![parse_having_not(p)?];
    while p.try_kw("AND") {
        terms.push(parse_having_not(p)?);
    }
    Ok(if terms.len() == 1 {
        terms.pop().unwrap()
    } else {
        Pred::And(terms)
    })
}

pub(crate) fn parse_having_not(p: &mut P) -> Result<Pred<Cond>, String> {
    if p.try_kw("NOT") {
        p.enter_rec()?; // 递归深度保护：NOT 前缀
        let inner = parse_having_not(p)?;
        p.leave_rec();
        Ok(Pred::Not(Box::new(inner)))
    } else if p.peek() == Some(&Tok::LParen) {
        p.enter_rec()?; // 递归深度保护：括号嵌套
        p.next()?;
        let inner = parse_having_or(p)?;
        p.expect(&Tok::RParen, ")")?;
        p.leave_rec();
        Ok(inner)
    } else {
        // 叶子: label [聚合 (形态)] op val
        let mut label = p.ident()?;
        if p.peek() == Some(&Tok::LParen) {
            p.next()?;
            label = label.to_ascii_uppercase();
            label.push('(');
            if p.peek() == Some(&Tok::Star) {
                p.next()?;
                label.push('*');
            } else {
                label.push_str(&p.ident()?);
            }
            p.expect(&Tok::RParen, ")")?;
            label.push(')');
        }
        let op = p.cmp_op()?;
        let val = p.value()?;
        Ok(Pred::Leaf(Cond {
            col: label,
            op,
            val,
            set: Vec::new(),
            is_null_check: false,
        }))
    }
}
