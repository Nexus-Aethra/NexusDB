// 单比较谓词叶解析 (IN/BETWEEN/LIKE/IS NULL/JSONB ?).
use super::super::ast::*;
use super::super::parser::{P, Tok};
use super::const_fold::{const_cmp, fold_cond_arith};
use super::subquery::parse_paren_subselect;

/// ⭐ F69: 单个比较谓词 `col op val / IN / BETWEEN / LIKE`.
/// BETWEEN/LIKE desugar 产物 (多条) 包为 `And(vec![Leaf,..])`; 单条 → `Leaf`.
pub(crate) fn parse_where_atom(p: &mut P) -> Result<Pred<Cond>, String> {
    // ⭐ P0-1: 常量比较短路 — `1=1`/`0=1`/`'a'<'b'` (无列引用) → 恒真 (空 AND) /
    // 恒假 (空 OR). 恒假由 dispatch 短路返回空; 恒真由 normalize 消除.
    if matches!(p.peek(), Some(Tok::Num(_)) | Some(Tok::Str(_))) {
        let lhs = p.value()?;
        let op = match p.next()? {
            Tok::Eq => CmpOp::Eq,
            Tok::Gt => CmpOp::Gt,
            Tok::Ge => CmpOp::Ge,
            Tok::Lt => CmpOp::Lt,
            Tok::Le => CmpOp::Le,
            Tok::Ne => CmpOp::Ne,
            other => {
                return Err(format!(
                    "expected comparison operator after constant, got {other:?}"
                ));
            }
        };
        let rv = p.value()?;
        let rhs = fold_cond_arith(p, rv)?;
        let truthy = const_cmp(lhs, op, rhs)?;
        return Ok(if truthy {
            Pred::And(vec![])
        } else {
            Pred::Or(vec![])
        });
    }
    let mut conds: Vec<Cond> = Vec::new();
    let col = p.ident()?;
    // ⭐ F71: col [NOT] IN (...) — NOT IN 包 Pred::Not; 子查询与字面量列表两路
    let negated_in = p.try_kw("NOT");
    if p.try_kw("IN") {
        // ⭐ F71: IN (SELECT ...) → Subquery 占位 (dispatch 前折叠为 set)
        if p.peek_paren_select() {
            let stmt = parse_paren_subselect(p)?;
            let leaf = Pred::Leaf(Cond {
                col,
                op: CmpOp::In,
                val: SqlValue::Subquery(stmt),
                set: vec![],
                is_null_check: false,
            });
            return Ok(if negated_in {
                Pred::Not(Box::new(leaf))
            } else {
                leaf
            });
        }
        // 字面量列表
        p.expect(&Tok::LParen, "(")?;
        let mut set = Vec::new();
        loop {
            let v = p.value()?;
            set.push(v);
            match p.next()? {
                Tok::Comma => continue,
                Tok::RParen => break,
                other => return Err(format!("expected ',' or ')', got {other:?}")),
            }
        }
        if set.is_empty() {
            return Err("empty IN list".into());
        }
        sort_in_set(&mut set); // ⭐ F73: 大集合求值二分化
        let leaf = Pred::Leaf(Cond {
            col,
            op: CmpOp::In,
            val: SqlValue::Null,
            set,
            is_null_check: false,
        });
        return Ok(if negated_in {
            Pred::Not(Box::new(leaf))
        } else {
            leaf
        });
    } else if negated_in {
        return Err("expected IN after NOT".into());
    }
    if p.try_kw("BETWEEN") {
        // BETWEEN a AND b → col >= a AND col <= b (内部 AND 在此消费)
        let a = p.value()?;
        p.kw("AND")?;
        let b = p.value()?;
        if a == SqlValue::Null || b == SqlValue::Null {
            return Err("NULL is not a valid comparison bound".into());
        }
        conds.push(Cond {
            col: col.clone(),
            op: CmpOp::Ge,
            val: a,
            set: vec![],
            is_null_check: false,
        });
        conds.push(Cond {
            col,
            op: CmpOp::Le,
            val: b,
            set: vec![],
            is_null_check: false,
        });
    } else if p.try_kw("LIKE") {
        // 仅前缀模式 'p%' → [p, p+1) 字节范围 (与 starts_with 精确等价);
        // 无 '%' → 等值; 其它模式报错 (v1)
        let SqlValue::Str(pat) = p.value()? else {
            return Err("LIKE pattern must be a string".into());
        };
        let pct = pat.iter().position(|&b| b == b'%');
        match pct {
            None => {
                // ⭐ 审计 P3 (2026-10-17): 含 `_` 通配符却无 `%` 时, 旧实现按
                // **字面量等值**处理 → `a_c` 匹配不到任何行 (静默空集), 用户
                // 以为"没有数据"而不是"这个模式不支持". v1 不支持 `_`, 显式报错.
                if pat.contains(&b'_') {
                    return Err(
                        "LIKE '_' wildcard is not supported (v1: use 'abc%' prefix patterns)"
                            .into(),
                    );
                }
                conds.push(Cond {
                    col,
                    op: CmpOp::Eq,
                    val: SqlValue::Str(pat),
                    set: vec![],
                    is_null_check: false,
                });
            }
            Some(i) if i == pat.len() - 1 => {
                let prefix = pat[..i].to_vec();
                // 前缀里含 `_` 同样不支持 (字节区间法按字面量比较, 会漏匹配)
                if prefix.contains(&b'_') {
                    return Err(
                        "LIKE '_' wildcard is not supported (v1: use 'abc%' prefix patterns)"
                            .into(),
                    );
                }
                if prefix.is_empty() {
                    // LIKE '%' = 恒真, 不产条件
                } else {
                    conds.push(Cond {
                        col: col.clone(),
                        op: CmpOp::Ge,
                        val: SqlValue::Str(prefix.clone()),
                        set: vec![],
                        is_null_check: false,
                    });
                    // 上界 = 前缀末个非 0xFF 字节 +1 截断; 全 0xFF → 无上界
                    let mut hi = prefix;
                    while hi.last() == Some(&0xFF) {
                        hi.pop();
                    }
                    if let Some(last) = hi.last_mut() {
                        *last += 1;
                        conds.push(Cond {
                            col,
                            op: CmpOp::Lt,
                            val: SqlValue::Str(hi),
                            set: vec![],
                            is_null_check: false,
                        });
                    }
                }
            }
            _ => return Err("LIKE supports only prefix patterns ('abc%')".into()),
        }
    } else if p.try_kw("IS") {
        // ⭐ compat: `col IS [NOT] NULL` — desugar 为 col = NULL / col <> NULL
        let not = p.try_kw("NOT");
        p.kw("NULL")?;
        let leaf = Pred::Leaf(Cond {
            col,
            op: if not { CmpOp::Ne } else { CmpOp::Eq },
            val: SqlValue::Null,
            set: vec![],
            is_null_check: true,
        });
        return Ok(leaf);
    } else {
        // ⭐ compat: `j ? 'key'` — 操作符位置 `?` → JSONB 存在 (值位置 `?` 仍为
        // prepared 占位符, 由 p.value() 处理). v1: 键须字面量 (Str/Int), 纯残余过滤.
        if p.peek() == Some(&Tok::Question) {
            p.next()?;
            let key = p.value()?;
            if key == SqlValue::Null || matches!(key, SqlValue::ColRef(_) | SqlValue::Subquery(_)) {
                return Err("JSONB '?' key must be a literal".into());
            }
            conds.push(Cond {
                col,
                op: CmpOp::JsonExists,
                val: key,
                set: vec![],
                is_null_check: false,
            });
        } else {
            let op = match p.next()? {
                Tok::Eq => CmpOp::Eq,
                Tok::Gt => CmpOp::Gt,
                Tok::Ge => CmpOp::Ge,
                Tok::Lt => CmpOp::Lt,
                Tok::Le => CmpOp::Le,
                Tok::Ne => CmpOp::Ne,
                other => return Err(format!("expected comparison operator, got {other:?}")),
            };
            // ⭐ F71: col op (SELECT ...) — 标量子查询 (dispatch 前折叠为常量)
            if p.peek_paren_select() {
                let stmt = parse_paren_subselect(p)?;
                return Ok(Pred::Leaf(Cond {
                    col,
                    op,
                    val: SqlValue::Subquery(stmt),
                    set: vec![],
                    is_null_check: false,
                }));
            }
            // ⭐ F74: col op ident (非 NULL) → ColRef (关联子查询相关列; decorrelate 前收集)
            // ⭐ F80: 但排除字面量前导关键字 (NULL/TRUE/FALSE 及 DATE|TIME|TIMESTAMP|DATETIME '...'),
            //   它们应落到 value() 解析为字面量而非列引用.
            if let Some(Tok::Ident(s)) = p.peek()
                && !matches!(
                    s.to_ascii_uppercase().as_str(),
                    "NULL" | "TRUE" | "FALSE" | "DATE" | "TIME" | "TIMESTAMP" | "DATETIME"
                )
            {
                let rhs = p.ident()?;
                return Ok(Pred::Leaf(Cond {
                    col,
                    op,
                    val: SqlValue::ColRef(rhs),
                    set: vec![],
                    is_null_check: false,
                }));
            }
            // ⭐ P0-1: 字面量算术折叠 (`a = 1+2` → `a = 3`)
            let rv = p.value()?;
            let val = fold_cond_arith(p, rv)?;
            conds.push(Cond {
                col,
                op,
                val,
                set: vec![],
                is_null_check: false,
            });
        }
    }
    // 单条 → Leaf; 多条 (BETWEEN/LIKE desugar) → And; 空 (LIKE '%') → 恒真
    Ok(match conds.len() {
        1 => Pred::Leaf(conds.pop().unwrap()),
        _ => Pred::And(conds.into_iter().map(Pred::Leaf).collect()),
    })
}
