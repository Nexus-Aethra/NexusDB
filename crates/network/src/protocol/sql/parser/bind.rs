//! SQL 预处理参数绑定 (从 parser.rs 拆出).
//! 职责: 深拷贝模板并将 Param(i) 替换为实际参数值.
use super::super::ast::*;
use super::prepared::resolve_limit;

/// ⭐ P1: 参数绑定 — 深拷贝模板, 替换全部 Param(i) 为 params[i].
/// 个数不符/越界/params 内含 Param 报错.
pub fn bind_params(stmt: &SqlStmt, params: &[SqlValue]) -> Result<SqlStmt, String> {
    if params.iter().any(|v| matches!(v, SqlValue::Param(_))) {
        return Err("bind value cannot be a placeholder".into());
    }
    let subst = |v: &SqlValue| -> Result<SqlValue, String> {
        match v {
            SqlValue::Param(i) => params
                .get(*i as usize)
                .cloned()
                .ok_or_else(|| format!("missing parameter {}", i + 1)),
            // ⭐ F71: 子查询内层递归绑定 (占位符编号全局连续, 同一 params)
            SqlValue::Subquery(s) => Ok(SqlValue::Subquery(Box::new(bind_params(s, params)?))),
            // ⭐ F74: 列引用原样 (decorrelate 前不参与绑定)
            SqlValue::ColRef(_) => Ok(v.clone()),
            other => Ok(other.clone()),
        }
    };
    let bind_cond = |c: &Cond| -> Result<Cond, String> {
        let mut set = c.set.iter().map(&subst).collect::<Result<Vec<_>, _>>()?;
        if c.op == CmpOp::In {
            sort_in_set(&mut set);
        }
        Ok(Cond {
            col: c.col.clone(),
            op: c.op,
            val: subst(&c.val)?,
            set,
            is_null_check: c.is_null_check,
        })
    };
    let bind_conds = |pred: &Pred<Cond>| -> Result<Pred<Cond>, String> { pred.try_map(&bind_cond) };
    Ok(match stmt {
        SqlStmt::Insert { table, cols, rows } => SqlStmt::Insert {
            table: table.clone(),
            cols: cols.clone(),
            rows: rows
                .iter()
                .map(|r| r.iter().map(&subst).collect::<Result<_, _>>())
                .collect::<Result<_, _>>()?,
        },
        SqlStmt::Select {
            table,
            items,
            conds,
            limit,
            order,
            offset,
            group_by,
            having,
            limit_param,
            offset_param,
        } => SqlStmt::Select {
            table: table.clone(),
            items: items.clone(),
            conds: bind_conds(conds)?,
            limit: resolve_limit(*limit, *limit_param, params)?,
            order: order.clone(),
            offset: resolve_limit(*offset, *offset_param, params)?,
            group_by: group_by.clone(),
            having: bind_conds(having)?,
            limit_param: None,
            offset_param: None,
        },
        SqlStmt::Delete { table, conds } => SqlStmt::Delete {
            table: table.clone(),
            conds: bind_conds(conds)?,
        },
        SqlStmt::Update { table, sets, conds } => SqlStmt::Update {
            table: table.clone(),
            sets: sets
                .iter()
                .map(|(c, v)| Ok::<_, String>((c.clone(), subst(v)?)))
                .collect::<Result<_, _>>()?,
            conds: bind_conds(conds)?,
        },
        // ⭐ F67/F68 (JOIN): 替换 WHERE 限定条件里的占位符 (ON/from/joins 无字面量)
        SqlStmt::SelectJoin {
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
        } => {
            SqlStmt::SelectJoin {
                from: from.clone(),
                // ⭐ F75: 派生表内层递归绑定
                from_inner: match from_inner {
                    Some(s) => Some(Box::new(bind_params(s, params)?)),
                    None => None,
                },
                joins: joins.clone(),
                items: items.clone(),
                conds: conds.try_map(&|c: &JoinCond| {
                    let mut set = c.set.iter().map(&subst).collect::<Result<Vec<_>, _>>()?;
                    if c.op == CmpOp::In {
                        sort_in_set(&mut set);
                    }
                    Ok::<_, String>(JoinCond {
                        col: c.col.clone(),
                        op: c.op,
                        val: subst(&c.val)?,
                        set,
                        is_null_check: c.is_null_check,
                    })
                })?,
                order: order.clone(),
                limit: resolve_limit(*limit, *limit_param, params)?,
                offset: resolve_limit(*offset, *offset_param, params)?,
                limit_param: None,
                offset_param: None,
            }
        }
        // ⭐ F72: 派生表 — 内层递归绑定 + 外层 WHERE 绑定
        SqlStmt::SelectDerived {
            inner,
            alias,
            items,
            conds,
            order,
            limit,
            offset,
            limit_param,
            offset_param,
        } => SqlStmt::SelectDerived {
            inner: Box::new(bind_params(inner, params)?),
            alias: alias.clone(),
            items: items.clone(),
            conds: bind_conds(conds)?,
            order: order.clone(),
            limit: resolve_limit(*limit, *limit_param, params)?,
            offset: resolve_limit(*offset, *offset_param, params)?,
            limit_param: None,
            offset_param: None,
        },
        // ⭐ PG 兼容: SELECT EXISTS — 内层 (SystemQuery) 递归绑定 $n
        SqlStmt::ExistsStub { inner } => SqlStmt::ExistsStub {
            inner: Box::new(bind_params(inner, params)?),
        },
        // ⭐ F66: 系统表查询 — WHERE 条件支持 $n (migrator 探测)
        SqlStmt::SystemQuery {
            catalog,
            table,
            cols,
            conds,
            order,
            limit,
            offset,
            limit_param,
            offset_param,
        } => SqlStmt::SystemQuery {
            catalog: catalog.clone(),
            table: table.clone(),
            cols: cols.clone(),
            conds: bind_conds(conds)?,
            order: order.clone(),
            limit: resolve_limit(*limit, *limit_param, params)?,
            offset: resolve_limit(*offset, *offset_param, params)?,
            limit_param: None,
            offset_param: None,
        },
        // 无参数位的语句原样克隆
        other => other.clone(),
    })
}
