use super::super::*;

pub(crate) fn sql_join_resolve(ctx: &SqlJoinCtx, qc: &QualCol) -> Result<(usize, u16), String> {
    match &qc.qualifier {
        Some(q) => {
            let ti = ctx
                .tables
                .iter()
                .position(|t| t.alias.eq_ignore_ascii_case(q))
                .ok_or_else(|| format!("unknown table qualifier '{q}'"))?;
            let sc = ctx.tables[ti].schema.as_ref().expect("schema ready");
            sc.col_by_name(&qc.col)
                .map(|i| (ti, i))
                .ok_or_else(|| format!("unknown column '{}.{}'", q, qc.col))
        }
        None => {
            let mut found: Option<(usize, u16)> = None;
            for (ti, t) in ctx.tables.iter().enumerate() {
                let sc = t.schema.as_ref().expect("schema ready");
                if let Some(i) = sc.col_by_name(&qc.col) {
                    if found.is_some() {
                        return Err(format!("ambiguous column '{}' (qualify it)", qc.col));
                    }
                    found = Some((ti, i));
                }
            }
            found.ok_or_else(|| format!("unknown column '{}'", qc.col))
        }
    }
}

/// ⭐ F68 (JOIN): ON 操作数解析 (未限定名优先前序表, 支持 USING 糖糖).
/// rt = 本次新表下标; 限定名 → 常规解析; 未限定 → tables[0..rt] 取最后一个, 否则 rt.
pub(crate) fn sql_join_resolve_on(
    ctx: &SqlJoinCtx,
    qc: &QualCol,
    rt: usize,
) -> Result<(usize, u16), String> {
    if qc.qualifier.is_some() {
        return sql_join_resolve(ctx, qc);
    }
    let mut found: Option<(usize, u16)> = None;
    for (ti, table) in ctx.tables.iter().enumerate().take(rt) {
        let sc = table.schema.as_ref().expect("schema ready");
        if let Some(i) = sc.col_by_name(&qc.col) {
            found = Some((ti, i));
        }
    }
    if found.is_none() {
        let sc = ctx.tables[rt].schema.as_ref().expect("schema ready");
        if let Some(i) = sc.col_by_name(&qc.col) {
            found = Some((rt, i));
        }
    }
    found.ok_or_else(|| format!("unknown column '{}'", qc.col))
}

/// ⭐ F68 (JOIN): 规划 — 校验所有限定名 + 算每表下推投影列 (含 items/on/where/order 引用).
/// 返回每表 proj (items 空 `*` → 各表全列). 同时校验每个 ON 等值恰好引用本次新表.
pub(crate) fn sql_join_plan(ctx: &SqlJoinCtx) -> Result<Vec<Vec<u16>>, String> {
    let n = ctx.tables.len();
    let mut sets: Vec<std::collections::BTreeSet<u16>> = vec![Default::default(); n];
    // ON 键/残余 (并校验 Eq 引用新表)
    for (ji, jc) in ctx.joins.iter().enumerate() {
        let rt = ji + 1;
        for on in &jc.on {
            match on {
                sql::OnPred::Eq(l, r) => {
                    let (lt, li) = sql_join_resolve_on(ctx, l, rt)?;
                    let (rtt, ri) = sql_join_resolve_on(ctx, r, rt)?;
                    let one_new = (lt == rt) ^ (rtt == rt);
                    if !one_new {
                        return Err("JOIN ON equality must reference the joined table".into());
                    }
                    sets[lt].insert(li);
                    sets[rtt].insert(ri);
                }
                sql::OnPred::Cmp { left, right, .. } => {
                    let (lt, li) = sql_join_resolve_on(ctx, left, rt)?;
                    let (rt2, ri) = sql_join_resolve_on(ctx, right, rt)?;
                    sets[lt].insert(li);
                    sets[rt2].insert(ri);
                }
            }
        }
    }
    // 投影项
    if ctx.items.is_empty() {
        // ⭐ JOIN 内部列定位 (ON/行重建) 需全列 proj; 隐藏/已删列在渲染输出段过滤
        for (ti, t) in ctx.tables.iter().enumerate() {
            let sc = t.schema.as_ref().expect("schema ready");
            for i in 0..sc.columns.len() as u16 {
                sets[ti].insert(i);
            }
        }
    } else {
        for it in &ctx.items {
            let JoinItem::Col(qc) = it;
            let (ti, i) = sql_join_resolve(ctx, qc)?;
            sets[ti].insert(i);
        }
    }
    // WHERE / ORDER 引用列
    for c in ctx.conds.leaves() {
        let (ti, i) = sql_join_resolve(ctx, &c.col)?;
        sets[ti].insert(i);
    }
    for (qc, _) in &ctx.order {
        let (ti, i) = sql_join_resolve(ctx, qc)?;
        sets[ti].insert(i);
    }
    Ok(sets.into_iter().map(|s| s.into_iter().collect()).collect())
}
