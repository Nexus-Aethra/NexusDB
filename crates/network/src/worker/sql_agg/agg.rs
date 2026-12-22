use super::expr::*;
use super::*;

pub(crate) fn encode_col_key_into(key: &mut Vec<u8>, v: &ColValue) {
    match v {
        ColValue::Null => key.push(0u8),
        ColValue::I64(x) => {
            key.push(1u8);
            key.extend_from_slice(&((*x as u64) ^ (1u64 << 63)).to_be_bytes());
        }
        ColValue::F64(x) => {
            key.push(2u8);
            key.extend_from_slice(&x.to_bits().to_be_bytes());
        }
        ColValue::Bytes(b) => {
            key.push(3u8);
            key.extend_from_slice(&(b.len() as u32).to_be_bytes());
            key.extend_from_slice(b);
        }
        // ⭐ F81: Decimal (tag 4 + 16B i128 LE); 同列同 scale → 定标整数唯一
        ColValue::Decimal(x, _) => {
            key.push(4u8);
            key.extend_from_slice(&x.to_le_bytes());
        }
    }
}

pub(crate) fn encode_col_key(v: &ColValue) -> Vec<u8> {
    let mut k = Vec::new();
    encode_col_key_into(&mut k, v);
    k
}

pub(crate) fn materialize_agg_groups(
    spec: &AggSpec,
    rows: Vec<Vec<ColValue>>,
    offset: u32,
    limit: Option<u32>,
) -> MatResult {
    // 分桶: 组键 = 各列保序编码级联 (NULL 归一组, 0x00 标记); BTreeMap =
    // 无 ORDER BY 时输出按组键序 (确定性)
    let mut buckets: std::collections::BTreeMap<Vec<u8>, (Vec<ColValue>, Vec<Accum>)> =
        std::collections::BTreeMap::new();
    let new_accums = |first_row: &[ColValue]| -> Vec<Accum> {
        let _ = first_row;
        spec.items
            .iter()
            .map(|it| match &it.kind {
                AggItemKind::Col(_) => Accum::CountStar(0), // 占位不用 (代表值直出)
                AggItemKind::Agg {
                    func,
                    arg,
                    distinct,
                } => {
                    // ⭐ F81: 直接传 out_ty (含 Decimal{scale}), 让 Accum 选 SumDec/SumF/SumI
                    Accum::new(*func, arg.is_none(), Some(it.out_ty), *distinct)
                }
            })
            .collect()
    };
    // 无 group_by = 全表单桶 (空表也输出一行 — PG 语义)
    if spec.group_idx.is_empty() {
        buckets.insert(Vec::new(), (Vec::new(), new_accums(&[])));
    }
    // 复用组键缓冲: 已有组零分配; 仅新组克隆 key 并保存代表列值 (只存
    // 输出项对应的 Col 值, 不再整行 clone).
    let mut key_buf: Vec<u8> = Vec::new();
    for values in &rows {
        key_buf.clear();
        for &gi in &spec.group_idx {
            // 自包含类型标记编码 (只求相等性 + 确定序; 代表值另存)
            encode_col_key_into(&mut key_buf, &values[gi as usize]);
        }
        let entry = match buckets.get_mut(&key_buf) {
            Some(entry) => entry,
            None => {
                if buckets.len() >= AGG_MAX_GROUPS {
                    return Err("too many groups (limit 65536)".into());
                }
                let rep: Vec<ColValue> = spec
                    .items
                    .iter()
                    .map(|it| match &it.kind {
                        AggItemKind::Col(ci) => {
                            values.get(*ci as usize).cloned().unwrap_or(ColValue::Null)
                        }
                        AggItemKind::Agg { .. } => ColValue::Null,
                    })
                    .collect();
                let accums = new_accums(values);
                buckets.insert(key_buf.clone(), (rep, accums));
                buckets.get_mut(&key_buf).expect("just inserted")
            }
        };
        for (it, acc) in spec.items.iter().zip(entry.1.iter_mut()) {
            if let AggItemKind::Agg { arg, .. } = &it.kind {
                // ⭐ F78: arg=Some → 逐行求值 (裸列/字面量/算术); None(COUNT(*)) → 常量 1
                match arg {
                    Some(e) => {
                        let v = eval_bound_expr(e, values);
                        acc.feed(&v)?;
                    }
                    None => acc.feed(&ColValue::I64(1))?,
                }
            }
        }
    }
    // 桶 → 输出行 (materialize)
    let mut out: Vec<Vec<ColValue>> = Vec::with_capacity(buckets.len());
    for (_, (rep, accums)) in buckets {
        let mut row = Vec::with_capacity(spec.items.len());
        let mut accums = accums.into_iter();
        let mut rep = rep.into_iter();
        for it in &spec.items {
            match &it.kind {
                AggItemKind::Col(_) => {
                    accums.next(); // 跳过占位累加器
                    row.push(rep.next().unwrap_or(ColValue::Null));
                }
                AggItemKind::Agg { .. } => {
                    rep.next(); // 跳过代表值占位
                    row.push(accums.next().expect("accum 与 items 同长").finish());
                }
            }
        }
        out.push(row);
    }
    // HAVING (输出列比较; ⭐ F69 递归 AND/OR/NOT)
    out.retain(|row| eval_having_pred(row, &spec.having));
    // ORDER BY 输出列
    if !spec.order.is_empty() {
        out.sort_by(|a, b| {
            for (idx, desc) in &spec.order {
                let ord = cmp_colvalue(&a[*idx], &b[*idx]);
                if !ord.is_eq() {
                    return if *desc { ord.reverse() } else { ord };
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    // OFFSET / LIMIT
    let start = (offset as usize).min(out.len());
    let end = match limit {
        Some(l) => (start + l as usize).min(out.len()),
        None => out.len(),
    };
    // 合成结果集 (render_sql_count 同源路径, 三门面统一)
    let cols: Vec<(String, ColType)> = spec
        .items
        .iter()
        .map(|it| (it.label.clone(), it.out_ty))
        .collect();
    // move 切片: 避免 out[start..end].to_vec() 的二次整行拷贝.
    let rows: Vec<Vec<ColValue>> = out.into_iter().skip(start).take(end - start).collect();
    Ok((cols, rows))
}

/// SELECT 聚合完成渲染: (val, pk) 排序 → 覆盖重建或 decode → 残余过滤
/// → ⭐ S2: ORDER BY → OFFSET → LIMIT → 投影/COUNT 结果集.
/// (⭐ O3: 早停时提前调用, agg.rows 取走清空)
pub(crate) fn render_select_agg(
    proto: ProtocolKind,
    binary: bool,
    agg: &mut SqlSelectAgg,
) -> Vec<u8> {
    match materialize_select_agg(agg) {
        Ok((cols, rows)) => {
            let cref: Vec<(&str, ColType)> = cols.iter().map(|(n, t)| (n.as_str(), *t)).collect();
            sql_rows_bytes(proto, binary, &cref, &rows)
        }
        Err(e) => sql_err_bytes(proto, &e),
    }
}

/// ⭐ F71: SELECT 完成点物化 (不渲染) — 返回最终投影列定义 + 行集.
/// 供子查询捕获 (materialize) 与正常渲染 (render_select_agg) 共用.
pub(crate) fn materialize_select_agg(agg: &mut SqlSelectAgg) -> MatResult {
    if let Some(e) = agg.error.take() {
        return Err(e);
    }
    // 全局序: (索引值, pk); 残余过滤全条件 (下推界是超集, 过滤幂等)
    // ⭐ P0-2: 投影下推路径 — shard 只回 down_proj 列 (无 (val,pk) 排序键,
    // 仅简单 SELECT 启用: order 空/无聚合/无 COUNT). 行展开回全列 (未下推列 = NULL,
    // down_proj 契约已含过滤/排序/投影所需列) 后走既有过滤/投影逻辑.
    let mut out_rows: Vec<Vec<ColValue>> = Vec::new();
    // ⭐ 审计 P2 (2026-10-17): COUNT(*) 只需计数, 不必物化行 (原实现把全部
    // 命中行堆进 out_rows 再取 len — 大表 COUNT 白白吃内存).
    // agg_spec (GROUP BY/聚合) 优先, 与下方分支顺序一致.
    let count_only = agg.count && agg.agg_spec.is_none();
    let mut counted: usize = 0;
    if !agg.down_proj.is_empty() {
        let n = agg.schema.columns.len();
        let plain = std::mem::take(&mut agg.plain_rows);
        // 全列按 schema 序 (常见 SELECT *) → 免 vec![Null; n] 重建, 直接复用 plain;
        // 其余投影用 move 填槽, 避免逐列 clone.
        let mut full: Vec<Vec<ColValue>> = if agg.down_proj.len() == n
            && agg
                .down_proj
                .iter()
                .enumerate()
                .all(|(k, &ci)| ci as usize == k)
        {
            plain
        } else {
            plain
                .into_iter()
                .map(|row| {
                    let mut values = vec![ColValue::Null; n];
                    for (&ci, v) in agg.down_proj.iter().zip(row) {
                        values[ci as usize] = v;
                    }
                    values
                })
                .collect()
        };
        // ⭐ P0-2: 按 pk 排序 — 与 TableScan 全局 (val,pk) 序一致 (无 ORDER 默认 pk 序;
        // LIMIT 无 ORDER 语义 = 全局 pk 序前 N). pk 列由 row_cols 契约保证已下推.
        full.sort_by(|a, b| sql_order_cmp(a, b, &[(agg.schema.pk_col, false)]));
        // early_cut 仅在已消排或 order 空时可用; down_proj 分支已按 pk 升序
        // 排序, 因此 ORDER BY pk ASC 视为已消排. 其余 ORDER BY 必须先收集
        // 全部行再排序 (与下方 Index/TableScan 路径一致).
        let pk_order =
            agg.order.len() == 1 && !agg.order[0].1 && agg.order[0].0 == agg.schema.pk_col;
        let order_sorted = agg.order.is_empty() || agg.sorted || pk_order;
        let early_cut: Option<usize> = if agg.count || !order_sorted || agg.agg_spec.is_some() {
            None
        } else {
            agg.limit.map(|l| (l + agg.offset) as usize)
        };
        for values in full {
            if eval_pred(&agg.schema, &values, &agg.conds) {
                if count_only {
                    counted += 1;
                    continue;
                }
                out_rows.push(values);
                if let Some(cut) = early_cut
                    && out_rows.len() >= cut
                {
                    break;
                }
            }
        }
    } else {
        let mut rows = std::mem::take(&mut agg.rows);
        rows.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        // ⭐ 修复: OR→IndexUnion 分支区间可能重叠 → 同一 (索引值, pk) 条目
        // 可能从多个分支重复回传. 排序后重复项相邻, 先去重再做残余过滤/
        // 早停/排序/分页, 保证 ORDER BY/LIMIT/OFFSET 语义与单分支一致.
        rows.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
        // ⭐ M2b: sorted=true 时行序已按 (val,pk) 索引序排列 (= ORDER BY 序),
        // 残余过滤不破坏相对顺序 → 过滤后取前 limit+offset 即可早停.
        // (未消排的排序必须全量收集后再 sql_order_cmp, 禁用 early_cut.)
        let early_cut: Option<usize> =
            if agg.count || (!agg.order.is_empty() && !agg.sorted) || agg.agg_spec.is_some() {
                None
            } else {
                agg.limit.map(|l| (l + agg.offset) as usize)
            };
        for (val, pk, rb) in &rows {
            let decoded = if let Some((idx_col, pk_col)) = agg.cover {
                let n = agg.schema.columns.len();
                let iv = col_from_ordered_bytes(agg.schema.columns[idx_col as usize].ty, val);
                let pv = col_from_ordered_bytes(agg.schema.columns[pk_col as usize].ty, pk);
                match (iv, pv) {
                    (Some(iv), Some(pv)) => {
                        let mut values = vec![ColValue::Null; n];
                        values[idx_col as usize] = iv;
                        values[pk_col as usize] = pv;
                        Ok(values)
                    }
                    _ => Err("bad covered index entry".to_string()),
                }
            } else {
                storage::row::decode_row(&agg.schema, rb).map_err(|e| e.to_string())
            };
            let values = decoded?;
            if eval_pred(&agg.schema, &values, &agg.conds) {
                if count_only {
                    counted += 1;
                    continue;
                }
                out_rows.push(values);
                if let Some(cut) = early_cut
                    && out_rows.len() >= cut
                {
                    break;
                }
            }
        }
    }
    // ⭐ 审计 P2 (2026-10-17): 结果集内存护栏 — 无 LIMIT 的大表 ORDER BY /
    // 大结果集渲染会把 worker 内存吃穿 (OOM). 与 JOIN_MAX_ROWS 同款处理.
    if out_rows.len() > SELECT_MAX_ROWS {
        return Err(format!(
            "result set too large (limit {SELECT_MAX_ROWS} rows); add LIMIT or narrow WHERE"
        ));
    }
    // ⭐ G2: 广义聚合
    if let Some(spec) = agg.agg_spec.take() {
        return materialize_agg_groups(&spec, out_rows, agg.offset, agg.limit);
    }
    // ⭐ S2: COUNT(*)
    if count_only {
        return Ok((
            vec![("COUNT(*)".to_string(), ColType::I64)],
            vec![vec![ColValue::I64(counted as i64)]],
        ));
    }
    // ⭐ M2b: 排序消排 — sorted=true 时 out_rows 已按索引序 (= ORDER BY 序),
    // 残余过滤不破坏相对顺序 → 免 sql_order_cmp 全量排序.
    if !agg.order.is_empty() && !agg.sorted {
        out_rows.sort_by(|a, b| sql_order_cmp(a, b, &agg.order));
    }
    let start = (agg.offset as usize).min(out_rows.len());
    let end = match agg.limit {
        Some(l) => (start + l as usize).min(out_rows.len()),
        None => out_rows.len(),
    };
    // 投影到输出列 (与 render_sql_rows 同义); ⭐ F76: out_names 有则用作列名 (AS 别名).
    // ⭐ compat: 含表达式投影 (JSONB 求值) → 逐行构建输出.
    let (cols, proj_rows): (Vec<(String, ColType)>, Vec<Vec<ColValue>>) =
        if agg.expr_proj.iter().any(|o| o.is_some()) {
            let mut cols: Vec<(String, ColType)> = Vec::new();
            let mut rows: Vec<Vec<ColValue>> = Vec::new();
            for r in &out_rows[start..end] {
                let (c, v) =
                    project_output_row(&agg.schema, &agg.proj, &agg.expr_proj, &agg.out_names, r);
                if cols.is_empty() {
                    cols = c;
                }
                rows.push(v);
            }
            (cols, rows)
        } else {
            let cols: Vec<(String, ColType)> = agg
                .proj
                .iter()
                .enumerate()
                .map(|(k, &i)| {
                    let c = &agg.schema.columns[i as usize];
                    let name = agg
                        .out_names
                        .get(k)
                        .and_then(|o| o.clone())
                        .unwrap_or_else(|| c.name.clone());
                    (name, c.ty)
                })
                .collect();
            let proj_rows: Vec<Vec<ColValue>> = if agg.proj.len() == agg.schema.columns.len()
                && agg.proj.iter().enumerate().all(|(k, &i)| i as usize == k)
            {
                // 全列投影 (常见 SELECT *): 直接 move 选中行, 免逐列 clone.
                out_rows.into_iter().skip(start).take(end - start).collect()
            } else {
                out_rows[start..end]
                    .iter()
                    .map(|r| agg.proj.iter().map(|&i| r[i as usize].clone()).collect())
                    .collect()
            };
            (cols, proj_rows)
        };
    Ok((cols, proj_rows))
}

// =====================================================================
// ⭐ Z2 (MySQL wire 门面): 帧循环 — 握手/登录状态机 + COM_QUERY
// =====================================================================
