use super::super::*;
use super::plan::sql_join_resolve;

/// 与 join_key 编码字节完全一致, 但直接写入目标缓冲, 省去逐段临时 Vec.
fn join_key_append(key: &mut Vec<u8>, cv: &ColValue) -> bool {
    match cv {
        ColValue::Null => return false,
        ColValue::I64(i) => {
            key.extend_from_slice(&9u32.to_le_bytes());
            key.push(0);
            key.extend_from_slice(&i.to_le_bytes());
        }
        ColValue::F64(f) => {
            key.extend_from_slice(&9u32.to_le_bytes());
            key.push(1);
            key.extend_from_slice(&f.to_bits().to_le_bytes());
        }
        ColValue::Bytes(b) => {
            key.extend_from_slice(&((1 + b.len()) as u32).to_le_bytes());
            key.push(2);
            key.extend_from_slice(b);
        }
        // ⭐ F81: Decimal join key (tag 3 + 16B i128 LE)
        ColValue::Decimal(x, _) => {
            key.extend_from_slice(&17u32.to_le_bytes());
            key.push(3);
            key.extend_from_slice(&x.to_le_bytes());
        }
    }
    true
}

/// ⭐ F68 (JOIN): 复用缓冲构建组合键 — 清空 key 后按给定位置序追加各列;
/// 任一 NULL → false (key 清空, 不匹配). 供探测循环避免逐行分配.
pub(crate) fn join_key_multi_into(
    key: &mut Vec<u8>,
    row: &[ColValue],
    positions: impl Iterator<Item = usize>,
) -> bool {
    key.clear();
    for p in positions {
        if !join_key_append(key, &row[p]) {
            key.clear();
            return false;
        }
    }
    true
}

/// ⭐ F68 (JOIN): 组合键 — 按给定位置序拼接各列 join_key; 任一 NULL → None (不匹配).
pub(crate) fn join_key_multi(
    row: &[ColValue],
    positions: impl Iterator<Item = usize>,
) -> Option<Vec<u8>> {
    let mut key = Vec::new();
    join_key_multi_into(&mut key, row, positions).then_some(key)
}

/// ⭐ F67 (JOIN): join key 规范化字节 (类型 tag + 值; NULL → None 不匹配).
pub(crate) fn join_key(cv: &ColValue) -> Option<Vec<u8>> {
    match cv {
        ColValue::Null => None,
        ColValue::I64(i) => {
            let mut k = Vec::with_capacity(9);
            k.push(0);
            k.extend_from_slice(&i.to_le_bytes());
            Some(k)
        }
        ColValue::F64(f) => {
            let mut k = Vec::with_capacity(9);
            k.push(1);
            k.extend_from_slice(&f.to_bits().to_le_bytes());
            Some(k)
        }
        ColValue::Bytes(b) => {
            let mut k = Vec::with_capacity(1 + b.len());
            k.push(2);
            k.extend_from_slice(b);
            Some(k)
        }
        // ⭐ F81: Decimal join key (tag 3 + 16B i128 LE)
        ColValue::Decimal(x, _) => {
            let mut k = Vec::with_capacity(17);
            k.push(3);
            k.extend_from_slice(&x.to_le_bytes());
            Some(k)
        }
    }
}

/// ⭐ F67 (JOIN): 单条 WHERE 残余判定 (SQL 三值逻辑).
pub(super) fn join_cond_pass_nullable(cv: &ColValue, cond: &JoinCond) -> Option<bool> {
    use std::cmp::Ordering;
    if cond.is_null_check {
        return Some(match cond.op {
            CmpOp::Eq => *cv == ColValue::Null,
            CmpOp::Ne => *cv != ColValue::Null,
            _ => false,
        });
    }
    if cond.op == CmpOp::In {
        if *cv == ColValue::Null {
            return None;
        }
        let mut has_null = false;
        for v in &cond.set {
            if matches!(v, SqlValue::Null) {
                has_null = true;
                continue;
            }
            if sql_cmp(cv, v) == Some(Ordering::Equal) {
                return Some(true);
            }
        }
        return if has_null { None } else { Some(false) };
    }
    if matches!(cond.val, SqlValue::Null) {
        return None;
    }
    if cond.op == CmpOp::JsonExists {
        let key = sql_to_col(ColType::Str, &cond.val).unwrap_or(ColValue::Null);
        return Some(eval_json_exists(cv, &key));
    }
    sql_cmp(cv, &cond.val).map(|o| match cond.op {
        CmpOp::Eq => o == Ordering::Equal,
        CmpOp::Ne => o != Ordering::Equal,
        CmpOp::Gt => o == Ordering::Greater,
        CmpOp::Ge => o != Ordering::Less,
        CmpOp::Lt => o == Ordering::Less,
        CmpOp::Le => o != Ordering::Greater,
        CmpOp::In => unreachable!(),
        CmpOp::JsonExists => unreachable!(),
    })
}

/// ⭐ F69: JOIN WHERE 谓词树递归求值 (叶子 resolve 限定列 → 宽行取值判定).
pub(crate) fn eval_join_pred(
    ctx: &SqlJoinCtx,
    row: &[ColValue],
    wide_pos: &impl Fn(usize, u16) -> usize,
    pred: &Pred<JoinCond>,
) -> bool {
    eval_join_pred_nullable(ctx, row, wide_pos, pred) == Some(true)
}

fn eval_join_pred_nullable(
    ctx: &SqlJoinCtx,
    row: &[ColValue],
    wide_pos: &impl Fn(usize, u16) -> usize,
    pred: &Pred<JoinCond>,
) -> Option<bool> {
    match pred {
        Pred::Leaf(cond) => match sql_join_resolve(ctx, &cond.col) {
            Ok((t, idx)) => join_cond_pass_nullable(&row[wide_pos(t, idx)], cond),
            Err(_) => Some(false),
        },
        Pred::And(v) => {
            let mut unknown = false;
            for child in v {
                match eval_join_pred_nullable(ctx, row, wide_pos, child) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            if unknown { None } else { Some(true) }
        }
        Pred::Or(v) => {
            let mut unknown = false;
            for child in v {
                match eval_join_pred_nullable(ctx, row, wide_pos, child) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            if unknown { None } else { Some(false) }
        }
        Pred::Not(inner) => eval_join_pred_nullable(ctx, row, wide_pos, inner).map(|value| !value),
    }
}

/// ⭐ F68 (JOIN): col-col 比较 (ON 非等值残余用; 任一 NULL → false).
pub(crate) fn join_cmp_cols(a: &ColValue, op: CmpOp, b: &ColValue) -> bool {
    use std::cmp::Ordering;
    let ord = match (a, b) {
        (ColValue::Null, _) | (_, ColValue::Null) => return false,
        (ColValue::I64(x), ColValue::I64(y)) => x.cmp(y),
        (ColValue::F64(x), ColValue::F64(y)) => match x.partial_cmp(y) {
            Some(o) => o,
            None => return false,
        },
        (ColValue::I64(x), ColValue::F64(y)) => match (*x as f64).partial_cmp(y) {
            Some(o) => o,
            None => return false,
        },
        (ColValue::F64(x), ColValue::I64(y)) => match x.partial_cmp(&(*y as f64)) {
            Some(o) => o,
            None => return false,
        },
        (ColValue::Bytes(x), ColValue::Bytes(y)) => x.as_slice().cmp(y.as_slice()),
        _ => return false,
    };
    match op {
        CmpOp::Eq => ord == Ordering::Equal,
        CmpOp::Ne => ord != Ordering::Equal,
        CmpOp::Gt => ord == Ordering::Greater,
        CmpOp::Ge => ord != Ordering::Less,
        CmpOp::Lt => ord == Ordering::Less,
        CmpOp::Le => ord != Ordering::Greater,
        CmpOp::In => false,
        CmpOp::JsonExists => false,
    }
}
