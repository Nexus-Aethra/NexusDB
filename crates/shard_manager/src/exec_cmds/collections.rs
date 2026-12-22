// shard 命令执行子模块：collections。
use crate::manager::block_on_io;

/// ⭐ Phase H: HINCRBY — field 整数 RMW, 结果写回 TAG_I64.
pub(crate) fn exec_hincrby(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    field: &[u8],
    delta: i64,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    use crate::value_num;
    let old = match block_on_io(e.hash_get(db, table, key, field)) {
        Ok(v) => v,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    let cur: i64 = match &old {
        None => 0,
        Some(stored) => match value_num::parse_num_int_only(stored) {
            Some(n) => n,
            None => return BatchResult::Error("hash value is not an integer".into()),
        },
    };
    let Some(new) = cur.checked_add(delta) else {
        return BatchResult::Error("increment or decrement would overflow".into());
    };
    let pair = vec![(field.to_vec(), value_num::encode_i64(new))];
    match block_on_io(e.hash_set(db, table, key, &pair)) {
        Ok(_) => BatchResult::Integer(new),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ Phase H: HINCRBYFLOAT — field 浮点 RMW, 结果写回 TAG_F64.
pub(crate) fn exec_hincrbyfloat(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    field: &[u8],
    delta: f64,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    use crate::value_num::{self, NumValue};
    let old = match block_on_io(e.hash_get(db, table, key, field)) {
        Ok(v) => v,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    let cur: f64 = match &old {
        None => 0.0,
        Some(stored) => match value_num::parse_num(stored) {
            Some(NumValue::I64(n)) => n as f64,
            Some(NumValue::F32(f)) => f as f64,
            Some(NumValue::F64(f)) => f,
            None => return BatchResult::Error("hash value is not a float".into()),
        },
    };
    let new = cur + delta;
    if !new.is_finite() {
        return BatchResult::Error("increment would produce NaN or Infinity".into());
    }
    let pair = vec![(field.to_vec(), value_num::encode_f64(new))];
    match block_on_io(e.hash_set(db, table, key, &pair)) {
        Ok(_) => BatchResult::Double(new),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ Phase Set: SPOP — 取任意成员 + 删除 (shard 内原子).
pub(crate) fn exec_spop(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    match block_on_io(e.set_pick_one(db, table, key)) {
        Ok(Some(m)) => match block_on_io(e.set_rem(db, table, key, std::slice::from_ref(&m))) {
            Ok(_) => BatchResult::Members(vec![m]),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        Ok(None) => BatchResult::Members(vec![]),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ C2: LPOS — count 缺省回首位 (Integer / nil), 否则 IntList (count=0 全部).
pub(crate) fn exec_lpos(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    val: &[u8],
    rank: i64,
    count: Option<u32>,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    match count {
        None => match block_on_io(e.list_pos(db, table, key, val, rank, 1)) {
            Ok(ps) => match ps.first() {
                Some(&p) => BatchResult::Integer(p),
                None => BatchResult::OptMember(None),
            },
            Err(err) => BatchResult::Error(err.to_string()),
        },
        Some(c) => match block_on_io(e.list_pos(db, table, key, val, rank, c as usize)) {
            Ok(ps) => BatchResult::IntList(ps),
            Err(err) => BatchResult::Error(err.to_string()),
        },
    }
}

/// ⭐ Phase L: LPOP/RPOP — 弹出后 render 剥 tag (与 Set 统一为就绪字节).
pub(crate) fn exec_lpop(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    left: bool,
    count: usize,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    use crate::value_num;
    // count=0 也必须经过 ensure_kind; 非列表 key 不能绕过 WRONGTYPE 检查.
    let preview = match block_on_io(e.list_peek_pop(db, table, key, left, count)) {
        Ok(values) => values,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    for value in &preview {
        if let Err(err) = value_num::try_render(value) {
            return BatchResult::Error(err.into());
        }
    }
    match block_on_io(e.list_pop(db, table, key, left, count)) {
        Ok(vs) => {
            let mut out = Vec::with_capacity(vs.len());
            for v in &vs {
                match value_num::try_render(v) {
                    Ok(bytes) => out.push(bytes.into_owned()),
                    Err(err) => return BatchResult::Error(err.into()),
                }
            }
            BatchResult::Members(out)
        }
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ Phase L: LRANGE — 区间元素 render 剥 tag.
pub(crate) fn exec_lrange(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    start: i64,
    end: i64,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    use crate::value_num;
    match block_on_io(e.list_range(db, table, key, start, end)) {
        Ok(vs) => {
            let mut out = Vec::with_capacity(vs.len());
            for v in &vs {
                match value_num::try_render(v) {
                    Ok(bytes) => out.push(bytes.into_owned()),
                    Err(err) => return BatchResult::Error(err.into()),
                }
            }
            BatchResult::Members(out)
        }
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ Phase L: LSET — 越界回 Redis 错误, 否则 Integer(1) (worker 转 +OK).
pub(crate) fn exec_lset(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    idx: i64,
    val: &[u8],
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    match block_on_io(e.list_set(db, table, key, idx, val)) {
        Ok(true) => BatchResult::Integer(1),
        Ok(false) => BatchResult::Error("index out of range".into()),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ Phase Z: score 渲染为 Redis 风格字符串 (3.0→"3", 3.5→"3.5").
pub(crate) fn fmt_score(s: f64) -> Vec<u8> {
    format!("{s}").into_bytes()
}

/// ⭐ Phase Z: (member, score) 列表 → Members (withscores 时 member/score 交替).
pub(crate) fn zrows_to_members(rows: Vec<(Vec<u8>, f64)>, withscores: bool) -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(if withscores {
        rows.len() * 2
    } else {
        rows.len()
    });
    for (m, sc) in rows {
        out.push(m);
        if withscores {
            out.push(fmt_score(sc));
        }
    }
    out
}
