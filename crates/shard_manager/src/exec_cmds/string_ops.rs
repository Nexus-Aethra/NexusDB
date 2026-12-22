// shard 命令执行子模块：string_ops。
use crate::manager::block_on_io;

pub(crate) fn exec_incr(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    delta: i64,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    use crate::value_num;
    let old = match block_on_io(e.table_get(db, table, key)) {
        Ok(v) => v,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    let cur: i64 = match &old {
        None => 0,
        Some(stored) => match value_num::parse_num_int_only(stored) {
            Some(n) => n,
            None => {
                return BatchResult::Error("value is not an integer or out of range".to_string());
            }
        },
    };
    let Some(newv) = cur.checked_add(delta) else {
        return BatchResult::Error("increment or decrement would overflow".to_string());
    };
    // ⭐ 原生二进制写回 (TAG_I64 + 8B LE), 非十进制字符串
    let stored = value_num::encode_i64(newv);
    match block_on_io(e.table_put(db, table, key, &stored)) {
        Ok(_) => BatchResult::Integer(newv),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ String RMW: INCRBYFLOAT (N2). 按 tag 分派, 结果写回 TAG_F64 8B LE.
///
/// Redis 语义: 整数值/文本数字均可参与; 结果 NaN/inf 拒绝.
pub(crate) fn exec_incr_float(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    delta: f64,
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    use crate::value_num::{self, NumValue};
    let old = match block_on_io(e.table_get(db, table, key)) {
        Ok(v) => v,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    let cur: f64 = match &old {
        None => 0.0,
        Some(stored) => match value_num::parse_num(stored) {
            Some(NumValue::I64(n)) => n as f64,
            Some(NumValue::F64(f)) => f,
            Some(NumValue::F32(f)) => f as f64, // f32 → f64 无损提升
            None => return BatchResult::Error("value is not a valid float".to_string()),
        },
    };
    let newv = cur + delta;
    if !newv.is_finite() {
        return BatchResult::Error("increment would produce NaN or Infinity".to_string());
    }
    // ⭐ 原生二进制写回 (TAG_F64 + 8B LE)
    let stored = value_num::encode_f64(newv);
    match block_on_io(e.table_put(db, table, key, &stored)) {
        Ok(_) => BatchResult::Double(newv),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ String RMW: APPEND. 返回追加后 payload 长度.
///
/// ⭐ N2: 数值 tag 值先 `render` 字符串化再拼接, 结果退回 TAG_RAW
/// (Redis 语义: append 后是普通 string).
pub(crate) fn exec_append(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    suffix: &[u8],
) -> crate::request::BatchResult {
    use crate::request::{BatchResult, VALUE_TAG_RAW};
    use crate::value_num;
    let old = match block_on_io(e.table_get(db, table, key)) {
        Ok(v) => v,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    if old.as_ref().is_some_and(|v| value_num::is_vector_value(v)) {
        return BatchResult::Error(value_num::VECTOR_GET_ERROR.into());
    }
    let mut stored = match old {
        Some(s) if s.first() == Some(&VALUE_TAG_RAW) => s,
        Some(s) => {
            // 数值 tag / 无 tag 存量: 渲染字符串化后归一为 RAW
            let rendered = value_num::render(&s);
            let mut t = Vec::with_capacity(1 + rendered.len());
            t.push(VALUE_TAG_RAW);
            t.extend_from_slice(&rendered);
            t
        }
        None => vec![VALUE_TAG_RAW],
    };
    stored.extend_from_slice(suffix);
    let new_len = (stored.len() - 1) as i64;
    match block_on_io(e.table_put(db, table, key, &stored)) {
        Ok(_) => BatchResult::Integer(new_len),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ GETDEL: 返回旧值 + 删除 (table_delete 内部释放溢出链).
pub(crate) fn exec_getdel(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    let old = match block_on_io(e.table_get(db, table, key)) {
        Ok(v) => v,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    if old
        .as_ref()
        .is_some_and(|v| crate::value_num::is_vector_value(v))
    {
        return BatchResult::Error(crate::value_num::VECTOR_GET_ERROR.into());
    }
    if old.is_some()
        && let Err(err) = block_on_io(e.table_delete(db, table, key))
    {
        return BatchResult::Error(err.to_string());
    }
    BatchResult::GetValue(old)
}

/// ⭐ GETSET: 写新值 + 返回旧值 (val 已带 tag).
pub(crate) fn exec_getset(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    val: &[u8],
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    let old = match block_on_io(e.table_get(db, table, key)) {
        Ok(v) => v,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    if old
        .as_ref()
        .is_some_and(|v| crate::value_num::is_vector_value(v))
    {
        return BatchResult::Error(crate::value_num::VECTOR_GET_ERROR.into());
    }
    match block_on_io(e.table_put(db, table, key, val)) {
        Ok(_) => BatchResult::GetValue(old),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ Phase B: SETBIT — shard 端 RMW (零扩展到 offset/8+1), 返回旧 bit.
pub(crate) fn exec_setbit(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    offset: u64,
    bit: bool,
) -> crate::request::BatchResult {
    use crate::request::{BatchResult, VALUE_TAG_RAW};
    use crate::value_num;
    let old = match block_on_io(e.table_get(db, table, key)) {
        Ok(v) => v,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    if old.as_ref().is_some_and(|v| value_num::is_vector_value(v)) {
        return BatchResult::Error(value_num::VECTOR_GET_ERROR.into());
    }
    let mut base: Vec<u8> = match &old {
        Some(s) => value_num::render(s).into_owned(),
        None => Vec::new(),
    };
    let byte = (offset / 8) as usize;
    let mask = 1u8 << (7 - (offset % 8) as u8);
    if base.len() <= byte {
        base.resize(byte + 1, 0u8); // 零扩展
    }
    let old_bit = (base[byte] & mask) != 0;
    if bit {
        base[byte] |= mask;
    } else {
        base[byte] &= !mask;
    }
    let mut stored = Vec::with_capacity(1 + base.len());
    stored.push(VALUE_TAG_RAW);
    stored.extend_from_slice(&base);
    match block_on_io(e.table_put(db, table, key, &stored)) {
        Ok(_) => BatchResult::Integer(i64::from(old_bit)),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ SETNX: 不存在才写. 返回 1=写入, 0=已存在.
/// 使用 table_exists (零 value 物化) 代替 table_get.
pub(crate) fn exec_setnx(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    val: &[u8],
) -> crate::request::BatchResult {
    use crate::request::BatchResult;
    match block_on_io(e.table_exists(db, table, key)) {
        Ok(true) => BatchResult::Integer(0),
        Ok(false) => match block_on_io(e.table_put(db, table, key, val)) {
            Ok(_) => BatchResult::Integer(1),
            Err(err) => BatchResult::Error(err.to_string()),
        },
        Err(err) => BatchResult::Error(err.to_string()),
    }
}

/// ⭐ SETRANGE: 从 offset 覆盖写 data (零扩展), 结果归一为 TAG_RAW,
/// 返回新长度. data 空 → 不写, 返回当前长度 (Redis 语义).
pub(crate) fn exec_setrange(
    e: &mut storage::StorageEngine,
    db: &str,
    table: &str,
    key: &[u8],
    offset: u32,
    data: &[u8],
) -> crate::request::BatchResult {
    use crate::request::{BatchResult, VALUE_TAG_RAW};
    use crate::value_num;
    let old = match block_on_io(e.table_get(db, table, key)) {
        Ok(v) => v,
        Err(err) => return BatchResult::Error(err.to_string()),
    };
    if old.as_ref().is_some_and(|v| value_num::is_vector_value(v)) {
        return BatchResult::Error(value_num::VECTOR_GET_ERROR.into());
    }
    let mut base: Vec<u8> = match &old {
        Some(s) => value_num::render(s).into_owned(),
        None => Vec::new(),
    };
    if data.is_empty() {
        return BatchResult::Integer(base.len() as i64);
    }
    let offset = offset as usize;
    let end = offset + data.len();
    if base.len() < end {
        base.resize(end, 0u8); // 零扩展
    }
    base[offset..end].copy_from_slice(data);
    let new_len = base.len() as i64;
    let mut stored = Vec::with_capacity(1 + base.len());
    stored.push(VALUE_TAG_RAW);
    stored.extend_from_slice(&base);
    match block_on_io(e.table_put(db, table, key, &stored)) {
        Ok(_) => BatchResult::Integer(new_len),
        Err(err) => BatchResult::Error(err.to_string()),
    }
}
