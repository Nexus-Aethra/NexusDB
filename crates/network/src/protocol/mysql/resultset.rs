// MySQL 文本/二进制结果集编码（从 mysql.rs 拆出）。
use storage::row::ColValue;
use storage::schema::ColType;

use super::*;

fn mysql_type(ty: ColType) -> u8 {
    match ty {
        ColType::I64 => 8,              // LONGLONG
        ColType::F64 => 5,              // DOUBLE
        ColType::Str => 253,            // VAR_STRING
        ColType::Bytes => 252,          // BLOB
        ColType::Bool => 1,             // TINY (tinyint(1))
        ColType::Date => 10,            // DATE
        ColType::Time => 11,            // TIME
        ColType::Timestamp => 12,       // DATETIME
        ColType::Json => 245,           // JSON
        ColType::Uuid => 253,           // VAR_STRING (char(36))
        ColType::Decimal { .. } => 246, // NEWDECIMAL
    }
}

/// 文本协议结果集 (老式 EOF 格式):
/// 列数包 + 列定义×M + EOF + 行×N + EOF; seq 从 `seq_start` 连续递增.
pub fn build_result_set(
    seq_start: u8,
    cols: &[(&str, ColType)],
    rows: &[Vec<ColValue>],
) -> Vec<u8> {
    let mut out = Vec::new();
    let mut seq = seq_start;
    let push = |out: &mut Vec<u8>, seq: &mut u8, payload: &[u8]| {
        out.extend_from_slice(&write_packet(*seq, payload));
        *seq = seq.wrapping_add(1);
    };
    // 列数
    let mut p = Vec::new();
    lenenc_int(&mut p, cols.len() as u64);
    push(&mut out, &mut seq, &p);
    // 列定义 41
    for (name, ty) in cols {
        let mut p = Vec::with_capacity(48);
        lenenc_bytes(&mut p, b"def");
        lenenc_bytes(&mut p, b""); // schema
        lenenc_bytes(&mut p, b""); // table
        lenenc_bytes(&mut p, b""); // org_table
        lenenc_bytes(&mut p, name.as_bytes());
        lenenc_bytes(&mut p, name.as_bytes()); // org_name
        p.push(0x0C); // fixed fields len
        p.extend_from_slice(&(CHARSET_UTF8MB4 as u16).to_le_bytes());
        p.extend_from_slice(&1024u32.to_le_bytes()); // column_length
        p.push(mysql_type(*ty));
        p.extend_from_slice(&0u16.to_le_bytes()); // flags
        p.push(0); // decimals
        p.extend_from_slice(&0u16.to_le_bytes()); // filler
        push(&mut out, &mut seq, &p);
    }
    push(&mut out, &mut seq, &build_eof_payload());
    // 文本行
    for r in rows {
        let mut p = Vec::new();
        for (ci, v) in r.iter().enumerate() {
            let ty = cols.get(ci).map(|(_, t)| *t).unwrap_or(ColType::Str);
            match v {
                ColValue::Null => p.push(0xFB),
                // ⭐ F80: 按列 ColType 渲染 (Bool→'1'/'0', Date/Time/Timestamp→格式化)
                ColValue::I64(x) => {
                    let s = match ty {
                        ColType::Bool => (if *x != 0 { "1" } else { "0" }).to_string(),
                        ColType::Date => crate::worker::render_date(*x),
                        ColType::Time => crate::worker::render_time(*x),
                        ColType::Timestamp => crate::worker::render_timestamp(*x),
                        _ => x.to_string(),
                    };
                    lenenc_bytes(&mut p, s.as_bytes());
                }
                ColValue::F64(f) => lenenc_bytes(&mut p, format!("{f}").as_bytes()),
                ColValue::Bytes(b) => match ty {
                    ColType::Uuid => lenenc_bytes(&mut p, crate::worker::render_uuid(b).as_bytes()),
                    _ => lenenc_bytes(&mut p, b),
                },
                // ⭐ F81: Decimal → 定点文本 (NEWDECIMAL 文本协议)
                ColValue::Decimal(x, scale) => {
                    lenenc_bytes(&mut p, crate::worker::render_decimal(*x, *scale).as_bytes())
                }
            }
        }
        push(&mut out, &mut seq, &p);
    }
    push(&mut out, &mut seq, &build_eof_payload());
    out
}

pub(super) fn build_eof_payload() -> Vec<u8> {
    let mut p = Vec::with_capacity(5);
    p.push(0xFE);
    p.extend_from_slice(&0u16.to_le_bytes());
    p.extend_from_slice(&STATUS_AUTOCOMMIT.to_le_bytes());
    p
}

/// ⭐ P2: 二进制协议结果集 (COM_STMT_EXECUTE 响应).
/// binary row = [0x00 头][NULL bitmap (n+2+7)/8, 位偏移 +2][各列二进制值].
pub fn build_binary_result_set(cols: &[(&str, ColType)], rows: &[Vec<ColValue>]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut seq = 1u8;
    let push = |out: &mut Vec<u8>, seq: &mut u8, payload: &[u8]| {
        out.extend_from_slice(&write_packet(*seq, payload));
        *seq = seq.wrapping_add(1);
    };
    let mut p = Vec::new();
    lenenc_int(&mut p, cols.len() as u64);
    push(&mut out, &mut seq, &p);
    for (name, ty) in cols {
        let mut c = Vec::with_capacity(48);
        lenenc_bytes(&mut c, b"def");
        lenenc_bytes(&mut c, b"");
        lenenc_bytes(&mut c, b"");
        lenenc_bytes(&mut c, b"");
        lenenc_bytes(&mut c, name.as_bytes());
        lenenc_bytes(&mut c, name.as_bytes());
        c.push(0x0C);
        c.extend_from_slice(&(CHARSET_UTF8MB4 as u16).to_le_bytes());
        c.extend_from_slice(&1024u32.to_le_bytes());
        c.push(mysql_type(*ty));
        c.extend_from_slice(&0u16.to_le_bytes());
        c.push(0);
        c.extend_from_slice(&0u16.to_le_bytes());
        push(&mut out, &mut seq, &c);
    }
    push(&mut out, &mut seq, &build_eof_payload());
    let bitmap_len = (cols.len() + 7 + 2) / 8;
    for r in rows {
        let mut p = vec![0x00u8];
        let bitmap_at = p.len();
        p.extend(std::iter::repeat_n(0u8, bitmap_len));
        for (i, v) in r.iter().enumerate() {
            let ty = cols.get(i).map(|(_, t)| *t).unwrap_or(ColType::Str);
            match v {
                ColValue::Null => {
                    let bit = i + 2;
                    p[bitmap_at + bit / 8] |= 1 << (bit % 8);
                }
                // ⭐ F80: 按列 ColType 走 MySQL 二进制编码 (DATE/TIME/DATETIME 特殊格式)
                ColValue::I64(x) => match ty {
                    ColType::Bool => p.push(if *x != 0 { 1 } else { 0 }), // TINY 1B
                    ColType::Date => encode_bin_date(&mut p, *x),
                    ColType::Time => encode_bin_time(&mut p, *x),
                    ColType::Timestamp => encode_bin_datetime(&mut p, *x),
                    _ => p.extend_from_slice(&x.to_le_bytes()),
                },
                ColValue::F64(x) => p.extend_from_slice(&x.to_le_bytes()),
                ColValue::Bytes(b) => match ty {
                    ColType::Uuid => lenenc_bytes(&mut p, crate::worker::render_uuid(b).as_bytes()),
                    _ => lenenc_bytes(&mut p, b),
                },
                // ⭐ F81: NEWDECIMAL 二进制 = lenenc 定点文本
                ColValue::Decimal(x, scale) => {
                    lenenc_bytes(&mut p, crate::worker::render_decimal(*x, *scale).as_bytes())
                }
            }
        }
        push(&mut out, &mut seq, &p);
    }
    push(&mut out, &mut seq, &build_eof_payload());
    out
}

/// ⭐ F80: MySQL 二进制 DATE 编码 (length + year u16 + month + day). 微秒截去.
fn encode_bin_date(p: &mut Vec<u8>, micros: i64) {
    let (y, m, d, _, _, _, _) = crate::worker::datetime_parts(micros);
    p.push(4);
    p.extend_from_slice(&y.to_le_bytes());
    p.push(m);
    p.push(d);
}

/// ⭐ F80: MySQL 二进制 DATETIME 编码 (length 7 无微秒 / 11 含微秒).
fn encode_bin_datetime(p: &mut Vec<u8>, micros: i64) {
    let (y, mo, d, h, mi, s, us) = crate::worker::datetime_parts(micros);
    if us == 0 {
        p.push(7);
        p.extend_from_slice(&y.to_le_bytes());
        p.extend_from_slice(&[mo, d, h, mi, s]);
    } else {
        p.push(11);
        p.extend_from_slice(&y.to_le_bytes());
        p.extend_from_slice(&[mo, d, h, mi, s]);
        p.extend_from_slice(&us.to_le_bytes());
    }
}

/// ⭐ F80: MySQL 二进制 TIME 编码 (length + is_neg + days u32 + h + m + s [+ micro u32]).
fn encode_bin_time(p: &mut Vec<u8>, micros: i64) {
    let (h, mi, s, us) = crate::worker::time_parts(micros);
    if us == 0 {
        p.push(8);
        p.push(0); // is_negative
        p.extend_from_slice(&0u32.to_le_bytes()); // days
        p.extend_from_slice(&[h, mi, s]);
    } else {
        p.push(12);
        p.push(0);
        p.extend_from_slice(&0u32.to_le_bytes());
        p.extend_from_slice(&[h, mi, s]);
        p.extend_from_slice(&us.to_le_bytes());
    }
}
