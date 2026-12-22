// MySQL COM_STMT prepare/execute 编解码（从 mysql.rs 拆出）。
use super::resultset::build_eof_payload;
use super::*;

// =====================================================================
// ⭐ P2: COM_STMT_* — prepare 响应 / execute 二进制参数 / 二进制结果集
// =====================================================================

/// PREPARE_OK: [00][stmt_id][num_columns=0][num_params][filler][warnings]
/// + 参数定义包 × n + EOF. num_columns=0 = 列定义延迟到 execute 结果集自描述
///   (免 prepare 期 schema 依赖; mysql2/Go driver 兼容).
pub fn build_stmt_prepare_ok(stmt_id: u32, num_params: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    let mut seq = 1u8;
    let mut p = Vec::with_capacity(12);
    p.push(0x00);
    p.extend_from_slice(&stmt_id.to_le_bytes());
    p.extend_from_slice(&0u16.to_le_bytes()); // num_columns = 0
    p.extend_from_slice(&num_params.to_le_bytes());
    p.push(0x00); // filler
    p.extend_from_slice(&0u16.to_le_bytes()); // warnings
    out.extend_from_slice(&write_packet(seq, &p));
    seq = seq.wrapping_add(1);
    if num_params > 0 {
        // 参数定义 (占位名 "?", 类型 VAR_STRING — 客户端不依赖此处类型)
        for _ in 0..num_params {
            let mut c = Vec::with_capacity(32);
            lenenc_bytes(&mut c, b"def");
            lenenc_bytes(&mut c, b"");
            lenenc_bytes(&mut c, b"");
            lenenc_bytes(&mut c, b"");
            lenenc_bytes(&mut c, b"?");
            lenenc_bytes(&mut c, b"?");
            c.push(0x0C);
            c.extend_from_slice(&(CHARSET_UTF8MB4 as u16).to_le_bytes());
            c.extend_from_slice(&0u32.to_le_bytes());
            c.push(253); // VAR_STRING
            c.extend_from_slice(&0u16.to_le_bytes());
            c.push(0);
            c.extend_from_slice(&0u16.to_le_bytes());
            out.extend_from_slice(&write_packet(seq, &c));
            seq = seq.wrapping_add(1);
        }
        out.extend_from_slice(&write_packet(seq, &build_eof_payload()));
    }
    out
}

fn read_lenenc(buf: &[u8], pos: &mut usize) -> Option<Vec<u8>> {
    let first = *buf.get(*pos)?;
    *pos += 1;
    let len = match first {
        0..=0xFA => first as usize,
        0xFC => {
            let l = u16::from_le_bytes([*buf.get(*pos)?, *buf.get(*pos + 1)?]) as usize;
            *pos += 2;
            l
        }
        0xFD => {
            let l =
                u32::from_le_bytes([*buf.get(*pos)?, *buf.get(*pos + 1)?, *buf.get(*pos + 2)?, 0])
                    as usize;
            *pos += 3;
            l
        }
        _ => return None, // 0xFB NULL / 0xFE 8B 长度不在参数场景
    };
    let out = buf.get(*pos..*pos + len)?.to_vec();
    *pos += len;
    Some(out)
}

/// COM_STMT_EXECUTE 参数解码 (payload 含 cmd 字节).
/// `cached_types`: new_params_bound=0 时复用上次类型 (协议允许省略).
/// 返回 (stmt_id, 参数值). 不支持的类型报错.
pub fn parse_stmt_execute(
    payload: &[u8],
    num_params: u16,
    cached_types: &mut Option<Vec<(u8, u8)>>,
) -> Result<(u32, Vec<crate::protocol::sql::SqlValue>), String> {
    use crate::protocol::sql::SqlValue;
    if payload.len() < 10 {
        return Err("short STMT_EXECUTE".into());
    }
    let stmt_id = u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
    // flags u8 + iteration u32 跳过
    let mut pos = 10usize;
    let n = num_params as usize;
    if n == 0 {
        return Ok((stmt_id, Vec::new()));
    }
    let bitmap_len = n.div_ceil(8);
    let bitmap = payload
        .get(pos..pos + bitmap_len)
        .ok_or("short NULL bitmap")?
        .to_vec();
    pos += bitmap_len;
    let new_bound = *payload.get(pos).ok_or("missing new_params_bound")?;
    pos += 1;
    let types: Vec<(u8, u8)> = if new_bound == 1 {
        let mut t = Vec::with_capacity(n);
        for _ in 0..n {
            let ty = *payload.get(pos).ok_or("short types")?;
            let flag = *payload.get(pos + 1).ok_or("short types")?;
            t.push((ty, flag));
            pos += 2;
        }
        *cached_types = Some(t.clone());
        t
    } else {
        cached_types.clone().ok_or("no cached parameter types")?
    };
    let mut vals = Vec::with_capacity(n);
    for (i, &(ty, _flag)) in types.iter().enumerate() {
        if bitmap[i / 8] & (1 << (i % 8)) != 0 {
            vals.push(SqlValue::Null);
            continue;
        }
        let take = |pos: &mut usize, k: usize| -> Result<&[u8], String> {
            let s = payload.get(*pos..*pos + k).ok_or("short param value")?;
            *pos += k;
            Ok(s)
        };
        let v = match ty {
            0x01 => SqlValue::Int(take(&mut pos, 1)?[0] as i8 as i64), // TINY
            0x02 | 0x0D => {
                // SHORT / YEAR
                let b = take(&mut pos, 2)?;
                SqlValue::Int(i16::from_le_bytes([b[0], b[1]]) as i64)
            }
            0x03 | 0x09 => {
                // LONG / INT24
                let b = take(&mut pos, 4)?;
                SqlValue::Int(i32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64)
            }
            0x08 => {
                // LONGLONG
                let b = take(&mut pos, 8)?;
                SqlValue::Int(i64::from_le_bytes(b.try_into().unwrap()))
            }
            0x04 => {
                // FLOAT → f64 提升
                let b = take(&mut pos, 4)?;
                SqlValue::Float(f32::from_le_bytes(b.try_into().unwrap()) as f64)
            }
            0x05 => {
                // DOUBLE
                let b = take(&mut pos, 8)?;
                SqlValue::Float(f64::from_le_bytes(b.try_into().unwrap()))
            }
            0x06 => SqlValue::Null, // NULL 类型 (bitmap 外冗余)
            // DECIMAL/NEWDECIMAL/VARCHAR/BLOB 族/VAR_STRING/STRING: lenenc 字节
            0x00 | 0xF6 | 0x0F | 0xF9..=0xFC | 0xFD | 0xFE => {
                let b = read_lenenc(payload, &mut pos).ok_or("bad lenenc param")?;
                SqlValue::Str(b)
            }
            other => return Err(format!("unsupported parameter type 0x{other:02x}")),
        };
        vals.push(v);
    }
    Ok((stmt_id, vals))
}
