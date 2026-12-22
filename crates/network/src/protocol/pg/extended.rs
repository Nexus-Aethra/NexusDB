// PostgreSQL 扩展查询协议 (Parse/Bind/Describe/Execute/Close/Sync).
use super::wire::{OID_TEXT, PG_EPOCH_OFFSET_MICROS, frame};

// =====================================================================
// ⭐ P3: 扩展查询协议 (Parse/Bind/Describe/Execute/Close/Sync)
// =====================================================================

fn read_cstr<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let start = *pos;
    let end = buf[start..].iter().position(|&b| b == 0)? + start;
    *pos = end + 1;
    Some(&buf[start..end])
}

/// Parse ('P'): (语句名, 查询文本, 参数 OID 列表).
pub fn parse_parse(payload: &[u8]) -> Result<(String, Vec<u8>, Vec<u32>), String> {
    let mut pos = 0;
    let name = read_cstr(payload, &mut pos).ok_or("bad Parse: name")?;
    let query = read_cstr(payload, &mut pos).ok_or("bad Parse: query")?;
    let n = u16::from_be_bytes(
        payload
            .get(pos..pos + 2)
            .ok_or("bad Parse: oid count")?
            .try_into()
            .unwrap(),
    ) as usize;
    pos += 2;
    let mut oids = Vec::with_capacity(n);
    for _ in 0..n {
        let b = payload.get(pos..pos + 4).ok_or("bad Parse: oid")?;
        oids.push(u32::from_be_bytes(b.try_into().unwrap()));
        pos += 4;
    }
    Ok((
        String::from_utf8_lossy(name).into_owned(),
        query.to_vec(),
        oids,
    ))
}

/// Bind ('B') 解析结果: 参数原始值 (None = NULL) + 各自格式码 (0 文本/1 二进制).
pub struct BindMsg {
    pub statement: String,
    pub params: Vec<Option<Vec<u8>>>,
    pub formats: Vec<u16>,
    /// 任一结果列请求二进制格式 (v1 不支持 → caller 报错).
    pub binary_results: bool,
}

pub fn parse_bind(payload: &[u8]) -> Result<BindMsg, String> {
    let mut pos = 0;
    let _portal = read_cstr(payload, &mut pos).ok_or("bad Bind: portal")?;
    let statement = read_cstr(payload, &mut pos).ok_or("bad Bind: statement")?;
    let u16_at = |pos: &mut usize| -> Result<u16, String> {
        let b = payload.get(*pos..*pos + 2).ok_or("bad Bind: short")?;
        *pos += 2;
        Ok(u16::from_be_bytes(b.try_into().unwrap()))
    };
    let fmt_n = u16_at(&mut pos)? as usize;
    let mut fmts = Vec::with_capacity(fmt_n);
    for _ in 0..fmt_n {
        fmts.push(u16_at(&mut pos)?);
    }
    let param_n = u16_at(&mut pos)? as usize;
    let mut params = Vec::with_capacity(param_n);
    for _ in 0..param_n {
        let b = payload.get(pos..pos + 4).ok_or("bad Bind: param len")?;
        let len = i32::from_be_bytes(b.try_into().unwrap());
        pos += 4;
        if len < 0 {
            params.push(None);
        } else {
            let l = len as usize;
            params.push(Some(
                payload
                    .get(pos..pos + l)
                    .ok_or("bad Bind: param value")?
                    .to_vec(),
            ));
            pos += l;
        }
    }
    // 格式码语义: 0 个 = 全文本; 1 个 = 应用到全部; n 个 = 逐一
    let formats: Vec<u16> = match fmts.len() {
        0 => vec![0; param_n],
        1 => vec![fmts[0]; param_n],
        _ => fmts,
    };
    let rf_n = u16_at(&mut pos)? as usize;
    let mut binary_results = false;
    for _ in 0..rf_n {
        if u16_at(&mut pos)? == 1 {
            binary_results = true;
        }
    }
    Ok(BindMsg {
        statement: String::from_utf8_lossy(statement).into_owned(),
        params,
        formats,
        binary_results,
    })
}

/// Describe/Close ('D'/'C'): (类型 'S' | 'P', 名字).
pub fn parse_target(payload: &[u8]) -> Result<(u8, String), String> {
    let ty = *payload.first().ok_or("bad Describe/Close")?;
    let mut pos = 1;
    let name = read_cstr(payload, &mut pos).ok_or("bad Describe/Close: name")?;
    Ok((ty, String::from_utf8_lossy(name).into_owned()))
}

pub fn build_parse_complete() -> Vec<u8> {
    frame(b'1', &[])
}
pub fn build_bind_complete() -> Vec<u8> {
    frame(b'2', &[])
}
pub fn build_close_complete() -> Vec<u8> {
    frame(b'3', &[])
}
pub fn build_no_data() -> Vec<u8> {
    frame(b'n', &[])
}

/// ParameterDescription ('t'): 参数 OID (未声明按 text=25 报告).
pub fn build_param_description(oids: &[u32], count: u16) -> Vec<u8> {
    let mut p = Vec::with_capacity(2 + count as usize * 4);
    p.extend_from_slice(&count.to_be_bytes());
    for i in 0..count as usize {
        let oid = oids.get(i).copied().filter(|&o| o != 0).unwrap_or(OID_TEXT);
        p.extend_from_slice(&oid.to_be_bytes());
    }
    frame(b't', &p)
}

/// 参数解码: 文本 → Str (弱类型, 目标列转换); 二进制按 OID.
pub fn decode_param(
    raw: Option<&[u8]>,
    format: u16,
    oid: u32,
) -> Result<crate::protocol::sql::SqlValue, String> {
    use crate::protocol::sql::SqlValue;
    let Some(b) = raw else {
        return Ok(SqlValue::Null);
    };
    if format == 0 {
        return Ok(SqlValue::Str(b.to_vec()));
    }
    // 二进制格式: 依 Parse 声明的 OID
    match oid {
        20 => b
            .try_into()
            .map(|a| SqlValue::Int(i64::from_be_bytes(a)))
            .map_err(|_| "bad int8 param".into()),
        23 => b
            .try_into()
            .map(|a| SqlValue::Int(i32::from_be_bytes(a) as i64))
            .map_err(|_| "bad int4 param".into()),
        21 => b
            .try_into()
            .map(|a| SqlValue::Int(i16::from_be_bytes(a) as i64))
            .map_err(|_| "bad int2 param".into()),
        701 => b
            .try_into()
            .map(|a| SqlValue::Float(f64::from_be_bytes(a)))
            .map_err(|_| "bad float8 param".into()),
        700 => b
            .try_into()
            .map(|a| SqlValue::Float(f32::from_be_bytes(a) as f64))
            .map_err(|_| "bad float4 param".into()),
        16 => Ok(SqlValue::Int((b.first() == Some(&1)) as i64)),
        25 | 1043 | 17 => Ok(SqlValue::Str(b.to_vec())),
        // ⭐ PG 兼容: 时间戳/日期/时间二进制参数. PG 二进制时间戳为距 2000-01-01
        // 的微秒 (int64), 日期为距 2000-01-01 的天数 (int32), 时间为当日微秒 (int64).
        // NexusDB 内部均以距 1970-01-01 的微秒 (i64) 存储 → 需加 epoch 偏移.
        1114 => b
            .try_into()
            .map(|a| SqlValue::Int(i64::from_be_bytes(a) + PG_EPOCH_OFFSET_MICROS))
            .map_err(|_| "bad timestamp param".into()),
        1082 => b
            .try_into()
            .map(|a| SqlValue::Int((i32::from_be_bytes(a) as i64 + 10_957) * 86_400_000_000))
            .map_err(|_| "bad date param".into()),
        1083 => b
            .try_into()
            .map(|a| SqlValue::Int(i64::from_be_bytes(a)))
            .map_err(|_| "bad time param".into()),
        0 => Err("binary parameter requires declared type OID".into()),
        other => Err(format!("unsupported binary parameter OID {other}")),
    }
}
