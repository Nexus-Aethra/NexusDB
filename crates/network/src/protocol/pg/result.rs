// PostgreSQL 认证/错误/结果集响应构建.
use super::wire::{
    OID_BOOL, OID_BYTEA, OID_DATE, OID_FLOAT8, OID_INT8, OID_JSON, OID_NUMERIC, OID_TEXT, OID_TIME,
    OID_TIMESTAMP, OID_UUID, frame,
};
use storage::row::ColValue;
use storage::schema::ColType;

/// AuthenticationOk + ParameterStatus × n + BackendKeyData + ReadyForQuery.
pub fn build_auth_ok_bundle(backend_pid: u32) -> Vec<u8> {
    let mut out = frame(b'R', &0u32.to_be_bytes());
    for (k, v) in [
        ("server_version", "16.0 (NexusDB)"),
        ("client_encoding", "UTF8"),
        ("server_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
    ] {
        let mut p = Vec::with_capacity(k.len() + v.len() + 2);
        p.extend_from_slice(k.as_bytes());
        p.push(0);
        p.extend_from_slice(v.as_bytes());
        p.push(0);
        out.extend_from_slice(&frame(b'S', &p));
    }
    let mut key = Vec::with_capacity(8);
    key.extend_from_slice(&backend_pid.to_be_bytes());
    key.extend_from_slice(&0x6e78_6462u32.to_be_bytes()); // "nxdb"
    out.extend_from_slice(&frame(b'K', &key));
    out.extend_from_slice(&build_ready());
    out
}

/// ReadyForQuery (idle).
pub fn build_ready() -> Vec<u8> {
    frame(b'Z', b"I")
}

/// ErrorResponse (S=severity, C=SQLSTATE, M=message).
pub fn build_error(code: &str, msg: &str) -> Vec<u8> {
    let mut p = Vec::with_capacity(msg.len() + 24);
    for (tag, val) in [(b'S', "ERROR"), (b'V', "ERROR"), (b'C', code), (b'M', msg)] {
        p.push(tag);
        p.extend_from_slice(val.as_bytes());
        p.push(0);
    }
    p.push(0);
    frame(b'E', &p)
}

/// CommandComplete.
pub fn build_command_complete(tag: &str) -> Vec<u8> {
    let mut p = Vec::with_capacity(tag.len() + 1);
    p.extend_from_slice(tag.as_bytes());
    p.push(0);
    frame(b'C', &p)
}

/// ⭐ PG 兼容 (multi-statement): 多语句顺序执行完成后, 回 CommandComplete +
/// ReadyForQuery (PG 协议要求每条 simple query 以 ReadyForQuery 收尾).
pub fn build_command_complete_multi() -> Vec<u8> {
    let mut out = build_command_complete("SELECT 1");
    out.extend_from_slice(&build_ready());
    out
}

pub(crate) fn type_oid(ty: ColType) -> u32 {
    match ty {
        ColType::I64 => OID_INT8,
        ColType::F64 => OID_FLOAT8,
        ColType::Str => OID_TEXT,
        ColType::Bytes => OID_BYTEA,
        ColType::Bool => OID_BOOL,
        ColType::Date => OID_DATE,
        ColType::Time => OID_TIME,
        ColType::Timestamp => OID_TIMESTAMP,
        ColType::Json => OID_JSON,
        ColType::Uuid => OID_UUID,
        ColType::Decimal { .. } => OID_NUMERIC,
    }
}

/// 值 → 文本格式单元 (None = SQL NULL). ⭐ F80: 按列 ColType 渲染
/// (Bool→'t'/'f', Date/Time/Timestamp→格式化文本, Uuid→36 字符 hex).
fn text_cell(ty: ColType, v: &ColValue) -> Option<Vec<u8>> {
    match v {
        ColValue::Null => None,
        ColValue::I64(x) => Some(
            match ty {
                ColType::Bool => (if *x != 0 { "t" } else { "f" }).to_string(),
                ColType::Date => crate::worker::render_date(*x),
                ColType::Time => crate::worker::render_time(*x),
                ColType::Timestamp => crate::worker::render_timestamp(*x),
                _ => x.to_string(),
            }
            .into_bytes(),
        ),
        ColValue::F64(x) => Some(format_f64(*x).into_bytes()),
        ColValue::Bytes(b) => Some(match ty {
            ColType::Uuid => crate::worker::render_uuid(b).into_bytes(),
            _ => b.clone(),
        }),
        // ⭐ F81: Decimal → 定点文本 "123.45"
        ColValue::Decimal(x, scale) => Some(crate::worker::render_decimal(*x, *scale).into_bytes()),
    }
}

/// f64 文本 (与 mysql 门面同规则: 整值省小数点).
fn format_f64(f: f64) -> String {
    if f == f.trunc() && f.abs() < 1e15 {
        format!("{}", f as i64)
    } else {
        format!("{f}")
    }
}

/// 结果集: RowDescription + DataRow × n + CommandComplete("SELECT n").
pub fn build_result_set(cols: &[(&str, ColType)], rows: &[Vec<ColValue>]) -> Vec<u8> {
    let mut out = Vec::new();
    // RowDescription
    let mut p = Vec::new();
    p.extend_from_slice(&(cols.len() as u16).to_be_bytes());
    for (name, ty) in cols {
        p.extend_from_slice(name.as_bytes());
        p.push(0);
        p.extend_from_slice(&0u32.to_be_bytes()); // table oid
        p.extend_from_slice(&0u16.to_be_bytes()); // attr num
        p.extend_from_slice(&type_oid(*ty).to_be_bytes());
        p.extend_from_slice(&(-1i16).to_be_bytes()); // typlen (variable)
        p.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
        p.extend_from_slice(&0u16.to_be_bytes()); // format = text
    }
    out.extend_from_slice(&frame(b'T', &p));
    // DataRow
    for r in rows {
        let mut p = Vec::new();
        p.extend_from_slice(&(r.len() as u16).to_be_bytes());
        for (ci, v) in r.iter().enumerate() {
            let ty = cols.get(ci).map(|(_, t)| *t).unwrap_or(ColType::Str);
            match text_cell(ty, v) {
                None => p.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(cell) => {
                    p.extend_from_slice(&(cell.len() as u32).to_be_bytes());
                    p.extend_from_slice(&cell);
                }
            }
        }
        out.extend_from_slice(&frame(b'D', &p));
    }
    out.extend_from_slice(&build_command_complete(&format!("SELECT {}", rows.len())));
    out
}
