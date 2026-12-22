// PostgreSQL wire 帧解析 / startup 参数 / 常量.
/// SSLRequest magic (len=8 的特殊 startup).
pub const SSL_REQUEST_CODE: u32 = 80877103;
/// GSSENCRequest magic (同样拒绝).
pub const GSSENC_REQUEST_CODE: u32 = 80877104;
/// CancelRequest magic (忽略断连).
pub const CANCEL_REQUEST_CODE: u32 = 80877102;
/// 协议版本 3.0.
pub const PROTOCOL_V3: u32 = 196608;

// ---- 类型 OID (RowDescription 用) ----
pub const OID_INT8: u32 = 20;
pub const OID_FLOAT8: u32 = 701;
pub const OID_TEXT: u32 = 25;
pub const OID_BYTEA: u32 = 17;
// ⭐ F80
pub const OID_BOOL: u32 = 16;
pub const OID_DATE: u32 = 1082;
pub const OID_TIME: u32 = 1083;
pub const OID_TIMESTAMP: u32 = 1114;
pub const OID_JSON: u32 = 114;
pub const OID_UUID: u32 = 2950;
pub const OID_NUMERIC: u32 = 1700;

/// ⭐ PG 兼容: PG 时间戳二进制 epoch = 2000-01-01, NexusDB 内部 epoch =
/// 1970-01-01 → 微秒偏移 = 10957 天 (30 年含 7 闰). PG 值 + offset = NexusDB 值.
pub(crate) const PG_EPOCH_OFFSET_MICROS: i64 = 10_957 * 86_400_000_000;

/// 帧解析结果.
///
/// ⚠️ 必须区分"字节没收全"与"长度字段非法"：若两者都折叠成 `None`，调用方在
/// 畸形长度上会无限等待 —— 字节永远凑不齐，连接既不报错也不关闭（静默挂起）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameParse<T> {
    /// 缓冲区已含完整一帧。
    Frame(T),
    /// 长度字段合法，但字节尚未收全 —— 继续读 socket。
    NeedMore,
    /// 长度字段越界 —— 协议非法，调用方应回错误帧并断开。
    Invalid(&'static str),
}

/// startup 阶段帧: `[len u32 BE 含自身][payload]` (无 type 字节).
/// 返回 (消耗字节, payload).
pub fn read_startup_frame(buf: &[u8]) -> FrameParse<(usize, &[u8])> {
    if buf.len() < 4 {
        return FrameParse::NeedMore;
    }
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    // 先判长度合法性, 再判字节是否收全 —— 顺序反了会把"非法"误报成"没收全".
    if !(4..=1 << 20).contains(&len) {
        return FrameParse::Invalid("startup frame length out of range");
    }
    if buf.len() < len {
        return FrameParse::NeedMore;
    }
    FrameParse::Frame((len, &buf[4..len]))
}

/// 命令阶段帧: `[type u8][len u32 BE 含 len 不含 type][payload]`.
/// 返回 (消耗字节, type, payload).
pub fn read_frame(buf: &[u8]) -> FrameParse<(usize, u8, &[u8])> {
    if buf.len() < 5 {
        return FrameParse::NeedMore;
    }
    let ty = buf[0];
    let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
    if !(4..=1 << 26).contains(&len) {
        return FrameParse::Invalid("command frame length out of range");
    }
    if buf.len() < 1 + len {
        return FrameParse::NeedMore;
    }
    FrameParse::Frame((1 + len, ty, &buf[5..1 + len]))
}

pub(super) fn frame(ty: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(ty);
    out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// StartupMessage 参数解析 → (user, database).
pub fn parse_startup(payload: &[u8]) -> Result<(String, Option<String>), String> {
    if payload.len() < 4 {
        return Err("short startup".into());
    }
    let ver = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
    if ver != PROTOCOL_V3 {
        return Err(format!("unsupported protocol {ver}"));
    }
    let mut user = String::new();
    let mut database = None;
    let mut it = payload[4..].split(|&b| b == 0);
    while let (Some(k), Some(v)) = (it.next(), it.next()) {
        if k.is_empty() {
            break;
        }
        match k {
            b"user" => user = String::from_utf8_lossy(v).into_owned(),
            b"database" => database = Some(String::from_utf8_lossy(v).into_owned()),
            _ => {} // client_encoding / application_name 等忽略
        }
    }
    Ok((user, database))
}

/// PasswordMessage payload → 密码 (尾 NUL 剥除).
pub fn parse_password(payload: &[u8]) -> String {
    let end = payload
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(payload.len());
    String::from_utf8_lossy(&payload[..end]).into_owned()
}
