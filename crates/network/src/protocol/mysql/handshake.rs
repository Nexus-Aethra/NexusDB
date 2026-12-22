// MySQL 握手/登录包（从 mysql.rs 拆出）。
use super::*;

// =====================================================================
// 握手 / 登录
// =====================================================================

/// HandshakeV10 (连接建立后服务端首包, seq=0).
pub fn build_handshake_v10(salt: &[u8; 20], thread_id: u32) -> Vec<u8> {
    build_handshake_v10_caps(salt, thread_id, false)
}

/// HandshakeV10, 可选宣告 CLIENT_SSL (tls=true 时客户端可发 SSLRequest 升级).
pub fn build_handshake_v10_caps(salt: &[u8; 20], thread_id: u32, tls: bool) -> Vec<u8> {
    let caps = if tls {
        SERVER_CAPS | CLIENT_SSL
    } else {
        SERVER_CAPS
    };
    let mut p = Vec::with_capacity(96);
    p.push(10); // protocol version
    p.extend_from_slice(b"8.0.0-NexusDB\0");
    p.extend_from_slice(&thread_id.to_le_bytes());
    p.extend_from_slice(&salt[..8]); // auth-plugin-data part 1
    p.push(0); // filler
    p.extend_from_slice(&(caps as u16).to_le_bytes()); // caps lower
    p.push(CHARSET_UTF8MB4);
    p.extend_from_slice(&STATUS_AUTOCOMMIT.to_le_bytes());
    p.extend_from_slice(&((caps >> 16) as u16).to_le_bytes()); // caps upper
    p.push(21); // auth plugin data total len (20 + NUL)
    p.extend_from_slice(&[0u8; 10]); // reserved
    p.extend_from_slice(&salt[8..20]); // part 2 (12B)
    p.push(0); // part 2 NUL (凑 13B)
    p.extend_from_slice(AUTH_PLUGIN);
    p.push(0);
    write_packet(0, &p)
}

/// 解析后的登录请求.
#[derive(Debug, PartialEq)]
pub struct LoginRequest {
    pub username: String,
    pub auth_resp: Vec<u8>,
    pub database: Option<String>,
    /// 客户端声明的 auth 插件 (None = 未带 PLUGIN_AUTH).
    pub plugin: Option<String>,
}

fn read_nul_str(buf: &[u8], pos: &mut usize) -> Option<Vec<u8>> {
    let start = *pos;
    let nul = buf[start..].iter().position(|&b| b == 0)?;
    *pos = start + nul + 1;
    Some(buf[start..start + nul].to_vec())
}

/// 解析 HandshakeResponse41 (按客户端 capability 逐段).
pub fn parse_handshake_response(payload: &[u8]) -> Result<LoginRequest, String> {
    if payload.len() < 32 {
        return Err("handshake response too short".into());
    }
    let flags = u32::from_le_bytes(payload[0..4].try_into().expect("4B"));
    if flags & CLIENT_PROTOCOL_41 == 0 {
        return Err("client does not speak protocol 41".into());
    }
    let mut pos = 4 + 4 + 1 + 23; // flags + max_packet + charset + filler
    let username = read_nul_str(payload, &mut pos).ok_or("bad username")?;
    let auth_resp: Vec<u8> = if flags & CLIENT_PLUGIN_AUTH_LENENC_DATA != 0 {
        // lenenc bytes (客户端 auth 数据 < 251B, 单字节长度即够)
        let n = *payload.get(pos).ok_or("bad auth len")? as usize;
        pos += 1;
        if n >= 251 {
            return Err("unsupported lenenc auth length".into());
        }
        payload.get(pos..pos + n).ok_or("bad auth data")?.to_vec()
    } else if flags & CLIENT_SECURE_CONNECTION != 0 {
        let n = *payload.get(pos).ok_or("bad auth len")? as usize;
        pos += 1;
        payload.get(pos..pos + n).ok_or("bad auth data")?.to_vec()
    } else {
        read_nul_str(payload, &mut pos).ok_or("bad auth data")?
    };
    // lenenc/secure 分支只推进了长度字节, 数据段在此统一推进
    if flags & (CLIENT_PLUGIN_AUTH_LENENC_DATA | CLIENT_SECURE_CONNECTION) != 0 {
        pos += auth_resp.len();
    }
    let database = if flags & CLIENT_CONNECT_WITH_DB != 0 && pos < payload.len() {
        read_nul_str(payload, &mut pos)
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .filter(|s| !s.is_empty())
    } else {
        None
    };
    let plugin = if flags & CLIENT_PLUGIN_AUTH != 0 && pos < payload.len() {
        read_nul_str(payload, &mut pos).map(|b| String::from_utf8_lossy(&b).into_owned())
    } else {
        None
    };
    Ok(LoginRequest {
        username: String::from_utf8_lossy(&username).into_owned(),
        auth_resp,
        database,
        plugin,
    })
}

/// AuthSwitchRequest: 客户端默认 caching_sha2 时切到 native (0xFE + 插件名 + salt).
pub fn build_auth_switch(seq: u8, salt: &[u8; 20]) -> Vec<u8> {
    let mut p = Vec::with_capacity(44);
    p.push(0xFE);
    p.extend_from_slice(AUTH_PLUGIN);
    p.push(0);
    p.extend_from_slice(salt);
    p.push(0);
    write_packet(seq, &p)
}

// =====================================================================
// OK / ERR / EOF / 结果集
// =====================================================================

pub fn build_ok(seq: u8, affected: u64) -> Vec<u8> {
    let mut p = Vec::with_capacity(8);
    p.push(0x00);
    lenenc_int(&mut p, affected);
    lenenc_int(&mut p, 0); // last_insert_id
    p.extend_from_slice(&STATUS_AUTOCOMMIT.to_le_bytes());
    p.extend_from_slice(&0u16.to_le_bytes()); // warnings
    write_packet(seq, &p)
}

pub fn build_err(seq: u8, code: u16, msg: &str) -> Vec<u8> {
    let mut p = Vec::with_capacity(16 + msg.len());
    p.push(0xFF);
    p.extend_from_slice(&code.to_le_bytes());
    p.push(b'#');
    // ⭐ F65: 按 error code 映射 SQLSTATE (ORM 据此分类异常:
    // 23000 → IntegrityError; 40001 → 锁/序列化重试; 42S22 → 列不存在等).
    let sqlstate: &[u8; 5] = match code {
        1062 => b"23000", // ER_DUP_ENTRY → 完整性约束
        1052 | 1054 => b"42S22",
        1049 => b"42000",
        1064 => b"42000",
        1045 => b"28000",
        1213 => b"40001", // 死锁/序列化失败 → 可重试
        1792 => b"25006", // 只读事务
        _ => b"HY000",
    };
    p.extend_from_slice(sqlstate);
    p.extend_from_slice(msg.as_bytes());
    write_packet(seq, &p)
}

pub fn build_eof(seq: u8) -> Vec<u8> {
    let mut p = Vec::with_capacity(5);
    p.push(0xFE);
    p.extend_from_slice(&0u16.to_le_bytes()); // warnings
    p.extend_from_slice(&STATUS_AUTOCOMMIT.to_le_bytes());
    write_packet(seq, &p)
}
