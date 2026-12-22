//! ⭐ Z1 (MySQL wire 门面): 协议纯函数 — 帧/握手/登录/结果集编码.
//!
//! 子集 (v1, 以 mysql cli 兼容为验收标准):
//! - 帧: `[len u24 LE][seq u8][payload]`
//! - HandshakeV10 (20B salt, PROTOCOL_41 | SECURE_CONNECTION | PLUGIN_AUTH,
//!   charset utf8mb4, **不设 DEPRECATE_EOF** — 老式 EOF 结果集最广兼容)
//! - `mysql_native_password`: `SHA1(pwd) XOR SHA1(salt ‖ SHA1(SHA1(pwd)))`
//!   + AuthSwitchRequest 兜底 (8.x 客户端默认 caching_sha2 时切换)
//! - 文本协议结果集: 列数 + 列定义×M + EOF + 行 (lenenc, NULL=0xFB) + EOF

// ===== capability flags (仅用到的) =====
pub const CLIENT_LONG_PASSWORD: u32 = 0x1;
pub const CLIENT_CONNECT_WITH_DB: u32 = 0x8;
pub const CLIENT_PROTOCOL_41: u32 = 0x200;
pub const CLIENT_SECURE_CONNECTION: u32 = 0x8000;
pub const CLIENT_PLUGIN_AUTH: u32 = 0x8_0000;
pub const CLIENT_PLUGIN_AUTH_LENENC_DATA: u32 = 0x20_0000;

/// 服务端声明的 capability.
pub const SERVER_CAPS: u32 = CLIENT_LONG_PASSWORD
    | CLIENT_CONNECT_WITH_DB
    | CLIENT_PROTOCOL_41
    | CLIENT_SECURE_CONNECTION
    | CLIENT_PLUGIN_AUTH;

const CHARSET_UTF8MB4: u8 = 45; // utf8mb4_general_ci
const STATUS_AUTOCOMMIT: u16 = 0x0002;
const AUTH_PLUGIN: &[u8] = b"mysql_native_password";

// =====================================================================
// 帧
// =====================================================================

/// MySQL 单包载荷上限: 长度字段只有 24 位 (0..=0xFFFFFF = 16,777,215).
/// 载荷达到该值时必须拆成续包序列, 否则长度字段溢出。
pub const MAX_PAYLOAD: usize = 0xFF_FFFF;

/// ⭐ 2026-10-17 (审计新 P1-6): 单个**逻辑包** (含续包拼接) 的总大小上限.
/// 取 MySQL 默认 max_allowed_packet (64MB): 覆盖合法大 bulk INSERT 的同时
/// 把单连接内存封顶 (旧实现无限累积续包 → 远程 OOM).
pub const MAX_PACKET_TOTAL: usize = 64 * 1024 * 1024;

/// ⭐ F83: CLIENT_SSL capability bit.
pub const CLIENT_SSL: u32 = 0x0000_0800;

// ===== 命令字节 =====
pub const COM_QUIT: u8 = 0x01;
pub const COM_INIT_DB: u8 = 0x02;
pub const COM_QUERY: u8 = 0x03;
pub const COM_PING: u8 = 0x0E;
// ⭐ P2: 预处理语句命令族
pub const COM_STMT_PREPARE: u8 = 0x16;
pub const COM_STMT_EXECUTE: u8 = 0x17;
pub const COM_STMT_CLOSE: u8 = 0x19;
pub const COM_STMT_RESET: u8 = 0x1A;

mod auth;
mod handshake;
mod resultset;
mod stmt;
mod wire;

pub use auth::{
    build_fast_auth_success, caching_sha2_password_ok, caching_sha2_token, native_password_ok,
    native_password_token, sha1,
};
pub use handshake::{
    LoginRequest, build_auth_switch, build_eof, build_err, build_handshake_v10,
    build_handshake_v10_caps, build_ok, parse_handshake_response,
};
pub use resultset::{build_binary_result_set, build_result_set};
pub use stmt::{build_stmt_prepare_ok, parse_stmt_execute};
pub use wire::{PacketRead, lenenc_bytes, lenenc_int, read_packet, read_packet_full, write_packet};

#[cfg(test)]
mod tests {
    use super::wire::read_packet_full_impl;
    use super::*;
    use storage::row::ColValue;
    use storage::schema::ColType;

    #[test]
    fn sha1_rfc_vectors() {
        let hex = |b: [u8; 20]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        assert_eq!(
            hex(sha1(b"abc")),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(hex(sha1(b"")), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        assert_eq!(
            hex(sha1(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            )),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
    }

    #[test]
    fn native_password_roundtrip() {
        let salt = [7u8; 20];
        let tok = native_password_token(&salt, "s3cret");
        assert!(native_password_ok(&salt, &tok, "s3cret"));
        assert!(!native_password_ok(&salt, &tok, "wrong"));
        assert!(!native_password_ok(&salt, &[0u8; 20], "s3cret"));
        // 空密码 ⇔ 空 resp
        assert!(native_password_ok(&salt, &[], ""));
        assert!(!native_password_ok(&salt, &tok, ""));
        assert!(!native_password_ok(&salt, &[], "s3cret"));
    }

    #[test]
    fn packet_framing_half_and_sticky() {
        let a = write_packet(0, b"hello");
        let b = write_packet(1, b"world!");
        let mut buf = a.clone();
        buf.extend_from_slice(&b);
        // 半包
        assert!(read_packet(&buf[..3]).is_none());
        assert!(read_packet(&buf[..a.len() - 1]).is_none());
        // 粘包逐帧
        let (seq, n, p) = read_packet(&buf).unwrap();
        assert_eq!((seq, p.as_slice()), (0, &b"hello"[..]));
        let (seq2, _, p2) = read_packet(&buf[n..]).unwrap();
        assert_eq!((seq2, p2.as_slice()), (1, &b"world!"[..]));
    }

    #[test]
    fn handshake_roundtrip() {
        let salt = [9u8; 20];
        let hs = build_handshake_v10(&salt, 42);
        let (seq, _, p) = read_packet(&hs).unwrap();
        assert_eq!(seq, 0);
        assert_eq!(p[0], 10);
        // 构造一个 HandshakeResponse41 再解析
        let mut resp = Vec::new();
        let flags = CLIENT_PROTOCOL_41
            | CLIENT_SECURE_CONNECTION
            | CLIENT_PLUGIN_AUTH
            | CLIENT_CONNECT_WITH_DB;
        resp.extend_from_slice(&flags.to_le_bytes());
        resp.extend_from_slice(&0x0100_0000u32.to_le_bytes());
        resp.push(45);
        resp.extend_from_slice(&[0u8; 23]);
        resp.extend_from_slice(b"root\0");
        let tok = native_password_token(&salt, "pw");
        resp.push(tok.len() as u8);
        resp.extend_from_slice(&tok);
        resp.extend_from_slice(b"appdb\0");
        resp.extend_from_slice(b"mysql_native_password\0");
        let login = parse_handshake_response(&resp).unwrap();
        assert_eq!(login.username, "root");
        assert_eq!(login.database.as_deref(), Some("appdb"));
        assert_eq!(login.plugin.as_deref(), Some("mysql_native_password"));
        assert!(native_password_ok(&salt, &login.auth_resp, "pw"));
    }

    #[test]
    fn lenenc_boundaries() {
        let cases: [(u64, usize); 5] = [
            (250, 1),
            (251, 3),
            (0xFFFF, 3),
            (0x1_0000, 4),
            (0x100_0000, 9),
        ];
        for (v, want_len) in cases {
            let mut b = Vec::new();
            lenenc_int(&mut b, v);
            assert_eq!(b.len(), want_len, "lenenc({v})");
        }
    }

    #[test]
    fn result_set_structure() {
        let rows = vec![
            vec![
                ColValue::I64(1),
                ColValue::Bytes(b"a".to_vec()),
                ColValue::Null,
            ],
            vec![
                ColValue::I64(2),
                ColValue::Bytes(b"b".to_vec()),
                ColValue::F64(1.5),
            ],
        ];
        let rs = build_result_set(
            1,
            &[
                ("id", ColType::I64),
                ("n", ColType::Str),
                ("s", ColType::F64),
            ],
            &rows,
        );
        // 逐帧: 列数(1) + 列定义(3) + EOF + 行(2) + EOF = 8 帧, seq 1..=8
        let mut pos = 0;
        let mut seqs = Vec::new();
        let mut frames = Vec::new();
        while pos < rs.len() {
            let (seq, n, p) = read_packet(&rs[pos..]).unwrap();
            seqs.push(seq);
            frames.push(p);
            pos += n;
        }
        assert_eq!(seqs, (1u8..=8).collect::<Vec<_>>());
        assert_eq!(frames[0], vec![3u8]); // 列数
        assert_eq!(frames[4][0], 0xFE); // 首 EOF
        assert_eq!(frames[7][0], 0xFE); // 尾 EOF
        // 行 1: "1", "a", NULL
        assert_eq!(frames[5], vec![1, b'1', 1, b'a', 0xFB]);
    }

    #[test]
    fn ok_err_eof_shape() {
        let (_, _, ok) = read_packet(&build_ok(1, 1)).unwrap();
        assert_eq!(ok[0], 0x00);
        let (_, _, err) = read_packet(&build_err(1, 1064, "syntax")).unwrap();
        assert_eq!(err[0], 0xFF);
        assert_eq!(u16::from_le_bytes([err[1], err[2]]), 1064);
        assert_eq!(&err[9..], b"syntax");
        let (_, _, eof) = read_packet(&build_eof(3)).unwrap();
        assert_eq!(eof[0], 0xFE);
        // auth switch
        let (_, _, sw) = read_packet(&build_auth_switch(2, &[1u8; 20])).unwrap();
        assert_eq!(sw[0], 0xFE);
        assert!(sw[1..].starts_with(b"mysql_native_password\0"));
    }

    #[test]
    fn payload_at_16mb_boundary_splits_into_continuation_packets() {
        // 回归: 载荷长度达到 0xFFFFFF 时, 旧实现把长度截成 3 字节而载荷完整发出,
        // 对端按截断长度解析 → 线上非法. 现在必须拆成"首包满 + 末包余量".
        let payload: Vec<u8> = (0..MAX_PAYLOAD + 1000).map(|i| (i % 251) as u8).collect();
        let wire = write_packet(1, &payload);

        // 逐包拆回, 校验首包满、末包放余量、seq 连续
        let mut off = 0usize;
        let mut rebuilt: Vec<u8> = Vec::new();
        let mut expect_seq = 1u8;
        let mut packets = 0;
        loop {
            let (seq, n, part) = read_packet(&wire[off..]).expect("应能拆出完整包");
            assert_eq!(seq, expect_seq, "续包 seq 必须连续");
            rebuilt.extend_from_slice(&part);
            off += n;
            packets += 1;
            expect_seq = expect_seq.wrapping_add(1);
            if part.len() < MAX_PAYLOAD {
                break;
            }
        }
        assert_eq!(packets, 2, "17MB 载荷应拆成 2 包");
        assert_eq!(rebuilt, payload, "拆分后重组必须逐字节一致");

        // read_packet_full: 半包时应返回 Incomplete 而不是截断的假包
        let partial = &wire[..4 + MAX_PAYLOAD];
        assert_eq!(
            read_packet_full(partial),
            Err(PacketRead::Incomplete),
            "续包未到齐时不能返回截断结果"
        );
        assert_eq!(read_packet_full(&wire).unwrap().2, payload);
    }

    /// 手工构造续包序列 (full=16, cap 可调) — 避免 write_packet 对恰好
    /// full 的载荷追加尾部空包的伪影.
    fn cont_wire(packets: &[usize], seq: u8) -> Vec<u8> {
        let mut w = Vec::new();
        for &len in packets {
            w.extend_from_slice(&(len as u32).to_le_bytes()[..3]);
            w.push(seq);
            w.extend_from_slice(&vec![0xABu8; len]);
        }
        w
    }

    #[test]
    fn continuation_accumulation_within_cap_ok() {
        // 3 个满包 (3*16=48B) + 终止短包 (4B) = 52B <= cap 64 → 完整重组
        let wire = cont_wire(&[16, 16, 16, 4], 0);
        let (seq, n, payload) = read_packet_full_impl(&wire, 64, 16).unwrap();
        assert_eq!((seq, n, payload.len()), (0, 4 * 4 + 52, 52));
    }

    #[test]
    fn oversized_continuation_rejected() {
        // ⭐ 审计新 P1-6: 累积超过 cap 必须拒绝 (旧实现无限累积 → 远程 OOM).
        // 5 个满包 = 80B > cap 64 → 第 5 包累积时拒绝
        let wire = cont_wire(&[16, 16, 16, 16, 16], 0);
        assert_eq!(
            read_packet_full_impl(&wire, 64, 16),
            Err(PacketRead::TooLarge { first_seq: 0 })
        );
        // 贴近 cap 但未超 (3 满包 + 12B 终止包 = 60B <= 64) → 放行
        let wire_ok = cont_wire(&[16, 16, 16, 12], 0);
        assert!(read_packet_full_impl(&wire_ok, 64, 16).is_ok());
    }

    #[test]
    fn small_payload_stays_single_packet() {
        let payload = b"hello".to_vec();
        let wire = write_packet(7, &payload);
        assert_eq!(wire.len(), 4 + payload.len(), "小包不该多出续包头");
        let (seq, n, part) = read_packet_full(&wire).unwrap();
        assert_eq!((seq, n), (7, 4 + payload.len()));
        assert_eq!(part, payload);
    }
}
