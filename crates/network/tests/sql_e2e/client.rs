use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use network::NetworkServer;
use network::protocol::mysql as my;

pub(super) struct MyConn {
    pub(super) stream: TcpStream,
    pub(super) buf: Vec<u8>,
}

/// 查询结果.
#[derive(Debug, PartialEq)]
pub(super) enum QueryResult {
    Ok {
        affected: u64,
    },
    Err {
        code: u16,
        msg: String,
    },
    /// 文本结果集: 每行每列 Option<String> (None = NULL).
    Rows(Vec<Vec<Option<String>>>),
}

impl MyConn {
    pub(super) fn connect(server: &NetworkServer) -> Self {
        Self::connect_addr(server.local_addr())
    }

    /// ⭐ Phase A: addr 版构造 (bench 多线程用).
    pub(super) fn connect_addr(addr: std::net::SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        stream.set_nodelay(true).unwrap();
        Self {
            stream,
            buf: Vec::new(),
        }
    }

    /// ⭐ Phase A: 已连接后登录 (免 &NetworkServer).
    pub(super) fn login(&mut self, password: &str) {
        let salt = self.read_handshake();
        let token = my::native_password_token(&salt, password);
        let (_, resp) = self.login_native("root", &token);
        assert_eq!(resp[0], 0x00, "login should succeed");
    }

    pub(super) fn read_frame(&mut self) -> (u8, Vec<u8>) {
        loop {
            if let Some((seq, n, payload)) = my::read_packet(&self.buf) {
                self.buf.drain(..n);
                return (seq, payload);
            }
            let mut tmp = [0u8; 4096];
            let got = self.stream.read(&mut tmp).expect("read");
            assert!(got > 0, "connection closed");
            self.buf.extend_from_slice(&tmp[..got]);
        }
    }

    /// 读握手 → 提取 salt.
    pub(super) fn read_handshake(&mut self) -> [u8; 20] {
        let (seq, p) = self.read_frame();
        assert_eq!(seq, 0);
        assert_eq!(p[0], 10, "protocol version");
        let mut pos = 1;
        while p[pos] != 0 {
            pos += 1; // server version
        }
        pos += 1 + 4; // NUL + thread_id
        let mut salt = [0u8; 20];
        salt[..8].copy_from_slice(&p[pos..pos + 8]);
        pos += 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10; // salt1+filler+caps_lo+charset+status+caps_hi+len+reserved
        salt[8..20].copy_from_slice(&p[pos..pos + 12]);
        salt
    }

    /// 发 HandshakeResponse41 (native plugin). 返回服务端响应帧.
    pub(super) fn login_native(&mut self, user: &str, token: &[u8]) -> (u8, Vec<u8>) {
        let flags = my::CLIENT_PROTOCOL_41 | my::CLIENT_SECURE_CONNECTION | my::CLIENT_PLUGIN_AUTH;
        let mut p = Vec::new();
        p.extend_from_slice(&flags.to_le_bytes());
        p.extend_from_slice(&0x0100_0000u32.to_le_bytes());
        p.push(45);
        p.extend_from_slice(&[0u8; 23]);
        p.extend_from_slice(user.as_bytes());
        p.push(0);
        p.push(token.len() as u8);
        p.extend_from_slice(token);
        p.extend_from_slice(b"mysql_native_password\0");
        self.stream.write_all(&my::write_packet(1, &p)).unwrap();
        self.read_frame()
    }

    /// 完整登录 (握手 + native 登录), 断言成功.
    pub(super) fn handshake_login(server: &NetworkServer, password: &str) -> Self {
        let mut c = Self::connect(server);
        let salt = c.read_handshake();
        let token = my::native_password_token(&salt, password);
        let (_, resp) = c.login_native("root", &token);
        assert_eq!(resp[0], 0x00, "login should succeed: {resp:?}");
        c
    }

    pub(super) fn query(&mut self, stmt: &str) -> QueryResult {
        let mut p = vec![my::COM_QUERY];
        p.extend_from_slice(stmt.as_bytes());
        self.stream.write_all(&my::write_packet(0, &p)).unwrap();
        let (_, first) = self.read_frame();
        match first[0] {
            0x00 => QueryResult::Ok {
                affected: first[1] as u64,
            }, // affected < 251
            0xFF => QueryResult::Err {
                code: u16::from_le_bytes([first[1], first[2]]),
                msg: String::from_utf8_lossy(&first[9..]).into_owned(),
            },
            n => {
                let ncols = n as usize; // 列数 < 251
                for _ in 0..ncols {
                    self.read_frame(); // 列定义
                }
                let (_, eof) = self.read_frame();
                assert_eq!(eof[0], 0xFE, "expect EOF after columns");
                let mut rows = Vec::new();
                loop {
                    let (_, rp) = self.read_frame();
                    if rp[0] == 0xFE && rp.len() < 9 {
                        break; // 尾 EOF
                    }
                    let mut row = Vec::with_capacity(ncols);
                    let mut pos = 0usize;
                    for _ in 0..ncols {
                        if rp[pos] == 0xFB {
                            row.push(None);
                            pos += 1;
                        } else {
                            let len = rp[pos] as usize; // 测试值 < 251
                            pos += 1;
                            row.push(Some(
                                String::from_utf8_lossy(&rp[pos..pos + len]).into_owned(),
                            ));
                            pos += len;
                        }
                    }
                    rows.push(row);
                }
                QueryResult::Rows(rows)
            }
        }
    }

    pub(super) fn ids(&mut self, stmt: &str) -> Vec<String> {
        match self.query(stmt) {
            QueryResult::Rows(rows) => rows
                .iter()
                .map(|r| r[0].clone().expect("id 非 NULL"))
                .collect(),
            other => panic!("expect rows, got {other:?}"),
        }
    }
}

impl QueryResult {
    /// 结果集行数 (非结果集 → panic, 测试断言用).
    pub(super) fn rows_len(&self) -> usize {
        match self {
            QueryResult::Rows(rows) => rows.len(),
            other => panic!("expect rows, got {other:?}"),
        }
    }

    pub(super) fn err_code(&self) -> Option<u16> {
        match self {
            QueryResult::Err { code, .. } => Some(*code),
            _ => None,
        }
    }
}
