//! ⭐ S4: PostgreSQL wire 门面 e2e — 手写最小 PG 客户端.
//! 覆盖: SSLRequest 拒绝 / startup / cleartext auth (成功+失败) /
//! simple Query 全流程 (DDL/DML/SELECT/工具命令) / 与 MySQL 门面同库互读.

use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::{ShardManager, ShardManagerOptions};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use storage::{IoBackend, IoBackendConfig};

fn start_pg_server(password: Option<&str>) -> (NetworkServer, Arc<ShardManager>) {
    start_pg_server_with_limits(password, KvLimits::default())
}

fn start_pg_server_with_limits(
    password: Option<&str>,
    limits: KvLimits,
) -> (NetworkServer, Arc<ShardManager>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards: 3,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: None,
        wal_mode: Default::default(),
        page_size: 16384,
    };
    let mgr = Arc::new(ShardManager::open(opts).expect("open mgr"));
    mgr.create_db("app").expect("create db");
    mgr.create_table("app", "kv").expect("create table");
    std::mem::forget(tmp);

    let cfg = NetworkServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        shard_manager: mgr.clone(),
        worker_count: 1,
        default_db: "app".to_string(),
        default_table: "kv".to_string(),
        inbox_capacity: 64,
        protocol: ProtocolKind::Pg,
        limits,
        auth_password: password.map(|s| s.to_string()),
        worker_id_base: 0,
        sql_shared: network::new_sql_shared(),
        tls_config: None,
        shared_workers: None,
    };
    let server = NetworkServer::start(cfg).expect("start server");
    (server, mgr)
}

// ===== 最小 PG 客户端 =====

struct PgConn {
    stream: TcpStream,
    buf: Vec<u8>,
    /// ⭐ 事务 v1: 最近一次 ReadyForQuery 的状态字节 ('I'/'T'/'E').
    last_ready: u8,
}

#[derive(Debug, PartialEq)]
enum PgResult {
    /// CommandComplete tag (无结果集).
    Complete(String),
    /// 结果集: (列名, 行) — 单元 None = NULL.
    Rows(Vec<String>, Vec<Vec<Option<String>>>),
    /// ErrorResponse: SQLSTATE + message.
    Err(String, String),
}

impl PgConn {
    fn connect(server: &NetworkServer) -> Self {
        let stream = TcpStream::connect(server.local_addr()).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        Self {
            stream,
            buf: Vec::new(),
            last_ready: 0,
        }
    }

    fn fill(&mut self) {
        let mut tmp = [0u8; 65536];
        let n = self.stream.read(&mut tmp).expect("read");
        assert!(n > 0, "peer closed");
        self.buf.extend_from_slice(&tmp[..n]);
    }

    /// 读一个带 type 的帧.
    fn read_frame(&mut self) -> (u8, Vec<u8>) {
        loop {
            if self.buf.len() >= 5 {
                let len = u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]])
                    as usize;
                if self.buf.len() > len {
                    let ty = self.buf[0];
                    let payload = self.buf[5..1 + len].to_vec();
                    self.buf.drain(..1 + len);
                    return (ty, payload);
                }
            }
            self.fill();
        }
    }

    fn send_startup(&mut self, user: &str, database: Option<&str>) {
        let mut p = 196608u32.to_be_bytes().to_vec();
        p.extend_from_slice(b"user\0");
        p.extend_from_slice(user.as_bytes());
        p.push(0);
        if let Some(db) = database {
            p.extend_from_slice(b"database\0");
            p.extend_from_slice(db.as_bytes());
            p.push(0);
        }
        p.push(0);
        let mut out = ((p.len() + 4) as u32).to_be_bytes().to_vec();
        out.extend_from_slice(&p);
        self.stream.write_all(&out).unwrap();
    }

    fn send_frame(&mut self, ty: u8, payload: &[u8]) {
        let mut out = vec![ty];
        out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(payload);
        self.stream.write_all(&out).unwrap();
    }

    /// 完整登录 (可选 SSLRequest 前奏); 返回是否成功.
    fn login(
        server: &NetworkServer,
        password: Option<&str>,
        ssl_probe: bool,
    ) -> Result<Self, (String, String)> {
        let mut c = Self::connect(server);
        if ssl_probe {
            // SSLRequest → 'N'
            let mut req = 8u32.to_be_bytes().to_vec();
            req.extend_from_slice(&80877103u32.to_be_bytes());
            c.stream.write_all(&req).unwrap();
            let mut one = [0u8; 1];
            c.stream.read_exact(&mut one).unwrap();
            assert_eq!(one[0], b'N', "SSL 应被拒绝");
        }
        c.send_startup("tester", None);
        // ⭐ F82: SCRAM-SHA-256 客户端状态
        let mut scram_cf_bare: Vec<u8> = Vec::new();
        let mut scram_cnonce: Vec<u8> = Vec::new();
        loop {
            let (ty, p) = c.read_frame();
            match ty {
                b'R' => {
                    let code = u32::from_be_bytes([p[0], p[1], p[2], p[3]]);
                    match code {
                        0 => {} // AuthenticationOk
                        3 => {
                            // cleartext password (兼容分支; 现服务端默认 SCRAM)
                            let mut pw = password.unwrap_or("").as_bytes().to_vec();
                            pw.push(0);
                            c.send_frame(b'p', &pw);
                        }
                        10 => {
                            // AuthenticationSASL → 发 SASLInitialResponse (SCRAM-SHA-256)
                            use network::protocol::crypto as cr;
                            scram_cnonce = cr::rand_printable(24);
                            let cf_bare =
                                format!("n=,r={}", String::from_utf8_lossy(&scram_cnonce));
                            scram_cf_bare = cf_bare.clone().into_bytes();
                            let client_first = format!("n,,{cf_bare}");
                            let mut payload = b"SCRAM-SHA-256\0".to_vec();
                            payload.extend_from_slice(&(client_first.len() as u32).to_be_bytes());
                            payload.extend_from_slice(client_first.as_bytes());
                            c.send_frame(b'p', &payload);
                        }
                        11 => {
                            // AuthenticationSASLContinue: server-first "r=..,s=..,i=.."
                            use network::protocol::crypto as cr;
                            let server_first = &p[4..];
                            let sf = String::from_utf8_lossy(server_first).into_owned();
                            let nonce = sf.split(',').find_map(|k| k.strip_prefix("r=")).unwrap();
                            let salt_b64 =
                                sf.split(',').find_map(|k| k.strip_prefix("s=")).unwrap();
                            let iter: u32 = sf
                                .split(',')
                                .find_map(|k| k.strip_prefix("i="))
                                .unwrap()
                                .parse()
                                .unwrap();
                            assert!(
                                nonce.as_bytes().starts_with(&scram_cnonce),
                                "server nonce must extend client nonce"
                            );
                            let salt = cr::base64_decode(salt_b64.as_bytes()).unwrap();
                            let pw = password.unwrap_or("");
                            let salted = cr::pbkdf2_sha256_32(pw.as_bytes(), &salt, iter);
                            let client_key = cr::hmac_sha256(&salted, b"Client Key");
                            let stored_key = cr::sha256(&client_key);
                            let cfwp = format!("c=biws,r={nonce}");
                            let mut auth_msg = scram_cf_bare.clone();
                            auth_msg.push(b',');
                            auth_msg.extend_from_slice(server_first);
                            auth_msg.push(b',');
                            auth_msg.extend_from_slice(cfwp.as_bytes());
                            let client_sig = cr::hmac_sha256(&stored_key, &auth_msg);
                            let proof: Vec<u8> =
                                (0..32).map(|i| client_key[i] ^ client_sig[i]).collect();
                            let client_final = format!("{cfwp},p={}", cr::base64_encode(&proof));
                            c.send_frame(b'p', client_final.as_bytes());
                        }
                        12 => {} // AuthenticationSASLFinal (v=..) — 忽略验证
                        other => panic!("unexpected auth code {other}"),
                    }
                }
                b'S' | b'K' => {} // ParameterStatus / BackendKeyData
                b'Z' => return Ok(c),
                b'E' => return Err(parse_error(&p)),
                other => panic!("unexpected frame {other}"),
            }
        }
    }

    /// simple Query → 聚合到 ReadyForQuery.
    fn query(&mut self, sql: &str) -> PgResult {
        let mut p = sql.as_bytes().to_vec();
        p.push(0);
        self.send_frame(b'Q', &p);
        let mut cols: Vec<String> = Vec::new();
        let mut rows: Vec<Vec<Option<String>>> = Vec::new();
        let mut complete = String::new();
        let mut err: Option<(String, String)> = None;
        loop {
            let (ty, p) = self.read_frame();
            match ty {
                b'T' => {
                    let n = u16::from_be_bytes([p[0], p[1]]) as usize;
                    let mut pos = 2;
                    for _ in 0..n {
                        let end = p[pos..].iter().position(|&b| b == 0).unwrap() + pos;
                        cols.push(String::from_utf8_lossy(&p[pos..end]).into_owned());
                        pos = end + 1 + 18; // NUL + 固定 18B 列元数据
                    }
                }
                b'D' => {
                    let n = u16::from_be_bytes([p[0], p[1]]) as usize;
                    let mut pos = 2;
                    let mut r = Vec::with_capacity(n);
                    for _ in 0..n {
                        let len = i32::from_be_bytes([p[pos], p[pos + 1], p[pos + 2], p[pos + 3]]);
                        pos += 4;
                        if len < 0 {
                            r.push(None);
                        } else {
                            let l = len as usize;
                            r.push(Some(String::from_utf8_lossy(&p[pos..pos + l]).into_owned()));
                            pos += l;
                        }
                    }
                    rows.push(r);
                }
                b'C' => {
                    let end = p.iter().position(|&b| b == 0).unwrap_or(p.len());
                    complete = String::from_utf8_lossy(&p[..end]).into_owned();
                }
                b'E' => err = Some(parse_error(&p)),
                b'I' => complete = "EMPTY".into(),
                b'Z' => {
                    self.last_ready = p[0];
                    if let Some((code, msg)) = err {
                        return PgResult::Err(code, msg);
                    }
                    if !cols.is_empty() {
                        return PgResult::Rows(cols, rows);
                    }
                    return PgResult::Complete(complete);
                }
                other => panic!("unexpected frame {other}"),
            }
        }
    }

    /// 单列 id 便捷提取.
    fn ids(&mut self, sql: &str) -> Vec<String> {
        match self.query(sql) {
            PgResult::Rows(_, rows) => rows.into_iter().map(|r| r[0].clone().unwrap()).collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    }
}

fn parse_error(p: &[u8]) -> (String, String) {
    let (mut code, mut msg) = (String::new(), String::new());
    for f in p.split(|&b| b == 0) {
        match f.first() {
            Some(b'C') => code = String::from_utf8_lossy(&f[1..]).into_owned(),
            Some(b'M') => msg = String::from_utf8_lossy(&f[1..]).into_owned(),
            _ => {}
        }
    }
    (code, msg)
}

impl PgConn {
    fn send_parse(&mut self, name: &str, query: &str, oids: &[u32]) {
        let mut p = Vec::new();
        p.extend_from_slice(name.as_bytes());
        p.push(0);
        p.extend_from_slice(query.as_bytes());
        p.push(0);
        p.extend_from_slice(&(oids.len() as u16).to_be_bytes());
        for o in oids {
            p.extend_from_slice(&o.to_be_bytes());
        }
        self.send_frame(b'P', &p);
    }

    /// params: (格式码, 值 bytes 或 None=NULL)
    fn send_bind(&mut self, stmt: &str, params: &[(u16, Option<Vec<u8>>)]) {
        let mut p = Vec::new();
        p.push(0); // unnamed portal
        p.extend_from_slice(stmt.as_bytes());
        p.push(0);
        p.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for (f, _) in params {
            p.extend_from_slice(&f.to_be_bytes());
        }
        p.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for (_, v) in params {
            match v {
                None => p.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(b) => {
                    p.extend_from_slice(&(b.len() as u32).to_be_bytes());
                    p.extend_from_slice(b);
                }
            }
        }
        p.extend_from_slice(&0u16.to_be_bytes()); // 结果格式: 全文本
        self.send_frame(b'B', &p);
    }

    fn send_simple(&mut self, ty: u8, name_payload: &[u8]) {
        self.send_frame(ty, name_payload);
    }

    /// 读到 ReadyForQuery, 返回 (帧类型序列, 行, CommandComplete tag, 错误).
    #[allow(clippy::type_complexity)]
    fn drain_until_ready(
        &mut self,
    ) -> (
        Vec<u8>,
        Vec<Vec<Option<String>>>,
        String,
        Option<(String, String)>,
    ) {
        let mut types = Vec::new();
        let mut rows = Vec::new();
        let mut tag = String::new();
        let mut err = None;
        loop {
            let (ty, p) = self.read_frame();
            types.push(ty);
            match ty {
                b'D' => {
                    let n = u16::from_be_bytes([p[0], p[1]]) as usize;
                    let mut pos = 2;
                    let mut r = Vec::with_capacity(n);
                    for _ in 0..n {
                        let len = i32::from_be_bytes([p[pos], p[pos + 1], p[pos + 2], p[pos + 3]]);
                        pos += 4;
                        if len < 0 {
                            r.push(None);
                        } else {
                            let l = len as usize;
                            r.push(Some(String::from_utf8_lossy(&p[pos..pos + l]).into_owned()));
                            pos += l;
                        }
                    }
                    rows.push(r);
                }
                b'C' => {
                    let end = p.iter().position(|&b| b == 0).unwrap_or(p.len());
                    tag = String::from_utf8_lossy(&p[..end]).into_owned();
                }
                b'E' => err = Some(parse_error(&p)),
                b'Z' => return (types, rows, tag, err),
                _ => {}
            }
        }
    }
}

#[path = "pg_e2e/pg_aggregates.rs"]
mod pg_aggregates;
#[path = "pg_e2e/pg_basic.rs"]
mod pg_basic;
#[path = "pg_e2e/pg_extended.rs"]
mod pg_extended;
#[path = "pg_e2e/pg_transactions.rs"]
mod pg_transactions;
