//! ⭐ Z2/Z3: SQL 门面 (MySQL wire protocol) e2e.
//!
//! 手写最小 MySQL 客户端: 握手 → mysql_native_password 登录 → COM_QUERY
//! → OK/ERR/文本结果集解析. 覆盖免密/密码/密码错/AuthSwitch 流程.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use network::protocol::mysql as my;
use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

fn start_sql_server(password: Option<&str>) -> (NetworkServer, Arc<ShardManager>) {
    start_sql_server_with_limits(password, KvLimits::default())
}

fn start_sql_server_with_limits(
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
        protocol: ProtocolKind::Sql,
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

fn start_segment_sql_server() -> (NetworkServer, Arc<ShardManager>, tempfile::TempDir) {
    start_segment_sql_server_with_shards(3)
}

fn start_segment_sql_server_with_shards(
    num_shards: usize,
) -> (NetworkServer, Arc<ShardManager>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards,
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
    let cfg = NetworkServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        shard_manager: mgr.clone(),
        worker_count: 1,
        default_db: "app".to_string(),
        default_table: "kv".to_string(),
        inbox_capacity: 64,
        protocol: ProtocolKind::Sql,
        limits: KvLimits::default(),
        auth_password: None,
        worker_id_base: 0,
        sql_shared: network::new_sql_shared(),
        tls_config: None,
        shared_workers: None,
    };
    let server = NetworkServer::start(cfg).expect("start server");
    (server, mgr, tmp)
}

fn has_segment_store(root: &std::path::Path) -> bool {
    fn walk(dir: &std::path::Path) -> bool {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return false;
        };
        for ent in rd.flatten() {
            let path = ent.path();
            if !path.is_dir() {
                continue;
            }
            if ent.file_name() == "segments"
                && let Ok(sub) = std::fs::read_dir(&path)
            {
                for s in sub.flatten() {
                    if s.file_name().to_string_lossy().starts_with("db_")
                        && s.path().join("handles").join("handle.base").exists()
                    {
                        return true;
                    }
                }
            }
            if walk(&path) {
                return true;
            }
        }
        false
    }
    walk(root)
}

// ===== 最小 MySQL 客户端 =====

struct MyConn {
    stream: TcpStream,
    buf: Vec<u8>,
}

/// 查询结果.
#[derive(Debug, PartialEq)]
enum QueryResult {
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
    fn connect(server: &NetworkServer) -> Self {
        Self::connect_addr(server.local_addr())
    }

    /// ⭐ Phase A: addr 版构造 (bench 多线程用).
    fn connect_addr(addr: std::net::SocketAddr) -> Self {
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
    fn login(&mut self, password: &str) {
        let salt = self.read_handshake();
        let token = my::native_password_token(&salt, password);
        let (_, resp) = self.login_native("root", &token);
        assert_eq!(resp[0], 0x00, "login should succeed");
    }

    fn read_frame(&mut self) -> (u8, Vec<u8>) {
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
    fn read_handshake(&mut self) -> [u8; 20] {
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
    fn login_native(&mut self, user: &str, token: &[u8]) -> (u8, Vec<u8>) {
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
    fn handshake_login(server: &NetworkServer, password: &str) -> Self {
        let mut c = Self::connect(server);
        let salt = c.read_handshake();
        let token = my::native_password_token(&salt, password);
        let (_, resp) = c.login_native("root", &token);
        assert_eq!(resp[0], 0x00, "login should succeed: {resp:?}");
        c
    }

    fn query(&mut self, stmt: &str) -> QueryResult {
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

    fn ids(&mut self, stmt: &str) -> Vec<String> {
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
    fn rows_len(&self) -> usize {
        match self {
            QueryResult::Rows(rows) => rows.len(),
            other => panic!("expect rows, got {other:?}"),
        }
    }

    fn err_code(&self) -> Option<u16> {
        match self {
            QueryResult::Err { code, .. } => Some(*code),
            _ => None,
        }
    }
}

/// execute 参数 (客户端侧).
enum MyParam {
    I64(i64),
    F64(f64),
    Str(Vec<u8>),
    Null,
}

impl MyConn {
    /// COM_STMT_PREPARE → (stmt_id, num_params).
    fn stmt_prepare(&mut self, sql: &str) -> Result<(u32, u16), u16> {
        let mut p = vec![0x16u8];
        p.extend_from_slice(sql.as_bytes());
        self.stream.write_all(&my::write_packet(0, &p)).unwrap();
        let (_, f) = self.read_frame();
        if f[0] == 0xFF {
            return Err(u16::from_le_bytes([f[1], f[2]]));
        }
        assert_eq!(f[0], 0x00);
        let stmt_id = u32::from_le_bytes([f[1], f[2], f[3], f[4]]);
        let num_cols = u16::from_le_bytes([f[5], f[6]]);
        let num_params = u16::from_le_bytes([f[7], f[8]]);
        assert_eq!(num_cols, 0, "prepare 报告 num_columns=0");
        // 参数定义包 × n + EOF
        if num_params > 0 {
            for _ in 0..num_params {
                self.read_frame();
            }
            let (_, eof) = self.read_frame();
            assert_eq!(eof[0], 0xFE);
        }
        Ok((stmt_id, num_params))
    }

    /// COM_STMT_EXECUTE → 二进制结果集解析 / OK affected / Err.
    fn stmt_execute(&mut self, stmt_id: u32, params: &[MyParam]) -> QueryResult {
        let mut p = vec![0x17u8];
        p.extend_from_slice(&stmt_id.to_le_bytes());
        p.push(0); // flags
        p.extend_from_slice(&1u32.to_le_bytes()); // iteration
        if !params.is_empty() {
            let mut bitmap = vec![0u8; params.len().div_ceil(8)];
            for (i, v) in params.iter().enumerate() {
                if matches!(v, MyParam::Null) {
                    bitmap[i / 8] |= 1 << (i % 8);
                }
            }
            p.extend_from_slice(&bitmap);
            p.push(1); // new_params_bound
            for v in params {
                let ty: u8 = match v {
                    MyParam::I64(_) => 0x08,
                    MyParam::F64(_) => 0x05,
                    MyParam::Str(_) => 0xFD,
                    MyParam::Null => 0x06,
                };
                p.push(ty);
                p.push(0);
            }
            for v in params {
                match v {
                    MyParam::I64(x) => p.extend_from_slice(&x.to_le_bytes()),
                    MyParam::F64(x) => p.extend_from_slice(&x.to_le_bytes()),
                    MyParam::Str(s) => {
                        assert!(s.len() < 251);
                        p.push(s.len() as u8);
                        p.extend_from_slice(s);
                    }
                    MyParam::Null => {}
                }
            }
        }
        self.stream.write_all(&my::write_packet(0, &p)).unwrap();
        // 响应: OK / ERR / 二进制结果集
        let (_, f) = self.read_frame();
        match f[0] {
            0x00 => QueryResult::Ok {
                affected: f[1] as u64,
            }, // lenenc 1B 快路径
            0xFF => QueryResult::Err {
                code: u16::from_le_bytes([f[1], f[2]]),
                msg: String::from_utf8_lossy(&f[9..]).into_owned(),
            },
            n => {
                let ncols = n as usize;
                // 列定义: 取每列 type 字节 (倒数第 5? 固定布局末尾: type,flags2,dec1,filler2)
                let mut types = Vec::with_capacity(ncols);
                for _ in 0..ncols {
                    let (_, c) = self.read_frame();
                    types.push(c[c.len() - 6]); // [type][flags u16][dec][filler u16]
                }
                let (_, eof) = self.read_frame();
                assert_eq!(eof[0], 0xFE);
                let mut rows = Vec::new();
                loop {
                    let (_, r) = self.read_frame();
                    if r[0] == 0xFE && r.len() < 9 {
                        break;
                    }
                    assert_eq!(r[0], 0x00, "binary row header");
                    let bl = (ncols + 7 + 2) / 8;
                    let bitmap = &r[1..1 + bl];
                    let mut pos = 1 + bl;
                    let mut row = Vec::with_capacity(ncols);
                    for (i, &ty) in types.iter().enumerate() {
                        let bit = i + 2;
                        if bitmap[bit / 8] & (1 << (bit % 8)) != 0 {
                            row.push(None);
                            continue;
                        }
                        match ty {
                            8 => {
                                let v = i64::from_le_bytes(r[pos..pos + 8].try_into().unwrap());
                                pos += 8;
                                row.push(Some(v.to_string()));
                            }
                            5 => {
                                let v = f64::from_le_bytes(r[pos..pos + 8].try_into().unwrap());
                                pos += 8;
                                row.push(Some(format!("{v}")));
                            }
                            _ => {
                                let l = r[pos] as usize; // 短串 lenenc 快路径
                                pos += 1;
                                row.push(Some(
                                    String::from_utf8_lossy(&r[pos..pos + l]).into_owned(),
                                ));
                                pos += l;
                            }
                        }
                    }
                    rows.push(row);
                }
                QueryResult::Rows(rows)
            }
        }
    }

    fn stmt_close(&mut self, stmt_id: u32) {
        let mut p = vec![0x19u8];
        p.extend_from_slice(&stmt_id.to_le_bytes());
        self.stream.write_all(&my::write_packet(0, &p)).unwrap();
        // 无响应
    }
}

fn start_sql_server_n(workers: usize) -> (NetworkServer, Arc<ShardManager>) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards: 3,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: Some(workers.max(3)),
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
        worker_count: workers,
        default_db: "app".to_string(),
        default_table: "kv".to_string(),
        inbox_capacity: 64,
        protocol: ProtocolKind::Sql,
        limits: KvLimits::default(),
        auth_password: None,
        worker_id_base: 0,
        sql_shared: network::new_sql_shared(),
        tls_config: None,
        shared_workers: None,
    };
    (NetworkServer::start(cfg).expect("start server"), mgr)
}

#[path = "sql_e2e/mysql_basic.rs"]
mod mysql_basic;
#[path = "sql_e2e/mysql_dml.rs"]
mod mysql_dml;
#[path = "sql_e2e/mysql_foreign_keys.rs"]
mod mysql_foreign_keys;
#[path = "sql_e2e/mysql_group_by.rs"]
mod mysql_group_by;
#[path = "sql_e2e/mysql_information_schema.rs"]
mod mysql_information_schema;
#[path = "sql_e2e/mysql_isolation.rs"]
mod mysql_isolation;
#[path = "sql_e2e/mysql_join_optimizer.rs"]
mod mysql_join_optimizer;
#[path = "sql_e2e/mysql_joins.rs"]
mod mysql_joins;
#[path = "sql_e2e/mysql_limits.rs"]
mod mysql_limits;
#[path = "sql_e2e/mysql_orm.rs"]
mod mysql_orm;
#[path = "sql_e2e/mysql_persistence.rs"]
mod mysql_persistence;
#[path = "sql_e2e/mysql_prepared.rs"]
mod mysql_prepared;
#[path = "sql_e2e/mysql_regression_guards.rs"]
mod mysql_regression_guards;
#[path = "sql_e2e/mysql_scan_insert.rs"]
mod mysql_scan_insert;
#[path = "sql_e2e/mysql_schema_types.rs"]
mod mysql_schema_types;
#[path = "sql_e2e/mysql_segment.rs"]
mod mysql_segment;
#[path = "sql_e2e/mysql_select.rs"]
mod mysql_select;
#[path = "sql_e2e/mysql_subqueries.rs"]
mod mysql_subqueries;
#[path = "sql_e2e/mysql_subquery_advanced.rs"]
mod mysql_subquery_advanced;
#[path = "sql_e2e/mysql_syntax.rs"]
mod mysql_syntax;
#[path = "sql_e2e/mysql_transactions.rs"]
mod mysql_transactions;
#[path = "sql_e2e/mysql_unique.rs"]
mod mysql_unique;
#[path = "sql_e2e/mysql_update.rs"]
mod mysql_update;
#[path = "sql_e2e/mysql_workers_bench.rs"]
mod mysql_workers_bench;
