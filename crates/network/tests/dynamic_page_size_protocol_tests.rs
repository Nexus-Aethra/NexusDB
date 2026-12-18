//! External-protocol e2e coverage for a 4 KiB database.
//!
//! Each test starts a real NetworkServer on an ephemeral loopback port and
//! speaks the public wire protocol directly over TCP.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use network::protocol::mysql as my;
use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

struct TestServer {
    // Drop order is intentional: stop the server before its manager and tempdir.
    server: NetworkServer,
    mgr: Arc<ShardManager>,
    _tmp: tempfile::TempDir,
}

impl TestServer {
    fn start(protocol: ProtocolKind, default_page_size: u16, worker_id_base: u32) -> Self {
        let tmp = tempfile::tempdir().expect("tempdir");
        let opts = ShardManagerOptions {
            num_shards: 1,
            block_root: tmp.path().to_path_buf(),
            create_if_missing: true,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            chunk_cache_size: 4,
            reply_bus_count: None,
            wal_mode: Default::default(),
            page_size: default_page_size,
        };
        let mgr = Arc::new(ShardManager::open(opts).expect("open manager"));
        mgr.create_db_with_page_size("app", default_page_size)
            .expect("create default db");
        mgr.create_table("app", "kv").expect("create default table");

        let sql_shared = network::new_sql_shared();
        sql_shared.set_cluster_ctl(mgr.clone());
        let config = NetworkServerConfig {
            listen_addr: "127.0.0.1:0".parse().expect("ephemeral listen addr"),
            shard_manager: mgr.clone(),
            worker_count: 1,
            default_db: "app".to_string(),
            default_table: "kv".to_string(),
            inbox_capacity: 64,
            protocol,
            limits: KvLimits::default(),
            auth_password: None,
            worker_id_base,
            sql_shared,
            tls_config: None,
            shared_workers: None,
        };
        let server = NetworkServer::start(config).expect("start server");
        Self {
            server,
            mgr,
            _tmp: tmp,
        }
    }

    fn addr(&self) -> SocketAddr {
        self.server.local_addr()
    }

    fn shutdown(self) {
        self.server.shutdown().expect("shutdown server");
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .expect("write timeout");
    stream.set_nodelay(true).expect("nodelay");
    stream
}

fn assert_db_page_size(mgr: &ShardManager, db: &str, expected: u16) {
    assert!(
        mgr.db_view()
            .all_with_page_size()
            .iter()
            .any(|(name, page_size)| name.as_ref() == db && *page_size == expected),
        "{db} must remain {expected}-byte pages"
    );
}

fn has_segment_store(root: &std::path::Path) -> bool {
    fn walk(dir: &std::path::Path) -> bool {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return false;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            if entry.file_name() == "segments"
                && let Ok(shards) = std::fs::read_dir(&path)
            {
                for shard in shards.flatten() {
                    if shard.file_name().to_string_lossy().starts_with("db_")
                        && shard.path().join("handles").join("handle.base").exists()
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

// ----- RESP -----

fn resp_command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn resp_line(stream: &mut TcpStream) -> Vec<u8> {
    let mut line = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        stream.read_exact(&mut byte).expect("read RESP line");
        line.push(byte[0]);
        if line.ends_with(b"\r\n") {
            return line;
        }
        assert!(line.len() < 1024, "unterminated RESP line");
    }
}

fn resp_reply(stream: &mut TcpStream) -> Vec<u8> {
    let mut reply = resp_line(stream);
    if reply[0] == b'$' {
        let len = std::str::from_utf8(&reply[1..reply.len() - 2])
            .expect("bulk length")
            .parse::<i64>()
            .expect("bulk length integer");
        if len >= 0 {
            let mut payload = vec![0u8; len as usize + 2];
            stream.read_exact(&mut payload).expect("read bulk payload");
            reply.extend_from_slice(&payload);
        }
    }
    reply
}

#[test]
fn resp_select_set_get_uses_4k_database() {
    let harness = TestServer::start(ProtocolKind::Resp, 4_096, 100);
    let db_id = harness.mgr.db_view().id_of("app").expect("default db id");
    assert_db_page_size(&harness.mgr, "app", 4_096);

    let mut stream = connect(harness.addr());
    stream
        .write_all(&resp_command(&[b"SELECT", db_id.to_string().as_bytes()]))
        .expect("send SELECT");
    assert_eq!(resp_reply(&mut stream), b"+OK\r\n");

    stream
        .write_all(&resp_command(&[b"SET", b"dynamic-key", b"dynamic-value"]))
        .expect("send SET");
    assert_eq!(resp_reply(&mut stream), b"+OK\r\n");
    stream
        .write_all(&resp_command(&[b"GET", b"dynamic-key"]))
        .expect("send GET");
    assert_eq!(resp_reply(&mut stream), b"$13\r\ndynamic-value\r\n");
    assert!(
        has_segment_store(harness._tmp.path()),
        "RESP operations must create a segment store"
    );

    drop(stream);
    harness.shutdown();
}

// ----- Minimal MySQL client -----

#[derive(Debug, PartialEq)]
enum MyResult {
    Ok(u64),
    Err(String),
    Rows(Vec<Vec<Option<String>>>),
}

struct MyConn {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl MyConn {
    fn login(addr: SocketAddr) -> Self {
        let stream = connect(addr);
        let mut conn = Self {
            stream,
            buf: Vec::new(),
        };
        let salt = conn.read_handshake();
        let token = my::native_password_token(&salt, "");
        let (_, response) = conn.login_native("root", &token);
        assert_eq!(response[0], 0x00, "login failed: {response:?}");
        conn
    }

    fn read_frame(&mut self) -> (u8, Vec<u8>) {
        loop {
            if let Some((seq, consumed, payload)) = my::read_packet(&self.buf) {
                self.buf.drain(..consumed);
                return (seq, payload);
            }
            let mut tmp = [0u8; 4096];
            let got = self.stream.read(&mut tmp).expect("read MySQL frame");
            assert!(got > 0, "MySQL connection closed");
            self.buf.extend_from_slice(&tmp[..got]);
        }
    }

    fn read_handshake(&mut self) -> [u8; 20] {
        let (seq, packet) = self.read_frame();
        assert_eq!(seq, 0);
        assert_eq!(packet[0], 10, "MySQL protocol version");
        let mut pos = 1;
        while packet[pos] != 0 {
            pos += 1;
        }
        pos += 1 + 4;
        let mut salt = [0u8; 20];
        salt[..8].copy_from_slice(&packet[pos..pos + 8]);
        pos += 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
        salt[8..20].copy_from_slice(&packet[pos..pos + 12]);
        salt
    }

    fn login_native(&mut self, user: &str, token: &[u8]) -> (u8, Vec<u8>) {
        let flags = my::CLIENT_PROTOCOL_41 | my::CLIENT_SECURE_CONNECTION | my::CLIENT_PLUGIN_AUTH;
        let mut packet = Vec::new();
        packet.extend_from_slice(&flags.to_le_bytes());
        packet.extend_from_slice(&0x0100_0000u32.to_le_bytes());
        packet.push(45);
        packet.extend_from_slice(&[0u8; 23]);
        packet.extend_from_slice(user.as_bytes());
        packet.push(0);
        packet.push(token.len() as u8);
        packet.extend_from_slice(token);
        packet.extend_from_slice(b"mysql_native_password\0");
        self.stream
            .write_all(&my::write_packet(1, &packet))
            .expect("send MySQL login");
        self.read_frame()
    }

    fn query(&mut self, sql: &str) -> MyResult {
        let mut packet = vec![my::COM_QUERY];
        packet.extend_from_slice(sql.as_bytes());
        self.stream
            .write_all(&my::write_packet(0, &packet))
            .expect("send MySQL query");
        let (_, first) = self.read_frame();
        match first[0] {
            0x00 => MyResult::Ok(first[1] as u64),
            0xFF => MyResult::Err(String::from_utf8_lossy(&first[9..]).into_owned()),
            column_count => {
                let column_count = column_count as usize;
                for _ in 0..column_count {
                    self.read_frame();
                }
                let (_, eof) = self.read_frame();
                assert_eq!(eof[0], 0xFE, "expected column EOF");
                let mut rows = Vec::new();
                loop {
                    let (_, packet) = self.read_frame();
                    if packet[0] == 0xFE && packet.len() < 9 {
                        break;
                    }
                    let mut row = Vec::with_capacity(column_count);
                    let mut pos = 0;
                    for _ in 0..column_count {
                        if packet[pos] == 0xFB {
                            row.push(None);
                            pos += 1;
                        } else {
                            let len = packet[pos] as usize;
                            pos += 1;
                            row.push(Some(
                                String::from_utf8_lossy(&packet[pos..pos + len]).into_owned(),
                            ));
                            pos += len;
                        }
                    }
                    rows.push(row);
                }
                MyResult::Rows(rows)
            }
        }
    }

    fn rows(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
        match self.query(sql) {
            MyResult::Rows(rows) => rows,
            other => panic!("expected rows for {sql:?}, got {other:?}"),
        }
    }
}

#[test]
fn mysql_create_database_and_query_table_with_4k_pages() {
    let harness = TestServer::start(ProtocolKind::Sql, 16_384, 200);
    let mut conn = MyConn::login(harness.addr());

    assert_eq!(
        conn.query("CREATE DATABASE dyn_mysql PAGE_SIZE=4096"),
        MyResult::Ok(0)
    );
    assert_db_page_size(&harness.mgr, "dyn_mysql", 4_096);
    assert_eq!(
        conn.rows(
            "SELECT page_size FROM information_schema.schemata WHERE schema_name = 'dyn_mysql'"
        ),
        vec![vec![Some("4096".into())]]
    );

    assert_eq!(conn.query("USE dyn_mysql"), MyResult::Ok(0));
    assert_eq!(
        conn.query("CREATE TABLE t (id INT PRIMARY KEY, v TEXT NOT NULL)"),
        MyResult::Ok(0)
    );
    assert_eq!(
        conn.query("INSERT INTO t VALUES (1, 'one'), (2, 'two')"),
        MyResult::Ok(2)
    );
    assert_eq!(
        conn.rows("SELECT id, v FROM t ORDER BY id"),
        vec![
            vec![Some("1".into()), Some("one".into())],
            vec![Some("2".into()), Some("two".into())],
        ]
    );
    let ddl = conn.rows("SHOW CREATE TABLE t");
    assert!(
        ddl[0][1]
            .as_deref()
            .unwrap_or_default()
            .contains("PAGE_SIZE=4096")
    );
    assert!(
        has_segment_store(harness._tmp.path()),
        "MySQL DDL/DML must create a segment store"
    );

    drop(conn);
    harness.shutdown();
}

// ----- Minimal HTTP client -----

struct HttpResponse {
    status: u16,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).expect("JSON response")
    }
}

struct HttpConn {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl HttpConn {
    fn connect(addr: SocketAddr) -> Self {
        Self {
            stream: connect(addr),
            buf: Vec::new(),
        }
    }

    fn request(&mut self, method: &str, path: &str, body: &str) -> HttpResponse {
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        self.stream
            .write_all(request.as_bytes())
            .expect("send HTTP");
        loop {
            if let Some(header_end) = self.buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&self.buf[..header_end]);
                let content_length = headers
                    .lines()
                    .find(|line| line.to_ascii_lowercase().starts_with("content-length:"))
                    .and_then(|line| line.split_once(':'))
                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                    .expect("Content-Length");
                let total = header_end + 4 + content_length;
                if self.buf.len() >= total {
                    let status = headers
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .and_then(|value| value.parse().ok())
                        .expect("HTTP status");
                    let body = self.buf[header_end + 4..total].to_vec();
                    self.buf.drain(..total);
                    return HttpResponse { status, body };
                }
            }
            let mut tmp = [0u8; 65536];
            let got = self.stream.read(&mut tmp).expect("read HTTP response");
            assert!(got > 0, "HTTP connection closed");
            self.buf.extend_from_slice(&tmp[..got]);
        }
    }

    fn sql(&mut self, db: &str, query: &str) -> HttpResponse {
        let body = serde_json::json!({ "db": db, "query": query }).to_string();
        self.request("POST", "/v1/sql", &body)
    }
}

#[test]
fn http_sql_create_database_insert_and_select_with_4k_pages() {
    network::http_config::set_cors_origin(Some("*".to_string()));
    network::metrics::init_start_time();
    let harness = TestServer::start(ProtocolKind::Http, 16_384, 300);
    let mut conn = HttpConn::connect(harness.addr());

    let response = conn.sql("app", "CREATE DATABASE dyn_http PAGE_SIZE=4096");
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    assert_eq!(response.json()["affected"], 0);
    assert_db_page_size(&harness.mgr, "dyn_http", 4_096);

    let response = conn.sql(
        "dyn_http",
        "CREATE TABLE t (id INT PRIMARY KEY, v TEXT NOT NULL)",
    );
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    let response = conn.sql("dyn_http", "INSERT INTO t VALUES (1, 'one'), (2, 'two')");
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    assert_eq!(response.json()["affected"], 2);

    let response = conn.sql("dyn_http", "SELECT id, v FROM t ORDER BY id");
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    assert_eq!(response.json()["columns"], serde_json::json!(["id", "v"]));
    assert_eq!(
        response.json()["rows"],
        serde_json::json!([[1, "one"], [2, "two"]])
    );

    let response = conn.sql(
        "dyn_http",
        "SELECT page_size FROM information_schema.schemata WHERE schema_name = 'dyn_http'",
    );
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    assert_eq!(response.json()["rows"], serde_json::json!([["4096"]]));

    // SELECT * keeps the stable three-column shape, while WHERE can still
    // filter on the additive page_size column.
    let response = conn.sql(
        "app",
        "SELECT * FROM information_schema.schemata WHERE page_size = '4096' ORDER BY schema_name",
    );
    assert_eq!(response.status, 200);
    assert_eq!(
        response.json()["columns"],
        serde_json::json!(["catalog_name", "schema_name", "default_character_set_name"])
    );
    assert_eq!(
        response.json()["rows"],
        serde_json::json!([["def", "dyn_http", "utf8mb4"]])
    );
    assert!(
        has_segment_store(harness._tmp.path()),
        "HTTP DDL/DML must create a segment store"
    );

    drop(conn);
    harness.shutdown();
}
