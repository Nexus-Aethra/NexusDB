use super::*;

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
