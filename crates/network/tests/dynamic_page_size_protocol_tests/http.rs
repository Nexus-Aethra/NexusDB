use super::*;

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
