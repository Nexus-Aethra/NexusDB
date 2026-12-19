//! SQL 执行层优化回归测试: 全列谓词下推 / 事务完整行路径 / IndexUnion 重叠去重.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use network::protocol::mysql as my;
use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

fn start_sql_server() -> (NetworkServer, Arc<ShardManager>) {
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
        limits: KvLimits::default(),
        auth_password: None,
        worker_id_base: 0,
        sql_shared: network::new_sql_shared(),
        tls_config: None,
        shared_workers: None,
    };
    let server = NetworkServer::start(cfg).expect("start server");
    (server, mgr)
}

struct MyConn {
    stream: TcpStream,
    buf: Vec<u8>,
}

#[derive(Debug, PartialEq)]
enum QueryResult {
    Ok { affected: u64 },
    Err { code: u16, msg: String },
    Rows(Vec<Vec<Option<String>>>),
}

impl MyConn {
    fn connect(server: &NetworkServer) -> Self {
        let stream = TcpStream::connect(server.local_addr()).expect("connect");
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        stream.set_nodelay(true).unwrap();
        Self {
            stream,
            buf: Vec::new(),
        }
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

    fn read_handshake(&mut self) -> [u8; 20] {
        let (seq, p) = self.read_frame();
        assert_eq!(seq, 0);
        assert_eq!(p[0], 10, "protocol version");
        let mut pos = 1;
        while p[pos] != 0 {
            pos += 1;
        }
        pos += 1 + 4;
        let mut salt = [0u8; 20];
        salt[..8].copy_from_slice(&p[pos..pos + 8]);
        pos += 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
        salt[8..20].copy_from_slice(&p[pos..pos + 12]);
        salt
    }

    fn handshake_login(server: &NetworkServer, password: &str) -> Self {
        let mut c = Self::connect(server);
        let salt = c.read_handshake();
        let token = my::native_password_token(&salt, password);
        let flags = my::CLIENT_PROTOCOL_41 | my::CLIENT_SECURE_CONNECTION | my::CLIENT_PLUGIN_AUTH;
        let mut p = Vec::new();
        p.extend_from_slice(&flags.to_le_bytes());
        p.extend_from_slice(&0x0100_0000u32.to_le_bytes());
        p.push(45);
        p.extend_from_slice(&[0u8; 23]);
        p.extend_from_slice(b"root");
        p.push(0);
        p.push(token.len() as u8);
        p.extend_from_slice(&token);
        p.extend_from_slice(b"mysql_native_password\0");
        c.stream.write_all(&my::write_packet(1, &p)).unwrap();
        let (_, resp) = c.read_frame();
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
            },
            0xFF => QueryResult::Err {
                code: u16::from_le_bytes([first[1], first[2]]),
                msg: String::from_utf8_lossy(&first[9..]).into_owned(),
            },
            n => {
                let ncols = n as usize;
                for _ in 0..ncols {
                    self.read_frame();
                }
                let (_, eof) = self.read_frame();
                assert_eq!(eof[0], 0xFE, "expect EOF after columns");
                let mut rows = Vec::new();
                loop {
                    let (_, rp) = self.read_frame();
                    if rp[0] == 0xFE && rp.len() < 9 {
                        break;
                    }
                    let mut row = Vec::with_capacity(ncols);
                    let mut pos = 0usize;
                    for _ in 0..ncols {
                        if rp[pos] == 0xFB {
                            row.push(None);
                            pos += 1;
                        } else {
                            let len = rp[pos] as usize;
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

/// 全列投影 SELECT * + 非索引列谓词: ScanFiltered 下推谓词, 返回列完整,
/// 不可下推谓词 (IS NULL / DECIMAL) 由 worker 残余过滤, LIMIT/OFFSET 语义不变.
#[test]
fn mysql_star_predicate_pushdown_full_columns() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score INT)"),
        QueryResult::Ok { affected: 0 }
    );
    for stmt in [
        "INSERT INTO t VALUES (1, 'a', 10)",
        "INSERT INTO t VALUES (2, 'b', 5)",
        "INSERT INTO t VALUES (3, 'c', 20)",
        "INSERT INTO t VALUES (4, NULL, NULL)",
    ] {
        assert_eq!(c.query(stmt), QueryResult::Ok { affected: 1 });
    }
    // 非索引列谓词 + SELECT *: 结果正确且返回全部 3 列
    assert_eq!(
        c.query("SELECT * FROM t WHERE score > 5"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("a".into()), Some("10".into())],
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
        ])
    );
    assert_eq!(
        c.query("SELECT * FROM t WHERE name = 'b'"),
        QueryResult::Rows(vec![vec![
            Some("2".into()),
            Some("b".into()),
            Some("5".into())
        ]])
    );
    // IS NULL 不可下推 (shard 跳过), worker 残余过滤 + 全列重建
    assert_eq!(
        c.query("SELECT * FROM t WHERE name IS NULL"),
        QueryResult::Rows(vec![vec![Some("4".into()), None, None]])
    );
    // WHERE 非恒真 → shard limit 不下推, worker 过滤后 early_cut 生效
    assert_eq!(
        c.query("SELECT * FROM t WHERE score > 5 LIMIT 1"),
        QueryResult::Rows(vec![vec![
            Some("1".into()),
            Some("a".into()),
            Some("10".into())
        ]])
    );
    // 无 WHERE → shard limit 可下推; 全局 pk 序 + OFFSET/LIMIT 仍正确
    assert_eq!(
        c.query("SELECT * FROM t LIMIT 2 OFFSET 1"),
        QueryResult::Rows(vec![
            vec![Some("2".into()), Some("b".into()), Some("5".into())],
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
        ])
    );
    // 无 WHERE 全表 SELECT *: 全列直通仍返回完整行 (含 NULL)
    assert_eq!(
        c.query("SELECT * FROM t"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("a".into()), Some("10".into())],
            vec![Some("2".into()), Some("b".into()), Some("5".into())],
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
            vec![Some("4".into()), None, None],
        ])
    );
    // 全列但列序打乱 (down_proj 长度 == schema 列数但非 identity): 重建后按投影序输出
    assert_eq!(
        c.query("SELECT score, name, id FROM t WHERE score > 5"),
        QueryResult::Rows(vec![
            vec![Some("10".into()), Some("a".into()), Some("1".into())],
            vec![Some("20".into()), Some("c".into()), Some("3".into())],
        ])
    );
    // 子集投影 (down_proj 长度 < schema 列数): 未下推列填 NULL, 过滤/投影列仍完整
    assert_eq!(
        c.query("SELECT id FROM t WHERE name = 'b'"),
        QueryResult::Rows(vec![vec![Some("2".into())]])
    );
    // IN 可下推: 全列结果完整
    assert_eq!(
        c.query("SELECT * FROM t WHERE name IN ('a', 'c')"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("a".into()), Some("10".into())],
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
        ])
    );
    // WHERE 非恒真 → 非零 OFFSET 在 worker 过滤后生效
    assert_eq!(
        c.query("SELECT * FROM t WHERE score > 5 LIMIT 1 OFFSET 1"),
        QueryResult::Rows(vec![vec![
            Some("3".into()),
            Some("c".into()),
            Some("20".into())
        ]])
    );
    // 有 ORDER BY → 不走 ScanFiltered 下推, 结果仍正确
    assert_eq!(
        c.query("SELECT * FROM t WHERE score > 5 ORDER BY score DESC"),
        QueryResult::Rows(vec![
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
            vec![Some("1".into()), Some("a".into()), Some("10".into())],
        ])
    );
    // COUNT(*) 路径: 全条件残余过滤, 计数准确
    assert_eq!(
        c.query("SELECT COUNT(*) FROM t WHERE score > 5"),
        QueryResult::Rows(vec![vec![Some("2".into())]])
    );

    // DECIMAL 谓词不可下推 (conds_to_scan_preds 跳过) → worker 残余过滤
    c.query("CREATE TABLE d (id INT PRIMARY KEY, bal DECIMAL(10,2))");
    c.query("INSERT INTO d VALUES (1, '100.50')");
    c.query("INSERT INTO d VALUES (2, '99.99')");
    c.query("INSERT INTO d VALUES (3, '12.34')");
    assert_eq!(
        c.query("SELECT * FROM d WHERE bal > 100"),
        QueryResult::Rows(vec![vec![Some("1".into()), Some("100.50".into())]])
    );

    // JSONB '?' 谓词不可下推 (shard 跳过) → worker 残余过滤 + 列重建
    c.query("CREATE TABLE j (id INT PRIMARY KEY, meta JSON, tag TEXT)");
    c.query("INSERT INTO j VALUES (1, '{\"a\":1,\"b\":2}', 'x')");
    c.query("INSERT INTO j VALUES (2, '{\"b\":2}', 'y')");
    c.query("INSERT INTO j VALUES (3, NULL, 'z')");
    assert_eq!(
        c.query("SELECT * FROM j WHERE meta ? 'a'"),
        QueryResult::Rows(vec![vec![
            Some("1".into()),
            Some("{\"a\":1,\"b\":2}".into()),
            Some("x".into()),
        ]])
    );
    // 子集+乱序投影 (id, tag) + JSON 残余: 完整列映射
    assert_eq!(
        c.query("SELECT id, tag FROM j WHERE meta ? 'b'"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("x".into())],
            vec![Some("2".into()), Some("y".into())],
        ])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// 事务内禁用下推 (OCC 读集登记): SELECT * WHERE 非索引列谓词走完整行路径,
/// 结果列完整, 且并发修改已读行时 COMMIT 必须报 1213.
#[test]
fn mysql_star_txn_keeps_full_row_path_and_occ() {
    let (server, mgr) = start_sql_server();
    let mut c1 = MyConn::handshake_login(&server, "");
    let mut c2 = MyConn::handshake_login(&server, "");
    c1.query("CREATE TABLE iso (id INT PRIMARY KEY, v INT)");
    for i in 1..=5 {
        c1.query(&format!("INSERT INTO iso VALUES ({i}, {})", i * 10));
    }

    c1.query("BEGIN ISOLATION LEVEL SERIALIZABLE");
    assert_eq!(
        c1.query("SELECT * FROM iso WHERE v > 15"),
        QueryResult::Rows(vec![
            vec![Some("2".into()), Some("20".into())],
            vec![Some("3".into()), Some("30".into())],
            vec![Some("4".into()), Some("40".into())],
            vec![Some("5".into()), Some("50".into())],
        ])
    );
    // 事务内子集投影也走完整行路径 (OCC 读集仍登记)
    assert_eq!(
        c1.query("SELECT id FROM iso WHERE v > 15"),
        QueryResult::Rows(vec![
            vec![Some("2".into())],
            vec![Some("3".into())],
            vec![Some("4".into())],
            vec![Some("5".into())],
        ])
    );
    assert_eq!(
        c2.query("UPDATE iso SET v = 99 WHERE id = 3"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c1.query("UPDATE iso SET v = 11 WHERE id = 1"),
        QueryResult::Ok { affected: 1 }
    );
    let r = c1.query("COMMIT");
    assert!(
        matches!(r, QueryResult::Err { code: 1213, .. }),
        "事务内 SELECT * 必须登记 OCC 读集: {r:?}"
    );

    drop(c1);
    drop(c2);
    server.shutdown().unwrap();
    drop(mgr);
}

/// OR→IndexUnion 重叠区间: 同一行不得被多个 IndexScan 重复回传;
/// 去重先于 ORDER BY / LIMIT / OFFSET / COUNT(*).
#[test]
fn mysql_index_union_overlapping_ranges_no_duplicates() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE u (id INT PRIMARY KEY, score INT, INDEX(score))"),
        QueryResult::Ok { affected: 0 }
    );
    for i in 1..=5 {
        assert_eq!(
            c.query(&format!("INSERT INTO u VALUES ({i}, {i})")),
            QueryResult::Ok { affected: 1 }
        );
    }
    // 两个上界无界范围重叠
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score > 2 OR score > 3"),
        vec!["3", "4", "5"]
    );
    // 等值分支与范围分支重叠 (范围扫描界含界)
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score = 3 OR score > 2"),
        vec!["3", "4", "5"]
    );
    // 去重后按 ORDER BY DESC + OFFSET/LIMIT 分页
    assert_eq!(
        c.ids(
            "SELECT id FROM u WHERE score > 1 OR score >= 3 ORDER BY score DESC LIMIT 2 OFFSET 1"
        ),
        vec!["4", "3"]
    );
    // COUNT(*) 不重复计数
    assert_eq!(
        c.query("SELECT COUNT(*) FROM u WHERE score > 2 OR score > 3"),
        QueryResult::Rows(vec![vec![Some("3".into())]])
    );
    // SELECT * 全列返回不重复
    assert_eq!(
        c.query("SELECT * FROM u WHERE score > 3 OR score >= 4"),
        QueryResult::Rows(vec![
            vec![Some("4".into()), Some("4".into())],
            vec![Some("5".into()), Some("5".into())],
        ])
    );
    // IN 区间 [2,3] 与等值 =3 重叠: 合并后不重复, 残余过滤精确
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score IN (2, 3) OR score = 3"),
        vec!["2", "3"]
    );
    // 不相交分支保持独立且按索引序归并
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score = 5 OR score = 1"),
        vec!["1", "5"]
    );
    // ORDER BY pk DESC + OFFSET/LIMIT 在合并+残余过滤后仍正确
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score > 2 OR score > 3 ORDER BY id DESC LIMIT 2 OFFSET 1"),
        vec!["4", "3"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// 主键区间扫描 (id > 0) 天然按 pk 升序; 带 ORDER BY 非 pk / DESC 时不得
/// 提前下推 LIMIT 或 early_cut, 必须全量收集后排序再分页.
#[test]
fn mysql_pk_range_order_by_limit_not_early_cut() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE r (id INT PRIMARY KEY, score INT)"),
        QueryResult::Ok { affected: 0 }
    );
    for (id, score) in [(1, 10), (2, 30), (3, 20), (4, 40), (5, 5)] {
        assert_eq!(
            c.query(&format!("INSERT INTO r VALUES ({id}, {score})")),
            QueryResult::Ok { affected: 1 }
        );
    }

    // 主键区间 + ORDER BY 非 pk DESC.
    assert_eq!(
        c.ids("SELECT id FROM r WHERE id > 0 ORDER BY score DESC LIMIT 2"),
        vec!["4", "2"]
    );
    // 主键区间 + ORDER BY pk DESC (pk 升序计划不能提前截断).
    assert_eq!(
        c.ids("SELECT id FROM r WHERE id > 0 ORDER BY id DESC LIMIT 2"),
        vec!["5", "4"]
    );
    // ORDER BY pk ASC 仍可走消排/下推快速路径.
    assert_eq!(
        c.ids("SELECT id FROM r WHERE id > 0 ORDER BY id ASC LIMIT 2"),
        vec!["1", "2"]
    );
    // OFFSET 同样在排序后生效.
    assert_eq!(
        c.ids("SELECT id FROM r WHERE id > 0 ORDER BY score DESC LIMIT 2 OFFSET 1"),
        vec!["2", "3"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// 主键区间 + 不可下推残余谓词 (IS NULL) / IN + LIMIT / 聚合查询.
#[test]
fn mysql_pk_range_residual_predicates_and_aggregates() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE p (id INT PRIMARY KEY, v INT)"),
        QueryResult::Ok { affected: 0 }
    );
    for (id, v) in [(1, 10), (2, 30), (3, 20), (4, 40), (5, 5)] {
        assert_eq!(
            c.query(&format!("INSERT INTO p VALUES ({id}, {v})")),
            QueryResult::Ok { affected: 1 }
        );
    }
    assert_eq!(
        c.query("INSERT INTO p VALUES (6, NULL)"),
        QueryResult::Ok { affected: 1 }
    );

    // IS NULL 留在 worker 残余过滤, 不得被 shard 当作普通 Eq NULL 全部过滤.
    assert_eq!(
        c.query("SELECT COUNT(*) FROM p WHERE id > 0 AND v IS NULL"),
        QueryResult::Rows(vec![vec![Some("1".into())]])
    );
    assert_eq!(
        c.ids("SELECT id FROM p WHERE id > 0 AND v IS NULL"),
        vec!["6"]
    );
    // 非全部条件下推时不得下推 shard LIMIT / early-cut (IN 与范围混合).
    assert_eq!(
        c.ids("SELECT id FROM p WHERE id > 0 AND v IN (5) ORDER BY id ASC LIMIT 1"),
        vec!["5"]
    );
    // 聚合 + 主键区间: 走 pk 区间扫描而不是不存在的二级索引 iid=0.
    assert_eq!(
        c.query("SELECT SUM(v) FROM p WHERE id > 0"),
        QueryResult::Rows(vec![vec![Some("105".into())]])
    );
    assert_eq!(
        c.query("SELECT COUNT(DISTINCT v) FROM p WHERE id > 0"),
        QueryResult::Rows(vec![vec![Some("5".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
