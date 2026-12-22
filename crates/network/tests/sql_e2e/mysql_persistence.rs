use super::*;

/// 多连接并发写入跨 shard 完整性: 4 个连接各写 25 行, 最终行集/计数/更新/删除
/// 必须完全一致, 不得丢行、重复或出现部分可见.
#[test]
fn mysql_concurrent_writers_keep_all_rows_across_shards() {
    let (server, mgr) = start_sql_server(None);
    let mut setup = MyConn::handshake_login(&server, "");
    assert_eq!(
        setup.query("CREATE TABLE conc (id INT PRIMARY KEY, worker INT NOT NULL, payload TEXT)"),
        QueryResult::Ok { affected: 0 }
    );

    let addr = server.local_addr();
    let mut handles = Vec::new();
    for worker in 0..4_i64 {
        handles.push(std::thread::spawn(move || {
            let mut conn = MyConn::connect_addr(addr);
            conn.login("");
            for i in 0..25_i64 {
                let id = worker * 100 + i;
                let stmt =
                    format!("INSERT INTO conc VALUES ({id}, {worker}, 'payload-{worker}-{i}')");
                assert_eq!(
                    conn.query(&stmt),
                    QueryResult::Ok { affected: 1 },
                    "insert id {id}"
                );
            }
        }));
    }
    for handle in handles {
        handle.join().expect("writer thread");
    }

    assert_eq!(
        setup.query("SELECT COUNT(*) FROM conc"),
        QueryResult::Rows(vec![vec![Some("100".into())]])
    );
    let expected: Vec<String> = (0..4_i64)
        .flat_map(|worker| (0..25_i64).map(move |i| (worker * 100 + i).to_string()))
        .collect();
    assert_eq!(
        setup.ids("SELECT id FROM conc ORDER BY id ASC"),
        expected,
        "并发写入不得丢行/重复"
    );

    assert_eq!(
        setup.query("UPDATE conc SET payload = 'updated' WHERE worker = 1"),
        QueryResult::Ok { affected: 25 }
    );
    assert_eq!(
        setup.query("DELETE FROM conc WHERE worker = 3"),
        QueryResult::Ok { affected: 25 }
    );
    assert_eq!(
        setup.query("SELECT COUNT(*) FROM conc"),
        QueryResult::Rows(vec![vec![Some("75".into())]])
    );
    assert_eq!(
        setup.query("SELECT COUNT(*) FROM conc WHERE payload = 'updated'"),
        QueryResult::Rows(vec![vec![Some("25".into())]])
    );
    assert_eq!(
        setup.query("SELECT COUNT(*) FROM conc WHERE worker = 3"),
        QueryResult::Rows(vec![vec![Some("0".into())]])
    );

    drop(setup);
    server.shutdown().unwrap();
    drop(mgr);
}

/// 网络 SQL 持久化完备性: 行/事务提交/DECIMAL/NULL/主键约束在服务重启后保留,
/// 重启后仍可更新/删除.
#[test]
fn mysql_rows_transactions_and_constraints_survive_server_restart() {
    let (server, mgr, tmp) = start_segment_sql_server_with_shards(3);
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query(
            "CREATE TABLE durable (id INT PRIMARY KEY, email TEXT UNIQUE, amount DECIMAL(10,2), note TEXT)"
        ),
        QueryResult::Ok { affected: 0 }
    );
    for i in 0..20_i64 {
        let note = if i % 3 == 0 {
            "NULL".to_string()
        } else {
            format!("'note-{i}'")
        };
        assert_eq!(
            c.query(&format!(
                "INSERT INTO durable VALUES ({i}, 'u{i}@example.com', '{i}.50', {note})"
            )),
            QueryResult::Ok { affected: 1 }
        );
    }
    // 事务提交后的写入同样必须跨重启保留.
    assert_eq!(c.query("BEGIN"), QueryResult::Ok { affected: 0 });
    assert_eq!(
        c.query("INSERT INTO durable VALUES (100, 'u100@example.com', '100.00', NULL)"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c.query("UPDATE durable SET note = 'changed' WHERE id = 1"),
        QueryResult::Ok { affected: 1 }
    );
    assert!(matches!(c.query("COMMIT"), QueryResult::Ok { .. }));
    assert_eq!(
        c.query("SELECT COUNT(*) FROM durable"),
        QueryResult::Rows(vec![vec![Some("21".into())]])
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);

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
    let mgr2 = Arc::new(ShardManager::open(opts).expect("reopen shard manager"));
    let cfg = NetworkServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        shard_manager: mgr2.clone(),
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
    let server2 = NetworkServer::start(cfg).expect("restart server");
    let mut c2 = MyConn::handshake_login(&server2, "");

    assert_eq!(
        c2.query("SELECT COUNT(*) FROM durable"),
        QueryResult::Rows(vec![vec![Some("21".into())]])
    );
    assert_eq!(
        c2.query("SELECT amount, note FROM durable WHERE id = 3"),
        QueryResult::Rows(vec![vec![Some("3.50".into()), None]])
    );
    assert_eq!(
        c2.query("SELECT note FROM durable WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("changed".into())]])
    );
    assert_eq!(
        c2.query("SELECT note FROM durable WHERE id = 100"),
        QueryResult::Rows(vec![vec![None]])
    );
    // 重启后网络 INSERT 的既有幂等覆盖契约仍保持: 同主键覆盖不新增行.
    assert_eq!(
        c2.query("INSERT INTO durable VALUES (0, 'u0-new@example.com', '0.25', 'overwritten')"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c2.query("SELECT COUNT(*) FROM durable"),
        QueryResult::Rows(vec![vec![Some("21".into())]])
    );
    assert_eq!(
        c2.query("SELECT email, amount, note FROM durable WHERE id = 0"),
        QueryResult::Rows(vec![vec![
            Some("u0-new@example.com".into()),
            Some("0.25".into()),
            Some("overwritten".into()),
        ]])
    );
    // 重启后仍可更新/删除, 且计数一致.
    assert_eq!(
        c2.query("UPDATE durable SET note = 'post-restart' WHERE id = 2"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c2.query("DELETE FROM durable WHERE id = 4"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c2.query("SELECT COUNT(*) FROM durable"),
        QueryResult::Rows(vec![vec![Some("20".into())]])
    );
    assert_eq!(
        c2.query("SELECT note FROM durable WHERE id = 2"),
        QueryResult::Rows(vec![vec![Some("post-restart".into())]])
    );

    drop(c2);
    server2.shutdown().unwrap();
    drop(mgr2);
}
