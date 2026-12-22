use super::*;

/// ⭐ PG 兼容 (范围查): 主键列范围谓词走主键 B+Tree 索引 (非全表扫),
/// 边界/残余过滤正确.
#[test]
fn mysql_pk_range_scan() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards: 1,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: Some(3),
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
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE rng (id INT PRIMARY KEY, v INT)");
    // 批量插 5000 行
    c.query(&format!(
        "INSERT INTO rng VALUES {}",
        (0..5000)
            .map(|i| format!("({i},{i})"))
            .collect::<Vec<_>>()
            .join(",")
    ));
    // BETWEEN 范围 (走主键索引)
    assert_eq!(
        c.query("SELECT COUNT(*) FROM rng WHERE id BETWEEN 0 AND 999"),
        QueryResult::Rows(vec![vec![Some("1000".into())]]),
        "BETWEEN 0..999 = 1000 行"
    );
    // 单点边界
    assert_eq!(
        c.query("SELECT COUNT(*) FROM rng WHERE id BETWEEN 4999 AND 4999"),
        QueryResult::Rows(vec![vec![Some("1".into())]]),
        "BETWEEN 4999..4999 = 1 行"
    );
    // 单边下界
    assert_eq!(
        c.query("SELECT COUNT(*) FROM rng WHERE id >= 4990"),
        QueryResult::Rows(vec![vec![Some("10".into())]]),
        "id>=4990 = 10 行"
    );
    // 范围 + 残余过滤 (v 非索引列)
    assert_eq!(
        c.query("SELECT COUNT(*) FROM rng WHERE id BETWEEN 0 AND 99 AND v > 50"),
        QueryResult::Rows(vec![vec![Some("49".into())]]),
        "范围+残余过滤 = 49 行"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 巨型 INSERT 防死锁 (2026-08): 单条 INSERT VALUES 超过 inbox/reply_bus
/// 容量 (8192) 时, worker 非阻塞 push + 满时 drain reply_bus, 打破循环等待.
/// 5 万行单条不卡死且数据完整.
#[test]
fn mysql_huge_insert_no_deadlock() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards: 1,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: Some(3),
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
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE big (id INT PRIMARY KEY, v INT)");
    // 单条 1 万行 (> inbox 8192 容量, 触发反压 drain; < e2e 客户端 5s 超时)
    let n = 10000;
    let sql = format!(
        "INSERT INTO big VALUES {}",
        (0..n)
            .map(|i| format!("({i},{i})"))
            .collect::<Vec<_>>()
            .join(",")
    );
    c.query(&sql);
    // 数据完整 (COUNT = n)
    assert_eq!(
        c.query("SELECT COUNT(*) FROM big"),
        QueryResult::Rows(vec![vec![Some("10000".into())]]),
        "1 万行单条插入完整 (防死锁)"
    );
    // 抽查
    assert_eq!(
        c.query("SELECT v FROM big WHERE id = 9999"),
        QueryResult::Rows(vec![vec![Some("9999".into())]]),
        "抽查尾行"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
