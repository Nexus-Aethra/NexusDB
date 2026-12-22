use super::*;

/// 跨 shard 全局唯一: 不同 pk 同值必拒 (旗舰); 幂等重插; 删后重插 (懒校对自愈);
/// 事务内 / UPDATE 全局唯一列 → v1 边界拒绝.
#[test]
fn mysql_global_unique() {
    // 多 shard (默认 6) 才是 gap 场景 — start_sql_server 用默认配置
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE gu (id INT PRIMARY KEY, email TEXT GLOBAL UNIQUE, name TEXT)");
    assert_eq!(
        c.query("INSERT INTO gu VALUES (1, 'a@x', 'alice')"),
        QueryResult::Ok { affected: 1 }
    );

    // 旗舰: 不同 pk (落不同 shard) 同 email → 必拒 1062
    let r = c.query("INSERT INTO gu VALUES (2, 'a@x', 'bob')");
    assert!(
        matches!(r, QueryResult::Err { code: 1062, .. }),
        "跨 shard 同 email 应拒 1062: {r:?}"
    );
    // 遍历多个 pk, 全部拒 (确保不是碰巧同 shard)
    for id in 3..12 {
        let r = c.query(&format!("INSERT INTO gu VALUES ({id}, 'a@x', 'x')"));
        assert!(
            matches!(r, QueryResult::Err { code: 1062, .. }),
            "id={id}: {r:?}"
        );
    }
    // 不同 email 各自成功
    for id in 20..30 {
        assert_eq!(
            c.query(&format!("INSERT INTO gu VALUES ({id}, 'e{id}@x', 'n')")),
            QueryResult::Ok { affected: 1 },
            "id={id}"
        );
    }

    // 幂等重插同 (pk, email)
    assert_eq!(
        c.query("INSERT INTO gu VALUES (1, 'a@x', 'alice2')"),
        QueryResult::Ok { affected: 1 },
        "同 pk 同 email 幂等"
    );

    // 删后重插同 email (懒校对: 旧 COMMITTED 坑回查行已删 → 抢占)
    assert_eq!(
        c.query("DELETE FROM gu WHERE id = 1"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c.query("INSERT INTO gu VALUES (99, 'a@x', 'new-owner')"),
        QueryResult::Ok { affected: 1 },
        "删后同 email 应可被新 pk 占用 (懒校对自愈)"
    );
    // 现在 99 持有 a@x, 再插又该拒
    let r = c.query("INSERT INTO gu VALUES (100, 'a@x', 'z')");
    assert!(matches!(r, QueryResult::Err { code: 1062, .. }), "{r:?}");

    // v1 边界: 事务内写全局唯一表 → 拒
    c.query("BEGIN");
    let r = c.query("INSERT INTO gu VALUES (200, 'txn@x', 't')");
    assert!(
        matches!(r, QueryResult::Err { .. }),
        "事务内全局唯一写应拒: {r:?}"
    );
    c.query("ROLLBACK");
    // v1 边界: UPDATE 全局唯一列 → 拒
    let r = c.query("UPDATE gu SET email = 'moved@x' WHERE id = 99");
    assert!(
        matches!(r, QueryResult::Err { .. }),
        "UPDATE 全局唯一列应拒: {r:?}"
    );
    // 但 UPDATE 非全局唯一列 OK
    assert_eq!(
        c.query("UPDATE gu SET name = 'renamed' WHERE id = 99"),
        QueryResult::Ok { affected: 1 }
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// 普通 UNIQUE (非 global) 行为不变: 单 shard 拒, 跨 shard best-effort (回归保护).
#[test]
fn mysql_plain_unique_unchanged() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards: 1, // 单 shard: 普通 UNIQUE 必拒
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
    c.query("CREATE TABLE p (id INT PRIMARY KEY, email TEXT UNIQUE)");
    c.query("INSERT INTO p VALUES (1, 'a@x')");
    let r = c.query("INSERT INTO p VALUES (2, 'a@x')");
    assert!(
        matches!(r, QueryResult::Err { code: 1062, .. }),
        "普通 UNIQUE 单 shard 拒: {r:?}"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ PG 兼容 (FMT_VER 7): 复合 UNIQUE — 整组唯一 (拼接 key + IVAL_COMPOSITE).
/// 同首列不同次列允许; 整组重复必拒 (1062); 复合索引不参与单列扫描 (正确性保底).
#[test]
fn mysql_composite_unique() {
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
    c.query("CREATE TABLE uq (a INT, b INT, UNIQUE(a, b))");
    c.query("INSERT INTO uq VALUES (1, 1)");
    c.query("INSERT INTO uq VALUES (1, 2)"); // 同 a 不同 b: 允许
    let r = c.query("INSERT INTO uq VALUES (1, 1)"); // 整组重复: 拒
    assert!(
        matches!(r, QueryResult::Err { code: 1062, .. }),
        "复合 UNIQUE 整组重复必拒: {r:?}"
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM uq"),
        QueryResult::Rows(vec![vec![Some("2".into())]]),
        "冲突行零写入"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ P2-1 (审计 2026-10-16): 复合索引查询正确性.
/// 修复前: (a) OR 混合算子命中复合索引 (无同首列单列索引) → IndexUnion 选中
/// 复合 iid → shard 端单列界对复合 enc_val (0x04 头) memcmp 立即 Break →
/// 静默返空; (b) 首列等值退全表 (功能性浪费).
#[test]
fn mysql_composite_index_query_correctness() {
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
    c.query("CREATE TABLE uq (id INT PRIMARY KEY, a INT, b INT, UNIQUE(a, b))");
    for (id, a, b) in [(1, 1, 1), (2, 1, 2), (3, 2, 1), (4, 3, 9)] {
        c.query(&format!("INSERT INTO uq VALUES ({id}, {a}, {b})"));
    }
    // 首列等值 → 前缀扫 (修复前: 全表, 结果对但走不了索引)
    assert_eq!(
        c.query("SELECT id FROM uq WHERE a = 1 ORDER BY id"),
        QueryResult::Rows(vec![vec![Some("1".into())], vec![Some("2".into())]]),
        "复合索引首列等值必须查全"
    );
    // 首列等值 + 次列等值 → 前缀扫 + 残余过滤
    assert_eq!(
        c.query("SELECT id FROM uq WHERE a = 1 AND b = 2"),
        QueryResult::Rows(vec![vec![Some("2".into())]]),
        "a=1 AND b=2 必须只命中 (1,2)"
    );
    // ⭐ P2-1: 覆盖索引护栏 — 复合索引免回表路径解不出复合值段会丢行;
    // COUNT/投影 ⊆ {首列, pk} 都必须回表拿正确结果
    assert_eq!(
        c.query("SELECT COUNT(*) FROM uq WHERE a = 1"),
        QueryResult::Rows(vec![vec![Some("2".into())]]),
        "复合索引 COUNT 必须回表计数 (禁覆盖)"
    );
    match c.query("SELECT a, id FROM uq WHERE a = 1 ORDER BY id") {
        QueryResult::Rows(rows) => {
            assert_eq!(rows.len(), 2, "复合索引投影查询必须回表: {rows:?}");
            assert!(rows.iter().all(|r| r[0].as_deref() == Some("1")));
        }
        other => panic!("expected Rows, got {other:?}"),
    }
    // OR 混合算子 (Eq + Lt, 不可归一为 IN) → 修复前 IndexUnion 选复合索引返空
    let r = c.query("SELECT id FROM uq WHERE a = 1 OR a < 0 ORDER BY id");
    match &r {
        QueryResult::Rows(rows) => {
            let ids: Vec<&str> = rows.iter().map(|r| r[0].as_deref().unwrap()).collect();
            assert_eq!(
                ids,
                vec!["1", "2"],
                "OR 混合算子命中复合索引必须查全: {r:?}"
            );
        }
        other => panic!("expected Rows, got {other:?}"),
    }
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
