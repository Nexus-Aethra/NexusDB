use super::*;

/// ⭐ 审计新 P1-7 回归 (2026-10-17): UPDATE SET 未知函数必须显式报错.
/// 修复前回退 Lit(Null): `SET c = UPPER(name)` 把整列静默刷成 NULL —
/// 不可逆数据破坏, 且用户以为执行了函数.
#[test]
fn mysql_update_set_unknown_function_errors() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, note TEXT)");
    c.query("INSERT INTO t VALUES (1, 'alice', 'keep')");

    // 未知函数 → 显式报错 (修复前: Ok 且 note 被刷成 NULL)
    let r = c.query("UPDATE t SET note = UPPER(name) WHERE id = 1");
    let QueryResult::Err { msg, .. } = &r else {
        panic!("未知函数应报错, 实际 {r:?}")
    };
    assert!(
        msg.contains("unknown function"),
        "错误信息应指明未知函数: {msg}"
    );

    // 多列 SET 中混入未知函数 → 整条语句失败, 且**不得部分应用**
    // (note 保持 'keep', name 不被改动)
    let r2 = c.query("UPDATE t SET name = 'bob', note = BADFN(name) WHERE id = 1");
    assert!(
        matches!(r2, QueryResult::Err { .. }),
        "多列 SET 含未知函数应报错: {r2:?}"
    );
    assert_eq!(
        c.query("SELECT name, note FROM t WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("alice".into()), Some("keep".into())]]),
        "失败的 UPDATE 不得留下部分应用"
    );

    // 畸形值 → 显式报错 (修复前兜底 Ok(Lit(Null)) 静默写 NULL)
    assert!(matches!(
        c.query("UPDATE t SET note = , WHERE id = 1"),
        QueryResult::Err { .. }
    ));
    // 算术右侧夹带未知函数 → 整条报错 (修复前 break 静默丢弃右侧)
    assert!(matches!(
        c.query("UPDATE t SET name = name || UPPER(name) WHERE id = 1"),
        QueryResult::Err { .. }
    ));
    // 上述失败不得改动数据
    assert_eq!(
        c.query("SELECT name, note FROM t WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("alice".into()), Some("keep".into())]]),
        "失败的 UPDATE 不得留下部分应用"
    );
    // 支持的时间函数保持工作 (NOW() 族; 修复前 peek 语义 bug 使该分支整个不可达)
    assert!(matches!(
        c.query("UPDATE t SET note = NOW() WHERE id = 1"),
        QueryResult::Ok { .. }
    ));
    assert!(matches!(
        c.query("UPDATE t SET note = CURRENT_TIMESTAMP() WHERE id = 1"),
        QueryResult::Ok { .. }
    ));
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ PG 兼容 (UPDATE SET 表达式): `SET col = col + 1` 乐观锁, `NOT col` toggle,
/// 链式算术. 由 shard 端 row_update 读旧行求值 (原子读改写).
#[test]
fn mysql_update_set_expr() {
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
    c.query(
        "CREATE TABLE ctr (id INT PRIMARY KEY, version INT DEFAULT 0, enabled BOOL DEFAULT true)",
    );
    c.query("INSERT INTO ctr (id) VALUES (1), (2), (3)");
    // 乐观锁: version = version + 1 (id=1, 期望 0→1)
    c.query("UPDATE ctr SET version = version + 1 WHERE id = 1 AND version = 0");
    assert_eq!(
        c.query("SELECT id, version FROM ctr WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("1".into()), Some("1".into())]]),
        "version=version+1 乐观锁"
    );
    // toggle: enabled = NOT enabled (id=1, 期望 true→false)
    c.query("UPDATE ctr SET enabled = NOT enabled WHERE id = 1");
    assert_eq!(
        c.query("SELECT id, enabled FROM ctr WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("1".into()), Some("0".into())]]),
        "enabled=NOT enabled"
    );
    // 链式算术: version = version * 2 + 1 (id=2, 0*2+1=1)
    c.query("UPDATE ctr SET version = version * 2 + 1 WHERE id = 2");
    assert_eq!(
        c.query("SELECT id, version FROM ctr WHERE id = 2"),
        QueryResult::Rows(vec![vec![Some("2".into()), Some("1".into())]]),
        "链式算术 version*2+1"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计新 P1-8 回归 (2026-10-17): UPDATE SET 与 WHERE 的算术必须有标准
/// 优先级 (`*` `/` 紧于 `+` `-`). 修复前两侧都是单层左结合:
/// `SET v = v + 2 * 3` 算成 (v+2)*3, 混合运算必写坏数据.
#[test]
fn mysql_arith_operator_precedence() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE ar (id INT PRIMARY KEY, v INT)");
    c.query("INSERT INTO ar VALUES (1, 10), (2, 14), (3, 20)");

    // UPDATE SET: 10 + 2*3 = 16 (旧左结合: (10+2)*3 = 36)
    c.query("UPDATE ar SET v = v + 2 * 3 WHERE id = 1");
    assert_eq!(
        c.query("SELECT v FROM ar WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("16".into())]]),
        "SET v = v + 2*3 必须按优先级算成 v+6"
    );
    // UPDATE SET: 10 - 2 * 3 = 4 (旧: (10-2)*3 = 24)
    c.query("UPDATE ar SET v = 10 - 2 * 3 WHERE id = 1");
    assert_eq!(
        c.query("SELECT v FROM ar WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("4".into())]]),
        "SET v = 10 - 2*3 必须算成 4"
    );
    // UPDATE SET: 连锁混合 2 + 3 * 4 - 1 = 13 (旧: (((2+3)*4)-1)=19)
    c.query("UPDATE ar SET v = 2 + 3 * 4 - 1 WHERE id = 1");
    assert_eq!(
        c.query("SELECT v FROM ar WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("13".into())]]),
        "SET 连锁混合算术按优先级"
    );

    // WHERE 侧常量折叠同律: 2 + 3*4 = 14 → 命中 id=2, 不命中 id=3(20)
    assert_eq!(
        c.ids("SELECT id FROM ar WHERE v = 2 + 3 * 4"),
        vec!["2"],
        "WHERE 常量算术必须按优先级折叠 (14)"
    );
    // WHERE: 20 - 2 * 3 = 14 → 同样命中 id=2 (旧左结合 20-(2*3) 也是 14, 但
    // 20 - 6 * 2 = 8 旧算法 (20-6)*2=28 — 用可区分用例)
    c.query("INSERT INTO ar VALUES (4, 8)");
    assert_eq!(
        c.ids("SELECT id FROM ar WHERE v = 20 - 6 * 2"),
        vec!["4"],
        "WHERE 20-6*2 必须折叠为 8"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
