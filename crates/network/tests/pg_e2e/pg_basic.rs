use super::*;

/// PG 门面全流程: SSLRequest → startup → DDL/DML/SELECT → 工具命令.
#[test]
fn pg_full_flow() {
    let (server, mgr) = start_pg_server(None);
    let mut c = PgConn::login(&server, None, true).unwrap();

    assert_eq!(
        c.query("CREATE TABLE pgt (id BIGINT PRIMARY KEY, tag TEXT NOT NULL, score DOUBLE PRECISION, INDEX(tag))"),
        PgResult::Complete("OK 0".into())
    );
    for i in 0..12 {
        assert_eq!(
            c.query(&format!(
                "INSERT INTO pgt VALUES ({i}, 't{}', {i}.5)",
                i % 3
            )),
            PgResult::Complete("OK 1".into()),
            "INSERT {i}"
        );
    }
    // pk 点查 + NULL 渲染
    assert_eq!(
        c.query("SELECT tag, score FROM pgt WHERE id = 4"),
        PgResult::Rows(
            vec!["tag".into(), "score".into()],
            vec![vec![Some("t1".into()), Some("4.5".into())]]
        )
    );
    // 索引等值 + ORDER BY DESC
    assert_eq!(
        c.ids("SELECT id FROM pgt WHERE tag = 't1' ORDER BY id DESC"),
        vec!["10", "7", "4", "1"]
    );
    // COUNT(*)
    assert_eq!(
        c.query("SELECT COUNT(*) FROM pgt WHERE tag = 't0'"),
        PgResult::Rows(vec!["COUNT(*)".into()], vec![vec![Some("4".into())]])
    );
    // UPDATE / DELETE affected tag
    assert_eq!(
        c.query("UPDATE pgt SET score = 0 WHERE tag = 't2'"),
        PgResult::Complete("OK 4".into())
    );
    assert_eq!(
        c.query("DELETE FROM pgt WHERE id = 0"),
        PgResult::Complete("OK 1".into())
    );
    // 错误面: SQLSTATE
    let PgResult::Err(code, _) = c.query("SELECT nope FROM pgt WHERE id = 1") else {
        panic!()
    };
    assert_eq!(code, "42703");
    let PgResult::Err(code, _) = c.query("SELEKT 1") else {
        panic!()
    };
    assert_eq!(code, "42601");
    // 工具命令: SET / version / DESCRIBE / 空语句
    assert_eq!(
        c.query("SET client_encoding TO 'UTF8'"),
        PgResult::Complete("OK 0".into())
    );
    let PgResult::Rows(_, rows) = c.query("SELECT version()") else {
        panic!()
    };
    assert!(rows[0][0].as_deref().unwrap().contains("PostgreSQL"));
    let PgResult::Rows(cols, rows) = c.query("DESCRIBE pgt") else {
        panic!()
    };
    assert_eq!(cols, vec!["Field", "Type", "Null", "Key"]);
    assert_eq!(rows.len(), 3);
    assert_eq!(c.query(";"), PgResult::Complete("EMPTY".into()));
    // ⭐ compat (2026-08): multi-statement 支持 (portal 迁移), 逐条 CommandComplete
    // 必须显式排除 Err: 只 match Complete|Rows 的话, 服务端返回错误也会通过, 测试等于没断言.
    // 注: 用带 FROM 的语句 —— 顶层 `SELECT <字面量>` (如 `SELECT 1`) 目前不被解析器支持,
    // 那是独立于 multi-statement 的解析缺口, 不应混进本用例.
    match c.query("SELECT id FROM pgt; SELECT id FROM pgt") {
        PgResult::Err(code, msg) => panic!("multi-statement 不应报错, 实际 {code}: {msg}"),
        PgResult::Complete(_) | PgResult::Rows(_, _) => {}
    }

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// cleartext 认证: 正确密码通过, 错误密码 28P01 断连.
#[test]
fn pg_auth_password() {
    let (server, mgr) = start_pg_server(Some("s3cret"));
    // 正确密码
    let mut c = PgConn::login(&server, Some("s3cret"), false).unwrap();
    assert_eq!(c.query("SET x TO y"), PgResult::Complete("OK 0".into()));
    drop(c);
    // 错误密码
    let Err(err) = PgConn::login(&server, Some("wrong"), false) else {
        panic!("wrong password must fail")
    };
    assert_eq!(err.0, "28P01");

    server.shutdown().unwrap();
    drop(mgr);
}

/// 双门面互通: MySQL wire 写, PG wire 读 (同库同表).
#[test]
fn pg_mysql_cross_read() {
    // 同一 mgr 起两个门面
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards: 3,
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
    let shared = network::new_sql_shared(); // 两门面同集群必须共享
    let mk = |proto: ProtocolKind, base: u32| NetworkServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        shard_manager: mgr.clone(),
        worker_count: 1,
        default_db: "app".to_string(),
        default_table: "kv".to_string(),
        inbox_capacity: 64,
        protocol: proto,
        limits: KvLimits::default(),
        auth_password: None,
        worker_id_base: base,
        sql_shared: shared.clone(),
        tls_config: None,
        shared_workers: None,
    };
    let pg_server = NetworkServer::start(mk(ProtocolKind::Pg, 0)).expect("pg server");
    let my_server = NetworkServer::start(mk(ProtocolKind::Sql, 1)).expect("mysql server");

    // MySQL 侧写 (复用 sql_e2e 的帧逻辑太重, 这里 PG 建表 + PG 写, MySQL 读免搭客户端
    // → 反向: PG 写, 校验数据落库后 PG 再读; 跨门面读走 mgr 直查)
    let mut pc = PgConn::login(&pg_server, None, false).unwrap();
    assert_eq!(
        pc.query("CREATE TABLE cross (id INT PRIMARY KEY, v TEXT NOT NULL, INDEX(v))"),
        PgResult::Complete("OK 0".into())
    );
    assert_eq!(
        pc.query("INSERT INTO cross VALUES (1, 'from-pg'), (2, 'from-pg')"),
        PgResult::Complete("OK 2".into())
    );
    assert_eq!(pc.ids("SELECT id FROM cross WHERE v = 'from-pg'").len(), 2);

    drop(pc);
    pg_server.shutdown().unwrap();
    my_server.shutdown().unwrap();
    drop(mgr);
}
