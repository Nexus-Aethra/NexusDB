use super::*;

/// ⭐ PG 兼容 (FMT_VER 8): 外键级联删除 — ON DELETE CASCADE 删引用行,
/// SET NULL 置空引用列; 引用完整性 v1 不强制 (语法兼容层).
#[test]
fn mysql_foreign_key_cascade() {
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
    c.query("CREATE TABLE fk_parent (id INT PRIMARY KEY)");
    c.query("CREATE TABLE fk_child (id INT PRIMARY KEY, pid INT REFERENCES fk_parent(id) ON DELETE CASCADE)");
    c.query("CREATE TABLE fk_ref (id INT PRIMARY KEY, pid INT REFERENCES fk_parent(id) ON DELETE SET NULL)");
    c.query("INSERT INTO fk_parent VALUES (1), (2)");
    c.query("INSERT INTO fk_child VALUES (10, 1), (11, 1), (12, 2)");
    c.query("INSERT INTO fk_ref VALUES (20, 1), (21, 2)");
    // DELETE parent 1 → child 10/11 级联删, ref 20 置 NULL
    c.query("DELETE FROM fk_parent WHERE id=1");
    assert_eq!(
        c.query("SELECT COUNT(*) FROM fk_child"),
        QueryResult::Rows(vec![vec![Some("1".into())]]),
        "CASCADE 删掉引用 parent=1 的 child 行"
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM fk_ref"),
        QueryResult::Rows(vec![vec![Some("2".into())]]),
        "SET NULL 保留 ref 行"
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM fk_parent"),
        QueryResult::Rows(vec![vec![Some("1".into())]]),
        "父行删除"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ F81 + 审计新 P0-3 回归 (2026-10-16): DECIMAL 主键/外键的
/// ON DELETE CASCADE 必须真正删掉引用行.
///
/// 修复前: 级联侧 `pk_enc_to_sql` 把定标整数直接 `format!("{x}")` 成裸串
/// (Decimal(12345,2) → "12345"), 而 eval 侧 `parse_decimal("12345", 2)`
/// 按"整数部分=12345, 小数补00"解释为 1234500 — 与真实值 12345 相差
/// 10^scale 倍, IN 条件永不匹配 → 孤儿行静默残留, 无告警.
#[test]
fn mysql_foreign_key_cascade_decimal_pk() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE fkd_parent (id DECIMAL(18,2) PRIMARY KEY)");
    c.query(
        "CREATE TABLE fkd_child (id INT PRIMARY KEY, pid DECIMAL(18,2) \
         REFERENCES fkd_parent(id) ON DELETE CASCADE)",
    );
    c.query("INSERT INTO fkd_parent VALUES (123.45), (67.89)");
    c.query("INSERT INTO fkd_child VALUES (10, 123.45), (11, 123.45), (12, 67.89)");
    // DELETE parent 123.45 → child 10/11 必须被级联删掉
    c.query("DELETE FROM fkd_parent WHERE id = 123.45");
    assert_eq!(
        c.query("SELECT COUNT(*) FROM fkd_child"),
        QueryResult::Rows(vec![vec![Some("1".into())]]),
        "DECIMAL 级联删除必须生效 (修复前孤儿行静默残留, 计数为 3)"
    );
    // 负值 + scale=4 再验一轮 (render/parse 对称性覆盖符号与补零)
    c.query("CREATE TABLE fkn_parent (id DECIMAL(18,4) PRIMARY KEY)");
    c.query(
        "CREATE TABLE fkn_child (id INT PRIMARY KEY, pid DECIMAL(18,4) \
         REFERENCES fkn_parent(id) ON DELETE CASCADE)",
    );
    c.query("INSERT INTO fkn_parent VALUES (-0.0005), (1.5000)");
    c.query("INSERT INTO fkn_child VALUES (20, -0.0005), (21, 1.5000)");
    c.query("DELETE FROM fkn_parent WHERE id = -0.0005");
    assert_eq!(
        c.query("SELECT COUNT(*) FROM fkn_child"),
        QueryResult::Rows(vec![vec![Some("1".into())]]),
        "负 DECIMAL scale=4 级联删除必须生效"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ PG 兼容 (引用完整性, FMT_VER 8): INSERT 拒绝悬空外键引用.
/// 父行存在 → 成功; 父行缺失 → 拒 (23503); NULL 外键允许; 多行含无效 → 整体拒.
#[test]
fn mysql_foreign_key_referential_integrity() {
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
    c.query("CREATE TABLE fk_p (id INT PRIMARY KEY)");
    c.query(
        "CREATE TABLE fk_c (id INT PRIMARY KEY, pid INT REFERENCES fk_p(id) ON DELETE CASCADE)",
    );
    // 先插父行 (预热父表 schema)
    c.query("INSERT INTO fk_p VALUES (1), (2)");
    // 引用存在的父 → 成功
    c.query("INSERT INTO fk_c VALUES (10, 1), (11, 2)");
    // 引用不存在的父 → 拒
    assert!(
        matches!(
            c.query("INSERT INTO fk_c VALUES (12, 999)"),
            QueryResult::Err { code: 1062, .. } | QueryResult::Err { .. }
        ),
        "悬空外键引用必拒"
    );
    // NULL 外键 → 允许
    c.query("INSERT INTO fk_c VALUES (13, NULL)");
    // 多行混合 (1 有效 1 无效) → 整体拒, 无部分写入
    assert!(
        matches!(
            c.query("INSERT INTO fk_c VALUES (14, 1), (15, 888)"),
            QueryResult::Err { .. }
        ),
        "多行含无效外键整体拒"
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM fk_c"),
        QueryResult::Rows(vec![vec![Some("3".into())]]),
        "仅 3 行 (10,11,13) 写入, 无部分写入"
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
