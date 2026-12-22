use super::*;

/// 隔离级别语法 + SERIALIZABLE OCC 冲突检测 + RC 对照.
#[test]
fn mysql_isolation_levels() {
    let (server, mgr) = start_sql_server(None);
    let mut c1 = MyConn::handshake_login(&server, "");
    let mut c2 = MyConn::handshake_login(&server, "");
    c1.query("CREATE TABLE iso (id INT PRIMARY KEY, v INT)");
    c1.query("INSERT INTO iso VALUES (1, 10)");
    c1.query("INSERT INTO iso VALUES (2, 20)");

    // --- 语法全解析 (四级 + SET 变体) ---
    for s in [
        "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED",
        "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE",
    ] {
        assert_eq!(c1.query(s), QueryResult::Ok { affected: 0 }, "{s}");
    }
    // 复位默认
    c1.query("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED");

    // --- SERIALIZABLE: 不可重复读防护 (读过的行被并发改 → commit 拒) ---
    c1.query("BEGIN ISOLATION LEVEL SERIALIZABLE");
    assert_eq!(
        c1.query("SELECT v FROM iso WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("10".into())]])
    );
    // 另一连接并发改 id=1 并提交
    assert_eq!(
        c2.query("UPDATE iso SET v = 99 WHERE id = 1"),
        QueryResult::Ok { affected: 1 }
    );
    // 本事务写 (基于已读的过期值) → commit 必须 1213
    c1.query("UPDATE iso SET v = 11 WHERE id = 1");
    let r = c1.query("COMMIT");
    assert!(
        matches!(r, QueryResult::Err { code: 1213, .. }),
        "SERIALIZABLE 冲突应回 1213: {r:?}"
    );
    // 冲突未应用: c2 的 99 保留
    assert_eq!(
        c2.query("SELECT v FROM iso WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("99".into())]])
    );
    // 重试成功 (ORM 标准路径)
    c1.query("BEGIN ISOLATION LEVEL SERIALIZABLE");
    c1.query("SELECT v FROM iso WHERE id = 1");
    c1.query("UPDATE iso SET v = 11 WHERE id = 1");
    assert_eq!(c1.query("COMMIT"), QueryResult::Ok { affected: 1 });

    // --- RC 对照: 同场景 last-writer-wins 成功 ---
    c1.query("BEGIN"); // 默认 RC
    c1.query("SELECT v FROM iso WHERE id = 2");
    c2.query("UPDATE iso SET v = 200 WHERE id = 2");
    c1.query("UPDATE iso SET v = 21 WHERE id = 2");
    assert_eq!(
        c1.query("COMMIT"),
        QueryResult::Ok { affected: 1 },
        "RC 无读集验证"
    );

    // --- SER 读到的行未变 → commit 成功 (无假阳性) ---
    c1.query("BEGIN ISOLATION LEVEL SERIALIZABLE");
    c1.query("SELECT v FROM iso WHERE id = 1");
    c1.query("UPDATE iso SET v = 12 WHERE id = 1");
    assert_eq!(c1.query("COMMIT"), QueryResult::Ok { affected: 1 });

    // --- 纯读 SER 事务: 无写不验证, 直接成功 ---
    c1.query("BEGIN ISOLATION LEVEL SERIALIZABLE");
    c1.query("SELECT v FROM iso WHERE id = 1");
    c2.query("UPDATE iso SET v = 1000 WHERE id = 1");
    assert_eq!(c1.query("COMMIT"), QueryResult::Ok { affected: 0 });

    // --- READ ONLY: 写拒 1792 ---
    c1.query("BEGIN READ ONLY");
    let r = c1.query("INSERT INTO iso VALUES (3, 30)");
    assert!(matches!(r, QueryResult::Err { code: 1792, .. }), "{r:?}");
    assert_eq!(
        c1.query("SELECT v FROM iso WHERE id = 2"),
        QueryResult::Rows(vec![vec![Some("21".into())]]),
        "READ ONLY 可读"
    );
    c1.query("COMMIT");

    drop(c1);
    drop(c2);
    server.shutdown().unwrap();
    drop(mgr);
}

/// SAVEPOINT: 嵌套部分回滚 / RELEASE / 非事务报错.
#[test]
fn mysql_savepoints() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE sp (id INT PRIMARY KEY, v TEXT NOT NULL)");

    // 非事务中 SAVEPOINT 报错
    assert!(matches!(c.query("SAVEPOINT s1"), QueryResult::Err { .. }));

    c.query("BEGIN");
    c.query("INSERT INTO sp VALUES (1, 'keep')");
    c.query("SAVEPOINT s1");
    c.query("INSERT INTO sp VALUES (2, 'drop-me')");
    c.query("INSERT INTO sp VALUES (3, 'drop-me-too')");
    // 回滚到 s1: 2/3 丢弃, 1 保留
    assert_eq!(
        c.query("ROLLBACK TO SAVEPOINT s1"),
        QueryResult::Ok { affected: 0 }
    );
    // RYOW 验证: 2 不可见, 1 可见
    assert_eq!(
        c.query("SELECT * FROM sp WHERE id = 2"),
        QueryResult::Rows(vec![])
    );
    assert_eq!(c.ids("SELECT id FROM sp WHERE id = 1"), vec!["1"]);
    // 继续写 + 再次回滚到同一 savepoint (PG 允许)
    c.query("INSERT INTO sp VALUES (4, 'also-drop')");
    c.query("ROLLBACK TO s1");
    // RELEASE 后名字失效
    assert_eq!(
        c.query("RELEASE SAVEPOINT s1"),
        QueryResult::Ok { affected: 0 }
    );
    assert!(matches!(c.query("ROLLBACK TO s1"), QueryResult::Err { .. }));
    c.query("INSERT INTO sp VALUES (5, 'final')");
    assert_eq!(c.query("COMMIT"), QueryResult::Ok { affected: 2 }); // 1 + 5

    assert_eq!(c.ids("SELECT id FROM sp ORDER BY id"), vec!["1", "5"]);

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
