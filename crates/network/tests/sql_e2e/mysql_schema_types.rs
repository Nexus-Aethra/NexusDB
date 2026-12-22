use super::*;

/// ⭐ F79: ALTER TABLE ADD COLUMN (多版本解码, 旧行读 NULL).
#[test]
fn mysql_alter_table() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)");
    c.query("INSERT INTO t VALUES (1, 'a')");
    c.query("INSERT INTO t VALUES (2, 'b')");
    // ALTER ADD COLUMN
    assert_eq!(
        c.query("ALTER TABLE t ADD COLUMN age INT"),
        QueryResult::Ok { affected: 0 }
    );
    // 旧行新列读 NULL
    let r = c.query("SELECT id, age FROM t ORDER BY id");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("1".into()), None],
            vec![Some("2".into()), None],
        ])
    );
    // 新行带 age
    c.query("INSERT INTO t VALUES (3, 'c', 30)");
    assert_eq!(c.ids("SELECT id FROM t WHERE age = 30"), vec!["3"]);
    // ALTER 后 DESCRIBE 见新列
    let r = c.query("DESCRIBE t");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert!(rows.iter().any(|row| row[0].as_deref() == Some("age")));
    // 再 ADD 一列 (COLUMN 可省) + 旧行仍读 NULL
    assert_eq!(
        c.query("ALTER TABLE t ADD email TEXT"),
        QueryResult::Ok { affected: 0 }
    );
    let r = c.query("SELECT id, email FROM t WHERE id = 1");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("1".into()), None]]));
    // 重复列名 → 报错
    assert!(matches!(
        c.query("ALTER TABLE t ADD COLUMN name TEXT"),
        QueryResult::Err { .. }
    ));
    // NOT NULL → 报错 (v1)
    assert!(matches!(
        c.query("ALTER TABLE t ADD COLUMN x INT NOT NULL"),
        QueryResult::Err { .. }
    ));
    // ⭐ compat: DROP COLUMN — 标记删除 (SELECT * 隐藏, 显式引用报错, 存量行不受影响)
    assert_eq!(
        c.query("ALTER TABLE t DROP COLUMN name"),
        QueryResult::Ok { affected: 0 }
    );
    assert!(matches!(
        c.query("SELECT name FROM t"),
        QueryResult::Err { .. }
    ));
    let r = c.query("SELECT * FROM t ORDER BY id");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(rows[0].len(), 3, "{rows:?}"); // id, age, email (name 已隐藏)
    assert_eq!(
        c.query("SELECT id FROM t WHERE age = 30"),
        QueryResult::Rows(vec![vec![Some("3".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ F80: 新数据类型 (BOOLEAN/DATE/TIME/TIMESTAMP/JSON/UUID) 建表→插入→查回→WHERE→ORDER.
#[test]
fn mysql_types() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query(
        "CREATE TABLE t (id INT PRIMARY KEY, active BOOLEAN, created DATE, \
         ts TIMESTAMP, meta JSON, uid UUID)",
    );
    c.query(
        "INSERT INTO t VALUES (1, TRUE, DATE '2024-01-15', \
         TIMESTAMP '2024-01-15 10:30:00', '{\"a\":1}', \
         '550e8400-e29b-41d4-a716-446655440000')",
    );
    c.query(
        "INSERT INTO t VALUES (2, FALSE, DATE '2023-12-01', \
         TIMESTAMP '2023-12-01 08:00:00', '{\"b\":2}', \
         '550e8400-e29b-41d4-a716-446655440001')",
    );
    // 查回渲染: bool→'1'/'0', date→'YYYY-MM-DD', timestamp→格式化, json→原文, uuid→36字符
    let r = c.query("SELECT active, created, ts, meta, uid FROM t WHERE id = 1");
    assert_eq!(
        r,
        QueryResult::Rows(vec![vec![
            Some("1".into()),
            Some("2024-01-15".into()),
            Some("2024-01-15 10:30:00".into()),
            Some("{\"a\":1}".into()),
            Some("550e8400-e29b-41d4-a716-446655440000".into()),
        ]])
    );
    // WHERE bool = TRUE
    assert_eq!(c.ids("SELECT id FROM t WHERE active = TRUE"), vec!["1"]);
    assert_eq!(c.ids("SELECT id FROM t WHERE active = FALSE"), vec!["2"]);
    // WHERE date 比较 (字面量按列类型强转微秒)
    assert_eq!(
        c.ids("SELECT id FROM t WHERE created > DATE '2024-01-01'"),
        vec!["1"]
    );
    assert_eq!(
        c.ids("SELECT id FROM t WHERE created < DATE '2024-01-01'"),
        vec!["2"]
    );
    // ORDER BY date (按微秒排序): 2023 先于 2024
    assert_eq!(c.ids("SELECT id FROM t ORDER BY created"), vec!["2", "1"]);
    assert_eq!(
        c.ids("SELECT id FROM t ORDER BY created DESC"),
        vec!["1", "2"]
    );
    // WHERE timestamp
    assert_eq!(
        c.ids("SELECT id FROM t WHERE ts >= TIMESTAMP '2024-01-01 00:00:00'"),
        vec!["1"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ F81: DECIMAL 定点小数 — 建表→插入(字符串精确/字面量)→查回不丢精度→SUM→WHERE→ORDER.
#[test]
fn mysql_decimal() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE acct (id INT PRIMARY KEY, bal DECIMAL(18,2), rate DECIMAL(10,4))");
    c.query("INSERT INTO acct VALUES (1, '100.50', '0.0725')");
    c.query("INSERT INTO acct VALUES (2, '99.99', '1.2500')");
    c.query("INSERT INTO acct VALUES (3, 12.34, 0.5)"); // 字面量路径
    // 查回渲染: 定点文本, scale 补零, 不丢精度
    assert_eq!(
        c.query("SELECT bal, rate FROM acct WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("100.50".into()), Some("0.0725".into())]])
    );
    assert_eq!(
        c.query("SELECT bal, rate FROM acct WHERE id = 3"),
        QueryResult::Rows(vec![vec![Some("12.34".into()), Some("0.5000".into())]])
    );
    // SUM(DECIMAL) 精确: 100.50 + 99.99 + 12.34 = 212.83
    assert_eq!(
        c.query("SELECT SUM(bal) FROM acct"),
        QueryResult::Rows(vec![vec![Some("212.83".into())]])
    );
    // WHERE decimal 比较 (字面量转同 scale): 100.50>100 ✓, 99.99/12.34 ✗
    assert_eq!(c.ids("SELECT id FROM acct WHERE bal > 100"), vec!["1"]);
    assert_eq!(c.ids("SELECT id FROM acct WHERE bal < '50.00'"), vec!["3"]);
    // ORDER BY decimal (按定标整数): 12.34 < 99.99 < 100.50
    assert_eq!(
        c.ids("SELECT id FROM acct ORDER BY bal"),
        vec!["3", "2", "1"]
    );
    assert_eq!(
        c.ids("SELECT id FROM acct ORDER BY bal DESC"),
        vec!["1", "2", "3"]
    );
    // MIN/MAX 保持 Decimal 渲染
    assert_eq!(
        c.query("SELECT MIN(bal), MAX(bal) FROM acct"),
        QueryResult::Rows(vec![vec![Some("12.34".into()), Some("100.50".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
