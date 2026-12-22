use super::*;

/// INNER/LEFT 等值 JOIN + 投影/谓词下推 + 重名列限定 + ORDER/LIMIT + 单表零回归.
#[test]
fn mysql_join_two_tables() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT, age INT)");
    c.query("CREATE TABLE orders (id INT PRIMARY KEY, uid INT, amt DOUBLE)");
    for i in 1..=4 {
        c.query(&format!(
            "INSERT INTO users VALUES ({i}, 'u{i}', {})",
            20 + i
        ));
    }
    c.query("INSERT INTO orders VALUES (1, 1, 9.9)");
    c.query("INSERT INTO orders VALUES (2, 1, 5.0)");
    c.query("INSERT INTO orders VALUES (3, 3, 7.7)");

    // INNER: 正确配对, ORDER BY 右表列
    let r =
        c.query("SELECT u.name, o.amt FROM users u JOIN orders o ON u.id = o.uid ORDER BY o.amt");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("u1".into()), Some("5".into())],
            vec![Some("u3".into()), Some("7.7".into())],
            vec![Some("u1".into()), Some("9.9".into())],
        ]),
        "INNER JOIN"
    );

    // LEFT: 无订单用户补 NULL 右列 (完整 ORDER BY 保确定顺序: u1 有两单)
    let r = c.query(
        "SELECT u.name, o.amt FROM users u LEFT JOIN orders o ON u.id = o.uid ORDER BY u.id, o.amt",
    );
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("u1".into()), Some("5".into())],
            vec![Some("u1".into()), Some("9.9".into())],
            vec![Some("u2".into()), None],
            vec![Some("u3".into()), Some("7.7".into())],
            vec![Some("u4".into()), None],
        ]),
        "LEFT JOIN 补 NULL"
    );

    // 谓词下推 (u.age > 22 → 仅 u3/u4; 有订单的只有 u3)
    let r =
        c.query("SELECT u.name, o.amt FROM users u JOIN orders o ON u.id = o.uid WHERE u.age > 22");
    assert_eq!(
        r,
        QueryResult::Rows(vec![vec![Some("u3".into()), Some("7.7".into())]]),
        "WHERE 下推"
    );

    // 右表谓词 (INNER 下推)
    let r = c.query("SELECT u.name FROM users u JOIN orders o ON u.id = o.uid WHERE o.amt > 8.0");
    assert_eq!(
        r,
        QueryResult::Rows(vec![vec![Some("u1".into())]]),
        "右表 WHERE"
    );

    // SELECT * → 限定列头展开左右全列
    let r = c.query("SELECT * FROM users u JOIN orders o ON u.id = o.uid ORDER BY o.id LIMIT 1");
    assert_eq!(
        r,
        QueryResult::Rows(vec![vec![
            Some("1".into()),
            Some("u1".into()),
            Some("21".into()),
            Some("1".into()),
            Some("1".into()),
            Some("9.9".into()),
        ]]),
        "SELECT * 展开"
    );

    // 反向 ON (o.uid = u.id) 等价
    let r = c.query(
        "SELECT u.name, o.amt FROM users u JOIN orders o ON o.uid = u.id ORDER BY o.amt LIMIT 1",
    );
    assert_eq!(
        r,
        QueryResult::Rows(vec![vec![Some("u1".into()), Some("5".into())]]),
        "反向 ON"
    );

    // 单表 SELECT 零回归
    assert_eq!(c.ids("SELECT id FROM users WHERE id = 2"), vec!["2"]);

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// 三表左深 + RIGHT/FULL/CROSS/USING + 多条件 ON + 索引驱动 gather.
#[test]
fn mysql_join_family() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE u (id INT PRIMARY KEY, name TEXT, age INT, INDEX(age))");
    c.query("CREATE TABLE o (id INT PRIMARY KEY, uid INT, pid INT, amt DOUBLE)");
    c.query("CREATE TABLE p (id INT PRIMARY KEY, pname TEXT)");
    for i in 1..=3 {
        c.query(&format!("INSERT INTO u VALUES ({i}, 'u{i}', {})", 20 + i));
    }
    c.query("INSERT INTO p VALUES (10, 'apple')");
    c.query("INSERT INTO p VALUES (20, 'banana')");
    c.query("INSERT INTO o VALUES (1, 1, 10, 9.9)");
    c.query("INSERT INTO o VALUES (2, 1, 20, 5.0)");
    c.query("INSERT INTO o VALUES (3, 3, 10, 7.7)");
    c.query("INSERT INTO o VALUES (4, 9, 20, 1.0)"); // uid=9 无对应 user

    // 三表左深
    let r = c.query("SELECT u.name, o.amt, p.pname FROM u JOIN o ON u.id = o.uid JOIN p ON o.pid = p.id ORDER BY o.amt");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("u1".into()), Some("5".into()), Some("banana".into())],
            vec![Some("u3".into()), Some("7.7".into()), Some("apple".into())],
            vec![Some("u1".into()), Some("9.9".into()), Some("apple".into())],
        ]),
        "3-table left-deep"
    );

    // RIGHT: uid=9 未匹配 → 左列 NULL
    let r = c.query("SELECT u.name, o.id FROM u RIGHT JOIN o ON u.id = o.uid ORDER BY o.id");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("u1".into()), Some("1".into())],
            vec![Some("u1".into()), Some("2".into())],
            vec![Some("u3".into()), Some("3".into())],
            vec![None, Some("4".into())],
        ]),
        "RIGHT JOIN"
    );

    // FULL: u2 无订单 + o4 无用户 双补 NULL
    let r = c.query("SELECT u.id, o.id FROM u FULL JOIN o ON u.id = o.uid ORDER BY u.id, o.id");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![None, Some("4".into())],
            vec![Some("1".into()), Some("1".into())],
            vec![Some("1".into()), Some("2".into())],
            vec![Some("2".into()), None],
            vec![Some("3".into()), Some("3".into())],
        ]),
        "FULL JOIN"
    );

    // CROSS: 3 * 2 = 6 行
    if let QueryResult::Rows(rows) = c.query("SELECT u.id, p.id FROM u CROSS JOIN p") {
        assert_eq!(rows.len(), 6, "CROSS cardinality");
    } else {
        panic!("cross");
    }

    // 多条件 ON (等值 + 非等值残余): amt > age 无一满足
    assert_eq!(
        c.query("SELECT o.id FROM o JOIN u ON o.uid = u.id AND o.amt > u.age"),
        QueryResult::Rows(vec![]),
        "multi-cond ON residual"
    );

    // 索引驱动 gather (age > 21): 结果正确 (u3 有订单 o3)
    let r =
        c.query("SELECT u.id, o.amt FROM u JOIN o ON u.id = o.uid WHERE u.age > 21 ORDER BY o.amt");
    assert_eq!(
        r,
        QueryResult::Rows(vec![vec![Some("3".into()), Some("7.7".into())]]),
        "index-driven gather"
    );

    // USING (id): 合成等值连接
    c.query("CREATE TABLE a (id INT PRIMARY KEY, x INT)");
    c.query("CREATE TABLE b (id INT PRIMARY KEY, y INT)");
    c.query("INSERT INTO a VALUES (1, 100)");
    c.query("INSERT INTO a VALUES (2, 300)");
    c.query("INSERT INTO b VALUES (1, 200)");
    assert_eq!(
        c.query("SELECT a.x, b.y FROM a JOIN b USING (id)"),
        QueryResult::Rows(vec![vec![Some("100".into()), Some("200".into())]]),
        "USING"
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
