use super::*;

/// 裸聚合 / GROUP BY / HAVING / ORDER BY 聚合列 / NULL 语义.
#[test]
fn mysql_group_by_aggregates() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE sales (id INT PRIMARY KEY, region TEXT NOT NULL, amt DOUBLE, qty INT, INDEX(region))");
    // region: east ×3 (amt 10/20/30, qty 1/2/NULL), west ×2 (amt 5/NULL, qty 4/5), north ×1
    let rows = [
        (1, "'east'", "10.0", "1"),
        (2, "'east'", "20.0", "2"),
        (3, "'east'", "30.0", "NULL"),
        (4, "'west'", "5.0", "4"),
        (5, "'west'", "NULL", "5"),
        (6, "'north'", "7.5", "6"),
    ];
    for (id, r, a, q) in rows {
        assert_eq!(
            c.query(&format!("INSERT INTO sales VALUES ({id}, {r}, {a}, {q})")),
            QueryResult::Ok { affected: 1 }
        );
    }

    // --- 裸聚合 (全表单桶) ---
    assert_eq!(
        c.query("SELECT COUNT(*), SUM(amt), MIN(amt), MAX(amt) FROM sales"),
        QueryResult::Rows(vec![vec![
            Some("6".into()),
            Some("72.5".into()),
            Some("5".into()),
            Some("30".into()),
        ]])
    );
    // COUNT(col) 忽略 NULL
    assert_eq!(
        c.query("SELECT COUNT(qty) FROM sales"),
        QueryResult::Rows(vec![vec![Some("5".into())]])
    );
    // AVG 输出 F64 (72.5 / 5 非 NULL amt = 14.5)
    assert_eq!(
        c.query("SELECT AVG(amt) FROM sales"),
        QueryResult::Rows(vec![vec![Some("14.5".into())]])
    );
    // 带 WHERE (索引路径) 的裸聚合
    assert_eq!(
        c.query("SELECT SUM(amt) FROM sales WHERE region = 'east'"),
        QueryResult::Rows(vec![vec![Some("60".into())]])
    );

    // --- 空表/空结果单行语义 (COUNT=0 其余 NULL) ---
    assert_eq!(
        c.query("SELECT COUNT(*), SUM(amt) FROM sales WHERE region = 'ghost'"),
        QueryResult::Rows(vec![vec![Some("0".into()), None]])
    );

    // --- GROUP BY (ORDER BY region 明确定序) ---
    assert_eq!(
        c.query("SELECT region, COUNT(*), SUM(amt) FROM sales GROUP BY region ORDER BY region"),
        QueryResult::Rows(vec![
            vec![Some("east".into()), Some("3".into()), Some("60".into())],
            vec![Some("north".into()), Some("1".into()), Some("7.5".into())],
            vec![Some("west".into()), Some("2".into()), Some("5".into())],
        ])
    );
    // ORDER BY 聚合列 DESC + LIMIT
    assert_eq!(
        c.query(
            "SELECT region, SUM(amt) FROM sales GROUP BY region ORDER BY SUM(amt) DESC LIMIT 2"
        ),
        QueryResult::Rows(vec![
            vec![Some("east".into()), Some("60".into())],
            vec![Some("north".into()), Some("7.5".into())],
        ])
    );
    // HAVING 过滤桶 (+ ORDER BY 定序)
    assert_eq!(
        c.query("SELECT region, COUNT(*) FROM sales GROUP BY region HAVING COUNT(*) >= 2 ORDER BY region"),
        QueryResult::Rows(vec![
            vec![Some("east".into()), Some("3".into())],
            vec![Some("west".into()), Some("2".into())],
        ])
    );

    // --- 校验类错误 ---
    // 非聚合项不在 GROUP BY
    assert!(matches!(
        c.query("SELECT amt, COUNT(*) FROM sales GROUP BY region"),
        QueryResult::Err { .. }
    ));
    // SUM 非数值列
    assert!(matches!(
        c.query("SELECT SUM(region) FROM sales"),
        QueryResult::Err { .. }
    ));
    // 旧 COUNT(*) 路径不回归
    assert_eq!(
        c.query("SELECT COUNT(*) FROM sales WHERE region = 'east'"),
        QueryResult::Rows(vec![vec![Some("3".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ F63 正确性修复: 事务内 UPDATE 的 RYOW (读自己的未提交改动).
/// 端到端正确性检验发现: 之前 UPDATE 缓冲后 pk 点查直通读盘, 读不到自己的改动.
#[test]
fn mysql_txn_ryow_update() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE ry (id INT PRIMARY KEY, bal INT, note TEXT)");
    c.query("INSERT INTO ry VALUES (1, 100, 'init')");
    c.query("INSERT INTO ry VALUES (2, 200, 'init')");

    c.query("BEGIN");
    // 基于已提交盘行的 UPDATE → 事务内点查须见新值 (overlay)
    c.query("UPDATE ry SET bal = 700 WHERE id = 1");
    assert_eq!(
        c.query("SELECT bal FROM ry WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("700".into())]]),
        "RYOW: UPDATE 后须见自己的改动"
    );
    // 多次 UPDATE 叠加 (后写覆盖前写, 不同列各自生效)
    c.query("UPDATE ry SET bal = 800 WHERE id = 1");
    c.query("UPDATE ry SET note = 'changed' WHERE id = 1");
    assert_eq!(
        c.query("SELECT bal, note FROM ry WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("800".into()), Some("changed".into())]]),
        "RYOW: 多次 UPDATE 叠加"
    );
    // 另一连接不可见 (未提交)
    let mut c2 = MyConn::handshake_login(&server, "");
    assert_eq!(
        c2.query("SELECT bal FROM ry WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("100".into())]]),
        "另一连接读已提交态"
    );
    // INSERT 后再 UPDATE (纯内存链) → 见最终态
    c.query("INSERT INTO ry VALUES (3, 5, 'new')");
    c.query("UPDATE ry SET bal = 50 WHERE id = 3");
    assert_eq!(
        c.query("SELECT bal, note FROM ry WHERE id = 3"),
        QueryResult::Rows(vec![vec![Some("50".into()), Some("new".into())]]),
        "RYOW: INSERT→UPDATE 链"
    );
    // UPDATE 后 DELETE → 见空
    c.query("UPDATE ry SET bal = 999 WHERE id = 2");
    c.query("DELETE FROM ry WHERE id = 2");
    assert_eq!(
        c.query("SELECT bal FROM ry WHERE id = 2"),
        QueryResult::Rows(vec![]),
        "RYOW: 删后见空"
    );

    c.query("COMMIT");
    // 提交后另一连接见最终态
    assert_eq!(
        c2.query("SELECT bal, note FROM ry WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("800".into()), Some("changed".into())]])
    );
    assert_eq!(
        c2.query("SELECT bal FROM ry WHERE id = 2"),
        QueryResult::Rows(vec![])
    );
    assert_eq!(
        c2.query("SELECT bal FROM ry WHERE id = 3"),
        QueryResult::Rows(vec![vec![Some("50".into())]])
    );

    drop(c);
    drop(c2);
    server.shutdown().unwrap();
    drop(mgr);
}
