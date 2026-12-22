use super::*;

/// 事务内禁用下推 (OCC 读集登记): SELECT * WHERE 非索引列谓词走完整行路径,
/// 结果列完整, 且并发修改已读行时 COMMIT 必须报 1213.
#[test]
fn mysql_star_txn_keeps_full_row_path_and_occ() {
    let (server, mgr) = start_sql_server();
    let mut c1 = MyConn::handshake_login(&server, "");
    let mut c2 = MyConn::handshake_login(&server, "");
    c1.query("CREATE TABLE iso (id INT PRIMARY KEY, v INT)");
    for i in 1..=5 {
        c1.query(&format!("INSERT INTO iso VALUES ({i}, {})", i * 10));
    }

    c1.query("BEGIN ISOLATION LEVEL SERIALIZABLE");
    assert_eq!(
        c1.query("SELECT * FROM iso WHERE v > 15"),
        QueryResult::Rows(vec![
            vec![Some("2".into()), Some("20".into())],
            vec![Some("3".into()), Some("30".into())],
            vec![Some("4".into()), Some("40".into())],
            vec![Some("5".into()), Some("50".into())],
        ])
    );
    // 事务内子集投影也走完整行路径 (OCC 读集仍登记)
    assert_eq!(
        c1.query("SELECT id FROM iso WHERE v > 15"),
        QueryResult::Rows(vec![
            vec![Some("2".into())],
            vec![Some("3".into())],
            vec![Some("4".into())],
            vec![Some("5".into())],
        ])
    );
    assert_eq!(
        c2.query("UPDATE iso SET v = 99 WHERE id = 3"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(
        c1.query("UPDATE iso SET v = 11 WHERE id = 1"),
        QueryResult::Ok { affected: 1 }
    );
    let r = c1.query("COMMIT");
    assert!(
        matches!(r, QueryResult::Err { code: 1213, .. }),
        "事务内 SELECT * 必须登记 OCC 读集: {r:?}"
    );

    drop(c1);
    drop(c2);
    server.shutdown().unwrap();
    drop(mgr);
}
