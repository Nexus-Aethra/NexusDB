use super::*;

/// OR→IndexUnion 重叠区间: 同一行不得被多个 IndexScan 重复回传;
/// 去重先于 ORDER BY / LIMIT / OFFSET / COUNT(*).
#[test]
fn mysql_index_union_overlapping_ranges_no_duplicates() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE u (id INT PRIMARY KEY, score INT, INDEX(score))"),
        QueryResult::Ok { affected: 0 }
    );
    for i in 1..=5 {
        assert_eq!(
            c.query(&format!("INSERT INTO u VALUES ({i}, {i})")),
            QueryResult::Ok { affected: 1 }
        );
    }
    // 两个上界无界范围重叠
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score > 2 OR score > 3"),
        vec!["3", "4", "5"]
    );
    // 等值分支与范围分支重叠 (范围扫描界含界)
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score = 3 OR score > 2"),
        vec!["3", "4", "5"]
    );
    // 去重后按 ORDER BY DESC + OFFSET/LIMIT 分页
    assert_eq!(
        c.ids(
            "SELECT id FROM u WHERE score > 1 OR score >= 3 ORDER BY score DESC LIMIT 2 OFFSET 1"
        ),
        vec!["4", "3"]
    );
    // COUNT(*) 不重复计数
    assert_eq!(
        c.query("SELECT COUNT(*) FROM u WHERE score > 2 OR score > 3"),
        QueryResult::Rows(vec![vec![Some("3".into())]])
    );
    // SELECT * 全列返回不重复
    assert_eq!(
        c.query("SELECT * FROM u WHERE score > 3 OR score >= 4"),
        QueryResult::Rows(vec![
            vec![Some("4".into()), Some("4".into())],
            vec![Some("5".into()), Some("5".into())],
        ])
    );
    // IN 区间 [2,3] 与等值 =3 重叠: 合并后不重复, 残余过滤精确
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score IN (2, 3) OR score = 3"),
        vec!["2", "3"]
    );
    // 不相交分支保持独立且按索引序归并
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score = 5 OR score = 1"),
        vec!["1", "5"]
    );
    // ORDER BY pk DESC + OFFSET/LIMIT 在合并+残余过滤后仍正确
    assert_eq!(
        c.ids("SELECT id FROM u WHERE score > 2 OR score > 3 ORDER BY id DESC LIMIT 2 OFFSET 1"),
        vec!["4", "3"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
