use super::*;

/// 主键区间扫描 (id > 0) 天然按 pk 升序; 带 ORDER BY 非 pk / DESC 时不得
/// 提前下推 LIMIT 或 early_cut, 必须全量收集后排序再分页.
#[test]
fn mysql_pk_range_order_by_limit_not_early_cut() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE r (id INT PRIMARY KEY, score INT)"),
        QueryResult::Ok { affected: 0 }
    );
    for (id, score) in [(1, 10), (2, 30), (3, 20), (4, 40), (5, 5)] {
        assert_eq!(
            c.query(&format!("INSERT INTO r VALUES ({id}, {score})")),
            QueryResult::Ok { affected: 1 }
        );
    }

    // 主键区间 + ORDER BY 非 pk DESC.
    assert_eq!(
        c.ids("SELECT id FROM r WHERE id > 0 ORDER BY score DESC LIMIT 2"),
        vec!["4", "2"]
    );
    // 主键区间 + ORDER BY pk DESC (pk 升序计划不能提前截断).
    assert_eq!(
        c.ids("SELECT id FROM r WHERE id > 0 ORDER BY id DESC LIMIT 2"),
        vec!["5", "4"]
    );
    // ORDER BY pk ASC 仍可走消排/下推快速路径.
    assert_eq!(
        c.ids("SELECT id FROM r WHERE id > 0 ORDER BY id ASC LIMIT 2"),
        vec!["1", "2"]
    );
    // OFFSET 同样在排序后生效.
    assert_eq!(
        c.ids("SELECT id FROM r WHERE id > 0 ORDER BY score DESC LIMIT 2 OFFSET 1"),
        vec!["2", "3"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// 主键区间 + 不可下推残余谓词 (IS NULL) / IN + LIMIT / 聚合查询.
#[test]
fn mysql_pk_range_residual_predicates_and_aggregates() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE p (id INT PRIMARY KEY, v INT)"),
        QueryResult::Ok { affected: 0 }
    );
    for (id, v) in [(1, 10), (2, 30), (3, 20), (4, 40), (5, 5)] {
        assert_eq!(
            c.query(&format!("INSERT INTO p VALUES ({id}, {v})")),
            QueryResult::Ok { affected: 1 }
        );
    }
    assert_eq!(
        c.query("INSERT INTO p VALUES (6, NULL)"),
        QueryResult::Ok { affected: 1 }
    );

    // IS NULL 留在 worker 残余过滤, 不得被 shard 当作普通 Eq NULL 全部过滤.
    assert_eq!(
        c.query("SELECT COUNT(*) FROM p WHERE id > 0 AND v IS NULL"),
        QueryResult::Rows(vec![vec![Some("1".into())]])
    );
    assert_eq!(
        c.ids("SELECT id FROM p WHERE id > 0 AND v IS NULL"),
        vec!["6"]
    );
    // 非全部条件下推时不得下推 shard LIMIT / early-cut (IN 与范围混合).
    assert_eq!(
        c.ids("SELECT id FROM p WHERE id > 0 AND v IN (5) ORDER BY id ASC LIMIT 1"),
        vec!["5"]
    );
    // 聚合 + 主键区间: 走 pk 区间扫描而不是不存在的二级索引 iid=0.
    assert_eq!(
        c.query("SELECT SUM(v) FROM p WHERE id > 0"),
        QueryResult::Rows(vec![vec![Some("105".into())]])
    );
    assert_eq!(
        c.query("SELECT COUNT(DISTINCT v) FROM p WHERE id > 0"),
        QueryResult::Rows(vec![vec![Some("5".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
