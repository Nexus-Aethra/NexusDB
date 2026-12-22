use super::*;

/// WHERE 支持 OR/NOT/括号嵌套 + 索引回退 + DELETE/UPDATE/JOIN 带 OR.
#[test]
fn mysql_or_predicates() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, INDEX(a))");
    for (i, (a, b)) in [(1, 10), (2, 20), (3, 30), (1, 99)].iter().enumerate() {
        c.query(&format!("INSERT INTO t VALUES ({}, {a}, {b})", i + 1));
    }

    // ⭐ M2: 索引列 a 上的 OR → IndexUnion (分别 IndexScan + 合并去重)
    // 数据 (id,a,b)=(1,1,10)(2,2,20)(3,3,30)(4,1,99) → a∈{1,2} 命中 id=1,2,4
    assert_eq!(
        c.ids("SELECT id FROM t WHERE a = 1 OR a = 2 ORDER BY id"),
        vec!["1", "2", "4"]
    );
    // OR (跨列 a=1 OR b=30 → 全表扫回退, 结果正确)
    assert_eq!(
        c.ids("SELECT id FROM t WHERE a = 1 OR b = 30 ORDER BY id"),
        vec!["1", "3", "4"]
    );
    // 混合 (a=1 OR a=2) AND b>15
    assert_eq!(
        c.ids("SELECT id FROM t WHERE (a = 1 OR a = 2) AND b > 15 ORDER BY id"),
        vec!["2", "4"]
    );
    // NOT (括号)
    assert_eq!(
        c.ids("SELECT id FROM t WHERE NOT (a = 1) ORDER BY id"),
        vec!["2", "3"]
    );
    // 纯 AND 仍走索引 (零回归)
    assert_eq!(c.ids("SELECT id FROM t WHERE a = 2"), vec!["2"]);
    // 嵌套括号
    assert_eq!(
        c.ids("SELECT id FROM t WHERE (a = 3) OR (b = 10 AND a = 1) ORDER BY id"),
        vec!["1", "3"]
    );

    // DELETE 带 OR
    c.query("DELETE FROM t WHERE a = 1 OR b = 30");
    assert_eq!(c.ids("SELECT id FROM t ORDER BY id"), vec!["2"]);

    // UPDATE 带 OR
    c.query("INSERT INTO t VALUES (5, 5, 5)");
    c.query("UPDATE t SET b = 100 WHERE a = 2 OR a = 5");
    assert_eq!(
        c.ids("SELECT id FROM t WHERE b = 100 ORDER BY id"),
        vec!["2", "5"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ M3-2 (连接顺序): 双表 Inner join 驱动交换 — 右表 (候选驱动) 远小于左表时,
/// EstimateRows 收集行数 → 选小表驱动 (先 Gather 右表, 左表 key_set 点查);
/// 结果与不交换一致, SELECT * 列序保持.
#[test]
fn mysql_join_driver_swap() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE big (id INT PRIMARY KEY, v INT)");
    c.query("CREATE TABLE small (id INT PRIMARY KEY, name TEXT)");
    for i in 0..100 {
        c.query(&format!("INSERT INTO big VALUES ({i}, {i})"));
    }
    for (id, name) in [("0", "zero"), ("1", "one"), ("5", "five")] {
        c.query(&format!("INSERT INTO small VALUES ({id}, '{name}')"));
    }
    // small (3) << big (100) → 驱动交换 (先 Gather small, big key_set 点查)
    assert_eq!(
        c.query("SELECT b.id, s.name FROM big b JOIN small s ON b.id = s.id ORDER BY b.id"),
        QueryResult::Rows(vec![
            vec![Some("0".into()), Some("zero".into())],
            vec![Some("1".into()), Some("one".into())],
            vec![Some("5".into()), Some("five".into())],
        ])
    );
    // SELECT * 列序 = big 列 + small 列 (驱动交换不影响输出列序)
    match c.query("SELECT * FROM big b JOIN small s ON b.id = s.id") {
        QueryResult::Rows(rows) => {
            assert_eq!(rows.len(), 3);
            // 每行前 2 列是 big (id, v), 后 2 列是 small (id, name)
            for row in &rows {
                assert_eq!(row.len(), 4, "big 2 列 + small 2 列: {row:?}");
            }
        }
        other => panic!("expected rows, got {other:?}"),
    }
    // 反向驱动 (右表更大) 不交换, 结果仍一致
    assert_eq!(
        c.query("SELECT s.name, b.id FROM small s JOIN big b ON s.id = b.id ORDER BY s.id"),
        QueryResult::Rows(vec![
            vec![Some("zero".into()), Some("0".into())],
            vec![Some("one".into()), Some("1".into())],
            vec![Some("five".into()), Some("5".into())],
        ])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ M3-4 (基数估算): JOIN 表上多个等值索引候选 → EstimateRows 收集 distinct,
/// index_hint 选选择性高的.
/// ⭐ 方案 A: 本测试小表 (≤ 阈值) 走"跳过统计"路径 — 验证 index_hint 退化
/// (join_distinct 空 → 取首个 Eq) 下结果仍正确; 完整 distinct 收集路径由
/// sql_join_est_regression.rs 的 mysql_join_est_threshold 大表场景覆盖
/// (该用例断言进程级 metrics 增量, 独立二进制运行).
#[test]
fn mysql_join_distinct_choice() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)");
    c.query("CREATE TABLE u (id INT PRIMARY KEY, name TEXT)");
    c.query("CREATE INDEX ta ON t(a)");
    c.query("CREATE INDEX tb ON t(b)");
    // t: 20 行, a 只有 2 个 distinct (id%2), b 每行唯一 (高 distinct)
    for i in 0..20 {
        c.query(&format!("INSERT INTO t VALUES ({i}, {}, {i})", i % 2));
    }
    for (id, name) in [("0", "zero"), ("1", "one"), ("2", "two")] {
        c.query(&format!("INSERT INTO u VALUES ({id}, '{name}')"));
    }
    // u 3 行 << t 20 行 → 驱动 u; t 的 WHERE 双 Eq 候选 (ta: a distinct=2, tb: b distinct=20)
    // → index_hint 应选 tb (选择性高); 结果: t.id=2 (a=0, b=2) 匹配 u.id=2
    assert_eq!(
        c.query("SELECT u.name, t.id FROM u JOIN t ON u.id = t.id WHERE t.a = 0 AND t.b = 2"),
        QueryResult::Rows(vec![vec![Some("two".into()), Some("2".into())]])
    );
    // 另一候选组合: a=0 AND b=0 → t.id=0 (u.id=0)
    assert_eq!(
        c.query("SELECT u.name, t.id FROM u JOIN t ON u.id = t.id WHERE t.a = 0 AND t.b = 0"),
        QueryResult::Rows(vec![vec![Some("zero".into()), Some("0".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// JOIN WHERE 带 OR (下推回退, worker 残余递归) + HAVING 带 OR.
#[test]
fn mysql_or_join_having() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE u (id INT PRIMARY KEY, name TEXT, age INT)");
    c.query("CREATE TABLE o (id INT PRIMARY KEY, uid INT, amt INT)");
    for i in 1..=3 {
        c.query(&format!("INSERT INTO u VALUES ({i}, 'u{i}', {})", 20 + i));
    }
    c.query("INSERT INTO o VALUES (1, 1, 5)");
    c.query("INSERT INTO o VALUES (2, 2, 50)");
    c.query("INSERT INTO o VALUES (3, 3, 7)");

    // JOIN WHERE 带 OR (u.age>22 OR o.amt>10)
    let r = c.query("SELECT u.name, o.amt FROM u JOIN o ON u.id = o.uid WHERE u.age > 22 OR o.amt > 10 ORDER BY o.amt");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("u3".into()), Some("7".into())],  // age 23 > 22
            vec![Some("u2".into()), Some("50".into())], // amt 50 > 10
        ]),
        "JOIN WHERE OR"
    );

    // HAVING 带 OR: 分组求和后 OR 过滤
    c.query("CREATE TABLE s (id INT PRIMARY KEY, g INT, v INT)");
    for (i, (g, v)) in [(1, 1), (2, 5), (1, 100), (3, 3)].iter().enumerate() {
        c.query(&format!("INSERT INTO s VALUES ({}, {g}, {v})", i + 1));
    }
    // g=1 → sum 101, g=2 → 5, g=3 → 3; HAVING sum>50 OR g=3
    let r = c.query("SELECT g, SUM(v) FROM s GROUP BY g HAVING SUM(v) > 50 OR g = 3 ORDER BY g");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("101".into())],
            vec![Some("3".into()), Some("3".into())],
        ]),
        "HAVING OR"
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
