use super::*;

/// ⭐ F73: 大 IN 子查询 (>1024 不再报错, 排序集合二分求值).
#[test]
fn mysql_large_in_subquery() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE u (id INT PRIMARY KEY, age INT)");
    c.query("CREATE TABLE o (id INT PRIMARY KEY, uid INT)");
    // u: 1..=3000; o.uid = 1..=2000 (远超旧 1024 阀)
    for i in 1..=3000 {
        c.query(&format!("INSERT INTO u VALUES ({i}, {})", i % 100));
    }
    for i in 1..=2000 {
        c.query(&format!("INSERT INTO o VALUES ({i}, {i})"));
    }
    // 旧版报错语句 → 现出正确结果 (2000 行)
    let n = c
        .ids("SELECT id FROM u WHERE id IN (SELECT uid FROM o)")
        .len();
    assert_eq!(n, 2000);
    // 边界抽查: 1500 ∈, 2500 ∉
    assert_eq!(
        c.ids("SELECT id FROM u WHERE id IN (SELECT uid FROM o) ORDER BY id LIMIT 1"),
        vec!["1"]
    );
    assert_eq!(
        c.ids("SELECT id FROM u WHERE id = 1500 AND id IN (SELECT uid FROM o)"),
        vec!["1500"]
    );
    assert_eq!(
        c.query("SELECT id FROM u WHERE id = 2500 AND id IN (SELECT uid FROM o)"),
        QueryResult::Rows(vec![])
    );
    // NOT IN 补集大小 = 3000 - 2000 = 1000
    assert_eq!(
        c.ids("SELECT id FROM u WHERE id NOT IN (SELECT uid FROM o)")
            .len(),
        1000
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ F74: 关联 EXISTS/NOT EXISTS 单等值去相关 (改写为非关联 IN/NOT IN).
#[test]
fn mysql_correlated_exists() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE u (id INT PRIMARY KEY, age INT)");
    c.query("CREATE TABLE o (id INT PRIMARY KEY, uid INT, amt INT)");
    for i in 1..=5 {
        c.query(&format!("INSERT INTO u VALUES ({i}, {})", 20 + i));
    }
    // o: uid 1/3 有单; amt 高低混
    c.query("INSERT INTO o VALUES (1, 1, 100)");
    c.query("INSERT INTO o VALUES (2, 3, 30)");
    c.query("INSERT INTO o VALUES (3, 3, 200)");

    // 关联 EXISTS: u.id 存在对应 o.uid → {1,3}
    assert_eq!(
        c.ids("SELECT id FROM u WHERE EXISTS (SELECT 1 FROM o WHERE o.uid = u.id) ORDER BY id"),
        vec!["1", "3"]
    );
    // 两侧顺序互换 (u.id = o.uid) 同结果
    assert_eq!(
        c.ids("SELECT id FROM u WHERE EXISTS (SELECT 1 FROM o WHERE u.id = o.uid) ORDER BY id"),
        vec!["1", "3"]
    );
    // 带附加内层非相关条件: 仅 amt>150 → o.uid=3 → {3}
    assert_eq!(
        c.ids("SELECT id FROM u WHERE EXISTS (SELECT 1 FROM o WHERE o.uid = u.id AND amt > 150) ORDER BY id"),
        vec!["3"]
    );
    // NOT EXISTS → 补集 {2,4,5}
    assert_eq!(
        c.ids("SELECT id FROM u WHERE NOT EXISTS (SELECT 1 FROM o WHERE o.uid = u.id) ORDER BY id"),
        vec!["2", "4", "5"]
    );
    // 裸内层列 (无限定) 与外层限定相关
    assert_eq!(
        c.ids("SELECT id FROM u WHERE EXISTS (SELECT 1 FROM o WHERE uid = u.id) ORDER BY id"),
        vec!["1", "3"]
    );
    // 不可去相关: 多重相关 → 报错
    assert!(matches!(
        c.query(
            "SELECT id FROM u WHERE EXISTS (SELECT 1 FROM o WHERE o.uid = u.id AND o.amt = u.age)"
        ),
        QueryResult::Err { .. }
    ));
    // 不可去相关: 非等值相关 → 报错
    assert!(matches!(
        c.query("SELECT id FROM u WHERE EXISTS (SELECT 1 FROM o WHERE o.uid > u.id)"),
        QueryResult::Err { .. }
    ));
    // 不可去相关: 关联 IN (非 EXISTS) → 报错
    assert!(matches!(
        c.query("SELECT id FROM u WHERE id IN (SELECT uid FROM o WHERE o.uid = u.id)"),
        QueryResult::Err { .. }
    ));
    // 零回归: 非关联 EXISTS 仍工作
    assert_eq!(
        c.ids("SELECT id FROM u WHERE EXISTS (SELECT 1 FROM o WHERE amt > 50) ORDER BY id"),
        vec!["1", "2", "3", "4", "5"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 (2026-10-17): IN 集合与列类型跨型 → 显式报错.
///
/// 旧实现: `eval_cond_leaf` 线性路径对每个集合元素调 `sql_cmp`, 跨型返回
/// None 按 false → **静默空集** (客户端无法区分"类型不匹配"与"没有匹配行").
/// IN 子查询折叠产物与字面量 IN 列表同一 Cond 结构, 两条路径都中招.
#[test]
fn mysql_in_type_mismatch_errors_not_silent_empty() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE u (id INT PRIMARY KEY, name TEXT, age INT, INDEX(age))");
    c.query("CREATE TABLE o (id INT PRIMARY KEY, uid TEXT, amt INT)");
    for i in 1..=3 {
        c.query(&format!("INSERT INTO u VALUES ({i}, 'u{i}', {})", 20 + i));
    }
    c.query("INSERT INTO o VALUES (1, 'u1', 100)");
    c.query("INSERT INTO o VALUES (2, 'u3', 50)");

    // 对照: 同型 (TEXT vs TEXT) IN 子查询正常
    assert_eq!(
        c.ids("SELECT id FROM u WHERE name IN (SELECT uid FROM o) ORDER BY id"),
        vec!["1", "3"],
        "同型 IN 子查询不受影响"
    );
    // 对照: 数字文本对 bigint 列可 coercion, 合法
    assert_eq!(
        c.ids("SELECT id FROM u WHERE id IN ('1', '3') ORDER BY id"),
        vec!["1", "3"],
        "可 coercion 的文本字面量不受影响"
    );

    // 跨型 IN 子查询: id (bigint) IN (SELECT uid (text)) → 报错而非静默空集
    match c.query("SELECT id FROM u WHERE id IN (SELECT uid FROM o) ORDER BY id") {
        QueryResult::Err { msg, .. } => assert!(
            msg.contains("IN types cannot be matched"),
            "错误信息应指明类型不匹配: {msg}"
        ),
        other => panic!("跨型 IN 子查询应报错, 实际 {other:?}"),
    }

    // 跨型字面量 IN 列表: name (text) IN (1, 2) → 报错
    match c.query("SELECT id FROM u WHERE name IN (1, 2)") {
        QueryResult::Err { msg, .. } => assert!(
            msg.contains("IN types cannot be matched"),
            "错误信息应指明类型不匹配: {msg}"
        ),
        other => panic!("跨型 IN 列表应报错, 实际 {other:?}"),
    }

    // DML 路径同样报错 (DELETE ... WHERE id IN (SELECT uid ...))
    match c.query("DELETE FROM u WHERE id IN (SELECT uid FROM o)") {
        QueryResult::Err { msg, .. } => assert!(
            msg.contains("IN types cannot be matched"),
            "错误信息应指明类型不匹配: {msg}"
        ),
        other => panic!("跨型 IN 子查询 (DELETE) 应报错, 实际 {other:?}"),
    }
    // 报错不得误删数据
    assert_eq!(
        c.ids("SELECT id FROM u ORDER BY id"),
        vec!["1", "2", "3"],
        "报错后数据不得被改动"
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
