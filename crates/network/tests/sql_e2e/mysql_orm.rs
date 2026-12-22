use super::*;

/// ⭐ F76: ORM 对接 P0 — 列别名 AS / 单表限定列 / db.table 限定 / LIMIT n,m / DESCRIBE 1146.
///
/// ⭐ 2026-10-16 (审计新 P0-3): `db.table` 限定名的语义修正为"限定名须等于
/// session 库才剥离放行; 跨库显式报错 (1235/1049)". 旧实现静默剥离库名按
/// 当前库解析 (跨库错数据), 故本测试原用 `default.orm_t` (session=app) 实为
/// 依赖 bug 行为; 现改用同库限定 `app.orm_t`, 并新增跨库报错断言.
/// 完整跨库矩阵见 sql_cross_db_regression.rs.
#[test]
fn mysql_orm_shapes() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    // DESCRIBE 不存在表 → 1146 (ORM has_table 据此判不存在后发 CREATE)
    assert_eq!(c.query("DESCRIBE app.orm_t").err_code(), Some(1146));
    c.query("CREATE TABLE orm_t (id INT PRIMARY KEY, name TEXT, age INT, INDEX(age))");
    for i in 1..=5 {
        c.query(&format!(
            "INSERT INTO orm_t VALUES ({i}, 'u{i}', {})",
            20 + i
        ));
    }
    // 列别名 AS (输出列名 = 别名)
    let r = c.query("SELECT id AS x FROM orm_t WHERE id = 1");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(rows, &vec![vec![Some("1".into())]]);
    // 单表限定列 表.列 (投影 + WHERE + ORDER)
    assert_eq!(
        c.ids("SELECT orm_t.id FROM orm_t WHERE orm_t.age > 22 ORDER BY orm_t.id"),
        vec!["3", "4", "5"]
    );
    // 限定列 + AS
    let r = c.query("SELECT orm_t.id AS uid FROM orm_t WHERE id = 2");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(rows, &vec![vec![Some("2".into())]]);
    // db.table 限定 (同库: 裸 + 反引号)
    assert_eq!(c.ids("SELECT id FROM app.orm_t WHERE id = 3"), vec!["3"]);
    assert_eq!(
        c.ids("SELECT id FROM `app`.`orm_t` WHERE id = 3"),
        vec!["3"]
    );
    // 跨库限定名 → 显式报错 (session=app; `default` 非已注册库 → 1049).
    // 修复前此处静默按当前库解析, 返回 app.orm_t 的数据 (跨库错数据).
    assert_eq!(
        c.query("SELECT id FROM default.orm_t WHERE id = 3")
            .err_code(),
        Some(1049)
    );
    // DESCRIBE 现存在表 → 成功
    assert!(matches!(
        c.query("DESCRIBE app.orm_t"),
        QueryResult::Rows(_)
    ));
    // LIMIT offset,count 逗号形态 → 第 2 行起 1 行 = id2
    assert_eq!(
        c.ids("SELECT id FROM orm_t ORDER BY id LIMIT 1, 1"),
        vec!["2"]
    );
    // 聚合列 AS
    let r = c.query("SELECT COUNT(*) AS cnt FROM orm_t");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(rows, &vec![vec![Some("5".into())]]);
    // 零回归: 无限定无别名常规查询
    assert_eq!(c.ids("SELECT id FROM orm_t WHERE age = 22"), vec!["2"]);

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ F77: SELECT DISTINCT (desugar→GROUP BY) + COUNT(DISTINCT col).
#[test]
fn mysql_distinct() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE s (id INT PRIMARY KEY, g INT, v INT)");
    // g: 1,1,2,2,3  v: 10,10,20,30,30
    c.query("INSERT INTO s VALUES (1, 1, 10)");
    c.query("INSERT INTO s VALUES (2, 1, 10)");
    c.query("INSERT INTO s VALUES (3, 2, 20)");
    c.query("INSERT INTO s VALUES (4, 2, 30)");
    c.query("INSERT INTO s VALUES (5, 3, 30)");

    // SELECT DISTINCT 单列 → {1,2,3}
    assert_eq!(
        c.ids("SELECT DISTINCT g FROM s ORDER BY g"),
        vec!["1", "2", "3"]
    );
    // DISTINCT + LIMIT
    assert_eq!(
        c.ids("SELECT DISTINCT g FROM s ORDER BY g LIMIT 2"),
        vec!["1", "2"]
    );
    // DISTINCT 多列组合去重: (g,v) 不同组合 = {(1,10),(2,20),(2,30),(3,30)} = 4 行
    let r = c.query("SELECT DISTINCT g, v FROM s ORDER BY g, v");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("10".into())],
            vec![Some("2".into()), Some("20".into())],
            vec![Some("2".into()), Some("30".into())],
            vec![Some("3".into()), Some("30".into())],
        ])
    );
    // COUNT(DISTINCT g) 全表 → 3
    let r = c.query("SELECT COUNT(DISTINCT g) FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("3".into())]]));
    // COUNT(DISTINCT v) → {10,20,30} = 3
    let r = c.query("SELECT COUNT(DISTINCT v) AS n FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("3".into())]]));
    // GROUP BY 内 COUNT(DISTINCT v): g=1→{10}=1, g=2→{20,30}=2, g=3→{30}=1
    let r = c.query("SELECT g, COUNT(DISTINCT v) FROM s GROUP BY g ORDER BY g");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("1".into())],
            vec![Some("2".into()), Some("2".into())],
            vec![Some("3".into()), Some("1".into())],
        ])
    );
    // 普通 COUNT(*) 零回归 → 5
    let r = c.query("SELECT COUNT(*) FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("5".into())]]));

    // 报错面
    assert!(matches!(
        c.query("SELECT DISTINCT * FROM s"),
        QueryResult::Err { .. }
    ));
    assert!(matches!(
        c.query("SELECT DISTINCT COUNT(*) FROM s"),
        QueryResult::Err { .. }
    ));
    assert!(matches!(
        c.query("SELECT SUM(DISTINCT v) FROM s"),
        QueryResult::Err { .. }
    ));
    assert!(matches!(
        c.query("SELECT COUNT(DISTINCT *) FROM s"),
        QueryResult::Err { .. }
    ));

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ F78: 聚合内算术表达式 SUM(a+b) / COUNT(v-1) / AVG(x/2).
#[test]
fn mysql_expr_agg() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE s (id INT PRIMARY KEY, g INT, v INT)");
    c.query("INSERT INTO s VALUES (1, 1, 10)");
    c.query("INSERT INTO s VALUES (2, 1, 20)");
    c.query("INSERT INTO s VALUES (3, 2, 30)");

    // SUM(v + 1) = (10+1)+(20+1)+(30+1) = 63
    let r = c.query("SELECT SUM(v + 1) FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("63".into())]]));
    // SUM(v * 2) = 120
    let r = c.query("SELECT SUM(v * 2) FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("120".into())]]));
    // SUM(v - 5) = 5+15+25 = 45
    let r = c.query("SELECT SUM(v - 5) FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("45".into())]]));
    // COUNT(v - 1) = 3 (非 NULL 行数)
    let r = c.query("SELECT COUNT(v - 1) FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("3".into())]]));
    // AVG(v / 2) = (5+10+15)/3 = 10.0
    let r = c.query("SELECT AVG(v / 2) FROM s");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(rows.len(), 1);
    assert!(rows[0][0].as_deref().unwrap().starts_with("10"));
    // GROUP BY 内表达式聚合: g=1→SUM(v+1)=32, g=2→SUM(v+1)=31
    let r = c.query("SELECT g, SUM(v + 1) FROM s GROUP BY g ORDER BY g");
    assert_eq!(
        r,
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("32".into())],
            vec![Some("2".into()), Some("31".into())],
        ])
    );
    // 括号 + 优先级: SUM((v + 1) * 2) = (11+21+31)*... = 22+42+62 = 126
    let r = c.query("SELECT SUM((v + 1) * 2) FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("126".into())]]));
    // 除零 → 该行 NULL; SUM 忽略 → SUM(v/0) 全 NULL → NULL
    let r = c.query("SELECT SUM(v / 0) FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![None]]));
    // 单列聚合零回归
    let r = c.query("SELECT SUM(v) FROM s");
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("60".into())]]));

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
