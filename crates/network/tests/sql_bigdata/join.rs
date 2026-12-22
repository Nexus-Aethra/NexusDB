use super::*;

#[test]
fn bigdata_join() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server);
    c.query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT, age INT, score DOUBLE)");
    c.query("CREATE TABLE orders (id INT PRIMARY KEY, uid INT, amt DOUBLE)");

    // users: id 1..=N
    for start in (1..=N).step_by(200) {
        let end = (start + 199).min(N);
        let mut vals = String::new();
        for i in start..=end {
            if !vals.is_empty() {
                vals.push_str(", ");
            }
            vals.push_str(&format!("({i}, 'u{i}', {}, {}.0)", i % 100, i % 1000));
        }
        c.query(&format!("INSERT INTO users VALUES {vals}"));
    }
    // orders: id 1..=N/2 (10000 行), uid = i (与 users.id 一一对应前 10000), amt = (i%100).0
    for start in (1..=N / 2).step_by(200) {
        let end = (start + 199).min(N / 2);
        let mut vals = String::new();
        for i in start..=end {
            if !vals.is_empty() {
                vals.push_str(", ");
            }
            vals.push_str(&format!("({i}, {i}, {}.0)", i % 100));
        }
        c.query(&format!("INSERT INTO orders VALUES {vals}"));
    }

    // 注: 解析器明确不支持 JOIN 内聚合函数 (见 parser_select.rs:
    // "aggregate functions are not supported in JOIN queries"), 故 JOIN 校验走行集/单行.
    // JOIN 单行: uid=i 与 users.id=i 一一对应
    match c.query("SELECT u.name, o.amt FROM users u JOIN orders o ON u.id = o.uid WHERE u.id = 7")
    {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows,
                vec![vec![Some("u7".into()), Some("7".to_string())]],
                "JOIN 单行"
            );
        }
        other => panic!("{other:?}"),
    }
    // JOIN 多行: 前 3 个订单对应 u1..u3
    match c.query(
        "SELECT u.name, o.amt FROM users u JOIN orders o ON u.id = o.uid ORDER BY o.id LIMIT 3",
    ) {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows,
                vec![
                    vec![Some("u1".into()), Some("1".to_string())],
                    vec![Some("u2".into()), Some("2".to_string())],
                    vec![Some("u3".into()), Some("3".to_string())],
                ],
                "JOIN 前 3 行"
            );
        }
        other => panic!("{other:?}"),
    }
    // JOIN 过滤下推: uid<=3 的订单 → 关联到 u1..u3
    match c.query("SELECT u.name FROM users u JOIN orders o ON u.id = o.uid WHERE o.uid <= 3 ORDER BY o.uid LIMIT 3") {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows,
                vec![
                    vec![Some("u1".into())],
                    vec![Some("u2".into())],
                    vec![Some("u3".into())],
                ],
                "JOIN WHERE 下推"
            );
        }
        other => panic!("{other:?}"),
    }
    // LEFT JOIN: 无订单用户 (id > N/2=10000) 右列为 NULL
    match c.query(&format!(
        "SELECT u.id, o.amt FROM users u LEFT JOIN orders o ON u.id = o.uid WHERE u.id = {}",
        N / 2 + 5
    )) {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows,
                vec![vec![Some((N / 2 + 5).to_string()), None]],
                "LEFT JOIN 补 NULL"
            );
        }
        other => panic!("{other:?}"),
    }
    // LEFT JOIN: 有订单用户右列非 NULL
    match c
        .query("SELECT u.id, o.amt FROM users u LEFT JOIN orders o ON u.id = o.uid WHERE u.id = 42")
    {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows,
                vec![vec![Some("42".into()), Some("42".to_string())]],
                "LEFT JOIN 有订单"
            );
        }
        other => panic!("{other:?}"),
    }

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
