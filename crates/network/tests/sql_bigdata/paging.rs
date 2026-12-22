use super::*;

#[test]
fn bigdata_order_paging() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server);
    c.query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT, age INT, score DOUBLE)");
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

    // ORDER BY id 前 10
    match c.query("SELECT id FROM users ORDER BY id LIMIT 10") {
        QueryResult::Rows(rows) => {
            let expect: Vec<Vec<Option<String>>> =
                (1..=10).map(|i| vec![Some(i.to_string())]).collect();
            assert_eq!(rows, expect, "ORDER BY id LIMIT 10");
        }
        other => panic!("{other:?}"),
    }
    // 倒序
    match c.query("SELECT id FROM users ORDER BY id DESC LIMIT 5") {
        QueryResult::Rows(rows) => {
            let expect: Vec<Vec<Option<String>>> =
                (0..5).map(|i| vec![Some((N - i).to_string())]).collect();
            assert_eq!(rows, expect, "ORDER BY id DESC");
        }
        other => panic!("{other:?}"),
    }
    // OFFSET 分页
    match c.query("SELECT id FROM users ORDER BY id LIMIT 5 OFFSET 100") {
        QueryResult::Rows(rows) => {
            let expect: Vec<Vec<Option<String>>> =
                (101..=105).map(|i| vec![Some(i.to_string())]).collect();
            assert_eq!(rows, expect, "OFFSET 分页");
        }
        other => panic!("{other:?}"),
    }
    // 非主键排序: age 升序 (age=i%100, 稳定排序按 id) 前 5
    match c.query("SELECT id, age FROM users ORDER BY age, id LIMIT 5") {
        QueryResult::Rows(rows) => {
            // age=0 → i%100==0 → i=100,200,... 最小 id=100
            let expect: Vec<Vec<Option<String>>> = (1..=5)
                .map(|k| {
                    let i = 100 * k;
                    vec![Some(i.to_string()), Some("0".to_string())]
                })
                .collect();
            assert_eq!(rows, expect, "ORDER BY age,id");
        }
        other => panic!("{other:?}"),
    }

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
