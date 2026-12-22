use super::*;

#[test]
fn bigdata_count_and_filter() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server);
    c.query("CREATE TABLE users (id INT PRIMARY KEY, name TEXT, age INT, score DOUBLE)");

    // 分批多行 INSERT: 每批 200 行 (affected=200 < 251), 共 N=20000 行.
    let mut inserted = 0i64;
    for start in (1..=N).step_by(200) {
        let end = (start + 199).min(N);
        let mut vals = String::new();
        for i in start..=end {
            if !vals.is_empty() {
                vals.push_str(", ");
            }
            vals.push_str(&format!("({i}, 'u{i}', {}, {}.0)", i % 100, i % 1000));
        }
        let r = c.query(&format!("INSERT INTO users VALUES {vals}"));
        let expect = (end - start + 1) as u64;
        assert_eq!(r, QueryResult::Ok { affected: expect }, "batch INSERT");
        inserted += end - start + 1;
    }
    assert_eq!(inserted, N, "全部写入");

    // COUNT(*)
    match c.query("SELECT COUNT(*) FROM users") {
        QueryResult::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0][0].as_deref(),
                Some(N.to_string().as_str()),
                "COUNT(*) 全表"
            );
        }
        other => panic!("expect rows, got {other:?}"),
    }

    // WHERE 过滤: age=i%100, 故 age=50 对应 i≡50 (mod 100) → N/100 = 200 行
    match c.query("SELECT COUNT(*) FROM users WHERE age = 50") {
        QueryResult::Rows(rows) => {
            assert_eq!(rows[0][0].as_deref(), Some("200"), "age=50 计数");
        }
        other => panic!("{other:?}"),
    }
    // score>=500: score=i%1000 → 500..=999 占 500/1000 → N/2 = 10000 行
    match c.query("SELECT COUNT(*) FROM users WHERE score >= 500") {
        QueryResult::Rows(rows) => {
            assert_eq!(rows[0][0].as_deref(), Some("10000"), "score>=500 计数");
        }
        other => panic!("{other:?}"),
    }
    // 等值主键
    match c.query("SELECT name, age, score FROM users WHERE id = 12345") {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows,
                vec![vec![
                    Some("u12345".into()),
                    Some((12345 % 100).to_string()),
                    Some((12345 % 1000).to_string()),
                ]],
                "主键等值"
            );
        }
        other => panic!("{other:?}"),
    }

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn bigdata_aggregate_groupby() {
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

    // SUM(id) = N(N+1)/2
    match c.query("SELECT SUM(id) FROM users") {
        QueryResult::Rows(rows) => {
            let expect = (N * (N + 1)) / 2;
            assert_eq!(
                rows[0][0].as_deref(),
                Some(expect.to_string().as_str()),
                "SUM(id)"
            );
        }
        other => panic!("{other:?}"),
    }
    // MIN/MAX(id)
    match c.query("SELECT MIN(id), MAX(id) FROM users") {
        QueryResult::Rows(rows) => {
            assert_eq!(rows[0][0].as_deref(), Some("1"), "MIN(id)");
            assert_eq!(
                rows[0][1].as_deref(),
                Some(N.to_string().as_str()),
                "MAX(id)"
            );
        }
        other => panic!("{other:?}"),
    }
    // AVG(id) = (N+1)/2 = 10000.5 (注意 DOUBLE 渲染格式; 用 SUM/COUNT 推导)
    match c.query("SELECT AVG(id) FROM users") {
        QueryResult::Rows(rows) => {
            let s = rows[0][0].as_deref().expect("avg");
            let v: f64 = s.parse().expect("parse avg");
            assert!(
                (v - (N + 1) as f64 / 2.0).abs() < 1e-6,
                "AVG(id)={s} 应≈10000.5"
            );
        }
        other => panic!("{other:?}"),
    }

    // GROUP BY age 组数 = 100
    match c.query("SELECT COUNT(DISTINCT age) FROM users") {
        QueryResult::Rows(rows) => {
            assert_eq!(rows[0][0].as_deref(), Some("100"), "age 组数");
        }
        other => panic!("{other:?}"),
    }
    // GROUP BY age + 每组合计数 (每组 N/100=200)
    match c.query("SELECT age, COUNT(*) AS cnt FROM users GROUP BY age ORDER BY age LIMIT 5") {
        QueryResult::Rows(rows) => {
            let expect: Vec<Vec<Option<String>>> = (0..5)
                .map(|a| vec![Some(a.to_string()), Some("200".to_string())])
                .collect();
            assert_eq!(rows, expect, "GROUP BY age LIMIT 5 每组合计");
        }
        other => panic!("{other:?}"),
    }
    // GROUP BY score 按范围聚合 + HAVING 等价检查 (score 0..999 每组 N/1000=20)
    match c.query("SELECT score, COUNT(*) FROM users GROUP BY score ORDER BY score LIMIT 3") {
        QueryResult::Rows(rows) => {
            let expect: Vec<Vec<Option<String>>> = (0..3)
                .map(|s| vec![Some(s.to_string()), Some("20".to_string())])
                .collect();
            assert_eq!(rows, expect, "GROUP BY score 每组 20");
        }
        other => panic!("{other:?}"),
    }

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
