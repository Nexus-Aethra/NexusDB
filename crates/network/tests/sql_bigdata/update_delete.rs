use super::*;

#[test]
fn bigdata_update_delete_consistency() {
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

    // UPDATE 大数据: 把 age 全部 +1 (影响 N 行)
    match c.query("UPDATE users SET age = age + 1") {
        QueryResult::Ok { affected } => {
            assert_eq!(affected, N as u64, "UPDATE 影响行数");
        }
        other => panic!("{other:?}"),
    }
    // 校验: age=51 的计数 = 原 age=50 的计数 = 200
    match c.query("SELECT COUNT(*) FROM users WHERE age = 51") {
        QueryResult::Rows(rows) => {
            assert_eq!(rows[0][0].as_deref(), Some("200"), "UPDATE 后 age=51");
        }
        other => panic!("{other:?}"),
    }
    // 条件 UPDATE: 前一半 id<=N/2 的 score 置 0
    match c.query(&format!("UPDATE users SET score = 0 WHERE id <= {}", N / 2)) {
        QueryResult::Ok { affected } => {
            assert_eq!(affected, (N / 2) as u64, "条件 UPDATE 影响行数");
        }
        other => panic!("{other:?}"),
    }
    // score=0 计数 = N/2 (UPDATE 置 0) + 10 (原本 id>N/2 且 i%1000==0 的行: 11000..20000 步长 1000)
    match c.query("SELECT COUNT(*) FROM users WHERE score = 0") {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows[0][0].as_deref(),
                Some((N / 2 + 10).to_string().as_str()),
                "score=0"
            );
        }
        other => panic!("{other:?}"),
    }

    // DELETE 大数据: 删除后一半 id>N/2 (10000 行), 剩前一半
    match c.query(&format!("DELETE FROM users WHERE id > {}", N / 2)) {
        QueryResult::Ok { affected } => {
            assert_eq!(affected, (N / 2) as u64, "DELETE 影响行数");
        }
        other => panic!("{other:?}"),
    }
    match c.query("SELECT COUNT(*) FROM users") {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows[0][0].as_deref(),
                Some((N / 2).to_string().as_str()),
                "删半后计数"
            );
        }
        other => panic!("{other:?}"),
    }
    // 删除后剩前一半 (score 均已置 0)
    match c.query("SELECT COUNT(*) FROM users WHERE score = 0") {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows[0][0].as_deref(),
                Some((N / 2).to_string().as_str()),
                "剩余 score 全 0"
            );
        }
        other => panic!("{other:?}"),
    }

    // 重连验证数据持久 (数据已落盘, 新连接应看到一致状态)
    drop(c);
    let mut c2 = MyConn::handshake_login(&server);
    match c2.query("SELECT COUNT(*) FROM users") {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows[0][0].as_deref(),
                Some((N / 2).to_string().as_str()),
                "重连后计数"
            );
        }
        other => panic!("{other:?}"),
    }
    match c2.query("SELECT COUNT(*) FROM users WHERE score = 0") {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows[0][0].as_deref(),
                Some((N / 2).to_string().as_str()),
                "重连后剩余全 score=0"
            );
        }
        other => panic!("{other:?}"),
    }
    // 重连后最大 id 应为 N/2 (后一半已删)
    match c2.query("SELECT MAX(id) FROM users") {
        QueryResult::Rows(rows) => {
            assert_eq!(
                rows[0][0].as_deref(),
                Some((N / 2).to_string().as_str()),
                "重连后 MAX(id)"
            );
        }
        other => panic!("{other:?}"),
    }

    drop(c2);
    server.shutdown().unwrap();
    drop(mgr);
}
