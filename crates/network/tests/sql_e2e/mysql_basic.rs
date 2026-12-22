use super::*;

#[test]
fn mysql_auth_password_and_failures() {
    let (server, mgr) = start_sql_server(Some("s3cret"));

    // 正确密码
    let mut c = MyConn::handshake_login(&server, "s3cret");
    assert_eq!(c.query("SELECT").err_code(), Some(1064), "残缺语句非法语法");
    // ⭐ 审计 P3 (2026-10-17): `SELECT 1` 顶层字面量投影已支持 (旧实现语法错)
    assert_eq!(
        c.query("SELECT 1"),
        QueryResult::Rows(vec![vec![Some("1".into())]]),
        "SELECT 1 应返回常量单行"
    );

    // 密码错 → 1045
    let mut bad = MyConn::connect(&server);
    let salt = bad.read_handshake();
    let token = my::native_password_token(&salt, "wrong");
    let (_, resp) = bad.login_native("root", &token);
    assert_eq!(resp[0], 0xFF);
    assert_eq!(u16::from_le_bytes([resp[1], resp[2]]), 1045);

    // caching_sha2 客户端 → AuthSwitch 兜底
    let mut sw = MyConn::connect(&server);
    let salt = sw.read_handshake();
    let flags = my::CLIENT_PROTOCOL_41 | my::CLIENT_SECURE_CONNECTION | my::CLIENT_PLUGIN_AUTH;
    let mut p = Vec::new();
    p.extend_from_slice(&flags.to_le_bytes());
    p.extend_from_slice(&0x0100_0000u32.to_le_bytes());
    p.push(45);
    p.extend_from_slice(&[0u8; 23]);
    p.extend_from_slice(b"root\0");
    p.push(32); // caching_sha2 风格 32B 响应 (内容无效)
    p.extend_from_slice(&[0xAA; 32]);
    p.extend_from_slice(b"caching_sha2_password\0");
    sw.stream.write_all(&my::write_packet(1, &p)).unwrap();
    let (_, switch) = sw.read_frame();
    assert_eq!(switch[0], 0xFE, "应发 AuthSwitchRequest");
    assert!(switch[1..].starts_with(b"mysql_native_password\0"));
    // 用切换包里的新 salt 重新计算 token
    let mut new_salt = [0u8; 20];
    new_salt.copy_from_slice(&switch[1 + 22..1 + 22 + 20]);
    assert_eq!(new_salt, salt, "AuthSwitch 复用同一 salt");
    let token = my::native_password_token(&salt, "s3cret");
    sw.stream.write_all(&my::write_packet(3, &token)).unwrap();
    let (_, ok) = sw.read_frame();
    assert_eq!(ok[0], 0x00, "AuthSwitch 后登录成功");

    drop(c);
    drop(sw);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn mysql_sql_full_flow() {
    let (server, mgr) = start_sql_server(None); // 免密

    let mut c = MyConn::handshake_login(&server, "");

    // CREATE (幂等重放)
    let create = "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NOT NULL, score DOUBLE, INDEX(name), INDEX(score))";
    assert_eq!(c.query(create), QueryResult::Ok { affected: 0 });
    assert_eq!(c.query(create), QueryResult::Ok { affected: 0 });

    for i in 0..20 {
        assert_eq!(
            c.query(&format!(
                "INSERT INTO users (id, name, score) VALUES ({i}, 'u{}', {i}.0)",
                i % 3
            )),
            QueryResult::Ok { affected: 1 },
            "INSERT {i}"
        );
    }
    // 含空格 + 转义引号字面量
    assert_eq!(
        c.query("INSERT INTO users (id, name) VALUES (100, 'bob smith''s')"),
        QueryResult::Ok { affected: 1 }
    );

    // pk 点查 (NULL 渲染 0xFB)
    assert_eq!(
        c.query("SELECT * FROM users WHERE id = 100"),
        QueryResult::Rows(vec![vec![
            Some("100".into()),
            Some("bob smith's".into()),
            None,
        ]])
    );
    assert_eq!(
        c.query("SELECT * FROM users WHERE id = 999"),
        QueryResult::Rows(vec![])
    );

    // 索引等值 (广播聚合全局有序)
    assert_eq!(
        c.ids("SELECT * FROM users WHERE name = 'u2'"),
        vec!["2", "5", "8", "11", "14", "17"]
    );
    // 范围/开区间/AND 残余/LIMIT
    assert_eq!(
        c.ids("SELECT * FROM users WHERE score >= 5 AND score <= 8")
            .len(),
        4
    );
    assert_eq!(
        c.ids("SELECT * FROM users WHERE score > 5 AND score < 8"),
        vec!["6", "7"]
    );
    assert_eq!(
        c.ids("SELECT * FROM users WHERE name = 'u2' AND score > 10")
            .len(),
        3
    );
    assert_eq!(
        c.ids("SELECT * FROM users WHERE name = 'u0' LIMIT 2"),
        vec!["0", "3"]
    );

    // ⭐ Y1: bloom 拒绝未插入值
    assert_eq!(
        c.query("SELECT * FROM users WHERE name = 'ghost'"),
        QueryResult::Rows(vec![])
    );

    // ⭐ O1: 投影列 (顺序 = 投影序, 与 schema 序无关)
    assert_eq!(
        c.query("SELECT score, id FROM users WHERE id = 7"),
        QueryResult::Rows(vec![vec![Some("7".into()), Some("7".into())]])
    );
    // ⭐ O1: 覆盖索引 — 投影/条件全在 (name, id) → 免回表, 值从索引条目重建
    let r = c.query("SELECT name, id FROM users WHERE name = 'u2'");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(rows.len(), 6);
    assert!(rows.iter().all(|x| x[0].as_deref() == Some("u2")));
    assert_eq!(
        rows.iter()
            .map(|x| x[1].clone().unwrap())
            .collect::<Vec<_>>(),
        vec!["2", "5", "8", "11", "14", "17"],
        "覆盖路径 pk 重建 + 全局有序"
    );
    // 覆盖 + 数值索引 (F64 保序解码重建)
    let r = c.query("SELECT score FROM users WHERE score >= 5 AND score <= 7");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(
        rows.iter()
            .map(|x| x[0].clone().unwrap())
            .collect::<Vec<_>>(),
        vec!["5", "6", "7"],
        "F64 覆盖重建"
    );
    // 非覆盖投影 (投影列不在索引) — 回表后投影
    let r = c.query("SELECT score FROM users WHERE name = 'u2' LIMIT 2");
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(
        rows.iter()
            .map(|x| x[0].clone().unwrap())
            .collect::<Vec<_>>(),
        vec!["2", "5"]
    );
    // 投影未知列
    assert_eq!(
        c.query("SELECT nope FROM users WHERE id = 1").err_code(),
        Some(1054)
    );

    // UPDATE 覆盖换索引
    assert_eq!(
        c.query("INSERT INTO users (id, name, score) VALUES (5, 'u9', 5.0)"),
        QueryResult::Ok { affected: 1 }
    );
    assert_eq!(c.ids("SELECT * FROM users WHERE name = 'u9'"), vec!["5"]);
    assert_eq!(c.ids("SELECT * FROM users WHERE name = 'u2'").len(), 5);

    // 错误面 (MySQL 错误码)
    assert_eq!(c.query("SELECT * FORM users").err_code(), Some(1064));
    assert_eq!(
        c.query("SELECT * FROM users WHERE nope = 1").err_code(),
        Some(1054)
    );
    // ⭐ S2: 无 WHERE 从报错变为全表扫 (行为升级; 0..20 + 上方 INSERT id=100)
    assert_eq!(c.ids("SELECT * FROM users").len(), 21);
    assert_eq!(
        c.query("SELECT * FROM plainkv WHERE id = 1").err_code(),
        Some(1146)
    );
    assert_eq!(
        c.query("INSERT INTO users (id, name) VALUES ('x', 'y')")
            .err_code(),
        Some(1105)
    );

    // schema miss 续跑 (新连接)
    let mut c2 = MyConn::handshake_login(&server, "");
    assert_eq!(
        c2.query("SELECT * FROM users WHERE id = 3"),
        QueryResult::Rows(vec![vec![
            Some("3".into()),
            Some("u0".into()),
            Some("3".into())
        ]])
    );
    // ⭐ W3: 跨连接等值查询 — INSERT 全在 conn A, conn B 经 worker 级共享
    // 路由缓存候选分派, 结果必须完整 (共享 cache 可见性 + 无假阴性)
    assert_eq!(c2.ids("SELECT * FROM users WHERE name = 'u1'").len(), 7);
    assert_eq!(
        c2.query("SELECT * FROM users WHERE name = 'ghost2'"),
        QueryResult::Rows(vec![])
    );

    // COM_PING
    c2.stream
        .write_all(&my::write_packet(0, &[my::COM_PING]))
        .unwrap();
    let (_, pong) = c2.read_frame();
    assert_eq!(pong[0], 0x00);

    drop(c);
    drop(c2);
    server.shutdown().unwrap();
    drop(mgr);
}

#[test]
fn mysql_unauthed_command_rejected() {
    let (server, mgr) = start_sql_server(Some("pw"));
    let mut c = MyConn::connect(&server);
    let _salt = c.read_handshake();
    // 未登录直接发 COM_QUERY → 登录状态机按 HandshakeResponse 解析失败, 拒绝并断连
    let mut p = vec![my::COM_QUERY];
    p.extend_from_slice(b"SELECT * FROM t WHERE id = 1");
    c.stream.write_all(&my::write_packet(1, &p)).unwrap();
    let (_, resp) = c.read_frame();
    assert_eq!(resp[0], 0xFF, "未认证命令应被拒绝");
    server.shutdown().unwrap();
    drop(mgr);
}
