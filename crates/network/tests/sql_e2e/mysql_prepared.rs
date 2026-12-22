use super::*;

/// ⭐ P2: prepare/execute 全流程 — 各类型参数/NULL/二进制结果集/复用/关闭.
#[test]
fn mysql_prepared_statements() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");

    assert_eq!(
        c.query(
            "CREATE TABLE ps (id INT PRIMARY KEY, name TEXT NOT NULL, score DOUBLE, INDEX(name))"
        ),
        QueryResult::Ok { affected: 0 }
    );
    // prepare INSERT (3 参数)
    let (ins, n) = c.stmt_prepare("INSERT INTO ps VALUES (?, ?, ?)").unwrap();
    assert_eq!(n, 3);
    // execute × N 复用 (含 NULL / 数值 / 字符串)
    for i in 0..10i64 {
        let r = c.stmt_execute(
            ins,
            &[
                MyParam::I64(i),
                MyParam::Str(format!("n{}", i % 3).into_bytes()),
                if i == 5 {
                    MyParam::Null
                } else {
                    MyParam::F64(i as f64 + 0.5)
                },
            ],
        );
        assert_eq!(r, QueryResult::Ok { affected: 1 }, "insert {i}");
    }
    // prepare SELECT (索引等值参数)
    let (sel, n) = c
        .stmt_prepare("SELECT id, name, score FROM ps WHERE name = ? ORDER BY id")
        .unwrap();
    assert_eq!(n, 1);
    let r = c.stmt_execute(sel, &[MyParam::Str(b"n1".to_vec())]);
    let QueryResult::Rows(rows) = &r else {
        panic!("{r:?}")
    };
    assert_eq!(rows.len(), 3, "n1 → id 1,4,7");
    assert_eq!(rows[0][0].as_deref(), Some("1"));
    // pk 点查 + NULL 二进制渲染
    let (pk, _) = c.stmt_prepare("SELECT score FROM ps WHERE id = ?").unwrap();
    let r = c.stmt_execute(pk, &[MyParam::I64(5)]);
    assert_eq!(r, QueryResult::Rows(vec![vec![None]]), "NULL → bitmap 位");
    let r = c.stmt_execute(pk, &[MyParam::I64(3)]);
    assert_eq!(r, QueryResult::Rows(vec![vec![Some("3.5".into())]]));
    // prepared UPDATE / DELETE (affected)
    let (upd, _) = c
        .stmt_prepare("UPDATE ps SET score = ? WHERE name = ?")
        .unwrap();
    let r = c.stmt_execute(upd, &[MyParam::F64(9.0), MyParam::Str(b"n2".to_vec())]);
    assert_eq!(r, QueryResult::Ok { affected: 3 });
    // 文本协议交叉验证 (同连接混用 COM_QUERY)
    assert_eq!(
        c.query("SELECT COUNT(*) FROM ps WHERE score = 9"),
        QueryResult::Rows(vec![vec![Some("3".into())]]),
        "n2 组 3 行被 UPDATE"
    );
    // 错误面: 未知 stmt_id / prepare 语法错
    let r = c.stmt_execute(9999, &[]);
    assert!(matches!(r, QueryResult::Err { code: 1243, .. }), "{r:?}");
    assert!(c.stmt_prepare("SELEKT ?").is_err());
    // CLOSE 后 execute 报错
    c.stmt_close(sel);
    let r = c.stmt_execute(sel, &[MyParam::Str(b"n1".to_vec())]);
    assert!(matches!(r, QueryResult::Err { code: 1243, .. }));

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 (2026-10-17): 单连接 prepared 语句注册表上限.
///
/// 旧实现 `conn.mysql_stmts` 无上限 — 单连接可无限 `COM_STMT_PREPARE`,
/// 注册表无界增长 → worker OOM (worker 单线程, 一个连接的泄漏会拖死同
/// worker 上的全部连接).
#[test]
fn mysql_prepared_stmt_registry_capped() {
    let limits = KvLimits {
        max_prepared_stmts: 4,
        ..Default::default()
    };
    let (server, mgr) = start_sql_server_with_limits(None, limits);
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE ps (id INT PRIMARY KEY, v INT)"),
        QueryResult::Ok { affected: 0 }
    );
    assert_eq!(
        c.query("INSERT INTO ps VALUES (1, 10)"),
        QueryResult::Ok { affected: 1 }
    );

    // 上限内正常注册
    let mut ids = Vec::new();
    for _ in 0..4 {
        let (id, _) = c.stmt_prepare("SELECT v FROM ps WHERE id = ?").unwrap();
        ids.push(id);
    }
    // 超限 → ERR 1461 (旧实现无上限, 静默吃内存)
    assert_eq!(
        c.stmt_prepare("SELECT v FROM ps WHERE id = ?").unwrap_err(),
        1461,
        "超过注册表上限必须报错"
    );

    // CLOSE 释放名额后可继续 prepare, 且新语句可执行
    c.stmt_close(ids[0]);
    let (id, _) = c
        .stmt_prepare("SELECT v FROM ps WHERE id = ?")
        .expect("close 后名额释放");
    assert_eq!(
        c.stmt_execute(id, &[MyParam::I64(1)]),
        QueryResult::Rows(vec![vec![Some("10".into())]]),
        "注册表仍可用"
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
