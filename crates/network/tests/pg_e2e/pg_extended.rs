use super::*;

/// ⭐ P3: 扩展查询全流程 — 命名/unnamed 语句, 文本/二进制参数, Describe,
/// Parse 错误 skip-to-Sync, Close.
#[test]
fn pg_extended_query() {
    let (server, mgr) = start_pg_server(None);
    let mut c = PgConn::login(&server, None, false).unwrap();

    assert_eq!(
        c.query("CREATE TABLE ext (id BIGINT PRIMARY KEY, tag TEXT NOT NULL, w DOUBLE PRECISION, INDEX(tag))"),
        PgResult::Complete("OK 0".into())
    );
    // 命名语句 + OID 声明 + 二进制参数 (int8 BE / text)
    c.send_parse("ins", "INSERT INTO ext VALUES ($1, $2, $3)", &[20, 25, 701]);
    c.send_simple(b'S', &[]); // Sync (仅 Parse)
    let (types, _, _, err) = c.drain_until_ready();
    assert!(err.is_none(), "{err:?}");
    assert!(types.contains(&b'1'), "ParseComplete");
    for i in 0..6i64 {
        c.send_bind(
            "ins",
            &[
                (1, Some(i.to_be_bytes().to_vec())),                // binary int8
                (0, Some(format!("t{}", i % 2).into_bytes())),      // text
                (1, Some((i as f64 * 1.5).to_be_bytes().to_vec())), // binary float8
            ],
        );
        c.send_simple(b'E', &[0, 0, 0, 0, 0]); // Execute (unnamed portal, no limit)
        c.send_simple(b'S', &[]);
        let (types, _, tag, err) = c.drain_until_ready();
        assert!(err.is_none(), "insert {i}: {err:?}");
        assert!(types.contains(&b'2'), "BindComplete");
        assert_eq!(tag, "OK 1");
    }
    // unnamed 语句 SELECT (文本参数, 目标列弱类型转换) + Describe(statement)
    c.send_parse(
        "",
        "SELECT id, w FROM ext WHERE tag = $1 ORDER BY id DESC",
        &[],
    );
    c.send_simple(b'D', b"S\0");
    c.send_bind("", &[(0, Some(b"t1".to_vec()))]);
    c.send_simple(b'E', &[0, 0, 0, 0, 0]);
    c.send_simple(b'S', &[]);
    let (types, rows, tag, err) = c.drain_until_ready();
    assert!(err.is_none(), "{err:?}");
    assert!(types.contains(&b't'), "ParameterDescription");
    assert!(types.contains(&b'T'), "RowDescription 随结果流");
    assert_eq!(
        rows.iter()
            .map(|r| r[0].clone().unwrap())
            .collect::<Vec<_>>(),
        vec!["5", "3", "1"]
    );
    assert!(tag.starts_with("SELECT 3"), "{tag}");
    // 文本参数进数值列 (弱类型): WHERE id = '3'
    c.send_parse("", "SELECT tag FROM ext WHERE id = $1", &[]);
    c.send_bind("", &[(0, Some(b"3".to_vec()))]);
    c.send_simple(b'E', &[0, 0, 0, 0, 0]);
    c.send_simple(b'S', &[]);
    let (_, rows, _, err) = c.drain_until_ready();
    assert!(err.is_none());
    assert_eq!(rows, vec![vec![Some("t1".into())]]);
    // Parse 语法错 → skip-to-Sync → ErrorResponse + Ready
    c.send_parse("bad", "SELEKT 1", &[]);
    c.send_bind("bad", &[]);
    c.send_simple(b'S', &[]);
    let (_, _, _, err) = c.drain_until_ready();
    assert_eq!(err.unwrap().0, "42601");
    // Close 命名语句 → CloseComplete; 后续 Bind 报错
    c.send_simple(b'C', b"Sins\0");
    c.send_simple(b'S', &[]);
    let (types, _, _, _) = c.drain_until_ready();
    assert!(types.contains(&b'3'), "CloseComplete");
    c.send_bind("ins", &[(0, None), (0, None), (0, None)]);
    c.send_simple(b'S', &[]);
    let (_, _, _, err) = c.drain_until_ready();
    assert!(err.unwrap().1.contains("unknown statement"));
    // simple query 混用仍正常
    assert_eq!(
        c.query("SELECT COUNT(*) FROM ext"),
        PgResult::Rows(vec!["COUNT(*)".into()], vec![vec![Some("6".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 (2026-10-17): PG 命名语句注册表上限 (同 MySQL COM_STMT_PREPARE).
///
/// 旧实现 `conn.pg_stmts` 无上限 — 单连接可无限 Parse, 注册表无界增长 →
/// worker OOM (worker 单线程, 一个连接的泄漏会拖死同 worker 全部连接).
#[test]
fn pg_named_statement_registry_capped() {
    let limits = KvLimits {
        max_prepared_stmts: 3,
        ..Default::default()
    };
    let (server, mgr) = start_pg_server_with_limits(None, limits);
    let mut c = PgConn::login(&server, None, false).unwrap();
    assert_eq!(
        c.query("CREATE TABLE ps (id BIGINT PRIMARY KEY, v INT)"),
        PgResult::Complete("OK 0".into())
    );
    assert_eq!(
        c.query("INSERT INTO ps VALUES (1, 10)"),
        PgResult::Complete("OK 1".into())
    );

    // 上限内正常注册
    for i in 0..3 {
        c.send_parse(&format!("s{i}"), "SELECT v FROM ps WHERE id = $1", &[20]);
        c.send_simple(b'S', &[]);
        let (types, _, _, err) = c.drain_until_ready();
        assert!(err.is_none(), "{err:?}");
        assert!(types.contains(&b'1'), "ParseComplete");
    }
    // 超限 → ErrorResponse (旧实现无上限, 静默吃内存)
    c.send_parse("s3", "SELECT v FROM ps WHERE id = $1", &[20]);
    c.send_simple(b'S', &[]);
    let (_, _, _, err) = c.drain_until_ready();
    let (code, msg) = err.expect("超过注册表上限必须报错");
    assert!(
        msg.contains("too many prepared statements"),
        "错误信息应说明超限: {msg}"
    );
    assert!(!code.is_empty(), "{code}");

    // 关闭一条命名语句 → 名额释放, 可继续 Parse 且能执行
    c.send_simple(b'C', b"Ss0\0");
    c.send_simple(b'S', &[]);
    let (types, _, _, err) = c.drain_until_ready();
    assert!(err.is_none(), "{err:?}");
    assert!(types.contains(&b'3'), "CloseComplete");
    c.send_parse("s4", "SELECT v FROM ps WHERE id = $1", &[20]);
    c.send_bind("s4", &[(1, Some(1i64.to_be_bytes().to_vec()))]);
    c.send_simple(b'E', &[0, 0, 0, 0, 0]);
    c.send_simple(b'S', &[]);
    let (_, rows, _, err) = c.drain_until_ready();
    assert!(err.is_none(), "{err:?}");
    assert_eq!(rows, vec![vec![Some("10".into())]], "注册表仍可用");

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
