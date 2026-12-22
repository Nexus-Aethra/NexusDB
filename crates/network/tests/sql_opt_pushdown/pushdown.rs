use super::*;

/// 全列投影 SELECT * + 非索引列谓词: ScanFiltered 下推谓词, 返回列完整,
/// 不可下推谓词 (IS NULL / DECIMAL) 由 worker 残余过滤, LIMIT/OFFSET 语义不变.
#[test]
fn mysql_star_predicate_pushdown_full_columns() {
    let (server, mgr) = start_sql_server();
    let mut c = MyConn::handshake_login(&server, "");
    assert_eq!(
        c.query("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score INT)"),
        QueryResult::Ok { affected: 0 }
    );
    for stmt in [
        "INSERT INTO t VALUES (1, 'a', 10)",
        "INSERT INTO t VALUES (2, 'b', 5)",
        "INSERT INTO t VALUES (3, 'c', 20)",
        "INSERT INTO t VALUES (4, NULL, NULL)",
    ] {
        assert_eq!(c.query(stmt), QueryResult::Ok { affected: 1 });
    }
    // 非索引列谓词 + SELECT *: 结果正确且返回全部 3 列
    assert_eq!(
        c.query("SELECT * FROM t WHERE score > 5"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("a".into()), Some("10".into())],
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
        ])
    );
    assert_eq!(
        c.query("SELECT * FROM t WHERE name = 'b'"),
        QueryResult::Rows(vec![vec![
            Some("2".into()),
            Some("b".into()),
            Some("5".into())
        ]])
    );
    // IS NULL 不可下推 (shard 跳过), worker 残余过滤 + 全列重建
    assert_eq!(
        c.query("SELECT * FROM t WHERE name IS NULL"),
        QueryResult::Rows(vec![vec![Some("4".into()), None, None]])
    );
    // WHERE 非恒真 → shard limit 不下推, worker 过滤后 early_cut 生效
    assert_eq!(
        c.query("SELECT * FROM t WHERE score > 5 LIMIT 1"),
        QueryResult::Rows(vec![vec![
            Some("1".into()),
            Some("a".into()),
            Some("10".into())
        ]])
    );
    // 无 WHERE → shard limit 可下推; 全局 pk 序 + OFFSET/LIMIT 仍正确
    assert_eq!(
        c.query("SELECT * FROM t LIMIT 2 OFFSET 1"),
        QueryResult::Rows(vec![
            vec![Some("2".into()), Some("b".into()), Some("5".into())],
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
        ])
    );
    // 无 WHERE 全表 SELECT *: 全列直通仍返回完整行 (含 NULL)
    assert_eq!(
        c.query("SELECT * FROM t"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("a".into()), Some("10".into())],
            vec![Some("2".into()), Some("b".into()), Some("5".into())],
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
            vec![Some("4".into()), None, None],
        ])
    );
    // 全列但列序打乱 (down_proj 长度 == schema 列数但非 identity): 重建后按投影序输出
    assert_eq!(
        c.query("SELECT score, name, id FROM t WHERE score > 5"),
        QueryResult::Rows(vec![
            vec![Some("10".into()), Some("a".into()), Some("1".into())],
            vec![Some("20".into()), Some("c".into()), Some("3".into())],
        ])
    );
    // 子集投影 (down_proj 长度 < schema 列数): 未下推列填 NULL, 过滤/投影列仍完整
    assert_eq!(
        c.query("SELECT id FROM t WHERE name = 'b'"),
        QueryResult::Rows(vec![vec![Some("2".into())]])
    );
    // IN 可下推: 全列结果完整
    assert_eq!(
        c.query("SELECT * FROM t WHERE name IN ('a', 'c')"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("a".into()), Some("10".into())],
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
        ])
    );
    // WHERE 非恒真 → 非零 OFFSET 在 worker 过滤后生效
    assert_eq!(
        c.query("SELECT * FROM t WHERE score > 5 LIMIT 1 OFFSET 1"),
        QueryResult::Rows(vec![vec![
            Some("3".into()),
            Some("c".into()),
            Some("20".into())
        ]])
    );
    // 有 ORDER BY → 不走 ScanFiltered 下推, 结果仍正确
    assert_eq!(
        c.query("SELECT * FROM t WHERE score > 5 ORDER BY score DESC"),
        QueryResult::Rows(vec![
            vec![Some("3".into()), Some("c".into()), Some("20".into())],
            vec![Some("1".into()), Some("a".into()), Some("10".into())],
        ])
    );
    // COUNT(*) 路径: 全条件残余过滤, 计数准确
    assert_eq!(
        c.query("SELECT COUNT(*) FROM t WHERE score > 5"),
        QueryResult::Rows(vec![vec![Some("2".into())]])
    );

    // DECIMAL 谓词不可下推 (conds_to_scan_preds 跳过) → worker 残余过滤
    c.query("CREATE TABLE d (id INT PRIMARY KEY, bal DECIMAL(10,2))");
    c.query("INSERT INTO d VALUES (1, '100.50')");
    c.query("INSERT INTO d VALUES (2, '99.99')");
    c.query("INSERT INTO d VALUES (3, '12.34')");
    assert_eq!(
        c.query("SELECT * FROM d WHERE bal > 100"),
        QueryResult::Rows(vec![vec![Some("1".into()), Some("100.50".into())]])
    );

    // JSONB '?' 谓词不可下推 (shard 跳过) → worker 残余过滤 + 列重建
    c.query("CREATE TABLE j (id INT PRIMARY KEY, meta JSON, tag TEXT)");
    c.query("INSERT INTO j VALUES (1, '{\"a\":1,\"b\":2}', 'x')");
    c.query("INSERT INTO j VALUES (2, '{\"b\":2}', 'y')");
    c.query("INSERT INTO j VALUES (3, NULL, 'z')");
    assert_eq!(
        c.query("SELECT * FROM j WHERE meta ? 'a'"),
        QueryResult::Rows(vec![vec![
            Some("1".into()),
            Some("{\"a\":1,\"b\":2}".into()),
            Some("x".into()),
        ]])
    );
    // 子集+乱序投影 (id, tag) + JSON 残余: 完整列映射
    assert_eq!(
        c.query("SELECT id, tag FROM j WHERE meta ? 'b'"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("x".into())],
            vec![Some("2".into()), Some("y".into())],
        ])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
