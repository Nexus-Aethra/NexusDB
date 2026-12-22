use super::*;

/// ⭐ S2: SELECT 扩展 — 全表扫 / ORDER BY / OFFSET / COUNT / IN / BETWEEN / != / LIKE.
#[test]
fn mysql_select_extended() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");

    assert_eq!(
        c.query("CREATE TABLE nums (id INT PRIMARY KEY, grp TEXT NOT NULL, val DOUBLE, note TEXT, INDEX(grp), INDEX(val))"),
        QueryResult::Ok { affected: 0 }
    );
    for i in 0..20 {
        assert_eq!(
            c.query(&format!(
                "INSERT INTO nums VALUES ({i}, 'g{}', {i}.0, 'n{}')",
                i % 4,
                i % 5
            )),
            QueryResult::Ok { affected: 1 }
        );
    }

    // 全表扫: note 无索引 (之前会报错, 现在 fallback)
    assert_eq!(c.ids("SELECT id FROM nums WHERE note = 'n2'").len(), 4);
    // 无 WHERE 全表扫 + LIMIT 下推
    assert_eq!(c.ids("SELECT id FROM nums").len(), 20);
    assert_eq!(c.ids("SELECT id FROM nums LIMIT 5").len(), 5);
    // COUNT(*)
    assert_eq!(
        c.query("SELECT COUNT(*) FROM nums"),
        QueryResult::Rows(vec![vec![Some("20".into())]])
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM nums WHERE grp = 'g1'"),
        QueryResult::Rows(vec![vec![Some("5".into())]])
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM nums WHERE id = 3"),
        QueryResult::Rows(vec![vec![Some("1".into())]])
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM nums WHERE id = 99"),
        QueryResult::Rows(vec![vec![Some("0".into())]])
    );
    // ORDER BY DESC + LIMIT
    assert_eq!(
        c.ids("SELECT id FROM nums ORDER BY val DESC LIMIT 3"),
        vec!["19", "18", "17"]
    );
    // ORDER BY ASC + OFFSET
    assert_eq!(
        c.ids("SELECT id FROM nums ORDER BY val ASC LIMIT 3 OFFSET 5"),
        vec!["5", "6", "7"]
    );
    // ⭐ M2b: 排序消排 + top-k 下推 —
    // ORDER BY 索引列 ASC → 每 shard 取 top-(limit+offset), worker 归并免全量排序.
    assert_eq!(
        c.ids("SELECT id FROM nums WHERE val >= 10 ORDER BY val ASC LIMIT 3"),
        vec!["10", "11", "12"],
        "索引序即排序序, 3 shard 各 top-3 归并后全局 top-3"
    );
    // 带 OFFSET: 每 shard 取 5, 归并后跳过 2 取 3
    assert_eq!(
        c.ids("SELECT id FROM nums WHERE val >= 10 ORDER BY val ASC LIMIT 3 OFFSET 2"),
        vec!["12", "13", "14"],
        "排序消排 + offset 下推"
    );
    // 无 limit 的消排: 免 worker 全量排序但不下推 limit
    assert_eq!(
        c.ids("SELECT id FROM nums WHERE val >= 15 ORDER BY val ASC"),
        vec!["15", "16", "17", "18", "19"],
        "无 LIMIT 排序消排"
    );
    // DESC 不消排 (索引升序): 回退全量排序, 结果仍正确
    assert_eq!(
        c.ids("SELECT id FROM nums WHERE val >= 17 ORDER BY val DESC"),
        vec!["19", "18", "17"],
        "DESC 保持 sql_order_cmp 全量排序"
    );
    // 排序消排 + 残余过滤: 界下推后仍须 worker 过滤 (note 无索引)
    assert_eq!(
        c.ids("SELECT id FROM nums WHERE val >= 10 AND note = 'n2' ORDER BY val ASC"),
        vec!["12", "17"],
        "残余过滤不破坏索引序 (val%5==2 → 12,17)"
    );
    // 排序消排 + 残余过滤 + LIMIT: early_cut 只计过滤通过的行
    assert_eq!(
        c.ids("SELECT id FROM nums WHERE val >= 10 AND note = 'n2' ORDER BY val ASC LIMIT 1"),
        vec!["12"],
        "残余过滤下 top-1 仍正确"
    );
    // pk 排序消排 (FullScan 天然按 pk 序) + top-k 下推
    assert_eq!(
        c.ids("SELECT id FROM nums ORDER BY id ASC LIMIT 4"),
        vec!["0", "1", "2", "3"],
        "FullScan pk 序 = ORDER BY pk"
    );
    // 多列排序: grp asc, val desc
    assert_eq!(
        c.ids("SELECT id FROM nums ORDER BY grp ASC, val DESC LIMIT 2"),
        vec!["16", "12"],
        "g0 组内 val 降序"
    );
    // IN (索引列, [min,max] 界 + 残余精确)
    assert_eq!(
        c.ids("SELECT id FROM nums WHERE grp IN ('g1', 'g3')").len(),
        10
    );
    // BETWEEN (desugar 成闭界)
    assert_eq!(
        c.ids("SELECT id FROM nums WHERE val BETWEEN 5 AND 8").len(),
        4
    );
    // != (残余)
    assert_eq!(
        c.ids("SELECT id FROM nums WHERE grp = 'g1' AND val != 5")
            .len(),
        4
    );
    // LIKE 前缀 (索引列 → 范围; 无索引列 → 全表扫)
    assert_eq!(c.ids("SELECT id FROM nums WHERE grp LIKE 'g%'").len(), 20);
    assert_eq!(c.ids("SELECT id FROM nums WHERE note LIKE 'n1%'").len(), 4);
    assert_eq!(
        c.query("SELECT * FROM nums WHERE note LIKE '%x'")
            .err_code(),
        Some(1105)
    );

    // ⭐ S1+S2 组合: 无 WHERE 的 UPDATE/DELETE (全表扫 phase1)
    assert_eq!(
        c.query("UPDATE nums SET note = 'flat' WHERE val >= 15"),
        QueryResult::Ok { affected: 5 }
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM nums WHERE note = 'flat'"),
        QueryResult::Rows(vec![vec![Some("5".into())]])
    );
    assert_eq!(
        c.query("DELETE FROM nums"),
        QueryResult::Ok { affected: 20 }
    );
    assert_eq!(
        c.query("SELECT COUNT(*) FROM nums"),
        QueryResult::Rows(vec![vec![Some("0".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ P0-2: 投影下推 — 简单 SELECT (无 ORDER/聚合/COUNT) 的 FullScan 广播改 ScanFiltered,
/// shard 只回 proj ∪ WHERE 列 (row_cols), worker 展开回全列过滤/渲染; 结果与全行路径一致.
#[test]
fn mysql_projection_pushdown() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score INT)");
    for (id, name, score) in [("1", "a", 10), ("2", "b", 5), ("3", "c", 20)] {
        c.query(&format!("INSERT INTO t VALUES ({id}, '{name}', {score})"));
    }
    // 无 WHERE 简单投影 (下推, shard 只回 id,name 列)
    assert_eq!(
        c.query("SELECT id, name FROM t"),
        QueryResult::Rows(vec![
            vec![Some("1".into()), Some("a".into())],
            vec![Some("2".into()), Some("b".into())],
            vec![Some("3".into()), Some("c".into())],
        ])
    );
    // WHERE 列追加进下推列集 (row_cols = [id, score])
    assert_eq!(c.ids("SELECT id FROM t WHERE score > 5"), vec!["1", "3"]);
    // OR→IN 合并 (M2c) + 投影下推: name IN ('a','b') 作为 shard preds
    assert_eq!(
        c.ids("SELECT id FROM t WHERE name = 'a' OR name = 'b'"),
        vec!["1", "2"]
    );
    // limit 下推 (无 WHERE → shard_limit = limit+offset)
    assert_eq!(c.ids("SELECT name FROM t LIMIT 2"), vec!["a", "b"]);
    // 全列 SELECT * → row_cols == 全列, 不下推, 结果一致
    match c.query("SELECT * FROM t WHERE score > 5") {
        QueryResult::Rows(rows) => assert_eq!(rows.len(), 2),
        other => panic!("expected rows, got {other:?}"),
    }
    // 有排序 → 不走投影下推路径, 结果仍一致
    assert_eq!(
        c.ids("SELECT id FROM t ORDER BY score"),
        vec!["2", "1", "3"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ P0-1 + P1-11: 常量折叠 (常量比较短路 `1=1`/`1=0`, 右值算术 `id=1+2`)
/// 与 IS NULL 语义 (desugar 为 col=NULL, 走全扫正确过滤; NULL 不入索引).
#[test]
fn mysql_const_fold_and_is_null() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE t (id INT PRIMARY KEY, name TEXT, score INT)");
    for (id, name, score) in [("1", "'a'", 10), ("2", "'b'", 5), ("3", "NULL", 20)] {
        c.query(&format!("INSERT INTO t VALUES ({id}, {name}, {score})"));
    }
    // 常量比较短路: 1=1 恒真 → 全表 (pk 序); 1=0 恒假 → 空
    assert_eq!(c.ids("SELECT id FROM t WHERE 1=1"), vec!["1", "2", "3"]);
    assert_eq!(c.ids("SELECT id FROM t WHERE 1=0"), Vec::<String>::new());
    assert_eq!(c.ids("SELECT id FROM t WHERE 2 > 1"), vec!["1", "2", "3"]);
    // 右值算术折叠: id = 1+2 → id = 3; score > 2*3 → score > 6
    assert_eq!(c.ids("SELECT id FROM t WHERE id = 1+2"), vec!["3"]);
    assert_eq!(c.ids("SELECT id FROM t WHERE score > 2*3"), vec!["1", "3"]);
    // IS NULL / IS NOT NULL (desugar → 全扫过滤; NULL 不入索引走不了索引扫描)
    assert_eq!(c.ids("SELECT id FROM t WHERE name IS NULL"), vec!["3"]);
    assert_eq!(
        c.ids("SELECT id FROM t WHERE name IS NOT NULL"),
        vec!["1", "2"]
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P3 (2026-10-17): 顶层字面量投影 (`SELECT 1`) — 旧实现只允许子查询里
/// 出现字面量投影, 顶层直接语法错 (存活探针/驱动初始化最常用语句之一).
#[test]
fn mysql_top_level_literal_projection() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");

    assert_eq!(
        c.query("SELECT 1"),
        QueryResult::Rows(vec![vec![Some("1".into())]]),
        "SELECT 1 应返回常量单行"
    );
    // 多字面量 + 别名
    let r = c.query("SELECT 1 AS a, 'x' AS b");
    match &r {
        QueryResult::Rows(rows) => {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0].as_deref(), Some("1"));
            assert_eq!(rows[0][1].as_deref(), Some("x"));
        }
        other => panic!("expect rows: {other:?}"),
    }
    // 与 FROM 查询混用不受影响
    c.query("CREATE TABLE lp (id INT PRIMARY KEY, v INT)");
    c.query("INSERT INTO lp VALUES (1, 7)");
    assert_eq!(
        c.query("SELECT v FROM lp WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("7".into())]])
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
