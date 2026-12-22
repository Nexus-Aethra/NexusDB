use super::*;

/// ⭐ 审计 P2 回归 (2026-10-17): AVG(DECIMAL) 必须走定标整数累加.
/// 旧实现转 f64 累加: 0.10/0.20 的均值会渲染成 0.15000000000000002.
#[test]
fn avg_decimal_exact() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE d (id INT PRIMARY KEY, amt DECIMAL(18,2))");
    c.query("INSERT INTO d VALUES (1, '0.10'), (2, '0.20'), (3, '0.30')");
    // (0.10+0.20+0.30)/3 = 0.20 精确值; 输出 scale+6 = 8 位小数
    assert_eq!(
        c.query("SELECT AVG(amt) FROM d"),
        QueryResult::Rows(vec![vec![Some("0.20000000".into())]]),
        "AVG(DECIMAL) 必须精确 (旧实现 f64 浮点误差)"
    );
    // 除不尽场景: (0.10+0.20)/2 = 0.15 → 8 位精度
    c.query("DELETE FROM d WHERE id = 3");
    assert_eq!(
        c.query("SELECT AVG(amt) FROM d"),
        QueryResult::Rows(vec![vec![Some("0.15000000".into())]])
    );
    // SUM(DECIMAL) 既有精确行为不受影响
    assert_eq!(
        c.query("SELECT SUM(amt) FROM d"),
        QueryResult::Rows(vec![vec![Some("0.30".into())]])
    );
    // INT 列 AVG 维持 F64 行为
    c.query("CREATE TABLE i (id INT PRIMARY KEY, v INT)");
    c.query("INSERT INTO i VALUES (1, 10), (2, 20)");
    assert_eq!(
        c.query("SELECT AVG(v) FROM i"),
        QueryResult::Rows(vec![vec![Some("15".into())]])
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 回归 (2026-10-17): UUID 列 IN >64 元素不得恒空集.
/// 旧实现二分路径漏了 UUID 文本→16B coercion: ≤64 元素正确、>64 恒空.
#[test]
fn uuid_in_large_set_matches() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE u (id INT PRIMARY KEY, uid UUID)");
    let target = "550e8400-e29b-41d4-a716-446655440000";
    c.query(&format!(
        "INSERT INTO u VALUES (1, '{target}'), (2, '550e8400-e29b-41d4-a716-446655440001')"
    ));

    // 70 个 UUID 的 IN (含目标) — 走二分路径 (>64)
    let mut uuids: Vec<String> = (0..70)
        .map(|i| format!("{i:08x}-0000-4000-8000-000000000000"))
        .collect();
    uuids[37] = target.to_string();
    let sql = format!(
        "SELECT id FROM u WHERE uid IN ({})",
        uuids
            .iter()
            .map(|u| format!("'{u}'"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    assert_eq!(c.ids(&sql), vec!["1"], ">64 元素 IN 必须命中 (旧实现恒空)");

    // 不含目标的 70 元素 IN → 空
    let miss: Vec<String> = (100..170)
        .map(|i| format!("{i:08x}-0000-4000-8000-000000000000"))
        .collect();
    let sql_miss = format!(
        "SELECT id FROM u WHERE uid IN ({})",
        miss.iter()
            .map(|u| format!("'{u}'"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    assert_eq!(c.ids(&sql_miss), Vec::<String>::new(), "不含目标应为空");

    // ≤64 元素行为不变 (线性路径)
    let small = format!("SELECT id FROM u WHERE uid IN ('{target}')");
    assert_eq!(c.ids(&small), vec!["1"]);
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 回归 (2026-10-17): 恒假谓词短路必须保持**真实投影**的列
/// 定义. 旧实现硬编码单列 ("", I64): `SELECT a, b FROM t WHERE 1=0`
/// 返回 1 列空名结果集, 列数/列名与投影不符 (破坏客户端结果集契约).
#[test]
fn always_false_predicate_keeps_real_projection_shape() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)");
    c.query("INSERT INTO t VALUES (1, 10, 20)");

    // 自定义查询: 捕获列定义帧 (query() 会丢弃列定义, 这里手工解析)
    let mut p = vec![my::COM_QUERY];
    p.extend_from_slice(b"SELECT a, b FROM t WHERE 1 = 0");
    c.stream.write_all(&my::write_packet(0, &p)).unwrap();
    let (_, first) = c.read_frame();
    assert_ne!(first[0], 0xFF, "恒假查询不应报错");
    let ncols = first[0] as usize;
    let mut col_names = Vec::new();
    for _ in 0..ncols {
        let (_, cd) = c.read_frame();
        // 列定义包: 5 个 lenenc 字符串 (catalog/schema/table/org_table/name)
        let mut pos = 0usize;
        for field in 0..5 {
            let len = cd[pos] as usize;
            pos += 1;
            let val = String::from_utf8_lossy(&cd[pos..pos + len]).into_owned();
            pos += len;
            if field == 4 {
                col_names.push(val);
            }
        }
    }
    assert_eq!(
        col_names,
        vec!["a".to_string(), "b".to_string()],
        "恒假结果集必须保持真实投影列 (旧实现返回单列空名 I64)"
    );
    let (_, eof1) = c.read_frame();
    assert_eq!(eof1[0], 0xFE, "列定义后应有 EOF");
    // 空结果集: 行尾 EOF 也要消费掉 (否则残留包会干扰后续 query)
    let (_, eof2) = c.read_frame();
    assert_eq!(eof2[0], 0xFE, "行尾应有 EOF");

    // COUNT(*) 恒假 → 0 行 1 列
    assert_eq!(
        c.query("SELECT COUNT(*) FROM t WHERE 1 = 0"),
        QueryResult::Rows(vec![vec![Some("0".into())]])
    );
    // 对照: 同一投影的真查询仍返回正确数据
    assert_eq!(
        c.query("SELECT a, b FROM t WHERE id = 1"),
        QueryResult::Rows(vec![vec![Some("10".into()), Some("20".into())]])
    );
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 回归 (2026-10-17): 独立 CREATE INDEX 必须显式报错,
/// 不得静默回 OK (客户端以为索引已建, 实际无任何效果).
#[test]
fn create_index_rejected_not_silently_ok() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE t (id INT PRIMARY KEY, a INT)");
    match c.query("CREATE INDEX ta ON t(a)") {
        QueryResult::Err { msg, .. } => {
            assert!(
                msg.contains("CREATE INDEX") && msg.contains("INDEX(col)"),
                "错误信息应指明不支持并指引内联写法: {msg}"
            );
        }
        other => panic!("独立 CREATE INDEX 必须显式报错, 实际 {other:?}"),
    }
    // 内联索引仍然正常 (支持的形式不受影响)
    assert!(matches!(
        c.query("CREATE TABLE t2 (id INT PRIMARY KEY, a INT, INDEX(a))"),
        QueryResult::Ok { .. }
    ));
    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}

/// ⭐ 审计 P2 (2026-10-17): Decimal 索引列上的 OR (→ IndexUnion) 必须回退
/// 全表扫 + 残余过滤, 不得按 ordered-bytes 界直接扫 (与 conds_to_scan_preds
/// 对 Decimal 的处理保持一致).
#[test]
fn mysql_or_on_decimal_indexed_column_stays_correct() {
    let (server, mgr) = start_sql_server(None);
    let mut c = MyConn::handshake_login(&server, "");
    c.query("CREATE TABLE dt (id INT PRIMARY KEY, amt DECIMAL(18,2), INDEX(amt))");
    for (i, amt) in [(1, "1.50"), (2, "2.50"), (3, "9.99"), (4, "0.10")] {
        c.query(&format!("INSERT INTO dt VALUES ({i}, {amt})"));
    }

    // OR 两个 Decimal 等值 (命中 IndexUnion 规划路径)
    assert_eq!(
        c.ids("SELECT id FROM dt WHERE amt = 1.50 OR amt = 9.99 ORDER BY id"),
        vec!["1", "3"],
        "Decimal 列 OR 等值必须返回正确行"
    );
    // OR 混合范围 + 等值
    assert_eq!(
        c.ids("SELECT id FROM dt WHERE amt > 5 OR amt = 0.10 ORDER BY id"),
        vec!["3", "4"],
        "Decimal 列 OR 混合条件必须返回正确行"
    );
    // 无命中
    assert_eq!(
        c.query("SELECT id FROM dt WHERE amt = 7.77 OR amt = 8.88")
            .rows_len(),
        0
    );

    drop(c);
    server.shutdown().unwrap();
    drop(mgr);
}
