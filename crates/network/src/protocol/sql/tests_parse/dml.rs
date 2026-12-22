// SQL 解析器测试: SELECT / INSERT / 投影 / 完整性.
use super::super::*;

#[test]
fn compat_scalar_select_and_dollar_quote() {
    // 无 FROM 标量函数投影
    let s = parse(b"SELECT NOW()").unwrap();
    assert!(matches!(s, SqlStmt::ScalarSelect { .. }), "{s:?}");
    // dollar-quote 函数体 (CREATE OR REPLACE FUNCTION)
    let s = parse(
            b"CREATE OR REPLACE FUNCTION f() RETURNS TRIGGER AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql",
        )
        .unwrap();
    assert!(matches!(s, SqlStmt::DdlStub), "{s:?}");
    // $n 参数占位符不受 dollar-quote 影响 (prepared 路径)
    let (s, n) = parse_prepared(b"SELECT id FROM t WHERE id = $1").unwrap();
    assert!(matches!(s, SqlStmt::Select { .. }) && n == 1, "{s:?}");
}

#[test]
fn compat_jsonb_projection() {
    // SELECT j->'a' / j->>'a' 投影表达式
    let s = parse(b"SELECT j->'a' FROM t").unwrap();
    let SqlStmt::Select { items, .. } = s else {
        panic!("expected Select")
    };
    assert!(matches!(
        &items[0],
        SelectItem::Expr {
            expr: ScalarExpr::JsonGet { as_text: false, .. },
            ..
        }
    ));
    let s = parse(b"SELECT j->>'a' FROM t").unwrap();
    let SqlStmt::Select { items, .. } = s else {
        panic!("expected Select")
    };
    assert!(matches!(
        &items[0],
        SelectItem::Expr {
            expr: ScalarExpr::JsonGet { as_text: true, .. },
            ..
        }
    ));
    // 链式 j->'a'->>'b'
    let s = parse(b"SELECT j->'a'->>'b' FROM t").unwrap();
    let SqlStmt::Select { items, .. } = s else {
        panic!("expected Select")
    };
    assert!(matches!(
        &items[0],
        SelectItem::Expr {
            expr: ScalarExpr::JsonGet { as_text: true, .. },
            ..
        }
    ));
    // JSONB 存在操作符 j ? 'a' — 操作符位置 ? (非占位符)
    let s = parse(b"SELECT * FROM t WHERE j ? 'a'").unwrap();
    let SqlStmt::Select { conds, .. } = s else {
        panic!("expected Select")
    };
    assert!(matches!(
        conds,
        Pred::Leaf(Cond { op: CmpOp::JsonExists, val: SqlValue::Str(ref k), .. }) if k == b"a"
    ));
    // prepared: 操作符 ? 不占位 (0 param); 值位置 ? 仍占位 (1 param)
    let (s, n) = parse_prepared(b"SELECT * FROM t WHERE j ? 'a'").unwrap();
    assert!(matches!(s, SqlStmt::Select { .. }) && n == 0, "n={n}");
    let (_, n) = parse_prepared(b"SELECT * FROM t WHERE id = ?").unwrap();
    assert_eq!(n, 1);
}

#[test]
fn compat_split_sql_statements() {
    let parts =
        split_sql_statements("CREATE TABLE t (a INT); SELECT ';' AS x; -- 注释; 分号\nSELECT 2;");
    assert_eq!(parts.len(), 3, "{parts:?}");

    // dollar-quote 内分号不分割
    let parts = split_sql_statements(
        "CREATE FUNCTION f() RETURNS TRIGGER AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql; SELECT 1;",
    );
    assert_eq!(parts.len(), 2, "{parts:?}");

    // 双引号内分号
    let parts = split_sql_statements("SELECT \"a;b\" FROM t; SELECT 1");
    assert_eq!(parts.len(), 2, "{parts:?}");
}

#[test]
fn insert_roundtrip() {
    // 大小写不敏感 + 引号转义 + 负数/浮点/NULL
    let s = parse(b"insert into t (id, name, score) values (-5, 'it''s ok', NULL)").unwrap();
    let SqlStmt::Insert { table, cols, rows } = s else {
        panic!()
    };
    assert_eq!(table, "t");
    assert_eq!(cols, vec!["id", "name", "score"]);
    assert_eq!(
        rows,
        vec![vec![
            SqlValue::Int(-5),
            SqlValue::Str(b"it's ok".to_vec()),
            SqlValue::Null,
        ]]
    );
    // 无列清单
    let s = parse(b"INSERT INTO t VALUES (1, 2.5)").unwrap();
    let SqlStmt::Insert { cols, rows, .. } = s else {
        panic!()
    };
    assert!(cols.is_empty());
    assert_eq!(rows, vec![vec![SqlValue::Int(1), SqlValue::Float(2.5)]]);
    // ⭐ S1: 多行 VALUES
    let s = parse(b"INSERT INTO t (a) VALUES (1), (2), (3)").unwrap();
    let SqlStmt::Insert { rows, .. } = s else {
        panic!()
    };
    assert_eq!(rows.len(), 3);
    assert!(
        parse(b"INSERT INTO t VALUES (1), (2, 3)")
            .unwrap_err()
            .contains("inconsistent")
    );
    // 列数不符
    assert!(parse(b"INSERT INTO t (a) VALUES (1, 2)").is_err());
}

#[test]
fn select_roundtrip() {
    let s = parse(b"SELECT * FROM t WHERE a = 1 AND b >= 2.5 AND c < 'x' LIMIT 10").unwrap();
    let SqlStmt::Select {
        table,
        items,
        conds,
        limit,
        order,
        offset,
        group_by,
        having,
        ..
    } = s
    else {
        panic!()
    };
    assert!(order.is_empty() && offset.is_none() && group_by.is_empty() && having.is_true());
    assert_eq!(table, "t");
    assert!(items.is_empty(), "* = 全列");
    assert_eq!(limit, Some(10));
    let cj = conds.as_conjuncts().unwrap();
    assert_eq!(cj.len(), 3);
    assert_eq!(
        cj[0],
        &Cond {
            col: "a".into(),
            op: CmpOp::Eq,
            val: SqlValue::Int(1),
            set: vec![],
            is_null_check: false,
        }
    );
    assert_eq!(cj[1].op, CmpOp::Ge);
    assert_eq!(
        cj[2],
        &Cond {
            col: "c".into(),
            op: CmpOp::Lt,
            val: SqlValue::Str(b"x".to_vec()),
            set: vec![],
            is_null_check: false,
        }
    );
    // 无 WHERE / 无 LIMIT
    let s = parse(b"SELECT * FROM t").unwrap();
    let SqlStmt::Select { conds, limit, .. } = s else {
        panic!()
    };
    assert!(conds.is_true());
    assert_eq!(limit, None);
}

#[test]
fn select_errors() {
    // ⭐ O1: 投影列
    let s = parse(b"SELECT a, b FROM t WHERE a = 1").unwrap();
    let SqlStmt::Select { items, .. } = s else {
        panic!()
    };
    assert_eq!(
        items,
        vec![
            SelectItem::Col {
                name: "a".into(),
                alias: None
            },
            SelectItem::Col {
                name: "b".into(),
                alias: None
            }
        ]
    );
    // ⭐ S2: 新算子/子句
    let s = parse(b"SELECT COUNT(*) FROM t WHERE a IN (1, 2, 3)").unwrap();
    let SqlStmt::Select { items, conds, .. } = s else {
        panic!()
    };
    assert_eq!(
        items,
        vec![SelectItem::Agg {
            func: AggFn::Count,
            arg: None,
            distinct: false,
            alias: None
        }]
    );
    let cj = conds.as_conjuncts().unwrap();
    assert_eq!(cj[0].op, CmpOp::In);
    assert_eq!(cj[0].set.len(), 3);
    let s = parse(b"SELECT * FROM t WHERE a BETWEEN 1 AND 5 AND b != 'x'").unwrap();
    let SqlStmt::Select { conds, .. } = s else {
        panic!()
    };
    let cj = conds.as_conjuncts().unwrap();
    assert_eq!(cj.len(), 3, "BETWEEN desugar 成 Ge+Le");
    assert_eq!(cj[0].op, CmpOp::Ge);
    assert_eq!(cj[1].op, CmpOp::Le);
    assert_eq!(cj[2].op, CmpOp::Ne);
    let s =
        parse(b"SELECT * FROM t WHERE c LIKE 'ab%' ORDER BY a DESC, b LIMIT 3 OFFSET 6").unwrap();
    let SqlStmt::Select {
        conds,
        order,
        limit,
        offset,
        ..
    } = s
    else {
        panic!()
    };
    let cj = conds.as_conjuncts().unwrap();
    assert_eq!(cj.len(), 2, "LIKE 前缀 desugar 成 Ge+Lt");
    assert_eq!(cj[0].val, SqlValue::Str(b"ab".to_vec()));
    assert_eq!(cj[1].val, SqlValue::Str(b"ac".to_vec()));
    assert_eq!(order, vec![("a".into(), true), ("b".into(), false)]);
    assert_eq!((limit, offset), (Some(3), Some(6)));
    assert!(
        parse(b"SELECT * FROM t WHERE c LIKE '%ab'").is_err(),
        "仅前缀模式"
    );
    assert!(parse(b"SELECT * FROM t WHERE a IN ()").is_err());
    // ⭐ S1: DML 解析
    let s = parse(b"DELETE FROM t WHERE a = 1").unwrap();
    assert!(matches!(s, SqlStmt::Delete { .. }));
    let s = parse(b"UPDATE t SET a = 1, b = 'x' WHERE c > 2").unwrap();
    let SqlStmt::Update { sets, conds, .. } = s else {
        panic!()
    };
    assert_eq!(sets.len(), 2);
    assert_eq!(conds.as_conjuncts().unwrap().len(), 1);
    assert_eq!(
        parse(b"DROP TABLE t").unwrap(),
        SqlStmt::DropTable { table: "t".into() }
    );
    let SqlStmt::Select { conds, .. } = parse(b"SELECT * FROM t WHERE a = NULL").unwrap() else {
        panic!()
    };
    let conjuncts = conds.as_conjuncts().unwrap();
    let cond = &conjuncts[0];
    assert_eq!(cond.val, SqlValue::Null);
    assert!(!cond.is_null_check);
    let SqlStmt::Select { conds, .. } = parse(b"SELECT * FROM t WHERE a IS NULL").unwrap() else {
        panic!()
    };
    assert!(conds.as_conjuncts().unwrap()[0].is_null_check);
    assert!(parse(b"SELECT * FROM t WHERE a ! 1").is_err());
    assert!(parse(b"SELECT * FROM t LIMIT x").is_err());
    assert!(
        parse(b"SELECT * FROM t garbage")
            .unwrap_err()
            .contains("trailing")
    );
    assert!(parse(b"SELECT * FROM t WHERE name = 'unterminated").is_err());
}
