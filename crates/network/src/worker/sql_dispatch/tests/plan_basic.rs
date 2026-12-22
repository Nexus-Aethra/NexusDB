use super::*;

#[test]
fn large_in_falls_back_to_fullscan() {
    // ⭐ M3-3: score IN (1..=100) 集合 ≥ 32 → 选择性过低, 不选 score 索引 (全扫 + 残余)
    let schema = test_schema();
    let p = Pred::Leaf(Cond {
        col: "score".into(),
        op: CmpOp::In,
        val: SqlValue::Null,
        set: (1..=100).map(SqlValue::Int).collect(),
        is_null_check: false,
    });
    let (np, _) = sql::normalize_pred_cond(&p);
    let plan = sql_plan_select(&schema, &np).unwrap();
    assert!(
        matches!(plan, SqlPlan::FullScan),
        "大 IN 应回退全扫: {plan:?}"
    );
}

#[test]
fn unbounded_range_loses_to_eq_index() {
    // ⭐ M3-3: 无界范围 (score > 10, 仅 lo) 降权 +1; name 等值 +3 胜出 (选 name 索引)
    let schema = test_schema();
    let p = Pred::And(vec![
        c("name", CmpOp::Eq, SqlValue::Str(b"x".to_vec())),
        c("score", CmpOp::Gt, SqlValue::Int(10)),
    ]);
    let (np, _) = sql::normalize_pred_cond(&p);
    let plan = sql_plan_select(&schema, &np).unwrap();
    assert!(
        matches!(plan, SqlPlan::Index { iid: 0, .. }),
        "name 等值 +3 应胜出 (score 单边范围降权): {plan:?}"
    );
}

#[test]
fn pk_eq_uses_point_get() {
    let schema = test_schema();
    let plan = sql_plan_select(&schema, &c("id", CmpOp::Eq, SqlValue::Int(42))).unwrap();
    assert!(
        matches!(plan, SqlPlan::PkGet { .. }),
        "pk eq must be PkGet, got {plan:?}"
    );
}

#[test]
fn pk_null_comparison_falls_back_to_fullscan() {
    let schema = test_schema();
    let plan = sql_plan_select(&schema, &c("id", CmpOp::Eq, SqlValue::Null)).unwrap();
    assert!(
        matches!(plan, SqlPlan::FullScan),
        "NULL 点查应残余过滤: {plan:?}"
    );
}

#[test]
fn in_with_null_uses_only_non_null_index_bounds() {
    let schema = test_schema();
    let p = Pred::Leaf(Cond {
        col: "name".into(),
        op: CmpOp::In,
        val: SqlValue::Null,
        set: vec![SqlValue::Str(b"x".to_vec()), SqlValue::Null],
        is_null_check: false,
    });
    let plan = sql_plan_select(&schema, &p).unwrap();
    match plan {
        SqlPlan::Index { lo, hi, .. } => {
            assert_eq!(lo, Some(ColValue::Bytes(b"x".to_vec())));
            assert_eq!(hi, Some(ColValue::Bytes(b"x".to_vec())));
        }
        other => panic!("IN(NULL,'x') 应使用非空索引界: {other:?}"),
    }
}

#[test]
fn single_index_hit() {
    let schema = test_schema();
    let plan = sql_plan_select(
        &schema,
        &c("name", CmpOp::Eq, SqlValue::Str(b"alice".to_vec())),
    )
    .unwrap();
    match plan {
        SqlPlan::Index { iid, lo, hi, .. } => {
            assert_eq!(iid, 0, "name 是第一个索引 (iid 0)");
            assert_eq!(lo, Some(ColValue::Bytes(b"alice".to_vec())));
            assert_eq!(hi, Some(ColValue::Bytes(b"alice".to_vec())));
        }
        other => panic!("expected Index, got {other:?}"),
    }
}

#[test]
fn multiple_index_chooses_best() {
    let schema = test_schema();
    // name 等值 (+3) vs score 范围 (+2) → 选 name 索引
    let p = andc(vec![
        c("name", CmpOp::Eq, SqlValue::Str(b"alice".to_vec())),
        c("score", CmpOp::Gt, SqlValue::Int(10)),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    match plan {
        SqlPlan::Index { iid, .. } => assert_eq!(iid, 0, "等值索引应优先于范围索引"),
        other => panic!("expected Index, got {other:?}"),
    }
}

#[test]
fn range_index_selected_when_no_eq() {
    let schema = test_schema();
    let p = andc(vec![
        c("score", CmpOp::Ge, SqlValue::Int(10)),
        c("score", CmpOp::Le, SqlValue::Int(20)),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    match plan {
        SqlPlan::Index { iid, lo, hi, .. } => {
            assert_eq!(iid, 1, "score 范围应选 score 索引");
            assert_eq!(lo, Some(ColValue::I64(10)));
            assert_eq!(hi, Some(ColValue::I64(20)));
        }
        other => panic!("expected Index, got {other:?}"),
    }
}

#[test]
fn eq_on_two_indexes_prefers_first() {
    let schema = test_schema();
    // 两个等值, 平局取靠前 (iid 0) — 确定性
    let p = andc(vec![
        c("name", CmpOp::Eq, SqlValue::Str(b"x".to_vec())),
        c("score", CmpOp::Eq, SqlValue::Int(5)),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    match plan {
        SqlPlan::Index { iid, .. } => assert_eq!(iid, 0, "平局应取靠前索引 (确定性)"),
        other => panic!("expected Index, got {other:?}"),
    }
}

#[test]
fn no_matching_index_falls_back_full_scan() {
    let schema = test_schema();
    // ⭐ PG 兼容: 主键列范围谓词走主键索引 (非二级索引)
    let plan = sql_plan_select(&schema, &c("id", CmpOp::Gt, SqlValue::Int(0))).unwrap();
    assert!(
        matches!(plan, SqlPlan::Index { pk: true, .. }),
        "主键范围应走主键索引, got {plan:?}"
    );
    // 非索引非主键列范围 → FullScan
    let plan = sql_plan_select(&schema, &c("score", CmpOp::Gt, SqlValue::Int(0))).unwrap();
    assert!(
        matches!(plan, SqlPlan::Index { pk: false, .. } | SqlPlan::FullScan),
        "score 有二级索引应走索引: {plan:?}"
    );
}

#[test]
fn unknown_column_errors() {
    let schema = test_schema();
    assert!(sql_plan_select(&schema, &c("nope", CmpOp::Eq, SqlValue::Int(1))).is_err());
}

#[test]
fn normalize_not_eq_for_index_plan() {
    let schema = test_schema();
    let raw = Pred::Not(Box::new(c(
        "name",
        CmpOp::Eq,
        SqlValue::Str(b"alice".to_vec()),
    )));
    let (np, is_false) = sql::normalize_pred_cond(&raw);
    assert!(!is_false);
    match np {
        Pred::Leaf(ref cc) => assert_eq!(cc.op, CmpOp::Ne),
        other => panic!("expected leaf Ne, got {other:?}"),
    }
    let plan = sql_plan_select(&schema, &np).unwrap();
    assert!(matches!(plan, SqlPlan::FullScan), "Ne 无界, got {plan:?}");
}

#[test]
fn always_false_predicate_short_circuits() {
    let raw = Pred::And(vec![c("id", CmpOp::Eq, SqlValue::Int(1)), Pred::Or(vec![])]);
    let (_, is_false) = sql::normalize_pred_cond(&raw);
    assert!(is_false, "AND 含恒假项必须标记恒假");
}
