use super::*;

#[test]
fn or_eq_merges_to_in_index_plan() {
    // ⭐ M2c: score=1 OR score=2 → 归一后 score IN (1,2) → 单索引扫描 [1,2] 闭界
    // (取代 FullScan / IndexUnion 双分支, 走 M1 计分的单 Index 计划)
    let schema = test_schema();
    let p = Pred::Or(vec![
        c("score", CmpOp::Eq, SqlValue::Int(1)),
        c("score", CmpOp::Eq, SqlValue::Int(2)),
    ]);
    let (np, _) = sql::normalize_pred_cond(&p);
    let plan = sql_plan_select(&schema, &np).unwrap();
    match plan {
        SqlPlan::Index { iid, lo, hi, .. } => {
            assert_eq!(iid, 1, "score 是第二个索引 (iid 1)");
            assert_eq!(lo, Some(ColValue::I64(1)));
            assert_eq!(hi, Some(ColValue::I64(2)));
        }
        other => panic!("OR→IN 应走单 Index 扫描, got {other:?}"),
    }
}

#[test]
fn or_eq_inside_and_still_plans_index() {
    // ⭐ M2c: (score=1 OR score=2) AND name='x' → And(In, Eq) → 计分选 name 等值索引
    let schema = test_schema();
    let p = Pred::And(vec![
        Pred::Or(vec![
            c("score", CmpOp::Eq, SqlValue::Int(1)),
            c("score", CmpOp::Eq, SqlValue::Int(2)),
        ]),
        c("name", CmpOp::Eq, SqlValue::Str(b"x".to_vec())),
    ]);
    let (np, _) = sql::normalize_pred_cond(&p);
    let plan = sql_plan_select(&schema, &np).unwrap();
    match plan {
        SqlPlan::Index { iid, lo, hi, .. } => {
            assert_eq!(iid, 0, "name 等值 +3 应胜出");
            assert_eq!(lo, Some(ColValue::Bytes(b"x".to_vec())));
            assert_eq!(hi, Some(ColValue::Bytes(b"x".to_vec())));
        }
        other => panic!("含 OR 的 AND 也应走索引, got {other:?}"),
    }
}

#[test]
fn or_same_index_uses_index_union() {
    let schema = test_schema();
    // tag = 'a' OR tag = 'b' → IndexUnion (两个等值分支)
    let p = Pred::Or(vec![
        c("name", CmpOp::Eq, SqlValue::Str(b"a".to_vec())),
        c("name", CmpOp::Eq, SqlValue::Str(b"b".to_vec())),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    match plan {
        SqlPlan::IndexUnion { branches } => {
            assert_eq!(branches.len(), 2, "两个等值分支");
            // 每个分支是同一索引列 (name, 索引 ipos 0)
            assert_eq!(branches[0].0, 0);
            assert_eq!(branches[1].0, 0);
        }
        other => panic!("expected IndexUnion, got {other:?}"),
    }
}

#[test]
fn or_cross_index_falls_back_full_scan() {
    let schema = test_schema();
    // name = 'a' OR score = 5 → 跨索引列 → FullScan (不能并集)
    let p = Pred::Or(vec![
        c("name", CmpOp::Eq, SqlValue::Str(b"a".to_vec())),
        c("score", CmpOp::Eq, SqlValue::Int(5)),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    assert!(
        matches!(plan, SqlPlan::FullScan),
        "跨索引列 OR 应 FullScan, got {plan:?}"
    );
}

#[test]
fn or_with_and_branch_falls_back_full_scan() {
    let schema = test_schema();
    // (name='a') OR (name='b' AND score=1) → 含 AND 分支 → FullScan
    let p = Pred::Or(vec![
        c("name", CmpOp::Eq, SqlValue::Str(b"a".to_vec())),
        Pred::And(vec![
            c("name", CmpOp::Eq, SqlValue::Str(b"b".to_vec())),
            c("score", CmpOp::Eq, SqlValue::Int(1)),
        ]),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    assert!(
        matches!(plan, SqlPlan::FullScan),
        "含 AND 分支应 FullScan, got {plan:?}"
    );
}

#[test]
fn or_on_non_index_col_falls_back_full_scan() {
    let schema = test_schema();
    // score 有索引, 但用未索引的... schema 只有 name/score 索引. 测试 id 上的 OR (pk 非索引)
    let p = Pred::Or(vec![
        c("id", CmpOp::Eq, SqlValue::Int(1)),
        c("id", CmpOp::Eq, SqlValue::Int(2)),
    ]);
    // id 是 pk, 非独立索引列 → 无索引 → FullScan (pk 点查只支持单值)
    let plan = sql_plan_select(&schema, &p).unwrap();
    assert!(
        matches!(plan, SqlPlan::FullScan),
        "pk 上的 OR 应 FullScan, got {plan:?}"
    );
}

#[test]
fn or_overlapping_index_ranges_merge() {
    let schema = test_schema();
    // score > 5 OR score >= 10 → 两个上界无界的范围重叠 → 合并为 [5, +inf)
    let p = Pred::Or(vec![
        c("score", CmpOp::Gt, SqlValue::Int(5)),
        c("score", CmpOp::Ge, SqlValue::Int(10)),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    match plan {
        SqlPlan::IndexUnion { branches } => {
            assert_eq!(branches.len(), 1, "重叠范围应合并为单分支: {branches:?}");
            assert_eq!(branches[0].0, 1, "score 索引 ipos");
            assert_eq!(branches[0].1, Some(ColValue::I64(5)));
            assert_eq!(branches[0].2, None);
        }
        other => panic!("expected IndexUnion, got {other:?}"),
    }
    // score = 3 OR score > 2 → 闭界 [3,3] 与 [2,+inf) 重叠 → [2,+inf)
    let p = Pred::Or(vec![
        c("score", CmpOp::Eq, SqlValue::Int(3)),
        c("score", CmpOp::Gt, SqlValue::Int(2)),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    match plan {
        SqlPlan::IndexUnion { branches } => {
            assert_eq!(branches.len(), 1, "重叠区间应合并: {branches:?}");
            assert_eq!(branches[0].1, Some(ColValue::I64(2)));
            assert_eq!(branches[0].2, None);
        }
        other => panic!("expected IndexUnion, got {other:?}"),
    }
    // 不相交区间保持两分支 (name='a' OR name='b')
    let p = Pred::Or(vec![
        c("name", CmpOp::Eq, SqlValue::Str(b"a".to_vec())),
        c("name", CmpOp::Eq, SqlValue::Str(b"b".to_vec())),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    match plan {
        SqlPlan::IndexUnion { branches } => assert_eq!(branches.len(), 2),
        other => panic!("expected IndexUnion, got {other:?}"),
    }
}

#[test]
fn or_union_bounds_merge_edges() {
    let schema = test_schema();
    // 重复等值分支 → 合并为单点区间
    let p = Pred::Or(vec![
        c("score", CmpOp::Eq, SqlValue::Int(3)),
        c("score", CmpOp::Eq, SqlValue::Int(3)),
    ]);
    match sql_plan_select(&schema, &p).unwrap() {
        SqlPlan::IndexUnion { branches } => {
            assert_eq!(branches.len(), 1, "重复等值应合并: {branches:?}");
            assert_eq!(branches[0].1, Some(ColValue::I64(3)));
            assert_eq!(branches[0].2, Some(ColValue::I64(3)));
        }
        other => panic!("expected IndexUnion, got {other:?}"),
    }
    // 同侧上界包含 → 取较大上界
    let p = Pred::Or(vec![
        c("score", CmpOp::Lt, SqlValue::Int(3)),
        c("score", CmpOp::Le, SqlValue::Int(5)),
    ]);
    match sql_plan_select(&schema, &p).unwrap() {
        SqlPlan::IndexUnion { branches } => {
            assert_eq!(branches.len(), 1, "包含范围应合并: {branches:?}");
            assert_eq!(branches[0].1, None);
            assert_eq!(branches[0].2, Some(ColValue::I64(5)));
        }
        other => panic!("expected IndexUnion, got {other:?}"),
    }
    // IN 区间 [1,3] 与等值 [2,2] 重叠 → 单区间 [1,3]
    let in_leaf = Pred::Leaf(Cond {
        col: "score".into(),
        op: CmpOp::In,
        val: SqlValue::Null,
        set: vec![SqlValue::Int(1), SqlValue::Int(3)],
        is_null_check: false,
    });
    let p = Pred::Or(vec![in_leaf, c("score", CmpOp::Eq, SqlValue::Int(2))]);
    match sql_plan_select(&schema, &p).unwrap() {
        SqlPlan::IndexUnion { branches } => {
            assert_eq!(branches.len(), 1, "IN 与等值重叠应合并: {branches:?}");
            assert_eq!(branches[0].1, Some(ColValue::I64(1)));
            assert_eq!(branches[0].2, Some(ColValue::I64(3)));
        }
        other => panic!("expected IndexUnion, got {other:?}"),
    }
    // 不相交区间不合并 (按下界索引值升序)
    let p = Pred::Or(vec![
        c("score", CmpOp::Eq, SqlValue::Int(1)),
        c("score", CmpOp::Eq, SqlValue::Int(2)),
    ]);
    match sql_plan_select(&schema, &p).unwrap() {
        SqlPlan::IndexUnion { branches } => {
            assert_eq!(branches.len(), 2);
            assert_eq!(branches[0].1, Some(ColValue::I64(1)));
            assert_eq!(branches[1].1, Some(ColValue::I64(2)));
        }
        other => panic!("expected IndexUnion, got {other:?}"),
    }
}
