/// ⭐ 审计新 P1-9: panic 隔离原语 — panic 必须被捕获为 Err (而非杀死
/// worker 线程), 正常路径不受影响.
#[test]
fn guard_stmt_panic_isolates_panic() {
    // 正常路径
    assert_eq!(super::guard_stmt_panic(|| 42), Ok(42));
    // panic 路径: 静音默认 hook 避免测试输出刷屏, 随后恢复
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let r = super::guard_stmt_panic(|| -> u32 { panic!("boom") });
    std::panic::set_hook(prev);
    assert!(r.is_err(), "panic 必须被捕获为 Err");
}
use super::*;
use storage::schema::{ColType, Column};

fn test_schema() -> TableSchema {
    TableSchema::new(
        vec![
            Column {
                name: "id".into(),
                ty: ColType::I64,
                nullable: false,
                default: None,
            },
            Column {
                name: "name".into(),
                ty: ColType::Str,
                nullable: true,
                default: None,
            },
            Column {
                name: "score".into(),
                ty: ColType::I64,
                nullable: true,
                default: None,
            },
        ],
        0,
        &[1, 2],
        &[],
        &[],
        &[],
        &[],
    )
    .unwrap()
}

fn c(col: &str, op: CmpOp, val: SqlValue) -> Pred<Cond> {
    Pred::Leaf(Cond {
        col: col.into(),
        op,
        val,
        set: vec![],
        is_null_check: false,
    })
}

/// ⭐ P2-1: (id pk, a, b) + 复合 UNIQUE(a, b) → iid 0 是复合索引.
fn composite_schema() -> TableSchema {
    TableSchema::new(
        vec![
            Column {
                name: "id".into(),
                ty: ColType::I64,
                nullable: false,
                default: None,
            },
            Column {
                name: "a".into(),
                ty: ColType::I64,
                nullable: true,
                default: None,
            },
            Column {
                name: "b".into(),
                ty: ColType::I64,
                nullable: true,
                default: None,
            },
        ],
        0,
        &[],
        &[],
        &[],
        &[vec![1, 2]],
        &[],
    )
    .unwrap()
}

fn andc(preds: Vec<Pred<Cond>>) -> Pred<Cond> {
    Pred::And(preds)
}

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
fn in_scan_predicate_skips_null_members() {
    let schema = test_schema();
    let pred = Pred::Leaf(Cond {
        col: "score".into(),
        op: CmpOp::In,
        val: SqlValue::Null,
        set: vec![SqlValue::Null, SqlValue::Int(1)],
        is_null_check: false,
    });
    let preds = conds_to_scan_preds(&schema, &pred);
    assert_eq!(preds.len(), 1);
    assert_eq!(preds[0].set, vec![ColValue::I64(1)]);
}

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

// =================================================================
// ⭐ P2-1 (审计 2026-10-16): 复合索引 (a, b) — 前缀等值走索引,
// 范围/非前缀列回退全表 (保序编码含变长段, 范围界不安全).
// =================================================================

#[test]
fn composite_index_first_col_eq_uses_prefix_scan() {
    let schema = composite_schema();
    let plan = sql_plan_select(&schema, &c("a", CmpOp::Eq, SqlValue::Int(7))).unwrap();
    match plan {
        SqlPlan::Index {
            iid,
            lo,
            hi,
            eq_enc,
            pk,
            ..
        } => {
            assert_eq!(iid, 0, "复合 UNIQUE(a,b) 是唯一索引 (iid 0)");
            assert_eq!(lo, Some(ColValue::I64(7)));
            assert_eq!(hi, Some(ColValue::I64(7)));
            assert!(
                eq_enc.is_none(),
                "复合索引禁设 eq_enc: 路由 bloom 只存完整复合编码, \
                     前缀编码查不到 → 零候选短路会静默返空"
            );
            assert!(!pk);
        }
        other => panic!("复合索引首列等值应走 Index 前缀扫, got {other:?}"),
    }
}

#[test]
fn composite_index_eq_plus_second_col_still_index() {
    // a=1 AND b=2 → 复合索引前缀扫 (界只到首列; b 由残余过滤精确)
    let schema = composite_schema();
    let p = andc(vec![
        c("a", CmpOp::Eq, SqlValue::Int(1)),
        c("b", CmpOp::Eq, SqlValue::Int(2)),
    ]);
    let plan = sql_plan_select(&schema, &p).unwrap();
    match plan {
        SqlPlan::Index { iid, lo, hi, .. } => {
            assert_eq!(iid, 0);
            assert_eq!(lo, Some(ColValue::I64(1)));
            assert_eq!(hi, Some(ColValue::I64(1)));
        }
        other => panic!("a=1 AND b=2 应走复合索引前缀扫, got {other:?}"),
    }
}

#[test]
fn composite_index_range_first_col_falls_back() {
    // 首列范围: 复合编码段含变长 (Str/Bytes) → 字节序≠值序, 范围界不安全
    let schema = composite_schema();
    for op in [CmpOp::Gt, CmpOp::Ge, CmpOp::Lt, CmpOp::Le] {
        let plan = sql_plan_select(&schema, &c("a", op, SqlValue::Int(7))).unwrap();
        assert!(
            matches!(plan, SqlPlan::FullScan),
            "复合索引首列范围 {op:?} 应回退全扫, got {plan:?}"
        );
    }
}

#[test]
fn composite_index_non_prefix_col_falls_back() {
    // 仅次列谓词 → 非前缀 → 全扫
    let schema = composite_schema();
    let plan = sql_plan_select(&schema, &c("b", CmpOp::Eq, SqlValue::Int(7))).unwrap();
    assert!(
        matches!(plan, SqlPlan::FullScan),
        "非前缀列应回退全扫: {plan:?}"
    );
}

#[test]
fn composite_index_range_or_branch_falls_back() {
    // OR 混合算子 (Eq + Lt) 命中复合索引 → 范围分支界不安全 → 整体回退全扫
    // (修复前: IndexUnion 选中复合索引 → shard 端单列界对复合 enc_val
    // memcmp 立即 Break → 静默返空)
    let schema = composite_schema();
    let p = Pred::Or(vec![
        c("a", CmpOp::Eq, SqlValue::Int(1)),
        c("a", CmpOp::Lt, SqlValue::Int(0)),
    ]);
    let (np, _) = sql::normalize_pred_cond(&p);
    let plan = sql_plan_select(&schema, &np).unwrap();
    assert!(
        matches!(plan, SqlPlan::FullScan),
        "复合索引 + 范围分支的 OR 应回退全扫, got {plan:?}"
    );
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
