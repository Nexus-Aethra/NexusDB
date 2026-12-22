use super::*;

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
