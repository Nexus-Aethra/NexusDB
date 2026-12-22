use super::super::ast::{CmpOp, Cond, JoinCond, Pred, SqlValue};
use super::*;

fn cond(col: &str, op: CmpOp, val: i64) -> Cond {
    Cond {
        col: col.into(),
        op,
        val: SqlValue::Int(val),
        set: vec![],
        is_null_check: false,
    }
}

#[test]
fn not_eq_becomes_ne() {
    let p = Pred::Not(Box::new(Pred::Leaf(cond("a", CmpOp::Eq, 1))));
    let (np, _) = normalize_pred_cond(&p);
    match np {
        Pred::Leaf(c) => assert_eq!(c.op, CmpOp::Ne),
        other => panic!("expected leaf, got {other:?}"),
    }
}

#[test]
fn not_gt_becomes_le() {
    let p = Pred::Not(Box::new(Pred::Leaf(cond("a", CmpOp::Gt, 5))));
    let (np, _) = normalize_pred_cond(&p);
    match np {
        Pred::Leaf(c) => assert_eq!(c.op, CmpOp::Le),
        other => panic!("expected leaf, got {other:?}"),
    }
}

#[test]
fn double_not_eliminated() {
    let p = Pred::Not(Box::new(Pred::Not(Box::new(Pred::Leaf(cond(
        "a",
        CmpOp::Eq,
        1,
    ))))));
    let (np, _) = normalize_pred_cond(&p);
    match np {
        Pred::Leaf(c) => assert_eq!(c.op, CmpOp::Eq),
        other => panic!("expected leaf, got {other:?}"),
    }
}

#[test]
fn and_singleton_unwraps() {
    let p = Pred::And(vec![Pred::Leaf(cond("a", CmpOp::Eq, 1))]);
    let (np, _) = normalize_pred_cond(&p);
    assert!(matches!(np, Pred::Leaf(_)));
}

#[test]
fn and_containing_false_is_false() {
    let p = Pred::And(vec![
        Pred::Leaf(cond("a", CmpOp::Eq, 1)),
        Pred::Or(vec![]), // 恒假
    ]);
    let (np, is_false) = normalize_pred_cond(&p);
    assert!(is_false, "AND containing false must be false");
    let _ = np;
}

#[test]
fn de_morgan_or_under_not() {
    // NOT (a = 1 OR b = 2) → (a <> 1) AND (b <> 2)
    let p = Pred::Not(Box::new(Pred::Or(vec![
        Pred::Leaf(cond("a", CmpOp::Eq, 1)),
        Pred::Leaf(cond("b", CmpOp::Eq, 2)),
    ])));
    let (np, _) = normalize_pred_cond(&p);
    match np {
        Pred::And(children) => {
            assert_eq!(children.len(), 2);
            assert!(
                children
                    .iter()
                    .all(|c| matches!(c, Pred::Leaf(cc) if cc.op == CmpOp::Ne))
            );
        }
        other => panic!("expected And after de morgan, got {other:?}"),
    }
}

#[test]
fn normalize_is_idempotent() {
    let p = Pred::And(vec![
        Pred::Not(Box::new(Pred::Not(Box::new(Pred::Leaf(cond(
            "a",
            CmpOp::Eq,
            1,
        )))))),
        Pred::Leaf(cond("b", CmpOp::Gt, 2)),
    ]);
    let (np1, _) = normalize_pred_cond(&p);
    let (np2, _) = normalize_pred_cond(&np1);
    assert_eq!(np1, np2, "normalize must be idempotent");
}

// ===== ⭐ M2c: 同列等值 OR → IN 合并 =====

fn eq(col: &str, val: i64) -> Pred<Cond> {
    Pred::Leaf(cond(col, CmpOp::Eq, val))
}

#[test]
fn or_eq_in_merges_and_dedups() {
    let p = Pred::Or(vec![eq("a", 1), eq("a", 2), eq("a", 1)]);
    let (np, _) = normalize_pred_cond(&p);
    match np {
        Pred::Leaf(c) => {
            assert_eq!(c.op, CmpOp::In, "OR(Eq) → IN");
            assert_eq!(c.set.len(), 2, "重复值去重: {c:?}");
            assert_eq!(c.set[0], SqlValue::Int(1));
            assert_eq!(c.set[1], SqlValue::Int(2));
        }
        other => panic!("expected In leaf, got {other:?}"),
    }
}

#[test]
fn or_eq_in_keeps_is_null_check_separate() {
    let null_check = Cond {
        col: "a".into(),
        op: CmpOp::Eq,
        val: SqlValue::Null,
        set: vec![],
        is_null_check: true,
    };
    let p = Pred::Or(vec![Pred::Leaf(null_check), eq("a", 1)]);
    let (np, _) = normalize_pred_cond(&p);
    assert!(matches!(np, Pred::Or(_)), "IS NULL 不得并入 IN: {np:?}");
}

#[test]
fn or_eq_in_join_keeps_table_qualifiers_separate() {
    let left = JoinCond {
        col: super::super::ast::QualCol::parse("a.x"),
        op: CmpOp::Eq,
        val: SqlValue::Int(1),
        set: vec![],
        is_null_check: false,
    };
    let right = JoinCond {
        col: super::super::ast::QualCol::parse("b.x"),
        op: CmpOp::Eq,
        val: SqlValue::Int(2),
        set: vec![],
        is_null_check: false,
    };
    let p = Pred::Or(vec![Pred::Leaf(left), Pred::Leaf(right)]);
    let merged = or_eq_to_in(&p);
    assert!(
        matches!(merged, Pred::Or(_)),
        "跨表同名列不得合并: {merged:?}"
    );
}

#[test]
fn or_eq_in_cross_col_keeps_or() {
    let p = Pred::Or(vec![eq("a", 1), eq("b", 2)]);
    let (np, _) = normalize_pred_cond(&p);
    assert!(matches!(np, Pred::Or(_)), "跨列 OR 不合并: {np:?}");
}

#[test]
fn or_eq_in_mixed_op_keeps_or() {
    let p = Pred::Or(vec![eq("a", 1), Pred::Leaf(cond("a", CmpOp::Gt, 5))]);
    let (np, _) = normalize_pred_cond(&p);
    assert!(matches!(np, Pred::Or(_)), "混合算子 OR 不合并: {np:?}");
}

#[test]
fn or_eq_in_inside_and_merges() {
    // (a=1 OR a=2) AND b>15 → a IN (1,2) AND b>15
    let p = Pred::And(vec![
        Pred::Or(vec![eq("a", 1), eq("a", 2)]),
        Pred::Leaf(cond("b", CmpOp::Gt, 15)),
    ]);
    let (np, _) = normalize_pred_cond(&p);
    match np {
        Pred::And(children) => {
            assert_eq!(children.len(), 2);
            assert!(
                children
                    .iter()
                    .any(|c| matches!(c, Pred::Leaf(cc) if cc.op == CmpOp::In))
            );
        }
        other => panic!("expected And, got {other:?}"),
    }
}

#[test]
fn or_eq_in_mixed_structure_keeps_or() {
    // a=1 OR (a=2 AND b=3): AND 分支不能并入 IN
    let p = Pred::Or(vec![eq("a", 1), Pred::And(vec![eq("a", 2), eq("b", 3)])]);
    let (np, _) = normalize_pred_cond(&p);
    assert!(matches!(np, Pred::Or(_)), "嵌套 AND 分支不合并: {np:?}");
}

#[test]
fn or_eq_in_is_idempotent() {
    let p = Pred::Or(vec![eq("a", 3), eq("a", 1)]);
    let (np1, _) = normalize_pred_cond(&p);
    let (np2, _) = normalize_pred_cond(&np1);
    assert_eq!(np1, np2, "M2c 幂等");
    assert!(matches!(np1, Pred::Leaf(c) if c.op == CmpOp::In));
}
