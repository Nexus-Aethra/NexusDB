use super::*;
use storage::schema::{ColType, Column};

mod plan_basic;
mod plan_composite;
mod plan_or;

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
