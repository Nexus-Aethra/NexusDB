use super::super::*;
use super::keys::*;

#[test]
fn join_in_with_null_uses_three_valued_logic() {
    let cond = JoinCond {
        col: QualCol::parse("v"),
        op: CmpOp::In,
        val: SqlValue::Null,
        set: vec![SqlValue::Str(b"x".to_vec()), SqlValue::Null],
        is_null_check: false,
    };
    assert_eq!(join_cond_pass_nullable(&ColValue::Null, &cond), None);
    assert_eq!(
        join_cond_pass_nullable(&ColValue::Bytes(b"x".to_vec()), &cond),
        Some(true)
    );
    assert_eq!(
        join_cond_pass_nullable(&ColValue::Bytes(b"y".to_vec()), &cond),
        None
    );
}

#[test]
fn join_is_null_check_is_distinct_from_equality() {
    let cond = JoinCond {
        col: QualCol::parse("v"),
        op: CmpOp::Eq,
        val: SqlValue::Null,
        set: vec![],
        is_null_check: true,
    };
    assert_eq!(join_cond_pass_nullable(&ColValue::Null, &cond), Some(true));
    assert_eq!(
        join_cond_pass_nullable(&ColValue::I64(1), &cond),
        Some(false)
    );
}

#[test]
fn join_key_multi_into_matches_owned_key() {
    let row = vec![
        ColValue::I64(7),
        ColValue::Bytes(b"ab".to_vec()),
        ColValue::Null,
        ColValue::F64(1.5),
        ColValue::Decimal(-42, 2),
    ];
    // 旧格式 = 逐段 join_key(tag+值) 前缀 u32 长度; 直接对照独立实现 join_key,
    // 避免 join_key_multi 已委托 join_key_multi_into 导致的自证.
    let legacy = |ps: &[usize]| -> Option<Vec<u8>> {
        let mut key = Vec::new();
        for &p in ps {
            let part = join_key(&row[p])?;
            key.extend_from_slice(&(part.len() as u32).to_le_bytes());
            key.extend_from_slice(&part);
        }
        Some(key)
    };
    let positions = [0usize, 1, 3, 4];
    let owned = legacy(&positions).expect("non-null");
    let mut buf = Vec::new();
    assert!(join_key_multi_into(&mut buf, &row, positions.into_iter()));
    assert_eq!(buf, owned);
    assert_eq!(
        join_key_multi(&row, positions.into_iter()),
        Some(owned),
        "组合键必须与旧编码逐字节一致"
    );
    // 复用缓冲: 第二次构建覆盖旧内容
    assert!(join_key_multi_into(&mut buf, &row, [0usize].into_iter()));
    assert_eq!(buf, legacy(&[0usize]).unwrap());
    // 任一 NULL → false 且缓冲清空
    assert!(!join_key_multi_into(
        &mut buf,
        &row,
        [0usize, 2].into_iter()
    ));
    assert!(buf.is_empty());
}
