use super::*;

/// Internal: 反复 insert + delete 同一 separator.
#[test]
fn internal_insert_delete_same_key_reuse() {
    let mut page = internal_new();
    page_set_vpid(&mut page, 1);

    for round in 0..50 {
        let key = format!("s_{round:04}");
        internal_insert(&mut page, key.as_bytes(), 1000 + round as u64).unwrap();
        assert_eq!(
            internal_child(&page, key.as_bytes()).unwrap(),
            1000 + round as u64
        );
        let deleted = internal_delete(&mut page, key.as_bytes()).unwrap();
        assert!(deleted);
    }
}

/// Internal: 头部插入 (sep 越来越小).
#[test]
fn internal_insert_at_head_repeatedly() {
    let mut page = internal_new();
    page_set_vpid(&mut page, 100);

    // 先插 sep_e_*, sep_m_*, sep_q_*
    for c in *b"emq" {
        for i in 0..20 {
            let key = format!("{}_{i:04}", c as char);
            internal_insert(&mut page, key.as_bytes(), (c as u64) * 10000 + i as u64).unwrap();
        }
    }
    // 头部插 sep_a_*, sep_c_*
    for c in *b"ac" {
        for i in 0..20 {
            let key = format!("{}_{i:04}", c as char);
            internal_insert(&mut page, key.as_bytes(), (c as u64) * 10000 + i as u64).unwrap();
        }
    }
    // 验证全部 100 个 separator
    let total = 100;
    assert_eq!(page_key_count(&page), total);
    for c in *b"acemq" {
        for i in 0..20 {
            let key = format!("{}_{i:04}", c as char);
            let expected = (c as u64) * 10000 + i as u64;
            assert_eq!(internal_child(&page, key.as_bytes()).unwrap(), expected);
        }
    }
}

/// Internal: 100 个 separator 触发段分裂 + 路由验证.
#[test]
fn internal_100_separators_route_verify() {
    let mut page = internal_new();
    page_set_vpid(&mut page, 0);

    for i in 0..100 {
        let sep = format!("sep_{i:05}");
        internal_insert(&mut page, sep.as_bytes(), 5000 + i as u64).unwrap();
    }
    assert_eq!(page_key_count(&page), 100);

    // 验证每个 separator 路由到正确的 child
    for i in 0..100 {
        let sep = format!("sep_{i:05}");
        assert_eq!(
            internal_child(&page, sep.as_bytes()).unwrap(),
            5000 + i as u64
        );
    }
    // 边界: < 第一个 separator
    assert_eq!(internal_child(&page, b"aaa").unwrap(), 0); // first_child
    // > 最后一个 separator
    assert_eq!(internal_child(&page, b"zzz").unwrap(), 5000 + 99);
}

/// Internal split 后左右各插 50 个, 验证路由.
#[test]
fn internal_split_insert_both_sides() {
    let mut left = internal_new();
    page_set_vpid(&mut left, 0);

    for i in 0..100 {
        let sep = format!("sp_{i:04}");
        internal_insert(&mut left, sep.as_bytes(), 10000 + i as u64).unwrap();
    }

    let mut right = internal_new();
    let split_key = internal_split(&mut left, &mut right).unwrap();
    eprintln!("split_key = {:?}", String::from_utf8_lossy(&split_key));
    let lc = page_key_count(&left);
    let rc = page_key_count(&right);
    assert_eq!(lc + rc, 100);

    // 路由验证
    for i in 0..lc {
        let sep = format!("sp_{i:04}");
        assert_eq!(
            internal_child(&left, sep.as_bytes()).unwrap(),
            10000 + i as u64
        );
    }
    for i in lc..100 {
        let sep = format!("sp_{i:04}");
        assert_eq!(
            internal_child(&right, sep.as_bytes()).unwrap(),
            10000 + i as u64
        );
    }

    // 在两边各插 50 个新 separator
    for i in 100..150 {
        let sep = format!("sp_{i:04}");
        // 路由决定插哪边
        let target = if sep.as_bytes() < split_key.as_slice() {
            &mut left
        } else {
            &mut right
        };
        internal_insert(target, sep.as_bytes(), 10000 + i as u64).unwrap();
    }
}
