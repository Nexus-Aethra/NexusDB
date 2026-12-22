use super::*;

#[test]
fn internal_mass_insert_then_route_all() {
    let mut page = internal_new();
    page_set_vpid(&mut page, 0);

    // Phase 1: 插入 100 个 separator
    let n = 100;
    for i in 0..n {
        let sep = format!("sep_{i:05}");
        internal_insert(&mut page, sep.as_bytes(), 1000 + i as u64).unwrap();
    }
    assert_eq!(page_key_count(&page), n);

    // Phase 2: 每个 separator key 路由结果验证
    // B+Tree 语义: separator[i] 是 child[i+1] 的 max key
    // internal_child 找最大 i 使得 sep[i] <= key, 返回 child_vpid(i+1)
    // first child vpid = 0 (page_vpid)
    for i in 0..n {
        let sep = format!("sep_{i:05}");
        let expected_vpid = 1000 + i as u64;
        assert_eq!(
            internal_child(&page, sep.as_bytes()).unwrap(),
            expected_vpid,
            "route failed for sep {i}"
        );
    }

    // Phase 3: 边界间的路由验证
    assert_eq!(internal_child(&page, b"sep_00000").unwrap(), 1000);
    assert_eq!(internal_child(&page, b"sep_00001").unwrap(), 1001);
    assert_eq!(internal_child(&page, b"sep_00099").unwrap(), 1000 + 99);
    // 超过最大 sep 应返回最后一个 child
    assert_eq!(internal_child(&page, b"zzz").unwrap(), 1000 + 99);
}

#[test]
fn internal_split_then_incremental_insert_and_route() {
    let mut left = internal_new();
    page_set_vpid(&mut left, 0);

    // Phase 1: 插入 100 个 separator
    for i in 0..100 {
        let sep = format!("s_{i:04}");
        internal_insert(&mut left, sep.as_bytes(), 5000 + i as u64).unwrap();
    }
    assert_eq!(page_key_count(&left), 100);

    // Phase 2: split
    let mut right = internal_new();
    let _sk2 = internal_split(&mut left, &mut right).unwrap();
    let lc = page_key_count(&left);
    let rc = page_key_count(&right);
    assert_eq!(lc + rc, 100);

    // 验证 split 后路由
    for i in 0..lc {
        let sep = format!("s_{i:04}");
        assert_eq!(
            internal_child(&left, sep.as_bytes()).unwrap(),
            5000 + i as u64
        );
    }
    for i in lc..100 {
        let sep = format!("s_{i:04}");
        assert_eq!(
            internal_child(&right, sep.as_bytes()).unwrap(),
            5000 + i as u64
        );
    }

    // Phase 3: 增量插入新 separator 到 right
    for i in 100..150 {
        let sep = format!("s_{i:04}");
        internal_insert(&mut right, sep.as_bytes(), 5000 + i as u64).unwrap();
    }
    assert_eq!(page_key_count(&right), rc + 50);

    // Phase 4: 验证 right 增量部分路由正确
    for i in 100..150 {
        let sep = format!("s_{i:04}");
        assert_eq!(
            internal_child(&right, sep.as_bytes()).unwrap(),
            5000 + i as u64
        );
    }

    // Phase 5: left 路由不受影响
    for i in 0..lc {
        let sep = format!("s_{i:04}");
        assert_eq!(
            internal_child(&left, sep.as_bytes()).unwrap(),
            5000 + i as u64
        );
    }
}

#[test]
fn internal_checkpoint_integrity_under_many_splits() {
    let mut page = internal_new();
    page_set_vpid(&mut page, 999);

    // 插入 150 个 separator (触发多次 checkpoint 分裂)
    let n = 150;
    for i in 0..n {
        let sep = format!("chk_{i:04}");
        internal_insert(&mut page, sep.as_bytes(), 20000 + i as u64).unwrap();
    }
    assert_eq!(page_key_count(&page), n);

    // 检查 checkpoint
    let (hdr, _) = read_checkpoint_header(&page);
    assert!(hdr.checkpoint_count >= 1);

    // 二分查找验证
    for i in 0..n {
        let sep = format!("chk_{i:04}");
        assert_eq!(
            internal_child(&page, sep.as_bytes()).unwrap(),
            20000 + i as u64,
            "checkpoint route failed at sep {i}"
        );
    }
}

#[test]
fn internal_long_common_prefix_stress() {
    let mut page = internal_new();
    page_set_vpid(&mut page, 1);

    let n = 80;
    for i in 0..n {
        let sep = format!("org.division.department.employee.user_{i:06}");
        internal_insert(&mut page, sep.as_bytes(), 70000 + i as u64).unwrap();
    }
    assert_eq!(page_key_count(&page), n);

    // 路由验证
    for i in 0..n {
        let sep = format!("org.division.department.employee.user_{i:06}");
        assert_eq!(
            internal_child(&page, sep.as_bytes()).unwrap(),
            70000 + i as u64
        );
    }
}

#[test]
fn internal_route_between_separators() {
    let mut page = internal_new();
    page_set_vpid(&mut page, 10);

    // 插入几个明确的 separator
    let seps: Vec<(&[u8], u64)> = vec![(b"f", 20), (b"m", 30), (b"t", 40), (b"z", 50)];
    for (s, v) in &seps {
        internal_insert(&mut page, s, *v).unwrap();
    }

    // 区间内路由
    assert_eq!(internal_child(&page, b"a").unwrap(), 10); // < f
    assert_eq!(internal_child(&page, b"f").unwrap(), 20); // == f
    assert_eq!(internal_child(&page, b"g").unwrap(), 20); // f < g < m
    assert_eq!(internal_child(&page, b"m").unwrap(), 30); // == m
    assert_eq!(internal_child(&page, b"n").unwrap(), 30); // m < n < t
    assert_eq!(internal_child(&page, b"t").unwrap(), 40); // == t
    assert_eq!(internal_child(&page, b"w").unwrap(), 40); // t < w < z
    assert_eq!(internal_child(&page, b"z").unwrap(), 50); // == z
    assert_eq!(internal_child(&page, b"zz").unwrap(), 50); // > z
}

/// internal page 也做随机 chaos 测试.
#[test]
fn internal_random_chaos_3000_ops() {
    use std::collections::HashMap;

    let mut page = internal_new();
    page_set_vpid(&mut page, 0);
    let mut truth: HashMap<String, u64> = HashMap::new();
    let mut rng_state: u64 = 0xDEAD_BEEF_CAFE_F00D;

    fn next_rand(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    for op_idx in 0..3000 {
        let op = next_rand(&mut rng_state) % 2;
        let key = format!("s_{:04}", next_rand(&mut rng_state) % 100); // 100 个 key 池
        let vpid = 1000 + (op_idx as u64);

        match op {
            0 => {
                if let Ok(()) = internal_insert(&mut page, key.as_bytes(), vpid) {
                    truth.insert(key.clone(), vpid);
                }
            }
            _ => {
                let got = internal_child(&page, key.as_bytes());
                let expected = if let Some(&v) = truth.get(&key) {
                    Some(v)
                } else {
                    // key 不在 truth, 但 routing 仍会返回某个 child (可能是哨兵的 page_vpid)
                    // 所以无法对比; 跳过
                    None
                };
                if let Some(exp) = expected {
                    assert_eq!(
                        got,
                        Some(exp),
                        "internal route mismatch at op {op_idx} key={key}"
                    );
                }
            }
        }

        // 每步后校验 PageIndex 完整性 (与 leaf 测试一致)
        if let Err(e) = PageIndex::load(&page, ItemKind::Internal) {
            eprintln!("PageIndex corrupted at op {op_idx}: {e}");
            panic!("PageIndex corrupted at op {op_idx}: {e}");
        }
    }

    // 最终 key_count 应等于 truth 大小
    assert_eq!(
        page_key_count(&page),
        truth.len() as u16,
        "final key count mismatch"
    );
}
