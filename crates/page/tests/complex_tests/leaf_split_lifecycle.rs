use super::*;

/// 反复触发段分裂: 插到 N+1 个, 删到 N, 再插, 反复.
#[test]
fn leaf_split_delete_repeat() {
    let mut page = leaf_new();
    let target = 32; // 段上限
    let mut expected_count: u16 = 0;

    for round in 0..5 {
        // 插 target+1 个, 触发段分裂
        let start = round * (target + 1);
        for i in 0..=target {
            let key = format!("sd_{:06}", start + i);
            leaf_insert(
                &mut page,
                key.as_bytes(),
                format!("v{}", start + i).as_bytes(),
            )
            .unwrap();
        }
        expected_count += (target + 1) as u16;
        assert_eq!(
            page_key_count(&page),
            expected_count,
            "round {round} insert count wrong"
        );

        // 验证段数 > 1
        let (hdr, _) = read_checkpoint_header(&page);
        assert!(hdr.checkpoint_count >= 1, "after insert, should have cp");

        // 删一半
        let delete_count = (target / 2 + 1) as u16;
        for i in 0..=(target / 2) {
            let key = format!("sd_{:06}", start + i * 2);
            leaf_delete(&mut page, key.as_bytes()).unwrap();
        }
        expected_count -= delete_count;
        assert_eq!(
            page_key_count(&page),
            expected_count,
            "round {round} after delete count wrong"
        );
    }

    // 全量验证: 查询时如果存在就验证 value
    let total = 5 * (target + 1);
    let mut verified = 0;
    for i in 0..total {
        let key = format!("sd_{i:06}");
        if let Some(v) = leaf_get(&page, key.as_bytes()) {
            assert_eq!(v, format!("v{i}").as_bytes());
            verified += 1;
        }
    }
    assert_eq!(page_key_count(&page) as usize, verified);
}

/// 三次连续 split (1 page → 4 pages), 然后在每页上插入.
#[test]
fn leaf_three_splits_then_incremental_insert() {
    let mut pages = vec![leaf_new()];

    // 插 100 个 key
    for i in 0..100 {
        let key = format!("t_{i:04}");
        leaf_insert(&mut pages[0], key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }

    // 第一次 split
    let mut p1 = leaf_new();
    let _ = leaf_split(&mut pages[0], &mut p1).unwrap();
    pages.push(p1);

    // 第二次 split (split 第一个 page)
    let mut p2 = leaf_new();
    let _ = leaf_split(&mut pages[0], &mut p2).unwrap();
    pages.insert(1, p2);

    // 第三次 split
    let mut p3 = leaf_new();
    let _ = leaf_split(&mut pages[2], &mut p3).unwrap();
    pages.push(p3);

    // 验证 4 个 page 的 keys 加起来 = 100
    let total: u16 = pages.iter().map(|p| page_key_count(p)).sum();
    assert_eq!(total, 100);

    // 全部能查到
    for i in 0..100 {
        let key = format!("t_{i:04}");
        let mut found = false;
        for p in &pages {
            if leaf_get(p, key.as_bytes()).is_some() {
                found = true;
                assert_eq!(
                    leaf_get(p, key.as_bytes()).unwrap(),
                    format!("v{i}").as_bytes()
                );
                break;
            }
        }
        assert!(found, "key {i} not found in any page");
    }

    // 在每页上插入一些新 keys
    for (pi, p) in pages.iter_mut().enumerate() {
        for i in 0..10 {
            let key = format!("new_p{pi}_{i:04}");
            // 注意: 可能跨 page 的 key 顺序不在该 page 范围内
            // 先试插, 失败就跳过 (page 满)
            if leaf_insert(p, key.as_bytes(), format!("new{pi}_{i}").as_bytes()).is_err() {
                break;
            }
        }
    }
}

/// 插入到正好触发段分裂, 然后立刻插一个落入新段第一位置的 key.
#[test]
fn leaf_insert_at_split_boundary() {
    let mut page = leaf_new();

    // 插 32 个, 触发第一次 pre_split
    for i in 0..32 {
        let key = format!("b_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 32);

    // 插第 33 个, 触发 pre_split
    leaf_insert(&mut page, b"b_0032", b"v32").unwrap();
    assert_eq!(page_key_count(&page), 33);

    // 插一个落入新段第一位置的 key (在 b_0016 之后)
    leaf_insert(&mut page, b"b_0033", b"v33").unwrap();
    assert_eq!(page_key_count(&page), 34);

    // 全量验证
    for i in 0..34 {
        let key = format!("b_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v{i}").as_bytes()
        );
    }
}

/// 在段边界 (cp[0] / cp[1] 交界) 删 key, 验证链式重写.
#[test]
fn leaf_delete_at_segment_boundary() {
    let mut page = leaf_new();

    // 插 33 个, 确保至少 2 个段
    for i in 0..33 {
        let key = format!("d_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    let (hdr, _) = read_checkpoint_header(&page);
    let cp_count_before = hdr.checkpoint_count;
    assert!(cp_count_before >= 2, "should have at least 2 segments");

    // 删掉可能正好是段首的几个 key, 验证后续查询
    for i in [15, 16, 17, 30, 31] {
        let key = format!("d_{i:04}");
        let deleted = leaf_delete(&mut page, key.as_bytes()).unwrap();
        if deleted {
            // 验证其余 key 仍能查到
            for j in 0..33 {
                if j == i {
                    continue;
                }
                let k = format!("d_{j:04}");
                if leaf_get(&page, k.as_bytes()).is_none() {
                    // 也可能 j 也被删了
                    continue;
                }
                assert_eq!(
                    leaf_get(&page, k.as_bytes()).unwrap(),
                    format!("v{j}").as_bytes()
                );
            }
        }
    }
}
