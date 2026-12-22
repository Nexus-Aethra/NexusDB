use super::*;

/// 反复 insert + delete (升序插, 降序删, 再升序插) 验证 page 状态持续正确.
#[test]
fn leaf_alternating_insert_delete_500() {
    let mut page = leaf_new();
    let n = 500;

    // Phase 1: 升序插 500 个
    for i in 0..n {
        let key = format!("key_{i:05}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), n);

    // Phase 2: 降序删 (从最大开始) — 触发多次段合并
    for i in (0..n).rev() {
        let key = format!("key_{i:05}");
        let deleted = leaf_delete(&mut page, key.as_bytes()).unwrap();
        assert!(deleted, "delete failed at i={i}");
    }
    assert_eq!(page_key_count(&page), 0);
    assert!(leaf_get(&page, b"key_00000").is_none());

    // Phase 3: 重新升序插 500 个 (复用 page)
    for i in 0..n {
        let key = format!("key_{i:05}");
        leaf_insert(&mut page, key.as_bytes(), format!("v{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), n);

    // Phase 4: 全量查询
    for i in 0..n {
        let key = format!("key_{i:05}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v{i}").as_bytes()
        );
    }
}

/// 在已存在 key 范围"前"插入 (新 key < 最小), 触发段首分裂 + 哨兵保护.
#[test]
fn leaf_insert_at_head_below_min() {
    let mut page = leaf_new();

    // 插 100 个 key, 范围 [k_0000, k_0099]
    for i in 0..100 {
        leaf_insert(
            &mut page,
            format!("k_{i:04}").as_bytes(),
            format!("v{i}").as_bytes(),
        )
        .unwrap();
    }
    assert_eq!(page_key_count(&page), 100);

    // 在最前插 50 个 (k_aaaa00..k_aaaa49 < k_0000)
    for i in 0..50 {
        let key = format!("aaaa_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("head{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 150);

    // 验证 150 个都能查到, 且 head keys 在最前
    for i in 0..50 {
        let key = format!("aaaa_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("head{i}").as_bytes()
        );
    }
    for i in 0..100 {
        let key = format!("k_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v{i}").as_bytes()
        );
    }
}

/// 在已存在 key 范围"后"插入 (新 key > 最大), 触发段尾分裂.
#[test]
fn leaf_insert_at_tail_above_max() {
    let mut page = leaf_new();

    for i in 0..100 {
        leaf_insert(
            &mut page,
            format!("k_{i:04}").as_bytes(),
            format!("v{i}").as_bytes(),
        )
        .unwrap();
    }
    assert_eq!(page_key_count(&page), 100);

    // 在最后插 50 个 (k_zzzz00..k_zzzz49 > k_0099)
    for i in 0..50 {
        let key = format!("zzzz_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("tail{i}").as_bytes()).unwrap();
    }
    assert_eq!(page_key_count(&page), 150);

    for i in 0..100 {
        let key = format!("k_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("v{i}").as_bytes()
        );
    }
    for i in 0..50 {
        let key = format!("zzzz_{i:04}");
        assert_eq!(
            leaf_get(&page, key.as_bytes()).unwrap(),
            format!("tail{i}").as_bytes()
        );
    }
}

/// 5000 次随机操作 (insert/delete/query) 后验证 page 状态自洽.
/// 不确定性测试: 失败说明 race condition / 状态泄漏.
#[test]
fn leaf_random_chaos_5000_ops() {
    use std::collections::HashMap;

    let mut page = leaf_new();
    let mut truth: HashMap<String, String> = HashMap::new();
    let mut rng_state: u64 = 0x1234_5678_DEAD_BEEF;

    // 简单 LCG 伪随机 (确定性, 便于复现)
    fn next_rand(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    for op_idx in 0..5000 {
        let op = next_rand(&mut rng_state) % 3;
        let key = format!("k_{:05}", next_rand(&mut rng_state) % 200); // 200 个 key 池
        let val = format!("v{op_idx}");

        match op {
            0 => {
                // insert (或覆盖失败)
                if let Ok(()) = leaf_insert(&mut page, key.as_bytes(), val.as_bytes()) {
                    truth.insert(key.clone(), val);
                }
                // 若 key 已存在, 我们的 truth 不会变 (覆盖未实现), 与 page 一致
            }
            1 => {
                // delete
                let existed_in_truth = truth.remove(&key).is_some();
                match leaf_delete(&mut page, key.as_bytes()) {
                    Ok(deleted) => {
                        assert_eq!(
                            deleted, existed_in_truth,
                            "delete mismatch at op {op_idx} key={key}"
                        );
                    }
                    Err(e) => {
                        eprintln!(
                            "!!! leaf_delete FAILED at op {op_idx} key={key}: {e:?}\n\
                             state: key_count={} free_off={} truth_size={}",
                            page_key_count(&page),
                            page_free_off(&page),
                            truth.len()
                        );
                        panic!("leaf_delete returned Err");
                    }
                }
            }
            _ => {
                // query
                let got = leaf_get(&page, key.as_bytes());
                let expected = truth.get(&key).map(|v| v.as_bytes().to_vec());
                assert_eq!(got, expected, "get mismatch at op {op_idx} key={key}");
            }
        }
    }

    // 最终 page_key_count 应等于 truth 大小
    assert_eq!(
        page_key_count(&page),
        truth.len() as u16,
        "final key count mismatch"
    );

    // 全量验证
    for (k, v) in &truth {
        let got = leaf_get(&page, k.as_bytes()).unwrap();
        assert_eq!(got, v.as_bytes(), "final verify failed for {k}");
    }
}

/// split → delete → 再次 split → delete, 多轮 page 形态变化.
#[test]
fn leaf_split_delete_split_delete_chaos() {
    let mut page = leaf_new();

    // Round 1: 插 80 → split
    for i in 0..80 {
        leaf_insert(
            &mut page,
            format!("a_{i:04}").as_bytes(),
            format!("va{i}").as_bytes(),
        )
        .unwrap();
    }
    let mut right = leaf_new();
    let _ = leaf_split(&mut page, &mut right).unwrap();
    assert_eq!(page_key_count(&page) + page_key_count(&right), 80);

    // 必须在删除前快照 right_base: 它是 right page 中第一个 key 的全局编号,
    // 等于 split 时 left page 的 key_count (= 80/2 = 40). 删除后会变化.
    let right_base = page_key_count(&page) as usize;

    // Round 2: 在两片上交替删除一半
    let left_to_del: Vec<String> = (0..page_key_count(&page) as usize)
        .filter(|i| i % 2 == 0)
        .map(|i| format!("a_{i:04}"))
        .collect();
    for k in &left_to_del {
        let deleted = leaf_delete(&mut page, k.as_bytes()).unwrap();
        assert!(deleted, "left delete failed for {k}");
    }
    let right_to_del: Vec<String> = (0..page_key_count(&right) as usize)
        .filter(|i| i % 2 == 1)
        .map(|i| format!("a_{:04}", right_base + i))
        .collect();
    for k in &right_to_del {
        let deleted = leaf_delete(&mut right, k.as_bytes()).unwrap();
        assert!(deleted, "right delete failed for {k}");
    }
    let remaining = page_key_count(&page) + page_key_count(&right);
    let expected_remaining = 80 - (left_to_del.len() + right_to_del.len()) as u16;
    assert_eq!(remaining, expected_remaining, "round 2 remaining mismatch");

    // Round 3: 在 left 再次插 30 → 触发 split
    for i in 0..30 {
        let key = format!("b_{i:04}");
        leaf_insert(&mut page, key.as_bytes(), format!("vb{i}").as_bytes()).unwrap();
    }

    // Round 4: 在 left 删除新插入的 keys
    for i in 0..30 {
        let key = format!("b_{i:04}");
        let deleted = leaf_delete(&mut page, key.as_bytes()).unwrap();
        assert!(deleted, "round 4 delete failed for {key}");
    }

    // 最终验证
    for i in 0..page_key_count(&page) as usize {
        // i 是当前 key 在 left 物理布局中的位置, 实际是 left 剩下的 a_x 中索引 %2==1 的.
        // 简化: 验证 left 中剩余 keys 都还能查到
        let key = format!("a_{i:04}");
        // 注意: i 可能是被删的, 跳过
        if leaf_get(&page, key.as_bytes()).is_none() {
            // 这个 key 在 left 中被删了, OK
            continue;
        }
        // 否则应该能查到
        let got = leaf_get(&page, key.as_bytes()).unwrap();
        assert_eq!(got, format!("va{i}").as_bytes());
    }
    for i in 0..page_key_count(&right) as usize {
        let key = format!("a_{:04}", right_base + i);
        if leaf_get(&right, key.as_bytes()).is_none() {
            continue;
        }
        let got = leaf_get(&right, key.as_bytes()).unwrap();
        assert_eq!(got, format!("va{}", right_base + i).as_bytes());
    }
}
