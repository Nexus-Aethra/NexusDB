use super::helpers::{opts_for, pk, setup, vals};
use super::*;

#[test]
fn index_range_scan_and_limit() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        setup(&mut e).await;
        for i in 0..20i64 {
            e.row_put("db1", "t1", &pk(i), &vals(i, "n", Some(i as f64 - 10.0)))
                .await
                .unwrap();
        }
        // score ∈ [-2.0, 3.0] 闭区间 → id 8..=13
        let (lo, hi) = (ColValue::F64(-2.0), ColValue::F64(3.0));
        let hits = e
            .index_scan_local("db1", "t1", 1, Some(&lo), Some(&hi), 0)
            .await
            .unwrap();
        assert_eq!(
            hits.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
            (8..=13).map(pk).collect::<Vec<_>>(),
            "闭区间按 score 升序"
        );
        // limit 下推早停
        let hits = e
            .index_scan_local("db1", "t1", 1, Some(&lo), None, 3)
            .await
            .unwrap();
        assert_eq!(hits.len(), 3);
        assert_eq!(hits[0].0, pk(8));
        // 无下界
        let hits = e
            .index_scan_local("db1", "t1", 1, None, Some(&ColValue::F64(-8.0)), 0)
            .await
            .unwrap();
        assert_eq!(
            hits.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
            vec![pk(0), pk(1), pk(2)]
        );
    });
}

#[test]
fn string_index_binary_safe_ordering() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        setup(&mut e).await;
        // 含 0x00 的名字 + 边界值 (字典序: "a" < "a\x00" < "a\x01" < "ab")
        let names: [&[u8]; 4] = [b"a", b"a\x00", b"a\x01", b"ab"];
        for (i, n) in names.iter().enumerate() {
            let v = vec![
                ColValue::I64(i as i64),
                ColValue::Bytes(n.to_vec()),
                ColValue::Null,
                ColValue::Null,
            ];
            e.row_put("db1", "t1", &pk(i as i64), &v).await.unwrap();
        }
        // 全量扫按值序返回, 原值无损还原
        let all = e
            .index_scan_keys_local("db1", "t1", 0, None, None, 0)
            .await
            .unwrap();
        assert_eq!(
            all.iter().map(|(v, _)| v.as_slice()).collect::<Vec<_>>(),
            names.to_vec(),
            "0x00 转义后仍保序且可还原"
        );
        // "a" 等值不误圈 "a\x00"/"ab"
        let eq = ColValue::Bytes(b"a".to_vec());
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0, pk(0));
        // 范围 ["a\x00", "a\x01"] 闭区间
        let (lo, hi) = (
            ColValue::Bytes(b"a\x00".to_vec()),
            ColValue::Bytes(b"a\x01".to_vec()),
        );
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&lo), Some(&hi), 0)
            .await
            .unwrap();
        assert_eq!(
            hits.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
            vec![pk(1), pk(2)]
        );
    });
}

/// ⭐ P2-1 (审计 2026-10-16): 复合索引 (a,b) 首列等值 → 前缀扫.
/// 修复前: index_scan_raw 按首列单列编码做界, 复合 enc_val 头字节 0x04
/// (IVAL_COMPOSITE) 恒大于单列界头 (0x01/0x02/0x03) → memcmp 立即 Break
/// → 等值扫静默返空 (索引查不全 = 静默错数据).
#[test]
fn composite_index_first_col_eq_prefix_scan() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        let schema = TableSchema::new(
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
                    nullable: false,
                    default: None,
                },
                Column {
                    name: "b".into(),
                    ty: ColType::I64,
                    nullable: false,
                    default: None,
                },
            ],
            0,
            &[],
            &[],
            &[],
            &[vec![1, 2]], // iid 0 = 复合 UNIQUE(a, b)
            &[],
        )
        .unwrap();
        e.create_db("db1").await.unwrap();
        e.create_table("db1", "t1").await.unwrap();
        e.set_schema("db1", "t1", &schema).await.unwrap();
        for (id, a, b) in [(1i64, 1i64, 1i64), (2, 1, 2), (3, 2, 1), (4, 3, 9)] {
            e.row_put(
                "db1",
                "t1",
                &pk(id),
                &[ColValue::I64(id), ColValue::I64(a), ColValue::I64(b)],
            )
            .await
            .unwrap();
        }
        let ids_of = |hit: Vec<(Vec<u8>, Vec<u8>)>| -> Vec<i64> {
            let mut v: Vec<i64> = hit
                .into_iter()
                .map(|(k, _)| i64::from_be_bytes(k.as_slice().try_into().unwrap()))
                .collect();
            v.sort_unstable();
            v
        };
        // 首列等值: a=1 → 恰好 2 行 (id 1,2)
        let eq = ColValue::I64(1);
        let hit = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert_eq!(
            ids_of(hit),
            vec![1, 2],
            "复合索引首列等值前缀扫必须命中全部 a=1 行"
        );
        // 单边范围 (仅 lo) → 超集扫 (全部 4 行; 精确性由残余过滤兜底)
        let lo = ColValue::I64(1);
        let hit = e
            .index_scan_local("db1", "t1", 0, Some(&lo), None, 0)
            .await
            .unwrap();
        assert_eq!(
            ids_of(hit),
            vec![1, 2, 3, 4],
            "复合索引单边范围应为超集扫 (不漏行)"
        );
        // 双边范围 → 同样超集 (不漏行)
        let hi = ColValue::I64(2);
        let hit = e
            .index_scan_local("db1", "t1", 0, Some(&lo), Some(&hi), 0)
            .await
            .unwrap();
        assert_eq!(ids_of(hit).len(), 4, "复合索引双边范围应为超集扫");
        // 不存在的首列值 → 空 (前缀断裂, 非全返)
        let miss = ColValue::I64(99);
        let hit = e
            .index_scan_local("db1", "t1", 0, Some(&miss), Some(&miss), 0)
            .await
            .unwrap();
        assert!(hit.is_empty(), "首列等值 miss 必须返空: {hit:?}");
        e.flush().await.unwrap();
        e.close().await.unwrap();

        // 重开: bloom 重建只喂完整复合编码 — 前缀扫必须绕开 bloom 短路
        // (bloom 无前缀项, 若走短路会假阴性返空).
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        let hit = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert_eq!(
            ids_of(hit),
            vec![1, 2],
            "重开后前缀扫仍须命中 (绕 bloom 短路)"
        );
    });
}
