use super::helpers::{opts_for, pk, setup, vals};
use super::*;

#[test]
fn rows_and_indexes_survive_reopen() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        {
            let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
            setup(&mut e).await;
            for i in 0..300i64 {
                // 300 行跨 leaf (索引行 + row 行 + [$] 行混居一棵树)
                e.row_put(
                    "db1",
                    "t1",
                    &pk(i),
                    &vals(i, &format!("u{}", i % 5), Some(i as f64)),
                )
                .await
                .unwrap();
            }
            e.flush().await.unwrap();
            e.close().await.unwrap();
        }
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        // 等值: u3 → id 3,8,...,298 共 60 条
        let eq = ColValue::Bytes(b"u3".to_vec());
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert_eq!(hits.len(), 60);
        assert_eq!(hits[0].0, pk(3));
        // 范围 + 回表数据正确
        let (lo, hi) = (ColValue::F64(100.0), ColValue::F64(102.0));
        let hits = e
            .index_scan_local("db1", "t1", 1, Some(&lo), Some(&hi), 0)
            .await
            .unwrap();
        assert_eq!(hits.len(), 3);
        let s = e.get_schema("db1", "t1").await.unwrap().unwrap();
        let cols = storage::row::decode_row(&s, &hits[0].1).unwrap();
        assert_eq!(cols[0], ColValue::I64(100));
    });
}

/// ⭐ Q6: crash 模拟 — flush 后不 close 直接 drop (无 close 簿记),
/// reopen 走 recover 扫 .block 重建; index_scan 与全表逐 pk 点查一致.
#[test]
fn crash_reopen_index_consistent_with_rows() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        {
            let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
            setup(&mut e).await;
            for i in 0..50i64 {
                e.row_put(
                    "db1",
                    "t1",
                    &pk(i),
                    &vals(i, &format!("u{}", i % 4), Some(i as f64)),
                )
                .await
                .unwrap();
            }
            e.flush().await.unwrap();
            // 不 close: 模拟进程被杀 (drop 不做 close 簿记)
            drop(e);
        }
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        // 索引全扫出的 (pk 集合) 与逐 pk 点查一致
        let mut index_pks: Vec<Vec<u8>> = Vec::new();
        for iid in [0u32] {
            for (_, p) in e
                .index_scan_keys_local("db1", "t1", iid, None, None, 0)
                .await
                .unwrap()
            {
                index_pks.push(p);
            }
        }
        index_pks.sort();
        assert_eq!(index_pks.len(), 50, "name 索引条目数 == 行数");
        for p in &index_pks {
            assert!(
                e.row_get("db1", "t1", p).await.unwrap().is_some(),
                "索引指向的行必须存在"
            );
        }
        // 反向: 每行的索引值可查回自身
        let eq = ColValue::Bytes(b"u2".to_vec());
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert_eq!(
            hits.len(),
            12,
            "u2: id 2,6,...,46 共 12 条 (0..50 步长 4 偏移 2)"
        );
    });
}

/// ⭐ Y1: 布隆剪枝 — 等值 miss 短路 (skip 计数)、命中不误杀、
/// 范围不受影响、reopen 重建后仍生效且无假阴性.
#[test]
fn bloom_prunes_equality_miss_without_false_negative() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        {
            let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
            setup(&mut e).await;
            for i in 0..30i64 {
                e.row_put(
                    "db1",
                    "t1",
                    &pk(i),
                    &vals(i, &format!("u{}", i % 4), Some(i as f64)),
                )
                .await
                .unwrap();
            }
            // 命中: 全部已插入值可查 (无假阴性), skip 不增长
            let base_skip = e.bloom_skip_count;
            for m in 0..4 {
                let eq = ColValue::Bytes(format!("u{m}").into_bytes());
                let hits = e
                    .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
                    .await
                    .unwrap();
                assert!(!hits.is_empty(), "已插入值 u{m} 不可被误杀");
            }
            assert_eq!(e.bloom_skip_count, base_skip, "命中路径不应触发短路");

            // miss: 未插入值 → bloom 短路 (skip 计数 + 空结果)
            let eq = ColValue::Bytes(b"nope".to_vec());
            let hits = e
                .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
                .await
                .unwrap();
            assert!(hits.is_empty());
            assert_eq!(e.bloom_skip_count, base_skip + 1, "miss 应被 bloom 短路");

            // 范围查询不剪枝 (即便区间空)
            let (lo, hi) = (ColValue::F64(500.0), ColValue::F64(600.0));
            let hits = e
                .index_scan_local("db1", "t1", 1, Some(&lo), Some(&hi), 0)
                .await
                .unwrap();
            assert!(hits.is_empty());
            assert_eq!(e.bloom_skip_count, base_skip + 1, "范围查询不走 bloom");

            e.flush().await.unwrap();
            e.close().await.unwrap();
        }
        // reopen: rebuild 扫 [I] 重建 bloom → 剪枝生效且无假阴性
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        for m in 0..4 {
            let eq = ColValue::Bytes(format!("u{m}").into_bytes());
            let hits = e
                .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
                .await
                .unwrap();
            assert!(!hits.is_empty(), "reopen 后 u{m} 不可被误杀");
        }
        assert_eq!(e.bloom_skip_count, 0);
        let eq = ColValue::Bytes(b"ghost".to_vec());
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert!(hits.is_empty());
        assert_eq!(e.bloom_skip_count, 1, "reopen 后重建的 bloom 应能剪枝");
        // 数值索引等值 miss 同样短路
        let eq = ColValue::F64(999.0);
        let hits = e
            .index_scan_local("db1", "t1", 1, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert!(hits.is_empty());
        assert_eq!(e.bloom_skip_count, 2);
    });
}

/// ⭐ O3: UNIQUE 约束 — 单 shard 引擎级确定性验证 (e2e hash 不可控的补充).
#[test]
fn unique_index_rejects_duplicates() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        e.create_db("db1").await.unwrap();
        e.create_table("db1", "t1").await.unwrap();
        // email (col 1) 唯一索引
        let schema = TableSchema::new(
            vec![
                Column {
                    name: "id".into(),
                    ty: ColType::I64,
                    nullable: false,
                    default: None,
                },
                Column {
                    name: "email".into(),
                    ty: ColType::Str,
                    nullable: false,
                    default: None,
                },
            ],
            0,
            &[],
            &[1],
            &[],
            &[],
            &[],
        )
        .unwrap();
        e.set_schema("db1", "t1", &schema).await.unwrap();
        let row =
            |id: i64, em: &str| vec![ColValue::I64(id), ColValue::Bytes(em.as_bytes().to_vec())];
        e.row_put("db1", "t1", &pk(1), &row(1, "a@x"))
            .await
            .unwrap();
        e.row_put("db1", "t1", &pk(2), &row(2, "b@x"))
            .await
            .unwrap();
        // 不同 pk 撞已有值 → 拒绝
        let err = e.row_put("db1", "t1", &pk(3), &row(3, "a@x")).await;
        assert!(
            err.as_ref()
                .is_err_and(|e| e.to_string().contains("duplicate key")),
            "重复 unique 值必须拒绝: {err:?}"
        );
        // 同 pk 同值覆盖 → 不误报
        e.row_put("db1", "t1", &pk(1), &row(1, "a@x"))
            .await
            .unwrap();
        // 同 pk 换成空闲值 → ok; 旧值让位后他行可用
        e.row_put("db1", "t1", &pk(1), &row(1, "c@x"))
            .await
            .unwrap();
        e.row_put("db1", "t1", &pk(3), &row(3, "a@x"))
            .await
            .unwrap();
        // 换成已占值 → 拒绝
        let err = e.row_put("db1", "t1", &pk(2), &row(2, "c@x")).await;
        assert!(err.is_err(), "换值撞库应拒绝");
        // 拒绝路径无半写: pk2 仍是旧值
        let bytes = e.row_get("db1", "t1", &pk(2)).await.unwrap().unwrap();
        let cols = storage::row::decode_row(&schema, &bytes).unwrap();
        assert_eq!(cols[1], ColValue::Bytes(b"b@x".to_vec()));
    });
}
