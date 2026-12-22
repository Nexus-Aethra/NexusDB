use super::helpers::{demo_schema, opts_for, pk, setup, vals};
use super::*;

#[test]
fn schema_persist_reopen() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        {
            let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
            let s = setup(&mut e).await;
            assert_eq!(s.indexes.len(), 2);
            e.flush().await.unwrap();
            e.close().await.unwrap();
        }
        // reopen: schema 从 [$] 行 lazy load
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        let s = e.get_schema("db1", "t1").await.unwrap().unwrap();
        assert_eq!(*s, demo_schema());
        // 无 schema 表 → None (纯 KV)
        e.create_table("db1", "kv").await.unwrap();
        assert!(e.get_schema("db1", "kv").await.unwrap().is_none());
    });
}

#[test]
fn row_put_get_delete_with_index_consistency() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        let s = setup(&mut e).await;

        for i in 0..10i64 {
            e.row_put(
                "db1",
                "t1",
                &pk(i),
                &vals(i, &format!("user{}", i % 3), Some(i as f64)),
            )
            .await
            .unwrap();
        }
        // row_get + decode
        let bytes = e.row_get("db1", "t1", &pk(7)).await.unwrap().unwrap();
        let cols = storage::row::decode_row(&s, &bytes).unwrap();
        assert_eq!(cols[0], ColValue::I64(7));
        assert_eq!(cols[1], ColValue::Bytes(b"user1".to_vec()));

        // iid 0 (name) 等值: user1 → id 1,4,7
        let eq = ColValue::Bytes(b"user1".to_vec());
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert_eq!(
            hits.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
            vec![pk(1), pk(4), pk(7)],
            "一对多相邻行 + 回表"
        );

        // update: id7 改名 user2, score 改 NULL → 旧索引行消失、score 行消失
        e.row_put("db1", "t1", &pk(7), &vals(7, "user2", None))
            .await
            .unwrap();
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert_eq!(
            hits.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
            vec![pk(1), pk(4)]
        );
        // score 索引 (iid 1) 只剩 9 条 (id7 NULL 不入索引)
        let all_scores = e
            .index_scan_keys_local("db1", "t1", 1, None, None, 0)
            .await
            .unwrap();
        assert_eq!(all_scores.len(), 9);

        // delete: 行 + 全部索引行同步消失
        assert!(e.row_delete("db1", "t1", &pk(4)).await.unwrap());
        assert!(!e.row_delete("db1", "t1", &pk(4)).await.unwrap());
        assert_eq!(e.row_get("db1", "t1", &pk(4)).await.unwrap(), None);
        let all_names = e
            .index_scan_keys_local("db1", "t1", 0, None, None, 0)
            .await
            .unwrap();
        assert_eq!(all_names.len(), 9, "删行后 name 索引 10-1 条");
        // 索引数与行数严格一致校验
        let all_scores = e
            .index_scan_keys_local("db1", "t1", 1, None, None, 0)
            .await
            .unwrap();
        assert_eq!(all_scores.len(), 8, "score: 10 - NULL(id7) - 删除(id4)");
    });
}

#[test]
fn row_table_type_isolation() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts_for(&tmp)).await.unwrap();
        setup(&mut e).await;
        // row 表上复合命令 → WRONGTYPE
        let err = e
            .hash_set("db1", "t1", b"k", &[(b"f".to_vec(), vec![0x01, b'v'])])
            .await;
        assert!(err.is_err(), "row 表 HSET 应 WRONGTYPE");
        // 纯 KV 写过的 key 上 row_put → WRONGTYPE (非 TAG_ROW 旧值)
        e.table_put("db1", "t1", b"\x00rawkey", &[0x01, b'v'])
            .await
            .unwrap();
        let err = e
            .row_put("db1", "t1", b"\x00rawkey", &vals(1, "n", None))
            .await;
        assert!(err.is_err(), "非 TAG_ROW 旧值上 row_put 应报错");
        // 无 schema 表上 row op → Schema 错误
        e.create_table("db1", "kv").await.unwrap();
        assert!(
            e.row_put("db1", "kv", &pk(1), &vals(1, "n", None))
                .await
                .is_err()
        );
    });
}
