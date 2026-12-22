use super::helpers::{opts, pk, setup_sql, tagged, vals};
use super::*;

#[test]
fn segment_sql_rows_indexes_and_scans() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts(tmp.path(), WalMode::Periodic))
            .await
            .unwrap();
        let schema = setup_sql(&mut e).await;

        for i in 0..12i64 {
            e.row_put(
                "db1",
                "t1",
                &pk(i),
                &vals(i, &format!("user{}", i % 3), Some(i as f64)),
            )
            .await
            .unwrap();
        }
        let bytes = e.row_get("db1", "t1", &pk(7)).await.unwrap().unwrap();
        let cols = storage::row::decode_row(&schema, &bytes).unwrap();
        assert_eq!(cols[0], ColValue::I64(7));
        assert_eq!(cols[1], ColValue::Bytes(b"user1".to_vec()));

        // Secondary index equality scan (routed through segment table scan).
        let eq = ColValue::Bytes(b"user1".to_vec());
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert_eq!(
            hits.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
            vec![pk(1), pk(4), pk(7), pk(10)]
        );

        // Full table scan + pk range scan.
        let mut rows = Vec::new();
        e.table_scan_rows_local("db1", "t1", 0, &mut rows)
            .await
            .unwrap();
        assert_eq!(rows.len(), 12);
        let mut pk_rows = Vec::new();
        e.pk_scan_local(
            "db1",
            "t1",
            Some(&ColValue::I64(3)),
            Some(&ColValue::I64(6)),
            0,
            &mut pk_rows,
        )
        .await
        .unwrap();
        assert_eq!(pk_rows.len(), 4);

        // Update changes secondary index entries.
        assert!(
            e.row_update(
                "db1",
                "t1",
                &pk(7),
                &[
                    (1, SetVal::Val(ColValue::Bytes(b"renamed".to_vec()))),
                    (2, SetVal::Val(ColValue::F64(99.5))),
                ],
            )
            .await
            .unwrap()
        );
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
            .await
            .unwrap();
        assert_eq!(
            hits.iter().map(|(p, _)| p.clone()).collect::<Vec<_>>(),
            vec![pk(1), pk(4), pk(10)]
        );
        let renamed = ColValue::Bytes(b"renamed".to_vec());
        let hits = e
            .index_scan_local("db1", "t1", 0, Some(&renamed), Some(&renamed), 0)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0, pk(7));

        // Delete removes row + index entries.
        assert!(e.row_delete("db1", "t1", &pk(4)).await.unwrap());
        assert_eq!(e.row_get("db1", "t1", &pk(4)).await.unwrap(), None);
        let names = e
            .index_scan_keys_local("db1", "t1", 0, None, None, 0)
            .await
            .unwrap();
        assert_eq!(names.len(), 11);
        // Close/reopen persists segment rows/indexes.
        e.flush().await.unwrap();
        e.close().await.unwrap();
        let mut e2 = StorageEngine::open(opts(tmp.path(), WalMode::Periodic))
            .await
            .unwrap();
        let bytes = e2.row_get("db1", "t1", &pk(7)).await.unwrap().unwrap();
        let cols = storage::row::decode_row(&schema, &bytes).unwrap();
        assert_eq!(cols[1], ColValue::Bytes(b"renamed".to_vec()));
        let hits = e2
            .index_scan_local("db1", "t1", 0, Some(&renamed), Some(&renamed), 0)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
    });
}

#[test]
fn segment_collections_hash_set_list_zset() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts(tmp.path(), WalMode::Periodic))
            .await
            .unwrap();
        e.create_db("db1").await.unwrap();
        e.create_segment_table("db1", "t1", 16384).await.unwrap();

        // Hash
        let pairs = vec![
            (b"name".to_vec(), tagged(b"alice")),
            (b"age".to_vec(), tagged(b"30")),
        ];
        assert_eq!(e.hash_set("db1", "t1", b"user:1", &pairs).await.unwrap(), 2);
        assert_eq!(e.hash_len("db1", "t1", b"user:1").await.unwrap(), 2);
        let all = e.hash_get_all("db1", "t1", b"user:1").await.unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].0, b"age");
        assert_eq!(all[1].0, b"name");
        assert_eq!(
            e.hash_get("db1", "t1", b"user:1", b"name").await.unwrap(),
            Some(tagged(b"alice"))
        );
        assert_eq!(
            e.hash_del("db1", "t1", b"user:1", &[b"age".to_vec()])
                .await
                .unwrap(),
            1
        );
        assert_eq!(e.hash_len("db1", "t1", b"user:1").await.unwrap(), 1);

        // Set
        assert_eq!(
            e.set_add("db1", "t1", b"s1", &[tagged(b"a"), tagged(b"b")])
                .await
                .unwrap(),
            2
        );
        let members = e.set_members("db1", "t1", b"s1").await.unwrap();
        assert_eq!(members.len(), 2);

        // List
        let vals: Vec<Vec<u8>> = vec![tagged(b"a"), tagged(b"b"), tagged(b"c")];
        assert_eq!(
            e.list_push("db1", "t1", b"l1", &vals, false).await.unwrap(),
            3
        );
        assert_eq!(
            e.list_push("db1", "t1", b"l1", &[tagged(b"x")], true)
                .await
                .unwrap(),
            4
        );
        let range = e.list_range("db1", "t1", b"l1", 0, -1).await.unwrap();
        assert_eq!(
            range,
            vec![tagged(b"x"), tagged(b"a"), tagged(b"b"), tagged(b"c")]
        );
        assert_eq!(
            e.list_pop("db1", "t1", b"l1", true, 1).await.unwrap(),
            vec![tagged(b"x")]
        );

        // ZSet
        assert_eq!(
            e.zset_add(
                "db1",
                "t1",
                b"z1",
                &[(1.5, tagged(b"m1")), (0.5, tagged(b"m2"))]
            )
            .await
            .unwrap(),
            2
        );
        let zr = e
            .zset_range("db1", "t1", b"z1", 0, -1, false)
            .await
            .unwrap();
        assert_eq!(zr.len(), 2);
        assert_eq!(zr[0].0, tagged(b"m2"));

        // Reopen persistence through routed scans.
        e.flush().await.unwrap();
        e.close().await.unwrap();
        let mut e2 = StorageEngine::open(opts(tmp.path(), WalMode::Periodic))
            .await
            .unwrap();
        let all = e2.hash_get_all("db1", "t1", b"user:1").await.unwrap();
        assert_eq!(all.len(), 1);
        let range = e2.list_range("db1", "t1", b"l1", 0, -1).await.unwrap();
        assert_eq!(range.len(), 3);
        let zr = e2
            .zset_range("db1", "t1", b"z1", 0, -1, false)
            .await
            .unwrap();
        assert_eq!(zr.len(), 2);
    });
}
