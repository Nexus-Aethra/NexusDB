use super::helpers::{demo_schema, opts, pk, vals};
use super::*;

#[test]
fn segment_background_maintenance_and_drop_db_cleanup() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut e = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .unwrap();
        e.create_db("db1").await.unwrap();
        e.create_segment_table("db1", "t1", 16384).await.unwrap();
        for i in 0..100u32 {
            let k = format!("k{i:03}");
            e.table_put("db1", "t1", k.as_bytes(), b"v").await.unwrap();
        }
        for i in 0..70u32 {
            let k = format!("k{i:03}");
            assert!(e.table_delete("db1", "t1", k.as_bytes()).await.unwrap());
        }
        let (_, free_before, _) = e.segment_stats("db1").await.unwrap();
        e.run_segment_maintenance().await.unwrap();
        let (_, free_after, _) = e.segment_stats("db1").await.unwrap();
        assert!(
            free_after >= free_before + 64,
            "background purge should free >=64 tombstoned handles: before={free_before} after={free_after}"
        );
        for i in 0..70u32 {
            let k = format!("k{i:03}");
            assert_eq!(e.table_get("db1", "t1", k.as_bytes()).await.unwrap(), None);
        }
        for i in 70..100u32 {
            let k = format!("k{i:03}");
            assert_eq!(
                e.table_get("db1", "t1", k.as_bytes())
                    .await
                    .unwrap()
                    .as_deref(),
                Some(b"v".as_ref())
            );
        }

        // drop_db removes the per-db segment directory (backend + handles).
        e.create_db("db2").await.unwrap();
        e.create_segment_table("db2", "t2", 16384).await.unwrap();
        e.table_put("db2", "t2", b"x", b"y").await.unwrap();
        e.flush().await.unwrap();
        let db2_dir = root
            .join("default")
            .join("shard_0")
            .join("segments")
            .join("db_646232"); // hex("db2")
        assert!(db2_dir.exists(), "segment dir should exist before drop_db");
        e.drop_db("db2").await.unwrap();
        assert!(
            !db2_dir.exists(),
            "segment dir should be removed on drop_db"
        );
    });
}

#[test]
fn segment_staged_txn_row_mutations_and_unique_reuse() {
    run_async(async move {
        use storage::segment_txn::TxnWriteOp;
        use storage::sql_rows::RowIncrDelta;

        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts(tmp.path(), WalMode::Strict))
            .await
            .unwrap();
        e.create_db("db1").await.unwrap();
        e.create_segment_table("db1", "t1", 16384).await.unwrap();
        let schema = demo_schema(true);
        e.set_schema("db1", "t1", &schema).await.unwrap();

        let with_note = |mut v: Vec<ColValue>, s: &str| {
            v[3] = ColValue::Bytes(s.as_bytes().to_vec());
            v
        };
        e.row_put(
            "db1",
            "t1",
            &pk(1),
            &with_note(vals(1, "one", Some(1.0)), "note"),
        )
        .await
        .unwrap();
        e.row_put("db1", "t1", &pk(2), &vals(2, "two", Some(2.0)))
            .await
            .unwrap();
        e.row_put("db1", "t1", &pk(3), &vals(3, "three", Some(3.0)))
            .await
            .unwrap();

        // Staging failure (unset non-nullable column) publishes nothing.
        let bad_ops = vec![
            TxnWriteOp::RowPut {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(9),
                values: vals(9, "nine", Some(9.0)),
            },
            TxnWriteOp::RowUnset {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(1),
                cols: vec![1],
            },
        ];
        let err = e.apply_segment_txn(&bad_ops).await.unwrap_err();
        assert!(
            err.to_string().contains("bad nullable unset column"),
            "{err}"
        );
        assert_eq!(e.row_get("db1", "t1", &pk(9)).await.unwrap(), None);

        let ops = vec![
            TxnWriteOp::RowUnset {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(1),
                cols: vec![3],
            },
            TxnWriteOp::RowSetNx {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(2),
                col: 3,
                val: ColValue::Bytes(b"setnx".to_vec()),
            },
            // Second set-nx on the same column in the same txn is a no-op.
            TxnWriteOp::RowSetNx {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(2),
                col: 3,
                val: ColValue::Bytes(b"ignored".to_vec()),
            },
            TxnWriteOp::RowPatchUpsert {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(3),
                sets: vec![(3, SetVal::Val(ColValue::Bytes(b"patched".to_vec())))],
                insert_values: vals(3, "unused", Some(0.0)),
            },
            TxnWriteOp::RowPatchUpsert {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(4),
                sets: vec![(3, SetVal::Val(ColValue::Bytes(b"unused".to_vec())))],
                insert_values: with_note(vals(4, "four", Some(4.0)), "ins"),
            },
            TxnWriteOp::RowIncr {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(2),
                col: 2,
                delta: RowIncrDelta::Float(1.5),
            },
            // Delete the row holding unique name "three" and reuse it for pk(5).
            TxnWriteOp::RowDelete {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(3),
            },
            TxnWriteOp::RowPut {
                db: "db1".into(),
                table: "t1".into(),
                pk: pk(5),
                values: vals(5, "three", Some(5.0)),
            },
        ];
        let n = e.apply_segment_txn(&ops).await.unwrap().unwrap();
        assert_eq!(n, ops.len() as u64);

        let row1 = e.row_get("db1", "t1", &pk(1)).await.unwrap().unwrap();
        let cols1 = storage::row::decode_row(&schema, &row1).unwrap();
        assert_eq!(cols1[3], ColValue::Null);
        let row2 = e.row_get("db1", "t1", &pk(2)).await.unwrap().unwrap();
        let cols2 = storage::row::decode_row(&schema, &row2).unwrap();
        assert_eq!(cols2[3], ColValue::Bytes(b"setnx".to_vec()));
        assert_eq!(cols2[2], ColValue::F64(3.5));
        assert_eq!(e.row_get("db1", "t1", &pk(3)).await.unwrap(), None);
        let row4 = e.row_get("db1", "t1", &pk(4)).await.unwrap().unwrap();
        let cols4 = storage::row::decode_row(&schema, &row4).unwrap();
        assert_eq!(cols4[3], ColValue::Bytes(b"ins".to_vec()));
        assert!(e.row_get("db1", "t1", &pk(5)).await.unwrap().is_some());

        // Committed unique value held by another row still rejects the txn.
        let conflict = vec![TxnWriteOp::RowPut {
            db: "db1".into(),
            table: "t1".into(),
            pk: pk(6),
            values: vals(6, "two", Some(6.0)),
        }];
        let err = e.apply_segment_txn(&conflict).await.unwrap_err();
        assert!(err.to_string().contains("duplicate key on unique"), "{err}");
        assert_eq!(e.row_get("db1", "t1", &pk(6)).await.unwrap(), None);
    });
}
