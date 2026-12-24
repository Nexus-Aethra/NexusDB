use super::helpers::{demo_schema, opts, pk, schema_of, setup_sql, vals};
use super::*;

#[test]
fn segment_transaction_staged_commit_and_crash_recovery() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        {
            let mut e = StorageEngine::open(opts(&root, WalMode::Strict))
                .await
                .unwrap();
            setup_sql(&mut e).await;
            // KV table for raw Put/Delete in same transaction.
            e.create_segment_table("db1", "kv", 16384).await.unwrap();
            // Seed rows + flush metadata before transaction.
            e.row_put("db1", "t1", &pk(1), &vals(1, "old", Some(0.5)))
                .await
                .unwrap();
            e.row_put("db1", "t1", &pk(2), &vals(2, "todelete", Some(1.5)))
                .await
                .unwrap();
            e.table_put("db1", "kv", b"k0", b"v0").await.unwrap();
            e.flush().await.unwrap();

            let ops = vec![
                TxnWriteOp::RowPut {
                    db: "db1".into(),
                    table: "t1".into(),
                    pk: pk(10),
                    values: vals(10, "alice", Some(2.0)),
                },
                TxnWriteOp::RowPut {
                    db: "db1".into(),
                    table: "t1".into(),
                    pk: pk(11),
                    values: vals(11, "bob", Some(3.0)),
                },
                TxnWriteOp::RowUpdate {
                    db: "db1".into(),
                    table: "t1".into(),
                    pk: pk(1),
                    sets: vec![
                        (1, SetVal::Val(ColValue::Bytes(b"updated".to_vec()))),
                        (2, SetVal::Val(ColValue::F64(9.5))),
                    ],
                },
                TxnWriteOp::RowDelete {
                    db: "db1".into(),
                    table: "t1".into(),
                    pk: pk(2),
                },
                TxnWriteOp::Put {
                    db: "db1".into(),
                    table: "kv".into(),
                    key: b"k1".to_vec(),
                    value: b"v1".to_vec(),
                },
                TxnWriteOp::Delete {
                    db: "db1".into(),
                    table: "kv".into(),
                    key: b"k0".to_vec(),
                },
            ];
            let n = e.apply_segment_txn(&ops).await.unwrap().unwrap();
            assert_eq!(n, ops.len() as u64);

            assert_eq!(
                e.table_get("db1", "kv", b"k1").await.unwrap().as_deref(),
                Some(b"v1".as_ref())
            );
            assert_eq!(e.table_get("db1", "kv", b"k0").await.unwrap(), None);
            assert_eq!(e.row_get("db1", "t1", &pk(2)).await.unwrap(), None);
            let updated = e.row_get("db1", "t1", &pk(1)).await.unwrap().unwrap();
            let cols =
                storage::row::decode_row(schema_of(&mut e).await.as_ref(), &updated).unwrap();
            assert_eq!(cols[1], ColValue::Bytes(b"updated".to_vec()));
            // Secondary index sees staged index updates.
            let eq = ColValue::Bytes(b"alice".to_vec());
            let hits = e
                .index_scan_local("db1", "t1", 0, Some(&eq), Some(&eq), 0)
                .await
                .unwrap();
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].0, pk(10));

            // Crash without flush: WAL v2 TxnCommit must replay the whole txn.
            std::mem::forget(e);
        }
        let mut e2 = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        assert_eq!(
            e2.table_get("db1", "kv", b"k1").await.unwrap().as_deref(),
            Some(b"v1".as_ref())
        );
        assert_eq!(e2.table_get("db1", "kv", b"k0").await.unwrap(), None);
        assert_eq!(e2.row_get("db1", "t1", &pk(2)).await.unwrap(), None);
        let schema = e2.get_schema("db1", "t1").await.unwrap().unwrap();
        for (id, name, score) in [(10, "alice", 2.0), (11, "bob", 3.0)] {
            let bytes = e2.row_get("db1", "t1", &pk(id)).await.unwrap().unwrap();
            let cols = storage::row::decode_row(&schema, &bytes).unwrap();
            assert_eq!(cols[1], ColValue::Bytes(name.as_bytes().to_vec()));
            assert_eq!(cols[2], ColValue::F64(score));
        }
        let bytes = e2.row_get("db1", "t1", &pk(1)).await.unwrap().unwrap();
        let cols = storage::row::decode_row(&schema, &bytes).unwrap();
        assert_eq!(cols[1], ColValue::Bytes(b"updated".to_vec()));
        assert_eq!(cols[2], ColValue::F64(9.5));
    });
}

#[test]
fn segment_transaction_error_rolls_back_and_uncommitted_wal_ignored() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        {
            let mut e = StorageEngine::open(opts(&root, WalMode::Strict))
                .await
                .unwrap();
            e.create_db("db1").await.unwrap();
            e.create_segment_table("db1", "t1", 16384).await.unwrap();
            e.set_schema("db1", "t1", &demo_schema(true)).await.unwrap();
            e.flush().await.unwrap();
            // Two rows with the same unique name in one staged txn -> error,
            // and nothing may be published.
            let ops = vec![
                TxnWriteOp::RowPut {
                    db: "db1".into(),
                    table: "t1".into(),
                    pk: pk(1),
                    values: vals(1, "dup", Some(1.0)),
                },
                TxnWriteOp::RowPut {
                    db: "db1".into(),
                    table: "t1".into(),
                    pk: pk(2),
                    values: vals(2, "dup", Some(2.0)),
                },
            ];
            let err = e.apply_segment_txn(&ops).await.unwrap_err();
            assert!(
                err.to_string().contains("duplicate key on unique"),
                "unexpected error: {err}"
            );
            assert_eq!(e.row_get("db1", "t1", &pk(1)).await.unwrap(), None);
            assert_eq!(e.row_get("db1", "t1", &pk(2)).await.unwrap(), None);

            // Write an uncommitted tagged WAL v2 record (txn_id=777, no commit
            // decision) directly, then crash: reopen must ignore it.
            e.create_segment_table("db1", "kv", 16384).await.unwrap();
            e.flush().await.unwrap();
            e.close().await.unwrap();
            let pkey = storage::keyspace::encode_string(b"bad");
            let mut w = storage::wal::WalWriter::open(&root, 0, WalMode::Strict, false).unwrap();
            w.append_put_v2("db1", "kv", &pkey, b"should-not-appear", 999_999, 777, 1)
                .unwrap();
            w.flush_and_sync().await.unwrap();
            drop(w);
        }
        let mut e2 = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        assert_eq!(
            e2.table_get("db1", "kv", b"bad").await.unwrap(),
            None,
            "uncommitted tagged WAL record must be ignored on replay"
        );
    });
}
