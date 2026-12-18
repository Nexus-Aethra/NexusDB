//! Phase 2 integration tests: SQL rows/secondary indexes, collections,
//! transactional staging (WAL v2 TxnCommit), background maintenance, drop db.

use std::sync::Arc;

use storage::engine::OpenOptions;
use storage::row::{ColValue, SetVal};
use storage::schema::{ColType, Column, TableSchema};
use storage::segment_txn::TxnWriteOp;
use storage::wal::WalMode;
use storage::{IoBackend, IoBackendConfig, StorageEngine};

mod common;
use common::run_async;

fn opts(root: &std::path::Path, wal_mode: WalMode) -> OpenOptions {
    OpenOptions {
        block_root: root.to_path_buf(),
        block_dir: None,
        db_name: Some("default".to_string()),
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode,
    }
}

fn demo_schema(unique_name: bool) -> TableSchema {
    TableSchema::new(
        vec![
            Column {
                name: "id".into(),
                ty: ColType::I64,
                nullable: false,
                default: None,
            },
            Column {
                name: "name".into(),
                ty: ColType::Str,
                nullable: false,
                default: None,
            },
            Column {
                name: "score".into(),
                ty: ColType::F64,
                nullable: true,
                default: None,
            },
            Column {
                name: "note".into(),
                ty: ColType::Str,
                nullable: true,
                default: None,
            },
        ],
        0,
        if unique_name { &[2] } else { &[1, 2] },
        if unique_name { &[1] } else { &[] },
        &[],
        &[],
        &[],
    )
    .unwrap()
}

fn vals(id: i64, name: &str, score: Option<f64>) -> Vec<ColValue> {
    vec![
        ColValue::I64(id),
        ColValue::Bytes(name.as_bytes().to_vec()),
        score.map(ColValue::F64).unwrap_or(ColValue::Null),
        ColValue::Null,
    ]
}

fn pk(id: i64) -> Vec<u8> {
    storage::keyspace::encode_idx(id).to_vec()
}

async fn setup_sql(e: &mut StorageEngine) -> Arc<TableSchema> {
    e.create_db("db1").await.unwrap();
    e.create_segment_table("db1", "t1", 16384).await.unwrap();
    e.set_schema("db1", "t1", &demo_schema(false))
        .await
        .unwrap();
    e.get_schema("db1", "t1").await.unwrap().unwrap()
}

fn tagged(p: &[u8]) -> Vec<u8> {
    let mut v = vec![0x01u8];
    v.extend_from_slice(p);
    v
}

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

async fn schema_of(e: &mut StorageEngine) -> Arc<TableSchema> {
    e.get_schema("db1", "t1").await.unwrap().unwrap()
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
            let pkey = storage::keyspace::encode_string(b"bad");
            let mut w = storage::wal::WalWriter::open(&root, 0, WalMode::Strict, false).unwrap();
            w.append_put_v2("db1", "kv", &pkey, b"should-not-appear", 999_999, 777, 1)
                .unwrap();
            w.flush_and_sync().await.unwrap();
            drop(w);
            std::mem::forget(e);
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
