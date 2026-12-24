//! Regression: every btree that can allocate a new root must persist it.
//!
//! A split moves keys into a new right page and may allocate a new root. The
//! durable pointer to that root lives in the parent structure (the table
//! directory for a table btree, the MetaPage for a directory). Losing the
//! write-back silently makes the right half unreachable after reopen, and a
//! batch or transaction that fails half-way must not strand roots either.

use storage::engine::OpenOptions;
use storage::segment_txn::TxnWriteOp;
use storage::wal::WalMode;
use storage::{IoBackend, IoBackendConfig, StorageEngine};

mod common;

use common::run_async;

fn opts(root: &std::path::Path, wal_mode: WalMode) -> OpenOptions {
    OpenOptions {
        block_root: root.to_path_buf(),
        block_dir: Some(root.to_path_buf()),
        db_name: None,
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode,
    }
}

/// The directory entry must already point at the post-split root before any
/// flush, and every key of a multi-split batch must stay readable afterwards.
#[test]
fn mset_splits_persist_before_flush_and_survive_reopen() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut e = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .expect("open");
        e.create_db_with_page_size("small", 4096)
            .await
            .expect("create db");
        e.create_table("small", "kv").await.expect("create table");

        let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..800u32)
            .map(|i| {
                (
                    format!("key-{i:05}").into_bytes(),
                    format!("value-{i:05}").into_bytes(),
                )
            })
            .collect();
        e.table_put_many("small", "kv", &pairs).await.expect("mset");

        let current = e
            .open_table("small", "kv")
            .await
            .expect("open table")
            .expect("table exists");
        let entry = {
            let (pager, db) = e.pager_and_db("small").expect("pager+db");
            db.table_dir
                .get_table_entry(pager, "kv")
                .await
                .expect("directory lookup")
                .expect("table entry")
        };
        assert_eq!(
            entry.root_vpid, current,
            "every split inside the batch must write its new root back"
        );

        e.flush().await.expect("flush");
        e.close().await.expect("close");

        let mut e2 = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .expect("reopen");
        for (key, value) in &pairs {
            assert_eq!(
                e2.table_get("small", "kv", key).await.expect("get"),
                Some(value.clone()),
                "key {:?} lost after reopen",
                String::from_utf8_lossy(key)
            );
        }
        e2.close().await.expect("close 2");
    });
}

/// A staged transaction publishes many index entries; the splits it triggers
/// must be persisted the same way, otherwise a reopen loses the right half.
#[test]
fn txn_splits_persist_and_survive_reopen() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut e = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .expect("open");
        e.create_db_with_page_size("small", 4096)
            .await
            .expect("create db");
        e.create_table("small", "kv").await.expect("create table");

        let ops: Vec<TxnWriteOp> = (0..400u32)
            .map(|i| TxnWriteOp::Put {
                db: "small".into(),
                table: "kv".into(),
                key: format!("key-{i:05}").into_bytes(),
                value: format!("value-{i:05}").into_bytes(),
            })
            .collect();
        e.apply_segment_txn(&ops).await.expect("txn").expect("id");

        let current = e
            .open_table("small", "kv")
            .await
            .expect("open table")
            .expect("table exists");
        let entry = {
            let (pager, db) = e.pager_and_db("small").expect("pager+db");
            db.table_dir
                .get_table_entry(pager, "kv")
                .await
                .expect("directory lookup")
                .expect("table entry")
        };
        assert_eq!(
            entry.root_vpid, current,
            "transaction publish must persist the post-split root"
        );

        e.flush().await.expect("flush");
        e.close().await.expect("close");

        let mut e2 = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .expect("reopen");
        for i in 0..400u32 {
            let key = format!("key-{i:05}");
            assert_eq!(
                e2.table_get("small", "kv", key.as_bytes())
                    .await
                    .expect("get"),
                Some(format!("value-{i:05}").into_bytes()),
                "key {key} lost after reopen"
            );
        }
        e2.close().await.expect("close 2");
    });
}

/// Secondary indexes live in the same table btree as rows, so a SQL workload
/// that splits the tree must keep both the rows and the index entries after
/// reopen. This covers the SQL index structure explicitly (rows go through
/// `put_physical`, i.e. the same unified root write-back).
#[test]
fn sql_rows_and_secondary_index_survive_split_and_reopen() {
    run_async(async move {
        use storage::row::ColValue;
        use storage::schema::{ColType, Column, TableSchema};

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let schema = TableSchema::new(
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
            ],
            0,
            &[1],
            &[],
            &[],
            &[],
            &[],
        )
        .expect("schema");
        {
            let mut e = StorageEngine::open(opts(&root, WalMode::Off))
                .await
                .expect("open");
            e.create_db_with_page_size("small", 4096)
                .await
                .expect("create db");
            e.create_table("small", "rows").await.expect("create table");
            e.set_schema("small", "rows", &schema)
                .await
                .expect("set schema");
            for i in 0..400i64 {
                let pk = i.to_be_bytes().to_vec();
                let values = vec![
                    ColValue::I64(i),
                    ColValue::Bytes(format!("name-{i:04}").into_bytes()),
                ];
                e.row_put("small", "rows", &pk, &values)
                    .await
                    .expect("row put");
            }
            e.flush().await.expect("flush");
            e.close().await.expect("close");
        }

        let mut e2 = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .expect("reopen");
        let eq = ColValue::Bytes(b"name-0399".to_vec());
        let hits = e2
            .index_scan_local("small", "rows", 0, Some(&eq), Some(&eq), 0)
            .await
            .expect("index scan");
        assert_eq!(hits.len(), 1, "index entry for the last row must survive");
        assert_eq!(hits[0].0, 399i64.to_be_bytes().to_vec());
        let schema = e2
            .get_schema("small", "rows")
            .await
            .expect("get schema")
            .expect("schema exists");
        let row = e2
            .row_get("small", "rows", 399i64.to_be_bytes().as_ref())
            .await
            .expect("row get")
            .expect("row exists");
        let cols = storage::row::decode_row(&schema, &row).expect("decode");
        assert_eq!(cols[0], ColValue::I64(399));
        // Every index entry must still point at an existing row.
        let all = e2
            .index_scan_keys_local("small", "rows", 0, None, None, 0)
            .await
            .expect("full index scan");
        assert_eq!(all.len(), 400, "all index entries must survive");
        for (_, pk) in &all {
            assert!(
                e2.row_get("small", "rows", pk)
                    .await
                    .expect("get")
                    .is_some(),
                "index entry points at a missing row"
            );
        }
        e2.close().await.expect("close 2");
    });
}
