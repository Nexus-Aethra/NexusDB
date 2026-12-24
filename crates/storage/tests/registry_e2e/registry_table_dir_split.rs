use super::helpers::setup;
use super::*;

/// A `TableDirectory` is a real btree: once enough tables exist its root leaf
/// splits and the directory adopts a new internal root. That root used to live
/// only in `DbHandle::table_dir`, so a reopen started at the old (left-half)
/// leaf and silently lost every table in the right half of the catalog.
#[test]
fn table_directory_root_split_persists_across_reopen() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut expected = Vec::new();
        let split_root;
        {
            let mut e = StorageEngine::open(opts.clone()).await.expect("open 1");
            e.create_db_with_page_size("big", 4096)
                .await
                .expect("create db");
            let initial_root = e.open_db("big").expect("db handle").table_dir.root_vpid;
            let mut root = initial_root;
            let mut i = 0u32;
            while root == initial_root && i < 600 {
                let name = format!("t{i:04}");
                e.create_table("big", &name).await.expect("create table");
                expected.push(name);
                root = e.open_db("big").expect("db handle").table_dir.root_vpid;
                i += 1;
            }
            assert_ne!(
                root, initial_root,
                "table directory leaf must split within 600 tables"
            );
            split_root = root;

            let last = expected.last().expect("last table").clone();
            e.table_put("big", &last, b"k", b"v").await.expect("put");
            e.flush().await.expect("flush");
            e.close().await.expect("close 1");
        }

        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        assert_eq!(
            e2.open_db("big").expect("db handle").table_dir.root_vpid,
            split_root,
            "MetaPage must point at the post-split directory root"
        );
        let listed = e2.list_tables("big").expect("list tables");
        assert_eq!(
            listed.len(),
            expected.len(),
            "no table may be lost across reopen"
        );
        for name in &expected {
            assert!(listed.contains(name), "table {name} missing after reopen");
        }
        let last = expected.last().expect("last table").clone();
        assert_eq!(
            e2.table_get("big", &last, b"k").await.expect("get"),
            Some(b"v".to_vec()),
            "right-half table must stay reachable after reopen"
        );
        e2.close().await.expect("close 2");
    });
}

/// A failed MetaPage write must leave the recorded root unchanged (so the
/// write-back stays retryable) and must not leave a half-created table behind.
#[test]
fn table_directory_root_write_failure_is_retryable() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");
        e.create_db_with_page_size("big", 4096)
            .await
            .expect("create db");
        let meta_pid = e.meta().read(0).expect("meta vpid mapped");
        // Tombstone META_VPID so only MetaPage writes fail; the directory can
        // still split and every other page write succeeds.
        e.meta().free_slot(0);

        let mut created = Vec::new();
        let mut failed_name = None;
        for i in 0..600u32 {
            let name = format!("t{i:04}");
            match e.create_table("big", &name).await {
                Ok(_) => created.push(name),
                Err(_) => {
                    failed_name = Some(name);
                    break;
                }
            }
        }
        let failed = failed_name.expect("directory split must make the MetaPage write fail");
        assert!(
            !e.list_tables("big").expect("list").contains(&failed),
            "failed create must be rolled back from the in-memory catalog"
        );

        // Restore META_VPID; the next catalog mutation retries the write-back.
        e.meta().write(0, meta_pid);
        e.create_table("big", "after_retry")
            .await
            .expect("retry create");
        created.push("after_retry".to_string());
        e.close().await.expect("close");

        let mut e2 = StorageEngine::open(opts).await.expect("reopen");
        let listed = e2.list_tables("big").expect("list after reopen");
        assert_eq!(
            listed.len(),
            created.len(),
            "every successful table must survive reopen"
        );
        for name in &created {
            assert!(listed.contains(name), "table {name} missing after reopen");
        }
        assert!(!listed.contains(&failed), "failed table must stay absent");
        e2.close().await.expect("close 2");
    });
}
