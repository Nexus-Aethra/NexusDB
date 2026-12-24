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

/// A failed MetaPage write during create_db must not leave the db visible in
/// memory: the catalog mirror only advances after the durable write succeeds,
/// and the retry must still work.
#[test]
fn create_db_write_failure_does_not_advance_mirror() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");
        let meta_pid = e.meta().read(0).expect("meta vpid mapped");
        e.meta().free_slot(0);
        assert!(
            e.create_db("app").await.is_err(),
            "create_db must fail when the MetaPage write fails"
        );
        assert!(
            !e.list_dbs().contains(&"app".to_string()),
            "failed create_db must not appear in the in-memory catalog"
        );

        e.meta().write(0, meta_pid);
        e.create_db("app").await.expect("retry create_db");
        e.close().await.expect("close");

        let e2 = StorageEngine::open(opts).await.expect("reopen");
        assert_eq!(e2.list_dbs(), vec!["app".to_string()]);
        e2.close().await.expect("close 2");
    });
}

/// A failed MetaPage write during drop_db must keep the db usable; the retry
/// then removes it durably.
#[test]
fn drop_db_write_failure_keeps_db_and_retries() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts.clone()).await.expect("open");
        e.create_db("app").await.expect("create db");
        e.create_table("app", "kv").await.expect("create table");
        let meta_pid = e.meta().read(0).expect("meta vpid mapped");
        e.meta().free_slot(0);
        assert!(
            e.drop_db("app").await.is_err(),
            "drop_db must fail when the MetaPage write fails"
        );
        assert!(
            e.list_dbs().contains(&"app".to_string()),
            "failed drop_db must keep the db in the in-memory catalog"
        );
        assert!(
            e.list_tables("app")
                .expect("list")
                .contains(&"kv".to_string()),
            "failed drop_db must keep the tables reachable"
        );

        e.meta().write(0, meta_pid);
        e.drop_db("app").await.expect("retry drop_db");
        e.close().await.expect("close");

        let e2 = StorageEngine::open(opts).await.expect("reopen");
        assert!(e2.list_dbs().is_empty(), "db must be gone after the retry");
        e2.close().await.expect("close 2");
    });
}

/// A failed MetaPage write must fail-stop mutations until the root is written
/// back on close; reopening then sees every committed table in the split
/// directory and none of the rolled-back one.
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

        // The directory root split and the rollback left the MetaPage root
        // stale: mutations must fail-stop until the root is persisted.
        e.meta().write(0, meta_pid);
        assert!(
            matches!(
                e.create_table("big", "after_retry").await,
                Err(storage::registry::RegistryError::ReplayRequired)
            ),
            "stale directory root must fail-stop new mutations"
        );
        // close() retries the directory root write-back and keeps the WAL.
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

/// A table BTree root split must reach the TableDirectory before anything is
/// flushed: the directory entry is the only durable pointer to the new root,
/// so a crash right after the split would otherwise reopen through the stale
/// left-half root and lose every key that moved into the right half.
#[test]
fn table_root_split_is_persisted_before_flush() {
    run_async(async move {
        let (_tmp, opts) = setup();
        let mut e = StorageEngine::open(opts).await.expect("open");
        e.create_db_with_page_size("small", 4096)
            .await
            .expect("create db");
        e.create_table("small", "kv").await.expect("create table");
        let initial = e
            .open_table("small", "kv")
            .await
            .expect("open table")
            .expect("table exists");
        let mut current = initial;
        let mut split_at = 0u32;
        for i in 0..4000u32 {
            let key = format!("key-{i:05}");
            e.table_put("small", "kv", key.as_bytes(), b"value")
                .await
                .expect("put");
            let now = e
                .open_table("small", "kv")
                .await
                .expect("open table")
                .expect("table exists");
            if now != current {
                current = now;
                split_at = i;
                break;
            }
        }
        assert_ne!(current, initial, "table btree must split within 4000 keys");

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
            "the directory must already point at the post-split root (split at key {split_at})"
        );

        // The key that triggered the split, and the first key, must both be
        // reachable through the persisted root without any flush/close.
        let split_key = format!("key-{split_at:05}");
        assert_eq!(
            e.table_get("small", "kv", split_key.as_bytes())
                .await
                .expect("get split key"),
            Some(b"value".to_vec())
        );
        assert_eq!(
            e.table_get("small", "kv", b"key-00000")
                .await
                .expect("get first key"),
            Some(b"value".to_vec())
        );
        e.close().await.expect("close");
    });
}
