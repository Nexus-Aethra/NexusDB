//! Fail-stop and replay regressions for split/root write-back failures.

use std::path::Path;

use crate::engine::{OpenOptions, StorageEngine};
use crate::registry::RegistryError;
use crate::types::{IoBackend, IoBackendConfig, PAGE_SIZE};
use crate::vector_table::VectorIndexType;
use crate::wal::{WalMode, WalWriter};

fn run_async<F>(f: F) -> F::Output
where
    F: std::future::Future<Output = ()> + 'static,
{
    let rt = scheduler::SchedHandle::new(scheduler::Scheduler::new());
    rt.set_current();
    let h = scheduler::spawn_on(&rt, f);
    let _ = rt.clone().drive_blocking(100_000);
    pollster::block_on(h).unwrap()
}

fn opts(root: &Path, mode: WalMode) -> OpenOptions {
    OpenOptions {
        block_root: root.to_path_buf(),
        block_dir: Some(root.to_path_buf()),
        db_name: None,
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 4,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: mode,
    }
}

/// A real publish failure (directory entry missing when a split root is
/// written back) must flag replay, refuse every mutation, keep the WAL across
/// close, and let replay rebuild the whole transaction after restoring the
/// catalog.
#[test]
fn publish_failure_fails_stop_and_replay_restores_the_txn() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut engine = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .expect("open");
        engine
            .create_db_with_page_size("app", 4096)
            .await
            .expect("create db");
        engine
            .create_table("app", "kv")
            .await
            .expect("create table");
        let entry = {
            let (pager, db) = engine.pager_and_db("app").expect("pager+db");
            db.table_dir
                .get_table_entry(pager, "kv")
                .await
                .expect("lookup")
                .expect("table entry")
        };
        {
            let (pager, db) = engine.pager_and_db("app").expect("pager+db");
            // Remove only the durable directory entry; the in-memory cache
            // still lets the transaction stage and start publishing.
            assert!(
                db.table_dir
                    .drop_table(pager, "kv")
                    .await
                    .expect("drop dir entry")
            );
        }

        let ops: Vec<crate::segment_txn::TxnWriteOp> = (0..400u32)
            .map(|i| crate::segment_txn::TxnWriteOp::Put {
                db: "app".into(),
                table: "kv".into(),
                key: format!("key-{i:05}").into_bytes(),
                value: format!("val-{i:05}").into_bytes(),
            })
            .collect();
        let err = engine
            .apply_segment_txn(&ops)
            .await
            .expect_err("publish must fail when the directory entry is gone");
        assert!(
            matches!(err, RegistryError::TxnCommittedButPublishFailed { .. }),
            "unexpected error: {err:?}"
        );
        assert!(engine.replay_required());

        // Fail-stop across every mutation family.
        assert!(matches!(
            engine.table_put("app", "kv", b"extra", b"v").await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine.table_delete("app", "kv", b"key-00000").await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine.create_table("app", "other").await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine.drop_table("app", "kv").await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine.create_db("another").await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine.drop_db("app").await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine
                .create_vector_table("app", "vec", VectorIndexType::Flat)
                .await,
            Err(RegistryError::ReplayRequired)
        ));

        // Restore the directory entry so reopen can load the table and replay.
        {
            let (pager, db) = engine.pager_and_db("app").expect("pager+db");
            let new_root =
                crate::btree::btree_insert(pager, db.table_dir.root_vpid, b"kv", &entry.encode())
                    .await
                    .expect("restore directory entry");
            assert!(new_root.is_none());
        }
        engine.close().await.expect("close");
        assert!(
            !WalWriter::existing_segments(&root, 0)
                .expect("segments")
                .is_empty(),
            "close must keep the WAL that holds the committed txn"
        );

        let mut reopened = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .expect("reopen");
        for i in 0..400u32 {
            let key = format!("key-{i:05}");
            let got = reopened
                .table_get("app", "kv", key.as_bytes())
                .await
                .expect("get");
            assert_eq!(
                got,
                Some(format!("val-{i:05}").into_bytes()),
                "key {key} missing after replay"
            );
        }
        reopened.close().await.expect("close 2");
    });
}

/// Closing with replay pending must fsync the active (unsealed) WAL segment
/// before keeping it: otherwise a delete still buffered in the writer is lost
/// while pager.flush persisted it, and replaying the older put resurrects the
/// key.
#[test]
fn close_syncs_active_wal_segment_before_retaining_it() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut engine = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .expect("open");
        engine.create_db("app").await.expect("create db");
        engine
            .create_table("app", "kv")
            .await
            .expect("create table");
        engine.flush().await.expect("flush ddl");
        engine
            .table_put("app", "kv", b"k", b"v")
            .await
            .expect("put");
        engine.wal_barrier().await.expect("barrier put");
        engine.wal_seal().expect("seal put segment");
        assert!(
            engine
                .table_delete("app", "kv", b"k")
                .await
                .expect("delete")
        );
        engine.registry.replay_required = true;
        engine.close().await.expect("close");

        let mut reopened = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .expect("reopen");
        assert_eq!(
            reopened.table_get("app", "kv", b"k").await.expect("get"),
            None,
            "replay must not resurrect a key whose delete sat in the active segment"
        );
        reopened.close().await.expect("close 2");
    });
}

/// A sealed WAL segment must not be dropped while replay is pending, even when
/// the pager reports everything flushed.
#[test]
fn sealed_wal_is_kept_while_replay_is_required() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut engine = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .expect("open");
        engine.create_db("app").await.expect("create db");
        engine
            .create_table("app", "kv")
            .await
            .expect("create table");
        engine
            .table_put("app", "kv", b"k", b"v")
            .await
            .expect("put");
        engine.wal_barrier().await.expect("barrier");
        engine.flush().await.expect("flush");
        engine.wal_seal().expect("seal");
        let sealed_before = engine.wal_sealed_bytes();
        assert!(sealed_before > 0, "a sealed segment must exist");

        engine.registry.replay_required = true;
        engine
            .wal_drop_sealed_if_meta_flushed()
            .expect("drop attempt");
        assert_eq!(
            engine.wal_sealed_bytes(),
            sealed_before,
            "sealed segments must survive while a committed txn needs replay"
        );
        engine.close().await.expect("close");
    });
}

/// persist_table_root retries once after a transient directory update
/// failure; two consecutive failures must fail-stop instead of silently
/// leaving the catalog on the pre-split root.
#[test]
fn persist_table_root_retries_once_then_fails_stop() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut engine = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .expect("open");
        engine
            .create_db_with_page_size("app", 4096)
            .await
            .expect("create db");
        let root_a = engine.create_table("app", "a").await.expect("table a");
        engine.registry.fail_table_root_updates = 1;
        let new_root = root_a + 100;
        engine
            .registry
            .persist_table_root(&mut engine.pager, "app", "a", new_root)
            .await
            .expect("retry should succeed");
        assert!(!engine.replay_required());

        let root_b = engine.create_table("app", "b").await.expect("table b");
        engine.registry.fail_table_root_updates = 2;
        let err = engine
            .registry
            .persist_table_root(&mut engine.pager, "app", "b", root_b + 100)
            .await
            .expect_err("both attempts fail");
        assert!(
            matches!(err, RegistryError::TableDir(_)),
            "unexpected error: {err:?}"
        );
        assert!(engine.replay_required());
        let cached = engine
            .table_entry("app", "b")
            .await
            .expect("cache lookup")
            .expect("cached entry");
        assert_eq!(
            cached.root_vpid,
            root_b + 100,
            "in-process reads must stay on the new root"
        );
        engine.close().await.expect("close");
    });
}

/// A non-transactional table_put that splits the btree when the directory
/// entry is missing must fail-stop, mirror the new root, and replay the WAL
/// record after the catalog is restored.
#[test]
fn non_txn_split_root_failure_fails_stop_and_replays() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut engine = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .expect("open");
        engine
            .create_db_with_page_size("app", 4096)
            .await
            .expect("create db");
        engine
            .create_table("app", "kv")
            .await
            .expect("create table");
        let entry = {
            let (pager, db) = engine.pager_and_db("app").expect("pager+db");
            db.table_dir
                .get_table_entry(pager, "kv")
                .await
                .expect("lookup")
                .expect("entry")
        };
        {
            let (pager, db) = engine.pager_and_db("app").expect("pager+db");
            assert!(
                db.table_dir
                    .drop_table(pager, "kv")
                    .await
                    .expect("drop dir entry")
            );
        }

        let mut keys = Vec::new();
        let failed_key;
        loop {
            let key = format!("key-{:05}", keys.len());
            match engine.table_put("app", "kv", key.as_bytes(), b"v").await {
                Ok(()) => keys.push(key),
                Err(RegistryError::TableNotFound(..)) => {
                    failed_key = key;
                    break;
                }
                Err(e) => panic!("unexpected split failure: {e:?}"),
            }
            assert!(keys.len() < 2000, "table_put never split the root");
        }
        assert!(engine.replay_required());
        assert!(matches!(
            engine.table_put("app", "kv", b"later", b"v").await,
            Err(RegistryError::ReplayRequired)
        ));
        {
            let (pager, db) = engine.pager_and_db("app").expect("pager+db");
            let new_root =
                crate::btree::btree_insert(pager, db.table_dir.root_vpid, b"kv", &entry.encode())
                    .await
                    .expect("restore directory entry");
            assert!(new_root.is_none());
        }
        engine.close().await.expect("close");

        let mut reopened = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .expect("reopen");
        for key in keys.iter().chain(std::iter::once(&failed_key)) {
            assert_eq!(
                reopened
                    .table_get("app", "kv", key.as_bytes())
                    .await
                    .expect("get"),
                Some(b"v".to_vec()),
                "key {key} missing after replay"
            );
        }
        reopened.close().await.expect("close 2");
    });
}

/// close() must sync the WAL tail before any fallible flush step, so an early
/// error return cannot lose a buffered delete and let replay resurrect a key.
#[test]
fn close_barrier_survives_an_early_flush_error() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut engine = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .expect("open");
        engine.create_db("app").await.expect("create db");
        engine
            .create_table("app", "kv")
            .await
            .expect("create table");
        engine.flush().await.expect("flush ddl");
        engine
            .table_put("app", "kv", b"k", b"v")
            .await
            .expect("put");
        engine.wal_barrier().await.expect("barrier put");
        engine.wal_seal().expect("seal put segment");
        assert!(
            engine
                .table_delete("app", "kv", b"k")
                .await
                .expect("delete")
        );

        // Force close() to fail in persist_all_table_dir_roots after the
        // leading barrier: free the MetaPage mapping and pretend the db
        // directory root moved.
        let meta_pid = engine.meta().read(0).expect("meta vpid mapped");
        let original_root = engine
            .registry
            .open_db("app")
            .expect("db handle")
            .table_dir
            .root_vpid;
        engine.meta().free_slot(0);
        engine
            .registry
            .open_db("app")
            .expect("db handle")
            .table_dir
            .root_vpid = original_root + 100;
        assert!(
            engine.close().await.is_err(),
            "close must surface the MetaPage write failure"
        );
        let _ = meta_pid;

        // Deleting the fake in-memory root change never reached disk; the
        // active WAL segment retained by the early error must still contain
        // the synced delete.
        let mut reopened = StorageEngine::open(opts(&root, WalMode::Periodic))
            .await
            .expect("reopen");
        assert_eq!(
            reopened.table_get("app", "kv", b"k").await.expect("get"),
            None,
            "close must sync the active WAL segment before flushing can fail"
        );
        reopened.close().await.expect("close 2");
    });
}

/// A failed directory-root write-back during flush() (persist_all) must
/// fail-stop further mutations.
#[test]
fn failed_flush_dir_root_write_marks_replay_required() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut engine = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .expect("open");
        engine.create_db("app").await.expect("create db");
        engine
            .create_table("app", "kv")
            .await
            .expect("create table");
        let meta_pid = engine.meta().read(0).expect("meta vpid mapped");
        let original_root = engine
            .registry
            .open_db("app")
            .expect("db handle")
            .table_dir
            .root_vpid;
        engine.meta().free_slot(0);
        engine
            .registry
            .open_db("app")
            .expect("db handle")
            .table_dir
            .root_vpid = original_root + 1;
        engine
            .flush()
            .await
            .expect_err("flush must fail when the directory root cannot be written");
        assert!(engine.replay_required());
        assert!(matches!(
            engine.table_put("app", "kv", b"k", b"v").await,
            Err(RegistryError::ReplayRequired)
        ));

        // Restore the mapping/root so close can finish cleanly.
        engine
            .registry
            .open_db("app")
            .expect("db handle")
            .table_dir
            .root_vpid = original_root;
        engine.meta().write(0, meta_pid);
        engine.close().await.expect("close");
    });
}

/// Low-level and maintenance writers must also fail-stop while replay is
/// pending.
#[test]
fn replay_required_guards_low_level_and_maintenance_writers() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut engine = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .expect("open");
        engine.create_db("app").await.expect("create db");
        engine
            .create_table("app", "kv")
            .await
            .expect("create table");
        engine.registry.replay_required = true;

        assert!(engine.put([0u8; PAGE_SIZE]).await.is_err());
        assert!(matches!(
            engine.create_table_directory().await,
            Err(crate::table_directory::TableDirError::PageOp(_))
        ));
        assert!(matches!(
            engine.maybe_segment_maintenance().await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine.run_segment_maintenance().await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine.compact_segment_store("app").await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine.purge_segment_tombstones("app", "kv").await,
            Err(RegistryError::ReplayRequired)
        ));
        assert!(matches!(
            engine.ensure_table("app", "fresh").await,
            Err(RegistryError::ReplayRequired)
        ));
        engine.close().await.expect("close");
    });
}

/// With WAL disabled there is no TxnCommit to replay, so a publish failure is
/// reported as partially applied (not as replayable), while the failed catalog
/// write-back still fail-stops mutations until reopen.
#[test]
fn publish_failure_without_wal_reports_partial_apply() {
    run_async(async {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let mut engine = StorageEngine::open(opts(&root, WalMode::Off))
            .await
            .expect("open");
        engine
            .create_db_with_page_size("app", 4096)
            .await
            .expect("create db");
        engine
            .create_table("app", "kv")
            .await
            .expect("create table");
        {
            let (pager, db) = engine.pager_and_db("app").expect("pager+db");
            assert!(
                db.table_dir
                    .drop_table(pager, "kv")
                    .await
                    .expect("drop dir entry")
            );
        }
        let ops: Vec<crate::segment_txn::TxnWriteOp> = (0..400u32)
            .map(|i| crate::segment_txn::TxnWriteOp::Put {
                db: "app".into(),
                table: "kv".into(),
                key: format!("key-{i:05}").into_bytes(),
                value: format!("val-{i:05}").into_bytes(),
            })
            .collect();
        let err = engine
            .apply_segment_txn(&ops)
            .await
            .expect_err("publish must fail");
        assert!(
            matches!(err, RegistryError::TxnPartiallyApplied { .. }),
            "unexpected error: {err:?}"
        );
        assert!(engine.replay_required());
        assert!(matches!(
            engine.table_put("app", "kv", b"k", b"v").await,
            Err(RegistryError::ReplayRequired)
        ));
        engine.close().await.expect("close");
    });
}
