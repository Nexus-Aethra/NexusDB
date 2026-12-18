//! Phase 1 integration tests: SegmentV2 table format (B+Tree index + segment data).

use std::ops::ControlFlow;

use storage::engine::OpenOptions;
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

fn meta_snapshot(e: &mut StorageEngine) -> Vec<(u64, storage::PidLocation)> {
    let mut v = e.pager_mut().meta_debug_iter();
    v.sort_by_key(|(vpid, _)| *vpid);
    v
}

#[test]
fn segment_kv_basic_overwrite_delete_and_scan() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts(tmp.path(), WalMode::Off))
            .await
            .unwrap();
        e.create_db("db1").await.unwrap();
        e.create_segment_table("db1", "t1", 16384).await.unwrap();

        // Basic put/get/exists.
        e.table_put("db1", "t1", b"k1", b"v1").await.unwrap();
        assert_eq!(
            e.table_get("db1", "t1", b"k1").await.unwrap().as_deref(),
            Some(b"v1".as_ref())
        );
        assert!(e.table_exists("db1", "t1", b"k1").await.unwrap());

        // Overwrite existing key must NOT write any LCB-Tree index/meta page.
        let before = meta_snapshot(&mut e);
        e.table_put("db1", "t1", b"k1", b"v2-longer-value")
            .await
            .unwrap();
        let after = meta_snapshot(&mut e);
        assert_eq!(
            before, after,
            "overwrite must not rewrite B+Tree index pages (meta snapshot unchanged)"
        );
        assert_eq!(
            e.table_get("db1", "t1", b"k1").await.unwrap().as_deref(),
            Some(b"v2-longer-value".as_ref())
        );

        // Delete -> logical tombstone (get/exists false), repeat delete false.
        assert!(e.table_delete("db1", "t1", b"k1").await.unwrap());
        assert_eq!(e.table_get("db1", "t1", b"k1").await.unwrap(), None);
        assert!(!e.table_exists("db1", "t1", b"k1").await.unwrap());
        assert!(!e.table_delete("db1", "t1", b"k1").await.unwrap());

        // Re-insert same key after delete.
        e.table_put("db1", "t1", b"k1", b"v3").await.unwrap();
        assert_eq!(
            e.table_get("db1", "t1", b"k1").await.unwrap().as_deref(),
            Some(b"v3".as_ref())
        );

        // Batch put / batch get.
        let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..300u32)
            .map(|i| {
                (
                    format!("batch-{i:04}").into_bytes(),
                    format!("value-{i:04}").into_bytes(),
                )
            })
            .collect();
        e.table_put_many("db1", "t1", &pairs).await.unwrap();
        let keys: Vec<&[u8]> = pairs.iter().map(|(k, _)| k.as_slice()).collect();
        let got = e.table_get_many("db1", "t1", &keys).await.unwrap();
        assert_eq!(got.len(), 300);
        for (i, v) in got.iter().enumerate() {
            assert_eq!(
                v.as_deref(),
                Some(format!("value-{i:04}").as_bytes()),
                "batch get #{i}"
            );
        }

        // Range/prefix scan with tombstone skipping + early Break.
        e.table_delete("db1", "t1", b"batch-0010").await.unwrap();
        let root = e.open_table("db1", "t1").await.unwrap().unwrap();
        let prefix = [storage::keyspace::KIND_STRING];
        let mut scanned: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut user_keys: Vec<Vec<u8>> = Vec::new();
        e.table_scan_prefix_engine("db1", "t1", root, &prefix, &mut |pk, val| {
            scanned.push((pk.to_vec(), val.to_vec()));
            if let Some(uk) = storage::keyspace::split_string(pk) {
                user_keys.push(uk.to_vec());
            }
            ControlFlow::Continue(())
        })
        .await
        .unwrap();
        // 300 batch keys - 1 tombstone + k1 = 300 live entries.
        assert_eq!(scanned.len(), 300);
        assert_eq!(user_keys.len(), 300);
        assert!(
            user_keys.iter().all(|k| k.as_slice() != b"batch-0010"),
            "tombstone must be skipped by scan"
        );
        // Physical key order is `[S][varint klen][key]`; must be monotonic.
        for w in scanned.windows(2) {
            assert!(w[0].0 < w[1].0, "physical scan order must be monotonic");
        }

        // Early Break in scan.
        let mut n = 0usize;
        e.table_scan_prefix_engine("db1", "t1", root, &prefix, &mut |_, _| {
            n += 1;
            if n >= 5 {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .await
        .unwrap();
        assert_eq!(n, 5);

        // Large value (>60 KiB inline limit) goes through extent manifest.
        let big: Vec<u8> = (0..150_000usize).map(|i| (i % 251) as u8).collect();
        e.table_put("db1", "t1", b"big", &big).await.unwrap();
        assert_eq!(
            e.table_get("db1", "t1", b"big").await.unwrap().as_deref(),
            Some(big.as_slice())
        );
        // Overwrite big with small value (old extent chain becomes dead).
        e.table_put("db1", "t1", b"big", b"small").await.unwrap();
        assert_eq!(
            e.table_get("db1", "t1", b"big").await.unwrap().as_deref(),
            Some(b"small".as_ref())
        );
    });
}

#[test]
fn segment_persist_reopen_and_tombstone_purge() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        {
            let mut e = StorageEngine::open(opts(tmp.path(), WalMode::Periodic))
                .await
                .unwrap();
            e.create_db("db1").await.unwrap();
            e.create_segment_table("db1", "t1", 16384).await.unwrap();
            for i in 0..50u32 {
                let k = format!("k{i:03}");
                let v = format!("v{i:03}");
                e.table_put("db1", "t1", k.as_bytes(), v.as_bytes())
                    .await
                    .unwrap();
            }
            let big: Vec<u8> = vec![0x5A; 130_000];
            e.table_put("db1", "t1", b"big", &big).await.unwrap();
            e.table_delete("db1", "t1", b"k005").await.unwrap();
            e.flush().await.unwrap();
            e.close().await.unwrap();
        }

        let mut e2 = StorageEngine::open(opts(tmp.path(), WalMode::Periodic))
            .await
            .unwrap();
        for i in 0..50u32 {
            let k = format!("k{i:03}");
            let got = e2.table_get("db1", "t1", k.as_bytes()).await.unwrap();
            if i == 5 {
                assert_eq!(got, None, "deleted key stays deleted after reopen");
            } else {
                assert_eq!(
                    got.as_deref(),
                    Some(format!("v{i:03}").as_bytes()),
                    "key {k} after reopen"
                );
            }
        }
        let big = e2.table_get("db1", "t1", b"big").await.unwrap().unwrap();
        assert_eq!(big, vec![0x5A; 130_000]);

        // Purge tombstones removes the B+Tree key and frees the handle.
        let purged = e2.purge_segment_tombstones("db1", "t1").await.unwrap();
        assert_eq!(purged, 1);
        let (_, free_before, _) = e2.segment_stats("db1").await.unwrap();
        assert!(free_before >= 1, "purged handle should be on free-list");
        e2.table_put("db1", "t1", b"new-key", b"nv").await.unwrap();
        let (_, free_after, _) = e2.segment_stats("db1").await.unwrap();
        assert_eq!(
            free_after,
            free_before - 1,
            "new key should reuse freed data_id"
        );
        e2.flush().await.unwrap();
        e2.close().await.unwrap();
    });
}

#[test]
fn wal_replay_does_not_alias_recycled_data_id_after_purge() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        {
            let mut e = StorageEngine::open(opts(&root, WalMode::Strict))
                .await
                .unwrap();
            e.create_db("db1").await.unwrap();
            e.create_segment_table("db1", "t1", 16384).await.unwrap();
            e.flush().await.unwrap();
            e.table_put("db1", "t1", b"old-key", b"old-value")
                .await
                .unwrap();
            assert!(e.table_delete("db1", "t1", b"old-key").await.unwrap());
            assert_eq!(e.purge_segment_tombstones("db1", "t1").await.unwrap(), 1);
            let (_, free_before, _) = e.segment_stats("db1").await.unwrap();
            assert!(free_before >= 1);
            e.table_put("db1", "t1", b"new-key", b"new-value")
                .await
                .unwrap();
            let (_, free_after, _) = e.segment_stats("db1").await.unwrap();
            assert_eq!(free_after, free_before - 1, "data_id must be recycled");
            e.wal_barrier().await.unwrap();
            std::mem::forget(e);
        }

        let mut e2 = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        assert_eq!(e2.table_get("db1", "t1", b"old-key").await.unwrap(), None);
        assert_eq!(
            e2.table_get("db1", "t1", b"new-key")
                .await
                .unwrap()
                .as_deref(),
            Some(b"new-value".as_ref())
        );
        e2.close().await.unwrap();
    });
}

#[test]
fn dropped_table_does_not_alias_recycled_handle_after_crash() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        {
            let mut e = StorageEngine::open(opts(&root, WalMode::Strict))
                .await
                .unwrap();
            e.create_db("db1").await.unwrap();
            e.create_segment_table("db1", "t1", 16384).await.unwrap();
            e.flush().await.unwrap();
            e.table_put("db1", "t1", b"old-key", b"old-value")
                .await
                .unwrap();
            assert!(e.drop_table("db1", "t1").await.unwrap());
            e.create_segment_table("db1", "t2", 16384).await.unwrap();
            e.table_put("db1", "t2", b"new-key", b"new-value")
                .await
                .unwrap();
            e.wal_barrier().await.unwrap();
            std::mem::forget(e);
        }

        let mut e2 = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        assert!(e2.open_table("db1", "t1").await.unwrap().is_none());
        assert_eq!(
            e2.table_get("db1", "t2", b"new-key")
                .await
                .unwrap()
                .as_deref(),
            Some(b"new-value".as_ref())
        );
        e2.close().await.unwrap();
    });
}

#[test]
fn segment_wal_v2_crash_recovery() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        {
            let mut e = StorageEngine::open(opts(&root, WalMode::Strict))
                .await
                .unwrap();
            e.create_db("db1").await.unwrap();
            e.create_segment_table("db1", "t1", 16384).await.unwrap();
            // Persist DDL metadata (production manager flushes after DDL).
            e.flush().await.unwrap();
            for i in 0..30u32 {
                let k = format!("k{i:03}");
                let v = format!("wal-v{i:03}");
                e.table_put("db1", "t1", k.as_bytes(), v.as_bytes())
                    .await
                    .unwrap();
            }
            e.table_delete("db1", "t1", b"k007").await.unwrap();
            e.table_put("db1", "t1", b"k001", b"updated-via-wal")
                .await
                .unwrap();
            e.wal_barrier().await.unwrap();
            // Simulate kill -9: no flush, no close.
            std::mem::forget(e);
        }
        // Reopen: WAL v2 replay must restore segment records, handle mapping,
        // and B+Tree index entries.
        let mut e2 = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        for i in 0..30u32 {
            let k = format!("k{i:03}");
            let got = e2.table_get("db1", "t1", k.as_bytes()).await.unwrap();
            match i {
                7 => assert_eq!(got, None, "WAL delete replay"),
                1 => assert_eq!(got.as_deref(), Some(b"updated-via-wal".as_ref())),
                _ => assert_eq!(
                    got.as_deref(),
                    Some(format!("wal-v{i:03}").as_bytes()),
                    "WAL v2 replay key {k}"
                ),
            }
        }
        e2.close().await.unwrap();
        // Reopen after clean close: no duplicate/lost records.
        let mut e3 = StorageEngine::open(opts(&root, WalMode::Strict))
            .await
            .unwrap();
        assert_eq!(
            e3.table_get("db1", "t1", b"k002").await.unwrap().as_deref(),
            Some(b"wal-v002".as_ref())
        );
        assert_eq!(e3.table_get("db1", "t1", b"k007").await.unwrap(), None);
    });
}

#[test]
fn segment_gc_drop_cleanup_and_page_size_validation() {
    run_async(async move {
        let tmp = tempfile::tempdir().unwrap();
        let mut e = StorageEngine::open(opts(tmp.path(), WalMode::Off))
            .await
            .unwrap();
        e.create_db("db1").await.unwrap();

        // A table cannot override its db's immutable page size.
        let err = e
            .create_segment_table("db1", "t4k", 4096)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("does not match db page size"),
            "unexpected error: {err}"
        );
        e.create_segment_table("db1", "t1", 16384).await.unwrap();

        // Write > 8 MiB of overwritten values to rotate at least one segment.
        let big: Vec<u8> = vec![0x33; 120_000];
        for _ in 0..75 {
            e.table_put("db1", "t1", b"hot", &big).await.unwrap();
        }
        let (seg_before, _, _) = e.segment_stats("db1").await.unwrap();
        assert!(
            seg_before >= 2,
            "should have rotated segments: {seg_before}"
        );
        let stats = e.compact_segment_store("db1").await.unwrap();
        assert!(
            stats.segments_removed + stats.segments_compacted >= 1,
            "gc should reclaim dead segments: {stats:?}"
        );
        let (seg_after, _, _) = e.segment_stats("db1").await.unwrap();
        assert!(
            seg_after < seg_before,
            "segment count {seg_before} -> {seg_after}"
        );
        assert_eq!(
            e.table_get("db1", "t1", b"hot").await.unwrap().as_deref(),
            Some(big.as_slice()),
            "live value survives gc"
        );

        // Drop table cleanup frees handles; GC then reclaims all dead data.
        for i in 0..20u32 {
            let k = format!("drop-{i}");
            e.table_put("db1", "t1", k.as_bytes(), b"x").await.unwrap();
        }
        e.flush().await.unwrap();
        assert!(e.drop_table("db1", "t1").await.unwrap());
        let (_, free_after_drop, _) = e.segment_stats("db1").await.unwrap();
        assert!(
            free_after_drop >= 20,
            "drop_table cleanup should free handles, got {free_after_drop}"
        );
        let _ = e.compact_segment_store("db1").await.unwrap();
    });
}
