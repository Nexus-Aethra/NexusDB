//! B+Tree VectorRef directory integration tests.

use std::ops::ControlFlow;
use std::path::Path;

use storage::btree::btree_lookup;
use storage::engine::OpenOptions;
use storage::segment_table::{
    SegmentBackend, SegmentError, VECTOR_REF_VALUE_LEN, delete_vector_ref, lookup_data_id,
    lookup_vector_ref, put_vector_ref, scan_vector_refs, seg_table_get, seg_table_put,
};
use storage::table_directory::{TABLE_FORMAT_VECTOR_ARENA, TableFormat};
use storage::vector::VectorRef;
use storage::wal::WalMode;
use storage::{IoBackend, IoBackendConfig, StorageEngine};

fn options(root: &Path) -> OpenOptions {
    OpenOptions {
        block_root: root.to_path_buf(),
        block_dir: Some(root.to_path_buf()),
        db_name: None,
        shard_id: 0,
        create_if_missing: true,
        chunk_cache_size: 8,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        wal_mode: WalMode::Off,
    }
}

#[test]
fn vector_ref_roundtrip_uses_fixed_16b_leaf_value() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(options(tmp.path())).await.unwrap();
        let mut directory = engine.create_table_directory().await.unwrap();
        let mut root = directory
            .create_table_vector_arena(engine.pager_mut(), "vectors")
            .await
            .unwrap();
        let entry = directory
            .get_table_entry(engine.pager_mut(), "vectors")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(entry.format, TABLE_FORMAT_VECTOR_ARENA);
        assert_eq!(
            TableFormat::from_code(entry.format),
            Some(TableFormat::VectorArena)
        );

        let vector_id = 0x0123_4567_89ab_cdef;
        let generation = 0xfedc_ba98_7654_3210;
        if let Some(new_root) = put_vector_ref(
            engine.pager_mut(),
            root,
            TableFormat::VectorArena,
            b"vec:roundtrip",
            VectorRef {
                vector_id,
                generation,
            },
        )
        .await
        .unwrap()
        {
            root = new_root;
        }

        let raw = btree_lookup(engine.pager_mut(), root, b"vec:roundtrip")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(raw.len(), VECTOR_REF_VALUE_LEN);
        assert_eq!(&raw[0..8], &vector_id.to_le_bytes());
        assert_eq!(&raw[8..16], &generation.to_le_bytes());

        let found = lookup_vector_ref(
            engine.pager_mut(),
            root,
            TableFormat::VectorArena,
            b"vec:roundtrip",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(found.vector_id, vector_id);
        assert_eq!(found.generation, generation);

        let replacement = VectorRef {
            vector_id: 99,
            generation: 100,
        };
        if let Some(new_root) = put_vector_ref(
            engine.pager_mut(),
            root,
            TableFormat::VectorArena,
            b"vec:roundtrip",
            replacement,
        )
        .await
        .unwrap()
        {
            root = new_root;
        }
        let replaced = lookup_vector_ref(
            engine.pager_mut(),
            root,
            TableFormat::VectorArena,
            b"vec:roundtrip",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(replaced.vector_id, 99);
        assert_eq!(replaced.generation, 100);

        engine.close().await.unwrap();
    });
}

#[test]
fn ordinary_kv_keeps_8b_data_id_even_with_vec_prefix() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(options(tmp.path())).await.unwrap();
        let mut directory = engine.create_table_directory().await.unwrap();
        let page_size = directory.page_size;
        let mut root = directory
            .create_table_segment(engine.pager_mut(), "kv", page_size)
            .await
            .unwrap();
        let mut backend = SegmentBackend::open(&tmp.path().join("segments")).unwrap();
        let key = b"vec:this-is-an-ordinary-key";

        let put = seg_table_put(
            engine.pager_mut(),
            root,
            &mut backend,
            key,
            b"ordinary-value",
            false,
        )
        .await
        .unwrap();
        let data_id = put.data_id;
        if let Some(new_root) = put.new_root {
            root = new_root;
        }

        assert_eq!(
            lookup_data_id(engine.pager_mut(), root, key).await.unwrap(),
            Some(data_id)
        );
        let raw = btree_lookup(engine.pager_mut(), root, key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(raw.len(), 8);
        assert_eq!(raw, data_id.to_le_bytes());
        assert_eq!(
            seg_table_get(engine.pager_mut(), root, &mut backend, key)
                .await
                .unwrap(),
            Some(b"ordinary-value".to_vec())
        );

        assert!(matches!(
            lookup_vector_ref(engine.pager_mut(), root, TableFormat::SegmentV2, key).await,
            Err(SegmentError::UnsupportedTableFormat {
                actual: TableFormat::SegmentV2
            })
        ));

        engine.close().await.unwrap();
    });
}

#[test]
fn vector_ref_prefix_scan_preserves_key_order_across_leaves() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(options(tmp.path())).await.unwrap();
        let mut directory = engine.create_table_directory().await.unwrap();
        let mut root = directory
            .create_table_vector_arena(engine.pager_mut(), "vectors")
            .await
            .unwrap();
        let prefix = b"vec:tenant:";
        let mut expected = Vec::new();
        let mut split = false;

        for i in (0..800u32).rev() {
            let key = format!("vec:tenant:{i:04}");
            let vector_id = u64::from(i) + 1;
            let generation = u64::from(i) + 10_000;
            if let Some(new_root) = put_vector_ref(
                engine.pager_mut(),
                root,
                TableFormat::VectorArena,
                key.as_bytes(),
                VectorRef {
                    vector_id,
                    generation,
                },
            )
            .await
            .unwrap()
            {
                root = new_root;
                split = true;
            }
            expected.push((key.into_bytes(), vector_id, generation));
        }
        expected.sort_by(|left, right| left.0.cmp(&right.0));
        assert!(split, "test data should force at least one leaf split");

        for key in [b"before".as_slice(), b"vec:tenant2:0000".as_slice()] {
            if let Some(new_root) = put_vector_ref(
                engine.pager_mut(),
                root,
                TableFormat::VectorArena,
                key,
                VectorRef {
                    vector_id: 7,
                    generation: 7,
                },
            )
            .await
            .unwrap()
            {
                root = new_root;
            }
        }

        let mut scanned = Vec::new();
        scan_vector_refs(
            engine.pager_mut(),
            root,
            TableFormat::VectorArena,
            prefix,
            &mut |key, vector_ref| {
                scanned.push((key.to_vec(), vector_ref.vector_id, vector_ref.generation));
                ControlFlow::Continue(())
            },
        )
        .await
        .unwrap();
        assert_eq!(scanned, expected);

        let mut visited = 0usize;
        scan_vector_refs(
            engine.pager_mut(),
            root,
            TableFormat::VectorArena,
            prefix,
            &mut |_, _| {
                visited += 1;
                if visited == 5 {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(visited, 5);

        engine.close().await.unwrap();
    });
}

#[test]
fn delete_vector_ref_removes_lookup_and_scan_entry() {
    pollster::block_on(async {
        let tmp = tempfile::tempdir().unwrap();
        let mut engine = StorageEngine::open(options(tmp.path())).await.unwrap();
        let mut directory = engine.create_table_directory().await.unwrap();
        let mut root = directory
            .create_table_vector_arena(engine.pager_mut(), "vectors")
            .await
            .unwrap();
        let key = b"vec:delete:1";
        if let Some(new_root) = put_vector_ref(
            engine.pager_mut(),
            root,
            TableFormat::VectorArena,
            key,
            VectorRef {
                vector_id: 42,
                generation: 3,
            },
        )
        .await
        .unwrap()
        {
            root = new_root;
        }

        assert!(
            delete_vector_ref(engine.pager_mut(), root, TableFormat::VectorArena, key)
                .await
                .unwrap()
        );
        assert!(
            lookup_vector_ref(engine.pager_mut(), root, TableFormat::VectorArena, key)
                .await
                .unwrap()
                .is_none()
        );
        let mut scanned = Vec::new();
        scan_vector_refs(
            engine.pager_mut(),
            root,
            TableFormat::VectorArena,
            b"vec:delete:",
            &mut |key, vector_ref| {
                scanned.push((key.to_vec(), vector_ref.vector_id, vector_ref.generation));
                ControlFlow::Continue(())
            },
        )
        .await
        .unwrap();
        assert!(scanned.is_empty());
        assert!(
            !delete_vector_ref(engine.pager_mut(), root, TableFormat::VectorArena, key)
                .await
                .unwrap()
        );

        engine.close().await.unwrap();
    });
}
