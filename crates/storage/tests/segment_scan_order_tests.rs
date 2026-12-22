//! Regression tests for segment-table scan ordering and tombstone handling.

use std::ops::ControlFlow;

use page::{PAGE_SIZE, leaf_new_sized};
use storage::alloc::{PidAllocator, VpidAllocator};
use storage::chunk_lru::ChunkList;
use storage::chunk_writer::{ChunkWriter, NowChunks};
use storage::pager::Pager;
use storage::segment_store::MAX_INLINE_PAYLOAD;
use storage::segment_table::{SegmentBackend, seg_table_delete, seg_table_put, seg_table_scan};
use storage::{META_PID, MetaCache};

struct Fixture {
    pager: Pager,
    backend: SegmentBackend,
    root: u64,
    _tmp: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let mate = tmp.path().join("page.mate");
        std::fs::File::create(&mate).unwrap();
        let block = tmp.path().join("000001.block");
        std::fs::File::create(&block)
            .unwrap()
            .set_len(10 * 1024 * 1024)
            .unwrap();

        let mut meta = MetaCache::open(&mate).unwrap();
        meta.write(0, META_PID);
        let mut pager = Pager::new(
            tmp.path().to_path_buf(),
            meta,
            VpidAllocator::new(1),
            PidAllocator::new(0, 0, 1),
            ChunkList::new(4),
            NowChunks::new(),
            ChunkWriter::new(&block).unwrap(),
        );
        let backend = SegmentBackend::open(&tmp.path().join("segment")).unwrap();
        let root = pollster::block_on(pager.create(leaf_new_sized(PAGE_SIZE))).unwrap();
        Self {
            pager,
            backend,
            root,
            _tmp: tmp,
        }
    }

    fn put(&mut self, key: &[u8], value: &[u8]) {
        let result = pollster::block_on(seg_table_put(
            &mut self.pager,
            self.root,
            &mut self.backend,
            key,
            value,
            false,
        ))
        .unwrap();
        if let Some(new_root) = result.new_root {
            self.root = new_root;
        }
    }

    fn delete(&mut self, key: &[u8]) {
        assert!(
            pollster::block_on(seg_table_delete(
                &mut self.pager,
                self.root,
                &mut self.backend,
                key,
            ))
            .unwrap()
            .is_some()
        );
    }

    fn rotate(&mut self) {
        self.backend.segments.rotate_segment().unwrap();
    }

    fn btree_entries(&mut self) -> Vec<(Vec<u8>, u64)> {
        let mut entries = Vec::new();
        pollster::block_on(storage::btree::btree_scan_from(
            &mut self.pager,
            self.root,
            b"k",
            b"k",
            &mut |key, value| {
                let data_id = u64::from_le_bytes(value.try_into().unwrap());
                entries.push((key.to_vec(), data_id));
                ControlFlow::Continue(())
            },
        ))
        .unwrap();
        entries
    }

    fn scan(&mut self, include_values: bool, batch_size: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        pollster::block_on(seg_table_scan(
            &mut self.pager,
            self.root,
            &mut self.backend,
            b"k",
            b"k",
            include_values,
            batch_size,
            &mut |key, value| {
                out.push((key.to_vec(), value.to_vec()));
                ControlFlow::Continue(())
            },
        ))
        .unwrap();
        out
    }
}

#[test]
fn early_break_does_not_surface_later_batch_read_errors() {
    let mut fixture = Fixture::new();
    for (key, value) in [
        (b"k01".as_slice(), b"v1".as_slice()),
        (b"k02".as_slice(), b"v2".as_slice()),
        (b"k03".as_slice(), b"v3".as_slice()),
    ] {
        fixture.put(key, value);
        fixture.rotate();
    }

    let entries = fixture.btree_entries();
    let target = entries.iter().find(|(key, _)| key == b"k03").unwrap();
    let loc = fixture
        .backend
        .handles
        .lookup(target.1)
        .unwrap()
        .unwrap()
        .loc();
    let path = fixture
        .backend
        .segments
        .dir()
        .join(format!("seg_{:08}.dat", loc.segment_id));
    use std::io::{Read, Seek, Write};
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let offset = loc.offset as u64;
    file.seek(std::io::SeekFrom::Start(offset)).unwrap();
    let mut byte = [0u8; 1];
    file.read_exact(&mut byte).unwrap();
    byte[0] ^= 0xff;
    file.seek(std::io::SeekFrom::Start(offset)).unwrap();
    file.write_all(&byte).unwrap();
    file.flush().unwrap();
    drop(file);

    let mut visited = Vec::new();
    pollster::block_on(seg_table_scan(
        &mut fixture.pager,
        fixture.root,
        &mut fixture.backend,
        b"k",
        b"k",
        true,
        3,
        &mut |key, _| {
            visited.push(key.to_vec());
            ControlFlow::Break(())
        },
    ))
    .expect("early Break 不应被同批后续损坏记录影响");
    assert_eq!(visited, vec![b"k01".to_vec()]);

    let err = pollster::block_on(seg_table_scan(
        &mut fixture.pager,
        fixture.root,
        &mut fixture.backend,
        b"k",
        b"k",
        true,
        3,
        &mut |_, _| ControlFlow::Continue(()),
    ))
    .expect_err("完整扫描必须报告损坏记录");
    assert!(
        err.to_string().to_ascii_lowercase().contains("magic"),
        "{err}"
    );
}

#[test]
fn scan_preserves_btree_order_and_skips_tombstones() {
    let mut fixture = Fixture::new();
    let big_value = vec![0x5A; MAX_INLINE_PAYLOAD + 123];

    // Physical write order intentionally disagrees with B+Tree key order.
    for (key, value) in [
        (b"k02".as_slice(), b"v2".as_slice()),
        (b"k01".as_slice(), b"v1".as_slice()),
        (b"k04".as_slice(), big_value.as_slice()),
        (b"k03".as_slice(), b"v3".as_slice()),
        (b"k05".as_slice(), b"v5".as_slice()),
    ] {
        fixture.put(key, value);
        fixture.rotate();
    }
    fixture.delete(b"k03");
    assert_eq!(fixture.backend.segments.active_id(), 6);
    assert_eq!(fixture.backend.segments.segment_count(), 6);

    let entries = fixture.btree_entries();
    let btree_keys: Vec<Vec<u8>> = entries.iter().map(|(key, _)| key.clone()).collect();
    assert_eq!(
        btree_keys,
        vec![
            b"k01".to_vec(),
            b"k02".to_vec(),
            b"k03".to_vec(),
            b"k04".to_vec(),
            b"k05".to_vec(),
        ]
    );
    let first = fixture
        .backend
        .handles
        .lookup(entries[0].1)
        .unwrap()
        .unwrap();
    let second = fixture
        .backend
        .handles
        .lookup(entries[1].1)
        .unwrap()
        .unwrap();
    assert!(
        first.loc().segment_id > second.loc().segment_id,
        "test must exercise physical order different from B+Tree order"
    );

    let expected = vec![
        (b"k01".to_vec(), b"v1".to_vec()),
        (b"k02".to_vec(), b"v2".to_vec()),
        (b"k04".to_vec(), big_value),
        (b"k05".to_vec(), b"v5".to_vec()),
    ];
    let expected_without_values: Vec<(Vec<u8>, Vec<u8>)> = expected
        .iter()
        .map(|(key, _)| (key.clone(), Vec::new()))
        .collect();

    for include_values in [false, true] {
        for batch_size in [1, 2, 3, 64] {
            let scanned = fixture.scan(include_values, batch_size);
            if include_values {
                assert_eq!(scanned, expected, "batch_size={batch_size}");
            } else {
                assert_eq!(scanned, expected_without_values, "batch_size={batch_size}");
            }
        }
    }

    let mut visited = Vec::new();
    pollster::block_on(seg_table_scan(
        &mut fixture.pager,
        fixture.root,
        &mut fixture.backend,
        b"k",
        b"k",
        true,
        2,
        &mut |key, _| {
            visited.push(key.to_vec());
            if visited.len() == 3 {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        },
    ))
    .unwrap();
    assert_eq!(
        visited,
        expected_without_values[..3]
            .iter()
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>()
    );
}
