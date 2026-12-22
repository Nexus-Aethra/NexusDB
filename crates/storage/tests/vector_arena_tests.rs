use std::fs;
use std::mem;

use storage::file_at::FileAt;
use storage::vector_manifest::{LOCATION_LEN, decode_location, encode_location};
use storage::wal::WalMode;
use storage::{
    ArenaKey, ArenaLocation, VectorArena, VectorArenaError, VectorMeta, VectorMetric, VectorRef,
};

fn key(dim: u32) -> ArenaKey {
    ArenaKey {
        scope: "test".to_owned(),
        layout_id: storage::LAYOUT_ID_CODE,
        dim,
        dtype: storage::vector::DTYPE_F32,
    }
}

fn meta(dim: u32) -> VectorMeta {
    let mut meta = VectorMeta::new(dim);
    meta.normalized = true;
    meta.metric = Some(VectorMetric::Cosine);
    meta.model_id = "model-a".to_owned();
    meta.model_version = "v3".to_owned();
    meta
}

fn values(dim: usize, seed: u32) -> Vec<f32> {
    (0..dim)
        .map(|index| (index as f32 + seed as f32) * 0.25)
        .collect()
}

fn assert_vector(
    arena: &VectorArena,
    location: &ArenaLocation,
    expected_meta: &VectorMeta,
    expected_values: &[f32],
) {
    let owned = arena.get(location).unwrap();
    assert_eq!(&owned.meta, expected_meta);
    assert_eq!(owned.values.as_slice(), expected_values);
}

#[test]
fn binary_contract_sizes_and_location_crc_are_exact() {
    assert_eq!(std::mem::size_of::<VectorRef>(), 16);
    assert_eq!(std::mem::size_of::<ArenaLocation>(), 48);
    assert_eq!(LOCATION_LEN, 48);

    let location = ArenaLocation {
        arena_id: 0x0102_0304_0506_0708,
        extent_id: 0x1112_1314_1516_1718,
        offset: 64,
        slot: 3,
        len: 12,
        generation: 9,
        reserved: 0,
        crc32: 0,
    };
    let bytes = encode_location(&location);
    assert_eq!(bytes.len(), 48);
    assert_eq!(&bytes[0..8], &0x0102_0304_0506_0708u64.to_le_bytes());
    assert_eq!(&bytes[24..28], &3u32.to_le_bytes());
    assert_eq!(&bytes[40..44], &[0; 4]);
    let checksum = u32::from_le_bytes(bytes[44..48].try_into().unwrap());
    assert_eq!(checksum, storage::wal::crc32(&bytes[..44]));
    let decoded = decode_location(&bytes).unwrap();
    let mut expected = location;
    expected.crc32 = checksum;
    assert_eq!(decoded, expected);

    let mut damaged = bytes;
    damaged[16] ^= 1;
    assert!(matches!(
        decode_location(&damaged),
        Err(storage::vector_manifest::ManifestError::LocationChecksumMismatch { .. })
    ));
}

#[test]
fn roundtrip_is_packed_aligned_and_survives_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(3);
    let vector_meta = meta(3);
    let vector_values = values(3, 7);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();

    let location = arena.put(42, 1, &vector_meta, &vector_values).unwrap();
    assert_eq!(location.arena_id, arena.arena_id());
    assert_eq!(location.slot, 0);
    assert_eq!(location.len, 12);
    assert_eq!(location.offset % 64, 0);
    assert_eq!(
        fs::metadata(arena.extent_path(location.extent_id))
            .unwrap()
            .len(),
        storage::vector_arena::EXTENT_SIZE
    );
    assert_vector(&arena, &location, &vector_meta, &vector_values);

    drop(arena);
    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    assert_vector(&arena, &location, &vector_meta, &vector_values);
}

#[test]
fn update_generation_rejects_stale_location_and_rollback() {
    let tmp = tempfile::tempdir().unwrap();
    let mut arena = VectorArena::open(tmp.path(), key(4), WalMode::Strict).unwrap();
    let old_meta = meta(4);
    let old_values = values(4, 1);
    let new_values = values(4, 2);

    let old_location = arena.put(9, 1, &old_meta, &old_values).unwrap();
    let new_location = arena.put(9, 2, &old_meta, &new_values).unwrap();
    assert_ne!(old_location.offset, new_location.offset);
    assert_vector(&arena, &new_location, &old_meta, &new_values);
    assert!(matches!(
        arena.get(&old_location),
        Err(VectorArenaError::StaleLocation { vector_id: 9 })
    ));
    assert!(matches!(
        arena.put(9, 1, &old_meta, &old_values),
        Err(VectorArenaError::StaleGeneration {
            vector_id: 9,
            current: 2,
            requested: 1
        })
    ));
    assert!(matches!(
        arena.delete(9, 1),
        Err(VectorArenaError::StaleGeneration { .. })
    ));
}

#[test]
fn delete_is_generation_checked_and_persists_across_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(2);
    let vector_meta = meta(2);
    let vector_values = values(2, 3);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    let location = arena.put(5, 4, &vector_meta, &vector_values).unwrap();

    arena.delete(5, 4).unwrap();
    arena.delete(5, 4).unwrap();
    assert!(matches!(
        arena.get(&location),
        Err(VectorArenaError::NotFound { vector_id: 5 })
    ));
    assert!(arena.is_empty());

    drop(arena);
    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    assert!(matches!(
        arena.get(&location),
        Err(VectorArenaError::NotFound { vector_id: 5 })
    ));
}

#[test]
fn crc_corruption_is_detected_before_returning_values() {
    let tmp = tempfile::tempdir().unwrap();
    let mut arena = VectorArena::open(tmp.path(), key(8), WalMode::Strict).unwrap();
    let vector_meta = meta(8);
    let vector_values = values(8, 4);
    let location = arena.put(1, 1, &vector_meta, &vector_values).unwrap();

    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(arena.extent_path(location.extent_id))
        .unwrap();
    let mut first = [0u8; 4];
    file.read_exact_at(&mut first, location.offset).unwrap();
    first[0] ^= 0x80;
    file.write_all_at(&first, location.offset).unwrap();
    file.sync_all().unwrap();

    assert!(matches!(
        arena.get(&location),
        Err(VectorArenaError::ChecksumMismatch {
            kind: "page payload",
            ..
        })
    ));
}

#[test]
fn wal_replay_recovers_put_that_was_not_published_to_manifest() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(6);
    let vector_meta = meta(6);
    let vector_values = values(6, 5);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    let old_manifest = fs::read(arena.manifest_path()).unwrap();
    let location = arena.put(77, 8, &vector_meta, &vector_values).unwrap();

    // Simulate a crash after the Strict WAL fsync but before manifest rename.
    fs::write(arena.manifest_path(), old_manifest).unwrap();
    drop(arena);

    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    assert_vector(&arena, &location, &vector_meta, &vector_values);
    assert_eq!(arena.epoch(), 1);
}

#[test]
fn wal_replay_recovers_delete_that_was_not_published_to_manifest() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(2);
    let vector_meta = meta(2);
    let vector_values = values(2, 6);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    let location = arena.put(88, 2, &vector_meta, &vector_values).unwrap();
    let old_manifest = fs::read(arena.manifest_path()).unwrap();
    arena.delete(88, 2).unwrap();

    fs::write(arena.manifest_path(), old_manifest).unwrap();
    drop(arena);

    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    assert!(matches!(
        arena.get(&location),
        Err(VectorArenaError::NotFound { vector_id: 88 })
    ));
    assert_eq!(arena.epoch(), 2);
}

#[test]
fn compaction_rewrites_live_slots_and_reclaims_old_extents() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(8);
    let vector_meta = meta(8);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    let mut live = Vec::new();
    for vector_id in 0..12u64 {
        let vector_values = values(8, vector_id as u32);
        let location = arena
            .put(vector_id, 1, &vector_meta, &vector_values)
            .unwrap();
        if vector_id % 3 == 0 {
            arena.delete(vector_id, 1).unwrap();
        } else {
            live.push((vector_id, location, vector_values));
        }
    }
    let old_extents: Vec<u64> = arena.manifest().extents.keys().copied().collect();
    assert!(!old_extents.is_empty());

    arena.compact().unwrap();
    assert_eq!(arena.len(), live.len());
    for old_extent in &old_extents {
        assert!(!arena.extent_path(*old_extent).exists());
    }
    for (vector_id, old_location, vector_values) in &live {
        let new_location = arena.locate(*vector_id).unwrap();
        assert_ne!(*old_location, new_location);
        assert_vector(&arena, &new_location, &vector_meta, vector_values);
    }
    for vector_id in (0..12u64).filter(|vector_id| vector_id % 3 == 0) {
        assert!(arena.locate(vector_id).is_err());
    }

    drop(arena);
    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    for (vector_id, _, vector_values) in live {
        let location = arena.locate(vector_id).unwrap();
        assert_vector(&arena, &location, &vector_meta, &vector_values);
    }
}

#[test]
fn compaction_persists_new_extent_mapping() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(4);
    let vector_meta = meta(4);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    let first_values = values(4, 10);
    let second_values = values(4, 11);
    arena.put(1, 1, &vector_meta, &first_values).unwrap();
    arena.put(2, 1, &vector_meta, &second_values).unwrap();
    arena.compact().unwrap();
    let first_location = arena.locate(1).unwrap();
    let second_location = arena.locate(2).unwrap();
    drop(arena);

    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    assert_vector(&arena, &first_location, &vector_meta, &first_values);
    assert_vector(&arena, &second_location, &vector_meta, &second_values);
}

#[test]
fn strict_ack_survives_simulated_crash() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(16);
    let vector_meta = meta(16);
    let vector_values = values(16, 12);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    let location = arena.put(100, 5, &vector_meta, &vector_values).unwrap();

    // kill -9 style: no flush and no Drop.
    mem::forget(arena);
    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    assert_vector(&arena, &location, &vector_meta, &vector_values);
}

#[test]
fn complete_wal_record_crc_corruption_is_a_hard_error() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(2);
    let vector_meta = meta(2);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    arena.put(1, 1, &vector_meta, &[1.0, 0.0]).unwrap();
    arena.put(2, 1, &vector_meta, &[0.0, 1.0]).unwrap();
    let wal_path = arena.wal_path();
    let mut wal = fs::read(&wal_path).unwrap();
    wal[32] ^= 1;
    fs::write(&wal_path, &wal).unwrap();
    let wal_len = wal.len();
    drop(arena);

    let error = match VectorArena::open(tmp.path(), arena_key, WalMode::Strict) {
        Ok(_) => panic!("corrupt WAL must fail to open"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        VectorArenaError::Wal(storage::vector_arena_wal::WalError::ChecksumMismatch { .. })
    ));
    assert_eq!(fs::metadata(wal_path).unwrap().len(), wal_len as u64);
}

#[test]
fn torn_wal_tail_is_truncated_on_recover() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(1);
    let vector_meta = meta(1);
    let vector_values = values(1, 13);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    let location = arena.put(9, 9, &vector_meta, &vector_values).unwrap();
    let wal_path = arena.wal_path();
    let mut wal = fs::OpenOptions::new().append(true).open(&wal_path).unwrap();
    std::io::Write::write_all(&mut wal, b"NXAWpartial").unwrap();
    wal.sync_all().unwrap();
    drop(wal);
    drop(arena);

    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    assert_vector(&arena, &location, &vector_meta, &vector_values);
    assert_eq!(fs::metadata(arena.wal_path()).unwrap().len(), 0);
}

#[test]
fn wrong_dimension_and_bad_location_are_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    let mut arena = VectorArena::open(tmp.path(), key(4), WalMode::Off).unwrap();
    assert!(matches!(
        arena.put(1, 1, &meta(3), &[1.0, 2.0, 3.0]),
        Err(VectorArenaError::DimensionMismatch {
            expected: 4,
            actual: 3
        })
    ));
    let location = arena.put(1, 1, &meta(4), &[1.0, 2.0, 3.0, 4.0]).unwrap();
    let mut damaged = location;
    damaged.crc32 ^= 1;
    assert!(matches!(
        arena.get(&damaged),
        Err(VectorArenaError::InvalidLocation(_))
    ));
}

#[test]
fn arena_key_partitions_are_isolated() {
    let tmp = tempfile::tempdir().unwrap();
    let mut first = VectorArena::open(tmp.path(), key(4), WalMode::Off).unwrap();
    let mut second_key = key(4);
    second_key.scope = "other".to_owned();
    let mut second = VectorArena::open(tmp.path(), second_key, WalMode::Off).unwrap();
    let vector_meta = meta(4);
    let first_values = values(4, 20);
    let second_values = values(4, 21);
    let first_location = first.put(1, 1, &vector_meta, &first_values).unwrap();
    let second_location = second.put(1, 1, &vector_meta, &second_values).unwrap();
    assert_ne!(first.arena_id(), second.arena_id());
    assert_vector(&first, &first_location, &vector_meta, &first_values);
    assert_vector(&second, &second_location, &vector_meta, &second_values);
}

#[test]
fn overwrite_and_single_extent_delete_mark_compaction_dirty() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(2);
    let vector_meta = meta(2);
    let mut arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    arena.put(1, 1, &vector_meta, &[1.0, 0.0]).unwrap();
    arena.put(1, 2, &vector_meta, &[0.0, 1.0]).unwrap();
    assert!(arena.should_compact());
    arena.compact().unwrap();
    assert!(!arena.should_compact());
    arena.delete(1, 2).unwrap();
    assert!(arena.should_compact());
    arena.compact().unwrap();
    assert!(arena.is_empty());
    assert!(!arena.should_compact());
}

#[test]
fn compaction_preserves_deleted_id_high_watermark() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(2);
    let vector_meta = meta(2);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    arena.put(1, 1, &vector_meta, &[1.0, 0.0]).unwrap();
    arena.put(2, 1, &vector_meta, &[0.0, 1.0]).unwrap();
    arena.delete(2, 1).unwrap();
    arena.compact().unwrap();
    assert_eq!(arena.manifest().tombstones.get(&2), Some(&1));
    assert!(!arena.should_compact());
    arena.put(3, 1, &vector_meta, &[0.0, 0.0]).unwrap();
    assert!(!arena.should_compact());
    drop(arena);
    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    assert_eq!(arena.manifest().tombstones.get(&2), Some(&1));
}

#[test]
fn compaction_uses_dynamic_batches_for_high_dimensional_vectors() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(40_000);
    let vector_meta = meta(40_000);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    for vector_id in 0..33u64 {
        let values = vec![vector_id as f32; 40_000];
        arena.put(vector_id, 1, &vector_meta, &values).unwrap();
    }
    arena.delete(0, 1).unwrap();
    assert!(arena.should_compact());
    drop(arena);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    assert!(arena.should_compact());
    arena.compact().unwrap();
    assert!(!arena.should_compact());
    assert_eq!(arena.len(), 32);
    for vector_id in 1..33u64 {
        assert_eq!(arena.locate(vector_id).unwrap().generation, 1);
    }
    arena.put(33, 1, &vector_meta, &vec![33.0; 40_000]).unwrap();
    drop(arena);
    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    assert!(!arena.should_compact());
}

#[test]
fn compaction_preserves_per_slot_metadata_offsets() {
    let tmp = tempfile::tempdir().unwrap();
    let arena_key = key(5);
    let mut arena = VectorArena::open(tmp.path(), arena_key.clone(), WalMode::Strict).unwrap();
    let mut expected = Vec::new();
    for vector_id in 1..=4u64 {
        let mut vector_meta = meta(5);
        vector_meta.model_id = format!("m{}", "x".repeat(vector_id as usize * 17));
        vector_meta.model_version = format!("v{}", "y".repeat(vector_id as usize * 3));
        let vector_values = values(5, vector_id as u32);
        arena
            .put(vector_id, 1, &vector_meta, &vector_values)
            .unwrap();
        expected.push((vector_id, vector_meta, vector_values));
    }

    arena.compact().unwrap();
    for (vector_id, vector_meta, vector_values) in expected {
        let location = arena.locate(vector_id).unwrap();
        assert_vector(&arena, &location, &vector_meta, &vector_values);
    }

    drop(arena);
    let arena = VectorArena::open(tmp.path(), arena_key, WalMode::Strict).unwrap();
    for vector_id in 1..=4u64 {
        let location = arena.locate(vector_id).unwrap();
        let owned = arena.get(&location).unwrap();
        assert_eq!(owned.meta.model_id.len(), 1 + vector_id as usize * 17);
        assert_eq!(owned.values, values(5, vector_id as u32));
    }
}

#[test]
fn manifest_and_wal_headers_match_contract_offsets() {
    let tmp = tempfile::tempdir().unwrap();
    let mut arena = VectorArena::open(tmp.path(), key(2), WalMode::Strict).unwrap();
    arena.put(1, 1, &meta(2), &[1.0, 2.0]).unwrap();

    let wal = fs::read(arena.wal_path()).unwrap();
    assert_eq!(&wal[0..4], b"NXAW");
    assert_eq!(u16::from_le_bytes(wal[4..6].try_into().unwrap()), 1);
    assert_eq!(u16::from_le_bytes(wal[6..8].try_into().unwrap()), 1);
    assert_eq!(u32::from_le_bytes(wal[8..12].try_into().unwrap()), 72);
    assert_eq!(u64::from_le_bytes(wal[16..24].try_into().unwrap()), 1);

    arena.checkpoint_wal().unwrap();
    let manifest = fs::read(arena.manifest_path()).unwrap();
    assert_eq!(&manifest[0..4], b"NXAM");
    assert_eq!(u16::from_le_bytes(manifest[4..6].try_into().unwrap()), 1);
    assert_eq!(u16::from_le_bytes(manifest[6..8].try_into().unwrap()), 48);
    assert_eq!(u64::from_le_bytes(manifest[16..24].try_into().unwrap()), 1);
}
