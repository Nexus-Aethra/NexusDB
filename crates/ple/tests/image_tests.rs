use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use ple::{
    DATA_OFFSET, OpenOptions, PleBuilder, PleError, PleHeader, PleImage, QuantId, RowLayout, Scalar,
};

fn row_pattern(token: usize, layer: usize, layer_bytes: usize) -> Vec<u8> {
    (0..layer_bytes)
        .map(|i| (token * 31 + layer * 7 + i * 3 + 1) as u8)
        .collect()
}

fn build_blocked(path: &Path, rows: u32, layers: u16, dim: u32) -> PleHeader {
    let header = PleHeader::new(RowLayout::blocked(QuantId::Iq4Nl, dim), layers, rows).unwrap();
    let lb = header.layer_bytes as usize;
    let payload = header.payload_len() as usize;
    let mut builder = PleBuilder::create(path, header).unwrap();
    for t in 0..rows as usize {
        let mut row = Vec::with_capacity(payload);
        for l in 0..layers as usize {
            row.extend_from_slice(&row_pattern(t, l, lb));
        }
        builder.write_row(&row).unwrap();
    }
    builder.finish().unwrap()
}

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn open_and_address_blocked_image() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    let built = build_blocked(&path, 5, 3, 128);
    assert_eq!(built.layer_bytes, 72);
    assert_eq!(built.stride, 256);

    let img = PleImage::open(&path, OpenOptions::default()).unwrap();
    assert_eq!(img.rows(), 5);
    assert_eq!(img.layers(), 3);
    assert_eq!(img.dim(), 128);
    assert_eq!(img.layer_bytes(), 72);
    assert_eq!(img.stride(), 256);
    assert_eq!(img.header().payload_len(), 216);
    assert_eq!(img.header().padding_len(), 40);

    for t in 0..5usize {
        let token = img.token(t as u32).unwrap();
        assert_eq!(token.len(), 216);
        for l in 0..3usize {
            let layer = img.layer(t as u32, l as u16).unwrap();
            assert_eq!(layer, row_pattern(t, l, 72).as_slice());
            assert_eq!(&token[l * 72..(l + 1) * 72], layer);
        }
    }

    let bytes = std::fs::read(&path).unwrap();
    let from_bytes = PleImage::open_bytes(&bytes).unwrap();
    assert_eq!(from_bytes.token(3).unwrap(), img.token(3).unwrap());
    let from_vec = PleImage::from_vec(bytes).unwrap();
    assert_eq!(from_vec.layer(4, 2).unwrap(), img.layer(4, 2).unwrap());
}

#[test]
fn bounds_and_unchecked_access() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    build_blocked(&path, 5, 3, 128);
    let img = PleImage::open(&path, OpenOptions::default()).unwrap();

    assert!(matches!(img.token(5), Err(PleError::TokenOutOfRange(5, 5))));
    assert!(matches!(
        img.token(u32::MAX),
        Err(PleError::TokenOutOfRange(u32::MAX, 5))
    ));
    assert!(matches!(
        img.layer(0, 3),
        Err(PleError::LayerOutOfRange(3, 3))
    ));
    assert!(matches!(
        img.layer(5, 0),
        Err(PleError::TokenOutOfRange(5, 5))
    ));

    let base = img.token(0).unwrap().as_ptr() as usize;
    assert_eq!(
        img.token(1).unwrap().as_ptr() as usize - base,
        256,
        "token slices must be zero-copy views at stride offsets"
    );
    assert_eq!(
        img.layer(0, 1).unwrap().as_ptr() as usize - base,
        72,
        "layer slices must point inside the mapped token row"
    );
    let safe = img.layer(2, 1).unwrap();
    let unchecked = unsafe { img.layer_unchecked(2, 1) };
    assert_eq!(safe, unchecked);
    assert_eq!(img.token(2).unwrap(), unsafe { img.token_unchecked(2) });
}

#[test]
fn open_and_address_dense_image() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("dense.ple");
    let header = PleHeader::new(RowLayout::dense(Scalar::BF16, 128), 2, 3).unwrap();
    assert_eq!(header.layer_bytes, 256);
    assert_eq!(header.stride, 512);
    let mut builder = PleBuilder::create(&path, header).unwrap();
    for t in 0..3usize {
        let mut row = Vec::with_capacity(512);
        for l in 0..2usize {
            row.extend_from_slice(&row_pattern(t, l, 256));
        }
        builder.write_row(&row).unwrap();
    }
    builder.finish().unwrap();

    let img = PleImage::open(&path, OpenOptions::default()).unwrap();
    assert_eq!(img.token(2).unwrap().len(), 512);
    assert_eq!(img.layer(1, 1).unwrap(), row_pattern(1, 1, 256).as_slice());
}

#[test]
fn data_crc_verifies_and_detects_corruption() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    build_blocked(&path, 4, 3, 128);
    let img = PleImage::open(&path, OpenOptions::default()).unwrap();
    img.verify_data_crc().unwrap();

    let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.write_all_at(&[0xFF], DATA_OFFSET as u64).unwrap();
    f.sync_all().unwrap();
    assert!(matches!(
        img.verify_data_crc(),
        Err(PleError::DataCrcMismatch { .. })
    ));
}

#[test]
fn rename_replacement_keeps_old_mapping_valid() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    build_blocked(&path, 2, 3, 128);
    let old = Arc::new(PleImage::open(&path, OpenOptions::default()).unwrap());

    build_blocked(&path, 4, 3, 128);
    let new = PleImage::open(&path, OpenOptions::default()).unwrap();

    assert_eq!(old.rows(), 2);
    assert_eq!(new.rows(), 4);
    assert_eq!(old.token(1).unwrap(), old.token(1).unwrap());
    let expected = {
        let mut row = Vec::new();
        for l in 0..3 {
            row.extend_from_slice(&row_pattern(1, l, 72));
        }
        row
    };
    assert_eq!(old.token(1).unwrap(), expected.as_slice());
    assert_eq!(new.rows(), 4);

    let old_arc = Arc::clone(&old);
    let handle = std::thread::spawn(move || {
        for _ in 0..100 {
            assert_eq!(old_arc.token(1).unwrap(), expected.as_slice());
        }
    });
    handle.join().unwrap();
}

#[test]
fn multi_thread_shared_reads() {
    assert_send_sync::<PleImage>();
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    build_blocked(&path, 8, 3, 128);
    let img = Arc::new(PleImage::open(&path, OpenOptions::default()).unwrap());
    let mut handles = Vec::new();
    for thread_id in 0..4usize {
        let img = Arc::clone(&img);
        handles.push(std::thread::spawn(move || {
            for i in 0..200usize {
                let t = (i + thread_id) % 8;
                let layer = img.layer(t as u32, 2).unwrap();
                assert_eq!(layer, row_pattern(t, 2, 72).as_slice());
                img.prefetch_tokens(&[t as u32, 100]);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
}

#[test]
fn rejects_truncated_extended_and_corrupt_files() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    build_blocked(&path, 3, 3, 128);
    let valid_len = std::fs::metadata(&path).unwrap().len();

    let truncated = tmp.path().join("truncated.ple");
    std::fs::copy(&path, &truncated).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&truncated)
        .unwrap()
        .set_len(valid_len - 1)
        .unwrap();
    assert!(matches!(
        PleImage::open(&truncated, OpenOptions::default()),
        Err(PleError::SizeMismatch { .. })
    ));

    let extended = tmp.path().join("extended.ple");
    std::fs::copy(&path, &extended).unwrap();
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&extended)
        .unwrap();
    use std::io::Write;
    f.write_all(&[0u8]).unwrap();
    drop(f);
    assert!(matches!(
        PleImage::open(&extended, OpenOptions::default()),
        Err(PleError::SizeMismatch { .. })
    ));

    let corrupt = tmp.path().join("corrupt.ple");
    std::fs::copy(&path, &corrupt).unwrap();
    let f = std::fs::OpenOptions::new()
        .write(true)
        .open(&corrupt)
        .unwrap();
    f.write_all_at(&[0xAA], 20).unwrap();
    drop(f);
    assert!(matches!(
        PleImage::open(&corrupt, OpenOptions::default()),
        Err(PleError::CorruptHeader(_))
    ));

    let tiny = tmp.path().join("tiny.ple");
    std::fs::write(&tiny, [0u8; 64]).unwrap();
    assert!(matches!(
        PleImage::open(&tiny, OpenOptions::default()),
        Err(PleError::SizeMismatch { .. })
    ));
}

#[test]
fn builder_rejects_bad_rows_and_incomplete_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    let header = PleHeader::new(RowLayout::blocked(QuantId::Iq4Nl, 128), 3, 2).unwrap();
    let mut builder = PleBuilder::create(&path, header).unwrap();
    assert!(matches!(
        builder.write_row(&[0u8; 10]),
        Err(PleError::RowSizeMismatch { .. })
    ));
    builder.write_row(&[1u8; 216]).unwrap();
    assert!(matches!(
        builder.finish(),
        Err(PleError::RowCountMismatch {
            expected: 2,
            actual: 1
        })
    ));
    assert!(!path.exists());
    let leftovers: Vec<_> = std::fs::read_dir(tmp.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        leftovers.iter().all(|n| !n.ends_with(".tmp")),
        "temporary file must be cleaned up: {leftovers:?}"
    );
}

#[test]
fn warmup_and_lock_status() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    build_blocked(&path, 2, 3, 128);
    let img = PleImage::open(
        &path,
        OpenOptions {
            populate: false,
            hugepages: false,
            lock: false,
        },
    )
    .unwrap();
    assert!(img.warmup() > 0);
    assert!(!img.is_locked());
}

#[test]
fn data_crc_covers_token_tail_padding() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    build_blocked(&path, 4, 3, 128);
    let img = PleImage::open(&path, OpenOptions::default()).unwrap();
    img.verify_data_crc().unwrap();
    let pad_offset = DATA_OFFSET as u64 + 216;
    let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.write_all_at(&[0x7F], pad_offset).unwrap();
    f.sync_all().unwrap();
    assert!(matches!(
        img.verify_data_crc(),
        Err(PleError::DataCrcMismatch { .. })
    ));
}

#[test]
fn open_with_lock_option_is_best_effort() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("model.ple");
    build_blocked(&path, 2, 3, 128);
    let img = PleImage::open(
        &path,
        OpenOptions {
            populate: true,
            hugepages: false,
            lock: true,
        },
    )
    .unwrap();
    let _ = img.is_locked();
    assert_eq!(img.token(0).unwrap().len(), 216);
}

#[test]
fn builder_rejects_invalid_header_and_extra_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("invalid.ple");
    let mut bad = PleHeader::new(RowLayout::blocked(QuantId::Iq4Nl, 128), 3, 2).unwrap();
    bad.stride += 64;
    assert!(matches!(
        PleBuilder::create(&path, bad),
        Err(PleError::InvalidLayout(_))
    ));
    assert!(!path.exists());

    let header = PleHeader::new(RowLayout::blocked(QuantId::Iq4Nl, 128), 3, 1).unwrap();
    let mut builder = PleBuilder::create(&path, header).unwrap();
    builder.write_row(&[1u8; 216]).unwrap();
    assert!(matches!(
        builder.write_row(&[2u8; 216]),
        Err(PleError::RowCountExceeded { expected: 1 })
    ));
    builder.finish().unwrap();
}
