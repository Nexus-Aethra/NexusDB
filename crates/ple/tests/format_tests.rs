use ple::crc::{Crc32c, crc32c};
use ple::header::{ALIGN, HEADER_SIZE};
use ple::{PleError, PleHeader, QuantId, RowLayout, Scalar};

fn fix_header_crc(mut buf: [u8; HEADER_SIZE]) -> [u8; HEADER_SIZE] {
    let crc = crc32c(&buf[..124]);
    buf[124..128].copy_from_slice(&crc.to_le_bytes());
    buf
}

#[test]
fn crc32c_known_vectors() {
    assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    assert_eq!(crc32c(b""), 0);
    let mut incremental = Crc32c::new();
    incremental.update(b"1234");
    incremental.update(b"56789");
    assert_eq!(incremental.finish(), 0xE306_9283);
}

#[test]
fn header_roundtrip_dense() {
    let header = PleHeader::new(RowLayout::dense(Scalar::BF16, 128), 16, 100)
        .unwrap()
        .with_vocab(128)
        .with_generation(7);
    assert_eq!(header.layer_bytes, 256);
    assert_eq!(header.stride, 4096);
    assert_eq!(header.payload_len(), 4096);
    assert_eq!(header.padding_len(), 0);
    assert_eq!(header.expected_file_len().unwrap(), 4096 + 100 * 4096);
    let decoded = PleHeader::decode(&header.encode()).unwrap();
    assert_eq!(decoded, header);
}

#[test]
fn header_roundtrip_blocked_iq4_nl() {
    let header = PleHeader::new(RowLayout::blocked(QuantId::Iq4Nl, 128), 16, 10).unwrap();
    assert_eq!(header.layer_bytes, 72);
    assert_eq!(header.stride, 1152);
    assert_eq!(header.payload_len(), 1152);
    assert_eq!(header.padding_len(), 0);
    assert_eq!(header.expected_file_len().unwrap(), 4096 + 10 * 1152);
    let decoded = PleHeader::decode(&header.encode()).unwrap();
    assert_eq!(decoded, header);
}

#[test]
fn odd_layers_get_token_tail_padding() {
    let header = PleHeader::new(RowLayout::blocked(QuantId::Iq4Nl, 128), 3, 4).unwrap();
    assert_eq!(header.layer_bytes, 72);
    assert_eq!(header.payload_len(), 216);
    assert_eq!(header.stride, 256);
    assert_eq!(header.stride % ALIGN, 0);
    assert_eq!(header.padding_len(), 40);
    assert_eq!(PleHeader::decode(&header.encode()).unwrap(), header);
}

#[test]
fn quant_geometry_and_block_validation() {
    assert_eq!(QuantId::Iq4Nl.block_geometry(), (32, 18));
    assert_eq!(QuantId::Q4K.block_geometry(), (256, 144));
    assert_eq!(QuantId::Q6K.block_geometry(), (256, 210));
    assert_eq!(
        RowLayout::blocked(QuantId::Q4K, 256).layer_bytes().unwrap(),
        144
    );
    assert!(matches!(
        RowLayout::blocked(QuantId::Q4K, 100).layer_bytes(),
        Err(PleError::InvalidLayout(_))
    ));
    assert!(matches!(
        PleHeader::new(RowLayout::blocked(QuantId::Q4K, 100), 1, 1),
        Err(PleError::InvalidLayout(_))
    ));
}

#[test]
fn rejects_bad_magic() {
    let header = PleHeader::new(RowLayout::dense(Scalar::F16, 8), 1, 1).unwrap();
    let mut bytes = header.encode();
    bytes[0] = b'X';
    assert!(matches!(
        PleHeader::decode(&bytes),
        Err(PleError::BadMagic(_))
    ));
}

#[test]
fn rejects_bad_version() {
    let header = PleHeader::new(RowLayout::dense(Scalar::F16, 8), 1, 1).unwrap();
    let mut bytes = header.encode();
    bytes[4..6].copy_from_slice(&9u16.to_le_bytes());
    assert!(matches!(
        PleHeader::decode(&bytes),
        Err(PleError::UnsupportedVersion(9))
    ));
}

#[test]
fn rejects_corrupt_header_crc() {
    let header = PleHeader::new(RowLayout::dense(Scalar::F16, 8), 1, 1).unwrap();
    let mut bytes = header.encode();
    bytes[20] ^= 0xff;
    assert!(matches!(
        PleHeader::decode(&bytes),
        Err(PleError::CorruptHeader(_))
    ));
}

#[test]
fn rejects_unknown_layout_and_quant() {
    let header = PleHeader::new(RowLayout::blocked(QuantId::Q4K, 256), 1, 1).unwrap();
    let mut bytes = header.encode();
    bytes[6] = 9;
    let bytes = fix_header_crc(bytes);
    assert!(matches!(
        PleHeader::decode(&bytes),
        Err(PleError::InvalidLayout(_))
    ));

    let mut bytes = header.encode();
    bytes[8..10].copy_from_slice(&999u16.to_le_bytes());
    let bytes = fix_header_crc(bytes);
    assert!(matches!(
        PleHeader::decode(&bytes),
        Err(PleError::UnsupportedQuant(999))
    ));
}

#[test]
fn rejects_inconsistent_geometry_and_stride() {
    let header = PleHeader::new(RowLayout::blocked(QuantId::Q4K, 256), 2, 1).unwrap();
    let mut bytes = header.encode();
    bytes[10..12].copy_from_slice(&32u16.to_le_bytes());
    let bytes = fix_header_crc(bytes);
    assert!(matches!(
        PleHeader::decode(&bytes),
        Err(PleError::CorruptHeader(_))
    ));

    let mut bytes = header.encode();
    bytes[28..32].copy_from_slice(&4096u32.to_le_bytes());
    let bytes = fix_header_crc(bytes);
    assert!(matches!(
        PleHeader::decode(&bytes),
        Err(PleError::InvalidLayout(_))
    ));
}

#[test]
fn overflow_is_reported_not_panicking() {
    assert!(matches!(
        PleHeader::new(RowLayout::dense(Scalar::F32, u32::MAX), 1, 1),
        Err(PleError::InvalidLayout(_))
    ));
    assert!(matches!(
        PleHeader::new(RowLayout::dense(Scalar::BF16, 1 << 30), 2, 1),
        Err(PleError::InvalidLayout(_))
    ));
    let big = PleHeader::new(RowLayout::dense(Scalar::BF16, 8), u16::MAX, u32::MAX).unwrap();
    assert!(big.expected_file_len().unwrap() > u64::from(u32::MAX));
}
