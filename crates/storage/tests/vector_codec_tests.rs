use storage::wal::crc32;
use storage::{
    LAYOUT_ID, LAYOUT_ID_CODE, VectorError, VectorMeta, VectorMetric, decode, encode, try_encode,
};

fn sample_values(dim: usize) -> Vec<f32> {
    (0..dim)
        .map(|index| index as f32 * 0.25 - dim as f32 / 2.0)
        .collect()
}

fn metadata(dim: u32) -> VectorMeta {
    let mut meta = VectorMeta::new(dim);
    meta.model_id = format!("model-{dim}");
    meta.model_version = "v1".to_owned();
    meta
}

fn refresh_header_crc(bytes: &mut [u8]) {
    let crc = crc32(&bytes[..28]);
    bytes[28..32].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn roundtrip_supported_dimensions() {
    assert_eq!(LAYOUT_ID, "nexus.vec.f32.aos.v1");
    assert_eq!(LAYOUT_ID_CODE, 1);

    for dim in [768, 1024, 1536, 4096] {
        let mut meta = metadata(dim);
        meta.normalized = dim % 2 == 0;
        meta.metric = match dim {
            768 => Some(VectorMetric::L2),
            1024 => Some(VectorMetric::InnerProduct),
            1536 => Some(VectorMetric::Cosine),
            _ => None,
        };
        let values = sample_values(dim as usize);
        let bytes = try_encode(&meta, &values).unwrap();
        let view = decode(&bytes).unwrap();

        assert_eq!(view.meta, meta);
        assert_eq!(view.to_vec(), values);
        assert_eq!(view.to_owned().vector(), values.as_slice());
        assert_eq!(encode(&meta, &values), bytes);
    }
}

#[test]
fn canonical_binary_layout_is_exact() {
    let mut meta = VectorMeta::new(3);
    meta.normalized = true;
    meta.metric = Some(VectorMetric::Cosine);
    meta.model_id = "m".to_owned();
    meta.model_version = "v2".to_owned();
    let values = [1.0, -2.5, 0.0];

    let bytes = try_encode(&meta, &values).unwrap();
    assert_eq!(bytes.len(), 40 + 12);
    assert_eq!(&bytes[0..4], b"NXV1");
    assert_eq!(u16::from_le_bytes(bytes[4..6].try_into().unwrap()), 1);
    assert_eq!(u16::from_le_bytes(bytes[6..8].try_into().unwrap()), 40);
    assert_eq!(u16::from_le_bytes(bytes[8..10].try_into().unwrap()), 1);
    assert_eq!(bytes[10], 1);
    assert_eq!(bytes[11], 1);
    assert_eq!(u32::from_le_bytes(bytes[12..16].try_into().unwrap()), 3);
    assert_eq!(bytes[16], 3);
    assert_eq!(&bytes[17..20], &[0, 0, 0]);
    assert_eq!(u16::from_le_bytes(bytes[20..22].try_into().unwrap()), 1);
    assert_eq!(u16::from_le_bytes(bytes[22..24].try_into().unwrap()), 2);
    assert_eq!(u32::from_le_bytes(bytes[24..28].try_into().unwrap()), 12);
    assert_eq!(
        u32::from_le_bytes(bytes[28..32].try_into().unwrap()),
        crc32(&bytes[..28])
    );
    assert_eq!(&bytes[32..33], b"m");
    assert_eq!(&bytes[33..35], b"v2");
    assert_eq!(&bytes[35..40], &[0; 5]);

    let mut expected_payload = Vec::new();
    for value in values {
        expected_payload.extend_from_slice(&value.to_le_bytes());
    }
    assert_eq!(&bytes[40..], expected_payload.as_slice());
}

#[test]
fn invalid_dimensions_and_payload_lengths_are_rejected() {
    assert_eq!(
        try_encode(&VectorMeta::new(0), &[]),
        Err(VectorError::ZeroDimension)
    );
    assert_eq!(
        try_encode(&VectorMeta::new(3), &[1.0, 2.0]),
        Err(VectorError::ValueCountMismatch { dim: 3, actual: 2 })
    );

    let values = [1.0, 2.0, 3.0];
    let bytes = try_encode(&VectorMeta::new(3), &values).unwrap();

    let mut zero_dim = bytes.clone();
    zero_dim[12..16].copy_from_slice(&0u32.to_le_bytes());
    refresh_header_crc(&mut zero_dim);
    assert_eq!(decode(&zero_dim), Err(VectorError::ZeroDimension));

    let mut bad_payload_len = bytes.clone();
    bad_payload_len[24..28].copy_from_slice(&8u32.to_le_bytes());
    refresh_header_crc(&mut bad_payload_len);
    assert_eq!(
        decode(&bad_payload_len),
        Err(VectorError::PayloadLengthMismatch {
            dim: 3,
            expected: 12,
            actual: 8,
        })
    );

    let mut truncated = bytes;
    truncated.pop();
    assert_eq!(
        decode(&truncated),
        Err(VectorError::EncodedLengthMismatch {
            expected: 44,
            actual: 43,
        })
    );
}

#[test]
fn unknown_format_fields_have_explicit_errors() {
    let bytes = try_encode(&VectorMeta::new(1), &[1.0]).unwrap();

    let mut bad_magic = bytes.clone();
    bad_magic[0] ^= 0xff;
    assert!(matches!(
        decode(&bad_magic),
        Err(VectorError::InvalidMagic { .. })
    ));

    let mut bad_version = bytes.clone();
    bad_version[4..6].copy_from_slice(&2u16.to_le_bytes());
    assert_eq!(
        decode(&bad_version),
        Err(VectorError::UnsupportedVersion { actual: 2 })
    );

    let mut bad_layout = bytes.clone();
    bad_layout[8..10].copy_from_slice(&2u16.to_le_bytes());
    assert_eq!(
        decode(&bad_layout),
        Err(VectorError::UnsupportedLayout { actual: 2 })
    );

    let mut bad_dtype = bytes.clone();
    bad_dtype[10] = 2;
    assert_eq!(
        decode(&bad_dtype),
        Err(VectorError::UnsupportedDtype { actual: 2 })
    );

    let mut bad_metric = bytes.clone();
    bad_metric[16] = 4;
    assert_eq!(
        decode(&bad_metric),
        Err(VectorError::UnknownMetricHint { actual: 4 })
    );

    let mut bad_flags = bytes.clone();
    bad_flags[11] = 2;
    assert_eq!(
        decode(&bad_flags),
        Err(VectorError::UnsupportedFlags { actual: 2 })
    );

    let mut bad_reserved = bytes;
    bad_reserved[17] = 1;
    assert_eq!(decode(&bad_reserved), Err(VectorError::NonZeroReserved));
}

#[test]
fn header_crc_corruption_is_rejected() {
    let mut bytes = try_encode(&VectorMeta::new(2), &[1.0, 2.0]).unwrap();
    let stored = u32::from_le_bytes(bytes[28..32].try_into().unwrap());
    bytes[28] ^= 1;
    let damaged = u32::from_le_bytes(bytes[28..32].try_into().unwrap());

    assert_eq!(
        decode(&bytes),
        Err(VectorError::HeaderCrcMismatch {
            stored: damaged,
            computed: stored,
        })
    );
}

#[test]
fn header_padding_is_zero_and_may_extend_the_header() {
    let mut meta = VectorMeta::new(1);
    meta.model_id = "m".to_owned();
    meta.model_version = "v2".to_owned();
    let bytes = try_encode(&meta, &[7.0]).unwrap();
    assert_eq!(u16::from_le_bytes(bytes[6..8].try_into().unwrap()), 40);
    assert_eq!(&bytes[35..40], &[0; 5]);

    let mut extended = bytes.clone();
    drop(extended.splice(40..40, [0u8; 8]));
    extended[6..8].copy_from_slice(&48u16.to_le_bytes());
    refresh_header_crc(&mut extended);
    assert_eq!(decode(&extended).unwrap().to_vec(), vec![7.0]);

    let mut nonzero_padding = bytes.clone();
    nonzero_padding[39] = 1;
    assert_eq!(
        decode(&nonzero_padding),
        Err(VectorError::NonZeroPadding { offset: 39 })
    );

    let mut unaligned = bytes.clone();
    unaligned[6..8].copy_from_slice(&35u16.to_le_bytes());
    refresh_header_crc(&mut unaligned);
    assert_eq!(
        decode(&unaligned),
        Err(VectorError::InvalidHeaderAlignment { header_len: 35 })
    );

    let mut too_short = bytes.clone();
    too_short[6..8].copy_from_slice(&32u16.to_le_bytes());
    refresh_header_crc(&mut too_short);
    assert_eq!(
        decode(&too_short),
        Err(VectorError::HeaderTooShort {
            header_len: 32,
            metadata_end: 35,
        })
    );

    let mut beyond_input = bytes;
    beyond_input[6..8].copy_from_slice(&56u16.to_le_bytes());
    refresh_header_crc(&mut beyond_input);
    assert_eq!(
        decode(&beyond_input),
        Err(VectorError::HeaderBeyondInput {
            header_len: 56,
            actual: 44,
        })
    );
}

#[test]
fn model_metadata_limits_and_utf8_are_checked() {
    let mut too_large = VectorMeta::new(1);
    too_large.model_id = "x".repeat(65_536);
    assert!(matches!(
        try_encode(&too_large, &[1.0]),
        Err(VectorError::MetadataTooLarge { .. })
    ));

    let mut meta = VectorMeta::new(1);
    meta.model_id = "model".to_owned();
    let mut bytes = try_encode(&meta, &[1.0]).unwrap();
    bytes[32] = 0xff;
    assert_eq!(
        decode(&bytes),
        Err(VectorError::InvalidUtf8 { field: "model_id" })
    );
}

#[test]
fn truncated_fixed_header_is_rejected_without_panicking() {
    assert_eq!(
        decode(&[]),
        Err(VectorError::Truncated {
            expected: 32,
            actual: 0,
        })
    );
    assert!(matches!(
        decode(&[0u8; 31]),
        Err(VectorError::Truncated { .. })
    ));
}
