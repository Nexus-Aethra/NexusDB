use super::*;
use crate::vector_table::VectorIndexType;

#[test]
fn table_format_roundtrips_segment_and_vector_index_types() {
    assert_eq!(TableFormat::default(), TableFormat::SegmentV2);
    assert_eq!(
        TableFormat::parse("segment_v2"),
        Some(TableFormat::SegmentV2)
    );
    assert_eq!(
        TableFormat::parse("vector"),
        Some(TableFormat::Vector {
            index_type: VectorIndexType::Flat
        })
    );
    assert_eq!(
        TableFormat::parse("vector_ivf"),
        Some(TableFormat::Vector {
            index_type: VectorIndexType::Ivf
        })
    );
    assert_eq!(
        TableFormat::parse("hnsw"),
        Some(TableFormat::Vector {
            index_type: VectorIndexType::Hnsw
        })
    );
    assert_eq!(TableFormat::parse("legacy"), None);
    for format in [
        TableFormat::SegmentV2,
        TableFormat::Vector {
            index_type: VectorIndexType::Flat,
        },
        TableFormat::Vector {
            index_type: VectorIndexType::Ivf,
        },
        TableFormat::Vector {
            index_type: VectorIndexType::Hnsw,
        },
    ] {
        assert_eq!(TableFormat::from_code(format.code()), Some(format));
        assert_eq!(TableFormat::parse(format.as_str()), Some(format));
    }
    assert_eq!(TableFormat::from_code(0), None);
}

#[test]
fn table_entry_roundtrip_and_rejects_unknown_values() {
    let entry = TableEntry::segment(42, 8192);
    let encoded = entry.encode();
    assert_eq!(encoded.len(), TABLE_ENTRY_V2_LEN);
    assert_eq!(TableEntry::decode(&encoded).unwrap(), entry);

    let vector_entry = TableEntry::vector(43, 8192, VectorIndexType::Ivf);
    let vector_encoded = vector_entry.encode();
    assert_eq!(vector_encoded[8], TABLE_FORMAT_VECTOR_IVF);
    assert_eq!(TableEntry::decode(&vector_encoded).unwrap(), vector_entry);

    assert!(matches!(
        TableEntry::decode(&42u64.to_le_bytes()),
        Err(TableDirError::BadValueSize(8))
    ));
    let mut unknown = encoded.clone();
    unknown[8] = 0;
    assert!(matches!(
        TableEntry::decode(&unknown),
        Err(TableDirError::UnknownFormat(0))
    ));
    let mut bad_size = encoded;
    bad_size[9..11].copy_from_slice(&0u16.to_le_bytes());
    assert!(matches!(
        TableEntry::decode(&bad_size),
        Err(TableDirError::UnsupportedPageSize(0))
    ));
}
