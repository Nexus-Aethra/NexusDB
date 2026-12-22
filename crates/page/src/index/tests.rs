use super::{PageIndex, Segment};

#[test]
fn find_segment_by_offset_is_upper_bound_binary_search() {
    let idx = PageIndex {
        segments: vec![
            Segment {
                first_item_off: 32,
                item_count: 1,
                first_full_key: vec![],
            },
            Segment {
                first_item_off: 96,
                item_count: 1,
                first_full_key: b"a".to_vec(),
            },
            Segment {
                first_item_off: 192,
                item_count: 1,
                first_full_key: b"b".to_vec(),
            },
            Segment {
                first_item_off: 384,
                item_count: 1,
                first_full_key: b"c".to_vec(),
            },
        ],
        key_count: 4,
    };
    assert_eq!(idx.find_segment_by_offset(0), 0);
    assert_eq!(idx.find_segment_by_offset(96), 1);
    assert_eq!(idx.find_segment_by_offset(191), 1);
    assert_eq!(idx.find_segment_by_offset(999), 3);
}
