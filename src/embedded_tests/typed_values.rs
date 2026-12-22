use super::*;

#[test]
fn typed_value_vector_preserves_canonical_payload() {
    use shard_manager::value_num::TAG_VEC;
    let payload = b"NXV1\x01\x00\x08\x00";
    let mut stored = vec![TAG_VEC];
    stored.extend_from_slice(payload);
    let typed = decode_typed(stored);
    assert_eq!(typed, TypedValue::Vector(payload.to_vec()));
    assert_eq!(typed.type_name(), "vector");
    assert_eq!(typed.as_vector_bytes(), Some(payload.as_slice()));
    assert_eq!(typed.raw_bytes(), payload.as_slice());
    assert_eq!(typed.as_bytes(), None);
    assert_eq!(typed.as_i64(), None);
    assert_eq!(typed.as_f64(), None);
}

#[test]
fn typed_value_legacy_tags_unchanged() {
    use shard_manager::value_num::{TAG_DOC, TAG_RAW, TAG_STR};
    assert_eq!(
        decode_typed(vec![TAG_RAW, b'x']),
        TypedValue::Raw(b"x".to_vec())
    );
    assert_eq!(
        decode_typed(shard_manager::value_num::encode_i64(-7)),
        TypedValue::Int(-7)
    );
    assert_eq!(
        decode_typed(shard_manager::value_num::encode_f64(1.25)),
        TypedValue::Float(1.25)
    );
    assert_eq!(
        decode_typed(shard_manager::value_num::encode_f32(2.5)),
        TypedValue::Float32(2.5)
    );
    assert_eq!(
        decode_typed(vec![TAG_STR, b'y']),
        TypedValue::Str(b"y".to_vec())
    );
    assert_eq!(
        decode_typed(vec![TAG_DOC, b'z']),
        TypedValue::Doc(b"z".to_vec())
    );
    assert_eq!(
        decode_typed(vec![0xAB, b'x']),
        TypedValue::Unknown {
            tag: 0xAB,
            raw_bytes: vec![0xAB, b'x']
        }
    );
}
