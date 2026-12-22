use super::*;

fn demo_schema() -> TableSchema {
    TableSchema::new(
        vec![
            Column {
                name: "id".into(),
                ty: ColType::I64,
                nullable: false,
                default: None,
            },
            Column {
                name: "name".into(),
                ty: ColType::Str,
                nullable: false,
                default: None,
            },
            Column {
                name: "score".into(),
                ty: ColType::F64,
                nullable: true,
                default: None,
            },
            Column {
                name: "blob".into(),
                ty: ColType::Bytes,
                nullable: true,
                default: None,
            },
        ],
        0,
        &[1, 2], // name / score 建索引
        &[3],    // blob 唯一索引 (⭐ O3 roundtrip)
        &[],
        &[],
        &[],
    )
    .unwrap()
}

#[test]
fn roundtrip() {
    let s = demo_schema();
    let bytes = s.encode();
    let d = TableSchema::decode(&bytes).unwrap();
    assert_eq!(s, d);
    assert_eq!(d.indexes.len(), 3);
    assert_eq!(
        d.indexes[0],
        IndexDef {
            iid: 0,
            col: 1,
            cols: vec![1],
            unique: false,
            global: false
        }
    );
    assert_eq!(
        d.indexes[1],
        IndexDef {
            iid: 1,
            col: 2,
            cols: vec![2],
            unique: false,
            global: false
        }
    );
    // ⭐ O3: unique 位随序列化 roundtrip
    assert_eq!(
        d.indexes[2],
        IndexDef {
            iid: 2,
            col: 3,
            cols: vec![3],
            unique: true,
            global: false
        }
    );
    assert_eq!(d.next_iid, 3);
}

#[test]
fn resp_row_adapter_is_opt_in_and_v8_defaults_disabled() {
    let s = demo_schema();
    assert_eq!(s.resp_row_adapter, RespRowAdapter::Disabled);
    let enabled = s.with_resp_row_adapter(true);
    assert_eq!(enabled.resp_row_adapter, RespRowAdapter::Enabled);
    assert_eq!(TableSchema::decode(&enabled.encode()).unwrap(), enabled);

    // v8 的尾部刚好在 fks 后结束；旧库没有开关时必须保持安全默认值。
    let mut v8 = s.encode();
    v8[0] = 8;
    v8.pop();
    assert_eq!(
        TableSchema::decode(&v8).unwrap().resp_row_adapter,
        RespRowAdapter::Disabled
    );
}

#[test]
fn col_lookup_and_refs() {
    let s = demo_schema();
    assert_eq!(s.col_by_name("score"), Some(2));
    assert_eq!(s.col_by_name("nope"), None);
    // 越界引用被拒
    assert_eq!(
        TableSchema::new(
            vec![Column {
                name: "a".into(),
                ty: ColType::I64,
                nullable: false,
                default: None
            }],
            1,
            &[],
            &[],
            &[],
            &[],
            &[]
        ),
        Err(SchemaError::BadRef)
    );
    assert_eq!(
        TableSchema::new(
            vec![Column {
                name: "a".into(),
                ty: ColType::I64,
                nullable: false,
                default: None
            }],
            0,
            &[3],
            &[],
            &[],
            &[],
            &[]
        ),
        Err(SchemaError::BadRef)
    );
}

#[test]
fn decode_rejects_garbage() {
    assert_eq!(TableSchema::decode(&[]), Err(SchemaError::Truncated));
    assert_eq!(
        TableSchema::decode(&[99, 1, 0, 0, 0, 0]),
        Err(SchemaError::BadFormat)
    );
    // 截断的列区
    let mut bytes = demo_schema().encode();
    bytes.truncate(bytes.len() / 2);
    assert!(TableSchema::decode(&bytes).is_err());
}
