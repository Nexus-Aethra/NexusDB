use super::*;
use crate::schema::{ColType, Column, TableSchema};

fn schema() -> TableSchema {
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
            Column {
                name: "note".into(),
                ty: ColType::Str,
                nullable: true,
                default: None,
            },
        ],
        0,
        &[1, 2],
        &[],
        &[],
        &[],
        &[],
    )
    .unwrap()
}

#[test]
fn roundtrip_full() {
    let s = schema();
    let vals = vec![
        ColValue::I64(42),
        ColValue::Bytes(b"alice".to_vec()),
        ColValue::F64(-3.5),
        ColValue::Bytes(b"\x00\x01\xFF".to_vec()),
        ColValue::Bytes(b"".to_vec()), // 空串 (非 NULL)
    ];
    let bytes = encode_row(&s, &vals).unwrap();
    assert_eq!(bytes[0], TAG_ROW);
    assert_eq!(decode_row(&s, &bytes).unwrap(), vals);
    // 单列读
    assert_eq!(read_col(&s, &bytes, 0).unwrap(), ColValue::I64(42));
    assert_eq!(
        read_col(&s, &bytes, 3).unwrap(),
        ColValue::Bytes(b"\x00\x01\xFF".to_vec())
    );
    assert_eq!(read_col(&s, &bytes, 4).unwrap(), ColValue::Bytes(vec![]));
}

#[test]
fn null_columns_skip_storage() {
    let s = schema();
    let vals = vec![
        ColValue::I64(1),
        ColValue::Bytes(b"n".to_vec()),
        ColValue::Null, // 定长 NULL → 不占定长区
        ColValue::Null, // 变长 NULL → 零长, bitmap 区分
        ColValue::Bytes(b"x".to_vec()),
    ];
    let bytes = encode_row(&s, &vals).unwrap();
    assert_eq!(decode_row(&s, &bytes).unwrap(), vals);
    assert_eq!(read_col(&s, &bytes, 2).unwrap(), ColValue::Null);
    assert_eq!(read_col(&s, &bytes, 3).unwrap(), ColValue::Null);
    assert_eq!(
        read_col(&s, &bytes, 4).unwrap(),
        ColValue::Bytes(b"x".to_vec())
    );
    // NULL 省空间: 比全填版本短
    let full = encode_row(
        &s,
        &[
            ColValue::I64(1),
            ColValue::Bytes(b"n".to_vec()),
            ColValue::F64(0.0),
            ColValue::Bytes(b"y".to_vec()),
            ColValue::Bytes(b"x".to_vec()),
        ],
    )
    .unwrap();
    assert!(bytes.len() < full.len());
}

#[test]
fn validation_errors() {
    let s = schema();
    // 列数不符
    assert_eq!(
        encode_row(&s, &[ColValue::I64(1)]),
        Err(RowError::ArityMismatch)
    );
    // NOT NULL 违约
    let e = encode_row(
        &s,
        &[
            ColValue::Null,
            ColValue::Bytes(b"n".to_vec()),
            ColValue::Null,
            ColValue::Null,
            ColValue::Null,
        ],
    );
    assert_eq!(e, Err(RowError::NullViolation(0)));
    // 类型不符
    let e = encode_row(
        &s,
        &[
            ColValue::F64(1.0),
            ColValue::Bytes(b"n".to_vec()),
            ColValue::Null,
            ColValue::Null,
            ColValue::Null,
        ],
    );
    assert_eq!(e, Err(RowError::TypeMismatch(0)));
}

#[test]
fn corrupt_and_version_check() {
    let s = schema();
    let vals = vec![
        ColValue::I64(1),
        ColValue::Bytes(b"n".to_vec()),
        ColValue::Null,
        ColValue::Null,
        ColValue::Null,
    ];
    let bytes = encode_row(&s, &vals).unwrap();
    // 坏 tag
    let mut bad = bytes.clone();
    bad[0] = 0x01;
    assert_eq!(read_col(&s, &bad, 0), Err(RowError::Corrupt));
    // 版本不符 (超出当前 schema.version)
    let mut bad = bytes.clone();
    bad[1] = 9;
    assert_eq!(read_col(&s, &bad, 0), Err(RowError::Corrupt));
    // 截断
    assert_eq!(read_col(&s, &bytes[..3], 0), Err(RowError::Corrupt));
}

/// ⭐ F79: ADD COLUMN 多版本解码 — 旧版本编码的行, 用新 (+列) schema 解码 → 新列读 NULL.
#[test]
fn add_column_old_rows_read_null() {
    use crate::schema::Column;
    // 旧 schema: 3 列 (id I64 pk, name Str, age I64)
    let old = TableSchema::new(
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
                name: "age".into(),
                ty: ColType::I64,
                nullable: true,
                default: None,
            },
        ],
        0,
        &[],
        &[],
        &[],
        &[],
        &[],
    )
    .unwrap();
    assert_eq!(old.version, 1);
    let old_vals = vec![
        ColValue::I64(7),
        ColValue::Bytes(b"bob".to_vec()),
        ColValue::I64(30),
    ];
    let old_bytes = encode_row(&old, &old_vals).unwrap();

    // ADD COLUMN email Str (nullable) → version 2, 4 列
    let new = old
        .with_added_column(Column {
            name: "email".into(),
            ty: ColType::Str,
            nullable: true,
            default: None,
        })
        .unwrap();
    assert_eq!(new.version, 2);
    assert_eq!(new.version_ncols, vec![3, 4]);

    // 旧行 (version 1) 用新 schema 解码: 前 3 列正确, 第 4 列 (email) 补 NULL
    let decoded = decode_row(&new, &old_bytes).unwrap();
    assert_eq!(
        decoded,
        vec![
            ColValue::I64(7),
            ColValue::Bytes(b"bob".to_vec()),
            ColValue::I64(30),
            ColValue::Null,
        ]
    );
    assert_eq!(read_col(&new, &old_bytes, 3).unwrap(), ColValue::Null);
    assert_eq!(
        read_col(&new, &old_bytes, 1).unwrap(),
        ColValue::Bytes(b"bob".to_vec())
    );

    // 新行 (version 2, 带 email) 编解码完整
    let new_vals = vec![
        ColValue::I64(8),
        ColValue::Bytes(b"cara".to_vec()),
        ColValue::Null,
        ColValue::Bytes(b"c@x".to_vec()),
    ];
    let new_bytes = encode_row(&new, &new_vals).unwrap();
    assert_eq!(decode_row(&new, &new_bytes).unwrap(), new_vals);

    // schema FMT_VER3 roundtrip 保 version_ncols
    let re = TableSchema::decode(&new.encode()).unwrap();
    assert_eq!(re.version_ncols, vec![3, 4]);
    assert_eq!(re, new);
}

/// ⭐ F80: 新类型 (Bool/Date/Time/Timestamp 以 i64 承载; Json/Uuid 以 Bytes 承载)
/// row 编解码 + 单列读取 roundtrip.
#[test]
fn f80_new_types_roundtrip() {
    let s = TableSchema::new(
        vec![
            Column {
                name: "id".into(),
                ty: ColType::I64,
                nullable: false,
                default: None,
            },
            Column {
                name: "active".into(),
                ty: ColType::Bool,
                nullable: false,
                default: None,
            },
            Column {
                name: "d".into(),
                ty: ColType::Date,
                nullable: true,
                default: None,
            },
            Column {
                name: "t".into(),
                ty: ColType::Time,
                nullable: true,
                default: None,
            },
            Column {
                name: "ts".into(),
                ty: ColType::Timestamp,
                nullable: true,
                default: None,
            },
            Column {
                name: "meta".into(),
                ty: ColType::Json,
                nullable: true,
                default: None,
            },
            Column {
                name: "uid".into(),
                ty: ColType::Uuid,
                nullable: true,
                default: None,
            },
        ],
        0,
        &[],
        &[],
        &[],
        &[],
        &[],
    )
    .unwrap();
    let vals = vec![
        ColValue::I64(1),
        ColValue::I64(1),                       // bool true
        ColValue::I64(19_737 * 86_400_000_000), // 某天 (micros)
        ColValue::I64(37_800_000_000),          // 10:30:00
        ColValue::I64(19_737 * 86_400_000_000 + 37_800_000_000),
        ColValue::Bytes(br#"{"a":1}"#.to_vec()),
        ColValue::Bytes(vec![0u8; 16]),
    ];
    let bytes = encode_row(&s, &vals).unwrap();
    assert_eq!(decode_row(&s, &bytes).unwrap(), vals);
    // 定长承载列单读
    assert_eq!(read_col(&s, &bytes, 1).unwrap(), ColValue::I64(1));
    assert_eq!(
        read_col(&s, &bytes, 3).unwrap(),
        ColValue::I64(37_800_000_000)
    );
    // 变长承载列单读
    assert_eq!(
        read_col(&s, &bytes, 5).unwrap(),
        ColValue::Bytes(br#"{"a":1}"#.to_vec())
    );
    assert_eq!(
        read_col(&s, &bytes, 6).unwrap(),
        ColValue::Bytes(vec![0u8; 16])
    );
    // NULL 时间列
    let vals2 = vec![
        ColValue::I64(2),
        ColValue::I64(0),
        ColValue::Null,
        ColValue::Null,
        ColValue::Null,
        ColValue::Null,
        ColValue::Null,
    ];
    let b2 = encode_row(&s, &vals2).unwrap();
    assert_eq!(decode_row(&s, &b2).unwrap(), vals2);
}

/// ⭐ F81: DECIMAL 变长 16B i128 承载 row 编解码 + schema FMT_VER4 roundtrip.
#[test]
fn f81_decimal_roundtrip() {
    let s = TableSchema::new(
        vec![
            Column {
                name: "id".into(),
                ty: ColType::I64,
                nullable: false,
                default: None,
            },
            Column {
                name: "amt".into(),
                ty: ColType::Decimal {
                    precision: 18,
                    scale: 2,
                },
                nullable: false,
                default: None,
            },
            Column {
                name: "note".into(),
                ty: ColType::Str,
                nullable: true,
                default: None,
            },
            Column {
                name: "big".into(),
                ty: ColType::Decimal {
                    precision: 38,
                    scale: 4,
                },
                nullable: true,
                default: None,
            },
        ],
        0,
        &[],
        &[],
        &[],
        &[],
        &[],
    )
    .unwrap();
    let vals = vec![
        ColValue::I64(1),
        ColValue::Decimal(12345, 2), // 123.45
        ColValue::Bytes(b"x".to_vec()),
        ColValue::Decimal(-98765432100000i128, 4), // 负大数
    ];
    let bytes = encode_row(&s, &vals).unwrap();
    assert_eq!(decode_row(&s, &bytes).unwrap(), vals);
    assert_eq!(
        read_col(&s, &bytes, 1).unwrap(),
        ColValue::Decimal(12345, 2)
    );
    assert_eq!(
        read_col(&s, &bytes, 3).unwrap(),
        ColValue::Decimal(-98765432100000i128, 4)
    );
    // NULL decimal
    let vals2 = vec![
        ColValue::I64(2),
        ColValue::Decimal(0, 2),
        ColValue::Null,
        ColValue::Null,
    ];
    let b2 = encode_row(&s, &vals2).unwrap();
    assert_eq!(decode_row(&s, &b2).unwrap(), vals2);
    // FMT_VER4: schema 编解码保 precision/scale
    let re = TableSchema::decode(&s.encode()).unwrap();
    assert_eq!(re, s);
    assert_eq!(
        re.columns[1].ty,
        ColType::Decimal {
            precision: 18,
            scale: 2
        }
    );
    assert_eq!(
        re.columns[3].ty,
        ColType::Decimal {
            precision: 38,
            scale: 4
        }
    );
}
